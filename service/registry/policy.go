package registry

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/xssnick/gton/service/storage"
	"github.com/xssnick/tonutils-go/tl"
)

type VotingRule struct {
	ADNLID      []byte `json:"adnl_id" tl:"int256"`
	RolesAdd    int32  `json:"roles_add" tl:"int"`
	RolesRemove int32  `json:"roles_remove" tl:"int"`
}

type VotingConfig struct {
	Nodes []VotingRule `json:"nodes" tl:"vector struct"`
}

func init() {
	tl.Register(VotingRule{}, "engine.validator.registryVotingConfig.node adnl_id:int256 roles_add:int roles_remove:int = engine.validator.registryVotingConfig.Node")
	tl.Register(VotingConfig{}, "engine.validator.registryVotingConfig nodes:(vector engine.validator.registryVotingConfig.node) = engine.validator.RegistryVotingConfig")
}

type roleMask struct {
	add, remove uint32
}

type votingPolicy struct {
	config VotingConfig
	rules  map[[32]byte]roleMask
}

// VotingPolicyStore atomically replaces the control-plane configuration and
// publishes the snapshot after the replacement is visible on disk.
type VotingPolicyStore struct {
	path    string
	mu      sync.Mutex
	current atomic.Pointer[votingPolicy]
}

func OpenVotingPolicy(path string) (*VotingPolicyStore, error) {
	store := &VotingPolicyStore{path: path}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return store, nil
	}
	if err != nil {
		return nil, err
	}
	var config VotingConfig
	if err = json.Unmarshal(data, &config); err != nil {
		return nil, err
	}
	policy, err := newVotingPolicy(config)
	if err != nil {
		return nil, err
	}
	store.current.Store(policy)
	return store, nil
}

func newVotingPolicy(config VotingConfig) (*votingPolicy, error) {
	policy := &votingPolicy{
		config: VotingConfig{Nodes: make([]VotingRule, len(config.Nodes))},
		rules:  make(map[[32]byte]roleMask, len(config.Nodes)),
	}
	for i, rule := range config.Nodes {
		if len(rule.ADNLID) != 32 {
			return nil, fmt.Errorf("registry voting rule %d requires a 256-bit ADNL ID", i)
		}
		rule.ADNLID = slices.Clone(rule.ADNLID)
		policy.config.Nodes[i] = rule
		id := [32]byte(rule.ADNLID)
		mask := policy.rules[id]
		mask.add |= uint32(rule.RolesAdd)
		mask.remove |= uint32(rule.RolesRemove)
		policy.rules[id] = mask
	}
	return policy, nil
}

func (s *VotingPolicyStore) Config() (VotingConfig, error) {
	policy := s.current.Load()
	if policy == nil {
		return VotingConfig{}, ErrNotFound
	}
	result := VotingConfig{Nodes: slices.Clone(policy.config.Nodes)}
	for i := range result.Nodes {
		result.Nodes[i].ADNLID = slices.Clone(result.Nodes[i].ADNLID)
	}
	return result, nil
}

func (s *VotingPolicyStore) Set(config VotingConfig) error {
	policy, err := newVotingPolicy(config)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	dir := filepath.Dir(s.path)
	file, err := os.CreateTemp(dir, ".registry-voting-*.json")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())

	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	if err = encoder.Encode(policy.config); err == nil {
		err = file.Sync()
	}
	err = errors.Join(err, file.Close())
	if err != nil {
		return err
	}
	if err = os.Rename(file.Name(), s.path); err != nil {
		return err
	}
	s.current.Store(policy)
	return storage.SyncDir(dir)
}
