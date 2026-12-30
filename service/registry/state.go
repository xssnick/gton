// Package registry reads the masterchain validator registry used by collators
// and protected overlays, and constructs the contract's external messages.
package registry

import (
	"errors"
	"fmt"

	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

const (
	RoleCollator         = uint32(1)
	RoleProtectedOverlay = uint32(2)
)

var ErrNotFound = errors.New("validator registry is absent")

// The on-chain contract can be upgraded separately from ConfigParam 46.
// The reference selects the legacy storage reader by deployed code hash.
var legacyCodeHash = cell.Hash{
	0x10, 0xb3, 0xb2, 0x4d, 0x2f, 0x21, 0x60, 0x0f, 0x24, 0xe6, 0xda, 0xbb, 0x9d, 0xf6, 0x36, 0x8a,
	0x54, 0x48, 0x93, 0x75, 0x21, 0x70, 0xf4, 0xc4, 0xe3, 0x4e, 0xcf, 0xd2, 0x67, 0xd2, 0x4c, 0xac,
}

type Config struct {
	Address            [32]byte
	MaxLegacyCollators uint32
	NodeUpdatePeriod   uint32
}

type State struct {
	masterConfig           tlb.BlockchainConfig
	masterInfo             *cell.Cell
	LastCleanup            uint32
	Config                 Config
	Legacy                 *cell.Dictionary
	Nodes                  *cell.Dictionary
	Votings                *cell.Dictionary
	VotingsGC              *cell.Dictionary
	LastValidatorSetUpdate uint32
}

func Read(state *tlb.ShardStateUnsplit) (*State, error) {
	if state.McStateExtra == nil {
		return nil, ErrNotFound
	}
	var extra tlb.McStateExtra
	if err := decodeCell(state.McStateExtra, &extra); err != nil {
		return nil, err
	}

	result, err := ReadAccount(tlb.BlockchainConfig{Root: extra.ConfigParams.Config.Params.AsCell()}, state.Accounts.ShardAccounts)
	if err != nil {
		return nil, err
	}
	result.masterInfo = extra.Info
	return result, nil
}

// ReadAccount consumes the parsed masterchain config and accounts directly on
// validator rotation. Dictionaries remain lazy until their consumer needs them.
func ReadAccount(config tlb.BlockchainConfig, accounts *tlb.ShardAccountsAugDict) (*State, error) {
	wire, err := config.GetValidatorRegistryConfig()
	if errors.Is(err, tlb.ErrBlockchainConfigParamAbsent) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var cfg Config
	switch c := wire.Config.(type) {
	case tlb.ValidatorRegistryConfigV1:
		cfg = Config{Address: [32]byte(c.ContractAddress), MaxLegacyCollators: c.MaxCollatorsPerValidator, NodeUpdatePeriod: 600}
	case tlb.ValidatorRegistryConfigV2:
		cfg = Config{Address: [32]byte(c.ContractAddress), NodeUpdatePeriod: c.NodeUpdatePeriod}
	default:
		return nil, fmt.Errorf("unsupported validator registry config %T", c)
	}

	if accounts == nil || accounts.IsEmpty() {
		return nil, ErrNotFound
	}
	key := cell.BeginCell().MustStoreSlice(cfg.Address[:], 256).EndCell()
	value, err := accounts.LoadValue(key)
	if errors.Is(err, cell.ErrNoSuchKeyInDict) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var shardAccount tlb.ShardAccount
	if err = decodeSlice(value, &shardAccount); err != nil {
		return nil, err
	}
	var account tlb.AccountState
	if err = decodeCell(shardAccount.Account, &account); err != nil {
		return nil, err
	}
	if !account.IsValid || account.Status != tlb.AccountStatusActive || account.StateInit == nil ||
		account.StateInit.Code == nil || account.StateInit.Data == nil {
		return nil, ErrNotFound
	}

	state := &State{Config: cfg, masterConfig: config}
	if account.StateInit.Code.HashKey() == legacyCodeHash {
		var data tlb.ValidatorRegistryStorageV1
		if err = decodeCell(account.StateInit.Data, &data); err != nil {
			return nil, err
		}
		state.Legacy, state.LastCleanup = data.Registry, data.LastCleanupKeyBlockSeqno
	} else {
		var data tlb.ValidatorRegistryStorageV2
		if err = decodeCell(account.StateInit.Data, &data); err != nil {
			return nil, err
		}
		state.Nodes, state.Votings, state.VotingsGC = data.Nodes, data.Votings, data.VotingsGC
		state.LastValidatorSetUpdate = data.LastValidatorSetUpdateSeqno
	}
	return state, nil
}

func decodeCell(root *cell.Cell, dst any) error {
	var s cell.Slice
	if err := root.BeginParseInto(&s); err != nil {
		return err
	}
	return decodeSlice(&s, dst)
}

func decodeSlice(s *cell.Slice, dst any) error {
	if err := tlb.LoadFromCell(dst, s); err != nil {
		return err
	}
	if s.BitsLeft() != 0 || s.RefsNum() != 0 {
		return errors.New("trailing data in validator registry record")
	}
	return nil
}

func (s *State) ForEachNode(visit func(id [32]byte, node tlb.ValidatorRegistryNode) error) error {
	if s.Nodes == nil {
		return nil
	}
	return s.Nodes.ForEachBorrowed(false, false, func(item cell.DictItemView) error {
		key, err := item.Key.LoadSlice(256)
		if err != nil {
			return err
		}
		var node tlb.ValidatorRegistryNode
		if err = decodeSlice(&item.Value, &node); err != nil {
			// A malformed individual node is ignored by the reference watcher.
			return nil
		}
		return visit([32]byte(key), node)
	})
}

func (s *State) lastKeyBlock(seqno uint32) (uint32, error) {
	var loader cell.Slice
	if err := s.masterInfo.BeginParseInto(&loader); err != nil {
		return 0, err
	}

	var info tlb.McStateExtraBlockInfo
	if err := info.LoadFromCell(&loader); err != nil {
		return 0, err
	}
	// McStateExtraBlockInfo leaves the inline BlockCreateStats in the slice.
	// Both variants have an optional root, #34 also stores a uint32 augmentation.
	if info.Flags&1 != 0 {
		tag, err := loader.LoadUInt(8)
		if err != nil {
			return 0, err
		}
		if tag != 0x17 && tag != 0x34 {
			return 0, fmt.Errorf("unknown block creator statistics tag %x", tag)
		}
		if _, err = loader.LoadDict(256); err != nil {
			return 0, err
		}
		if tag == 0x34 {
			if err = loader.SkipBits(32); err != nil {
				return 0, err
			}
		}
	}
	if loader.BitsLeft() != 0 || loader.RefsNum() != 0 {
		return 0, errors.New("trailing data in masterchain state info")
	}

	if info.AfterKeyBlock {
		return seqno, nil
	}
	if info.LastKeyBlock != nil {
		return info.LastKeyBlock.SeqNo, nil
	}
	return 0, nil
}
