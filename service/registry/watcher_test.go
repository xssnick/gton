package registry

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"math/big"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/xssnick/tonutils-go/address"
	"github.com/xssnick/tonutils-go/adnl"
	adnladdr "github.com/xssnick/tonutils-go/adnl/address"
	"github.com/xssnick/tonutils-go/adnl/keys"
	"github.com/xssnick/tonutils-go/tl"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

type registryNetworkTest struct {
	local []Identity
	sent  []*cell.Cell
}

func (n *registryNetworkTest) LocalRegistryIdentities() []Identity { return n.local }
func (n *registryNetworkTest) SendExternalMessage(_ context.Context, b []byte, dest *address.Address) error {
	root, err := cell.FromBOC(b)
	if err != nil {
		return err
	}
	var msg tlb.ExternalMessage
	if err = decodeCell(root, &msg); err != nil {
		return err
	}
	if !bytes.Equal(msg.DstAddr.Data(), dest.Data()) || dest.Workchain() != -1 {
		return errors.New("unexpected registry destination")
	}
	n.sent = append(n.sent, msg.Body)
	return nil
}

type registryKeysTest struct {
	id  [32]byte
	key ed25519.PrivateKey
}

func (k registryKeysTest) KeyIDs() [][32]byte { return [][32]byte{k.id} }
func (k registryKeysTest) PublicKeyFor(id [32]byte) (ed25519.PublicKey, error) {
	if id != k.id {
		return nil, ErrNotFound
	}
	return k.key.Public().(ed25519.PublicKey), nil
}
func (k registryKeysTest) Sign(id [32]byte, p []byte) ([]byte, error) {
	if k.id != id {
		return nil, ErrNotFound
	}
	return ed25519.Sign(k.key, p), nil
}

func registryTestKey(t *testing.T) registryKeysTest {
	t.Helper()
	key := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{4}, 32))
	id, err := tl.Hash(keys.PublicKeyED25519{Key: key.Public().(ed25519.PublicKey)})
	if err != nil {
		t.Fatal(err)
	}
	return registryKeysTest{id: [32]byte(id), key: key}
}

func registryTestCell(t *testing.T, v any) *cell.Cell {
	t.Helper()
	c, err := tlb.ToCell(v)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func registryTestRequest(t *testing.T, body *cell.Cell, pub ed25519.PublicKey) *cell.Slice {
	t.Helper()
	s := body.MustBeginParse()
	if tag := s.MustLoadUInt(32); tag != 0x17bbf84f {
		t.Fatalf("signed envelope tag %x", tag)
	}
	sig := s.MustLoadSlice(512)
	request := s.MustLoadRef()
	root := request.MustToCell()
	if !ed25519.Verify(pub, root.Hash(), sig) || s.RefsNum() != 0 || s.BitsLeft() != 0 {
		t.Fatal("wrong signature or envelope")
	}
	return request
}

func TestRegistryUpdatesADNLNodeAndAuthenticatesDirectoryKey(t *testing.T) {
	key := registryTestKey(t)
	pub := key.key.Public().(ed25519.PublicKey)
	info := adnl.NodeInfo{ID: keys.PublicKeyED25519{Key: pub}, AddrList: &adnladdr.List{Addresses: []adnladdr.Address{adnladdr.UDP{IP: net.IPv4(127, 0, 0, 1), Port: 19500}, adnladdr.QUIC{IP: net.IPv4(127, 0, 0, 1), Port: 20500}}, ReinitDate: 99}}
	network := &registryNetworkTest{local: []Identity{{Info: info, Sign: func(p []byte) []byte { return ed25519.Sign(key.key, p) }}}}
	w := NewWatcher(network, WatcherOptions{}, zerolog.Nop())
	state := &State{Config: Config{Address: [32]byte{99}, NodeUpdatePeriod: 30}, Nodes: cell.NewDict(256)}
	now := time.Unix(800, 0)
	node := tlb.ValidatorRegistryNode{Roles: RoleProtectedOverlay}
	if err := state.Nodes.Set(cell.BeginCell().MustStoreSlice(key.id[:], 256).EndCell(), registryTestCell(t, &node)); err != nil {
		t.Fatal(err)
	}
	if err := w.updateAddresses(context.Background(), state, now); err != nil {
		t.Fatal(err)
	}
	if len(network.sent) != 1 {
		t.Fatalf("submitted %d updates", len(network.sent))
	}
	s := registryTestRequest(t, network.sent[0], pub)
	if s.MustLoadUInt(32) != 0xdbcf8cf8 || !bytes.Equal(s.MustLoadSlice(256), pub) || s.MustLoadUInt(32) != 815 || !s.MustLoadBoolBit() {
		t.Fatal("incorrect ADNL node request")
	}
	node.ADNLNode = s.MustLoadRef().MustToCell()
	parsed, err := DecodeADNLNode(key.id, node.ADNLNode)
	if err != nil {
		t.Fatal(err)
	}
	if parsed.AddrList.ReinitDate != 0 || !sameEndpoints(parsed.AddrList, info.AddrList) {
		t.Fatalf("wrong ADNL addresses %+v", parsed)
	}
	parsed.AddrList.Addresses[0], parsed.AddrList.Addresses[1] = parsed.AddrList.Addresses[1], parsed.AddrList.Addresses[0]
	if !sameEndpoints(parsed.AddrList, info.AddrList) {
		t.Fatal("interleaving advertised transports changed endpoint identity")
	}
	if _, err = DecodeADNLNode([32]byte{9}, node.ADNLNode); err == nil {
		t.Fatal("accepted another identity's node record")
	}
	if err = state.Nodes.Set(cell.BeginCell().MustStoreSlice(key.id[:], 256).EndCell(), registryTestCell(t, &node)); err != nil {
		t.Fatal(err)
	}
	if err = w.updateAddresses(context.Background(), state, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if len(network.sent) != 1 {
		t.Fatal("repeated unchanged publication")
	}
}

func TestRegistryRecordWithReverseAddressDecodes(t *testing.T) {
	key := registryTestKey(t)
	direct := &adnladdr.List{Addresses: []adnladdr.Address{
		adnladdr.UDP{IP: net.IPv4(127, 0, 0, 1).To4(), Port: 19500},
		adnladdr.QUIC{IP: net.IPv4(127, 0, 0, 1).To4(), Port: 20500},
	}}
	info := adnl.NodeInfo{
		ID:       keys.PublicKeyED25519{Key: key.key.Public().(ed25519.PublicKey)},
		AddrList: &adnladdr.List{Addresses: append([]adnladdr.Address{adnladdr.Reverse{}}, direct.Addresses...)},
	}
	data, err := tl.Serialize(info, true)
	if err != nil {
		t.Fatal(err)
	}
	record := cell.BeginCell().MustStoreSlice(data, uint(len(data))*8).EndCell()

	decoded, err := DecodeADNLNode(key.id, record)
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded.AddrList.Addresses) != 3 || !sameEndpoints(decoded.AddrList, info.AddrList) {
		t.Fatalf("decoded addresses = %+v", decoded.AddrList)
	}
	if sameEndpoints(decoded.AddrList, direct) {
		t.Fatal("dropping the reverse address was not noticed")
	}
}

func TestRegistryAddressDeadlinesSurviveUnrelatedNodeChange(t *testing.T) {
	key := registryTestKey(t)
	identity := Identity{
		Info: adnl.NodeInfo{
			ID: keys.PublicKeyED25519{Key: key.key.Public().(ed25519.PublicKey)},
			AddrList: &adnladdr.List{Addresses: []adnladdr.Address{
				adnladdr.UDP{IP: net.IPv4(127, 0, 0, 1), Port: 19500},
			}},
		},
		Sign: func(p []byte) []byte { return ed25519.Sign(key.key, p) },
	}

	now := time.Unix(1000, 0)
	for _, allowAt := range []uint32{0, 1020} {
		network := &registryNetworkTest{local: []Identity{identity}}
		w := NewWatcher(network, WatcherOptions{}, zerolog.Nop())
		state := &State{Config: Config{NodeUpdatePeriod: 120}, Nodes: cell.NewDict(256)}
		update := &watcherUpdate{registry: state}
		node := tlb.ValidatorRegistryNode{Roles: RoleProtectedOverlay, AllowUpdateADNLNodeAt: allowAt}
		if err := state.Nodes.Set(cell.BeginCell().MustStoreSlice(key.id[:], 256).EndCell(), registryTestCell(t, &node)); err != nil {
			t.Fatal(err)
		}

		w.update(t.Context(), update, now)
		sent := 0
		if allowAt == 0 {
			sent = 1
		}
		if err := state.Nodes.SetIntKey(big.NewInt(9), registryTestCell(t, &node)); err != nil {
			t.Fatal(err)
		}
		w.update(t.Context(), update, now.Add(19*time.Second))
		if len(network.sent) != sent {
			t.Fatalf("allow_at=%d: sent %d updates before deadline, want %d", allowAt, len(network.sent), sent)
		}
		w.update(t.Context(), update, now.Add(20*time.Second))
		if len(network.sent) != sent+1 {
			t.Errorf("allow_at=%d: sent %d updates at deadline, want %d", allowAt, len(network.sent), sent+1)
		}
	}
}

func TestRegistryVotingAppliesOperatorMaskAndChainReceipt(t *testing.T) {
	key := registryTestKey(t)
	pub := key.key.Public().(ed25519.PublicKey)
	target := [32]byte{9}
	path := filepath.Join(t.TempDir(), "registry-voting-config.json")
	policy, err := OpenVotingPolicy(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = policy.Config(); !errors.Is(err, ErrNotFound) {
		t.Fatalf("initial configuration %v", err)
	}
	if err = policy.Set(VotingConfig{Nodes: []VotingRule{{ADNLID: target[:], RolesAdd: 1}, {ADNLID: target[:], RolesAdd: 2}}}); err != nil {
		t.Fatal(err)
	}
	reloaded, err := OpenVotingPolicy(path)
	if err != nil {
		t.Fatal(err)
	}
	if reloaded.current.Load().rules[target].add != 3 {
		t.Fatal("operator mask failed to round trip")
	}
	network := &registryNetworkTest{}
	w := NewWatcher(network, WatcherOptions{Keys: key, Voting: policy}, zerolog.Nop())
	vals := cell.NewDict(16)
	err = vals.SetIntKey(big.NewInt(0), registryTestCell(t, &tlb.Validator{PublicKey: tlb.SigPubKeyED25519{Key: pub}, Weight: 5}))
	if err != nil {
		t.Fatal(err)
	}
	set := registryTestCell(t, &tlb.ValidatorSetExt{UTimeUntil: 4000, Total: 1, Main: 1, TotalWeight: 5, List: vals})
	state := &State{Config: Config{Address: [32]byte{88}}, Votings: cell.NewDict(320)}
	ballot := tlb.ValidatorRegistryVoting{EndsAt: 1500, CreatedLT: 123, RequiredWeight: 4, Votes: cell.BeginCell().MustStoreBoolBit(false).EndCell(), ValidatorSet: set}
	addVote := func(add, remove uint64) {
		id := cell.BeginCell().MustStoreSlice(target[:], 256).MustStoreUInt(add, 32).MustStoreUInt(remove, 32).EndCell()
		if err := state.Votings.Set(id, registryTestCell(t, &ballot)); err != nil {
			t.Fatal(err)
		}
	}
	addVote(2, 0)
	addVote(1, 2)
	addVote(4, 0)
	now := time.Unix(1000, 0)
	if err := w.vote(context.Background(), state, policy.current.Load(), key.KeyIDs(), now); err != nil {
		t.Fatal(err)
	}
	if len(network.sent) != 1 {
		t.Fatalf("submitted %d votes, want 1", len(network.sent))
	}
	req := registryTestRequest(t, network.sent[0], pub)
	if req.MustLoadUInt(32) != 0xfcfffd3b || !bytes.Equal(req.MustLoadSlice(256), target[:]) ||
		req.MustLoadUInt(32) != 2 || req.MustLoadUInt(32) != 0 || req.MustLoadUInt(16) != 0 ||
		req.MustLoadUInt(64) != 123 || req.MustLoadUInt(32) != 1060 {
		t.Fatal("incorrect signed vote")
	}
	if err = w.vote(context.Background(), state, policy.current.Load(), key.KeyIDs(), now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if len(network.sent) != 1 {
		t.Fatal("repeated vote before retry deadline")
	}
	ballot.Votes = cell.BeginCell().MustStoreBoolBit(true).EndCell()
	addVote(2, 0)
	if err = w.vote(context.Background(), state, policy.current.Load(), key.KeyIDs(), now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if len(network.sent) != 1 {
		t.Fatal("submitted already recorded vote")
	}
}

func TestRegistryVoteRetrySurvivesUnrelatedVotingChange(t *testing.T) {
	key := registryTestKey(t)
	state, master := maintenanceTestState(t, key)
	state.LastValidatorSetUpdate = master.Seqno
	state.Votings = cell.NewDict(320)
	set, err := state.masterConfig.GetParam(tlb.ConfigParamCurrentValidators)
	if err != nil {
		t.Fatal(err)
	}
	ballot := registryTestCell(t, &tlb.ValidatorRegistryVoting{
		EndsAt: 1030, CreatedLT: 123, RequiredWeight: 4,
		Votes: cell.BeginCell().MustStoreBoolBit(false).EndCell(), ValidatorSet: set,
	})
	addBallot := func(id [32]byte) {
		t.Helper()
		k := cell.BeginCell().MustStoreSlice(id[:], 256).MustStoreUInt(uint64(RoleProtectedOverlay), 32).MustStoreUInt(0, 32).EndCell()
		if err := state.Votings.Set(k, ballot); err != nil {
			t.Fatal(err)
		}
	}
	target := [32]byte{9}
	addBallot(target)
	policy := &VotingPolicyStore{}
	policy.current.Store(&votingPolicy{rules: map[[32]byte]roleMask{target: {add: RoleProtectedOverlay}}})
	network := &registryNetworkTest{}
	w := NewWatcher(network, WatcherOptions{Keys: key, Voting: policy}, zerolog.Nop())
	update := &watcherUpdate{master: master, registry: state}

	now := time.Unix(1000, 0)
	w.update(t.Context(), update, now)
	addBallot([32]byte{10})
	w.update(t.Context(), update, now.Add(19*time.Second))
	if len(network.sent) != 1 {
		t.Fatalf("sent %d votes before retry deadline, want 1", len(network.sent))
	}
	w.update(t.Context(), update, now.Add(20*time.Second))
	if len(network.sent) != 2 {
		t.Fatalf("sent %d votes at retry deadline, want 2", len(network.sent))
	}
}

func maintenanceTestState(t *testing.T, key registryKeysTest) (*State, *tlb.ShardStateUnsplit) {
	t.Helper()
	pub := key.key.Public().(ed25519.PublicKey)
	validators := cell.NewDict(16)
	if err := validators.SetIntKey(big.NewInt(0), registryTestCell(t, &tlb.Validator{
		PublicKey: tlb.SigPubKeyED25519{Key: pub}, Weight: 5,
	})); err != nil {
		t.Fatal(err)
	}
	set := registryTestCell(t, &tlb.ValidatorSetExt{UTimeUntil: 2000, Total: 1, Main: 1, TotalWeight: 5, List: validators})
	config := cell.NewDict(32)
	if err := config.SetIntKey(big.NewInt(34), cell.BeginCell().MustStoreRef(set).EndCell()); err != nil {
		t.Fatal(err)
	}
	previousBlocks := cell.BeginCell().MustStoreBoolBit(false).MustStoreBoolBit(false).MustStoreUInt(0, 64).EndCell()
	masterInfo := cell.BeginCell().MustStoreUInt(0, 16).MustStoreUInt(0, 32).MustStoreUInt(0, 32).MustStoreBoolBit(true).
		MustStoreBuilder(previousBlocks.ToBuilder()).MustStoreBoolBit(true).MustStoreBoolBit(false).EndCell()
	state := &State{
		masterInfo: masterInfo, masterConfig: tlb.BlockchainConfig{Root: config.AsCell()},
		Config: Config{Address: [32]byte{99}, NodeUpdatePeriod: 60},
	}
	return state, &tlb.ShardStateUnsplit{Seqno: 42, GenUTime: 1000}
}

func TestRegistryMaintenanceUsesCurrentValidatorAndKeyBlock(t *testing.T) {
	key := registryTestKey(t)
	state, master := maintenanceTestState(t, key)
	state.Nodes, state.VotingsGC = cell.NewDict(256), cell.NewDict(352)
	expired := cell.BeginCell().MustStoreUInt(999, 32).MustStoreSlice(make([]byte, 40), 320).EndCell()
	if err := state.VotingsGC.Set(expired, cell.BeginCell().EndCell()); err != nil {
		t.Fatal(err)
	}
	network := &registryNetworkTest{}
	w := NewWatcher(network, WatcherOptions{Keys: key}, zerolog.Nop())
	now := time.Unix(1000, 0)
	if err := w.maintain(t.Context(), state, master, [][32]byte{{5}}, now); err != nil {
		t.Fatal(err)
	}
	if len(network.sent) != 0 {
		t.Fatal("non-validator sent maintenance")
	}
	if err := w.maintain(t.Context(), state, master, key.KeyIDs(), now); err != nil {
		t.Fatal(err)
	}
	if len(network.sent) != 2 {
		t.Fatalf("sent %d maintenance messages", len(network.sent))
	}
	for i, tag := range []uint64{0x6065837c, 0x5cf70d63} {
		req := network.sent[i].MustBeginParse()
		if req.MustLoadUInt(32) != tag || req.BitsLeft() != 64 || req.RefsNum() != 0 {
			t.Fatalf("maintenance request %d has wrong tag or nonce length", i)
		}
	}
	if err := w.maintain(t.Context(), state, master, key.KeyIDs(), now.Add(time.Second)); err != nil || len(network.sent) != 2 {
		t.Fatalf("maintenance before retry deadline, sent %d err %v", len(network.sent), err)
	}
	state.VotingsGC, state.LastValidatorSetUpdate = cell.NewDict(352), master.Seqno
	if err := w.maintain(t.Context(), state, master, key.KeyIDs(), now.Add(time.Minute)); err != nil || len(network.sent) != 2 {
		t.Fatalf("maintenance for current state, sent %d err %v", len(network.sent), err)
	}
}

func TestLegacyRegistryRegistrationUsesInlineSignatureAndOperatorSelection(t *testing.T) {
	key := registryTestKey(t)
	pub := key.key.Public().(ed25519.PublicKey)
	state, master := maintenanceTestState(t, key)
	state.Config.MaxLegacyCollators = 1
	state.Legacy = cell.NewDict(256)
	network := &registryNetworkTest{}
	w := NewWatcher(network, WatcherOptions{Keys: key, RegisterCollators: [][32]byte{{9}, {3}, {9}}}, zerolog.Nop())
	now := time.Unix(1000, 0)
	w.update(t.Context(), &watcherUpdate{master: master, registry: state}, now)
	if len(network.sent) != 2 {
		t.Fatalf("sent %d messages, want registration and cleanup", len(network.sent))
	}
	body := network.sent[0].MustBeginParse()
	if body.MustLoadUInt(32) != 0xcdb9d286 {
		t.Fatal("wrong legacy request envelope")
	}
	sig := body.MustLoadSlice(512)
	if !ed25519.Verify(pub, body.MustToCell().Hash(), sig) || body.MustLoadUInt(32) != 0xfbd82b02 ||
		body.MustLoadUInt(32) != 42 || body.MustLoadUInt(8) != 34 || body.MustLoadUInt(16) != 0 ||
		body.MustLoadUInt(32) != 1060 || !body.MustLoadBoolBit() {
		t.Fatal("incorrect inline legacy signature or request")
	}
	entry := body.MustLoadRef().MustToCell()
	s := entry.MustBeginParse()
	if s.MustLoadUInt(32) != 0xeae0b274 {
		t.Fatal("wrong legacy entry constructor")
	}
	collators := s.MustLoadDict(256)
	id := [32]byte{9}
	collator, err := collators.LoadValueByBytesKey(id[:])
	if err != nil || collator.MustLoadUInt(32) != 0x10364494 || collator.MustLoadUInt(5) != 1 || s.MustLoadUInt(5) != 1 {
		t.Fatal("wrong surviving collator or monitoring shards")
	}
	cleanup := network.sent[1].MustBeginParse()
	if cleanup.MustLoadUInt(32) != 0x32b85a9b || cleanup.BitsLeft() != 0 {
		t.Fatal("incorrect legacy cleanup")
	}

	if err := state.Legacy.Set(cell.BeginCell().MustStoreSlice(pub, 256).EndCell(), registryTestCell(t, &tlb.ValidatorRegistryValidator{Entry: entry})); err != nil {
		t.Fatal(err)
	}
	state.LastCleanup = master.Seqno
	for _, registration := range []struct {
		ids   [][32]byte
		count int
	}{{nil, 0}, {[][32]byte{{9}}, 0}, {[][32]byte{}, 1}} {
		network.sent = nil
		w = NewWatcher(network, WatcherOptions{Keys: key, RegisterCollators: registration.ids}, zerolog.Nop())
		w.update(t.Context(), &watcherUpdate{master: master, registry: state}, now)
		if len(network.sent) != registration.count {
			t.Fatalf("registration %v submitted %d updates, want %d", registration.ids, len(network.sent), registration.count)
		}
		if registration.count == 1 && network.sent[0].RefsNum() != 0 {
			t.Fatal("clear request must carry no new entry")
		}
	}
}
