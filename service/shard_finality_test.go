package service

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/xssnick/gton/service/blockproof"
	"github.com/xssnick/gton/service/p2p"
	"github.com/xssnick/tonutils-go/adnl/keys"
	"github.com/xssnick/tonutils-go/tl"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

type shardFinalityFixture struct {
	event      p2p.BroadcastEvent
	info       tlb.BlockHeader
	prev       ton.BlockIDExt
	proof      *cell.Cell
	validators *blockproof.PreparedValidatorSet
}

// newShardFinalityFixture is a recorded shard block signed by one generated
// validator, whose set hash replaces the recorded one in the block header.
func newShardFinalityFixture(t *testing.T) shardFinalityFixture {
	t.Helper()

	raw, err := os.ReadFile("validator/collator/testdata/tvm_replay_fat_block_66519406.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Block struct {
			Seqno     uint32
			Workchain int32
		}
		Data []byte `json:"block_boc_base64"`
	}
	if err = json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	root, err := cell.FromBOC(fixture.Data)
	if err != nil {
		t.Fatal(err)
	}

	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	var recorded tlb.Block
	if err = tlb.LoadFromCell(&recorded, root.MustBeginParse()); err != nil {
		t.Fatal(err)
	}
	validators, err := blockproof.PrepareValidatorSet(recorded.BlockInfo.GenCatchainSeqno, []*tlb.ValidatorAddr{{
		PublicKey: tlb.SigPubKeyED25519{Key: publicKey},
		Weight:    1,
		ADNLAddr:  make([]byte, 32),
	}})
	if err != nil {
		t.Fatal(err)
	}
	root = withValidatorSetHash(t, root, validators.Hash())

	hash := sha256.Sum256(fixture.Data)
	id := ton.BlockIDExt{Workchain: fixture.Block.Workchain, Shard: topShard, SeqNo: fixture.Block.Seqno, RootHash: root.Hash(), FileHash: hash[:]}
	proof, err := blockproof.BroadcastProofRoot(id, root)
	if err != nil {
		t.Fatal(err)
	}
	link, _, err := blockproof.LinkFromRoot(id, proof)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := blockproof.ParseCell(id, link)
	if err != nil {
		t.Fatal(err)
	}
	info := parsed.Block.BlockInfo

	nodeID, err := tl.Hash(keys.PublicKeyED25519{Key: publicKey})
	if err != nil {
		t.Fatal(err)
	}
	payload, err := tl.Serialize(ton.BlockID{RootHash: id.RootHash, FileHash: id.FileHash}, true)
	if err != nil {
		t.Fatal(err)
	}
	dict := cell.NewDict(16)
	value := cell.BeginCell().MustStoreSlice(nodeID, 256).MustStoreUInt(5, 4).MustStoreSlice(ed25519.Sign(privateKey, payload), 512).EndCell()
	if err = dict.Set(cell.BeginCell().MustStoreUInt(0, 16).EndCell(), value); err != nil {
		t.Fatal(err)
	}
	signatures := cell.BeginCell().MustStoreUInt(0x11, 8).MustStoreUInt(uint64(info.GenValidatorListHashShort), 32).
		MustStoreUInt(uint64(info.GenCatchainSeqno), 32).MustStoreUInt(1, 32).MustStoreUInt(1, 64).MustStoreDict(dict).EndCell()

	return shardFinalityFixture{
		event: p2p.BroadcastEvent{
			Block:                id,
			ShardCatchainSeqno:   info.GenCatchainSeqno,
			ShardFinalSignatures: signatures,
			Downloaded:           &p2p.DownloadedBlock{ID: id, Block: root, Proof: link},
		},
		info:       info,
		prev:       parsed.Meta.PrevRefs[0],
		proof:      proof,
		validators: validators,
	}
}

// withValidatorSetHash rewrites gen_validator_list_hash_short, which follows
// 408 bits of fixed-width fields in the block header.
func withValidatorSetHash(t *testing.T, block *cell.Cell, hash uint32) *cell.Cell {
	t.Helper()

	info := block.MustPeekRef(0).MustBeginParse()
	header := cell.BeginCell().MustStoreSlice(info.MustLoadSlice(408), 408)
	info.MustLoadUInt(32)
	header.MustStoreUInt(uint64(hash), 32).MustStoreBuilder(info.MustToCell().ToBuilder())

	body := block.MustBeginParse()
	body.MustLoadRef()

	return cell.BeginCell().
		MustStoreSlice(body.MustLoadSlice(body.BitsLeft()), block.BitsSize()).
		MustStoreRef(header.EndCell()).
		MustStoreBuilder(body.MustToCell().ToBuilder()).
		EndCell()
}

// view is a fresh masterchain view with the given seqno whose registry holds
// the shard at the registered block.
func (f *shardFinalityFixture) view(t *testing.T, seqno uint32, registered ton.BlockIDExt) *shardTopValidationView {
	t.Helper()

	masterchain := testBlockID(-1, topShard, seqno)
	if seqno == f.info.MasterRef.SeqNo {
		masterchain.RootHash = f.info.MasterRef.RootHash
		masterchain.FileHash = f.info.MasterRef.FileHash
	}
	view := testShardTopRegistryView(t, masterchain, f.info.VertSeqNo, registered)
	view.masterchain.Parsed.GenUTime = uint32(time.Now().Unix())
	view.validatorSets = map[shardTopValidatorCacheKey]*blockproof.PreparedValidatorSet{
		{
			workchain:     f.event.Block.Workchain,
			shard:         f.event.Block.Shard,
			catchainSeqno: f.info.GenCatchainSeqno,
		}: f.validators,
	}

	return view
}

func TestGenerateShardTopFromDownloadedFinalityProof(t *testing.T) {
	fixture := newShardFinalityFixture(t)
	event, info, proof := fixture.event, fixture.info, fixture.proof
	id := event.Block

	var coordinator SyncCoordinator
	desc, err := coordinator.shardFinalityDescription(context.Background(), event, 1)
	if err != nil {
		t.Fatal(err)
	}
	checked, err := p2p.ParseShardTopBlockDescription(id, int32(info.GenCatchainSeqno), desc)
	if err != nil {
		t.Fatal(err)
	}
	if len(checked.Description.Chain) != 1 || !checked.Description.Chain[0].Block.Equals(&id) || checked.Description.Chain[0].TopBlockProof.HashKey() != proof.HashKey() {
		t.Fatal("top descriptor does not contain the finalized block's proof link")
	}
}

type discardShardTopObserver struct{}

func (discardShardTopObserver) ObserveShardTopBlockDescription(context.Context, *p2p.ShardBlockDescription, *cell.Cell) error {
	return nil
}

// A description the registry can already anchor is built at once. A failure is
// retried only while the view is older than the block's masterchain reference.
func TestGenerateShardFinalityAgainstMasterchainView(t *testing.T) {
	fixture := newShardFinalityFixture(t)
	reference := fixture.info.MasterRef.SeqNo

	distant := *fixture.prev.Copy()
	distant.SeqNo = fixture.event.Block.SeqNo - maxShardTopDescriptionChain - 1

	// Only another workchain is registered, so the target resolves to nothing.
	unknown := *fixture.prev.Copy()
	unknown.Workchain++

	tests := []struct {
		name       string
		seqno      uint32
		registered ton.BlockIDExt
		rotated    bool
		wantErr    bool
		wantRetry  bool
	}{
		{name: "current view", seqno: reference, registered: fixture.prev},
		{name: "older view with a usable registry", seqno: reference - 1, registered: fixture.prev},
		{name: "long chain, current view", seqno: reference, registered: distant, wantErr: true},
		{name: "long chain, older view", seqno: reference - 1, registered: distant, wantErr: true, wantRetry: true},
		{name: "unresolved registry, current view", seqno: reference, registered: unknown, wantErr: true},
		{name: "unresolved registry, older view", seqno: reference - 1, registered: unknown, wantErr: true, wantRetry: true},
		{name: "unknown validators, current view", seqno: reference, registered: fixture.prev, rotated: true, wantErr: true},
		{name: "unknown validators, older view", seqno: reference - 1, registered: fixture.prev, rotated: true, wantErr: true, wantRetry: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			view := fixture.view(t, test.seqno, test.registered)
			if test.rotated {
				for key := range view.validatorSets {
					view.validatorSets[key] = &blockproof.PreparedValidatorSet{}
				}
			}
			coordinator := SyncCoordinator{shardTopObserver: discardShardTopObserver{}}
			coordinator.broadcastValidatorCache.shardTopView = view

			event, publishSigned := fixture.event, false
			err := coordinator.generateShardFinality(t.Context(), &event, &publishSigned)
			if (err != nil) != test.wantErr || errors.Is(err, p2p.ErrBroadcastSignatureRetryable) != test.wantRetry {
				t.Fatalf("error = %v, want error %t, retryable %t", err, test.wantErr, test.wantRetry)
			}
			if (event.ShardDescription != nil) == test.wantErr {
				t.Fatalf("description built = %t, want %t", event.ShardDescription != nil, !test.wantErr)
			}
		})
	}
}
