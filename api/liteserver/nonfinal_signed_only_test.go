package liteserver

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/xssnick/gton/service/blockproof"
	"github.com/xssnick/gton/service/liveview"
	"github.com/xssnick/gton/service/storage"

	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

// candidateReportingStore answers the pending listing the way a store did
// while unsigned candidates were still published.
type candidateReportingStore struct {
	fakeStore
	signed     []ton.BlockIDExt
	candidates []ton.BlockIDExt
}

func (s *candidateReportingStore) NonfinalPendingShardBlocks(*storage.ShardKey) ([]ton.BlockIDExt, []ton.BlockIDExt) {
	return s.signed, s.candidates
}

// The response keeps its candidates vector for the wire format and never fills
// it, whatever the store reports (reference
// get_pending_shard_blocks_for_litequery).
func TestHandleNonfinalPendingShardBlocksNeverServesCandidates(t *testing.T) {
	signed := testBlockIDForRoot(0, masterchainShard, 11, cell.BeginCell().MustStoreUInt(0x51, 8).EndCell())
	candidate := testBlockIDForRoot(0, masterchainShard, 12, cell.BeginCell().MustStoreUInt(0x52, 8).EndCell())

	srv := testServer(&candidateReportingStore{
		signed:     []ton.BlockIDExt{signed},
		candidates: []ton.BlockIDExt{candidate},
	})
	srv.nonFinal = true

	resp := srv.handleQuery(context.Background(), ton.NonfinalGetPendingShardBlocks{})
	blocks, ok := resp.(ton.NonfinalPendingShardBlocks)
	if !ok {
		t.Fatalf("response type = %T, want ton.NonfinalPendingShardBlocks: %+v", resp, resp)
	}
	if len(blocks.SignedBlocks) != 1 || !blockproof.BlockIDEqual(*blocks.SignedBlocks[0], signed) {
		t.Fatalf("signed blocks = %+v, want the signed block", blocks.SignedBlocks)
	}
	if blocks.Candidates == nil || len(blocks.Candidates) != 0 {
		t.Fatalf("candidates = %+v, want an empty vector", blocks.Candidates)
	}
}

// Only a final signature set lists a block. A notarized block still gets its
// state, because the finally signed block after it is built on that state, and
// it is listed once its own final signatures arrive.
func TestHandleNonfinalPendingShardBlocksListsFinalSignaturesOnly(t *testing.T) {
	live, base := testNonfinalLiveStoreWithCurrent(t)

	parentState := cell.BeginCell().MustStoreUInt(0x61, 8).EndCell()
	parent := testNonfinalArtifact(t, 0, masterchainShard, 11, parentState, base.Block)
	childState := cell.BeginCell().MustStoreUInt(0x62, 8).EndCell()
	child := testNonfinalArtifact(t, 0, masterchainShard, 12, childState, parent.Block)

	if err := live.PublishNonfinalBlockArtifacts(parent, storage.LiveBlockNonfinalNotarized); err != nil {
		t.Fatalf("publish notarized parent: %v", err)
	}
	if err := live.PublishNonfinalBlockArtifacts(child, storage.LiveBlockNonfinalSigned); err != nil {
		t.Fatalf("publish signed child: %v", err)
	}

	srv := testServer(live)
	srv.nonFinal = true
	listed := func() ton.NonfinalPendingShardBlocks {
		t.Helper()

		resp := srv.handleQuery(context.Background(), ton.NonfinalGetPendingShardBlocks{Mode: 1, WC: 0, Shard: masterchainShard})
		blocks, ok := resp.(ton.NonfinalPendingShardBlocks)
		if !ok {
			t.Fatalf("response type = %T, want ton.NonfinalPendingShardBlocks: %+v", resp, resp)
		}
		if len(blocks.Candidates) != 0 {
			t.Fatalf("candidates = %+v, want none", blocks.Candidates)
		}

		return blocks
	}

	blocks := listed()
	if len(blocks.SignedBlocks) != 1 || !blockproof.BlockIDEqual(*blocks.SignedBlocks[0], child.Block) {
		t.Fatalf("signed blocks = %+v, want the finally signed child alone", blocks.SignedBlocks)
	}
	for _, block := range []ton.BlockIDExt{parent.Block, child.Block} {
		if _, err := live.BlockState(context.Background(), block); err != nil {
			t.Fatalf("state of %s: %v", storage.FormatBlockRef(block), err)
		}
	}

	if err := live.PublishNonfinalBlockArtifacts(parent, storage.LiveBlockNonfinalSigned); err != nil {
		t.Fatalf("publish the parent's final signatures: %v", err)
	}
	blocks = listed()
	if len(blocks.SignedBlocks) != 2 ||
		!blockproof.BlockIDEqual(*blocks.SignedBlocks[0], parent.Block) ||
		!blockproof.BlockIDEqual(*blocks.SignedBlocks[1], child.Block) {
		t.Fatalf("signed blocks = %+v, want parent and child", blocks.SignedBlocks)
	}
}

// A block no certificate covers has no kind to be published under, so it is
// neither listed nor readable, and nothing is built on it.
func TestLiveStoreNonfinalRefusesBlockWithoutCertificateKind(t *testing.T) {
	live, base := testNonfinalLiveStoreWithCurrent(t)

	candidateState := cell.BeginCell().MustStoreUInt(0x71, 8).EndCell()
	candidate := testNonfinalArtifact(t, 0, masterchainShard, 11, candidateState, base.Block)
	if err := live.PublishNonfinalBlockArtifacts(candidate, 0); err == nil {
		t.Fatal("a block without a certificate kind was published")
	}

	if _, err := live.BlockState(context.Background(), candidate.Block); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("unsigned block state err = %v, want ErrNotFound", err)
	}
	if signed := testNonfinalSignedPending(t, live); len(signed) != 0 {
		t.Fatalf("unsigned block became visible: signed=%+v", signed)
	}

	// Its signed successor waits for a parent state instead of being built on
	// a state nobody vouched for.
	successor := testNonfinalArtifact(t, 0, masterchainShard, 12, cell.BeginCell().MustStoreUInt(0x72, 8).EndCell(), candidate.Block)
	if err := live.PublishNonfinalBlockArtifacts(successor, storage.LiveBlockNonfinalSigned); err != nil {
		t.Fatalf("publish signed successor: %v", err)
	}
	if _, err := live.BlockState(context.Background(), successor.Block); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("successor state err = %v, want ErrNotFound", err)
	}
	if signed := testNonfinalSignedPending(t, live); len(signed) != 0 {
		t.Fatalf("successor of an unpublished block became visible: signed=%+v", signed)
	}
}

// The account handler answers from a signed non-final block by its exact id,
// with the state rebuilt from the block's own update.
func TestHandlersServeSignedNonfinalBlockState(t *testing.T) {
	store := &fakeLazyCellStore{cells: map[cell.Hash]*cell.Cell{}}
	live := NewLiveStore(store, liveview.Options{
		MasterBlockCache: 8,
		ShardBlockCache:  8,
		NonFinalEnabled:  true,
		NonFinalCache:    8,
	})

	master := testNonfinalArtifact(t, masterchainID, masterchainShard, 100, cell.BeginCell().MustStoreUInt(0x01, 8).EndCell())
	master.Meta.GenUTime = 1000
	if err := live.PublishLiveBlockArtifacts(master); err != nil {
		t.Fatalf("publish master: %v", err)
	}

	accountID := bytes.Repeat([]byte{0x12}, 32)
	baseStateBlock := ton.BlockIDExt{Workchain: 0, Shard: masterchainShard, SeqNo: 10}
	baseState, _ := testShardStateWithAccount(t, baseStateBlock, accountID)
	baseCells, err := storage.PrepareReachableStateCells(baseState)
	if err != nil {
		t.Fatalf("collect base state cells: %v", err)
	}
	testNonfinalStoreStateCellRecords(t, store, baseCells)
	baseBlock, baseRoot := testBlockForState(t, 0, masterchainShard, 10, baseState)
	baseStateHash := baseState.Hash(0)
	base := storage.LiveBlockArtifacts{
		Block:     baseBlock,
		Root:      baseRoot,
		BlockData: testBlockBOC(baseRoot),
		Meta: &storage.BlockMeta{
			ID:            baseBlock,
			StateRootHash: bytes.Clone(baseStateHash),
		},
		State: &storage.BlockState{
			Block:         baseBlock,
			StateRootHash: bytes.Clone(baseStateHash),
			Cell:          baseState,
		},
	}
	if err = live.PublishLiveBlockArtifacts(base); err != nil {
		t.Fatalf("publish base: %v", err)
	}
	live.SetLiveCurrentState(&storage.CurrentState{
		Masterchain: *storage.CloneBlockState(master.State),
		Shards: map[storage.ShardKey]storage.BlockState{
			storage.ShardKeyFromBlock(base.Block): *storage.CloneBlockState(base.State),
		},
	})

	readSet := cell.NewReadSet(baseState)
	nextStateBlock := ton.BlockIDExt{Workchain: 0, Shard: masterchainShard, SeqNo: 11}
	nextState, wantAccount := testShardStateWithAccount(t, nextStateBlock, accountID)
	nextState = testNonfinalStateWithTracedRootRefs(t, nextState, readSet.Root())
	update, err := readSet.CreateMerkleUpdate(nextState)
	if err != nil {
		t.Fatalf("create merkle update: %v", err)
	}
	pendingBlock, pendingRoot := testNonfinalBlockForStateUpdate(t, 11, baseBlock, update)
	if err = live.PublishNonfinalBlockArtifacts(storage.LiveBlockArtifacts{
		Block:     pendingBlock,
		Root:      pendingRoot,
		BlockData: testBlockBOC(pendingRoot),
	}, storage.LiveBlockNonfinalSigned); err != nil {
		t.Fatalf("publish signed pending: %v", err)
	}

	srv := testServer(live)
	srv.nonFinal = true

	resp := srv.handleQuery(context.Background(), ton.NonfinalGetPendingShardBlocks{})
	blocks, ok := resp.(ton.NonfinalPendingShardBlocks)
	if !ok {
		t.Fatalf("response type = %T, want ton.NonfinalPendingShardBlocks: %+v", resp, resp)
	}
	if len(blocks.SignedBlocks) != 1 || !blockproof.BlockIDEqual(*blocks.SignedBlocks[0], pendingBlock) {
		t.Fatalf("signed blocks = %+v, want the pending block", blocks.SignedBlocks)
	}

	resp = srv.handleQuery(context.Background(), ton.GetAccountState{
		ID:      blocks.SignedBlocks[0],
		Account: ton.AccountID{Workchain: 0, ID: accountID},
	})
	accountState, ok := resp.(ton.AccountState)
	if !ok {
		t.Fatalf("response type = %T, want ton.AccountState: %+v", resp, resp)
	}
	if !blockproof.BlockIDEqual(*accountState.Shard, pendingBlock) {
		t.Fatalf("account state shard = %s, want the pending block", storage.FormatBlockRef(*accountState.Shard))
	}
	if accountState.State.HashKey() != wantAccount.HashKey() {
		t.Fatal("returned account state hash mismatch")
	}
}
