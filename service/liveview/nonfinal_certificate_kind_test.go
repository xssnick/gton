package liveview

import (
	"context"
	"errors"
	"testing"

	"github.com/xssnick/gton/service/storage"

	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

func nonfinalTestListing(t *testing.T, live *Store) []ton.BlockIDExt {
	t.Helper()

	signed, candidates := live.NonfinalPendingShardBlocks(nil)
	if len(candidates) != 0 {
		t.Fatalf("pending candidates = %+v, want none", candidates)
	}

	return signed
}

// A block is published only under the certificate that covers it. An unsigned
// candidate has none, so there is no kind to publish it under, and it is
// neither listed nor readable (reference: add_cached_block_data stores no
// candidate data and builds no candidate state).
func TestNonfinalStoreRefusesBlockWithoutCertificateKind(t *testing.T) {
	live, _ := acceptedStateStore(t, Options{MasterBlockCache: 4, ShardBlockCache: 64, NonFinalEnabled: true, NonFinalCache: 8})
	fixture := newAcceptedBlockFixture(t, acceptedStateAppliedSeqno+1, 0xb1)
	previous := testLiveBlockID(0, acceptedStateShardID(), acceptedStateAppliedSeqno, 0x60)
	artifacts := fixture.ingestArtifacts(t, appliedShardTopState(0x60), previous)

	// 4 is the first bit no certificate kind uses.
	for _, kind := range []storage.LiveBlockNonfinalKind{0, 4, storage.LiveBlockNonfinalSigned | 4} {
		if err := live.PublishNonfinalBlockArtifacts(artifacts, kind); !errors.Is(err, errInvalidNonfinalKind) {
			t.Fatalf("kind %d: publish error = %v, want errInvalidNonfinalKind", kind, err)
		}
	}

	if _, err := live.BlockState(context.Background(), fixture.block); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("unsigned block state error = %v, want ErrNotFound", err)
	}
	if signed := nonfinalTestListing(t, live); len(signed) != 0 {
		t.Fatalf("unsigned block is listed: %+v", signed)
	}
	if len(live.nonFinalPending) != 0 || len(live.nonFinalWaiting) != 0 {
		t.Fatalf("unsigned block is retained: pending=%d waiting=%d", len(live.nonFinalPending), len(live.nonFinalWaiting))
	}
}

// A notarized block is an ancestor a later final certificate finalizes. Its
// state is published, because the next block's state is built on it and
// consensus reads it back before the masterchain commit, but the listing
// carries only blocks with a final signature set (reference
// process_accepted_nonfinal_block: sig_set->is_final()).
func TestNonfinalNotarizedBlockIsPublishedUnlisted(t *testing.T) {
	live, _ := acceptedStateStore(t, Options{MasterBlockCache: 4, ShardBlockCache: 64, NonFinalEnabled: true, NonFinalCache: 8})
	previous := testLiveBlockID(0, acceptedStateShardID(), acceptedStateAppliedSeqno, 0x60)

	parent := newAcceptedBlockFixture(t, acceptedStateAppliedSeqno+1, 0xc1)
	if err := live.PublishNonfinalBlockArtifacts(parent.ingestArtifacts(t, appliedShardTopState(0x60), previous), storage.LiveBlockNonfinalNotarized); err != nil {
		t.Fatalf("publish the notarized parent: %v", err)
	}
	state, err := live.BlockState(context.Background(), parent.block)
	if err != nil {
		t.Fatalf("notarized parent state: %v", err)
	}
	if state.Cell.HashKey() != parent.state.HashKey() {
		t.Fatal("notarized parent state is not the state its update names")
	}
	if signed := nonfinalTestListing(t, live); len(signed) != 0 {
		t.Fatalf("notarized block is listed: %+v", signed)
	}

	// The finally signed child is built on the notarized parent's state.
	child := newAcceptedBlockFixture(t, acceptedStateAppliedSeqno+2, 0xc2)
	if err = live.PublishNonfinalBlockArtifacts(child.ingestArtifacts(t, parent.state, parent.block), storage.LiveBlockNonfinalSigned); err != nil {
		t.Fatalf("publish the signed child: %v", err)
	}
	if _, err = live.BlockState(context.Background(), child.block); err != nil {
		t.Fatalf("signed child state: %v", err)
	}
	signed := nonfinalTestListing(t, live)
	if len(signed) != 1 || !blockIDEqual(signed[0], child.block) {
		t.Fatalf("listed blocks = %+v, want the signed child alone", signed)
	}

	// Final signatures for the parent arrive later: the kind is merged into the
	// published block, nothing is rebuilt.
	published := live.blocks[storage.BlockKey(parent.block)]
	if err = live.PublishNonfinalBlockArtifacts(parent.ingestArtifacts(t, appliedShardTopState(0x60), previous), storage.LiveBlockNonfinalSigned); err != nil {
		t.Fatalf("publish the parent's final signatures: %v", err)
	}
	if live.blocks[storage.BlockKey(parent.block)] != published {
		t.Fatal("final signatures rebuilt an already published block")
	}
	signed = nonfinalTestListing(t, live)
	if len(signed) != 2 || !blockIDEqual(signed[0], parent.block) || !blockIDEqual(signed[1], child.block) {
		t.Fatalf("listed blocks = %+v, want parent and child", signed)
	}
}

// A signed block whose parent has no published state is not built on anything
// else: it waits, unlisted and unreadable, until a certificate-covered parent
// arrives.
func TestNonfinalSignedBlockWaitsForCertificateCoveredParent(t *testing.T) {
	live, _ := acceptedStateStore(t, Options{MasterBlockCache: 4, ShardBlockCache: 64, NonFinalEnabled: true, NonFinalCache: 8})
	previous := testLiveBlockID(0, acceptedStateShardID(), acceptedStateAppliedSeqno, 0x60)

	parent := newAcceptedBlockFixture(t, acceptedStateAppliedSeqno+1, 0xd1)
	child := newAcceptedBlockFixture(t, acceptedStateAppliedSeqno+2, 0xd2)
	childArtifacts := child.ingestArtifacts(t, parent.state, parent.block)

	if err := live.PublishNonfinalBlockArtifacts(childArtifacts, storage.LiveBlockNonfinalSigned); err != nil {
		t.Fatalf("publish the signed child: %v", err)
	}
	if _, err := live.BlockState(context.Background(), child.block); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("child state before its parent = %v, want ErrNotFound", err)
	}
	if signed := nonfinalTestListing(t, live); len(signed) != 0 {
		t.Fatalf("child listed before its parent: %+v", signed)
	}

	if err := live.PublishNonfinalBlockArtifacts(parent.ingestArtifacts(t, appliedShardTopState(0x60), previous), storage.LiveBlockNonfinalNotarized); err != nil {
		t.Fatalf("publish the notarized parent: %v", err)
	}
	if _, err := live.BlockState(context.Background(), child.block); err != nil {
		t.Fatalf("child state after its parent: %v", err)
	}
	signed := nonfinalTestListing(t, live)
	if len(signed) != 1 || !blockIDEqual(signed[0], child.block) {
		t.Fatalf("listed blocks = %+v, want the signed child alone", signed)
	}
}

// An update the publisher extracted from a certificate-covered block is taken
// as the block spells it. The standalone walk is the cost the certificate
// saves, so the parse must not read the update at all.
func TestNonfinalParseDoesNotWalkPublisherUpdate(t *testing.T) {
	sourceChild := cell.BeginCell().MustStoreUInt(0xa1, 8).EndCell()
	parentState := cell.BeginCell().MustStoreUInt(0xa2, 8).MustStoreRef(sourceChild).EndCell()
	record, err := storage.PrepareEncodedCellRecordFromCellMetadata(parentState, parentState.GetMetadata())
	if err != nil {
		t.Fatalf("prepare the parent state record: %v", err)
	}
	loads := 0
	lazyParentState, err := storage.LazyCellRecord(storage.DecodeCellRecordTrusted(record.Hash[:], record.Data), func(cell.Hash) (*cell.Cell, error) {
		loads++
		return sourceChild, nil
	})
	if err != nil {
		t.Fatalf("build the lazy parent state: %v", err)
	}
	nextState := cell.BeginCell().MustStoreUInt(0xa3, 8).EndCell()
	update, err := cell.CreateMerkleUpdate(lazyParentState, nextState)
	if err != nil {
		t.Fatalf("create the state update: %v", err)
	}

	root := cell.BeginCell().MustStoreUInt(0x91, 8).EndCell()
	block := testLiveBlockID(0, acceptedStateShardID(), 12, 0x92)
	block.RootHash = root.Hash()
	nextHash := nextState.HashKey()
	parsed, err := nonfinalParseStateUpdate(storage.LiveBlockArtifacts{
		Block:       block,
		Root:        root,
		StateUpdate: update,
		Meta:        &storage.BlockMeta{ID: block, StateRootHash: nextHash[:]},
	})
	if err != nil {
		t.Fatalf("parse the publisher update: %v", err)
	}
	if parsed.update != update {
		t.Fatal("parse replaced the publisher update")
	}
	if loads != 0 {
		t.Fatalf("parse loaded %d cells of the publisher update, want none", loads)
	}

	// The control: the standalone check does read that cell, so a walk on the
	// parse path above would have been counted.
	if _, err = storage.ValidateStateUpdateWithoutParent(update); err != nil {
		t.Fatalf("standalone check of the update: %v", err)
	}
	if loads == 0 {
		t.Fatal("the fixture does not observe a walk of the update")
	}
}
