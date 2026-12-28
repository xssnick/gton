package liveview

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/xssnick/gton/service/storage"

	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

// The collator reads a predecessor's block root next to its state, so a
// non-final publication keeps the decoded root for as long as it is published.
// A notarized block is the predecessor consensus reads here most often.
func TestNonfinalBlockRootLivesUntilCurrentStateCoversBlock(t *testing.T) {
	live, _ := acceptedStateStore(t, Options{
		MasterBlockCache: 4,
		ShardBlockCache:  64,
		NonFinalEnabled:  true,
		NonFinalCache:    64,
	})
	fixture := newAcceptedBlockFixture(t, acceptedStateAppliedSeqno+1, 0xa1)
	previous := testLiveBlockID(0, acceptedStateShardID(), acceptedStateAppliedSeqno, 0x60)
	artifacts := fixture.ingestArtifacts(t, appliedShardTopState(0x60), previous)

	if err := live.PublishNonfinalBlockArtifacts(artifacts, storage.LiveBlockNonfinalNotarized); err != nil {
		t.Fatalf("publish non-final block: %v", err)
	}
	root, err := live.BlockRoot(context.Background(), fixture.block)
	if err != nil {
		t.Fatalf("read non-final block root: %v", err)
	}
	if root != fixture.root {
		t.Fatal("live view did not retain the decoded block root")
	}

	advanceAppliedShardTop(t, live, fixture.block.SeqNo, 901, 0xa2)

	live.mu.RLock()
	retained := live.blocks[storage.BlockKey(fixture.block)]
	live.mu.RUnlock()
	if retained != nil {
		t.Fatal("block root remained live after current state covered its slot")
	}
	if _, err = live.BlockRoot(context.Background(), fixture.block); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("released block root error = %v, want ErrNotFound", err)
	}
}

func BenchmarkPromoteNonfinalWaitingBlockedBlock(b *testing.B) {
	live, _ := testNonfinalBlockedBlock(b, 5)

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		live.promoteNonfinalWaiting()
	}
}

// A waiting block is promoted under every certificate kind it was published
// with while it waited, whichever arrived first.
func TestNonfinalWaitingBlockKeepsEveryCertificateKind(t *testing.T) {
	live, artifacts := testNonfinalBlockedBlock(t, 0)
	key := storage.BlockKey(artifacts.Block)

	if got := live.nonFinalWaiting[key].kind; got != storage.LiveBlockNonfinalNotarized {
		t.Fatalf("waiting kind = %d, want notarized", got)
	}
	if err := live.PublishNonfinalBlockArtifacts(artifacts, storage.LiveBlockNonfinalSigned); err != nil {
		t.Fatalf("publish final signatures of the waiting block: %v", err)
	}
	if got := live.nonFinalWaiting[key].kind; got != storage.LiveBlockNonfinalNotarized|storage.LiveBlockNonfinalSigned {
		t.Fatalf("waiting kind = %d, want notarized and signed", got)
	}
	if len(live.nonFinalWaiting) != 1 {
		t.Fatalf("waiting blocks = %d, want one entry for the block", len(live.nonFinalWaiting))
	}
}

func testNonfinalBlockedBlock(tb testing.TB, depth int) (*Store, storage.LiveBlockArtifacts) {
	tb.Helper()

	update := testNonfinalMerkleUpdate(tb, depth)
	root := cell.BeginCell().MustStoreUInt(0x7a, 8).EndCell()
	block := ton.BlockIDExt{
		Workchain: 0,
		Shard:     masterchainShard,
		SeqNo:     12,
		RootHash:  root.Hash(),
		FileHash:  bytes.Repeat([]byte{0x7b}, 32),
	}
	previous := testNonfinalIndexBlock(11, masterchainShard)
	artifacts := storage.LiveBlockArtifacts{
		Block:       block,
		Root:        root,
		StateUpdate: update,
		Meta: &storage.BlockMeta{
			ID:            block,
			PrevRefs:      []ton.BlockIDExt{previous},
			StateRootHash: bytes.Repeat([]byte{0x7c}, 32),
		},
	}

	live := New(noopBacking{}, Options{
		MasterBlockCache: 8,
		ShardBlockCache:  8,
		NonFinalEnabled:  true,
		NonFinalCache:    8,
	})
	if err := live.PublishNonfinalBlockArtifacts(artifacts, storage.LiveBlockNonfinalNotarized); err != nil {
		tb.Fatalf("publish blocked block: %v", err)
	}
	if _, ok := live.nonFinalWaiting[storage.BlockKey(block)]; !ok {
		tb.Fatal("blocked block was not remembered")
	}
	return live, artifacts
}

func testNonfinalMerkleUpdate(tb testing.TB, depth int) *cell.Cell {
	tb.Helper()

	var value uint64
	var build func(int, uint64) *cell.Cell
	build = func(remaining int, salt uint64) *cell.Cell {
		value++
		builder := cell.BeginCell().MustStoreUInt(value^salt, 64)
		if remaining > 0 {
			for i := 0; i < 4; i++ {
				builder.MustStoreRef(build(remaining-1, salt))
			}
		}
		return builder.EndCell()
	}

	from := build(depth, 0)
	to := build(depth, 1<<63)
	update, err := cell.CreateMerkleUpdate(from, to)
	if err != nil {
		tb.Fatalf("create merkle update: %v", err)
	}
	return update
}
