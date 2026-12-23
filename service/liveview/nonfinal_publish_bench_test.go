package liveview

import (
	"testing"

	"github.com/xssnick/gton/service/storage"

	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

// nonfinalBenchState is a 4-ary state tree of the given depth. Every
// changeEvery-th leaf carries salt, so two trees with different salts share all
// other leaves.
func nonfinalBenchState(depth int, changeEvery uint64, salt uint64) *cell.Cell {
	var leaf uint64
	var build func(remaining int) *cell.Cell
	build = func(remaining int) *cell.Cell {
		if remaining == 0 {
			leaf++
			builder := cell.BeginCell().MustStoreUInt(leaf, 64)
			if leaf%changeEvery == 0 {
				builder.MustStoreUInt(salt, 64)
			}
			return builder.EndCell()
		}

		builder := cell.BeginCell().MustStoreUInt(uint64(remaining), 8)
		for i := 0; i < 4; i++ {
			builder.MustStoreRef(build(remaining - 1))
		}
		return builder.EndCell()
	}

	return build(depth)
}

type nonfinalBenchFixture struct {
	master    storage.BlockState
	shard     storage.BlockState
	artifacts storage.LiveBlockArtifacts
}

// newNonfinalBenchFixture is one shard block over an applied parent: 4096
// leaves, 256 of them rewritten, which makes an update of about 600 new cells.
func newNonfinalBenchFixture(tb testing.TB) nonfinalBenchFixture {
	tb.Helper()

	previous := nonfinalBenchState(6, 16, 0)
	next := nonfinalBenchState(6, 16, 1)
	update := nonfinalTestStateUpdate(tb, previous, next, false)

	masterRoot := cell.BeginCell().MustStoreUInt(0x4d, 16).EndCell()
	master := storage.BlockState{
		Block:         testLiveBlockID(-1, masterchainShard, 900, 0x61),
		StateRootHash: masterRoot.Hash(),
		Cell:          masterRoot,
	}
	shard := storage.BlockState{
		Block:         testLiveBlockID(0, acceptedStateShardID(), acceptedStateAppliedSeqno, 0x60),
		StateRootHash: previous.Hash(),
		Cell:          previous,
	}

	root := cell.BeginCell().MustStoreUInt(0xb10c, 32).EndCell()
	block := ton.BlockIDExt{
		Workchain: 0,
		Shard:     acceptedStateShardID(),
		SeqNo:     acceptedStateAppliedSeqno + 1,
		RootHash:  root.Hash(),
		FileHash:  testLiveBlockID(0, 0, 0, 0x3b).FileHash,
	}

	return nonfinalBenchFixture{
		master: master,
		shard:  shard,
		artifacts: storage.LiveBlockArtifacts{
			Block: block,
			Root:  root,
			Meta: &storage.BlockMeta{
				ID:            block,
				GenUTime:      1_720_000_000,
				StartLT:       100,
				EndLT:         200,
				StateRootHash: next.Hash(),
				PrevRefs:      []ton.BlockIDExt{shard.Block},
			},
			StateUpdate: update,
			// The fixture cells are stand-ins for a block and a ShardState, so
			// the view build, which parses both, is left out.
			AvailabilityOnly: true,
		},
	}
}

func (f nonfinalBenchFixture) store(tb testing.TB) *Store {
	tb.Helper()

	live := New(noopBacking{}, Options{MasterBlockCache: 4, ShardBlockCache: 64, NonFinalEnabled: true, NonFinalCache: 8})
	for _, state := range []storage.BlockState{f.master, f.shard} {
		meta, err := storage.BuildBlockMetaFromState(state)
		if err != nil {
			tb.Fatalf("build the applied block marker: %v", err)
		}
		if err = live.PublishLiveBlockArtifacts(storage.LiveBlockArtifacts{
			Block:           state.Block,
			Meta:            meta,
			State:           &state,
			ArtifactFlushed: true,
			StateFlushed:    true,
		}); err != nil {
			tb.Fatalf("publish the applied block marker: %v", err)
		}
	}
	live.SetLiveCurrentState(&storage.CurrentState{
		Masterchain: f.master,
		Shards: map[storage.ShardKey]storage.BlockState{
			{Workchain: 0, Shard: acceptedStateShardID()}: f.shard,
		},
	})

	return live
}

// BenchmarkNonfinalPublishCertifiedBlock is what the non-final view costs for
// one shard block. "signed" is a block whose final signatures are the first
// thing the view hears of it: the usual case, since an unsigned candidate is
// not published. "notarized-then-signed" is a block published on its
// notarization and listed once its final signatures arrive.
func BenchmarkNonfinalPublishCertifiedBlock(b *testing.B) {
	fixture := newNonfinalBenchFixture(b)

	for _, benchmark := range []struct {
		name  string
		kinds []storage.LiveBlockNonfinalKind
	}{
		{"signed", []storage.LiveBlockNonfinalKind{storage.LiveBlockNonfinalSigned}},
		{"notarized", []storage.LiveBlockNonfinalKind{storage.LiveBlockNonfinalNotarized}},
		{"notarized-then-signed", []storage.LiveBlockNonfinalKind{storage.LiveBlockNonfinalNotarized, storage.LiveBlockNonfinalSigned}},
	} {
		b.Run(benchmark.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				live := fixture.store(b)
				b.StartTimer()

				for _, kind := range benchmark.kinds {
					if err := live.PublishNonfinalBlockArtifacts(fixture.artifacts, kind); err != nil {
						b.Fatalf("publish the block: %v", err)
					}
				}

				b.StopTimer()
				if _, ok := live.nonFinalPending[storage.BlockKey(fixture.artifacts.Block)]; !ok {
					b.Fatal("the block was not published")
				}
				b.StartTimer()
			}
		})
	}
}
