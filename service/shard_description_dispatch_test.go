package service

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rs/zerolog"
	"github.com/xssnick/gton/service/blocksync"
	"github.com/xssnick/gton/service/p2p"
	"github.com/xssnick/gton/service/storage"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

type shardDescriptionTestSource struct {
	events chan p2p.BroadcastEvent
}

func (s *shardDescriptionTestSource) Events() <-chan p2p.BroadcastEvent { return s.events }

func (s *shardDescriptionTestSource) DownloadBlockFull(context.Context, ton.BlockIDExt) (*p2p.DownloadedBlock, error) {
	return nil, storage.ErrNotFound
}

func (s *shardDescriptionTestSource) DownloadNextBlockFull(context.Context, ton.BlockIDExt) (*p2p.DownloadedBlock, error) {
	return nil, storage.ErrNotFound
}

type recordingShardTopObserver struct {
	blocks chan ton.BlockIDExt
}

func (o recordingShardTopObserver) ObserveShardTopBlockDescription(_ context.Context, description *p2p.ShardBlockDescription, _ *cell.Cell) error {
	o.blocks <- description.Block
	return nil
}

// Finalities of many shards wait for the masterchain block they refer to. They
// must not hold back a description that is ready, and are built as soon as the
// view reaches that block.
func TestWaitingShardFinalitiesDoNotBlockTheProcessor(t *testing.T) {
	fixture := newShardFinalityFixture(t)
	unknown := *fixture.prev.Copy()
	unknown.Workchain++

	store := openTestPebbleStorage(t)
	node, err := p2p.New(p2p.Options{PeerStorage: store, StateArtifactStorage: store, StateFilesDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}

	synctest.Test(t, func(t *testing.T) {
		log := zerolog.Nop()
		source := &shardDescriptionTestSource{events: make(chan p2p.BroadcastEvent, 32)}
		observer := recordingShardTopObserver{blocks: make(chan ton.BlockIDExt, 4)}
		coordinator := &SyncCoordinator{
			log:                     log,
			node:                    node,
			blockSync:               blocksync.New(&log, source),
			shardTopObserver:        observer,
			shardDescriptionHints:   map[storage.BlockRootHash]shardDescriptionHint{},
			shardDescriptionWake:    make(chan struct{}, 1),
			maintenance:             &MaintenanceRunner{maintenanceWake: make(chan struct{}, 1)},
			broadcastValidatorCache: broadcastValidatorCache{shardTopViewAdvanced: make(chan struct{}, 1)},
		}
		reference := fixture.info.MasterRef.SeqNo
		if _, err := coordinator.broadcastValidatorCache.putShardTopView(fixture.view(t, reference-1, unknown)); err != nil {
			t.Fatal(err)
		}

		ctx, cancel := context.WithCancel(t.Context())
		coordinator.blockSync.Start(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			coordinator.runShardDescriptionProcessor(ctx)
		}()
		defer func() {
			cancel()
			<-done
			coordinator.blockSync.Wait()
		}()

		// The recorded block is the real one, the others only occupy the processor.
		source.events <- fixture.event
		for i := range 12 {
			event := fixture.event
			event.Block = *fixture.event.Block.Copy()
			event.Block.RootHash[0] ^= byte(i + 1)
			event.ShardCatchainSeqno += uint32(i + 1)
			source.events <- event
		}
		synctest.Wait()

		ready := *fixture.event.Block.Copy()
		ready.RootHash[1] ^= 0xff
		source.events <- p2p.BroadcastEvent{
			Kind:                 "tonNode.newShardBlockBroadcast",
			Block:                ready,
			ShardDescription:     &p2p.ShardBlockDescription{Block: ready},
			ShardDescriptionRoot: cell.BeginCell().EndCell(),
		}
		synctest.Wait()
		select {
		case block := <-observer.blocks:
			if !block.Equals(&ready) {
				t.Fatalf("observed %s before the ready description", storage.FormatBlockRef(block))
			}
		default:
			t.Fatal("ready description waits behind finalities that wait for the masterchain view")
		}

		time.Sleep(1100 * time.Millisecond)
		if _, err := coordinator.broadcastValidatorCache.putShardTopView(fixture.view(t, reference, fixture.prev)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case block := <-observer.blocks:
			if !block.Equals(&fixture.event.Block) {
				t.Fatalf("observed %s instead of the finalized block", storage.FormatBlockRef(block))
			}
		default:
			t.Fatal("finality was not built when the view reached its masterchain reference")
		}
	})
}

func TestWaitShardFinalityKeepsBlocksAboveRegisteredTop(t *testing.T) {
	finality := func(shard int64, seqno uint32) *shardFinality {
		block := testBlockID(0, shard, seqno)
		return &shardFinality{
			event: p2p.BroadcastEvent{Block: block},
			group: shardFinalityGroup{shard: storage.ShardKeyFromBlock(block)},
		}
	}

	waiting := []*shardFinality{finality(topShard, 5)}
	for seqno := uint32(10); seqno <= 20; seqno++ {
		waiting = waitShardFinality(waiting, finality(topShard>>1, seqno))
	}
	// An attempt that ends late must not bring an already covered block back.
	waiting = waitShardFinality(waiting, finality(topShard>>1, 12))

	want := []uint32{5, 13, 14, 15, 16, 17, 18, 19, 20}
	if len(waiting) != len(want) {
		t.Fatalf("%d finalities wait, want %d", len(waiting), len(want))
	}
	for i := range want {
		if waiting[i].event.Block.SeqNo != want[i] {
			t.Fatalf("finality %d has seqno %d, want %d", i, waiting[i].event.Block.SeqNo, want[i])
		}
	}
}
