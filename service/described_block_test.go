package service

import (
	"context"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xssnick/gton/service/p2p"
	"github.com/xssnick/gton/service/storage"

	"github.com/rs/zerolog"
	"github.com/xssnick/tonutils-go/ton"
)

// describedBlockTestStore answers the first next-block lookup with an id only,
// which the node uses as a description, and the later ones with the real block.
type describedBlockTestStore struct {
	testStorage
	described ton.BlockIDExt
	target    ton.BlockIDExt
	next      *storage.ServedBlockFull
	exact     atomic.Int32
	lookups   atomic.Int32
}

func (s *describedBlockTestStore) LookupBlockBySeqNo(context.Context, storage.BlockSeqRef) (ton.BlockIDExt, error) {
	return ton.BlockIDExt{}, storage.ErrNotFound
}

func (s *describedBlockTestStore) BlockFull(context.Context, ton.BlockIDExt) (*storage.ServedBlockFull, error) {
	s.exact.Add(1)
	return nil, storage.ErrNotFound
}

func (s *describedBlockTestStore) NextBlockFull(_ context.Context, prev ton.BlockIDExt) (*storage.ServedBlockFull, error) {
	if prev.Equals(&s.described) {
		return &storage.ServedBlockFull{ID: s.target}, nil
	}
	if prev.SeqNo+1 != s.next.ID.SeqNo {
		return nil, storage.ErrNotFound
	}
	if s.lookups.Add(1) == 1 {
		return &storage.ServedBlockFull{ID: s.described}, nil
	}
	return s.next, nil
}

func newDescribedBlockTestService(t *testing.T) (*SyncCoordinator, *describedBlockTestStore, ton.BlockIDExt) {
	t.Helper()

	fixture, current := newHardforkProofFixture(t)
	store := &describedBlockTestStore{
		described: testMasterBlockID(fixture.ID.SeqNo),
		target:    testMasterBlockID(fixture.ID.SeqNo + 1),
		next:      &storage.ServedBlockFull{ID: fixture.ID, Block: fixture.BlockBOC, Proof: fixture.ProofBOC},
	}
	node := newServiceTestNodeWithStorage(t, store)
	configureTestHardfork(t, node, fixture.ID)

	// The overlay of a started node without peers: every query waits for its own
	// timeout, and the canceled run context keeps discovery from starting.
	runCtx, cancel := context.WithCancel(context.Background())
	cancel()
	value := reflect.ValueOf(node).Elem()
	setUnexportedReflectValue(testReflectField(t, value, "zeroStateFileHash"), reflect.ValueOf(make([]byte, 32)))
	setUnexportedReflectValue(testReflectField(t, value, "runCtx"), reflect.ValueOf(&runCtx).Elem())

	svc := newMasterchainQueueTestService()
	svc.log = zerolog.Nop()
	svc.node = node
	svc.storage = store
	return svc, store, current.Block
}

func TestDescribedButUnavailableBlockDoesNotStopCatchUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc, store, prev := newDescribedBlockTestService(t)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		started := time.Now()
		downloads := svc.downloadShardStateBlocks(ctx, prev, store.target)
		item, ok := <-downloads
		if !ok || item.err != nil {
			t.Fatalf("catch-up stopped on the described block: open=%v err=%v", ok, item.err)
		}
		if !item.block.ID.Equals(&store.next.ID) || !item.prev.Equals(&prev) {
			t.Fatalf("downloaded %s after %s", item.block.BlockRef(), storage.FormatBlockRef(item.prev))
		}
		if elapsed := time.Since(started); store.exact.Load() == 0 || elapsed > describedBlockDownloadBudget+time.Second {
			t.Fatalf("exact lookups = %d in %s, want a bounded number of attempts", store.exact.Load(), elapsed)
		}

		cancel()
		for range downloads {
		}
		svc.node.EnterOffline("test finished")
	})
}

// A description that cannot lead to the target is dropped at once: the block
// after prev is asked for directly, without a single exact download.
func TestWrongNextBlockDescriptionIsDropped(t *testing.T) {
	for _, name := range []string{"other block at target height", "skipped height"} {
		t.Run(name, func(t *testing.T) {
			svc, store, prev := newDescribedBlockTestService(t)
			target := store.next.ID
			if name == "skipped height" {
				target = testMasterBlockID(store.next.ID.SeqNo + 5)
				store.described = testMasterBlockID(store.next.ID.SeqNo + 1)
			} else {
				// The exact download of a configured hardfork target is another path.
				svc.node = nodeWithoutHardforks(t, svc.node)
			}

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			downloads := svc.downloadShardStateBlocks(ctx, prev, target)
			item, ok := <-downloads
			if !ok || item.source != SyncBlockSourceStored || errors.Is(item.err, errShardCatchUpNeedsSnapshot) {
				t.Fatalf("catch-up ended on a wrong description: open=%v source=%s err=%v", ok, item.source, item.err)
			}
			if store.exact.Load() != 0 {
				t.Fatalf("exact lookups = %d, want 0", store.exact.Load())
			}

			cancel()
			for range downloads {
			}
		})
	}
}

func nodeWithoutHardforks(t *testing.T, node *p2p.Node) *p2p.Node {
	t.Helper()

	field := testReflectField(t, reflect.ValueOf(node).Elem(), "hardforkSet")
	setUnexportedReflectValue(field, reflect.Zero(field.Type()))
	return node
}

type stateErrorTestStore struct {
	testStorage
	err   error
	calls int
}

func (s *stateErrorTestStore) CurrentState(context.Context) (*storage.CurrentState, error) {
	s.calls++
	return nil, s.err
}

// The peer behind a rejected block is already charged, so waiting before the
// next attempt only prolongs the stall. Other failures keep the long delay.
func TestInitialStateSyncRetriesRejectedBlockQuickly(t *testing.T) {
	for _, tc := range []struct {
		name     string
		err      error
		minCalls int
		maxCalls int
	}{
		{name: "rejected block", err: errDownloadedBlockRejected, minCalls: 5, maxCalls: 11},
		{name: "other failure", err: errors.New("broken state"), minCalls: 1, maxCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := &stateErrorTestStore{err: tc.err}
				svc := newCurrentStatePersistenceTestService(t, store, t.Context())
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()

				svc.runInitialStateSync(ctx)
				if store.calls < tc.minCalls || store.calls > tc.maxCalls {
					t.Fatalf("attempts in one second = %d, want %d..%d", store.calls, tc.minCalls, tc.maxCalls)
				}
			})
		})
	}
}

func TestApplyMasterRejectsOnlyDownloadedBlock(t *testing.T) {
	prev := testMasterBlockID(100)
	block := testMasterBlockID(101)
	current := testConsensusState(prev)
	cause := errors.New("signature check failed")
	r := &nextSyncRunner{service: &SyncCoordinator{log: zerolog.Nop(), node: &p2p.Node{}}}

	for _, origin := range []SyncBlockOrigin{SyncBlockOriginDownload, SyncBlockOriginBroadcast} {
		prepared := testPreparedMasterchainBlock(prev, block)
		prepared.Origin = origin
		prepared.consensusChecked = nil
		prepared.consensus = testHardforkConsensusProof(current, block, cause)

		_, err := r.applyMaster(current, nextMasterDownload{prev: prev, block: prepared}, nil)
		if !errors.Is(err, cause) {
			t.Fatalf("%s: error = %v, want the signature failure", origin, err)
		}
		if rejected := errors.Is(err, errDownloadedBlockRejected); rejected != (origin == SyncBlockOriginDownload) {
			t.Fatalf("%s: rejected = %v", origin, rejected)
		}
	}
}
