package state

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xssnick/gton/service/blockproof"
	"github.com/xssnick/gton/service/storage"

	"github.com/rs/zerolog"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

// snapshotExpirySource serves one trusted init key block, so every choice of a
// snapshot returns this block.
type snapshotExpirySource struct {
	*fakeSource
	initProof []byte
	choices   atomic.Int32
	zeroState func(ton.BlockIDExt) (storage.DownloadedState, error)
}

func (s *snapshotExpirySource) InitBlock(ctx context.Context) (ton.BlockIDExt, error) {
	s.choices.Add(1)
	return s.fakeSource.InitBlock(ctx)
}

func (s *snapshotExpirySource) InitBlockProof(context.Context, ton.BlockIDExt) (ProofDownload, error) {
	return ProofDownload{Data: s.initProof, Link: true}, nil
}

func (s *snapshotExpirySource) ZeroState(_ context.Context, block ton.BlockIDExt) (storage.DownloadedState, error) {
	return s.zeroState(block)
}

func TestSyncerChoosesAgainWhenPendingSnapshotExpired(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		expiredUTime := shortLivedPersistentUTime(time.Now().Add(-30 * 24 * time.Hour))
		freshUTime := shortLivedPersistentUTime(time.Now().Add(-24 * time.Hour))

		expired := testStateBlock(-1, topShard, 100)
		fresh, proof := testInitKeyBlock(t, 500, freshUTime)
		idleShard := testStateBlock(0, leftShard, 11)
		expiredShard := testStateBlock(0, rightShard, 12)
		freshShard := testStateBlock(0, rightShard, 90)

		store := newTestStateStore()
		savePendingSnapshot(t, store, testMasterStateAt(t, expiredUTime, expired, idleShard, expiredShard), time.Unix(int64(expiredUTime), 0), idleShard)

		source := &snapshotExpirySource{
			fakeSource: &fakeSource{
				initBlock: &fresh,
				states: map[storage.BlockRootHash]*storage.BlockState{
					storage.BlockKey(fresh):      testMasterStateAt(t, freshUTime, fresh, idleShard, freshShard),
					storage.BlockKey(freshShard): {Block: freshShard},
				},
				errByBlock: map[storage.BlockRootHash]error{
					storage.BlockKey(idleShard):    errors.New("stored shard must not be downloaded again"),
					storage.BlockKey(expiredShard): ErrStateNotAvailable,
				},
			},
			initProof: proof,
		}

		ctx, cancel := context.WithTimeout(t.Context(), 24*time.Hour)
		defer cancel()

		current, err := NewSyncer(source, store, SyncerOptions{}).SyncCurrent(ctx)
		if err != nil {
			t.Fatalf("sync after pending snapshot expiry: %v", err)
		}
		if !current.Masterchain.Block.Equals(&fresh) {
			t.Fatalf("current master = %s, want %s", storage.FormatBlockRef(current.Masterchain.Block), storage.FormatBlockRef(fresh))
		}
		if len(current.Shards) != 2 {
			t.Fatalf("current shards = %d, want 2", len(current.Shards))
		}
		for _, block := range []ton.BlockIDExt{idleShard, freshShard} {
			shard := current.Shards[storage.ShardKeyFromBlock(block)]
			if !shard.Block.Equals(&block) {
				t.Fatalf("current shard = %s, want %s", storage.FormatBlockRef(shard.Block), storage.FormatBlockRef(block))
			}
			assertShardMasterchainRef(t, shard, fresh)
		}
		if got := source.choices.Load(); got != 1 {
			t.Fatalf("snapshot choices = %d, want 1", got)
		}
		if _, err = store.StateSyncProgress(t.Context()); !errors.Is(err, storage.ErrNotFound) {
			t.Fatalf("state sync progress err = %v, want ErrNotFound", err)
		}
	})
}

func TestSyncerKeepsRunningDownloadWhenSnapshotExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		oldUTime := shortLivedPersistentUTime(time.Now().Add(-48 * time.Hour))
		expiresAt := time.Unix(int64(PersistentStateTTL(oldUTime)), 0)

		old := testStateBlock(-1, topShard, 100)
		sharedShard := testStateBlock(0, leftShard, 11)
		missingShard := testStateBlock(0, rightShard, 12)
		freshShard := testStateBlock(0, rightShard, 90)

		// The next persistent state, still available when the old one expires.
		freshUTime := oldUTime + 1<<17
		fresh, proof := testInitKeyBlock(t, 500, freshUTime)

		store := newTestStateStore()
		savePendingSnapshot(t, store, testMasterStateAt(t, oldUTime, old, sharedShard, missingShard), time.Now())

		var sharedDownloads atomic.Int32
		source := &snapshotExpirySource{
			fakeSource: &fakeSource{initBlock: &fresh},
			initProof:  proof,
		}
		source.downloadState = func(ctx context.Context, block, _ ton.BlockIDExt, _ uint32) (DownloadedState, error) {
			switch storage.BlockKey(block) {
			case storage.BlockKey(sharedShard):
				sharedDownloads.Add(1)
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(time.Until(expiresAt.Add(30 * time.Minute))):
				}
				return newImmediateDownloadedStateWithArtifact(&storage.BlockState{Block: block}), nil
			case storage.BlockKey(missingShard):
				return nil, ErrStateNotAvailable
			case storage.BlockKey(fresh):
				return newImmediateDownloadedStateWithArtifact(testMasterStateAt(t, freshUTime, fresh, sharedShard, freshShard)), nil
			case storage.BlockKey(freshShard):
				return newImmediateDownloadedStateWithArtifact(&storage.BlockState{Block: block}), nil
			default:
				return nil, fmt.Errorf("unexpected download of %s", storage.FormatBlockRef(block))
			}
		}

		ctx, cancel := context.WithDeadline(t.Context(), expiresAt.Add(24*time.Hour))
		defer cancel()

		current, err := NewSyncer(source, store, SyncerOptions{}).SyncCurrent(ctx)
		if err != nil {
			t.Fatalf("sync across snapshot expiry: %v", err)
		}
		if !current.Masterchain.Block.Equals(&fresh) {
			t.Fatalf("current master = %s, want %s", storage.FormatBlockRef(current.Masterchain.Block), storage.FormatBlockRef(fresh))
		}
		if time.Now().Before(expiresAt) {
			t.Fatal("snapshot was replaced before its TTL passed")
		}
		if got := sharedDownloads.Load(); got != 1 {
			t.Fatalf("shared shard downloads = %d, want 1", got)
		}
	})
}

func TestSyncerKeepsExpiredSnapshotWhileNoFreshOneExists(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		expiredUTime := shortLivedPersistentUTime(time.Now().Add(-30 * 24 * time.Hour))
		master, proof := testInitKeyBlock(t, 100, expiredUTime)
		doneShard := testStateBlock(0, leftShard, 11)
		lateShard := testStateBlock(0, rightShard, 12)

		store := newTestStateStore()
		savePendingSnapshot(t, store, testMasterStateAt(t, expiredUTime, master, doneShard, lateShard), time.Unix(int64(expiredUTime), 0), doneShard)

		availableAt := time.Now().Add(3*stateSnapshotReselectInterval + stateSnapshotReselectInterval/2)
		source := &snapshotExpirySource{
			fakeSource: &fakeSource{initBlock: &master},
			initProof:  proof,
		}
		source.downloadState = func(_ context.Context, block, _ ton.BlockIDExt, _ uint32) (DownloadedState, error) {
			if !block.Equals(&lateShard) {
				return nil, fmt.Errorf("stored state %s was downloaded again", storage.FormatBlockRef(block))
			}
			if time.Now().Before(availableAt) {
				return nil, ErrStateNotAvailable
			}
			return newImmediateDownloadedStateWithArtifact(&storage.BlockState{Block: block}), nil
		}

		var logs bytes.Buffer
		log := zerolog.New(&logs).Level(zerolog.WarnLevel)

		ctx, cancel := context.WithTimeout(t.Context(), 24*time.Hour)
		defer cancel()

		current, err := NewSyncer(source, store, SyncerOptions{}, &log).SyncCurrent(ctx)
		if err != nil {
			t.Fatalf("sync with the only snapshot expired: %v", err)
		}
		if !current.Masterchain.Block.Equals(&master) || len(current.Shards) != 2 {
			t.Fatalf("current master = %s with %d shards, want %s with 2", storage.FormatBlockRef(current.Masterchain.Block), len(current.Shards), storage.FormatBlockRef(master))
		}

		// Once for the resumed snapshot and then once per interval.
		if got := source.choices.Load(); got != 4 {
			t.Fatalf("snapshot choices = %d, want 4", got)
		}

		unavailable := strings.Count(logs.String(), "retrying the same state")
		if maxWarnings := int(4 * stateSnapshotReselectInterval / time.Minute); unavailable == 0 || unavailable > maxWarnings {
			t.Fatalf("unavailable state warnings = %d, want 1..%d", unavailable, maxWarnings)
		}
	})
}

func TestSyncerFinishesExpiredSnapshotWithAllShardStatesStored(t *testing.T) {
	expiredUTime := shortLivedPersistentUTime(time.Now().Add(-30 * 24 * time.Hour))
	master := testStateBlock(-1, topShard, 100)
	shard := testStateBlock(0, topShard, 11)

	store := newTestStateStore()
	savePendingSnapshot(t, store, testMasterStateAt(t, expiredUTime, master, shard), time.Unix(int64(expiredUTime), 0), shard)

	source := &snapshotExpirySource{fakeSource: &fakeSource{}}
	current, err := NewSyncer(source, store, SyncerOptions{}).SyncCurrent(t.Context())
	if err != nil {
		t.Fatalf("finish expired snapshot: %v", err)
	}
	if !current.Masterchain.Block.Equals(&master) || source.choices.Load() != 0 {
		t.Fatalf("current master = %s after %d choices, want %s without a choice", storage.FormatBlockRef(current.Masterchain.Block), source.choices.Load(), storage.FormatBlockRef(master))
	}
}

func TestSyncerKeepsPendingZeroStateSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		zero := testStateBlock(-1, topShard, 0)
		shard := testStateBlock(0, topShard, 0)
		zeroUTime := uint32(time.Now().Add(-365 * 24 * time.Hour).Unix())

		store := newTestStateStore()
		savePendingSnapshot(t, store, testMasterStateAt(t, zeroUTime, zero, shard), time.Unix(int64(zeroUTime), 0))

		attempts := 0
		source := &snapshotExpirySource{fakeSource: &fakeSource{}}
		source.zeroState = func(block ton.BlockIDExt) (storage.DownloadedState, error) {
			attempts++
			if attempts < 3 {
				return nil, ErrStateNotAvailable
			}
			return newImmediateDownloadedState(&storage.BlockState{Block: block, Cell: cell.BeginCell().EndCell()}), nil
		}

		current, err := NewSyncer(source, store, SyncerOptions{}).SyncCurrent(t.Context())
		if err != nil {
			t.Fatalf("resume zero state sync: %v", err)
		}
		if !current.Masterchain.Block.Equals(&zero) || source.choices.Load() != 0 {
			t.Fatalf("current master = %s after %d choices, want zero state without a choice", storage.FormatBlockRef(current.Masterchain.Block), source.choices.Load())
		}
	})
}

// shortLivedPersistentUTime returns a time not after the given one in a persistent
// state period with the shortest TTL.
func shortLivedPersistentUTime(at time.Time) uint32 {
	period := uint32(at.Unix()) / (1 << 17)
	if period%2 == 0 {
		period--
	}
	return period*(1<<17) + 1000
}

func testMasterStateAt(t *testing.T, utime uint32, master ton.BlockIDExt, shards ...ton.BlockIDExt) *storage.BlockState {
	t.Helper()

	state := testMasterState(t, master, shards...)
	state.Parsed.GenUTime = utime
	return state
}

func savePendingSnapshot(t *testing.T, store *testStateStore, master *storage.BlockState, selectedAt time.Time, done ...ton.BlockIDExt) {
	t.Helper()

	if err := store.saveBlockState(t.Context(), master); err != nil {
		t.Fatalf("save pending master: %v", err)
	}

	progress := &storage.CurrentState{
		SyncedAt:         selectedAt,
		ShardClientSeqno: master.Block.SeqNo,
		Masterchain:      storage.BlockState{Block: master.Block},
		Shards:           map[storage.ShardKey]storage.BlockState{},
	}
	for _, block := range done {
		state := storage.BlockState{Block: block}
		if err := store.saveBlockState(t.Context(), &state); err != nil {
			t.Fatalf("save completed shard: %v", err)
		}
		progress.Shards[storage.ShardKeyFromBlock(block)] = state
	}
	if err := store.SaveStateSyncProgress(t.Context(), progress); err != nil {
		t.Fatalf("save pending progress: %v", err)
	}
}

// testInitKeyBlock builds a key block with only the fields a trusted init block
// needs, and its proof link.
func testInitKeyBlock(t *testing.T, seqno uint32, utime uint32) (ton.BlockIDExt, []byte) {
	t.Helper()

	prev := testStateBlock(-1, topShard, seqno-1)
	header := tlb.BlockHeader{}
	header.KeyBlock = true
	header.SeqNo = seqno
	header.GenUtime = utime
	header.Shard = tlb.ShardIdent{WorkchainID: -1}
	header.PrevRef = tlb.BlkPrevInfo{Prev1: tlb.ExtBlkRef{
		SeqNo:    prev.SeqNo,
		RootHash: prev.RootHash,
		FileHash: prev.FileHash,
	}}
	info, err := tlb.ToCell(header)
	if err != nil {
		t.Fatalf("serialize key block header: %v", err)
	}

	empty := cell.BeginCell().EndCell()
	config := cell.NewDict(32)
	if err = config.Set(cell.BeginCell().MustStoreUInt(0, 32).EndCell(), empty); err != nil {
		t.Fatalf("store key block config param: %v", err)
	}
	masterExtra := cell.BeginCell().
		MustStoreUInt(0xcca5, 16).
		MustStoreBoolBit(true).
		MustStoreDict(nil).
		MustStoreDict(nil).MustStoreCoins(0).MustStoreDict(nil).MustStoreCoins(0).MustStoreDict(nil).
		MustStoreRef(cell.BeginCell().MustStoreUInt(0, 3).EndCell()).
		MustStoreSlice(make([]byte, 32), 256).
		MustStoreRef(config.AsCell()).
		EndCell()
	extra := cell.BeginCell().
		MustStoreUInt(0x4a33f6fd, 32).
		MustStoreRef(empty).MustStoreRef(empty).MustStoreRef(empty).
		MustStoreSlice(make([]byte, 32), 256).
		MustStoreSlice(make([]byte, 32), 256).
		MustStoreMaybeRef(masterExtra).
		EndCell()

	update, err := cell.CreateMerkleUpdate(empty, empty)
	if err != nil {
		t.Fatalf("build key block state update: %v", err)
	}
	root := cell.BeginCell().
		MustStoreUInt(0x11ef55aa, 32).
		MustStoreInt(-239, 32).
		MustStoreRef(info).MustStoreRef(empty).MustStoreRef(update).MustStoreRef(extra).
		EndCell()

	rootHash := root.HashKey()
	fileHash := sha256.Sum256(root.ToBOC())
	block := ton.BlockIDExt{
		Workchain: -1,
		Shard:     topShard,
		SeqNo:     seqno,
		RootHash:  rootHash[:],
		FileHash:  fileHash[:],
	}
	body, err := cell.CreateMerkleProof(root)
	if err != nil {
		t.Fatalf("build key block proof: %v", err)
	}
	_, proof, err := blockproof.LinkFromRoot(block, body)
	if err != nil {
		t.Fatalf("serialize key block proof link: %v", err)
	}
	return block, proof
}
