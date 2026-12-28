package service

import (
	"bytes"
	"errors"
	"runtime"
	"sync"
	"testing"

	"github.com/xssnick/gton/service/storage"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

func TestLiveBlockActivityRespectsMetadataAndDataLifetime(t *testing.T) {
	id, root, data, meta := mustStatusFixtureBlock(t)
	count, err := storage.BlockTransactionCountFromBlockCell(id, root)
	if err != nil {
		t.Fatal(err)
	}
	cache := storage.NewLiveBlockCache(2, 1<<20)
	publish := func(a storage.LiveBlockCacheArtifacts) {
		t.Helper()
		if err := cache.PublishLiveBlockArtifacts(a); err != nil {
			t.Fatal(err)
		}
	}
	check := func(want storage.LiveBlockActivity) {
		t.Helper()
		for i := 0; i < 2; i++ {
			if got, err := cache.BlockActivity(id); err != nil || got != want {
				t.Fatalf("got %+v, want %+v", got, want)
			}
		}
	}
	fromData := storage.LiveBlockActivity{GenUTime: meta.GenUTime, Transactions: count, HasTransactions: true}
	fromMeta := fromData
	fromMeta.GenUTime++
	other := meta.Clone()
	other.GenUTime = fromMeta.GenUTime
	entry := storage.LiveBlockCacheArtifacts{Block: id, BlockData: data, Meta: other, VerifiedRoot: root}
	if _, err := cache.BlockActivity(id); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("missing block: %v", err)
	}
	publish(entry)
	check(fromData)
	wrongID := id
	wrongID.FileHash = bytes.Repeat([]byte{0xfa}, 32)
	if got, err := cache.BlockActivity(wrongID); !errors.Is(err, storage.ErrNotFound) || got != (storage.LiveBlockActivity{}) {
		t.Fatalf("wrong file matched: %+v", got)
	}
	publish(storage.LiveBlockCacheArtifacts{Block: id, Proofs: []storage.LiveBlockProofArtifact{{Kind: storage.ServedProofBlock, Data: []byte{1}}}})
	check(fromMeta)
	publish(storage.LiveBlockCacheArtifacts{Block: id, BlockData: []byte{1, 2, 3}})
	check(storage.LiveBlockActivity{GenUTime: fromMeta.GenUTime})
	publish(entry)
	check(fromMeta)
	cache.MarkBlockFlushed(id)
	if _, err := cache.BlockActivity(id); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("missing block: %v", err)
	}
	publish(storage.LiveBlockCacheArtifacts{Block: id, BlockData: []byte{1}, Meta: other})
	check(storage.LiveBlockActivity{})
	runtime.KeepAlive(root)
}

func TestLiveBlockActivityConcurrentReplacements(t *testing.T) {
	id, root, data, meta := mustStatusFixtureBlock(t)
	count, err := storage.BlockTransactionCountFromBlockCell(id, root)
	if err != nil {
		t.Fatal(err)
	}
	cache := storage.NewLiveBlockCache(2, 1<<20)
	entry := storage.LiveBlockCacheArtifacts{Block: id, BlockData: data, VerifiedRoot: root}
	if err := cache.PublishLiveBlockArtifacts(entry); err != nil {
		t.Fatal(err)
	}
	want := storage.LiveBlockActivity{GenUTime: meta.GenUTime, Transactions: count, HasTransactions: true}
	var g sync.WaitGroup
	for i := 0; i < 8; i++ {
		g.Go(func() {
			for j := 0; j < 20; j++ {
				if i == 0 {
					next := entry
					if j%2 != 0 {
						next.VerifiedRoot = nil
					}
					if err := cache.PublishLiveBlockArtifacts(next); err != nil {
						t.Error(err)
						return
					}
				}
				if got, err := cache.BlockActivity(id); err != nil || got != want {
					t.Errorf("inconsistent observation: %+v", got)
					return
				}
			}
		})
	}
	g.Wait()
	// A nonmatching hint must fall back to the data for this ID.
	wrong := cell.BeginCell().MustStoreUInt(1, 1).EndCell()
	entry.VerifiedRoot = wrong
	if err := cache.PublishLiveBlockArtifacts(entry); err != nil {
		t.Fatal(err)
	}
	if got, err := cache.BlockActivity(id); err != nil || got != want {
		t.Fatalf("wrong hint overrode data: %+v", got)
	}
	runtime.KeepAlive(wrong)
}
