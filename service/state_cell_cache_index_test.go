package service

import (
	"bytes"
	"errors"
	"sync"
	"testing"

	"github.com/xssnick/gton/service/storage"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

func stateCellCacheRecordPosition(tb testing.TB, cache *stateCellEncodedCache, hash cell.Hash) int {
	tb.Helper()

	for i := range cache.index.count {
		if cache.index.record(i).Hash == hash {
			return i
		}
	}
	tb.Fatalf("record %x absent from folded cache", hash)
	return 0
}

func cacheIndexTestRecords(tb testing.TB, count int, colliding bool) []storage.EncodedCellRecord {
	tb.Helper()

	records := make([]storage.EncodedCellRecord, count)
	for i := range records {
		root := cell.BeginCell().MustStoreUInt(uint64(i), 64).EndCell()
		record, err := storage.PrepareEncodedCellRecordFromCellMetadata(root, root.GetMetadata())
		if err != nil {
			tb.Fatal(err)
		}
		if colliding {
			// Exercise index collisions without a production-only hash hook.
			// Trusted records allow testing cache ownership with synthetic keys.
			clear(record.Hash[:8])
		}
		records[i] = record
	}
	return records
}

func loadCacheIndexTestValue(tb testing.TB, cache *stateCellEncodedCache, hash cell.Hash) (*cell.Cell, uint64) {
	tb.Helper()

	loaded, err := cache.loadWith(hash, nil)
	if err != nil {
		tb.Fatalf("load record %x: %v", hash, err)
	}
	parsed, err := loaded.BeginParse()
	if err != nil {
		tb.Fatal(err)
	}
	value, err := parsed.LoadUInt(64)
	if err != nil {
		tb.Fatal(err)
	}
	return loaded, value
}

func TestStateCellCacheIndexCollisionsAndReplacements(t *testing.T) {
	t.Parallel()

	records := cacheIndexTestRecords(t, 256, true)
	cache := newStateCellEncodedCache(1)
	for i, record := range records {
		if !cache.foldRecordLocked(record, nil) {
			t.Fatalf("record %d not inserted", i)
		}
	}
	for i, record := range records {
		first, value := loadCacheIndexTestValue(t, cache, record.Hash)
		if value != uint64(i) {
			t.Fatalf("record %d resolved to %d", i, value)
		}
		if cache.foldRecordLocked(storage.EncodedCellRecord{Hash: record.Hash, Data: bytes.Clone(record.Data)}, nil) {
			t.Fatalf("identical record %d reported a replacement", i)
		}
		if again, _ := loadCacheIndexTestValue(t, cache, record.Hash); again != first {
			t.Fatalf("identical record %d lost its decoded memo", i)
		}
		if pos := stateCellCacheRecordPosition(t, cache, record.Hash); pos != i {
			t.Fatalf("record %d moved to position %d", i, pos)
		}
	}

	missing := records[0].Hash
	missing[31] ^= 0x80
	if _, err := cache.loadWith(missing, nil); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("same-fingerprint missing record: %v", err)
	}
	missing[0] = 1
	if _, err := cache.loadWith(missing, nil); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("different-fingerprint missing record: %v", err)
	}

	replacement := cell.BeginCell().MustStoreUInt(9999, 64).EndCell()
	encoded := mustPreparedReachableStateCells(t, replacement).Data(replacement.HashKey())
	for _, pos := range []int{0, len(records) / 2, len(records) - 1} {
		before, _ := loadCacheIndexTestValue(t, cache, records[pos].Hash)
		if !cache.foldRecordLocked(storage.EncodedCellRecord{Hash: records[pos].Hash, Data: encoded}, nil) {
			t.Fatalf("replacement at %d reported no change", pos)
		}
		after, value := loadCacheIndexTestValue(t, cache, records[pos].Hash)
		if after == before || value != 9999 {
			t.Fatalf("replacement at %d kept old decoded data", pos)
		}
	}
	if cache.foldRecordLocked(storage.EncodedCellRecord{Hash: missing}, nil) || cache.len() != len(records) {
		t.Fatal("empty encoding inserted a record or replacements changed record count")
	}
}

func TestStateCellCacheIndexCollidingLayersKeepNewestMemo(t *testing.T) {
	t.Parallel()

	older := cacheIndexTestRecords(t, 32, true)
	newer := append([]storage.EncodedCellRecord(nil), older...)
	for i := range newer {
		newer[i].Data = older[(i+1)%len(older)].Data
	}
	cache := newStateCellEncodedCache(1)
	cache.stageRecords(storage.NewStateCellRecords(older), nil)
	cache.stageRecords(storage.NewStateCellRecords(newer), nil)
	memos := make([]*cell.Cell, len(newer))
	for i := range newer {
		memos[i], _ = loadCacheIndexTestValue(t, cache, newer[i].Hash)
	}
	for {
		_, owed := cache.foldLayers(2, 3)
		for i := range newer {
			loaded, value := loadCacheIndexTestValue(t, cache, newer[i].Hash)
			if loaded != memos[i] || value != uint64((i+1)%len(newer)) {
				t.Fatalf("record %d lost newest bytes/memo while folding", i)
			}
		}
		if !owed {
			break
		}
	}
	if cache.len() != len(newer) || cache.stagedLayers() != 0 {
		t.Fatal("fold retained duplicate records or layers")
	}
}

func TestStateCellCacheIndexConcurrentCollidingGrowth(t *testing.T) {
	t.Parallel()

	records := cacheIndexTestRecords(t, 256, true)
	cache := newStateCellEncodedCache(1)
	cache.stageRecords(storage.NewStateCellRecords(records[:64]), nil)
	cache.foldLayers(1, 64)
	start := make(chan struct{})
	var workers sync.WaitGroup
	for reader := 0; reader < 4; reader++ {
		workers.Go(func() {
			<-start
			for i := 0; i < 512; i++ {
				record := records[(i+reader)%64]
				loaded, err := cache.loadWith(record.Hash, nil)
				if err != nil || loaded.HashKey() != record.Hash {
					t.Errorf("concurrent load of %x: %v", record.Hash, err)
					return
				}
			}
		})
	}
	workers.Go(func() {
		<-start
		for i := 64; i < len(records); i++ {
			cache.stageRecords(storage.NewStateCellRecords(records[i:i+1]), nil)
			cache.foldLayers(1, 1)
			cache.mu.Lock()
			cache.foldRecordLocked(storage.EncodedCellRecord{Hash: records[i%64].Hash, Data: records[i].Data}, nil)
			cache.mu.Unlock()
		}
	})
	close(start)
	workers.Wait()
	if cache.len() != len(records) {
		t.Fatalf("record count after growth = %d, want %d", cache.len(), len(records))
	}
	for _, record := range records {
		if _, err := cache.loadWith(record.Hash, nil); err != nil {
			t.Fatalf("record lost during growth: %v", err)
		}
	}
}

func TestStateCellCheckpointSharesPageAcrossBatches(t *testing.T) {
	t.Parallel()

	const batch = stateCellMinPageSize/2 - 1
	input := cacheIndexTestRecords(t, 2*batch, false)
	w := newTestStateCellWindowCache(nil)
	w.active.stageRecords(storage.NewStateCellRecords(input[:batch]), nil)
	w.active.foldLayers(1, batch)
	w.active.stageRecords(storage.NewStateCellRecords(input[batch:]), nil)

	cp := w.beginCheckpoint()
	defer cp.complete()

	chunks := cp.cells().AppendChunks(nil)
	if len(chunks) != 1 || len(chunks[0]) != len(input) {
		t.Fatal("expected one checkpoint page")
	}
	if &chunks[0][0] != cp.caches[0].index.record(0) || cap(chunks[0]) != len(chunks[0]) {
		t.Fatal("checkpoint should share the page without exposing spare capacity")
	}
}

// A first fold above the minimum page size widens every page, and the page
// mask has to follow it.
func TestStateCellCachePageFitsFirstFold(t *testing.T) {
	t.Parallel()

	const batch = stateCellMinPageSize + 1
	input := cacheIndexTestRecords(t, 2*batch, false)
	w := newTestStateCellWindowCache(nil)
	cache := w.active
	for _, staged := range [][]storage.EncodedCellRecord{input[:batch], input[batch:]} {
		cache.stageRecords(storage.NewStateCellRecords(staged), nil)
		cache.foldLayers(1, batch)
	}

	cp := w.beginCheckpoint()
	defer cp.complete()

	chunks := cp.cells().AppendChunks(nil)
	if len(chunks) != 2 || len(chunks[0]) != 2*stateCellMinPageSize || len(chunks[1]) != 2 {
		t.Fatal("the first fold did not set the page size")
	}
	for i, r := range cp.records() {
		if r.Hash != input[i].Hash {
			t.Fatalf("wrong record at %d", i)
		}
		if _, err := cache.loadWith(r.Hash, nil); err != nil {
			t.Fatalf("load record %d: %v", i, err)
		}
	}
}

func TestStateCellCachePagesStayOrderedAcrossPartialFolds(t *testing.T) {
	t.Parallel()

	// Force page boundaries and index growth before folding replacements.
	const n = 17*stateCellMinPageSize + 3
	input := cacheIndexTestRecords(t, n, false)
	w := newTestStateCellWindowCache(nil)
	cache := w.active
	for start := 0; start < n; start += 137 {
		end := min(start+137, n)
		cache.stageRecords(storage.NewStateCellRecords(input[start:end]), nil)
		cache.foldLayers(1, 137)
	}

	positions := []int{0, stateCellMinPageSize - 1, stateCellMinPageSize, 2 * stateCellMinPageSize, n - 1}
	replacement := make([]storage.EncodedCellRecord, len(positions))
	for j, pos := range positions {
		replacement[j] = input[pos]
		replacement[j].Data = input[j+10].Data
	}
	cache.stageRecords(storage.NewStateCellRecords(replacement), nil)
	memos := make([]*cell.Cell, len(positions))
	for j, pos := range positions {
		memos[j], _ = loadCacheIndexTestValue(t, cache, input[pos].Hash)
	}
	if done, owed := cache.foldLayers(1, 2); done != 0 || !owed {
		t.Fatal("did not stop after two records")
	}

	cp := w.beginCheckpoint()
	defer cp.complete()

	cells := cp.cells()
	chunks := cells.AppendChunks(nil)
	if len(chunks) != (n+stateCellMinPageSize-1)/stateCellMinPageSize || cells.Len() != n {
		t.Fatal("wrong checkpoint layout")
	}
	for j, pos := range positions {
		v, got := loadCacheIndexTestValue(t, cache, input[pos].Hash)
		if v != memos[j] || got != uint64(j+10) {
			t.Fatalf("lost replacement memo at %d", pos)
		}
		input[pos] = replacement[j]
	}

	var bytesWritten uint64
	for i, r := range input {
		ch := chunks[i/stateCellMinPageSize]
		if len(ch) != cap(ch) {
			t.Fatal("chunk exposes unused tail")
		}
		page := ch[i%stateCellMinPageSize]
		if page.Hash != r.Hash || !bytes.Equal(page.Data, r.Data) {
			t.Fatalf("wrong record at %d", i)
		}
		// The index tables grew under these hashes. Both the rehashed
		// records and the ones that triggered a growth must still resolve.
		if _, err := cache.loadWith(r.Hash, nil); err != nil {
			t.Fatalf("record %d lost after index growth: %v", i, err)
		}
		bytesWritten += uint64(len(r.Data))
	}
	if cells.ByteSize() != bytesWritten {
		t.Fatalf("checkpoint bytes=%d want %d", cells.ByteSize(), bytesWritten)
	}
}
