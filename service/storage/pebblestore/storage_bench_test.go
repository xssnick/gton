package pebblestore

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"sort"
	"testing"

	"github.com/xssnick/gton/service/storage"

	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

func BenchmarkCellRecordCodec(b *testing.B) {
	root, _ := benchmarkCellGraph(b, 256)
	record, err := storage.CellRecordFromCell(root)
	if err != nil {
		b.Fatalf("cell record from cell: %v", err)
	}
	encoded := storage.EncodeCellRecord(record)
	hash := bytes.Clone(record.Hash)

	b.Run("encode", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(encoded)))
		for i := 0; i < b.N; i++ {
			got := storage.EncodeCellRecord(record)
			if len(got) != len(encoded) {
				b.Fatalf("encoded length mismatch: got=%d want=%d", len(got), len(encoded))
			}
		}
	})

	b.Run("decode-clone", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(encoded)))
		for i := 0; i < b.N; i++ {
			if _, err := storage.DecodeCellRecord(hash, encoded); err != nil {
				b.Fatalf("decode cell record: %v", err)
			}
		}
	})

	b.Run("decode-trusted-lazy", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(encoded)))
		for i := 0; i < b.N; i++ {
			loaded, err := storage.LazyCellRecord(storage.DecodeCellRecordTrusted(hash, encoded), nil)
			if err != nil {
				b.Fatalf("lazy cell record: %v", err)
			}
			if loaded.HashKey() != root.HashKey() {
				b.Fatalf("lazy cell hash mismatch")
			}
		}
	})

	b.Run("decode-trusted-lazy-loader", func(b *testing.B) {
		loader := func(cell.Hash) (*cell.Cell, error) {
			return nil, cell.ErrLazyRefNotFound
		}

		b.ReportAllocs()
		b.SetBytes(int64(len(encoded)))
		for i := 0; i < b.N; i++ {
			loaded, err := storage.DecodeLazyCellRecordTrusted(hash, encoded, loader)
			if err != nil {
				b.Fatalf("lazy cell record: %v", err)
			}
			if loaded.HashKey() != root.HashKey() {
				b.Fatalf("lazy cell hash mismatch")
			}
		}
	})
}

func BenchmarkStateCellEncoder(b *testing.B) {
	root, _ := benchmarkCellGraph(b, 256)
	refs := root.GetMetadata().Refs

	b.Run("cell-record", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			record, err := storage.CellRecordFromCell(root)
			if err != nil {
				b.Fatalf("cell record from cell: %v", err)
			}
			encoded := storage.EncodeCellRecord(record)
			if len(encoded) == 0 {
				b.Fatalf("empty encoded cell")
			}
		}
	})

	b.Run("direct-state", func(b *testing.B) {
		encoder, err := storage.PrepareCellRecordEncoder(root, refs)
		if err != nil {
			b.Fatalf("prepare direct state encoder: %v", err)
		}
		buf := make([]byte, encoder.EncodedLen())

		b.ReportAllocs()
		b.SetBytes(int64(len(buf)))
		b.ResetTimer()

		for i := 0; i < b.N; i++ {
			encoder.EncodeCellTo(buf, root, refs)
		}
	})
}

func BenchmarkPebbleSaveCells(b *testing.B) {
	root, cells := benchmarkCellGraph(b, 1024)
	records, err := collectCellRecordsForBenchmark(root)
	if err != nil {
		b.Fatalf("collect cell records: %v", err)
	}
	store := openBenchmarkStore(b, Options{})
	activeCells, err := store.ActiveCells()
	if err != nil {
		b.Fatalf("select active cells: %v", err)
	}

	b.ReportAllocs()
	b.ReportMetric(float64(cells), "cells/op")
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		if err := activeCells.Save(context.Background(), records); err != nil {
			b.Fatalf("save cells: %v", err)
		}
	}
}

func BenchmarkPebbleImportStateCellTree(b *testing.B) {
	b.Run("boc-view", func(b *testing.B) {
		root, cells := benchmarkCellGraph(b, 1024)
		boc := root.ToBOCWithOptions(cell.BOCSerializeOptions{
			WithCRC32C:    true,
			WithIndex:     true,
			WithCacheBits: true,
			WithTopHash:   true,
			WithIntHashes: true,
		})
		view, err := cell.OpenBOCView(bytes.NewReader(boc), int64(len(boc)), cell.BOCViewOptions{
			RequireIndex: true,
			ValidateCRC:  true,
		})
		if err != nil {
			b.Fatalf("open benchmark boc view: %v", err)
		}
		store := openBenchmarkStore(b, Options{})
		block := benchmarkBlockID(1)

		b.ReportAllocs()
		b.ReportMetric(float64(cells), "cells/op")
		b.ResetTimer()

		for i := 0; i < b.N; i++ {
			if _, err := store.ImportStateBOCView(context.Background(), block, view); err != nil {
				b.Fatalf("import boc view state cells: %v", err)
			}
		}
	})

	b.Run("eager-root", func(b *testing.B) {
		root, cells := benchmarkCellGraph(b, 1024)
		store := openBenchmarkStore(b, Options{})
		block := benchmarkBlockID(1)

		b.ReportAllocs()
		b.ReportMetric(float64(cells), "cells/op")
		b.ResetTimer()

		for i := 0; i < b.N; i++ {
			if _, err := store.ImportStateCellTree(context.Background(), block, root, uint64(cells)); err != nil {
				b.Fatalf("import eager-root state cell tree: %v", err)
			}
		}
	})
}

func BenchmarkPebbleSaveStateBOCViewParallel(b *testing.B) {
	root, cells := benchmarkCellGraph(b, 32768)
	boc := root.ToBOCWithOptions(cell.BOCSerializeOptions{
		WithIndex:     true,
		WithTopHash:   true,
		WithIntHashes: true,
	})
	view, err := cell.OpenBOCView(bytes.NewReader(boc), int64(len(boc)), cell.BOCViewOptions{RequireIndex: true})
	if err != nil {
		b.Fatalf("open benchmark boc view: %v", err)
	}
	store := openBenchmarkStore(b, Options{})
	block := benchmarkBlockID(2)
	generation, err := store.activeCellGenerationID()
	if err != nil {
		b.Fatalf("select active generation: %v", err)
	}
	workers := stateBOCImportWorkerCount(view.Cells())

	b.ReportAllocs()

	for b.Loop() {
		if err := store.saveStateBOCView(context.Background(), generation, block, view); err != nil {
			b.Fatalf("save boc view state cells: %v", err)
		}
	}
	b.ReportMetric(float64(cells), "cells/op")
	b.ReportMetric(float64(workers), "workers")
	b.ReportMetric(float64(stateBOCImportWorkerBatchTarget(workers)*workers)/(1<<20), "batch-MiB")
}

func BenchmarkStateBOCBatchBudget(b *testing.B) {
	const (
		workers       = cellDBShardCount
		writtenBytes  = 128 << 20
		recordSize    = 512
		initialBudget = stateCellImportBatchTargetBytes
	)

	for _, aggregateBudget := range []int{128 << 20, 256 << 20, 512 << 20} {
		b.Run(fmt.Sprintf("aggregate=%dMiB", aggregateBudget>>20), func(b *testing.B) {
			store := openBenchmarkStore(b, Options{})
			workerTarget := aggregateBudget / workers
			workerInitial := initialBudget / workers
			flushes := (writtenBytes + workerTarget - 1) / workerTarget

			b.ReportAllocs()

			for b.Loop() {
				writer := store.cells.newBatchWriter(cellShardBatchInitialSize(workerInitial))
				for i := 0; i < writtenBytes/recordSize; i++ {
					var hash cell.Hash
					hash[0] = byte(i%cellDBShardCount) << 5
					binary.BigEndian.PutUint64(hash[24:], uint64(i))
					if err := writer.setDeferred(hash[:], recordSize, func(value []byte) {
						value[0] = byte(i)
					}); err != nil {
						writer.close()
						b.Fatalf("add batch record: %v", err)
					}
					if writer.bytesInBatch >= workerTarget {
						if _, err := writer.flush(); err != nil {
							writer.close()
							b.Fatalf("flush batch: %v", err)
						}
					}
				}
				if _, err := writer.flush(); err != nil {
					writer.close()
					b.Fatalf("flush final batch: %v", err)
				}
				writer.close()
			}
			b.ReportMetric(float64(writtenBytes), "bytes/op")
			b.ReportMetric(float64(flushes), "flushes/op")
		})
	}
}

func BenchmarkSaveCellRecordSetSharded(b *testing.B) {
	const (
		recordCount = 1 << 16
		valueSize   = 128
	)

	value := make([]byte, valueSize)
	records := make([]storage.EncodedCellRecord, recordCount)
	for i := range records {
		var hash cell.Hash
		hash[0] = byte(i%cellDBShardCount) << 5
		binary.BigEndian.PutUint64(hash[24:], uint64(i))
		records[i] = storage.EncodedCellRecord{
			Hash: hash,
			Data: value,
		}
	}
	chunks := make([][]storage.EncodedCellRecord, 0, recordCount/4096)
	for start := 0; start < len(records); start += 4096 {
		chunks = append(chunks, records[start:start+4096])
	}
	set := storage.NewStateCellRecordChunks(chunks, recordCount*valueSize)
	store := openBenchmarkStore(b, Options{})

	b.ReportAllocs()
	b.SetBytes(int64(recordCount * valueSize))
	b.ReportMetric(recordCount, "cells/op")
	b.ReportMetric(recordCount, "route-bytes/op")
	b.ResetTimer()

	for b.Loop() {
		stats, err := saveCellRecordSetSharded(context.Background(), store.cells, set, false)
		if err != nil {
			b.Fatalf("save sharded cell records: %v", err)
		}
		if stats.written != recordCount {
			b.Fatalf("written cells = %d, want %d", stats.written, recordCount)
		}
	}
}

func BenchmarkPebbleSaveStateCellTree(b *testing.B) {
	b.Run("dfs", func(b *testing.B) {
		root, cells := benchmarkCellGraph(b, 1024)
		store := openBenchmarkStore(b, Options{})
		block := benchmarkBlockID(1)
		generation, err := store.activeCellGenerationID()
		if err != nil {
			b.Fatalf("select active generation: %v", err)
		}

		b.ReportAllocs()
		b.ReportMetric(float64(cells), "cells/op")
		b.ResetTimer()

		for i := 0; i < b.N; i++ {
			if _, err := store.saveStateCellTree(context.Background(), stateCellTreeSave{
				block:          block,
				root:           root,
				totalCells:     uint64(cells),
				cellGeneration: generation,
			}); err != nil {
				b.Fatalf("save dfs state cell tree: %v", err)
			}
		}
	})
}

func BenchmarkPebbleSaveStateCellTree1M(b *testing.B) {
	const leaves = 750_000

	b.Run("dfs-batch", func(b *testing.B) {
		root, cells := benchmarkCellGraph(b, leaves)
		store := openBenchmarkStore(b, Options{})
		block := benchmarkBlockID(1)
		generation, err := store.activeCellGenerationID()
		if err != nil {
			b.Fatalf("select active generation: %v", err)
		}

		b.ReportAllocs()
		b.ReportMetric(float64(cells), "cells/op")
		b.ResetTimer()

		for i := 0; i < b.N; i++ {
			if _, err := store.saveStateCellTree(context.Background(), stateCellTreeSave{
				block:          block,
				root:           root,
				totalCells:     uint64(cells),
				cellGeneration: generation,
			}); err != nil {
				b.Fatalf("save dfs state cell tree: %v", err)
			}
		}
	})
}

func BenchmarkPebbleLoadCell(b *testing.B) {
	root, _ := benchmarkCellGraph(b, 4096)
	records, err := collectCellRecordsForBenchmark(root)
	if err != nil {
		b.Fatalf("collect cell records: %v", err)
	}
	rootHash := root.HashKey()

	b.Run("lazy-root", func(b *testing.B) {
		store := openBenchmarkStore(b, Options{})
		if err := saveActiveTestCells(store, records); err != nil {
			b.Fatalf("save cells: %v", err)
		}

		b.ReportAllocs()
		b.ReportMetric(float64(1), "db-gets/op")
		b.ResetTimer()

		for i := 0; i < b.N; i++ {
			loaded, err := store.LoadCell(context.Background(), rootHash[:])
			if err != nil {
				b.Fatalf("load lazy root: %v", err)
			}
			if loaded.IsLazy() || loaded.HashKey() != rootHash {
				b.Fatalf("loaded root metadata mismatch")
			}
		}
	})

	b.Run("lazy-first-ref-chain", func(b *testing.B) {
		store := openBenchmarkStore(b, Options{})
		if err := saveActiveTestCells(store, records); err != nil {
			b.Fatalf("save cells: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()

		for i := 0; i < b.N; i++ {
			loaded, err := store.LoadCell(context.Background(), rootHash[:])
			if err != nil {
				b.Fatalf("load lazy root: %v", err)
			}
			benchmarkTouchFirstRefChain(b, loaded)
		}
	})

}

func BenchmarkLazyCellLoader(b *testing.B) {
	cl := cell.BeginCell().MustStoreUInt(42, 64).EndCell()
	record, err := storage.CellRecordFromCell(cl)
	if err != nil {
		b.Fatalf("cell record: %v", err)
	}
	hash := cl.HashKey()

	b.Run("decoded-cache-hit", func(b *testing.B) {
		store := openBenchmarkStore(b, Options{})
		if err := saveActiveTestCells(store, []*storage.CellRecord{record}); err != nil {
			b.Fatalf("save cell: %v", err)
		}

		loader := store.LazyCellLoader()
		want, err := loader(hash)
		if err != nil {
			b.Fatalf("warm decoded cell cache: %v", err)
		}

		b.ReportAllocs()
		b.ResetTimer()

		for b.Loop() {
			got, err := loader(hash)
			if err != nil {
				b.Fatalf("load cached cell: %v", err)
			}
			if got != want {
				b.Fatalf("cached cell pointer changed")
			}
		}
	})

	b.Run("pebble-hit-cache-disabled", func(b *testing.B) {
		store := openBenchmarkStore(b, Options{DisableDecodedCellCache: true})
		if err := saveActiveTestCells(store, []*storage.CellRecord{record}); err != nil {
			b.Fatalf("save cell: %v", err)
		}

		loader := store.LazyCellLoader()
		b.ReportAllocs()
		b.ResetTimer()

		for b.Loop() {
			got, err := loader(hash)
			if err != nil {
				b.Fatalf("load cell from pebble: %v", err)
			}
			if got.HashKey() != hash {
				b.Fatalf("loaded cell hash mismatch")
			}
		}
	})

	b.Run("pebble-hit-cache-disabled-fanout4", func(b *testing.B) {
		root, _ := benchmarkCellGraph(b, 256)
		records, err := collectCellRecordsForBenchmark(root)
		if err != nil {
			b.Fatalf("collect cell records: %v", err)
		}
		rootHash := root.HashKey()

		store := openBenchmarkStore(b, Options{DisableDecodedCellCache: true})
		if err := saveActiveTestCells(store, records); err != nil {
			b.Fatalf("save cells: %v", err)
		}

		loader := store.LazyCellLoader()
		b.ReportAllocs()
		b.ResetTimer()

		for b.Loop() {
			got, err := loader(rootHash)
			if err != nil {
				b.Fatalf("load cell from pebble: %v", err)
			}
			if got.HashKey() != rootHash {
				b.Fatalf("loaded cell hash mismatch")
			}
			if got.RefsNum() != 4 {
				b.Fatalf("loaded refs = %d, want 4", got.RefsNum())
			}
		}
	})
}

func openBenchmarkStore(b *testing.B, opts Options) *Store {
	b.Helper()

	opts.Dir = filepath.Join(b.TempDir(), "storage")
	store, err := Open(opts)
	if err != nil {
		b.Fatalf("open pebble storage: %v", err)
	}
	b.Cleanup(func() {
		if err := store.Close(); err != nil {
			b.Fatalf("close pebble storage: %v", err)
		}
	})
	return store
}

func benchmarkCellGraph(tb testing.TB, leaves int) (*cell.Cell, int) {
	tb.Helper()
	if leaves <= 0 {
		tb.Fatalf("leaves must be positive")
	}
	const fanout = 4

	level := make([]*cell.Cell, leaves)
	total := 0
	for i := range level {
		level[i] = cell.BeginCell().MustStoreUInt(uint64(i), 32).EndCell()
		total++
	}

	for len(level) > 1 {
		next := make([]*cell.Cell, 0, (len(level)+fanout-1)/fanout)
		for i := 0; i < len(level); i += fanout {
			builder := cell.BeginCell().MustStoreUInt(uint64(total), 32)
			limit := i + fanout
			if limit > len(level) {
				limit = len(level)
			}
			for j := i; j < limit; j++ {
				builder.MustStoreRef(level[j])
			}
			next = append(next, builder.EndCell())
			total++
		}
		level = next
	}

	return level[0], total
}

func collectCellRecordsForBenchmark(root *cell.Cell) ([]*storage.CellRecord, error) {
	if root == nil {
		return nil, nil
	}

	seen := map[cell.Hash]struct{}{}
	records := make([]*storage.CellRecord, 0, 1024)
	stack := []*cell.Cell{root}

	for len(stack) > 0 {
		idx := len(stack) - 1
		current := stack[idx]
		stack = stack[:idx]

		hash := current.HashKey()
		if _, ok := seen[hash]; ok {
			continue
		}
		seen[hash] = struct{}{}

		record, err := storage.CellRecordFromCell(current)
		if err != nil {
			return nil, err
		}
		records = append(records, record)

		for i := uint(0); i < current.RefsNum(); i++ {
			ref, err := current.PeekRef(int(i))
			if err != nil {
				return nil, err
			}
			stack = append(stack, ref)
		}
	}

	sort.Slice(records, func(i, j int) bool {
		return bytes.Compare(records[i].Hash, records[j].Hash) < 0
	})
	return records, nil
}

func benchmarkTouchFirstRefChain(tb testing.TB, root *cell.Cell) {
	tb.Helper()

	for current := root; current.RefsNum() > 0; {
		next, err := current.PeekRef(0)
		if err != nil {
			tb.Fatalf("peek ref: %v", err)
		}
		_ = next.HashKey()
		current = next
	}
}

func benchmarkBlockID(seqno uint32) ton.BlockIDExt {
	return ton.BlockIDExt{
		Workchain: -1,
		Shard:     int64(-1 << 63),
		SeqNo:     seqno,
		RootHash:  bytes.Repeat([]byte{byte(seqno)}, 32),
		FileHash:  bytes.Repeat([]byte{byte(seqno + 1)}, 32),
	}
}
