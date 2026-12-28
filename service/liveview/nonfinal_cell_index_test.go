package liveview

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/xssnick/gton/service/storage"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

func TestNonfinalCellIndexPrefixCollisionAndReplacement(t *testing.T) {
	live := New(noopBacking{}, Options{NonFinalEnabled: true})
	live.mu.Lock()
	defer live.mu.Unlock()
	blocks := []ton.BlockIDExt{testNonfinalIndexBlock(1, 1), testNonfinalIndexBlock(2, 2), testNonfinalIndexBlock(3, 3)}
	// The full hashes differ in their last byte, so they share a bucket.
	var a, b, absent cell.Hash
	a[31], b[31], absent[31] = 11, 12, 13
	put := func(i int, x, y byte) {
		block := blocks[i]
		chunks := [][]storage.EncodedCellRecord{
			{{Hash: a, Data: []byte{x}}},
			{{Hash: b, Data: []byte{y}}, {Hash: absent}},
		}
		live.putNonfinalPendingLocked(storage.BlockKey(block), liveNonfinalPending{block: block, cells: storage.NewStateCellRecordChunks(chunks, 2)})
	}
	get := func(i int, h cell.Hash, want byte) {
		t.Helper()
		data, err := live.nonfinalCellDataLocked(blocks[i], h)
		if want == 0 {
			if !errors.Is(err, storage.ErrNotFound) || data != nil {
				t.Fatalf("block %d unexpected %x, %v", i, data, err)
			}
		} else if err != nil || !bytes.Equal(data, []byte{want}) {
			t.Fatalf("block %d hash %x got %x %v, want %d", i, h, data, err, want)
		}
	}
	put(0, 1, 2)
	put(1, 3, 4)
	put(2, 5, 6)
	put(0, 7, 8) // reinsertion reorders the chain but not the block positions
	get(0, a, 7)
	get(1, b, 4)
	get(2, a, 5)
	get(2, absent, 0)
	live.deleteNonfinalPendingLocked(storage.BlockKey(blocks[1]))
	get(1, a, 0)
	get(2, b, 6)
	live.putNonfinalPendingLocked(storage.BlockKey(blocks[2]), liveNonfinalPending{block: blocks[2]})
	get(2, b, 8)
	live.deleteNonfinalPendingLocked(storage.BlockKey(blocks[0]))
	get(2, a, 0)
	if len(live.nonFinalCellIndex) != 0 {
		t.Fatal("leftover cell index")
	}
}

func TestNonfinalCellIndexPromotesAndDrains(t *testing.T) {
	live := New(noopBacking{}, Options{NonFinalEnabled: true})
	live.mu.Lock()
	defer live.mu.Unlock()
	first, second := testNonfinalIndexBlock(51, 1), testNonfinalIndexBlock(52, 1)
	records, err := storage.PrepareReachableStateCells(cell.BeginCell().MustStoreUInt(1, 1).EndCell())
	if err != nil {
		t.Fatal(err)
	}
	rec := records.Records[0]
	publish := func(id ton.BlockIDExt, cells storage.StateCellRecords) {
		live.putNonfinalPendingLocked(storage.BlockKey(id), liveNonfinalPending{block: id, cells: cells})
	}
	check := func(id ton.BlockIDExt) {
		t.Helper()
		if got, err := live.nonfinalCellDataLocked(id, rec.Hash); err != nil || !bytes.Equal(got, rec.Data) {
			t.Fatalf("lost record: %x %v", got, err)
		}
	}
	publish(first, records)
	check(first)
	if _, err := live.nonfinalCellDataLocked(second, rec.Hash); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("unknown block: %v", err)
	}
	publish(first, storage.StateCellRecords{})
	if _, err := live.nonfinalCellDataLocked(first, rec.Hash); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("old single-block index: %v", err)
	}
	publish(first, records)
	large := make([]storage.EncodedCellRecord, 10000)
	for i := range large {
		binary.LittleEndian.PutUint64(large[i].Hash[:8], uint64(i))
		large[i].Data = []byte{9}
	}
	publish(second, storage.NewStateCellRecords(large))
	unknown := testNonfinalIndexBlock(53, 1)
	if b, err := live.nonfinalCellDataLocked(unknown, rec.Hash); b != nil || !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("known cell for unknown owner: %x %v", b, err)
	}
	var miss cell.Hash
	binary.LittleEndian.PutUint64(miss[:8], 10001)
	if b, err := live.nonfinalCellDataLocked(first, miss); b != nil || !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("missing cell for known owner: %x %v", b, err)
	}
	check(first)
	check(second)
	live.deleteNonfinalPendingLocked(storage.BlockKey(second))
	check(first)
	live.deleteNonfinalPendingLocked(storage.BlockKey(first))
	if live.nonFinalCellIndex != nil || live.nonFinalSingle.Indexed() {
		t.Fatal("burst table retained after draining")
	}
	publish(second, records)
	check(second)
}
