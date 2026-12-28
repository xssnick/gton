package pebblestore

import (
	"bytes"
	"testing"

	"github.com/xssnick/gton/service/storage"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

func TestStateTreeDFSMetadataMatchesLibrary(t *testing.T) {
	root, count := benchmarkCellGraph(t, 8192)
	store, err := Open(Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	}()

	loaded, err := store.ImportStateCellTree(t.Context(), benchmarkBlockID(901), root, 1)
	if err != nil || loaded.HashKey() != root.HashKey() {
		t.Fatalf("save: %v", err)
	}

	stack := []*cell.Cell{root}
	visited := 0
	for len(stack) > 0 {
		cl := stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		record, err := storage.PrepareEncodedCellRecordFromCellMetadata(cl, cl.GetMetadata())
		if err != nil {
			t.Fatal(err)
		}
		if got := loadActiveTestCellRecordBytes(t, store, record.Hash); !bytes.Equal(got, record.Data) {
			t.Fatalf("record %x", record.Hash)
		}

		for i := 0; i < int(cl.RefsNum()); i++ {
			stack = append(stack, cl.MustPeekRef(i))
		}
		visited++
	}
	if visited != count {
		t.Fatalf("visited %d of %d", visited, count)
	}
}
