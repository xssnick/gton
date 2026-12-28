package storage

import (
	"bytes"
	"encoding/binary"
	"sync"
	"testing"

	"github.com/xssnick/tonutils-go/tvm/cell"
)

func TestStateRecordIndexGrowthAndCollisions(t *testing.T) {
	var b stateCellRecordBuilder
	for i := 0; i < 8193; i++ {
		var h cell.Hash
		// Exercise the common prefix case as well as collisions across resizes.
		if i >= 96 {
			binary.BigEndian.PutUint64(h[:8], uint64(i))
		}
		binary.LittleEndian.PutUint64(h[24:], uint64(i))
		b.add(EncodedCellRecord{Hash: h, Data: []byte{byte(i), byte(i >> 8)}})
	}
	set := b.build()
	if !set.Indexed() || set.Len() != 8193 || set.ByteSize() != 2*8193 {
		t.Fatalf("bad dimensions %d,%d", set.Len(), set.ByteSize())
	}
	for i := range set.Records {
		h := set.Records[i].Hash
		if at, ok := set.IndexOf(h); !ok || at != i {
			t.Fatalf("wrong index %d for %d", at, i)
		}
		if data := set.Data(h); len(data) != 2 || int(binary.LittleEndian.Uint16(data)) != i {
			t.Fatalf("wrong bytes %x for %d", data, i)
		}
		h[11] = 1
		if _, ok := set.IndexOf(h); ok || set.Has(h) {
			t.Fatalf("false hit %d", i)
		}
	}
	for _, plain := range []StateCellRecords{NewStateCellRecords(set.Records), NewStateCellRecordChunks([][]EncodedCellRecord{set.Records}, set.ByteSize())} {
		if _, ok := plain.IndexOf(set.Records[2].Hash); ok || plain.Indexed() || !plain.Has(set.Records[2].Hash) {
			t.Fatal("unindexed set changed behavior")
		}
	}
}

func TestStateRecordScratchOwnership(t *testing.T) {
	// Older, still-published overlays must stay valid across subsequent
	// calls reusing a temporary array on this or another goroutine.
	roots := []*cell.Cell{
		benchmarkStateCellViewGraph(t, 64, false),
		benchmarkStateCellViewGraph(t, 512, true),
		benchmarkStateCellViewGraph(t, 4096, false),
	}
	type sample struct {
		set      StateCellRecords
		expected []EncodedCellRecord
	}
	var samples []sample
	for _, root := range roots {
		set, err := prepareReachableStateUpdateCells(root)
		if err != nil {
			t.Fatal(err)
		}
		want := make([]EncodedCellRecord, len(set.Records))
		for i, r := range set.Records {
			want[i] = EncodedCellRecord{Hash: r.Hash, Data: bytes.Clone(r.Data)}
		}
		samples = append(samples, sample{set, want})
	}
	var g sync.WaitGroup
	for i := 0; i < 8; i++ {
		g.Go(func() {
			for j := 0; j < 12; j++ {
				if _, err := prepareReachableStateUpdateCells(roots[(i+j)%len(roots)]); err != nil {
					t.Error(err)
					return
				}
				s := samples[(i+j+1)%len(samples)]
				for at, r := range s.expected {
					if n, ok := s.set.IndexOf(r.Hash); !ok || n != at || !bytes.Equal(s.set.Data(r.Hash), r.Data) {
						t.Errorf("record %d changed", at)
						return
					}
				}
			}
		})
	}
	g.Wait()
}
