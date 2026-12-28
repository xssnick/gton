package msgpool

import (
	"container/heap"
	"encoding/binary"
	"slices"
	"testing"
)

func TestBranchPagerMergesRunsAndPreservesSnapshots(t *testing.T) {
	const count = 1025
	// Several distinct hashes at the same LT. Truncate in the middle of
	// these groups as well as right before and after the bulk threshold.
	entries := make([]*InternalMessage, count)
	for i := range entries {
		m := &InternalMessage{EnqueuedLT: uint64(i / 13)}
		binary.BigEndian.PutUint64(m.Key[36:], uint64(i))
		entries[i] = m
	}
	for _, sources := range []int{1, 2, 3, 7, 32} {
		for _, width := range []int{1, 7, 8, 17, 256, 10000} {
			for _, deleted := range []int{0, 31, 512, count} {
				checkBranchPages(t, entries, sources, width, deleted)
			}
		}
	}
}

// Equal (lt, hash) pairs in different sources must come out in the order a
// plain container/heap merge gives them, whichever way the runs are copied.
func TestBranchPagerKeepsHeapOrderOnTies(t *testing.T) {
	const count = 600
	for _, sources := range []int{2, 3, 5, 8} {
		for _, repeat := range []int{1, 5, 40} {
			plain := make(branchCursorHeap, sources)
			cursors := make([]*branchCursor, sources)
			for i := range sources {
				stream := make([]*InternalMessage, count)
				for j := range stream {
					// Sources share every key of the first half, then diverge.
					// Repeated keys give runs long enough to be copied in bulk,
					// unique ones keep the sources interleaved.
					key := uint64(j / repeat)
					if j >= count/2 {
						key += uint64(j / 50 * (i + 1))
					}
					stream[j] = &InternalMessage{EnqueuedLT: key}
				}
				plain[i] = &branchCursor{entries: stream}
				plain[i].advance()
				cursors[i] = &branchCursor{entries: stream}
			}

			want := make([]*InternalMessage, 0, sources*count)
			heap.Init(&plain)
			for len(plain) > 0 {
				want = append(want, plain[0].current)
				if plain[0].advance() {
					heap.Fix(&plain, 0)
				} else {
					heap.Pop(&plain)
				}
			}

			cut := mergeBranchCursors(cursors, 9)
			for cut.More {
				cut.LoadMore(133)
			}
			if !slices.Equal(cut.Messages, want) {
				t.Fatalf("sources=%d repeat=%d: ties are not in heap order", sources, repeat)
			}
		}
	}
}

func checkBranchPages(t *testing.T, entries []*InternalMessage, sources, width, deleted int) {
	t.Helper()
	count := len(entries)
	streams := make([][]*InternalMessage, sources)
	want := make([]*InternalMessage, 0, count)
	gone := map[*InternalMessage]struct{}{}
	var last uint64
	for i, msg := range entries {
		j := i / width % sources
		streams[j] = append(streams[j], msg)
		if i < deleted && (i%5 != 1 || deleted == count) {
			gone[msg] = struct{}{}
			last = msg.EnqueuedLT
		} else {
			want = append(want, msg)
		}
	}
	for _, limit := range []int{0, 1, 7, 8, 9, 576, 10000} {
		cursors := make([]*branchCursor, sources)
		for i, stream := range streams {
			cursors[i] = &branchCursor{entries: stream, gone: gone, lastRemovedLT: last}
		}
		cut := mergeBranchCursors(cursors, limit)
		if limit > 0 && len(cut.Messages) != min(limit, len(want)) {
			t.Fatal("wrong first page")
		}
		if cut.LoadMore(0) != 0 {
			t.Fatal("loaded on zero limit")
		}
		for page := 0; cut.More; page++ {
			size := []int{1, 7, 17, 256, 576, 8192}[page%6]
			if n := cut.LoadMore(size); n <= 0 || n > size {
				t.Fatalf("bad page size %d", n)
			}
		}
		if cut.CanLoadMore() || !slices.Equal(cut.Messages, want) {
			t.Fatalf("sources=%d width=%d deleted=%d page=%d: %d != %d or wrong order", sources, width, deleted, limit, len(cut.Messages), len(want))
		}
		clear(cut.Messages)
		for _, stream := range streams {
			if slices.Contains(stream, nil) {
				t.Fatal("cut aliases the immutable queue")
			}
		}
	}
}
