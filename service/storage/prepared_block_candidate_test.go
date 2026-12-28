package storage

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/xssnick/tonutils-go/tvm/cell"
)

// preparedTestBlockRoot is the smallest root the canonical block serializer
// accepts: block#11ef55aa over a masterchain block_info#9bc7a987 with the
// given header flags, and the three other references as supplied.
func preparedTestBlockRoot(flags uint64, valueFlow, update, extra *cell.Cell) *cell.Cell {
	info := cell.BeginCell().
		MustStoreUInt(0x9bc7a987, 32).
		MustStoreUInt(0, 32).
		MustStoreUInt(0, 8).
		MustStoreUInt(flags, 8).
		MustStoreUInt(42, 32).
		MustStoreUInt(0, 32).
		MustStoreUInt(0, 2+6).
		MustStoreInt(-1, 32).
		MustStoreUInt(1<<63, 64).
		MustStoreUInt(1700000000, 32).
		MustStoreUInt(1000, 64).
		MustStoreUInt(1001, 64).
		MustStoreUInt(0, 32*4).
		MustStoreRef(cell.BeginCell().MustStoreUInt(41, 32).EndCell()).
		EndCell()

	return cell.BeginCell().
		MustStoreUInt(0x11ef55aa, 32).
		MustStoreInt(-239, 32).
		MustStoreRef(info).
		MustStoreRef(valueFlow).
		MustStoreRef(update).
		MustStoreRef(extra).
		EndCell()
}

func preparedTestTinyBlock(flags uint64) *cell.Cell {
	leaf := func(v uint64) *cell.Cell {
		return cell.BeginCell().MustStoreUInt(v, 64).EndCell()
	}

	return preparedTestBlockRoot(flags, leaf(1), leaf(2), leaf(3))
}

// The file mode is the block's own: BlockInfo.flags bit 1 selects the bytes
// without per-cell hashes (reference mode 23), every other block keeps them
// (mode 31). The file hash in the capsule's id is of exactly those bytes.
func TestPreparedBlockCandidateSerializesByTheBlockFlag(t *testing.T) {
	// Deep enough for the serializer to store hashes for some cells in mode 31;
	// a block of a few cells has the same bytes in both modes.
	deep := cell.BeginCell().MustStoreUInt(0, 32).EndCell()
	for i := 1; i < 200; i++ {
		deep = cell.BeginCell().MustStoreUInt(uint64(i), 32).MustStoreRef(deep).EndCell()
	}
	leaf := cell.BeginCell().MustStoreUInt(9, 64).EndCell()

	var sizes [2]int
	for i, flags := range []uint64{0, 2} {
		root := preparedTestBlockRoot(flags, leaf, deep, leaf)
		prepared, err := PrepareBlockCandidate(-1, -1<<63, 42, root)
		if err != nil {
			t.Fatal(err)
		}

		want := root.ToBOCWithOptions(cell.BOCSerializeOptions{
			WithCRC32C:    true,
			WithIndex:     true,
			WithCacheBits: true,
			WithIntHashes: flags&2 == 0,
		})
		if !bytes.Equal(prepared.CanonicalBlockBOC(), want) {
			t.Fatalf("flags %d: block bytes are not the mode the flag selects", flags)
		}

		id := prepared.ID()
		fileHash := sha256.Sum256(want)
		if !bytes.Equal(id.FileHash, fileHash[:]) {
			t.Fatalf("flags %d: file hash is not of the canonical bytes", flags)
		}
		libraryHash, err := cell.ComputeFileHash(root)
		if err != nil {
			t.Fatal(err)
		}
		if libraryHash != fileHash {
			t.Fatalf("flags %d: file hash differs from cell.ComputeFileHash", flags)
		}

		reparsed, err := cell.FromBOC(want)
		if err != nil {
			t.Fatal(err)
		}
		if reparsed.HashKey() != root.HashKey() {
			t.Fatalf("flags %d: block bytes parse to another root", flags)
		}
		sizes[i] = len(want)
	}
	if sizes[1] >= sizes[0] {
		t.Fatalf("mode 23 bytes (%d) are not smaller than mode 31 (%d): the modes were not told apart", sizes[1], sizes[0])
	}
}

// The reference node fails to serialize anything that does not unpack as a
// block; there is no default mode to fall back to.
func TestPreparedBlockCandidateRejectsANonBlockRoot(t *testing.T) {
	for name, root := range map[string]*cell.Cell{
		"not a block":       cell.BeginCell().MustStoreUInt(0xb10c, 32).EndCell(),
		"unsupported flags": preparedTestTinyBlock(4),
	} {
		if _, err := PrepareBlockCandidate(-1, -1<<63, 42, root); !errors.Is(err, cell.ErrNotBlock) {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

func TestPreparedBlockCandidateBindsCanonicalSerialization(t *testing.T) {
	root := preparedTestTinyBlock(0)
	prepared, err := PrepareBlockCandidate(-1, -1<<63, 42, root)
	if err != nil {
		t.Fatal(err)
	}

	id := prepared.ID()
	if !bytes.Equal(id.RootHash, root.Hash()) {
		t.Fatal("prepared candidate root hash differs from its root")
	}
	fileHash := sha256.Sum256(prepared.BlockBOC())
	if !bytes.Equal(id.FileHash, fileHash[:]) {
		t.Fatal("prepared candidate file hash differs from its canonical BOC")
	}
	if prepared.Root() == root {
		t.Fatal("prepared candidate retained the caller's root ownership")
	}
	if prepared.Root().HashKey() != root.HashKey() {
		t.Fatal("prepared candidate detached root changed the block hash")
	}

	// ID returns ownership-safe slices; changing a consumer's copy cannot alter
	// the sealed identity later handed to another package.
	id.RootHash[0] ^= 0xff
	id.FileHash[0] ^= 0xff
	again := prepared.ID()
	if !bytes.Equal(again.RootHash, root.Hash()) || !bytes.Equal(again.FileHash, fileHash[:]) {
		t.Fatal("mutating a returned block ID changed the prepared artifact")
	}

	// BOC ownership is isolated for the same reason: the trusted cache path no
	// longer rehashes it after accepting this capsule.
	exposedBOC := prepared.BlockBOC()
	exposedBOC[len(exposedBOC)-1] ^= 0xff
	if gotHash := sha256.Sum256(prepared.BlockBOC()); !bytes.Equal(gotHash[:], fileHash[:]) {
		t.Fatal("mutating a returned BOC changed the prepared artifact")
	}
}

func TestPreparedBlockCandidateDetachesCombinedBOCArena(t *testing.T) {
	shared := cell.BeginCell().MustStoreUInt(0x5a, 8).EndCell()
	blockRoot := preparedTestBlockRoot(0,
		cell.BeginCell().MustStoreUInt(1, 1).MustStoreRef(shared).EndCell(),
		cell.BeginCell().MustStoreUInt(0, 1).MustStoreRef(shared).EndCell(),
		cell.BeginCell().MustStoreUInt(3, 8).EndCell(),
	)
	collatedRoot := cell.BeginCell().MustStoreUInt(0xc011a7ed, 32).
		MustStoreRef(cell.BeginCell().MustStoreUInt(0xbeef, 16).EndCell()).
		EndCell()
	combined := cell.ToBOCWithOptions(
		[]*cell.Cell{blockRoot, collatedRoot},
		cell.BOCSerializeOptions{WithCRC32C: true},
	)
	roots, err := cell.FromBOCMultiRoot(combined)
	if err != nil {
		t.Fatal(err)
	}

	prepared, err := PrepareBlockCandidate(0, -1<<63, 7, roots[0])
	if err != nil {
		t.Fatal(err)
	}
	detachedCells := collectPreparedTestCells(prepared.Root())
	sourceCells := collectPreparedTestCells(roots...)
	for detached := range detachedCells {
		if _, aliases := sourceCells[detached]; aliases {
			t.Fatal("prepared block retained a cell from the combined parse arena")
		}
	}
	if len(detachedCells) != len(collectPreparedTestCells(roots[0])) {
		t.Fatal("prepared block copied cells outside the reachable block DAG")
	}

	wantBOC := roots[0].ToBOCWithOptions(cell.BOCSerializeOptions{
		WithCRC32C:    true,
		WithIndex:     true,
		WithCacheBits: true,
		WithIntHashes: true,
	})
	if got := prepared.BlockBOC(); !bytes.Equal(got, wantBOC) {
		t.Fatal("detaching the combined candidate changed the canonical block BOC")
	}
	left := prepared.Root().MustPeekRef(1).MustPeekRef(0)
	right := prepared.Root().MustPeekRef(2).MustPeekRef(0)
	if left != right {
		t.Fatal("detached prepared block lost shared-reference identity")
	}
}

func collectPreparedTestCells(roots ...*cell.Cell) map[*cell.Cell]struct{} {
	seen := make(map[*cell.Cell]struct{})
	queue := append([]*cell.Cell(nil), roots...)
	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]
		if _, exists := seen[current]; exists {
			continue
		}

		seen[current] = struct{}{}
		for i := 0; i < int(current.RefsNum()); i++ {
			queue = append(queue, current.MustPeekRef(i))
		}
	}

	return seen
}
