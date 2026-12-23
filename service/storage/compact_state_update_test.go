package storage

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

// compactMerkleUpdateFixture reads one scenario of the reference-node corpus
// (generated and checked by the C++ oracle): the previous state and a compact
// update of it.
func compactMerkleUpdateFixture(tb testing.TB, name string) (from, update *cell.Cell) {
	tb.Helper()

	load := func(file string) *cell.Cell {
		raw, err := os.ReadFile(filepath.Join("testdata", "compact_merkle_update", name, file))
		if err != nil {
			tb.Fatal(err)
		}
		root, err := cell.FromBOC(raw)
		if err != nil {
			tb.Fatal(err)
		}
		return root
	}

	return load("from.boc"), load("update.boc")
}

// compactMerkleUpdateBetween generates a compact update between two resident
// trees with the library generator. The read set holds every previous-state
// cell that does not survive into the new state, which is what a transition
// that rewrote exactly those cells would have recorded.
func compactMerkleUpdateBetween(tb testing.TB, from, to *cell.Cell) *cell.Cell {
	tb.Helper()

	kept := map[cell.Hash]struct{}{}
	var collect func(c *cell.Cell)
	collect = func(c *cell.Cell) {
		if _, ok := kept[c.HashKey()]; ok {
			return
		}
		kept[c.HashKey()] = struct{}{}
		for i := 0; i < int(c.RefsNum()); i++ {
			collect(c.MustPeekRef(i))
		}
	}
	collect(to)

	read := cell.NewReadSet(from)
	var record func(c *cell.Cell)
	record = func(c *cell.Cell) {
		if _, ok := kept[c.HashKey()]; ok {
			return
		}
		read.Record(c)
		for i := 0; i < int(c.RefsNum()); i++ {
			record(c.MustPeekRef(i))
		}
	}
	record(from)

	update, err := read.CreateCompactMerkleUpdate(to)
	if err != nil {
		tb.Fatal(err)
	}
	applied, err := cell.ApplyCompactMerkleUpdate(context.Background(), from, update)
	if err != nil {
		tb.Fatalf("generated compact update does not apply: %v", err)
	}
	if applied.HashKey() != to.HashKey() {
		tb.Fatal("generated compact update produces another state")
	}

	return update
}

func stateCellRecordMap(tb testing.TB, prepared StateCellRecords) map[cell.Hash][]byte {
	tb.Helper()

	records := make(map[cell.Hash][]byte, prepared.Len())
	if err := prepared.ForEach(func(record EncodedCellRecord) error {
		records[record.Hash] = record.Data
		return nil
	}); err != nil {
		tb.Fatal(err)
	}

	return records
}

// syncFamilyStateLoader is the loader order every sync-family window uses: the
// block's own records first, the previous state after them. It counts what the
// previous state was asked for.
type syncFamilyStateLoader struct {
	batch    map[cell.Hash][]byte
	previous map[cell.Hash][]byte
	fromPrev map[cell.Hash]int
}

func (l *syncFamilyStateLoader) load(hash cell.Hash) (*cell.Cell, error) {
	if encoded, ok := l.batch[hash]; ok {
		return DecodeLazyCellRecordTrusted(hash[:], encoded, l.load)
	}
	encoded, ok := l.previous[hash]
	if !ok {
		return nil, cell.ErrLazyRefNotFound
	}
	l.fromPrev[hash]++

	return DecodeLazyCellRecordTrusted(hash[:], encoded, l.load)
}

// rightSideBoundaries lists the hashes the right side of an update leaves as
// level merkle_depth+1 pruned branches.
func rightSideBoundaries(tb testing.TB, root *cell.Cell) []cell.Hash {
	tb.Helper()

	type visit struct {
		hash  cell.Hash
		depth int
	}

	var boundaries []cell.Hash
	seen := map[visit]struct{}{}
	var walk func(c *cell.Cell, merkleDepth int)
	walk = func(c *cell.Cell, merkleDepth int) {
		key := visit{hash: c.HashKey(), depth: merkleDepth}
		if _, ok := seen[key]; ok {
			return
		}
		seen[key] = struct{}{}

		if c.GetType() == cell.PrunedCellType {
			if c.Level() == merkleDepth+1 {
				boundaries = append(boundaries, c.HashKeyAt(merkleDepth))
			}
			return
		}

		childDepth := merkleDepth
		switch c.GetType() {
		case cell.MerkleProofCellType, cell.MerkleUpdateCellType:
			childDepth++
		}
		for i := 0; i < int(c.RefsNum()); i++ {
			walk(c.MustPeekRef(i), childDepth)
		}
	}
	walk(root, 0)

	return boundaries
}

func TestPrepareStateUpdateCellsCompactMatchesTheAppliedState(t *testing.T) {
	for _, name := range []string{
		"hand_new_merkle_depths",
		"hand_nested_merkle_update",
		"crafted_right_to_right_pruned",
	} {
		t.Run(name, func(t *testing.T) {
			from, update := compactMerkleUpdateFixture(t, name)
			want, err := cell.ApplyCompactMerkleUpdate(context.Background(), from, update)
			if err != nil {
				t.Fatal(err)
			}

			prepared, err := PrepareStateUpdateCells(update)
			if err != nil {
				t.Fatal(err)
			}
			previous, err := PrepareReachableStateCells(from)
			if err != nil {
				t.Fatal(err)
			}

			loader := &syncFamilyStateLoader{
				batch:    stateCellRecordMap(t, prepared),
				previous: stateCellRecordMap(t, previous),
				fromPrev: map[cell.Hash]int{},
			}
			got, err := loader.load(want.HashKey())
			if err != nil {
				t.Fatalf("load the new state root from the block's records: %v", err)
			}
			if err = walkLockstep(t, "state", want, got); err != nil {
				t.Fatalf("records do not rebuild the applied state: %v", err)
			}
		})
	}
}

// A compact update may leave a pruned branch for a cell that its own right side
// defines at another Merkle depth. Nothing of the previous state has that hash,
// so a sync path that took every boundary for a previous-state cell would
// store a reference that resolves nowhere. The record of the defining
// occurrence is keyed by the same hash, and the batch is asked first.
func TestPrepareStateUpdateCellsResolvesRightToRightBoundaryInsideTheBatch(t *testing.T) {
	from, update := compactMerkleUpdateFixture(t, "crafted_right_to_right_pruned")

	header, err := cell.UnpackMerkleUpdateHeader(update)
	if err != nil {
		t.Fatal(err)
	}
	if !header.Compact {
		t.Fatal("fixture is not a compact update")
	}

	prepared, err := PrepareStateUpdateCells(update)
	if err != nil {
		t.Fatal(err)
	}
	previousRecords, err := PrepareReachableStateCells(from)
	if err != nil {
		t.Fatal(err)
	}
	batch := stateCellRecordMap(t, prepared)
	previous := stateCellRecordMap(t, previousRecords)

	newRoot, err := cell.MerkleUpdateNewRoot(update)
	if err != nil {
		t.Fatal(err)
	}

	var rightToRight []cell.Hash
	for _, hash := range rightSideBoundaries(t, newRoot) {
		if _, old := previous[hash]; old {
			continue
		}
		if _, own := batch[hash]; !own {
			t.Fatalf("boundary %x is neither a previous-state cell nor a cell of this update", hash[:])
		}
		rightToRight = append(rightToRight, hash)
	}
	if len(rightToRight) == 0 {
		t.Fatal("fixture has no right-to-right boundary: it no longer tests what it is named for")
	}

	loader := &syncFamilyStateLoader{batch: batch, previous: previous, fromPrev: map[cell.Hash]int{}}
	got, err := loader.load(header.NewHash)
	if err != nil {
		t.Fatal(err)
	}
	want, err := cell.ApplyCompactMerkleUpdate(context.Background(), from, update)
	if err != nil {
		t.Fatal(err)
	}
	if err = walkLockstep(t, "state", want, got); err != nil {
		t.Fatalf("right-to-right boundary does not resolve: %v", err)
	}
	for _, hash := range rightToRight {
		if loader.fromPrev[hash] != 0 {
			t.Fatalf("right-to-right boundary %x was asked of the previous state", hash[:])
		}
	}

	// The same records with the previous state alone must NOT resolve the
	// boundary: that is the failure the batch-first order prevents.
	stale := &syncFamilyStateLoader{batch: map[cell.Hash][]byte{}, previous: previous, fromPrev: map[cell.Hash]int{}}
	if _, err = stale.load(rightToRight[0]); !errors.Is(err, cell.ErrLazyRefNotFound) {
		t.Fatalf("previous state resolved a right-to-right boundary: %v", err)
	}
}

// The sync family does not validate a compact update, exactly like the
// reference build_next_state. The reference apply rejects this update (the
// boundary comes before the cell it names), and the records are still the new
// state its header names; only a path that applies may reject it.
func TestPrepareStateUpdateCellsDoesNotValidateACompactUpdate(t *testing.T) {
	from, update := compactMerkleUpdateFixture(t, "crafted_right_to_right_pruned_before_def")

	if _, err := cell.ApplyCompactMerkleUpdate(context.Background(), from, update); !errors.Is(err, cell.ErrMerkleUpdateInvalid) {
		t.Fatalf("apply verdict = %v, want an invalid update", err)
	}

	header, err := cell.UnpackMerkleUpdateHeader(update)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := PrepareStateUpdateCells(update)
	if err != nil {
		t.Fatal(err)
	}
	if !prepared.Has(header.NewHash) {
		t.Fatal("records do not hold the state the header names")
	}
}

func TestPrepareStateUpdateCellsBothFormatsGiveTheSameState(t *testing.T) {
	previous, _ := benchmarkCellGraph(t, 256)
	next := cell.BeginCell().MustStoreUInt(0xC0FFEE, 32).MustStoreRef(previous.MustPeekRef(0)).MustStoreRef(previous.MustPeekRef(1)).EndCell()

	classic, err := cell.CreateMerkleUpdate(previous, next)
	if err != nil {
		t.Fatal(err)
	}
	compact := compactMerkleUpdateBetween(t, previous, next)

	previousRecords, err := PrepareReachableStateCells(previous)
	if err != nil {
		t.Fatal(err)
	}

	for name, update := range map[string]*cell.Cell{"classic": classic, "compact": compact} {
		prepared, err := PrepareStateUpdateCells(update)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		loader := &syncFamilyStateLoader{
			batch:    stateCellRecordMap(t, prepared),
			previous: stateCellRecordMap(t, previousRecords),
			fromPrev: map[cell.Hash]int{},
		}
		got, err := loader.load(next.HashKey())
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if err = walkLockstep(t, name, next, got); err != nil {
			t.Fatal(err)
		}
	}

	compactRecords, err := PrepareStateUpdateCells(compact)
	if err != nil {
		t.Fatal(err)
	}
	if compactRecords.Len() != 1 {
		t.Fatalf("compact update of a one-cell change carries %d cells", compactRecords.Len())
	}
}

func TestPrepareStateUpdateCellsRejectsMalformedUpdates(t *testing.T) {
	previous, _ := benchmarkCellGraph(t, 16)
	next := cell.BeginCell().MustStoreUInt(1, 32).MustStoreRef(previous).EndCell()
	compact := compactMerkleUpdateBetween(t, previous, next)

	right := compact.MustPeekRef(1)
	oldCompact := compact.MustPeekRef(0)
	body := compact.MustBeginParse().MustLoadSlice(552)

	// The right child must be the MERKLE_PROOF the header describes.
	swapped := cell.BeginCell().MustStoreSlice(body, 552).MustStoreRef(right).MustStoreRef(oldCompact).EndCell()
	if _, err := PrepareStateUpdateCells(swapped); !errors.Is(err, cell.ErrMerkleUpdateInvalid) {
		t.Fatalf("swapped children: %v", err)
	}

	forged := bytes.Clone(body)
	forged[1+32] ^= 0xFF
	wrongHash := cell.BeginCell().MustStoreSlice(forged, 552).MustStoreRef(oldCompact).MustStoreRef(right).EndCell()
	if _, err := PrepareStateUpdateCells(wrongHash); !errors.Is(err, cell.ErrMerkleUpdateInvalid) {
		t.Fatalf("forged new hash: %v", err)
	}

	ordinary := cell.BeginCell().MustStoreUInt(7, 8).EndCell()
	if _, err := PrepareStateUpdateCells(ordinary); !errors.Is(err, cell.ErrMerkleUpdateInvalid) {
		t.Fatalf("ordinary cell: %v", err)
	}
}

func blockForStateUpdateMeta(update *cell.Cell) (ton.BlockIDExt, *tlb.Block) {
	id := ton.BlockIDExt{
		Workchain: -1,
		Shard:     -0x8000000000000000,
		SeqNo:     7,
		RootHash:  bytes.Repeat([]byte{1}, 32),
		FileHash:  bytes.Repeat([]byte{2}, 32),
	}
	block := &tlb.Block{StateUpdate: update}
	block.BlockInfo.PrevRef.Prev1 = tlb.ExtBlkRef{
		SeqNo:    6,
		RootHash: bytes.Repeat([]byte{3}, 32),
		FileHash: bytes.Repeat([]byte{4}, 32),
	}

	return id, block
}

func TestBuildBlockMetaReadsTheStateHashFromTheUpdateHeader(t *testing.T) {
	previous, _ := benchmarkCellGraph(t, 64)
	next := cell.BeginCell().MustStoreUInt(2, 32).MustStoreRef(previous.MustPeekRef(0)).EndCell()
	nextHash := next.HashKey()

	classic, err := cell.CreateMerkleUpdate(previous, next)
	if err != nil {
		t.Fatal(err)
	}
	compact := compactMerkleUpdateBetween(t, previous, next)

	// The naive read this replaces is silently wrong for the compact format:
	// the second reference is a MERKLE_PROOF cell with a hash of its own.
	if compact.MustPeekRef(1).HashKeyAt(0) == nextHash {
		t.Fatal("compact right child hashes as the state: the regression this test guards is gone")
	}

	for name, update := range map[string]*cell.Cell{"classic": classic, "compact": compact} {
		t.Run(name, func(t *testing.T) {
			id, block := blockForStateUpdateMeta(update)
			meta, err := BuildBlockMetaFromParsedBlock(id, block)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(meta.StateRootHash, nextHash[:]) {
				t.Fatalf("state root hash = %x, want %x", meta.StateRootHash, nextHash[:])
			}
		})

		// The same update as a block proof carries it: a raw proof body in
		// which the states are pruned and the update cell has level 1.
		t.Run(name+"/in-proof", func(t *testing.T) {
			holder := cell.BeginCell().MustStoreUInt(0x11ef55aa, 32).MustStoreRef(update).EndCell()

			read := cell.NewReadSet(holder)
			traced := read.Root()
			updateSlice := traced.MustBeginParse().MustLoadRef()
			if name == "compact" {
				// The reference header check reads the right MERKLE_PROOF
				// cell, so an honest proof reveals it.
				updateSlice.MustLoadRef()
				if _, err := updateSlice.LoadRef(); err != nil {
					t.Fatal(err)
				}
			}
			proof, err := read.Proof()
			if err != nil {
				t.Fatal(err)
			}
			body, err := cell.UnwrapProof(proof, holder.Hash())
			if err != nil {
				t.Fatal(err)
			}
			inProof := body.MustPeekRef(0)
			if inProof.Level() == 0 {
				t.Fatal("proof kept the whole update: the proof-body case is not exercised")
			}

			id, block := blockForStateUpdateMeta(inProof)
			meta, err := BuildBlockMetaFromParsedBlock(id, block)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(meta.StateRootHash, nextHash[:]) {
				t.Fatalf("state root hash = %x, want %x", meta.StateRootHash, nextHash[:])
			}
		})
	}

	// A proof of a compact block that hides the right child cannot vouch for
	// the header: the reference node fails there, and so does this one.
	t.Run("compact/in-proof-without-right-child", func(t *testing.T) {
		holder := cell.BeginCell().MustStoreUInt(0x11ef55aa, 32).MustStoreRef(compact).EndCell()
		read := cell.NewReadSet(holder)
		read.Root().MustBeginParse().MustLoadRef()
		proof, err := read.Proof()
		if err != nil {
			t.Fatal(err)
		}
		body, err := cell.UnwrapProof(proof, holder.Hash())
		if err != nil {
			t.Fatal(err)
		}

		id, block := blockForStateUpdateMeta(body.MustPeekRef(0))
		if _, err = BuildBlockMetaFromParsedBlock(id, block); !errors.Is(err, cell.ErrMerkleUpdateInvalid) {
			t.Fatalf("meta from a header-only compact proof: %v", err)
		}
	})
}

func TestCompactFixtureHeadersMatchTheReferenceNode(t *testing.T) {
	// expect_header of the oracle manifest for this scenario.
	from, update := compactMerkleUpdateFixture(t, "crafted_right_to_right_pruned")
	header, err := cell.UnpackMerkleUpdateHeader(update)
	if err != nil {
		t.Fatal(err)
	}
	if hex.EncodeToString(header.OldHash[:]) != "4672a2c2fc47cec1a12f67ff3096dd0d0a124898ee472c15d2eee83ca12b46c8" ||
		hex.EncodeToString(header.NewHash[:]) != "7655853760793c90404d78d39f036780d00b07cdd8b97d14e7d8c5dabdc82299" ||
		header.OldDepth != 3 || header.NewDepth != 2 {
		t.Fatalf("header = %+v", header)
	}
	if err = header.CheckOldRoot(from); err != nil {
		t.Fatal(err)
	}
}

// The right side of a compact update may spell one cell twice: expanded first,
// then with its child left as a boundary that names the already built cell.
// Both spellings share a state hash, so only one is recorded, and it has to be
// the expanded one: nothing else holds the child.
func TestPrepareStateUpdateCellsKeepsChildrenOfRespelledCell(t *testing.T) {
	from := cell.BeginCell().MustStoreUInt(1, 32).EndCell()
	child := cell.BeginCell().MustStoreUInt(3, 32).
		MustStoreRef(cell.BeginCell().MustStoreUInt(4, 64).EndCell()).EndCell()
	shared := cell.BeginCell().MustStoreUInt(5, 32).MustStoreRef(child).EndCell()
	to := cell.BeginCell().MustStoreUInt(2, 32).MustStoreRef(shared).MustStoreRef(shared).EndCell()

	prunedChild, err := cell.CreatePrunedBranch(child, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	respelled := cell.BeginCell().MustStoreUInt(5, 32).MustStoreRef(prunedChild).EndCell()
	right, err := cell.CreateMerkleProof(
		cell.BeginCell().MustStoreUInt(2, 32).MustStoreRef(shared).MustStoreRef(respelled).EndCell(),
	)
	if err != nil {
		t.Fatal(err)
	}

	honest := compactMerkleUpdateBetween(t, from, to)
	header := honest.MustBeginParse().MustLoadSlice(honest.BitsSize())
	update := cell.BeginCell().MustStoreSlice(header, honest.BitsSize()).
		MustStoreRef(honest.MustPeekRef(0)).MustStoreRef(right).EndCell()

	applied, err := cell.ApplyCompactMerkleUpdate(context.Background(), from, update)
	if err != nil {
		t.Fatalf("apply respelled update: %v", err)
	}
	if applied.HashKey() != to.HashKey() {
		t.Fatal("respelled update produces another state")
	}

	records, err := PrepareStateUpdateCells(update)
	if err != nil {
		t.Fatal(err)
	}
	var requireRecorded func(c *cell.Cell)
	requireRecorded = func(c *cell.Cell) {
		if !records.Has(c.HashKey()) {
			t.Fatalf("new state cell %x is not recorded", c.Hash())
		}
		for i := 0; i < int(c.RefsNum()); i++ {
			requireRecorded(c.MustPeekRef(i))
		}
	}
	requireRecorded(to)
}
