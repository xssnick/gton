package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/xssnick/gton/service/storage"

	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

// stateUpdateBetween generates a state update between two resident trees with
// the library generators, in the requested format. The read set holds every
// previous-state cell that does not survive into the new state, which is what
// a transition that rewrote exactly those cells would have recorded.
func stateUpdateBetween(tb testing.TB, from, to *cell.Cell, compact bool) *cell.Cell {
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

	var update *cell.Cell
	var err error
	if compact {
		update, err = read.CreateCompactMerkleUpdate(to)
	} else {
		update, err = read.CreateMerkleUpdate(to)
	}
	if err != nil {
		tb.Fatal(err)
	}

	applied, err := cell.ApplyAnyMerkleUpdate(context.Background(), from, update)
	if err != nil {
		tb.Fatalf("generated update does not apply: %v", err)
	}
	if applied.HashKey() != to.HashKey() {
		tb.Fatal("generated update produces another state")
	}

	header, err := cell.UnpackMerkleUpdateHeader(update)
	if err != nil {
		tb.Fatal(err)
	}
	if header.Compact != compact {
		tb.Fatalf("generated update compact=%t, want %t", header.Compact, compact)
	}

	return update
}

// countingCellDB stands for the cell database under a sync window: records by
// hash, every lookup counted. Cells come back as lazy placeholders whose own
// children are looked up through it again.
type countingCellDB struct {
	records map[cell.Hash][]byte
	loads   int
}

func newCountingCellDB(tb testing.TB, roots ...*cell.Cell) *countingCellDB {
	tb.Helper()

	db := &countingCellDB{records: map[cell.Hash][]byte{}}
	for _, root := range roots {
		prepared, err := storage.PrepareReachableStateCells(root)
		if err != nil {
			tb.Fatal(err)
		}
		if err = prepared.ForEach(func(record storage.EncodedCellRecord) error {
			db.records[record.Hash] = record.Data
			return nil
		}); err != nil {
			tb.Fatal(err)
		}
	}

	return db
}

func (db *countingCellDB) load(hash cell.Hash) (*cell.Cell, error) {
	encoded, ok := db.records[hash]
	if !ok {
		return nil, cell.ErrLazyRefNotFound
	}
	db.loads++

	return storage.DecodeLazyCellRecordTrusted(hash[:], encoded, db.load)
}

func (db *countingCellDB) lazyState(tb testing.TB, root *cell.Cell) *storage.BlockState {
	tb.Helper()

	lazy, err := db.load(root.HashKey())
	if err != nil {
		tb.Fatal(err)
	}
	hash := root.HashKey()

	return &storage.BlockState{Cell: lazy, StateRootHash: hash[:]}
}

// stateUpdateTreePair is a previous state and a successor that rewrites every
// fourth leaf of it, over the fan-out-4 tree the flow benchmark uses.
func stateUpdateTreePair(leaves int, salt uint64) (previous, next *cell.Cell) {
	var payload [64]byte
	for i := range payload {
		payload[i] = byte(i)
	}

	before := make([]*cell.Cell, leaves)
	after := make([]*cell.Cell, leaves)
	for i := range before {
		before[i] = cell.BeginCell().MustStoreUInt(uint64(i), 32).MustStoreUInt(salt, 32).
			MustStoreUInt(0, 8).MustStoreSlice(payload[:], 512).EndCell()
		after[i] = before[i]
		if i%4 == 0 {
			after[i] = cell.BeginCell().MustStoreUInt(uint64(i), 32).MustStoreUInt(salt, 32).
				MustStoreUInt(1, 8).MustStoreSlice(payload[:], 512).EndCell()
		}
	}

	return buildStateUpdateFlowTree(before, nil), buildStateUpdateFlowTree(after, nil)
}

// The sync family is walk-free in the reference node (build_next_state) and
// stays walk-free here for both formats: preparing and applying an update over
// a cell-database-backed previous state reads nothing of that state. A compact
// update costs the previous state exactly what a MERKLE_UPDATE costs it: zero.
func TestSyncApplyReadsNoPreviousStateCellsInEitherFormat(t *testing.T) {
	previous, next := stateUpdateTreePair(1024, 0)

	var loads [2]int
	for i, compact := range []bool{false, true} {
		update := stateUpdateBetween(t, previous, next, compact)

		db := newCountingCellDB(t, previous)
		state := db.lazyState(t, previous)
		window := newTestStateCellWindowCache(db.load)
		db.loads = 0

		prepared, err := storage.PrepareStateUpdateCells(update)
		if err != nil {
			t.Fatal(err)
		}
		applied, err := window.applyPreparedMerkleUpdate([]*storage.BlockState{state}, update, prepared)
		if err != nil {
			t.Fatalf("compact=%t: %v", compact, err)
		}
		loads[i] = db.loads

		if applied.NextRoot.HashKey() != next.HashKey() {
			t.Fatalf("compact=%t: applied another state", compact)
		}
		if applied.PreviousRoot.HashKey() != previous.HashKey() {
			t.Fatalf("compact=%t: reported another previous state", compact)
		}
		assertResolvedCellTreeEqual(t, applied.NextRoot, next)
	}

	if loads[0] != 0 || loads[1] != 0 {
		t.Fatalf("previous-state loads: classic=%d compact=%d, want 0 and 0", loads[0], loads[1])
	}
}

func TestNextMasterApplyWindowAcceptsBothUpdateFormats(t *testing.T) {
	previous, next := stateUpdateTreePair(256, 0)

	for _, compact := range []bool{false, true} {
		update := stateUpdateBetween(t, previous, next, compact)

		db := newCountingCellDB(t, previous)
		state := db.lazyState(t, previous)
		window := newNextMasterApplyCellWindow(db.load, &lazyCellLoadCounters{})
		db.loads = 0

		prepared, err := storage.PrepareStateUpdateCells(update)
		if err != nil {
			t.Fatal(err)
		}
		block := PreparedBlock{StateUpdate: update, StateUpdateToCells: prepared}
		applied, err := window.applyBlockStateUpdate([]*storage.BlockState{state}, block)
		if err != nil {
			t.Fatalf("compact=%t: %v", compact, err)
		}
		if db.loads != 0 {
			t.Fatalf("compact=%t: apply read %d previous-state cells", compact, db.loads)
		}
		assertResolvedCellTreeEqual(t, applied.NextRoot, next)

		// An update of another parent is refused by the header alone.
		other, _ := stateUpdateTreePair(256, 1)
		otherDB := newCountingCellDB(t, other)
		otherWindow := newNextMasterApplyCellWindow(otherDB.load, &lazyCellLoadCounters{})
		_, err = otherWindow.applyBlockStateUpdate([]*storage.BlockState{otherDB.lazyState(t, other)}, block)
		if !errors.Is(err, cell.ErrMerkleUpdateRootMismatch) {
			t.Fatalf("compact=%t: update applied to another parent: %v", compact, err)
		}
	}
}

// After a merge the previous root is the synthetic split_state cell over the
// two shard states. It is never stored; the header names its hash and its
// depth, and for a compact update its bit is the first one of the bitmap.
func TestSyncApplyAfterMergeInBothUpdateFormats(t *testing.T) {
	left, leftNext := stateUpdateTreePair(256, 1)
	right, _ := stateUpdateTreePair(64, 2)

	merged := cell.BeginCell().
		MustStoreUInt(0x5f327da5, 32).
		MustStoreRef(left).
		MustStoreRef(right).
		EndCell()
	next := cell.BeginCell().
		MustStoreUInt(0x9023afe2, 32).
		MustStoreRef(leftNext).
		MustStoreRef(right.MustPeekRef(0)).
		EndCell()

	for _, compact := range []bool{false, true} {
		update := stateUpdateBetween(t, merged, next, compact)

		db := newCountingCellDB(t, left, right)
		states := []*storage.BlockState{db.lazyState(t, left), db.lazyState(t, right)}
		window := newTestStateCellWindowCache(db.load)
		db.loads = 0

		prepared, err := storage.PrepareStateUpdateCells(update)
		if err != nil {
			t.Fatal(err)
		}
		applied, err := window.applyPreparedMerkleUpdate(states, update, prepared)
		if err != nil {
			t.Fatalf("compact=%t: %v", compact, err)
		}
		if db.loads != 0 {
			t.Fatalf("compact=%t: merge apply read %d previous-state cells", compact, db.loads)
		}
		if applied.PreviousRoot.HashKey() != merged.HashKey() || applied.PreviousRoot.Depth() != merged.Depth() {
			t.Fatalf("compact=%t: synthetic merge root differs from the one the update names", compact)
		}
		assertResolvedCellTreeEqual(t, applied.NextRoot, next)

		// The halves in the other order are another synthetic root.
		swapped := []*storage.BlockState{states[1], states[0]}
		_, err = newTestStateCellWindowCache(db.load).applyPreparedMerkleUpdate(swapped, update, prepared)
		if !errors.Is(err, cell.ErrMerkleUpdateRootMismatch) {
			t.Fatalf("compact=%t: swapped merge halves accepted: %v", compact, err)
		}
	}
}

// After a split the child block's previous state is the parent's whole state:
// the update is rooted at the unsplit parent, one predecessor, no synthetic
// cell. Both children apply against the same root.
func TestSyncApplyAfterSplitInBothUpdateFormats(t *testing.T) {
	parent, leftChild := stateUpdateTreePair(256, 3)
	rightChild := cell.BeginCell().MustStoreUInt(0x9023afe2, 32).MustStoreRef(parent.MustPeekRef(3)).EndCell()

	for _, compact := range []bool{false, true} {
		for name, child := range map[string]*cell.Cell{"left": leftChild, "right": rightChild} {
			update := stateUpdateBetween(t, parent, child, compact)

			db := newCountingCellDB(t, parent)
			state := db.lazyState(t, parent)
			window := newTestStateCellWindowCache(db.load)
			db.loads = 0

			prepared, err := storage.PrepareStateUpdateCells(update)
			if err != nil {
				t.Fatal(err)
			}
			applied, err := window.applyPreparedMerkleUpdate([]*storage.BlockState{state}, update, prepared)
			if err != nil {
				t.Fatalf("compact=%t %s: %v", compact, name, err)
			}
			if db.loads != 0 {
				t.Fatalf("compact=%t %s: split apply read %d previous-state cells", compact, name, db.loads)
			}
			assertResolvedCellTreeEqual(t, applied.NextRoot, child)
		}
	}
}

// The reference may_apply compares the depth of the previous root as well as
// its hash. A compact header is free-form data, so the depth field is not
// implied by anything else in the update.
func TestSyncApplyChecksThePreviousRootDepthOfACompactUpdate(t *testing.T) {
	previous, next := stateUpdateTreePair(64, 0)
	update := stateUpdateBetween(t, previous, next, true)

	body := update.MustBeginParse().MustLoadSlice(552)
	// tag:8 old_hash:256 new_hash:256 old_depth:16 new_depth:16
	body[1+32+32+1] ^= 0x01
	forged := cell.BeginCell().
		MustStoreSlice(body, 552).
		MustStoreRef(update.MustPeekRef(0)).
		MustStoreRef(update.MustPeekRef(1)).
		EndCell()

	db := newCountingCellDB(t, previous)
	state := db.lazyState(t, previous)
	prepared, err := storage.PrepareStateUpdateCells(forged)
	if err != nil {
		t.Fatal(err)
	}

	_, err = newTestStateCellWindowCache(db.load).applyPreparedMerkleUpdate([]*storage.BlockState{state}, forged, prepared)
	if !errors.Is(err, cell.ErrMerkleUpdateRootMismatch) || !strings.Contains(err.Error(), "depth") {
		t.Fatalf("forged old depth: %v", err)
	}
}

// The path without a cell window really applies. It dispatches on the update
// cell's own format, and a compact update that does not fit the parent is
// reported with the library's error class.
func TestApplyBlockWithoutAWindowAppliesBothUpdateFormats(t *testing.T) {
	previousID := testBlockID(0, -1<<63, 10)
	nextID := testBlockID(0, -1<<63, 11)
	previous := testShardStateCell(t, previousID)
	next := testShardStateCell(t, nextID)

	for _, compact := range []bool{false, true} {
		update := stateUpdateBetween(t, previous, next, compact)
		block := PreparedBlock{StateUpdate: update}
		block.ID = nextID

		applied, err := applyBlockWithPreviousStates([]*storage.BlockState{{Block: previousID, Cell: previous}}, block, nil)
		if err != nil {
			t.Fatalf("compact=%t: %v", compact, err)
		}
		if applied.Next.Cell.HashKey() != next.HashKey() {
			t.Fatalf("compact=%t: applied another state", compact)
		}

		stranger := testShardStateCell(t, testBlockID(0, -1<<63, 99))
		_, err = applyBlockWithPreviousStates([]*storage.BlockState{{Block: previousID, Cell: stranger}}, block, nil)
		if !errors.Is(err, cell.ErrMerkleUpdateRootMismatch) {
			t.Fatalf("compact=%t: applied to another parent: %v", compact, err)
		}
	}
}

// proofBodyStateUpdate returns the update as a block proof carries it: a raw
// proof body in which the states are pruned. revealRight keeps the right child
// of the update in the proof, as the reference header check reads it.
func proofBodyStateUpdate(tb testing.TB, update *cell.Cell, revealRight bool) *cell.Cell {
	tb.Helper()

	holder := cell.BeginCell().MustStoreUInt(0x11ef55aa, 32).MustStoreRef(update).EndCell()
	read := cell.NewReadSet(holder)
	slice := read.Root().MustBeginParse().MustLoadRef()
	if revealRight {
		slice.MustLoadRef()
		slice.MustLoadRef()
	}

	proof, err := read.Proof()
	if err != nil {
		tb.Fatal(err)
	}
	body, err := cell.UnwrapProof(proof, holder.Hash())
	if err != nil {
		tb.Fatal(err)
	}

	return body.MustPeekRef(0)
}

func TestStateUpdateFromHashReadsTheHeaderInBothFormats(t *testing.T) {
	previous, next := stateUpdateTreePair(64, 0)
	block := ton.BlockIDExt{Workchain: -1, Shard: -1 << 63, SeqNo: 5}

	for _, compact := range []bool{false, true} {
		update := stateUpdateBetween(t, previous, next, compact)

		for _, inProof := range []bool{false, true} {
			source := update
			if inProof {
				source = proofBodyStateUpdate(t, update, compact)
				if source.Level() == 0 {
					t.Fatal("proof kept the whole update: the proof-body case is not exercised")
				}
			}

			got, err := stateUpdateFromHash(block, source)
			if err != nil {
				t.Fatalf("compact=%t inProof=%t: %v", compact, inProof, err)
			}
			if got != previous.HashKey() {
				t.Fatalf("compact=%t inProof=%t: old state hash = %x", compact, inProof, got[:])
			}
		}
	}

	// A MERKLE_UPDATE needs nothing but its own cell in a proof. A compact
	// header is vouched for by its right MERKLE_PROOF child only: a proof that
	// hides the child is refused, as the reference CheckProof refuses it.
	compactUpdate := stateUpdateBetween(t, previous, next, true)
	if _, err := stateUpdateFromHash(block, proofBodyStateUpdate(t, compactUpdate, false)); !errors.Is(err, cell.ErrMerkleUpdateInvalid) {
		t.Fatalf("compact header without its right child: %v", err)
	}

	// A proof that hides the update itself tells nothing about the old state.
	holder := cell.BeginCell().MustStoreUInt(0x11ef55aa, 32).MustStoreRef(compactUpdate).EndCell()
	read := cell.NewReadSet(holder)
	read.Record(holder)
	proof, err := read.Proof()
	if err != nil {
		t.Fatal(err)
	}
	body, err := cell.UnwrapProof(proof, holder.Hash())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = stateUpdateFromHash(block, body.MustPeekRef(0)); !errors.Is(err, cell.ErrMerkleUpdateInvalid) {
		t.Fatalf("pruned state update: %v", err)
	}
}

// A stored block is replayed the way it was written: its bytes are of the mode
// its own header flag selects (mode 23 leaves per-cell hashes out), and its own
// update cell decides the update format. No real global-version-19 block exists yet,
// so the real masterchain fixture gets the two things such a block has, the
// header flag and a compact update.
func TestPrepareStoredBlockForApplyAcceptsAVersionNineteenBlock(t *testing.T) {
	downloaded := mustLoadFixtureDownloadedBlock(t)
	root := downloaded.Block

	info := root.MustPeekRef(0)
	infoBits := info.BitsSize()
	infoData := info.MustBeginParse().MustLoadSlice(infoBits)
	infoData[9] |= 2
	infoBuilder := cell.BeginCell().MustStoreSlice(infoData, infoBits)
	for i := 0; i < int(info.RefsNum()); i++ {
		infoBuilder.MustStoreRef(info.MustPeekRef(i))
	}

	previous, next := stateUpdateTreePair(64, 0)
	update := stateUpdateBetween(t, previous, next, true)

	rootBits := root.BitsSize()
	block := cell.BeginCell().
		MustStoreSlice(root.MustBeginParse().MustLoadSlice(rootBits), rootBits).
		MustStoreRef(infoBuilder.EndCell()).
		MustStoreRef(root.MustPeekRef(1)).
		MustStoreRef(update).
		MustStoreRef(root.MustPeekRef(3)).
		EndCell()

	data, err := cell.ToBlockBOC(block, 0)
	if err != nil {
		t.Fatal(err)
	}
	options, err := cell.BlockBOCOptions(block)
	if err != nil {
		t.Fatal(err)
	}
	if options.WithIntHashes {
		t.Fatal("fixture block does not select mode 23")
	}

	id := downloaded.ID
	id.RootHash = block.Hash()
	fileHash, err := cell.ComputeFileHash(block)
	if err != nil {
		t.Fatal(err)
	}
	id.FileHash = fileHash[:]

	parsed, err := storage.ParseVerifiedBlockCell(id, block)
	if err != nil {
		t.Fatal(err)
	}
	meta, err := storage.BuildBlockMetaFromParsedBlock(id, parsed)
	if err != nil {
		t.Fatal(err)
	}
	nextHash := next.HashKey()
	if string(meta.StateRootHash) != string(nextHash[:]) {
		t.Fatalf("stored metadata would name state %x, want %x", meta.StateRootHash, nextHash[:])
	}

	prepared, err := prepareStoredBlockForApply(id, &storage.ServedBlockFull{ID: id, Block: data, Meta: meta})
	if err != nil {
		t.Fatalf("prepare a stored mode-23 block with a compact update: %v", err)
	}

	db := newCountingCellDB(t, previous)
	state := db.lazyState(t, previous)
	window := newTestStateCellWindowCache(db.load)
	db.loads = 0

	applied, err := window.applyBlockStateUpdate([]*storage.BlockState{state}, prepared)
	if err != nil {
		t.Fatal(err)
	}
	if db.loads != 0 {
		t.Fatalf("stored replay read %d previous-state cells", db.loads)
	}
	assertResolvedCellTreeEqual(t, applied.NextRoot, next)
}

// BenchmarkStateUpdatePrepareApplyFoldFormats is the joined sync path of
// BenchmarkStateUpdatePrepareApplyFold (prepare records, apply through a fresh
// window, fold) over one transition written in each update format, against a
// record-backed previous state. Both updates come from the library generators
// over the same read set, so the difference is the format alone.
func BenchmarkStateUpdatePrepareApplyFoldFormats(b *testing.B) {
	for _, leaves := range []int{4096, 16384} {
		previous, next := stateUpdateTreePair(leaves, 0)
		db := newCountingCellDB(b, previous)
		state := db.lazyState(b, previous)

		for _, format := range []string{"classic", "compact"} {
			update := stateUpdateBetween(b, previous, next, format == "compact")
			b.Run(fmt.Sprintf("%s/leaves=%d", format, leaves), func(b *testing.B) {
				b.ReportAllocs()
				db.loads = 0
				for b.Loop() {
					window := newTestStateCellWindowCache(db.load)
					prepared, err := storage.PrepareStateUpdateCells(update)
					if err != nil {
						b.Fatal(err)
					}
					applied, err := window.applyPreparedMerkleUpdate([]*storage.BlockState{state}, update, prepared)
					if err != nil {
						b.Fatal(err)
					}
					window.compactStagedLayers(0)
					if applied.NextRoot.HashKey() != next.HashKey() {
						b.Fatal("applied another state")
					}
				}
				b.ReportMetric(float64(db.loads)/float64(b.N), "prev-loads/op")
			})
		}
	}
}
