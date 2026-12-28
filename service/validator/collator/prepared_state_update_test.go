package collator

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/xssnick/tonutils-go/tvm/cell"

	"github.com/xssnick/gton/service/storage"
)

// stateUpdateFixture is one transition in both formats over one parent, with
// the shape that makes the two differ: a path the block rewrote (root, mid),
// one subtree it kept below that path and one it never came near. The compact
// bitmap descends root and mid and nothing else, so mid is the cell a proof of
// the parent has to carry for the update to be judged over it.
type stateUpdateFixture struct {
	parent    *cell.Cell
	mid       *cell.Cell
	successor *cell.Cell
	classic   *cell.Cell
	compact   *cell.Cell
	// provenParent is the parent as a virtualized proof carrying every cell the
	// bitmap descends; narrowParent is one that pruned mid.
	provenParent *cell.Cell
	narrowParent *cell.Cell
}

func subtreeForStateUpdateFixture(tag uint64) *cell.Cell {
	// Two levels deep and wider than a pruned branch, so both generators replace
	// it by a boundary instead of shipping it.
	leaf := cell.BeginCell().MustStoreUInt(tag, 64).MustStoreUInt(tag^0xffff, 64).EndCell()
	inner := cell.BeginCell().MustStoreUInt(tag+1, 64).MustStoreRef(leaf).EndCell()

	return cell.BeginCell().MustStoreUInt(tag+2, 64).MustStoreRef(inner).MustStoreRef(leaf).EndCell()
}

func newStateUpdateFixture(tb testing.TB, marker uint64) stateUpdateFixture {
	tb.Helper()

	kept := subtreeForStateUpdateFixture(0x1000 + marker)
	untouched := subtreeForStateUpdateFixture(0x2000 + marker)
	changed := cell.BeginCell().MustStoreUInt(1, 32).EndCell()
	mid := cell.BeginCell().MustStoreUInt(0x3000+marker, 32).MustStoreRef(changed).MustStoreRef(kept).EndCell()
	parent := cell.BeginCell().MustStoreUInt(marker, 32).MustStoreRef(mid).MustStoreRef(untouched).EndCell()

	successor := cell.BeginCell().MustStoreUInt(marker, 32).
		MustStoreRef(cell.BeginCell().MustStoreUInt(0x3000+marker, 32).
			MustStoreRef(cell.BeginCell().MustStoreUInt(2, 32).EndCell()).
			MustStoreRef(kept).
			EndCell()).
		MustStoreRef(untouched).
		EndCell()

	read := func(depth int) *cell.ReadSet {
		reads := cell.NewReadSet(parent)
		root, err := reads.Root().BeginParse()
		if err != nil {
			tb.Fatalf("read the fixture parent: %v", err)
		}
		root.MustLoadUInt(32)
		if depth > 0 {
			midSlice := root.MustLoadRef()
			midSlice.MustLoadUInt(32)
			midSlice.MustLoadRef().MustLoadUInt(32)
		}

		return reads
	}

	classic, err := read(1).CreateMerkleUpdate(successor)
	if err != nil {
		tb.Fatalf("build the MERKLE_UPDATE: %v", err)
	}
	compact, err := read(1).CreateCompactMerkleUpdate(successor)
	if err != nil {
		tb.Fatalf("build the CompactMerkleUpdate: %v", err)
	}

	virtualized := func(reads *cell.ReadSet) *cell.Cell {
		proof, proofErr := reads.Proof()
		if proofErr != nil {
			tb.Fatalf("prove the fixture parent: %v", proofErr)
		}
		root, proofErr := cell.UnwrapProofVirtualized(proof, parent.Hash())
		if proofErr != nil {
			tb.Fatalf("virtualize the fixture parent proof: %v", proofErr)
		}

		return root
	}

	return stateUpdateFixture{
		parent:       parent,
		mid:          mid,
		successor:    successor,
		classic:      classic,
		compact:      compact,
		provenParent: virtualized(read(1)),
		narrowParent: virtualized(read(0)),
	}
}

// storeShapedTree is root as a lazy tree whose cells load one by one, the
// shape a parent has when it comes from the node store. A hash in fail makes
// that one load report a local read error.
func storeShapedTree(tb testing.TB, root *cell.Cell, fail map[cell.Hash]error) (*cell.Cell, *int) {
	tb.Helper()

	records := map[cell.Hash][]byte{}
	var index func(c *cell.Cell)
	index = func(c *cell.Cell) {
		hash := c.HashKey()
		if _, ok := records[hash]; ok {
			return
		}
		record, err := storage.CellRecordFromCell(c)
		if err != nil {
			tb.Fatalf("cell record: %v", err)
		}
		records[hash] = storage.EncodeCellRecord(record)
		for i := 0; i < int(c.RefsNum()); i++ {
			index(c.MustPeekRef(i))
		}
	}
	index(root)

	loads := new(int)
	var loader cell.LazyCellLoader
	loader = func(hash cell.Hash) (*cell.Cell, error) {
		*loads++
		if err := fail[hash]; err != nil {
			return nil, err
		}

		return storage.DecodeLazyCellRecordTrusted(hash[:], records[hash], loader)
	}
	rootHash := root.HashKey()
	lazy, err := storage.DecodeLazyCellRecordTrusted(rootHash[:], records[rootHash], loader)
	if err != nil {
		tb.Fatalf("lazy root: %v", err)
	}

	return lazy, loads
}

// Both formats go through one capsule and produce the same successor from the
// same parent. What the capsule has decided before the first apply differs:
// everything for a MERKLE_UPDATE, the header for a compact one.
func TestPreparedStateUpdateAppliesBothFormats(t *testing.T) {
	fixture := newStateUpdateFixture(t, 0x11)

	for _, test := range []struct {
		name    string
		update  *cell.Cell
		compact bool
	}{
		{name: "classic", update: fixture.classic},
		{name: "compact", update: fixture.compact, compact: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			for _, planned := range []bool{false, true} {
				prepared, err := PrepareStateUpdate(test.update, planned)
				if err != nil {
					t.Fatalf("prepare (planned=%t): %v", planned, err)
				}
				header := prepared.Header()
				if header.Compact != test.compact || prepared.Cell() != test.update ||
					(prepared.classic == nil) != test.compact {
					t.Fatalf("prepared as compact=%t with classic capsule %v", header.Compact, prepared.classic != nil)
				}
				if !test.compact && prepared.classic.Planned() != planned {
					t.Fatalf("classic capsule planned = %t, want %t", prepared.classic.Planned(), planned)
				}
				if header.OldHash != fixture.parent.HashKeyAt(0) || header.NewHash != fixture.successor.HashKeyAt(0) ||
					header.CheckOldRoot(fixture.parent) != nil || header.CheckNewRoot(fixture.successor) != nil {
					t.Fatal("the header does not name the fixture's two states")
				}

				// Resident, store-shaped and proof-backed parents all give the
				// same successor.
				lazyParent, loads := storeShapedTree(t, fixture.parent, nil)
				for name, parent := range map[string]*cell.Cell{
					"resident":     fixture.parent,
					"store-shaped": lazyParent,
					"proof-backed": fixture.provenParent,
				} {
					applied, applyErr := prepared.ApplyTo(context.Background(), parent)
					if applyErr != nil {
						t.Fatalf("apply to the %s parent: %v", name, applyErr)
					}
					if applied.HashKeyAt(0) != fixture.successor.HashKeyAt(0) {
						t.Fatalf("apply to the %s parent produced another state", name)
					}
				}
				// One load per descended cell below the root and none for what the
				// block kept: mid and the leaf it replaced. The compact walk loads
				// only what its bitmap descends, which is mid alone.
				if want := map[bool]int{false: 2, true: 1}[test.compact]; *loads != want {
					t.Fatalf("the store-shaped apply made %d loads, want %d", *loads, want)
				}
			}
		})
	}
}

// The error classes of a compact apply, as the verdict sees them. A cell this
// node failed to read is not the candidate's fault and must not be reported as
// one; everything else is.
func TestCandidateStateUpdateErrorClasses(t *testing.T) {
	fixture := newStateUpdateFixture(t, 0x22)
	foreign := newStateUpdateFixture(t, 0x23)
	prepared, err := PrepareStateUpdate(fixture.compact, false)
	if err != nil {
		t.Fatal(err)
	}

	// (1) A bit descending into a cell the previous-state proof pruned: the
	// reference VmVirtError, which rejects the block.
	_, err = prepared.ApplyTo(context.Background(), fixture.narrowParent)
	if !errors.Is(err, cell.ErrMerkleUpdateSourcePruned) {
		t.Fatalf("apply over a proof that pruned a descended cell = %v, want ErrMerkleUpdateSourcePruned", err)
	}
	if classified := candidateStateUpdateError("apply", err); !errors.Is(classified, ErrInvalidInput) {
		t.Fatalf("a narrow proof was classified as %v, want a rejection", classified)
	}

	// (2) A parent the header does not name.
	_, err = prepared.ApplyTo(context.Background(), foreign.parent)
	if !errors.Is(err, cell.ErrMerkleUpdateRootMismatch) {
		t.Fatalf("apply to another parent = %v, want ErrMerkleUpdateRootMismatch", err)
	}
	if classified := candidateStateUpdateError("apply", err); !errors.Is(classified, ErrInvalidInput) {
		t.Fatalf("a foreign parent was classified as %v, want a rejection", classified)
	}

	// (3) A bitmap that is not this transition's. The header and the new-state
	// side are the valid ones, so nothing short of the walk can tell.
	forged := forgedCompactUpdate(t, fixture.compact, foreignBitmap(t))
	forgedPrepared, err := PrepareStateUpdate(forged, false)
	if err != nil {
		t.Fatalf("a compact update with a foreign bitmap must still prepare — its header is intact: %v", err)
	}
	_, err = forgedPrepared.ApplyTo(context.Background(), fixture.parent)
	if !errors.Is(err, cell.ErrMerkleUpdateInvalid) {
		t.Fatalf("apply with a foreign bitmap = %v, want ErrMerkleUpdateInvalid", err)
	}
	if classified := candidateStateUpdateError("apply", err); !errors.Is(classified, ErrInvalidInput) {
		t.Fatalf("a forged bitmap was classified as %v, want a rejection", classified)
	}

	// (4) A previous-state cell the store failed to return. Local, and never a
	// verdict on the candidate — on every apply route validation uses.
	readFailure := errors.New("pebble: i/o timeout")
	broken, _ := storeShapedTree(t, fixture.parent, map[cell.Hash]error{fixture.mid.HashKey(): readFailure})
	_, err = prepared.ApplyTo(context.Background(), broken)
	if !errors.Is(err, cell.ErrMerkleUpdateSourceLoad) || !errors.Is(err, readFailure) {
		t.Fatalf("apply over a parent with a failing read = %v, want ErrMerkleUpdateSourceLoad wrapping the cause", err)
	}
	previous := []PreviousBlock{{State: broken}}
	routes := map[string]func() error{
		"prepared apply": func() error {
			_, _, _, applyErr := applyPreparedCandidateStateUpdate(context.Background(), previous, prepared)
			return applyErr
		},
		"stored candidate replay": func() error {
			_, _, _, applyErr := applyCandidateStateUpdate(previous, fixture.compact)
			return applyErr
		},
		"standalone transition check": func() error {
			return verifyStateTransition(context.Background(), broken, fixture.successor, prepared)
		},
		"proof-backed bind": func() error {
			capsule := &preparedValidationCandidate{}
			capsule.verified.stateUpdate = prepared
			return capsule.bindProofBackedState(context.Background(), broken)
		},
	}
	for name, route := range routes {
		routeErr := route()
		if routeErr == nil {
			t.Fatalf("%s: a failed previous-state read went unreported", name)
		}
		if errors.Is(routeErr, ErrInvalidInput) || errors.Is(routeErr, ErrUnsupported) ||
			errors.Is(routeErr, ErrSizeLimit) || errors.Is(routeErr, ErrAcquisitionNotReady) {
			t.Fatalf("%s: a local read failure was classified as a candidate verdict: %v", name, routeErr)
		}
		if !errors.Is(routeErr, cell.ErrMerkleUpdateSourceLoad) || !errors.Is(routeErr, readFailure) {
			t.Fatalf("%s: the read failure lost its class or its cause: %v", name, routeErr)
		}
	}

	// The same routes over a parent that is merely narrow do reject.
	narrow := []PreviousBlock{{State: fixture.narrowParent}}
	if _, _, _, err = applyPreparedCandidateStateUpdate(context.Background(), narrow, prepared); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("prepared apply over a narrow proof = %v, want ErrInvalidInput", err)
	}
	capsule := &preparedValidationCandidate{}
	capsule.verified.stateUpdate = prepared
	if err = capsule.bindProofBackedState(context.Background(), fixture.narrowParent); !errors.Is(err, ErrInvalidInput) ||
		!strings.Contains(err.Error(), "pruned previous state cell") {
		t.Fatalf("proof-backed bind over a narrow proof = %v, want the pruned-source rejection", err)
	}
}

// The standalone route receives the successor from its caller and used to bind
// it by the two endpoint hashes, which is sound only where the update proves
// its own old side. A compact update does not, so the route has to apply.
func TestVerifyStateTransitionAppliesACompactUpdate(t *testing.T) {
	fixture := newStateUpdateFixture(t, 0x31)

	for name, update := range map[string]*cell.Cell{"classic": fixture.classic, "compact": fixture.compact} {
		prepared, err := PrepareStateUpdate(update, false)
		if err != nil {
			t.Fatal(err)
		}
		if err = verifyStateTransition(context.Background(), fixture.parent, fixture.successor, prepared); err != nil {
			t.Fatalf("%s: valid transition refused: %v", name, err)
		}
		if err = verifyStateTransition(context.Background(), fixture.parent, fixture.parent, prepared); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("%s: another successor accepted: %v", name, err)
		}
		other := newStateUpdateFixture(t, 0x32)
		if err = verifyStateTransition(context.Background(), other.parent, fixture.successor, prepared); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("%s: another predecessor accepted: %v", name, err)
		}
	}

	// Both endpoint hashes of this update are the valid ones and its bitmap is
	// not: the hash-only binding accepts it, the apply does not.
	forged, err := PrepareStateUpdate(forgedCompactUpdate(t, fixture.compact, foreignBitmap(t)), false)
	if err != nil {
		t.Fatal(err)
	}
	header := forged.Header()
	if header.CheckOldRoot(fixture.parent) != nil || header.CheckNewRoot(fixture.successor) != nil {
		t.Fatal("the forged update does not keep both endpoint hashes, so it tests nothing")
	}
	if err = verifyStateTransition(context.Background(), fixture.parent, fixture.successor, forged); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("a compact update with a foreign bitmap = %v, want a rejection", err)
	}
}

// After a merge the update is rooted at the synthetic split_state cell over
// the two predecessor states, whose hash AND depth the compact header names.
func TestPreparedStateUpdateOverMergedPredecessors(t *testing.T) {
	left := subtreeForStateUpdateFixture(0x4100)
	right := subtreeForStateUpdateFixture(0x4200)
	merged, err := mechanicalSplitState(left, right)
	if err != nil {
		t.Fatal(err)
	}

	reads := cell.NewReadSet(merged)
	root := reads.Root().MustBeginParse()
	root.MustLoadUInt(32)
	leftSlice := root.MustLoadRef()
	leftSlice.MustLoadUInt(64)
	successor := cell.BeginCell().MustStoreUInt(0x4300, 64).
		MustStoreRef(left.MustPeekRef(0)).
		MustStoreRef(right).
		EndCell()

	for name, build := range map[string]func(*cell.Cell) (*cell.Cell, error){
		"classic": reads.CreateMerkleUpdate,
		"compact": reads.CreateCompactMerkleUpdate,
	} {
		update, buildErr := build(successor)
		if buildErr != nil {
			t.Fatalf("%s: build: %v", name, buildErr)
		}
		previous := []PreviousBlock{{State: left}, {State: right}}
		prepared, prepareErr := PrepareStateUpdate(update, false)
		if prepareErr != nil {
			t.Fatalf("%s: prepare: %v", name, prepareErr)
		}
		header := prepared.Header()
		if header.OldHash != merged.HashKeyAt(0) || header.OldDepth != merged.Depth() {
			t.Fatalf("%s: the header does not name the merged root by hash and depth", name)
		}
		applied, applyErr := prepared.ApplyTo(context.Background(), merged)
		if applyErr != nil || applied.HashKeyAt(0) != successor.HashKeyAt(0) {
			t.Fatalf("%s: apply to the merged root: %v", name, applyErr)
		}
		// Either half alone, and the halves swapped, are other roots.
		if _, applyErr = prepared.ApplyTo(context.Background(), left); applyErr == nil {
			t.Fatalf("%s: applied to one merge half", name)
		}
		swapped, swapErr := mechanicalSplitState(right, left)
		if swapErr != nil {
			t.Fatal(swapErr)
		}
		if _, applyErr = prepared.ApplyTo(context.Background(), swapped); applyErr == nil {
			t.Fatalf("%s: applied to the halves in the wrong order", name)
		}

		source, sourceErr := candidateStateUpdateSource(previous)
		if sourceErr != nil {
			t.Fatal(sourceErr)
		}
		if header.CheckOldRoot(source) != nil {
			t.Fatalf("%s: the candidate source root is not the one the update names", name)
		}
	}
}

// forgedCompactUpdate is update with its old-state bitmap replaced: the header
// and the new-state side stay intact.
func forgedCompactUpdate(tb testing.TB, update, bitmap *cell.Cell) *cell.Cell {
	tb.Helper()

	slice := update.MustBeginParse()
	bits := slice.BitsLeft()
	data := slice.MustLoadSlice(bits)
	slice.MustLoadRef()
	right := slice.MustLoadRef().MustToCell()

	return cell.BeginCell().MustStoreSlice(data, bits).MustStoreRef(bitmap).MustStoreRef(right).EndCell()
}

// foreignBitmap is the well-formed bitmap of a transition over another, larger
// parent.
func foreignBitmap(tb testing.TB) *cell.Cell {
	tb.Helper()

	parent := cell.BeginCell().MustStoreUInt(0x51, 32).
		MustStoreRef(subtreeForStateUpdateFixture(0x5100)).
		MustStoreRef(subtreeForStateUpdateFixture(0x5200)).
		MustStoreRef(subtreeForStateUpdateFixture(0x5300)).
		EndCell()
	reads := cell.NewReadSet(parent)
	root := reads.Root().MustBeginParse()
	root.MustLoadUInt(32)
	for range 3 {
		child := root.MustLoadRef()
		child.MustLoadUInt(64)
		child.MustLoadRef().MustLoadUInt(64)
	}
	update, err := reads.CreateCompactMerkleUpdate(cell.BeginCell().MustStoreUInt(0x52, 32).
		MustStoreRef(subtreeForStateUpdateFixture(0x5100).MustPeekRef(1)).
		EndCell())
	if err != nil {
		tb.Fatalf("build the foreign compact update: %v", err)
	}

	return update.MustPeekRef(0)
}
