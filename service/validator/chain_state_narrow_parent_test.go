package validator

import (
	"context"
	"testing"

	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"

	"github.com/xssnick/gton/service/shard"
	"github.com/xssnick/gton/service/validator/groups"
)

// A narrow parent is a proof body virtualized to level 0: the right hash, an
// ordinary level-0 root, and pruned boundaries wherever the proof stopped.
//
// Neither update format refuses it at apply. Both descend the parent only as
// far as the update opens it — a MERKLE_UPDATE along its own source side, a
// CompactMerkleUpdate along its bitmap — and reuse every other old cell by hash
// and depth, so over a narrow parent that still holds those cells the apply
// SUCCEEDS, and returns a root with the right hash that embeds the boundaries.
// Only a parent pruned where the update needs a cell fails. Proof-backed
// candidate validation depends on exactly that, so it is not a defect to fix in
// the apply. It does mean that nothing at apply level keeps a narrow root out
// of the lineage: the parent has to be full by construction. The two gates that hold
// that are pinned here — newChainState refuses the view as a tip, and
// LiveSuccessorState.Over refuses a parent that is not the cell the successor
// was built on, whatever its hash.
func TestCompactApplyOverANarrowParentIsExcludedByConstruction(t *testing.T) {
	fixture := newUpdateFormatFixture(t, 0x51)

	source, err := fixture.classic.PeekRef(0)
	if err != nil {
		t.Fatal(err)
	}
	narrow := source.Virtualize(0)
	if narrow.HashKeyAt(0) != fixture.parent.HashKeyAt(0) || narrow.Level() != 0 || narrow.IsSpecial() {
		t.Fatal("the narrow parent does not look like the full one from outside")
	}
	boundary, err := narrow.PeekRef(1)
	if err != nil {
		t.Fatal(err)
	}
	if boundary.GetType() != cell.PrunedCellType {
		t.Fatalf("the untouched subtree of the narrow parent is %v, want a pruned boundary", boundary.GetType())
	}

	// A parent pruned one cell higher than the update opens is refused by both
	// formats. That, and not narrowness, is what an apply rejects.
	shallowReads := cell.NewReadSet(fixture.parent)
	shallowReads.Root().MustBeginParse().MustLoadUInt(32)
	shallowUpdate, err := shallowReads.CreateMerkleUpdate(fixture.parent)
	if err != nil {
		t.Fatal(err)
	}
	shallowSource, err := shallowUpdate.PeekRef(0)
	if err != nil {
		t.Fatal(err)
	}
	shallow := shallowSource.Virtualize(0)
	if shallow.HashKeyAt(0) != fixture.parent.HashKeyAt(0) {
		t.Fatal("the shallow parent has another hash")
	}
	for name, update := range map[string]*cell.Cell{"MERKLE_UPDATE": fixture.classic, "compact": fixture.compact} {
		if _, err = cell.ApplyAnyMerkleUpdate(context.Background(), shallow, update); err == nil {
			t.Fatalf("a %s update applied over a parent pruned where it opens a cell", name)
		}
	}

	classicSuccessor, err := cell.ApplyAnyMerkleUpdate(context.Background(), narrow, fixture.classic)
	if err != nil {
		t.Fatalf("a MERKLE_UPDATE over a narrow parent that holds its whole source side: %v", err)
	}
	if classicSuccessor.HashKeyAt(0) != fixture.successor.HashKeyAt(0) {
		t.Fatal("the MERKLE_UPDATE apply over the narrow parent produced another state")
	}

	successor, err := cell.ApplyAnyMerkleUpdate(context.Background(), narrow, fixture.compact)
	if err != nil {
		t.Fatalf("a compact update over a narrow parent that holds every opened cell: %v", err)
	}
	if successor.HashKeyAt(0) != fixture.successor.HashKeyAt(0) {
		t.Fatal("the compact apply over the narrow parent produced another state")
	}
	if successor.IsVirtualized() || successor.Level() != 0 || successor.IsSpecial() {
		t.Fatal("the successor of the narrow parent is no longer an ordinary root; the root check would now catch it")
	}
	carried, err := successor.PeekRef(1)
	if err != nil {
		t.Fatal(err)
	}
	if carried.GetType() != cell.PrunedCellType {
		t.Fatalf("the successor's untouched subtree is %v, want the parent's pruned boundary", carried.GetType())
	}

	tip := chainStateBlock(shard.Root, 10, 0x51)
	request := ChainStateRequest{
		Shard:  groups.ShardID{Workchain: 0, Shard: shard.Root},
		Blocks: []ton.BlockIDExt{tip},
	}
	narrowTip := chainStateData(tip)
	narrowTip.Tips[0].State = narrow
	if _, err = newChainState(request, narrowTip); err == nil {
		t.Fatal("a virtualized proof body was accepted as a tip state")
	}
	// What the root check cannot see: the successor built above is narrow and
	// passes it. Keeping it out is the business of whoever chose its parent.
	embedded := chainStateData(tip)
	embedded.Tips[0].State = successor
	if _, err = newChainState(request, embedded); err != nil {
		t.Fatalf("the root check refused an ordinary root: %v", err)
	}
}

// The live successor of a full parent opens for that parent's own cells and
// for nothing else: a narrow tree of the same hash is refused in both
// positions.
func TestLiveSuccessorRefusesANarrowParentOfTheSameHash(t *testing.T) {
	fixture := newBuiltSuccessorFixture(t)

	header, err := cell.UnpackMerkleUpdateHeader(fixture.update)
	if err != nil {
		t.Fatal(err)
	}
	if header.Compact {
		t.Fatal("the fixture update is compact and carries no source proof to narrow the parent with")
	}
	source, err := fixture.update.PeekRef(0)
	if err != nil {
		t.Fatal(err)
	}
	narrow := source.Virtualize(0)
	full := fixture.parent.root
	if narrow.HashKeyAt(0) != full.HashKeyAt(0) || !narrow.IsVirtualized() {
		t.Fatal("the narrow parent is not a view of the fixture parent")
	}

	if _, opened := fixture.live.Over(full, fixture.parent.tipStates()...); !opened {
		t.Fatal("the live successor did not open for the parent it was built on")
	}
	if _, opened := fixture.live.Over(narrow, narrow); opened {
		t.Fatal("the live successor opened for a narrow parent of the same hash")
	}
	if _, opened := fixture.live.Over(narrow, fixture.parent.tipStates()...); !opened {
		// The combined root is compared by hash on purpose; the parents are
		// what carries identity.
		t.Fatal("the combined root is compared by something other than its hash")
	}
}
