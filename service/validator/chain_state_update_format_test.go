package validator

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm"
	"github.com/xssnick/tonutils-go/tvm/cell"

	"github.com/xssnick/gton/service/shard"
	corestorage "github.com/xssnick/gton/service/storage"
	"github.com/xssnick/gton/service/validator/collator"
	"github.com/xssnick/gton/service/validator/groups"
	"github.com/xssnick/gton/service/validator/simplex"
)

// updateFormatFixture is one transition in both state update formats over one
// parent: a path the block rewrote (root, mid), one subtree it kept below that
// path and one it never came near. The compact bitmap descends root and mid,
// so mid is the one cell a store-shaped parent has to load for it.
type updateFormatFixture struct {
	parent    *cell.Cell
	mid       *cell.Cell
	successor *cell.Cell
	classic   *cell.Cell
	compact   *cell.Cell
}

func updateFormatSubtree(tag uint64) *cell.Cell {
	leaf := cell.BeginCell().MustStoreUInt(tag, 64).MustStoreUInt(tag^0xffff, 64).EndCell()
	inner := cell.BeginCell().MustStoreUInt(tag+1, 64).MustStoreRef(leaf).EndCell()

	return cell.BeginCell().MustStoreUInt(tag+2, 64).MustStoreRef(inner).MustStoreRef(leaf).EndCell()
}

func newUpdateFormatFixture(tb testing.TB, marker uint64) updateFormatFixture {
	tb.Helper()

	kept := updateFormatSubtree(0x1000 + marker)
	untouched := updateFormatSubtree(0x2000 + marker)
	mid := cell.BeginCell().MustStoreUInt(0x3000+marker, 32).
		MustStoreRef(cell.BeginCell().MustStoreUInt(1, 32).EndCell()).
		MustStoreRef(kept).
		EndCell()
	parent := cell.BeginCell().MustStoreUInt(marker, 32).MustStoreRef(mid).MustStoreRef(untouched).EndCell()
	successor := cell.BeginCell().MustStoreUInt(marker, 32).
		MustStoreRef(cell.BeginCell().MustStoreUInt(0x3000+marker, 32).
			MustStoreRef(cell.BeginCell().MustStoreUInt(2, 32).EndCell()).
			MustStoreRef(kept).
			EndCell()).
		MustStoreRef(untouched).
		EndCell()

	read := func() *cell.ReadSet {
		reads := cell.NewReadSet(parent)
		root := reads.Root().MustBeginParse()
		root.MustLoadUInt(32)
		midSlice := root.MustLoadRef()
		midSlice.MustLoadUInt(32)
		midSlice.MustLoadRef().MustLoadUInt(32)

		return reads
	}
	classic, err := read().CreateMerkleUpdate(successor)
	if err != nil {
		tb.Fatalf("build the MERKLE_UPDATE: %v", err)
	}
	compact, err := read().CreateCompactMerkleUpdate(successor)
	if err != nil {
		tb.Fatalf("build the CompactMerkleUpdate: %v", err)
	}

	return updateFormatFixture{parent: parent, mid: mid, successor: successor, classic: classic, compact: compact}
}

// storeShapedState is root as a lazy tree whose cells load one by one, the
// shape a parent has when it comes from the node store. A hash in fail makes
// that one load report a local read error.
func storeShapedState(tb testing.TB, root *cell.Cell, fail map[cell.Hash]error) (*cell.Cell, *int) {
	tb.Helper()

	records := map[cell.Hash][]byte{}
	var index func(c *cell.Cell)
	index = func(c *cell.Cell) {
		hash := c.HashKey()
		if _, ok := records[hash]; ok {
			return
		}
		record, err := corestorage.CellRecordFromCell(c)
		if err != nil {
			tb.Fatalf("cell record: %v", err)
		}
		records[hash] = corestorage.EncodeCellRecord(record)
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

		return corestorage.DecodeLazyCellRecordTrusted(hash[:], records[hash], loader)
	}
	rootHash := root.HashKey()
	lazy, err := corestorage.DecodeLazyCellRecordTrusted(rootHash[:], records[rootHash], loader)
	if err != nil {
		tb.Fatalf("lazy root: %v", err)
	}

	return lazy, loads
}

// updateFormatBlock is a real collated block with its state update replaced.
// ChainState.apply parses the block and applies whatever update it carries to
// the state it holds; it binds neither to the other, so any transition can be
// carried by any well-formed block.
func updateFormatBlock(t *testing.T) *cell.Cell {
	t.Helper()

	built, err := collator.NewBuilder(tvm.NewTVM(), tlb.GlobalVersion{Version: 1}).
		BuildShard(t.Context(), successorShardRequest(t))
	if err != nil {
		t.Fatal(err)
	}
	root, err := cell.FromBOC(built.BlockBOC)
	if err != nil {
		t.Fatal(err)
	}

	return root
}

func withStateUpdate(block, update *cell.Cell) *cell.Cell {
	slice := block.MustBeginParse()
	bits := slice.BitsLeft()
	rebuilt := cell.BeginCell().MustStoreSlice(slice.MustLoadSlice(bits), bits)
	for i := 0; slice.RefsNum() > 0; i++ {
		ref := slice.MustLoadRef().MustToCell()
		if i == 2 {
			ref = update
		}
		rebuilt.MustStoreRef(ref)
	}

	return rebuilt.EndCell()
}

func updateFormatArtifact(t *testing.T, block *cell.Cell) *CandidateArtifact {
	t.Helper()

	boc, err := cell.ToBlockBOC(block, 0)
	if err != nil {
		t.Fatal(err)
	}

	return &CandidateArtifact{
		Candidate: simplex.Candidate{Block: ton.BlockIDExt{
			Workchain: 0, Shard: shard.Root, SeqNo: 11, RootHash: block.Hash(), FileHash: testTipFileHash(0x77),
		}},
		BlockBOC: boc,
	}
}

func updateFormatChainState(t *testing.T, state *cell.Cell, marker uint64) *ChainState {
	t.Helper()

	tip := chainStateBlock(shard.Root, 10, marker)
	data := chainStateData(tip)
	data.Tips[0].State = state
	chain, err := newChainState(ChainStateRequest{
		Shard:  groups.ShardID{Workchain: 0, Shard: shard.Root},
		Blocks: []ton.BlockIDExt{tip},
	}, data)
	if err != nil {
		t.Fatalf("build the fixture chain state: %v", err)
	}

	return chain
}

// forgedCompactUpdate keeps the header and the new-state side of update and
// replaces its old-state bitmap.
func forgedCompactUpdate(update, bitmap *cell.Cell) *cell.Cell {
	slice := update.MustBeginParse()
	bits := slice.BitsLeft()
	data := slice.MustLoadSlice(bits)
	slice.MustLoadRef()

	return cell.BeginCell().MustStoreSlice(data, bits).MustStoreRef(bitmap).MustStoreRef(slice.MustLoadRef().MustToCell()).EndCell()
}

// The state of a parent this node did not validate is rebuilt by applying the
// block's update as it is — consensus::ChainState::apply through
// AnyMerkleUpdate::apply. The format is the cell's own, no version is
// consulted, and a compact update gets the one full check it can have: the
// apply over this state's root.
func TestChainStateApplyDispatchesOnTheUpdateFormat(t *testing.T) {
	fixture := newUpdateFormatFixture(t, 0x41)
	block := updateFormatBlock(t)

	for _, test := range []struct {
		name   string
		update *cell.Cell
		loads  int
	}{
		// The old format walks its source proof: mid and the leaf it shipped.
		{name: "classic", update: fixture.classic, loads: 2},
		// The compact one loads what its bitmap descends below the root.
		{name: "compact", update: fixture.compact, loads: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			artifact := updateFormatArtifact(t, withStateUpdate(block, test.update))

			next, err := updateFormatChainState(t, fixture.parent, 0x51).apply(artifact)
			if err != nil {
				t.Fatalf("apply over the resident parent: %v", err)
			}
			if next.root.HashKeyAt(0) != fixture.successor.HashKeyAt(0) || next.tips[0].State != next.root ||
				!sameBlockID(next.tips[0].ID, artifact.Candidate.Block) {
				t.Fatal("the applied chain state is not the block's successor")
			}
			// What the block kept is the parent's own cell, not a copy and not a
			// boundary: the successor is a full tree.
			if untouched := next.root.MustPeekRef(1); untouched != fixture.parent.MustPeekRef(1) {
				t.Fatal("the untouched subtree of the successor is not the parent's own cell")
			}

			lazyParent, loads := storeShapedState(t, fixture.parent, nil)
			if next, err = updateFormatChainState(t, lazyParent, 0x52).apply(artifact); err != nil {
				t.Fatalf("apply over the store-shaped parent: %v", err)
			}
			if next.root.HashKeyAt(0) != fixture.successor.HashKeyAt(0) {
				t.Fatal("the store-shaped apply produced another state")
			}
			if *loads != test.loads {
				t.Fatalf("the store-shaped apply made %d loads, want %d", *loads, test.loads)
			}

			// Another parent is refused by the header, before anything is read.
			foreign, foreignLoads := storeShapedState(t, newUpdateFormatFixture(t, 0x42).parent, nil)
			if _, err = updateFormatChainState(t, foreign, 0x53).apply(artifact); err == nil {
				t.Fatal("an update applied to a parent it does not name")
			}
			if *foreignLoads != 0 {
				t.Fatalf("a parent the update does not name was read %d times before it was refused", *foreignLoads)
			}
		})
	}

	// A compact update whose endpoints are right and whose bitmap is another
	// transition's: only the apply can tell, and it does.
	shallow := cell.NewReadSet(fixture.parent)
	shallow.Root().MustBeginParse().MustLoadUInt(32)
	shallowUpdate, err := shallow.CreateCompactMerkleUpdate(cell.BeginCell().MustStoreUInt(0x44, 32).
		MustStoreRef(fixture.parent.MustPeekRef(0)).
		MustStoreRef(fixture.parent.MustPeekRef(1)).
		EndCell())
	if err != nil {
		t.Fatal(err)
	}
	forged := forgedCompactUpdate(fixture.compact, shallowUpdate.MustPeekRef(0))
	if _, err := collator.PrepareStateUpdate(forged, true); err != nil {
		t.Fatalf("the forged update's header is intact and must prepare: %v", err)
	}
	_, err = updateFormatChainState(t, fixture.parent, 0x54).apply(updateFormatArtifact(t, withStateUpdate(block, forged)))
	if !errors.Is(err, cell.ErrMerkleUpdateInvalid) {
		t.Fatalf("apply of a compact update with a foreign bitmap = %v, want ErrMerkleUpdateInvalid", err)
	}

	// Something that is neither format.
	notAnUpdate := cell.BeginCell().MustStoreUInt(0x04, 8).EndCell()
	_, err = updateFormatChainState(t, fixture.parent, 0x55).apply(updateFormatArtifact(t, withStateUpdate(block, notAnUpdate)))
	if err == nil || !strings.Contains(err.Error(), "invalid state update") {
		t.Fatalf("apply of a malformed update = %v, want it refused as invalid", err)
	}
}

// After a merge the update is rooted at the synthetic split_state cell over
// the two tip states. Both formats name it by hash, and the compact header by
// depth as well; the bitmap walk starts at it.
func TestChainStateApplyOverMergeTips(t *testing.T) {
	left := updateFormatSubtree(0x6100)
	right := updateFormatSubtree(0x6200)
	merged, err := collator.MergedPredecessorStates(left, right)
	if err != nil {
		t.Fatal(err)
	}
	successor := cell.BeginCell().MustStoreUInt(0x6300, 64).
		MustStoreRef(left.MustPeekRef(0)).
		MustStoreRef(right).
		EndCell()
	read := func() *cell.ReadSet {
		reads := cell.NewReadSet(merged)
		root := reads.Root().MustBeginParse()
		root.MustLoadUInt(32)
		root.MustLoadRef().MustLoadUInt(64)

		return reads
	}
	block := updateFormatBlock(t)

	leftChild, err := shard.Child(shard.Root, true)
	if err != nil {
		t.Fatal(err)
	}
	rightChild, err := shard.Child(shard.Root, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name  string
		build func(*cell.ReadSet) (*cell.Cell, error)
		loads int
	}{
		// The old format ships the childless leaf under the left half whole and
		// its source walk loads it.
		{"classic", func(reads *cell.ReadSet) (*cell.Cell, error) { return reads.CreateMerkleUpdate(successor) }, 1},
		// The compact bitmap descends the synthetic root and the left state
		// root, both resident, and names everything below by reference.
		{"compact", func(reads *cell.ReadSet) (*cell.Cell, error) { return reads.CreateCompactMerkleUpdate(successor) }, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			update, err := test.build(read())
			if err != nil {
				t.Fatal(err)
			}
			header, err := cell.UnpackMerkleUpdateHeader(update)
			if err != nil {
				t.Fatal(err)
			}
			if header.OldDepth != merged.Depth() {
				t.Fatalf("the update names old depth %d, the merged root is %d deep", header.OldDepth, merged.Depth())
			}

			tips := []ton.BlockIDExt{chainStateBlock(leftChild, 10, 0x61), chainStateBlock(rightChild, 10, 0x62)}
			lazyLeft, loads := storeShapedState(t, left, nil)
			data := chainStateData(tips...)
			data.Tips[0].State, data.Tips[1].State = lazyLeft, right
			state, err := newChainState(ChainStateRequest{
				Shard:  groups.ShardID{Workchain: 0, Shard: shard.Root},
				Blocks: tips,
			}, data)
			if err != nil {
				t.Fatalf("build the merge chain state: %v", err)
			}
			if header.CheckOldRoot(state.root) != nil {
				t.Fatal("the runtime's merged root is not the one the update names, by hash and depth")
			}

			next, err := state.apply(updateFormatArtifact(t, withStateUpdate(block, update)))
			if err != nil {
				t.Fatalf("apply over the merge tips: %v", err)
			}
			if next.root.HashKeyAt(0) != successor.HashKeyAt(0) || len(next.tips) != 1 {
				t.Fatal("the merge successor is not the block's state")
			}
			if *loads != test.loads {
				t.Fatalf("the apply made %d loads below the merge halves, want %d", *loads, test.loads)
			}
		})
	}
}

// A cell of the live parent that the store fails to return is this node's
// failure. On neither path that applies an update in the runtime may it turn
// into a verdict on the candidate: consensus rejects on the CandidateRejection
// marker alone and abstains on everything else.
func TestStateUpdateSourceReadFailureIsNeverARejection(t *testing.T) {
	fixture := newUpdateFormatFixture(t, 0x71)
	readFailure := errors.New("pebble: i/o timeout")
	broken, _ := storeShapedState(t, fixture.parent, map[cell.Hash]error{fixture.mid.HashKey(): readFailure})
	block := withStateUpdate(updateFormatBlock(t), fixture.compact)
	artifact := updateFormatArtifact(t, block)
	prepared, err := collator.PrepareStateUpdate(fixture.compact, false)
	if err != nil {
		t.Fatal(err)
	}

	abstains := func(name string, err error) {
		t.Helper()

		if !errors.Is(err, cell.ErrMerkleUpdateSourceLoad) || !errors.Is(err, readFailure) {
			t.Fatalf("%s: the read failure lost its class or its cause: %v", name, err)
		}
		var rejection simplex.CandidateRejection
		if errors.Is(err, ErrCandidateRejected) || errors.As(err, &rejection) {
			t.Fatalf("%s: a local read failure reached consensus as a rejection: %v", name, err)
		}
		if errors.Is(err, ErrBlockNotReady) {
			t.Fatalf("%s: a local read failure was reported as a block that is not ready: %v", name, err)
		}
	}

	// (1) The state of an unvalidated parent.
	_, err = updateFormatChainState(t, broken, 0x72).apply(artifact)
	abstains("chain state apply", err)

	// (2) The live-parent apply of a candidate the collator accepted, inline
	// and announced.
	successor := CandidateSuccessor{
		BlockRoot: block, StateUpdate: fixture.compact, Prepared: prepared,
		StateHash: fixture.successor.HashKeyAt(0),
	}
	state := updateFormatChainState(t, broken, 0x73)
	_, err = state.validatedCandidateState(artifact, successor, nil)
	abstains("validated candidate state", err)
	pending := state.pendingSuccessor(t.Context())
	pending.announce(prepared)
	_, err = state.validatedCandidateState(artifact, successor, pending)
	abstains("announced validated candidate state", err)

	// (3) The class as candidate validation returns it for a failed read
	// (collator.TestCompactCandidateStoreReadFailureIsNotAVerdict pins that it
	// carries none of the collator's verdict sentinels), through the backend's
	// classification and the runtime's wrap, as the voter receives it.
	_, applyErr := prepared.ApplyTo(context.Background(), broken)
	verdict := fmt.Errorf("validator runtime: validate candidate: %w",
		classifyLocalCandidateError(fmt.Errorf("apply state update: %w", applyErr)))
	abstains("candidate validation", verdict)

	// And the two failures that ARE the candidate's: an update that does not
	// hold over the parent, and one the candidate's own proof cannot carry.
	for name, class := range map[string]error{
		"invalid update": cell.ErrMerkleUpdateInvalid,
		"pruned source":  cell.ErrMerkleUpdateSourcePruned,
	} {
		rejected := fmt.Errorf("validator runtime: validate candidate: %w", classifyLocalCandidateError(
			fmt.Errorf("%w: apply state update: %v", collator.ErrInvalidInput, class)))
		var rejection simplex.CandidateRejection
		if !errors.As(rejected, &rejection) {
			t.Fatalf("%s: a rejection did not reach consensus as one: %v", name, rejected)
		}
	}
}
