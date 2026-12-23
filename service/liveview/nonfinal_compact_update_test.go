package liveview

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"strconv"
	"testing"

	"github.com/xssnick/gton/service/storage"

	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

// nonfinalTestStatePair is a previous state and a successor that rewrites one
// branch of it and keeps the others.
func nonfinalTestStatePair(salt uint64) (previous, next *cell.Cell) {
	leaf := func(v uint64) *cell.Cell {
		// Wider than the size below which the generators keep a leaf whole.
		return cell.BeginCell().MustStoreUInt(v, 64).MustStoreUInt(salt, 64).
			MustStoreSlice(bytes.Repeat([]byte{0x5a}, 40), 320).EndCell()
	}
	branch := func(v uint64) *cell.Cell {
		return cell.BeginCell().MustStoreUInt(v, 32).MustStoreRef(leaf(v)).MustStoreRef(leaf(v + 100)).EndCell()
	}

	previous = cell.BeginCell().MustStoreUInt(1, 8).MustStoreRef(branch(1)).MustStoreRef(branch(2)).EndCell()
	next = cell.BeginCell().MustStoreUInt(2, 8).MustStoreRef(branch(1)).MustStoreRef(branch(3)).EndCell()

	return previous, next
}

func nonfinalTestStateUpdate(tb testing.TB, from, to *cell.Cell, compact bool) *cell.Cell {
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
		tb.Fatal(err)
	}
	if applied.HashKey() != to.HashKey() {
		tb.Fatal("generated update produces another state")
	}

	return update
}

func nonfinalTestCellDB(tb testing.TB, roots ...*cell.Cell) cell.LazyCellLoader {
	tb.Helper()

	records := map[cell.Hash][]byte{}
	for _, root := range roots {
		prepared, err := storage.PrepareReachableStateCells(root)
		if err != nil {
			tb.Fatal(err)
		}
		if err = prepared.ForEach(func(record storage.EncodedCellRecord) error {
			records[record.Hash] = record.Data
			return nil
		}); err != nil {
			tb.Fatal(err)
		}
	}

	var loader cell.LazyCellLoader
	loader = func(hash cell.Hash) (*cell.Cell, error) {
		encoded, ok := records[hash]
		if !ok {
			return nil, cell.ErrLazyRefNotFound
		}
		return storage.DecodeLazyCellRecordTrusted(hash[:], encoded, loader)
	}

	return loader
}

func nonfinalTestWalk(root *cell.Cell) error {
	slice, err := root.BeginParse()
	if err != nil {
		return err
	}
	for slice.RefsNum() > 0 {
		ref, err := slice.LoadRefCell()
		if err != nil {
			return err
		}
		if err = nonfinalTestWalk(ref); err != nil {
			return err
		}
	}

	return nil
}

func TestNonfinalStateFromUpdateInBothFormats(t *testing.T) {
	previous, next := nonfinalTestStatePair(0)
	nextHash := next.HashKey()
	block := ton.BlockIDExt{Workchain: 0, Shard: masterchainShard, SeqNo: 12}

	for _, compact := range []bool{false, true} {
		update := nonfinalTestStateUpdate(t, previous, next, compact)
		if _, err := storage.ValidateStateUpdateWithoutParent(update); err != nil {
			t.Fatalf("compact=%t: %v", compact, err)
		}

		previousState := &storage.BlockState{Cell: previous, StateRootHash: previous.Hash()}
		if err := nonfinalStateUpdateApplies([]*storage.BlockState{previousState}, update); err != nil {
			t.Fatalf("compact=%t: %v", compact, err)
		}

		stranger, _ := nonfinalTestStatePair(7)
		strangerState := &storage.BlockState{Cell: stranger, StateRootHash: stranger.Hash()}
		if err := nonfinalStateUpdateApplies([]*storage.BlockState{strangerState}, update); !errors.Is(err, cell.ErrMerkleUpdateRootMismatch) {
			t.Fatalf("compact=%t: update of another parent: %v", compact, err)
		}

		parsed := nonfinalParsedStateUpdate{
			update: update,
			meta:   &storage.BlockMeta{ID: block, StateRootHash: nextHash[:]},
		}
		state, records, err := nonfinalStateFromParsedUpdate(storage.LiveBlockArtifacts{Block: block}, parsed, nonfinalTestCellDB(t, previous))
		if err != nil {
			t.Fatalf("compact=%t: %v", compact, err)
		}
		if !bytes.Equal(state.StateRootHash, nextHash[:]) || state.Cell.HashKey() != nextHash {
			t.Fatalf("compact=%t: non-final state is not the block's new state", compact)
		}
		if !records.Has(nextHash) {
			t.Fatalf("compact=%t: records miss the state root", compact)
		}
		if err = nonfinalTestWalk(state.Cell); err != nil {
			t.Fatalf("compact=%t: non-final state does not resolve: %v", compact, err)
		}

		// Metadata naming another state is refused before anything is built.
		parsed.meta = &storage.BlockMeta{ID: block, StateRootHash: bytes.Repeat([]byte{0x7c}, 32)}
		if _, _, err = nonfinalStateFromParsedUpdate(storage.LiveBlockArtifacts{Block: block}, parsed, nonfinalTestCellDB(t, previous)); err == nil {
			t.Fatalf("compact=%t: state hash mismatch with metadata accepted", compact)
		}
	}
}

func TestNonfinalStateUpdateAppliesAfterMergeInBothFormats(t *testing.T) {
	left, _ := nonfinalTestStatePair(1)
	right, rightNext := nonfinalTestStatePair(2)
	merged := cell.BeginCell().MustStoreUInt(0x5f327da5, 32).MustStoreRef(left).MustStoreRef(right).EndCell()
	next := cell.BeginCell().MustStoreUInt(0x9023afe2, 32).MustStoreRef(left.MustPeekRef(0)).MustStoreRef(rightNext).EndCell()

	states := []*storage.BlockState{
		{Cell: left, StateRootHash: left.Hash()},
		{Cell: right, StateRootHash: right.Hash()},
	}
	for _, compact := range []bool{false, true} {
		update := nonfinalTestStateUpdate(t, merged, next, compact)
		if err := nonfinalStateUpdateApplies(states, update); err != nil {
			t.Fatalf("compact=%t: %v", compact, err)
		}

		swapped := []*storage.BlockState{states[1], states[0]}
		if err := nonfinalStateUpdateApplies(swapped, update); !errors.Is(err, cell.ErrMerkleUpdateRootMismatch) {
			t.Fatalf("compact=%t: swapped merge halves: %v", compact, err)
		}
	}
}

// A MERKLE_UPDATE is fully checked from the block alone. This is the check the
// store runs on an update it has to extract itself; a forged one never becomes
// a state.
func TestNonfinalClassicUpdateIsValidatedFromTheBlock(t *testing.T) {
	previous, next := nonfinalTestStatePair(0)
	// The left side proves nothing about the cell the right side reuses.
	stranger, _ := nonfinalTestStatePair(0xdead)
	pruned, err := cell.CreatePrunedBranch(stranger, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	forgedTo := cell.BeginCell().MustStoreUInt(2, 8).MustStoreRef(pruned).MustStoreRef(next.MustPeekRef(1)).EndCell()
	prunedFrom, err := cell.CreatePrunedBranch(previous.MustPeekRef(0), 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	forgedFrom := cell.BeginCell().MustStoreUInt(1, 8).MustStoreRef(prunedFrom).MustStoreRef(previous.MustPeekRef(1)).EndCell()

	update, err := cell.CreateMerkleUpdate(forgedFrom, forgedTo)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = storage.ValidateStateUpdateWithoutParent(update); err == nil {
		t.Fatal("forged MERKLE_UPDATE passed the parent-independent check")
	}
}

// The compact format has no block-only proof of the cells it reuses: a forged
// update passes everything that can be checked without applying it to the
// previous state. That is why only a certificate-covered block is published
// here. For an unsigned candidate nothing would vouch for the state such an
// update names, and the reference builds no candidate states for the same
// reason (validator/manager.cpp, add_cached_block_data).
func TestNonfinalForgedCompactUpdatePassesEveryParentIndependentCheck(t *testing.T) {
	previous, _ := nonfinalTestStatePair(0)

	ghost, _ := nonfinalTestStatePair(0xdead)
	prunedGhost, err := cell.CreatePrunedBranch(ghost, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	prunedKept, err := cell.CreatePrunedBranch(previous.MustPeekRef(0), 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	body := cell.BeginCell().MustStoreUInt(2, 8).MustStoreRef(prunedKept).MustStoreRef(prunedGhost).EndCell()
	right, err := cell.CreateMerkleProof(body)
	if err != nil {
		t.Fatal(err)
	}
	newState := body.Virtualize(0)
	newHash := newState.HashKeyAt(0)

	oldHash := previous.HashKey()
	update := cell.BeginCell().
		MustStoreUInt(4, 8).
		MustStoreSlice(oldHash[:], 256).
		MustStoreSlice(newHash[:], 256).
		MustStoreUInt(uint64(previous.Depth()), 16).
		MustStoreUInt(uint64(newState.Depth(0)), 16).
		MustStoreRef(cell.BeginCell().EndCell()).
		MustStoreRef(right).
		EndCell()

	// A validator applying it against the previous state rejects it.
	if _, err = cell.ApplyCompactMerkleUpdate(context.Background(), previous, update); !errors.Is(err, cell.ErrMerkleUpdateInvalid) {
		t.Fatalf("apply verdict of the forged update: %v", err)
	}

	if _, err = storage.ValidateStateUpdateWithoutParent(update); err != nil {
		t.Fatalf("header-only check: %v", err)
	}
	previousState := &storage.BlockState{Cell: previous, StateRootHash: previous.Hash()}
	if err = nonfinalStateUpdateApplies([]*storage.BlockState{previousState}, update); err != nil {
		t.Fatalf("old-root check: %v", err)
	}
}

func TestNonfinalCompactUpdateHeaderIsValidated(t *testing.T) {
	previous, next := nonfinalTestStatePair(0)
	update := nonfinalTestStateUpdate(t, previous, next, true)

	body := update.MustBeginParse().MustLoadSlice(552)
	body[1+32] ^= 0xff
	forged := cell.BeginCell().MustStoreSlice(body, 552).
		MustStoreRef(update.MustPeekRef(0)).MustStoreRef(update.MustPeekRef(1)).EndCell()
	if _, err := storage.ValidateStateUpdateWithoutParent(forged); !errors.Is(err, cell.ErrMerkleUpdateInvalid) {
		t.Fatalf("forged new hash: %v", err)
	}
}

// stateRootHashFromBlock feeds the state lookup of every block view. The real
// masterchain fixture is read as it is (MERKLE_UPDATE) and with a compact
// update in its place.
func TestStateRootHashFromBlockReadsTheUpdateHeader(t *testing.T) {
	rawFixture, err := os.ReadFile("../testdata/masterchain_block_fixture.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Block struct {
			Workchain int32  `json:"workchain"`
			Shard     string `json:"shard"`
			SeqNo     uint32 `json:"seqno"`
		} `json:"block"`
		RawBOCBase64 string `json:"raw_boc_base64"`
	}
	if err = json.Unmarshal(rawFixture, &fixture); err != nil {
		t.Fatal(err)
	}
	data, err := base64.StdEncoding.DecodeString(fixture.RawBOCBase64)
	if err != nil {
		t.Fatal(err)
	}
	root, err := cell.FromBOC(data)
	if err != nil {
		t.Fatal(err)
	}
	shard, err := strconv.ParseUint(fixture.Block.Shard, 16, 64)
	if err != nil {
		t.Fatal(err)
	}
	id := ton.BlockIDExt{
		Workchain: fixture.Block.Workchain,
		Shard:     int64(shard),
		SeqNo:     fixture.Block.SeqNo,
		RootHash:  root.Hash(),
		FileHash:  bytes.Repeat([]byte{1}, 32),
	}

	classicNext := root.MustPeekRef(2).MustPeekRef(1).HashKeyAt(0)
	got, err := stateRootHashFromBlock(id, root)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, classicNext[:]) {
		t.Fatalf("classic block: state root hash = %x, want %x", got, classicNext[:])
	}

	previous, next := nonfinalTestStatePair(0)
	update := nonfinalTestStateUpdate(t, previous, next, true)
	rootBits := root.BitsSize()
	compactBlock := cell.BeginCell().
		MustStoreSlice(root.MustBeginParse().MustLoadSlice(rootBits), rootBits).
		MustStoreRef(root.MustPeekRef(0)).
		MustStoreRef(root.MustPeekRef(1)).
		MustStoreRef(update).
		MustStoreRef(root.MustPeekRef(3)).
		EndCell()
	id.RootHash = compactBlock.Hash()

	got, err = stateRootHashFromBlock(id, compactBlock)
	if err != nil {
		t.Fatal(err)
	}
	nextHash := next.HashKey()
	if !bytes.Equal(got, nextHash[:]) {
		t.Fatalf("compact block: state root hash = %x, want %x", got, nextHash[:])
	}
}
