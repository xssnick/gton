package blockproof

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

type testMasterBlockFixture struct {
	Block struct {
		Workchain   int32  `json:"workchain"`
		Shard       string `json:"shard"`
		SeqNo       uint32 `json:"seqno"`
		RootHashHex string `json:"root_hash_hex"`
		FileHashHex string `json:"file_hash_hex"`
	} `json:"block"`
	RawBOCBase64 string `json:"raw_boc_base64"`
}

// testMainnetMasterBlock is the real mainnet masterchain block of the shared
// service fixture: an old-format block with a MERKLE_UPDATE state update.
func testMainnetMasterBlock(tb testing.TB) (ton.BlockIDExt, *cell.Cell) {
	tb.Helper()

	raw, err := os.ReadFile("../testdata/masterchain_block_fixture.json")
	if err != nil {
		tb.Fatalf("read block fixture: %v", err)
	}

	var fixture testMasterBlockFixture
	if err = json.Unmarshal(raw, &fixture); err != nil {
		tb.Fatalf("decode block fixture: %v", err)
	}

	data, err := base64.StdEncoding.DecodeString(fixture.RawBOCBase64)
	if err != nil {
		tb.Fatalf("decode block boc: %v", err)
	}
	root, err := cell.FromBOC(data)
	if err != nil {
		tb.Fatalf("parse block boc: %v", err)
	}

	rootHash, err := hex.DecodeString(fixture.Block.RootHashHex)
	if err != nil {
		tb.Fatalf("decode root hash: %v", err)
	}
	fileHash, err := hex.DecodeString(fixture.Block.FileHashHex)
	if err != nil {
		tb.Fatalf("decode file hash: %v", err)
	}

	return ton.BlockIDExt{
		Workchain: fixture.Block.Workchain,
		Shard:     masterchainShard,
		SeqNo:     fixture.Block.SeqNo,
		RootHash:  rootHash,
		FileHash:  fileHash,
	}, root
}

func benchmarkBlockProofBuilders(b *testing.B, id ton.BlockIDExt, root *cell.Cell) {
	b.Run("StateRootProof", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := BlockStateRootProof(root); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("HeaderProofMode1", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := BlockHeaderProof(root, id, 1); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("BroadcastProofRoot", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := BroadcastProofRoot(id, root); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// testCppProofHeaderEnv names a binary that feeds a block proof BoC to C++
// AnyMerkleUpdate::unpack_validate_header and block::check_block_header_proof
// (usage: <bin> <proof.boc> <workchain> <shard hex> <seqno>). The cross-check
// is skipped when it is not set.
const testCppProofHeaderEnv = "GTON_CPP_PROOF_HEADER"

// testCompactBigDepth reads enough cells for a multi-cell old_compact.
const testCompactBigDepth = 700

type testStateTransition struct {
	oldRoot *cell.Cell
	newRoot *cell.Cell
	compact *cell.Cell
	classic *cell.Cell
}

// testStateLeaf is a two-cell subtree, so both generators prune it when the
// transition keeps it.
func testStateLeaf(seed uint64) *cell.Cell {
	return cell.BeginCell().
		MustStoreUInt(seed, 64).
		MustStoreRef(cell.BeginCell().MustStoreUInt(seed, 64).MustStoreSlice(make([]byte, 56), 448).EndCell()).
		EndCell()
}

// testStateTransitionUpdates builds one state transition and its update in
// both formats with the library generators. The state is a chain of depth
// nodes with a leaf each; the transition replaces the leaf of the last node,
// so it reads every node and the compact bitmap grows with depth.
func testStateTransitionUpdates(tb testing.TB, depth int) testStateTransition {
	tb.Helper()

	node := func(i int, leaf, next *cell.Cell) *cell.Cell {
		b := cell.BeginCell().MustStoreUInt(uint64(i), 32).MustStoreRef(leaf)
		if next != nil {
			b.MustStoreRef(next)
		}
		return b.EndCell()
	}

	var oldRoot *cell.Cell
	for i := depth - 1; i >= 0; i-- {
		oldRoot = node(i, testStateLeaf(uint64(i)), oldRoot)
	}

	build := func(read *cell.ReadSet) *cell.Cell {
		leaves := make([]*cell.Cell, depth)
		current := read.Root()
		for i := 0; i < depth; i++ {
			loader, err := current.BeginParse()
			if err != nil {
				tb.Fatalf("begin traced node %d: %v", i, err)
			}
			if leaves[i], err = loader.PeekRefCellAt(0); err != nil {
				tb.Fatalf("load traced leaf %d: %v", i, err)
			}
			if i+1 < depth {
				if current, err = loader.PeekRefCellAt(1); err != nil {
					tb.Fatalf("load traced node %d: %v", i+1, err)
				}
			}
		}
		leaves[depth-1] = testStateLeaf(1 << 40)

		var root *cell.Cell
		for i := depth - 1; i >= 0; i-- {
			root = node(i, leaves[i], root)
		}
		return root
	}

	compactRead := cell.NewReadSet(oldRoot)
	newRoot := build(compactRead)
	compact, err := compactRead.CreateCompactMerkleUpdate(newRoot)
	if err != nil {
		tb.Fatalf("create compact merkle update: %v", err)
	}

	classicRead := cell.NewReadSet(oldRoot)
	classic, err := classicRead.CreateMerkleUpdate(build(classicRead))
	if err != nil {
		tb.Fatalf("create merkle update: %v", err)
	}

	applied, err := cell.ApplyAnyMerkleUpdate(context.Background(), oldRoot, compact)
	if err != nil {
		tb.Fatalf("apply compact merkle update: %v", err)
	}
	if applied.HashKey() != newRoot.HashKey() {
		tb.Fatal("compact update does not produce the new state")
	}

	return testStateTransition{oldRoot: oldRoot, newRoot: newRoot.WithoutTrace(), compact: compact, classic: classic}
}

// testBlockWithStateUpdate replaces the state update of the fixture block.
func testBlockWithStateUpdate(tb testing.TB, id ton.BlockIDExt, root *cell.Cell, update *cell.Cell) (ton.BlockIDExt, *cell.Cell) {
	tb.Helper()

	loader, err := root.BeginParse()
	if err != nil {
		tb.Fatalf("begin block: %v", err)
	}
	refs := make([]*cell.Cell, 4)
	for i := range refs {
		if refs[i], err = loader.PeekRefCellAt(i); err != nil {
			tb.Fatalf("load block ref %d: %v", i, err)
		}
	}
	refs[2] = update

	rebuilt, err := root.RebuildWithRefs(refs)
	if err != nil {
		tb.Fatalf("rebuild block: %v", err)
	}

	hash := rebuilt.HashKey()
	id.RootHash = hash[:]
	return id, rebuilt
}

type testProofSource struct {
	name string
	root *cell.Cell
}

// testProofSources returns the forms a block root reaches the proof builders
// in: resident, lazily parsed stored bytes, and the virtualized body of a
// stored proof link.
func testProofSources(tb testing.TB, id ton.BlockIDExt, root *cell.Cell) []testProofSource {
	tb.Helper()

	data, err := cell.ToBlockBOC(root, 0)
	if err != nil {
		tb.Fatalf("serialize block: %v", err)
	}
	lazyRoots, _, err := cell.FromBOCMultiRootReader(cell.NewBOCNoCopyReader(data), cell.BOCParseOptions{
		TrustedHashes: true,
		Lazy:          true,
	})
	if err != nil {
		tb.Fatalf("parse lazy block: %v", err)
	}

	link, err := BroadcastProofRoot(id, root)
	if err != nil {
		tb.Fatalf("build proof link: %v", err)
	}
	linkBOC := link.ToBOCWithOptions(cell.BOCSerializeOptions{WithCRC32C: false})
	linkRoot, err := cell.FromBOC(linkBOC)
	if err != nil {
		tb.Fatalf("parse proof link: %v", err)
	}
	linkBody, err := cell.UnwrapProofVirtualized(linkRoot, id.RootHash)
	if err != nil {
		tb.Fatalf("unwrap proof link: %v", err)
	}

	return []testProofSource{
		{name: "resident", root: root},
		{name: "lazy", root: lazyRoots[0]},
		{name: "stored_proof_link", root: linkBody},
	}
}

func testProofBOC(proof *cell.Cell) []byte {
	return proof.ToBOCWithOptions(cell.BOCSerializeOptions{WithCRC32C: false})
}

// testProofUpdate returns the raw body of a block proof and the state update
// a verifier reads from it.
func testProofUpdate(tb testing.TB, id ton.BlockIDExt, proof *cell.Cell) (*cell.Cell, *cell.Cell) {
	tb.Helper()

	// Through bytes, as a verifier receives it.
	parsed, err := cell.FromBOC(testProofBOC(proof))
	if err != nil {
		tb.Fatalf("parse proof: %v", err)
	}
	body, err := cell.UnwrapProof(parsed, id.RootHash)
	if err != nil {
		tb.Fatalf("unwrap proof: %v", err)
	}
	update, err := body.PeekRef(2)
	if err != nil {
		tb.Fatalf("load proof state update: %v", err)
	}
	return body, update
}

func testAssertCellType(tb testing.TB, what string, c *cell.Cell, want cell.Type) {
	tb.Helper()

	if got := c.GetType(); got != want {
		tb.Fatalf("%s type = %v, want %v", what, got, want)
	}
}

func testAssertProofStateHashes(tb testing.TB, id ton.BlockIDExt, proof *cell.Cell, compact bool, transition testStateTransition) {
	tb.Helper()

	body, rawUpdate := testProofUpdate(tb, id, proof)
	if compact {
		testAssertCellType(tb, "update", rawUpdate, cell.OrdinaryCellType)
		oldCompact, err := rawUpdate.PeekRef(0)
		if err != nil {
			tb.Fatal(err)
		}
		// The library keeps a childless cell that is not larger than its
		// pruned branch as it is; C++ never loads old_compact either way.
		if source := transition.compact.MustPeekRef(0); source.RefsNum() != 0 || source.BitsSize() > 288 {
			testAssertCellType(tb, "old_compact", oldCompact, cell.PrunedCellType)
		}
		right, err := rawUpdate.PeekRef(1)
		if err != nil {
			tb.Fatal(err)
		}
		testAssertCellType(tb, "right child", right, cell.MerkleProofCellType)
		newRoot, err := right.PeekRef(0)
		if err != nil {
			tb.Fatal(err)
		}
		testAssertCellType(tb, "new state root", newRoot, cell.PrunedCellType)
	} else {
		testAssertCellType(tb, "update", rawUpdate, cell.MerkleUpdateCellType)
		oldSide, err := rawUpdate.PeekRef(0)
		if err != nil {
			tb.Fatal(err)
		}
		testAssertCellType(tb, "old side", oldSide, cell.PrunedCellType)
	}

	virtualUpdate, err := body.Virtualize(0).PeekRef(2)
	if err != nil {
		tb.Fatalf("load virtualized state update: %v", err)
	}
	header, err := cell.UnpackMerkleUpdateHeader(virtualUpdate)
	if err != nil {
		tb.Fatalf("unpack state update header from proof: %v", err)
	}
	if header.Compact != compact {
		tb.Fatalf("header compact = %v, want %v", header.Compact, compact)
	}
	if err = header.CheckOldRoot(transition.oldRoot); err != nil {
		tb.Fatalf("old state root: %v", err)
	}
	if err = header.CheckNewRoot(transition.newRoot); err != nil {
		tb.Fatalf("new state root: %v", err)
	}
}

type testUpdateFormat struct {
	name       string
	compact    bool
	transition testStateTransition
	update     *cell.Cell
}

// testUpdateFormats covers a MERKLE_UPDATE and compact updates whose
// old_compact is a single small cell and a dictionary of several cells.
func testUpdateFormats(tb testing.TB) []testUpdateFormat {
	small := testStateTransitionUpdates(tb, 3)
	big := testStateTransitionUpdates(tb, testCompactBigDepth)
	if big.compact.MustPeekRef(0).RefsNum() == 0 {
		tb.Fatal("big compact update has a single cell old_compact")
	}

	return []testUpdateFormat{
		{name: "classic", transition: big, update: big.classic},
		{name: "compact_small", compact: true, transition: small, update: small.compact},
		{name: "compact", compact: true, transition: big, update: big.compact},
	}
}

func TestStateUpdateProofsKeepHeaderForBothFormats(t *testing.T) {
	baseID, baseRoot := testMainnetMasterBlock(t)

	for _, f := range testUpdateFormats(t) {
		format, compact, transition := f.name, f.compact, f.transition
		id, root := testBlockWithStateUpdate(t, baseID, baseRoot, f.update)

		// What C++ unpack_validate_header loads inside a proof builder: the
		// update cell, and for the compact format its right child.
		wantStateRootProof, err := CreateUsageProof(root, func(root *cell.Cell) error {
			loader, err := VisitBlockRoot(root)
			if err != nil {
				return err
			}
			info, err := loader.PeekRefCellAt(0)
			if err != nil {
				return err
			}
			if err = VisitCellRecursive(info); err != nil {
				return err
			}
			update, err := loader.PeekRefCellAt(2)
			if err != nil {
				return err
			}
			updateLoader, err := update.BeginParse()
			if err != nil {
				return err
			}
			if !compact {
				return nil
			}
			right, err := updateLoader.PeekRefCellAt(1)
			if err != nil {
				return err
			}
			return VisitCell(right)
		})
		if err != nil {
			t.Fatalf("%s: build reference proof: %v", format, err)
		}

		var headerProofBOC []byte
		for _, source := range testProofSources(t, id, root) {
			name := format + "/" + source.name

			stateRootProof, err := BlockStateRootProof(source.root)
			if err != nil {
				t.Fatalf("%s: state root proof: %v", name, err)
			}
			// The library keeps a small childless cell whole only when it is
			// resident, so a lazy single-cell old_compact is pruned instead:
			// the same proof in a different, equally valid form.
			sameForm := !(f.name == "compact_small" && source.name == "lazy")
			if sameForm && !bytes.Equal(testProofBOC(stateRootProof), testProofBOC(wantStateRootProof)) {
				t.Fatalf("%s: state root proof differs from the proof of the cells C++ loads", name)
			}
			testAssertProofStateHashes(t, id, stateRootProof, compact, transition)

			headerProof, err := BlockHeaderProof(source.root, id, 1)
			if err != nil {
				t.Fatalf("%s: header proof: %v", name, err)
			}
			testAssertProofStateHashes(t, id, headerProof, compact, transition)
			// A lazy source makes the library proof builder wrap the pruned
			// branches below the revealed new state root of a MERKLE_UPDATE
			// once more, so only the resident form is the size reference.
			if source.name == "resident" {
				headerProofBOC = testProofBOC(headerProof)
			}

			broadcastProof, err := BroadcastProofRoot(id, source.root)
			if err != nil {
				t.Fatalf("%s: broadcast proof: %v", name, err)
			}
			testAssertProofStateHashes(t, id, broadcastProof, compact, transition)

			withoutUpdate, err := BlockHeaderProof(source.root, id, 0)
			if err != nil {
				t.Fatalf("%s: header proof without state update: %v", name, err)
			}
			_, prunedUpdate := testProofUpdate(t, id, withoutUpdate)
			testAssertCellType(t, name+": update without mode bit 0", prunedUpdate, cell.PrunedCellType)
		}

		t.Logf("%s: header proof mode 1 = %d bytes, state root proof = %d bytes",
			format, len(headerProofBOC), len(testProofBOC(wantStateRootProof)))
	}
}

// testCompactProofWithPrunedRightChild is a proof a peer could store for a
// compact block that reveals the update cell but not its right child.
func testCompactProofWithPrunedRightChild(tb testing.TB, root *cell.Cell) *cell.Cell {
	tb.Helper()

	proof, err := CreateUsageProof(root, func(root *cell.Cell) error {
		loader, err := VisitBlockRoot(root)
		if err != nil {
			return err
		}
		info, err := loader.PeekRefCellAt(0)
		if err != nil {
			return err
		}
		if err = VisitCellRecursive(info); err != nil {
			return err
		}
		update, err := loader.PeekRefCellAt(2)
		if err != nil {
			return err
		}
		return VisitCell(update)
	})
	if err != nil {
		tb.Fatalf("build proof without right child: %v", err)
	}
	return proof
}

func TestStateUpdateProofsRejectCompactSourceWithoutRightChild(t *testing.T) {
	baseID, baseRoot := testMainnetMasterBlock(t)
	transition := testStateTransitionUpdates(t, testCompactBigDepth)
	id, root := testBlockWithStateUpdate(t, baseID, baseRoot, transition.compact)

	proof := testCompactProofWithPrunedRightChild(t, root)
	parsed, err := cell.FromBOC(testProofBOC(proof))
	if err != nil {
		t.Fatalf("parse proof: %v", err)
	}
	source, err := cell.UnwrapProofVirtualized(parsed, id.RootHash)
	if err != nil {
		t.Fatalf("unwrap proof: %v", err)
	}

	update, err := source.PeekRef(2)
	if err != nil {
		t.Fatalf("load state update: %v", err)
	}
	if _, err = cell.UnpackMerkleUpdateHeader(update); !errors.Is(err, cell.ErrMerkleUpdateInvalid) {
		t.Fatalf("header of a proof without right child: err = %v, want ErrMerkleUpdateInvalid", err)
	}

	if _, err = BlockStateRootProof(source); !errors.Is(err, cell.ErrMerkleUpdateInvalid) {
		t.Fatalf("state root proof: err = %v, want ErrMerkleUpdateInvalid", err)
	}
	if _, err = BlockHeaderProof(source, id, 1); !errors.Is(err, cell.ErrMerkleUpdateInvalid) {
		t.Fatalf("header proof: err = %v, want ErrMerkleUpdateInvalid", err)
	}
	if _, err = BroadcastProofRoot(id, source); !errors.Is(err, cell.ErrMerkleUpdateInvalid) {
		t.Fatalf("broadcast proof: err = %v, want ErrMerkleUpdateInvalid", err)
	}
	if _, err = BlockHeaderProof(source, id, 0); err != nil {
		t.Fatalf("header proof without state update: %v", err)
	}
}

func TestStateUpdateProofsRejectMalformedUpdate(t *testing.T) {
	baseID, baseRoot := testMainnetMasterBlock(t)
	transition := testStateTransitionUpdates(t, 3)

	wrongHash := cell.BeginCell().
		MustStoreUInt(4, 8).
		MustStoreSlice(transition.oldRoot.Hash(0), 256).
		MustStoreSlice(transition.oldRoot.Hash(0), 256).
		MustStoreUInt(uint64(transition.oldRoot.Depth(0)), 16).
		MustStoreUInt(uint64(transition.newRoot.Depth(0)), 16).
		MustStoreRef(transition.compact.MustPeekRef(0)).
		MustStoreRef(transition.compact.MustPeekRef(1)).
		EndCell()
	ordinaryRight := cell.BeginCell().
		MustStoreUInt(4, 8).
		MustStoreSlice(transition.oldRoot.Hash(0), 256).
		MustStoreSlice(transition.newRoot.Hash(0), 256).
		MustStoreUInt(uint64(transition.oldRoot.Depth(0)), 16).
		MustStoreUInt(uint64(transition.newRoot.Depth(0)), 16).
		MustStoreRef(transition.compact.MustPeekRef(0)).
		MustStoreRef(transition.newRoot).
		EndCell()

	for name, update := range map[string]*cell.Cell{
		"new hash mismatch":      wrongHash,
		"right not a proof":      ordinaryRight,
		"not an update":          cell.BeginCell().MustStoreUInt(1, 8).EndCell(),
		"merkle proof as update": transition.compact.MustPeekRef(1),
	} {
		id, root := testBlockWithStateUpdate(t, baseID, baseRoot, update)

		if _, err := BlockStateRootProof(root); err == nil {
			t.Fatalf("%s: state root proof was built", name)
		}
		if _, err := BlockHeaderProof(root, id, 1); err == nil {
			t.Fatalf("%s: header proof was built", name)
		}
		if _, err := BroadcastProofRoot(id, root); err == nil {
			t.Fatalf("%s: broadcast proof was built", name)
		}
	}
}

func testRunCppProofHeader(t *testing.T, bin string, id ton.BlockIDExt, proof *cell.Cell) (string, string) {
	t.Helper()

	path := filepath.Join(t.TempDir(), "proof.boc")
	if err := os.WriteFile(path, testProofBOC(proof), 0o600); err != nil {
		t.Fatalf("write proof: %v", err)
	}

	out, err := exec.Command(bin, path,
		fmt.Sprint(id.Workchain), fmt.Sprintf("%016x", uint64(id.Shard)), fmt.Sprint(id.SeqNo)).Output()
	if err != nil {
		t.Fatalf("run %s: %v", bin, err)
	}
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	if len(lines) != 2 {
		t.Fatalf("unexpected output of %s: %q", bin, out)
	}
	return lines[0], lines[1]
}

func TestStateUpdateProofsAcceptedByCpp(t *testing.T) {
	bin := os.Getenv(testCppProofHeaderEnv)
	if bin == "" {
		t.Skipf("%s is not set", testCppProofHeaderEnv)
	}

	baseID, baseRoot := testMainnetMasterBlock(t)

	for _, f := range testUpdateFormats(t) {
		format, transition := f.name, f.transition
		id, root := testBlockWithStateUpdate(t, baseID, baseRoot, f.update)

		wantHeader := fmt.Sprintf("OK compact=%d old_hash=%x new_hash=%x old_depth=%d new_depth=%d",
			map[bool]int{false: 0, true: 1}[f.compact],
			transition.oldRoot.Hash(0), transition.newRoot.Hash(0),
			transition.oldRoot.Depth(0), transition.newRoot.Depth(0))
		wantState := fmt.Sprintf("OK state_hash=%X", transition.newRoot.Hash(0))

		for _, source := range testProofSources(t, id, root) {
			stateRootProof, err := BlockStateRootProof(source.root)
			if err != nil {
				t.Fatal(err)
			}
			headerProof, err := BlockHeaderProof(source.root, id, 1)
			if err != nil {
				t.Fatal(err)
			}
			broadcastProof, err := BroadcastProofRoot(id, source.root)
			if err != nil {
				t.Fatal(err)
			}

			for name, proof := range map[string]*cell.Cell{
				"state root proof": stateRootProof,
				"header proof":     headerProof,
				"broadcast proof":  broadcastProof,
			} {
				header, state := testRunCppProofHeader(t, bin, id, proof)
				if header != wantHeader {
					t.Fatalf("%s/%s/%s: C++ unpack_validate_header = %q, want %q", format, source.name, name, header, wantHeader)
				}
				if !strings.EqualFold(state, wantState) {
					t.Fatalf("%s/%s/%s: C++ check_block_header_proof = %q, want %q", format, source.name, name, state, wantState)
				}
			}
		}
	}

	// A compact proof without the right child is unreadable for both sides.
	transition := testStateTransitionUpdates(t, testCompactBigDepth)
	id, root := testBlockWithStateUpdate(t, baseID, baseRoot, transition.compact)
	header, state := testRunCppProofHeader(t, bin, id, testCompactProofWithPrunedRightChild(t, root))
	if strings.HasPrefix(header, "OK") || strings.HasPrefix(state, "OK") {
		t.Fatalf("C++ accepted a compact proof without the right child: %q / %q", header, state)
	}
	t.Logf("C++ on a compact proof without the right child: %q / %q", header, state)

	withoutUpdate, err := BlockHeaderProof(root, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	header, state = testRunCppProofHeader(t, bin, id, withoutUpdate)
	if strings.HasPrefix(header, "OK") || strings.HasPrefix(state, "OK") {
		t.Fatalf("C++ read a state hash from a mode 0 header proof: %q / %q", header, state)
	}
}

func BenchmarkBlockProofBuildersClassic(b *testing.B) {
	id, root := testMainnetMasterBlock(b)
	benchmarkBlockProofBuilders(b, id, root)
}

func BenchmarkBlockProofBuildersCompact(b *testing.B) {
	baseID, baseRoot := testMainnetMasterBlock(b)
	id, root := testBlockWithStateUpdate(b, baseID, baseRoot, testStateTransitionUpdates(b, testCompactBigDepth).compact)
	benchmarkBlockProofBuilders(b, id, root)
}

// The reference reads every persistent and temporary validator set out of a key
// block proof, so a broadcast proof that prunes one of them is refused.
func TestBroadcastProofRootKeepsKeyBlockValidatorSets(t *testing.T) {
	ids := []uint32{
		tlb.ConfigParamCatchainConfig,
		tlb.ConfigParamPrevValidators,
		tlb.ConfigParamPrevTempValidators,
		tlb.ConfigParamCurrentValidators,
		tlb.ConfigParamCurrentTempValidators,
		tlb.ConfigParamNextValidators,
		tlb.ConfigParamNextTempValidators,
	}
	params := cell.NewDict(32)
	for _, id := range ids {
		value := cell.BeginCell().MustStoreUInt(uint64(id), 32).MustStoreRef(testStateLeaf(uint64(id))).EndCell()
		wrapped := cell.BeginCell().MustStoreRef(value).EndCell()
		if err := params.SetIntKey(new(big.Int).SetUint64(uint64(id)), wrapped); err != nil {
			t.Fatal(err)
		}
	}

	details := cell.BeginCell().MustStoreDict(nil).MustStoreBoolBit(false).MustStoreBoolBit(false).EndCell()
	custom := cell.BeginCell().
		MustStoreUInt(0xcca5, 16).
		MustStoreBoolBit(true).
		MustStoreDict(nil).
		MustStoreDict(nil).
		MustStoreCoins(0).
		MustStoreDict(nil).
		MustStoreCoins(0).
		MustStoreDict(nil).
		MustStoreRef(details).
		MustStoreSlice(make([]byte, 32), 256).
		MustStoreRef(params.AsCell()).
		EndCell()
	extra := cell.BeginCell().
		MustStoreUInt(0x4a33f6fd, 32).
		MustStoreRef(testStateLeaf(1)).
		MustStoreRef(testStateLeaf(2)).
		MustStoreRef(testStateLeaf(3)).
		MustStoreSlice(make([]byte, 64), 512).
		MustStoreBoolBit(true).
		MustStoreRef(custom).
		EndCell()

	id, source := testMainnetMasterBlock(t)
	refs := make([]*cell.Cell, 4)
	for i := range refs {
		refs[i] = source.MustPeekRef(i)
	}
	refs[3] = extra
	root, err := source.RebuildWithRefs(refs)
	if err != nil {
		t.Fatal(err)
	}
	id.RootHash = root.Hash()

	proof, err := BroadcastProofRoot(id, root)
	if err != nil {
		t.Fatal(err)
	}
	block, err := ton.CheckBlockProof(proof, id.RootHash)
	if err != nil {
		t.Fatal(err)
	}
	config, err := ConfigFromKeyBlock(block)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		value, err := config.GetParam(id)
		if err != nil {
			t.Fatalf("param %d is missing from the proof: %v", id, err)
		}
		if value.IsSpecial() || value.MustPeekRef(0).IsSpecial() {
			t.Fatalf("param %d is pruned from the proof", id)
		}
	}
}
