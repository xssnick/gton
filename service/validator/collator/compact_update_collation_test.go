package collator

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

// classicBlockVersion is the last global version whose blocks carry a
// MERKLE_UPDATE and are written with per-cell hashes.
const classicBlockVersion = compactStateUpdateVersion - 1

// muOracleEnv names the reference implementation's oracle binary (mu-oracle).
// The tests that cross-check against it skip their oracle half when it is unset.
const muOracleEnv = "GTON_MU_ORACLE"

// candidateBlockFormat is what a produced candidate says about its own format,
// read back from the bytes it ships.
type candidateBlockFormat struct {
	block  tlb.Block
	header cell.MerkleUpdateHeader
}

func parseCandidateBlockFormat(tb testing.TB, candidate *Candidate) candidateBlockFormat {
	tb.Helper()

	var format candidateBlockFormat
	if err := parseExact(&format.block, candidateBlock(tb, candidate)); err != nil {
		tb.Fatalf("parse candidate block: %v", err)
	}
	header, err := cell.UnpackMerkleUpdateHeader(format.block.StateUpdate)
	if err != nil {
		tb.Fatalf("unpack candidate state update header: %v", err)
	}
	format.header = header

	return format
}

// assertCandidateBlockFormat checks everything the global version decides about
// a block, on the bytes: the update format, the header flag, the serialization
// mode, and that the file hash is the hash of exactly those bytes.
func assertCandidateBlockFormat(tb testing.TB, candidate *Candidate, version uint32) candidateBlockFormat {
	tb.Helper()

	compact := version >= compactStateUpdateVersion
	format := parseCandidateBlockFormat(tb, candidate)
	if format.header.Compact != compact {
		tb.Fatalf("GV%d block carries a compact update = %v, want %v", version, format.header.Compact, compact)
	}
	if got := format.block.BlockInfo.Flags&blockInfoFlagNoIntHashes != 0; got != compact {
		tb.Fatalf("GV%d block header flags = %d, want bit 1 set = %v", version, format.block.BlockInfo.Flags, compact)
	}
	if format.block.BlockInfo.Flags > 3 {
		tb.Fatalf("block header flags = %d, the reference accepts at most 3", format.block.BlockInfo.Flags)
	}

	root := candidateBlock(tb, candidate)
	explicit, err := root.ToBOCWithOptionsErr(cell.BOCSerializeOptions{
		WithCRC32C:    true,
		WithIndex:     true,
		WithCacheBits: true,
		WithIntHashes: !compact,
	})
	if err != nil {
		tb.Fatal(err)
	}
	if !bytes.Equal(explicit, candidate.BlockBOC) {
		tb.Fatalf("GV%d block bytes are not the mode-%d serialization of the block (%d bytes shipped, %d expected)",
			version, map[bool]int{true: 23, false: 31}[compact], len(candidate.BlockBOC), len(explicit))
	}
	fileHash, err := cell.ComputeFileHash(root)
	if err != nil {
		tb.Fatal(err)
	}
	if shipped := sha256.Sum256(candidate.BlockBOC); !bytes.Equal(candidate.ID.FileHash, shipped[:]) || fileHash != shipped {
		tb.Fatalf("candidate file hash %x, block file hash %x, sha256 of the shipped bytes %x",
			candidate.ID.FileHash, fileHash, shipped)
	}
	if candidate.StateUpdate.HashKey() != format.block.StateUpdate.HashKey() {
		tb.Fatal("candidate state update differs from the one in its block")
	}
	if err = format.header.CheckNewRoot(candidate.State); err != nil {
		tb.Fatalf("candidate state is not the one its update names: %v", err)
	}

	return format
}

// collatedVirtualRoots decodes the candidate's collated data the way the
// validator does and returns its virtualized proof roots by hash, in whichever
// wire format the global version selects.
func collatedVirtualRoots(tb testing.TB, candidate *Candidate) map[cell.Hash]*cell.Cell {
	tb.Helper()

	roots, err := cell.FromBOCMultiRootWithOptions(candidate.CollatedData, cell.BOCParseOptions{AllowNonZeroLevelRoot: true})
	if err != nil {
		tb.Fatalf("decode collated data: %v", err)
	}
	var block tlb.Block
	if err = parseExact(&block, candidateBlock(tb, candidate)); err != nil {
		tb.Fatal(err)
	}
	data, err := verifyCollatedRoots(roots, block.BlockInfo.GenUtime)
	if err != nil {
		tb.Fatalf("verify collated roots: %v", err)
	}

	return data.virtualRoots
}

func collatedPreviousStateProof(tb testing.TB, candidate *Candidate, state *cell.Cell) *cell.Cell {
	tb.Helper()

	proven := collatedVirtualRoots(tb, candidate)[state.HashKeyAt(0)]
	if proven == nil {
		tb.Fatalf("collated data carries no proof of predecessor state %x", state.HashKeyAt(0))
	}

	return proven
}

// assertUpdateAppliesToCollatedProof is the validator's side of the collated
// previous-state proof: the candidate's update has to apply to the proof alone
// and give the candidate's state. For a compact update that holds exactly when
// every cell its bitmap opens is unpruned in the proof.
func assertUpdateAppliesToCollatedProof(tb testing.TB, candidate *Candidate, provenPrevious *cell.Cell) {
	tb.Helper()

	applied, err := cell.ApplyAnyMerkleUpdate(context.Background(), provenPrevious, candidate.StateUpdate)
	if err != nil {
		tb.Fatalf("apply the candidate's state update to its own collated previous-state proof: %v", err)
	}
	if applied.HashKeyAt(0) != candidate.State.HashKeyAt(0) {
		tb.Fatalf("update applied to the collated proof gives state %x, candidate state is %x",
			applied.HashKeyAt(0), candidate.State.HashKeyAt(0))
	}
}

// compactUpdateOpenedCells walks the old state the way applying the compact
// update does and returns the hashes of the cells whose bitmap bit is 1.
func compactUpdateOpenedCells(tb *testing.T, previous, update *cell.Cell) []cell.Hash {
	tb.Helper()

	// Read back from the update itself, independently of the generator's report.
	bitmap := refCompactOldBitmap(tb, update)

	var opened []cell.Hash
	seen := map[cell.Hash]bool{}
	pos := 0
	var walk func(current *cell.Cell)
	walk = func(current *cell.Cell) {
		hash := current.HashKey()
		if seen[hash] {
			return
		}
		seen[hash] = true
		if pos >= len(bitmap) {
			tb.Fatalf("old-state bitmap of %d bits ran out", len(bitmap))
		}
		bit := bitmap[pos]
		pos++
		if !bit {
			return
		}
		opened = append(opened, hash)
		for i := 0; i < int(current.RefsNum()); i++ {
			walk(current.MustPeekRef(i))
		}
	}
	walk(previous.WithoutTrace())

	return opened
}

// unprunedCells collects the level-zero hashes of every cell a virtualized
// proof carries in full.
func unprunedCells(tb testing.TB, provenRoot *cell.Cell) map[cell.Hash]bool {
	tb.Helper()

	carried := map[cell.Hash]bool{}
	var walk func(current *cell.Cell)
	walk = func(current *cell.Cell) {
		if current.GetType() == cell.PrunedCellType {
			return
		}
		hash := current.HashKeyAt(0)
		if carried[hash] {
			return
		}
		carried[hash] = true
		for i := 0; i < int(current.RefsNum()); i++ {
			walk(current.MustPeekRef(i))
		}
	}
	walk(provenRoot)

	return carried
}

func muOracle(tb testing.TB, args ...string) string {
	tb.Helper()

	out, err := exec.Command(os.Getenv(muOracleEnv), args...).CombinedOutput()
	if err != nil {
		tb.Fatalf("mu-oracle %s: %v\n%s", strings.Join(args, " "), err, out)
	}

	return strings.TrimSpace(string(out))
}

// assertReferenceAppliesToCollatedProof hands the update and the collated
// previous-state proof to the reference CompactMerkleUpdate::apply over
// MerkleProof::virtualize(proof), which throws on a bitmap-opened cell the
// proof left pruned.
//
// The collated wire format of recent versions shares one cell union between all
// its roots, so the oracle is given a plain MERKLE_PROOF of the predecessor
// that carries exactly the cells the collated proof carries.
func assertReferenceAppliesToCollatedProof(t *testing.T, candidate *Candidate, previous *cell.Cell, carried map[cell.Hash]bool) {
	t.Helper()

	if os.Getenv(muOracleEnv) == "" {
		t.Logf("%s is unset: the reference apply over the collated proof was not run", muOracleEnv)
		return
	}
	proof, err := previous.CreateHashUsageProof(func(hash cell.Hash) bool { return carried[hash] })
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	proofPath := filepath.Join(dir, "previous_state_proof.boc")
	updatePath := filepath.Join(dir, "update.boc")
	writeBOC(t, proofPath, proof)
	writeBOC(t, updatePath, candidate.StateUpdate)

	want := fmt.Sprintf("OK %x depth=%d", candidate.State.HashKeyAt(0), candidate.State.Depth())
	if got := muOracle(t, "mu-apply", "--from-proof", "--compact", proofPath, updatePath); got != want {
		t.Fatalf("reference apply over the collated previous-state proof: %q, want %q", got, want)
	}

	blockPath := filepath.Join(dir, "block.boc")
	if err = os.WriteFile(blockPath, candidate.BlockBOC, 0o644); err != nil {
		t.Fatal(err)
	}
	serialized := muOracle(t, "block-serialize", blockPath)
	for _, field := range []string{
		"mode=23",
		fmt.Sprintf("size=%d", len(candidate.BlockBOC)),
		fmt.Sprintf("file_hash=%x", candidate.ID.FileHash),
		fmt.Sprintf("root_hash=%x", candidate.ID.RootHash),
		"equals_input=1",
	} {
		if !strings.Contains(serialized, field) {
			t.Fatalf("reference block serialization %q lacks %q", serialized, field)
		}
	}
}

func TestCompactUpdateSourceCellsKeepCollatedProofApplicable(t *testing.T) {
	oldLeaf := cell.BeginCell().MustStoreUInt(0, 1).EndCell()
	newLeaf := cell.BeginCell().MustStoreUInt(1, 1).EndCell()
	kept := cell.BeginCell().MustStoreUInt(0xabcdef, 24).MustStoreRef(cell.BeginCell().MustStoreUInt(9, 8).EndCell()).EndCell()
	oldBranch := cell.BeginCell().MustStoreUInt(7, 3).MustStoreRef(oldLeaf).MustStoreRef(kept).EndCell()
	newBranch := cell.BeginCell().MustStoreUInt(7, 3).MustStoreRef(newLeaf).MustStoreRef(kept).EndCell()
	unchanged := cell.BeginCell().MustStoreUInt(5, 3).MustStoreRef(cell.BeginCell().MustStoreUInt(3, 8).EndCell()).EndCell()
	oldRoot := cell.BeginCell().MustStoreRef(oldBranch).MustStoreRef(unchanged).EndCell()
	newRoot := cell.BeginCell().MustStoreRef(newBranch).MustStoreRef(unchanged).EndCell()

	// The transition reads the root and the changed branch through the record,
	// which is what lets the generator prune onto their untouched children.
	usage := cell.NewReadSet(oldRoot)
	rootSlice, err := usage.Root().BeginParse()
	if err != nil {
		t.Fatal(err)
	}
	branch, err := rootSlice.LoadRefCell()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = branch.BeginParse(); err != nil {
		t.Fatal(err)
	}
	build, err := usage.CreateCompactMerkleUpdateApplied(newRoot, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(build.OldVisited) < 2 {
		t.Fatalf("generator opened %d predecessor cells, want the root and the changed branch", len(build.OldVisited))
	}

	// Semantic validation did not independently read the changed branch: the
	// collated estimator saw one unrelated cell. The update still opens the
	// root and the branch, so the proof has to keep both.
	estimator := newProofSizeEstimator(0)
	estimator.addLoadedCell(unchanged)
	loaded := estimator.loadedHashes()
	updateSource := compactUpdateSourceCells(build.OldVisited, loaded)
	for _, hash := range build.OldVisited {
		if !loaded.loaded(hash) && !updateSource.emitted(hash) {
			t.Fatalf("bitmap-opened cell %x is selected by neither set", hash)
		}
	}
	if updateSource.emitted(unchanged.HashKey()) {
		t.Fatal("a cell the estimator already selects was duplicated into the update source set")
	}

	proof, err := oldRoot.CreateHashUsageProof(func(hash cell.Hash) bool {
		return loaded.loaded(hash) || updateSource.emitted(hash)
	})
	if err != nil {
		t.Fatal(err)
	}
	provenOld, err := cell.UnwrapProofVirtualized(proof, oldRoot.Hash())
	if err != nil {
		t.Fatal(err)
	}
	applied, err := cell.ApplyCompactMerkleUpdate(context.Background(), provenOld, build.Update)
	if err != nil {
		t.Fatalf("apply compact update to full-collated predecessor proof: %v", err)
	}
	if applied.HashKeyAt(0) != newRoot.HashKey() {
		t.Fatalf("applied root = %x, want %x", applied.HashKeyAt(0), newRoot.HashKey())
	}

	// Without the union the proof is the one semantic reads alone select, and
	// the validator meets a pruned branch where the bitmap says to descend.
	narrow, err := oldRoot.CreateHashUsageProof(loaded.loaded)
	if err != nil {
		t.Fatal(err)
	}
	provenNarrow, err := cell.UnwrapProofVirtualized(narrow, oldRoot.Hash())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = cell.ApplyCompactMerkleUpdate(context.Background(), provenNarrow, build.Update); !errors.Is(err, cell.ErrMerkleUpdateSourcePruned) {
		t.Fatalf("apply over a proof without the bitmap-opened cells: %v, want %v", err, cell.ErrMerkleUpdateSourcePruned)
	}
}

func TestStateUpdateSizeErrorEscalatesTheBitmapCap(t *testing.T) {
	plain := errors.New("some other failure")
	if got := stateUpdateSizeError(plain, 1); got != plain {
		t.Fatalf("an unrelated error came back as %v", got)
	}

	tooBig := fmt.Errorf("wrapped: %w", &cell.CompactMerkleUpdateTooBigError{Bits: 3 * cell.CompactMerkleUpdateMaxOldBits})
	mapped := fmt.Errorf("create shard state update: %w", stateUpdateSizeError(tooBig, 900_000))
	var overflow sizeLimitError
	if !errors.As(mapped, &overflow) || !errors.Is(mapped, ErrSizeLimit) {
		t.Fatalf("over-cap bitmap is not a size-limit error: %v", mapped)
	}
	if overflow.produced != 3*cell.CompactMerkleUpdateMaxOldBits || overflow.limit != cell.CompactMerkleUpdateMaxOldBits ||
		overflow.estimate != 900_000 {
		t.Fatalf("size-limit error carries %+v", overflow)
	}

	// The attempt loop has to treat it like any other overflow: withdraw work
	// attempt by attempt, with a ceiling scaled by how far the bitmap overshot.
	var attempts []collationAttempt
	candidate, err := retryUnderSizeLimit(context.Background(), func(attempt collationAttempt) (*Candidate, error) {
		attempts = append(attempts, attempt)
		if attempt.index < 2 {
			return nil, mapped
		}
		return &Candidate{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if candidate.Stats.CollationAttempts != 3 || len(attempts) != 3 {
		t.Fatalf("collation took %d attempts (%d recorded), want 3", len(attempts), candidate.Stats.CollationAttempts)
	}
	if want := aimBelow(900_000, 3*cell.CompactMerkleUpdateMaxOldBits, cell.CompactMerkleUpdateMaxOldBits); attempts[1].cap != want || want == 0 {
		t.Fatalf("second attempt ceiling = %d, want %d", attempts[1].cap, want)
	}
	if attempts[2].cap >= attempts[1].cap || !attempts[2].skipExternals() {
		t.Fatalf("third attempt did not escalate: %+v after %+v", attempts[2], attempts[1])
	}
}

func TestCollateShardBlockFormatFollowsGlobalVersion(t *testing.T) {
	for _, version := range []uint32{classicBlockVersion, compactStateUpdateVersion} {
		t.Run(fmt.Sprintf("GV%d", version), func(t *testing.T) {
			req := fullCollatedMainnetRequest(t)
			req.Masterchain.Config.globalVersion = version
			candidate, err := testBuilder().BuildShard(context.Background(), req)
			if err != nil {
				t.Fatalf("collate: %v", err)
			}
			format := assertCandidateBlockFormat(t, candidate, version)

			// The update against the real predecessor, by the format's own apply.
			applied, err := cell.ApplyAnyMerkleUpdate(context.Background(), req.Previous.State.WithoutTrace(), candidate.StateUpdate)
			if err != nil {
				t.Fatalf("apply candidate update to the predecessor: %v", err)
			}
			if applied.HashKey() != candidate.State.HashKey() {
				t.Fatal("update applied to the predecessor does not give the candidate state")
			}
			if err = format.header.CheckOldRoot(req.Previous.State.WithoutTrace()); err != nil {
				t.Fatalf("update does not name the predecessor: %v", err)
			}

			proven := collatedPreviousStateProof(t, candidate, req.Previous.State)
			assertUpdateAppliesToCollatedProof(t, candidate, proven)
			if !format.header.Compact {
				return
			}

			opened := compactUpdateOpenedCells(t, req.Previous.State.WithoutTrace(), candidate.StateUpdate)
			carried := unprunedCells(t, proven)
			for _, hash := range opened {
				if !carried[hash] {
					t.Fatalf("bitmap-opened predecessor cell %x is pruned in the collated previous-state proof", hash)
				}
			}
			t.Logf("compact update opens %d predecessor cells, all %d carried by the collated proof of %d cells",
				len(opened), len(opened), len(carried))
			assertReferenceAppliesToCollatedProof(t, candidate, req.Previous.State.WithoutTrace(), carried)

			verification := shardVerificationRequest(req, candidate)
			verification.NeighborShardEndLT = req.NeighborShardEndLT
			verification.Semantics = NewSemanticVerifier(tvm.NewTVM())
			if err = verifyShardCandidateForTest(context.Background(), verification); err != nil {
				t.Fatalf("verify GV%d candidate: %v", version, err)
			}
		})
	}
}

// The first block of the new version proves a predecessor written in the old
// one, and every later block proves a compact predecessor: the collated block
// proof follows the previous block's own format.
func TestCollatedPreviousBlockProofFollowsThePreviousBlockFormat(t *testing.T) {
	for _, test := range []struct {
		name     string
		previous uint32
	}{
		{name: "classic predecessor", previous: classicBlockVersion},
		{name: "compact predecessor", previous: compactStateUpdateVersion},
	} {
		t.Run(test.name, func(t *testing.T) {
			req := emptyCandidateRequest(t)
			req.Masterchain.Config.globalVersion = test.previous
			req = advanceCandidateRequest(t, req)
			if req.Previous.ID.SeqNo == 0 || req.Previous.Block == nil {
				t.Fatal("fixture did not produce a predecessor block")
			}
			previousHeader, err := cell.UnpackMerkleUpdateHeader(mustBlockStateUpdate(t, req.Previous.Block))
			if err != nil {
				t.Fatal(err)
			}
			if previousHeader.Compact != (test.previous >= compactStateUpdateVersion) {
				t.Fatalf("predecessor block carries a compact update = %v", previousHeader.Compact)
			}

			req.Masterchain.Config.globalVersion = compactStateUpdateVersion
			req.Masterchain.Config.capabilities |= capFullCollatedData
			attachFullCollatedTestNeighbors(t, &req)
			candidate, err := testBuilder().BuildShard(context.Background(), req)
			if err != nil {
				t.Fatalf("collate over the %s: %v", test.name, err)
			}
			assertCandidateBlockFormat(t, candidate, compactStateUpdateVersion)

			blockProof := collatedVirtualRoots(t, candidate)[cell.Hash(req.Previous.ID.RootHash)]
			if blockProof == nil {
				t.Fatal("collated data carries no proof of the previous block")
			}
			stateHash, err := collatedBlockStateHash(blockProof)
			if err != nil {
				t.Fatalf("read the state hash from the collated previous-block proof: %v", err)
			}
			if stateHash != req.Previous.State.HashKey() {
				t.Fatalf("collated previous-block proof names state %x, want %x", stateHash, req.Previous.State.HashKey())
			}

			// The proof is the reference's minimal one: the block root, the update
			// cell and, for a compact update, its right MERKLE_PROOF child — whose
			// body and the bitmap stay pruned.
			update := blockProof.MustPeekRef(2)
			if got := update.MustPeekRef(1).GetType() == cell.PrunedCellType; got == previousHeader.Compact {
				t.Fatalf("update's second reference pruned = %v for a compact predecessor = %v", got, previousHeader.Compact)
			}
			// The first reference is never loaded. A proof still keeps a childless
			// cell whole, which is what a one-chunk bitmap is.
			if first := update.MustPeekRef(0); first.GetType() != cell.PrunedCellType && first.RefsNum() != 0 {
				t.Fatal("collated previous-block proof carries the old side of the predecessor's state update")
			}
			if previousHeader.Compact && update.MustPeekRef(1).MustPeekRef(0).GetType() != cell.PrunedCellType {
				t.Fatal("collated previous-block proof carries the body of the predecessor's state update")
			}

			verification := shardVerificationRequest(req, candidate)
			verification.NeighborShardEndLT = req.NeighborShardEndLT
			if err = verifyShardCandidateForTest(context.Background(), verification); err != nil {
				t.Fatalf("verify candidate over the %s: %v", test.name, err)
			}
		})
	}
}

// A compact header is plain data: the collated reader must not take a state
// hash from one whose right MERKLE_PROOF child the proof does not carry.
func TestCollatedBlockStateHashRejectsCompactUpdateWithoutItsProofChild(t *testing.T) {
	req := emptyCandidateRequest(t)
	req.Masterchain.Config.globalVersion = compactStateUpdateVersion
	candidate, err := testBuilder().BuildShard(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	blockRoot := candidateBlock(t, candidate)

	usage := cell.NewReadSet(blockRoot)
	root, err := usage.Root().BeginParse()
	if err != nil {
		t.Fatal(err)
	}
	update, err := root.PeekRefCellAt(2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = update.BeginParse(); err != nil {
		t.Fatal(err)
	}
	proof, err := usage.Proof()
	if err != nil {
		t.Fatal(err)
	}
	virtual, err := cell.UnwrapProofVirtualized(proof, blockRoot.Hash())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = collatedBlockStateHash(virtual); !errors.Is(err, cell.ErrMerkleUpdateInvalid) {
		t.Fatalf("state hash read from a compact update without its proof child: %v", err)
	}

	full, err := cell.UnwrapProofVirtualized(mustMerkleProof(t, blockRoot), blockRoot.Hash())
	if err != nil {
		t.Fatal(err)
	}
	stateHash, err := collatedBlockStateHash(full)
	if err != nil {
		t.Fatal(err)
	}
	if stateHash != candidate.State.HashKey() {
		t.Fatalf("state hash %x, want %x", stateHash, candidate.State.HashKey())
	}
}

func mustMerkleProof(tb testing.TB, root *cell.Cell) *cell.Cell {
	tb.Helper()

	proof, err := cell.CreateMerkleProof(root)
	if err != nil {
		tb.Fatal(err)
	}

	return proof
}

func mustBlockStateUpdate(tb testing.TB, blockRoot *cell.Cell) *cell.Cell {
	tb.Helper()

	var block tlb.Block
	if err := parseExact(&block, blockRoot.WithoutTrace()); err != nil {
		tb.Fatal(err)
	}

	return block.StateUpdate
}

func TestCollateMasterBlockFormatFollowsGlobalVersion(t *testing.T) {
	for _, version := range []uint32{classicBlockVersion, compactStateUpdateVersion} {
		t.Run(fmt.Sprintf("GV%d", version), func(t *testing.T) {
			fixture := newMasterBuildFixture(t, false)
			req := fixture.request
			req.Config.globalVersion = version
			req.ShardTops = nil
			req.GlobalBalance = &masterBalanceTestCalculator{}
			candidate, err := testBuilder().BuildMaster(context.Background(), req)
			if err != nil {
				t.Fatalf("collate masterchain block: %v", err)
			}
			format := assertCandidateBlockFormat(t, candidate, version)
			if err = format.header.CheckOldRoot(req.Previous.State.WithoutTrace()); err != nil {
				t.Fatalf("update does not name the previous masterchain state: %v", err)
			}
			applied, err := cell.ApplyAnyMerkleUpdate(context.Background(), req.Previous.State.WithoutTrace(), candidate.StateUpdate)
			if err != nil {
				t.Fatalf("apply masterchain update: %v", err)
			}
			if applied.HashKey() != candidate.State.HashKey() {
				t.Fatal("masterchain update does not give the candidate state")
			}

			verification := MasterVerificationRequest{
				Previous:      req.Previous,
				Config:        req.Config,
				Groups:        req.Groups,
				GlobalBalance: req.GlobalBalance,
				Semantics:     NewSemanticVerifier(tvm.NewTVM()),
				Candidate:     candidate,
			}
			if err = verifyMasterCandidateForTest(context.Background(), verification); err != nil {
				t.Fatalf("verify GV%d masterchain candidate: %v", version, err)
			}
		})
	}
}

// The format of a masterchain block follows the configuration of the previous
// masterchain state. The key block that raises the global version to 19 is
// therefore itself still written the old way, and carries the new version only
// in the configuration it installs.
func TestMasterKeyBlockThatRaisesTheVersionKeepsTheOldFormat(t *testing.T) {
	base := loadMainnetConfig(t).execution.Root()
	capabilities := loadMainnetConfig(t).capabilities
	versionParam := func(version uint32) *cell.Cell {
		parameter, err := tlb.ToCell(&tlb.GlobalVersion{Version: version, Capabilities: capabilities})
		if err != nil {
			t.Fatal(err)
		}
		return parameter
	}
	current := masterBuildConfigWithParam(t, base, int64(tlb.ConfigParamGlobalVersion), versionParam(classicBlockVersion))
	raised := masterBuildConfigWithParam(t, base, int64(tlb.ConfigParamGlobalVersion), versionParam(compactStateUpdateVersion))

	fixture := newMasterBuildFixtureWith(t, masterBuildFixtureOptions{
		configRoot:        current,
		accountConfigRoot: raised,
	})
	req := fixture.request
	req.ShardTops = nil
	req.GlobalBalance = &masterBalanceTestCalculator{}
	if req.Config.globalVersion != classicBlockVersion {
		t.Fatalf("fixture configuration is at version %d", req.Config.globalVersion)
	}
	candidate, err := testBuilder().BuildMaster(context.Background(), req)
	if err != nil {
		t.Fatalf("collate the key block: %v", err)
	}

	format := assertCandidateBlockFormat(t, candidate, classicBlockVersion)
	if format.block.Extra == nil || format.block.Extra.Custom == nil || !format.block.Extra.Custom.KeyBlock {
		t.Fatal("the block that installs a new configuration is not a key block")
	}
	var state tlb.ShardStateUnsplit
	if err = parseExact(&state, candidate.State); err != nil {
		t.Fatal(err)
	}
	var extra tlb.McStateExtra
	if err = parseExact(&extra, state.McStateExtra); err != nil {
		t.Fatal(err)
	}
	installed, err := (tlb.BlockchainConfig{Root: extra.ConfigParams.Config.Params.AsCell()}).GetGlobalVersion()
	if err != nil {
		t.Fatal(err)
	}
	if installed.Version != compactStateUpdateVersion {
		t.Fatalf("the key block installs global version %d, want %d", installed.Version, compactStateUpdateVersion)
	}
}
