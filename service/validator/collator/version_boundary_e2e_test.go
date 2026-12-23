package collator

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm"
	"github.com/xssnick/tonutils-go/tvm/cell"

	"github.com/xssnick/gton/service/blockproof"
	"github.com/xssnick/gton/service/storage"
	"github.com/xssnick/gton/service/validator/groups"
)

// versionBoundaryFixtureDir is where the masterchain chain of
// TestVersionBoundaryMasterChain is kept for the packages that cannot collate:
// the sync family in package service replays exactly these bytes.
const versionBoundaryFixtureDir = "../../testdata/version_boundary_chain"

// versionBoundaryFixtureUpdateEnv rewrites the stored chain from the collator
// instead of comparing against it.
const versionBoundaryFixtureUpdateEnv = "GTON_UPDATE_VERSION_BOUNDARY_FIXTURE"

// syncCellDB stands for the cell database of a node that follows the chain
// without validating it: records by hash, every lookup counted, cells handed
// back as lazy placeholders whose children come through it again.
type syncCellDB struct {
	records map[cell.Hash][]byte
	loads   int
	failing map[cell.Hash]bool
}

var errSyncCellDBRead = errors.New("cell database read failed")

func newSyncCellDB(tb testing.TB, roots ...*cell.Cell) *syncCellDB {
	tb.Helper()

	db := &syncCellDB{records: map[cell.Hash][]byte{}}
	for _, root := range roots {
		records, err := storage.PrepareReachableStateCells(root.WithoutTrace())
		if err != nil {
			tb.Fatal(err)
		}
		db.put(tb, records)
	}

	return db
}

func (db *syncCellDB) put(tb testing.TB, records storage.StateCellRecords) {
	tb.Helper()

	if err := records.ForEach(func(record storage.EncodedCellRecord) error {
		db.records[record.Hash] = record.Data
		return nil
	}); err != nil {
		tb.Fatal(err)
	}
}

func (db *syncCellDB) load(hash cell.Hash) (*cell.Cell, error) {
	if db.failing[hash] {
		return nil, errSyncCellDBRead
	}
	encoded, ok := db.records[hash]
	if !ok {
		return nil, cell.ErrLazyRefNotFound
	}
	db.loads++

	return storage.DecodeLazyCellRecordTrusted(hash[:], encoded, db.load)
}

func (db *syncCellDB) lazyRoot(tb testing.TB, hash cell.Hash) *cell.Cell {
	tb.Helper()

	root, err := db.load(hash)
	if err != nil {
		tb.Fatalf("load state root %x: %v", hash, err)
	}

	return root
}

// syncApplyBlock takes a block the way the sync family does (live sync,
// catch-up, archive import, stored replay): from its bytes alone, never from
// the global version. The identity comes from the bytes as stored, the state
// hash from the update header, the previous root is checked by hash and depth,
// and the new cells are the records of the update's right side. No cell of the
// previous state is read. The result is the new state over the cell database,
// which is then resolved to the last cell against the collator's own state.
func syncApplyBlock(tb testing.TB, db *syncCellDB, from *cell.Cell, candidate *Candidate) *cell.Cell {
	tb.Helper()

	if sum := sha256.Sum256(candidate.BlockBOC); !bytes.Equal(sum[:], candidate.ID.FileHash) {
		tb.Fatalf("stored bytes of %s do not hash to its file hash", storage.FormatBlockRef(candidate.ID))
	}
	root, err := cell.FromBOC(candidate.BlockBOC)
	if err != nil {
		tb.Fatalf("parse stored block: %v", err)
	}
	fileHash, err := cell.ComputeFileHash(root)
	if err != nil {
		tb.Fatal(err)
	}
	if !bytes.Equal(fileHash[:], candidate.ID.FileHash) {
		tb.Fatal("the block root does not reserialize to its stored bytes")
	}
	block, err := storage.ParseVerifiedBlockCell(candidate.ID, root)
	if err != nil {
		tb.Fatalf("parse verified block: %v", err)
	}
	meta, err := storage.BuildBlockMetaFromParsedBlock(candidate.ID, block)
	if err != nil {
		tb.Fatalf("block meta: %v", err)
	}
	wantState := candidate.State.HashKeyAt(0)
	if !bytes.Equal(meta.StateRootHash, wantState[:]) {
		tb.Fatalf("block meta names state %x, the collator built %x", meta.StateRootHash, wantState)
	}

	header, err := cell.UnpackMerkleUpdateHeader(block.StateUpdate)
	if err != nil {
		tb.Fatalf("state update header: %v", err)
	}
	before := db.loads
	if err = header.CheckOldRoot(from); err != nil {
		tb.Fatalf("the update does not name the previous state: %v", err)
	}
	records, err := storage.PrepareStateUpdateCells(block.StateUpdate)
	if err != nil {
		tb.Fatalf("prepare state update cells: %v", err)
	}
	newRoot, err := cell.MerkleUpdateNewRoot(block.StateUpdate)
	if err != nil {
		tb.Fatal(err)
	}
	if newRoot.Virtualize(0).HashKeyAt(0) != wantState {
		tb.Fatal("the carried new root is not the collator's state")
	}
	if db.loads != before {
		tb.Fatalf("the sync apply read %d cells of the previous state", db.loads-before)
	}
	db.put(tb, records)

	next := db.lazyRoot(tb, wantState)
	assertLazyStateEquals(tb, next, candidate.State.WithoutTrace())

	return next
}

// assertLazyStateEquals resolves got to its last cell and compares it with
// want cell by cell: a record the update should have brought and did not is a
// load error here.
func assertLazyStateEquals(tb testing.TB, got, want *cell.Cell) {
	tb.Helper()

	seen := map[cell.Hash]bool{}
	type pair struct{ got, want *cell.Cell }
	stack := []pair{{got, want}}
	for len(stack) > 0 {
		current := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		// A lazy placeholder knows its hash only; parsing materializes it.
		gotSlice, err := current.got.BeginParse()
		if err != nil {
			tb.Fatalf("materialize cell %x: %v", current.want.HashKey(), err)
		}
		current.got = gotSlice.BaseCell()
		hash := current.want.HashKey()
		if current.got.HashKey() != hash {
			tb.Fatalf("resolved cell %x, want %x", current.got.HashKey(), hash)
		}
		if seen[hash] {
			continue
		}
		seen[hash] = true
		if current.got.BitsSize() != current.want.BitsSize() || current.got.RefsNum() != current.want.RefsNum() ||
			current.got.GetType() != current.want.GetType() {
			tb.Fatalf("resolved cell %x has another shape", hash)
		}
		for i := 0; i < int(current.want.RefsNum()); i++ {
			child, err := current.got.PeekRef(i)
			if err != nil {
				tb.Fatalf("resolve child %d of %x: %v", i, hash, err)
			}
			stack = append(stack, pair{child, current.want.MustPeekRef(i)})
		}
	}
}

// assertBothFamiliesApply takes one block through the two ways the node ever
// turns a previous state into the next one, with the previous state held by
// the cell database: the validator family applies the update for real, the
// sync family takes the header and the right side's records. previous is one
// state, or the two halves of a merge, whose update is rooted at the synthetic
// split_state cell over both.
func assertBothFamiliesApply(tb testing.TB, candidate *Candidate, previous ...*cell.Cell) {
	tb.Helper()

	db := newSyncCellDB(tb, previous...)
	from := db.lazyRoot(tb, previous[0].HashKeyAt(0))
	if len(previous) == 2 {
		merged, err := MergedPredecessorStates(from, db.lazyRoot(tb, previous[1].HashKeyAt(0)))
		if err != nil {
			tb.Fatalf("synthetic merged root over stored halves: %v", err)
		}
		from = merged
	}

	prepared, err := PrepareStateUpdate(candidate.StateUpdate, false)
	if err != nil {
		tb.Fatalf("prepare the state update: %v", err)
	}
	applied, err := prepared.ApplyTo(context.Background(), from)
	if err != nil {
		tb.Fatalf("apply the update to the stored previous state: %v", err)
	}
	if applied.HashKeyAt(0) != candidate.State.HashKeyAt(0) {
		tb.Fatal("the applied state differs from the collator's")
	}
	assertLazyStateEquals(tb, applied, candidate.State.WithoutTrace())

	syncApplyBlock(tb, db, from, candidate)
}

// assertBlockProofsOfState serves the three block-side proofs of one block and
// reads them the way a client does: the header proof (getBlockHeader with the
// state update bit), the state-root proof that fronts every liteserver state
// proof, and a state proof chained to it. The state hash a client learns is
// the update header's, in whichever format the block carries.
func assertBlockProofsOfState(tb testing.TB, candidate *Candidate, db *syncCellDB) {
	tb.Helper()

	blockRoot, err := cell.FromBOCWithOptions(candidate.BlockBOC, cell.BOCParseOptions{})
	if err != nil {
		tb.Fatal(err)
	}
	wantState := candidate.State.HashKeyAt(0)

	readStateHash := func(name string, proof *cell.Cell) {
		tb.Helper()

		// What leaves the node is the BoC; the client parses it again.
		wire, wireErr := cell.FromBOC(proof.ToBOCWithOptions(cell.BOCSerializeOptions{}))
		if wireErr != nil {
			tb.Fatalf("%s: parse served proof: %v", name, wireErr)
		}
		body, bodyErr := cell.UnwrapProof(wire, candidate.ID.RootHash)
		if bodyErr != nil {
			tb.Fatalf("%s: check proof against the block root hash: %v", name, bodyErr)
		}
		var proven tlb.Block
		if bodyErr = tlb.LoadFromCellAsProof(&proven, body.MustBeginParse()); bodyErr != nil {
			tb.Fatalf("%s: parse proven block: %v", name, bodyErr)
		}
		header, headerErr := cell.UnpackMerkleUpdateHeader(proven.StateUpdate.Virtualize(0))
		if headerErr != nil {
			tb.Fatalf("%s: read the state update header: %v", name, headerErr)
		}
		if header.NewHash != wantState {
			tb.Fatalf("%s: proof names state %x, want %x", name, header.NewHash, wantState)
		}
	}

	headerProof, err := blockproof.BlockHeaderProof(blockRoot, candidate.ID, 1)
	if err != nil {
		tb.Fatalf("header proof: %v", err)
	}
	readStateHash("header proof", headerProof)

	stateRootProof, err := blockproof.BlockStateRootProof(blockRoot)
	if err != nil {
		tb.Fatalf("state-root proof: %v", err)
	}
	readStateHash("state-root proof", stateRootProof)

	// The second half of a liteserver state proof: a Merkle proof of the state
	// itself (here of its header cell alone), built over the cell database and
	// accepted only under the hash the block proof gave.
	state := db.lazyRoot(tb, wantState)
	stateProof, err := state.CreateHashUsageProof(func(hash cell.Hash) bool { return hash == wantState })
	if err != nil {
		tb.Fatalf("state proof: %v", err)
	}
	wire, err := cell.FromBOC(stateProof.ToBOCWithOptions(cell.BOCSerializeOptions{}))
	if err != nil {
		tb.Fatal(err)
	}
	if _, err = cell.UnwrapProof(wire, wantState[:]); err != nil {
		tb.Fatalf("the state proof is not rooted at the state the block proof names: %v", err)
	}
}

// nextMasterRequest is the request for the block after candidate, derived from
// the state candidate produced and nothing else: the configuration, the
// validator groups and with them the block format all come from that state.
func nextMasterRequest(tb testing.TB, tracker *groups.Tracker, previous MasterRequest, candidate *Candidate) MasterRequest {
	tb.Helper()

	var state tlb.ShardStateUnsplit
	if err := parseExact(&state, candidate.State.WithoutTrace()); err != nil {
		tb.Fatal(err)
	}
	var extra tlb.McStateExtra
	if err := parseExact(&extra, state.McStateExtra); err != nil {
		tb.Fatal(err)
	}
	tracked, err := tracker.Apply(groups.ApplyInput{
		Block: candidate.ID,
		Root:  candidate.State.WithoutTrace(),
		AsOf:  time.Unix(int64(state.GenUTime), 0),
	})
	if err != nil {
		tb.Fatalf("derive validator groups of %s: %v", storage.FormatBlockRef(candidate.ID), err)
	}

	queueSize := candidate.Stats.OutQueueSize
	next := previous
	next.Previous = PreviousBlock{
		ID:           candidate.ID,
		Block:        candidateBlock(tb, candidate),
		State:        candidate.State.WithoutTrace(),
		OutQueueSize: &queueSize,
	}
	next.Config = masterBuildPrepareConfig(tb, extra.ConfigParams.Config.Params.AsCell())
	next.Groups = tracked.Snapshot
	next.Header.GenUtime = previous.Header.GenUtime + 1
	next.Header.GenUtimeMS = uint64(next.Header.GenUtime) * 1000
	next.ShardTops = nil
	next.GlobalBalance = &masterBalanceTestCalculator{}

	return next
}

type versionBoundaryBlock struct {
	name      string
	version   uint32
	request   MasterRequest
	candidate *Candidate
}

// versionBoundaryMasterChain collates three consecutive masterchain blocks
// across the switch of the global version from 18 to 19:
//
//	key    the block that installs version 19. Its reference state is still at
//	       18, so it is itself written the old way (MERKLE_UPDATE, mode 31).
//	first  the first block of version 19: compact update and mode 23, over a
//	       predecessor written the old way.
//	second the next one: compact over compact.
func versionBoundaryMasterChain(tb testing.TB) (genesis *cell.Cell, chain []versionBoundaryBlock) {
	tb.Helper()

	base := loadMainnetConfig(tb).execution.Root()
	capabilities := loadMainnetConfig(tb).capabilities
	versionParam := func(version uint32) *cell.Cell {
		parameter, err := tlb.ToCell(&tlb.GlobalVersion{Version: version, Capabilities: capabilities})
		if err != nil {
			tb.Fatal(err)
		}
		return parameter
	}
	current := masterBuildConfigWithParam(tb, base, int64(tlb.ConfigParamGlobalVersion), versionParam(classicBlockVersion))
	raised := masterBuildConfigWithParam(tb, base, int64(tlb.ConfigParamGlobalVersion), versionParam(compactStateUpdateVersion))

	fixture := newMasterBuildFixtureWith(tb, masterBuildFixtureOptions{
		configRoot:        current,
		accountConfigRoot: raised,
	})
	req := fixture.request
	req.ShardTops = nil
	req.GlobalBalance = &masterBalanceTestCalculator{}
	genesis = req.Previous.State.WithoutTrace()

	// One tracker follows the whole chain, as the node's does: a session is
	// carried from the state that opened it.
	tracker, err := groups.NewTracker(groups.TrackerOptions{})
	if err != nil {
		tb.Fatal(err)
	}
	if _, err = tracker.Apply(groups.ApplyInput{
		Block: req.Previous.ID,
		Root:  genesis,
		AsOf:  time.Unix(int64(req.Header.GenUtime-1), 0),
	}); err != nil {
		tb.Fatal(err)
	}

	for _, step := range []struct {
		name    string
		version uint32
	}{
		{"key", classicBlockVersion},
		{"first", compactStateUpdateVersion},
		{"second", compactStateUpdateVersion},
	} {
		if req.Config.globalVersion != step.version {
			tb.Fatalf("%s block: reference configuration is at version %d, want %d",
				step.name, req.Config.globalVersion, step.version)
		}
		candidate, err := testBuilder().BuildMaster(context.Background(), req)
		if err != nil {
			tb.Fatalf("collate the %s block: %v", step.name, err)
		}
		chain = append(chain, versionBoundaryBlock{name: step.name, version: step.version, request: req, candidate: candidate})
		req = nextMasterRequest(tb, tracker, req, candidate)
	}

	return genesis, chain
}

// A masterchain chain across the switch of the global version, taken through
// every family of the node:
//
//	collation        the format follows the reference state's version;
//	validation       the candidate check accepts each block in its own form;
//	chain state      the validator family really applies the update to the
//	                 previous state held lazily over the cell database;
//	sync             the sync family takes the same bytes with no version at
//	                 hand and without reading the previous state, and ends in
//	                 the collator's state, cell for cell;
//	proofs           header proof, state-root proof and a chained state proof
//	                 name that state for both formats;
//	stored replay    a second node replays the stored bytes from the stored
//	                 zero state alone.
func TestVersionBoundaryMasterChain(t *testing.T) {
	genesis, chain := versionBoundaryMasterChain(t)

	db := newSyncCellDB(t, genesis)
	previous := db.lazyRoot(t, genesis.HashKey())
	for _, block := range chain {
		candidate := block.candidate
		format := assertCandidateBlockFormat(t, candidate, block.version)
		if block.name == "key" {
			if format.block.Extra == nil || format.block.Extra.Custom == nil || !format.block.Extra.Custom.KeyBlock {
				t.Fatal("the block that installs the new version is not a key block")
			}
		}

		verification := MasterVerificationRequest{
			Previous:      block.request.Previous,
			Config:        block.request.Config,
			Groups:        block.request.Groups,
			GlobalBalance: block.request.GlobalBalance,
			Semantics:     NewSemanticVerifier(tvm.NewTVM()),
			Candidate:     candidate,
		}
		if err := verifyMasterCandidateForTest(context.Background(), verification); err != nil {
			t.Fatalf("validate the %s block: %v", block.name, err)
		}

		// Validator family: the real apply against the concrete previous root
		// held by the cell database.
		prepared, err := PrepareStateUpdate(candidate.StateUpdate, false)
		if err != nil {
			t.Fatalf("%s block: prepare the state update: %v", block.name, err)
		}
		applied, err := prepared.ApplyTo(context.Background(), previous)
		if err != nil {
			t.Fatalf("%s block: apply the update to the stored previous state: %v", block.name, err)
		}
		if applied.HashKeyAt(0) != candidate.State.HashKeyAt(0) {
			t.Fatalf("%s block: the applied state differs from the collator's", block.name)
		}

		previous = syncApplyBlock(t, db, previous, candidate)
		assertBlockProofsOfState(t, candidate, db)
	}

	// Restart: nothing but the zero state and the stored block bytes.
	replay := newSyncCellDB(t, genesis)
	replayed := replay.lazyRoot(t, genesis.HashKey())
	for _, block := range chain {
		replayed = syncApplyBlock(t, replay, replayed, block.candidate)
	}
	if replayed.HashKey() != chain[len(chain)-1].candidate.State.HashKeyAt(0) {
		t.Fatal("the replayed chain ends in another state")
	}

	assertVersionBoundaryFixture(t, genesis, chain)
}

// The version rule belongs to candidate validation alone. A block in the form
// of the other version is refused there in both directions, and the very same
// bytes are taken by the sync family, which looks only at the block itself —
// as the reference node's own sync does.
func TestVersionBoundaryRuleIsValidationOnly(t *testing.T) {
	genesis, chain := versionBoundaryMasterChain(t)

	db := newSyncCellDB(t, genesis)
	previous := db.lazyRoot(t, genesis.HashKey())
	for _, block := range chain {
		other := *block.request.Config
		if block.version >= compactStateUpdateVersion {
			other.globalVersion = classicBlockVersion
		} else {
			other.globalVersion = compactStateUpdateVersion
		}
		err := verifyMasterCandidateForTest(context.Background(), MasterVerificationRequest{
			Previous:      block.request.Previous,
			Config:        &other,
			Groups:        block.request.Groups,
			GlobalBalance: block.request.GlobalBalance,
			Semantics:     NewSemanticVerifier(tvm.NewTVM()),
			Candidate:     block.candidate,
		})
		if !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("%s block (version %d form) judged at version %d = %v, want a rejection",
				block.name, block.version, other.globalVersion, err)
		}

		previous = syncApplyBlock(t, db, previous, block.candidate)
	}
}

type versionBoundaryManifestBlock struct {
	Name      string `json:"name"`
	File      string `json:"file"`
	SeqNo     uint32 `json:"seqno"`
	RootHash  string `json:"root_hash"`
	FileHash  string `json:"file_hash"`
	StateHash string `json:"state_hash"`
	Compact   bool   `json:"compact"`
	Mode23    bool   `json:"mode_23"`
	KeyBlock  bool   `json:"key_block"`
}

type versionBoundaryManifest struct {
	ZeroState     string                         `json:"zero_state"`
	ZeroStateHash string                         `json:"zero_state_hash"`
	Blocks        []versionBoundaryManifestBlock `json:"blocks"`
}

// assertVersionBoundaryFixture keeps the stored copy of the chain equal to
// what the collator produces today, so the packages that replay it never test
// stale bytes.
func assertVersionBoundaryFixture(t *testing.T, genesis *cell.Cell, chain []versionBoundaryBlock) {
	t.Helper()

	files := map[string][]byte{
		"zero_state.boc": genesis.ToBOCWithOptions(cell.BOCSerializeOptions{WithCRC32C: true}),
	}
	manifest := versionBoundaryManifest{
		ZeroState:     "zero_state.boc",
		ZeroStateHash: hex.EncodeToString(genesis.Hash()),
	}
	for _, block := range chain {
		format := parseCandidateBlockFormat(t, block.candidate)
		file := fmt.Sprintf("block_%s.boc", block.name)
		files[file] = block.candidate.BlockBOC
		manifest.Blocks = append(manifest.Blocks, versionBoundaryManifestBlock{
			Name:      block.name,
			File:      file,
			SeqNo:     block.candidate.ID.SeqNo,
			RootHash:  hex.EncodeToString(block.candidate.ID.RootHash),
			FileHash:  hex.EncodeToString(block.candidate.ID.FileHash),
			StateHash: hex.EncodeToString(block.candidate.State.Hash(0)),
			Compact:   format.header.Compact,
			Mode23:    format.block.BlockInfo.Flags&blockInfoFlagNoIntHashes != 0,
			KeyBlock:  format.block.BlockInfo.KeyBlock,
		})
	}
	encoded, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	files["manifest.json"] = append(encoded, '\n')

	if os.Getenv(versionBoundaryFixtureUpdateEnv) != "" {
		if err = os.MkdirAll(versionBoundaryFixtureDir, 0o755); err != nil {
			t.Fatal(err)
		}
		for name, data := range files {
			if err = os.WriteFile(filepath.Join(versionBoundaryFixtureDir, name), data, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		return
	}
	for name, data := range files {
		stored, readErr := os.ReadFile(filepath.Join(versionBoundaryFixtureDir, name))
		if readErr != nil {
			t.Fatalf("stored version-boundary chain: %v (set %s=1 to write it)", readErr, versionBoundaryFixtureUpdateEnv)
		}
		if !bytes.Equal(stored, data) {
			t.Fatalf("stored %s differs from what the collator produces (set %s=1 to rewrite it)",
				name, versionBoundaryFixtureUpdateEnv)
		}
	}
}

// One shard chain whose reference masterchain state crosses the switch: the
// first two blocks refer to a version-18 state and are written the old way,
// the next two refer to the state after the switch. Under one masterchain block the
// two forms stand side by side, and the first compact block proves a
// predecessor in the old form. Every block is validated (from the second one
// on, over a narrowed previous state and its own collated data), applied by
// both families over the cell database, and proven.
func TestVersionBoundaryShardChainMixesFormats(t *testing.T) {
	req := emptyCandidateRequest(t)
	account := predecessorAddress(0x11)
	req.Previous.State = stateWithAccounts(
		t,
		req.Previous.State,
		activeContracts(t, req.Header.GenUtime,
			activeContract{address: account, code: externalAcceptCode(t), balance: 11_000_000_000},
		),
	)

	db := newSyncCellDB(t, req.Previous.State)
	previous := db.lazyRoot(t, req.Previous.State.HashKeyAt(0))
	for i, version := range []uint32{
		classicBlockVersion, classicBlockVersion, compactStateUpdateVersion, compactStateUpdateVersion,
	} {
		req.Masterchain.Config.globalVersion = version
		// Full collated data proves the previous block, which the fixture's
		// first block does not have.
		fullCollated := i > 0
		if fullCollated {
			req.Masterchain.Config.capabilities |= capFullCollatedData
			attachFullCollatedTestNeighbors(t, &req)
		}
		external, err := tlb.ToCell(&tlb.ExternalMessage{
			DstAddr: account,
			Body:    cell.BeginCell().MustStoreUInt(uint64(0x1000+i), 16).EndCell(),
		})
		if err != nil {
			t.Fatal(err)
		}
		req.Externals = []ExternalInput{externalInput(t, external)}

		candidate, err := testBuilder().BuildShard(context.Background(), req)
		if err != nil {
			t.Fatalf("collate block %d at version %d: %v", i, version, err)
		}
		if candidate.Stats.Transactions != 1 {
			t.Fatalf("block %d carries %d transactions, want 1", i, candidate.Stats.Transactions)
		}
		assertCandidateBlockFormat(t, candidate, version)

		verification := shardVerificationRequest(req, candidate)
		verification.NeighborShardEndLT = req.NeighborShardEndLT
		verification.Semantics = NewSemanticVerifier(tvm.NewTVM())
		if fullCollated {
			verification.Previous.State = narrowedStateRoot(t, req.Previous.State)
			verification.Neighbors = collatedNeighborQueues(t, req, candidate)
		}
		if err = verifyShardCandidateForTest(context.Background(), verification); err != nil {
			t.Fatalf("validate block %d (version %d): %v", i, version, err)
		}

		prepared, err := PrepareStateUpdate(candidate.StateUpdate, false)
		if err != nil {
			t.Fatal(err)
		}
		applied, err := prepared.ApplyTo(context.Background(), previous)
		if err != nil {
			t.Fatalf("block %d: apply the update to the stored previous state: %v", i, err)
		}
		if applied.HashKeyAt(0) != candidate.State.HashKeyAt(0) {
			t.Fatalf("block %d: the applied state differs from the collator's", i)
		}
		previous = syncApplyBlock(t, db, previous, candidate)
		assertBlockProofsOfState(t, candidate, db)

		blockRoot := candidateBlock(t, candidate)
		queueSize := candidate.Stats.OutQueueSize
		req.Previous = PreviousBlock{ID: candidate.ID, Block: blockRoot, State: candidate.State, OutQueueSize: &queueSize}
		req.Header.GenUtime++
		req.Header.GenUtimeMS = uint64(req.Header.GenUtime) * 1_000
	}
}

// The reference implementation reads what gton collates at version 19. For a
// shard block (the mainnet fixture with full collated data) and masterchain
// blocks (the typical bench profile and the first block after the switch), the
// oracle built from the reference sources must:
//
//	block-serialize  reproduce the candidate's bytes and file hash in mode 23;
//	mu-header        accept the update header with gton's hashes and depths;
//	mu-apply         apply the update to the previous state and get gton's
//	                 new state hash and depth;
//	mu-apply --from-proof (shard) apply it over the collated previous-state
//	                 proof alone.
//
// Opt-in: runs only when GTON_MU_ORACLE names the mu-oracle binary.
func TestReferenceAcceptsCollatedVersionNineteenBlocks(t *testing.T) {
	if os.Getenv(muOracleEnv) == "" {
		t.Skipf("%s is unset", muOracleEnv)
	}

	type oracleCase struct {
		name      string
		previous  *cell.Cell
		candidate *Candidate
		collated  bool
	}
	var cases []oracleCase

	shard := fullCollatedMainnetRequest(t)
	shard.Masterchain.Config.globalVersion = compactStateUpdateVersion
	shardCandidate, err := testBuilder().BuildShard(context.Background(), shard)
	if err != nil {
		t.Fatalf("collate the shard block: %v", err)
	}
	cases = append(cases, oracleCase{"shard mainnet", shard.Previous.State, shardCandidate, true})

	for _, profile := range benchMasterProfiles {
		master := benchMasterBlockFormatRequest(t, profile, compactStateUpdateVersion)
		masterCandidate, buildErr := testBuilder().BuildMaster(context.Background(), master)
		if buildErr != nil {
			t.Fatalf("collate the %s masterchain block: %v", profile.name, buildErr)
		}
		cases = append(cases, oracleCase{"master " + profile.name, master.Previous.State, masterCandidate, false})
	}

	_, chain := versionBoundaryMasterChain(t)
	for _, block := range chain[1:] {
		cases = append(cases, oracleCase{"master after the switch, " + block.name, block.request.Previous.State, block.candidate, false})
	}

	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			candidate := test.candidate
			assertCandidateBlockFormat(t, candidate, compactStateUpdateVersion)
			previous := test.previous.WithoutTrace()

			dir := t.TempDir()
			blockPath := filepath.Join(dir, "block.boc")
			reserialized := filepath.Join(dir, "block.reference.boc")
			previousPath := filepath.Join(dir, "previous_state.boc")
			updatePath := filepath.Join(dir, "update.boc")
			if err := os.WriteFile(blockPath, candidate.BlockBOC, 0o644); err != nil {
				t.Fatal(err)
			}
			writeBOC(t, previousPath, previous)
			writeBOC(t, updatePath, candidate.StateUpdate)

			serialized := muOracle(t, "block-serialize", "--out="+reserialized, blockPath)
			for _, field := range []string{
				"OK mode=23",
				fmt.Sprintf("size=%d", len(candidate.BlockBOC)),
				fmt.Sprintf("file_hash=%x", candidate.ID.FileHash),
				fmt.Sprintf("root_hash=%x", candidate.ID.RootHash),
				"equals_input=1",
			} {
				if !bytes.Contains([]byte(serialized), []byte(field)) {
					t.Fatalf("reference block serialization %q lacks %q", serialized, field)
				}
			}
			referenceBytes, err := os.ReadFile(reserialized)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(referenceBytes, candidate.BlockBOC) {
				t.Fatal("the reference serializes the block root to other bytes than the candidate's")
			}

			header, err := cell.UnpackMerkleUpdateHeader(candidate.StateUpdate)
			if err != nil {
				t.Fatal(err)
			}
			wantHeader := fmt.Sprintf("OK compact=1 old_hash=%x new_hash=%x old_depth=%d new_depth=%d",
				header.OldHash, header.NewHash, header.OldDepth, header.NewDepth)
			gotHeader := muOracle(t, "mu-header", updatePath)
			if !bytes.HasPrefix([]byte(gotHeader), []byte(wantHeader)) {
				t.Fatalf("reference header %q, want %q", gotHeader, wantHeader)
			}
			if wantNew := fmt.Sprintf("new_state_hash OK %x", candidate.State.HashKeyAt(0)); !bytes.Contains([]byte(gotHeader), []byte(wantNew)) {
				t.Fatalf("reference header %q lacks %q", gotHeader, wantNew)
			}

			wantApply := fmt.Sprintf("OK %x depth=%d", candidate.State.HashKeyAt(0), candidate.State.Depth())
			if got := muOracle(t, "mu-apply", previousPath, updatePath); got != wantApply {
				t.Fatalf("reference apply to the previous state: %q, want %q", got, wantApply)
			}
			if got := muOracle(t, "mu-apply", "--compact", previousPath, updatePath); got != wantApply {
				t.Fatalf("reference compact apply to the previous state: %q, want %q", got, wantApply)
			}

			if test.collated {
				carried := unprunedCells(t, collatedPreviousStateProof(t, candidate, previous))
				assertReferenceAppliesToCollatedProof(t, candidate, previous, carried)
			}
		})
	}
}
