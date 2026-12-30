package collator

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"testing"

	"github.com/xssnick/tonutils-go/address"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm"
	"github.com/xssnick/tonutils-go/tvm/cell"
	cellsliceop "github.com/xssnick/tonutils-go/tvm/op/cellslice"
	execop "github.com/xssnick/tonutils-go/tvm/op/exec"
	funcsop "github.com/xssnick/tonutils-go/tvm/op/funcs"
	stackop "github.com/xssnick/tonutils-go/tvm/op/stack"
	"github.com/xssnick/tonutils-go/tvm/vmerr"

	"github.com/xssnick/gton/service/validator/msgpool"
)

// A shard validator replays a candidate on the predecessor the candidate's own
// collated data proves. A cell the producer left out of that proof is a pruned
// branch standing in for it, and the reference never reads through one: a load
// of it raises VmVirtError, which ValidateQuery::CheckAccountTxs::try_check
// turns into reject_query (validate-query.cpp, "catch (vm::VmVirtError& err)").
// Two readers used to treat the boundary as content instead — XLOAD, which
// reported it as an ordinary special cell, and the message size walk, which
// counted it as a leaf — so a producer could prune a cell and have the replay
// agree with a transaction no full node computes. Both are closed in the
// emulator (reference fixes fa1107b7 and 232ca4f5). The tests in this file pin
// what that means for this node, in both roles:
//
//   - validating: a boundary met by either reader rejects the candidate as
//     invalid input, never as a local execution fault and never as a
//     transaction that merely hashes differently;
//   - collating: the proof this node ships carries every cell those readers
//     open, so its own blocks never meet a boundary on a peer.

// proofBoundaryVersions are the global versions the scenarios run at. Each one
// is the first of a regime the readers or the proof depend on.
var proofBoundaryVersions = []uint32{
	// The last version whose VM library set includes the account's own
	// libraries; collated proofs are Merkle proof roots.
	14,
	// Collated proofs in the shared-tree format (since 16); the last version
	// of the older send action, which sizes a message under a cell limit only.
	17,
	// The send action of version 18: one size walk under a cell and a bit
	// limit. The state update is still a MERKLE_UPDATE.
	classicBlockVersion,
	// Compact state update.
	compactStateUpdateVersion,
}

// proofBoundaryCells is how many cells a fixture account may hold. Above it a
// transaction recomputes the account storage stat from the whole state
// (Transaction::compute_state, storage_used.cells > 25 without a dictionary
// hash), which reads every cell and would hide what the reader under test
// brought into the proof.
const proofBoundaryCells = 25

type proofBoundaryFixture struct {
	request   ShardRequest
	candidate *Candidate
}

// proofBoundaryContract is one account of a fixture predecessor. extra is its
// extra-currency balance, nil for an account that holds grams only.
type proofBoundaryContract struct {
	address *address.Address
	init    *tlb.StateInit
	extra   *cell.Dictionary
}

// proofBoundaryChain is a chain of depth+1 distinct cells. Every link carries
// tag, so chains of different tags never share a cell.
func proofBoundaryChain(tag uint64, depth int) *cell.Cell {
	link := cell.BeginCell().MustStoreUInt(tag, 16).MustStoreUInt(0xFFFF, 16).EndCell()
	for i := range depth {
		link = cell.BeginCell().MustStoreUInt(tag, 16).MustStoreUInt(uint64(i), 16).MustStoreRef(link).EndCell()
	}

	return link
}

// proofBoundaryDescend follows the first reference steps times.
func proofBoundaryDescend(tb testing.TB, root *cell.Cell, steps int) *cell.Cell {
	tb.Helper()

	for range steps {
		next, err := root.PeekRef(0)
		if err != nil {
			tb.Fatal(err)
		}
		root = next
	}

	return root
}

func proofBoundaryCode(tb testing.TB, ops ...*cell.Builder) *cell.Cell {
	tb.Helper()

	code := cell.BeginCell()
	for _, op := range ops {
		if err := code.StoreBuilder(op); err != nil {
			tb.Fatal(err)
		}
	}

	return code.EndCell()
}

// proofBoundaryPrologue drops the function selector and accepts the inbound
// external message, which is all the fixtures need of an entry point.
func proofBoundaryPrologue() []*cell.Builder {
	return []*cell.Builder{stackop.DROP().Serialize(), funcsop.ACCEPT().Serialize()}
}

// proofBoundaryFirstDataRef leaves the first reference of c4 on the stack
// without loading it: CTOS opens the data root, LDREF takes the reference.
func proofBoundaryFirstDataRef() []*cell.Builder {
	return []*cell.Builder{
		stackop.PUSHCTR(4).Serialize(),
		cellsliceop.CTOS().Serialize(),
		cellsliceop.LDREF().Serialize(),
		stackop.DROP().Serialize(),
	}
}

func proofBoundaryLibraryCell(tb testing.TB, library *cell.Cell) *cell.Cell {
	tb.Helper()

	special, err := cell.BeginCell().
		MustStoreUInt(uint64(cell.LibraryCellType), 8).
		MustStoreSlice(library.Hash(), 256).
		EndCellSpecial(true)
	if err != nil {
		tb.Fatal(err)
	}

	return special
}

func proofBoundaryLibraries(tb testing.TB, libraries ...*cell.Cell) *cell.Dictionary {
	tb.Helper()

	dict := cell.NewDict(256)
	for _, library := range libraries {
		value := cell.BeginCell().MustStoreBoolBit(false).MustStoreRef(library).EndCell()
		if err := dict.Set(cell.BeginCell().MustStoreSlice(library.Hash(), 256).EndCell(), value); err != nil {
			tb.Fatal(err)
		}
	}

	return dict
}

// proofBoundaryShardAccount is an active account with the given state and its
// measured storage usage, so a transaction that leaves the state alone has no
// reason to walk it. extra is its extra-currency balance, which the storage
// usage does not count.
func proofBoundaryShardAccount(tb testing.TB, addr *address.Address, init *tlb.StateInit, extra *cell.Dictionary, lastPaid uint32) *cell.Cell {
	tb.Helper()

	stateInit, err := tlb.ToCell(init)
	if err != nil {
		tb.Fatal(err)
	}
	storageWith := func(extra *cell.Dictionary) *cell.Cell {
		return cell.BeginCell().
			MustStoreUInt(0, 64).
			MustStoreBigCoins(new(big.Int).SetUint64(100_000_000_000)).
			MustStoreDict(extra).
			MustStoreBoolBit(true).
			MustStoreBuilder(stateInit.ToBuilder()).
			EndCell()
	}
	accountStorage := storageWith(extra)
	stat := cell.NewCellStorageStat()
	if err = stat.AddCell(storageWith(nil)); err != nil {
		tb.Fatal(err)
	}
	usage := stat.TotalStat()
	if usage.Cells > proofBoundaryCells {
		tb.Fatalf("fixture account holds %d cells; above %d every transaction walks the whole state",
			usage.Cells, proofBoundaryCells)
	}
	storage, err := tlb.ToCell(&tlb.StorageInfo{
		StorageUsed: tlb.StorageUsed{
			CellsUsed: new(big.Int).SetUint64(usage.Cells),
			BitsUsed:  new(big.Int).SetUint64(usage.Bits),
		},
		StorageExtra: tlb.StorageExtraNone{},
		LastPaid:     lastPaid,
	})
	if err != nil {
		tb.Fatal(err)
	}
	account := cell.BeginCell().
		MustStoreBoolBit(true).
		MustStoreAddr(addr).
		MustStoreBuilder(storage.ToBuilder()).
		MustStoreBuilder(accountStorage.ToBuilder()).
		EndCell()
	shardAccount, err := tlb.ToCell(&tlb.ShardAccount{
		Account:       account,
		LastTransHash: make([]byte, 32),
	})
	if err != nil {
		tb.Fatal(err)
	}

	return shardAccount
}

// proofBoundaryBase is an empty shard request at the given global version
// whose predecessor state holds the given contracts. The version is written
// into the configuration itself, so the emulator and the block format follow
// it together.
func proofBoundaryBase(tb testing.TB, version uint32, contracts ...proofBoundaryContract) ShardRequest {
	tb.Helper()

	req := emptyCandidateRequest(tb)
	req.Masterchain.Config = testConfigAtGlobalVersion(tb, req.Masterchain.Config, version)
	req.Masterchain.Groups.ConfigRootHash = req.Masterchain.Config.execution.Root().HashKey()

	accounts, err := tlb.NewShardAccountsAugDict()
	if err != nil {
		tb.Fatal(err)
	}
	for _, contract := range contracts {
		key := cell.BeginCell().MustStoreSlice(contract.address.Data(), 256).EndCell()
		account := proofBoundaryShardAccount(tb, contract.address, contract.init, contract.extra, req.Header.GenUtime)
		if err = accounts.Set(key, account); err != nil {
			tb.Fatal(err)
		}
	}
	req.Previous.State = stateWithAccounts(tb, req.Previous.State, accounts)

	return req
}

// proofBoundaryRequest is a full-collated shard request whose predecessor
// holds one contract and whose only input is an external message to it.
func proofBoundaryRequest(tb testing.TB, version uint32, contract *address.Address, init *tlb.StateInit) ShardRequest {
	tb.Helper()

	return proofBoundaryContractRequest(tb, version, proofBoundaryContract{address: contract, init: init})
}

// proofBoundaryContractRequest is proofBoundaryRequest for a contract that is
// described in full, its extra-currency balance included.
func proofBoundaryContractRequest(tb testing.TB, version uint32, contract proofBoundaryContract) ShardRequest {
	tb.Helper()

	req := proofBoundaryBase(tb, version, contract)
	// Full collated data binds the state to the previous block, so the account
	// has to be part of a real predecessor before the block that runs it.
	req = advanceCandidateRequest(tb, req)
	req.Masterchain.Config.capabilities |= capFullCollatedData
	attachFullCollatedTestNeighbors(tb, &req)

	external, err := tlb.ToCell(&tlb.ExternalMessage{DstAddr: contract.address, Body: cell.BeginCell().EndCell()})
	if err != nil {
		tb.Fatal(err)
	}
	req.Externals = []ExternalInput{externalInput(tb, external)}

	return req
}

// deliverProofBoundaryMessages lets the block deliver the messages it creates
// instead of queueing them. The check of new queue entries opens the parts of a
// queued message before the replay starts, so only a delivered one leaves the
// replay as the reader that meets the boundary.
func deliverProofBoundaryMessages(req *ShardRequest) {
	req.Internals = &msgpool.Cut{}
}

func collateProofBoundaryFixture(tb testing.TB, version uint32, req ShardRequest) proofBoundaryFixture {
	tb.Helper()

	candidate, err := testBuilder().BuildShard(tb.Context(), req)
	if err != nil {
		tb.Fatalf("collate at version %d: %v", version, err)
	}
	assertCandidateBlockFormat(tb, candidate, version)

	return proofBoundaryFixture{request: req, candidate: candidate}
}

func buildProofBoundaryFixture(tb testing.TB, version uint32, contract *address.Address, init *tlb.StateInit) proofBoundaryFixture {
	tb.Helper()

	return collateProofBoundaryFixture(tb, version, proofBoundaryRequest(tb, version, contract, init))
}

// verify validates candidate the way a shard validator does under full
// collated data: on the predecessor and the neighbour queues its own collated
// data proves, with the real replay.
func (f proofBoundaryFixture) verify(tb testing.TB, candidate *Candidate) error {
	tb.Helper()

	verification := shardVerificationRequest(f.request, candidate)
	verification.NeighborShardEndLT = f.request.NeighborShardEndLT
	verification.Semantics = NewSemanticVerifier(tvm.NewTVM())
	verification.Neighbors = collatedNeighborQueues(tb, f.request, candidate)

	return verifyShardCandidateForTest(tb.Context(), verification)
}

// transaction returns the account's only transaction of the block.
func (f proofBoundaryFixture) transaction(tb testing.TB, account *address.Address) *tlb.TransactionDescriptionOrdinary {
	tb.Helper()

	var block tlb.Block
	if err := parseExact(&block, candidateBlock(tb, f.candidate)); err != nil {
		tb.Fatal(err)
	}
	_, index, err := verifyAccountBlocks(block.Extra.ShardAccountBlocks)
	if err != nil {
		tb.Fatal(err)
	}
	var key [32]byte
	copy(key[:], account.Data())
	entry, found := index.find(key)
	if !found {
		tb.Fatalf("the block has no transactions of %x", key)
	}
	iterator, err := entry.block.Transactions.IteratorExtra(false, false)
	if err != nil {
		tb.Fatal(err)
	}
	var descriptions []tlb.TransactionDescriptionOrdinary
	for iterator.Next() {
		value := iterator.View().Value
		root, loadErr := value.LoadRefCell()
		if loadErr != nil {
			tb.Fatal(loadErr)
		}
		var transaction tlb.Transaction
		if err = tlb.Parse(&transaction, root); err != nil {
			tb.Fatal(err)
		}
		description, ordinary := transaction.Description.(tlb.TransactionDescriptionOrdinary)
		if !ordinary {
			tb.Fatalf("transaction description is %T, want ordinary", transaction.Description)
		}
		descriptions = append(descriptions, description)
	}
	if err = iterator.Err(); err != nil {
		tb.Fatal(err)
	}
	if len(descriptions) != 1 {
		tb.Fatalf("account %x has %d transactions in the block, want 1", key, len(descriptions))
	}

	return &descriptions[0]
}

// requireComputed asserts the transaction ran its code to the end, so the
// reader under test was reached rather than skipped by an earlier failure.
func (f proofBoundaryFixture) requireComputed(tb testing.TB, account *address.Address) *tlb.TransactionDescriptionOrdinary {
	tb.Helper()

	description := f.transaction(tb, account)
	compute, ran := description.ComputePhase.Phase.(tlb.ComputePhaseVM)
	if !ran || !compute.Success || compute.Details.ExitCode != 0 {
		tb.Fatalf("fixture transaction did not complete its compute phase: %+v", description.ComputePhase.Phase)
	}

	return description
}

// collatedProofCells indexes, by the hash the cell has in the predecessor
// state, every cell the candidate's collated proofs carry in full.
func collatedProofCells(tb testing.TB, candidate *Candidate) map[cell.Hash]struct{} {
	tb.Helper()

	roots, err := cell.FromBOCMultiRootWithOptions(candidate.CollatedData, cell.BOCParseOptions{
		AllowNonZeroLevelRoot: true,
	})
	if err != nil {
		tb.Fatal(err)
	}
	carried := make(map[cell.Hash]struct{})
	visited := make(map[cell.Hash]struct{})
	var walk func(*cell.Cell)
	walk = func(current *cell.Cell) {
		if _, seen := visited[current.HashKey()]; seen {
			return
		}
		visited[current.HashKey()] = struct{}{}
		if current.GetType() == cell.PrunedCellType {
			return
		}
		carried[current.HashKeyAt(0)] = struct{}{}
		for i := 0; i < int(current.RefsNum()); i++ {
			ref, peekErr := current.PeekRef(i)
			if peekErr != nil {
				tb.Fatal(peekErr)
			}
			walk(ref)
		}
	}
	for _, root := range roots {
		walk(root)
	}

	return carried
}

// collatedProofPruner rebuilds a collated proof tree with the named cells cut
// to pruned branches, the way the producer would have left them had it not
// recorded their reads.
type collatedProofPruner struct {
	drop map[cell.Hash]struct{}
	// level is the level of the boundaries of the tree being rebuilt: 1 under
	// a Merkle proof root, 3 in the shared-tree format.
	level   int
	rebuilt map[cell.Hash]*cell.Cell
	cut     int
}

func (p *collatedProofPruner) rebuild(current *cell.Cell) (*cell.Cell, error) {
	if current.GetType() == cell.PrunedCellType {
		return current, nil
	}
	key := current.HashKey()
	if done := p.rebuilt[key]; done != nil {
		return done, nil
	}
	if _, drop := p.drop[current.HashKeyAt(0)]; drop {
		// Built by hand because cell.CreatePrunedBranch hands a childless
		// source back as it is, and the cell under test may be a leaf.
		boundary, err := cell.BeginCell().
			MustStoreUInt(uint64(cell.PrunedCellType), 8).
			MustStoreUInt(1<<(p.level-1), 8).
			MustStoreSlice(current.Hash(0), 256).
			MustStoreUInt(uint64(current.Depth(0)), 16).
			EndCellSpecial(true)
		if err != nil {
			return nil, err
		}
		p.cut++
		p.rebuilt[key] = boundary

		return boundary, nil
	}

	refs := make([]*cell.Cell, current.RefsNum())
	changed := false
	for i := range refs {
		ref, err := current.PeekRef(i)
		if err != nil {
			return nil, err
		}
		if refs[i], err = p.rebuild(ref); err != nil {
			return nil, err
		}
		changed = changed || refs[i] != ref
	}
	result := current
	if changed {
		var err error
		if result, err = current.RebuildWithRefs(refs); err != nil {
			return nil, err
		}
	}
	p.rebuilt[key] = result

	return result, nil
}

// collatedWithout returns candidate with the named predecessor cells cut out
// of its collated proofs. Nothing else changes: the block, the state update
// and every other proof cell are the producer's own. Both wire formats are
// handled — Merkle proof roots, and the declared roots after the separator.
func collatedWithout(tb testing.TB, candidate *Candidate, cells ...cell.Hash) *Candidate {
	tb.Helper()

	roots, err := cell.FromBOCMultiRootWithOptions(candidate.CollatedData, cell.BOCParseOptions{
		AllowNonZeroLevelRoot: true,
	})
	if err != nil {
		tb.Fatal(err)
	}
	drop := make(map[cell.Hash]struct{}, len(cells))
	for _, hash := range cells {
		drop[hash] = struct{}{}
	}

	cut := 0
	afterSeparator := false
	for i, root := range roots {
		switch {
		case afterSeparator:
			pruner := collatedProofPruner{drop: drop, level: 3, rebuilt: make(map[cell.Hash]*cell.Cell)}
			if roots[i], err = pruner.rebuild(root); err != nil {
				tb.Fatal(err)
			}
			cut += pruner.cut
		case root.IsSpecial():
			body, peekErr := root.PeekRef(0)
			if peekErr != nil {
				tb.Fatal(peekErr)
			}
			pruner := collatedProofPruner{drop: drop, level: 1, rebuilt: make(map[cell.Hash]*cell.Cell)}
			rebuilt, rebuildErr := pruner.rebuild(body)
			if rebuildErr != nil {
				tb.Fatal(rebuildErr)
			}
			if pruner.cut != 0 {
				if roots[i], err = cell.CreateMerkleProof(rebuilt); err != nil {
					tb.Fatal(err)
				}
			}
			cut += pruner.cut
		default:
			loader := root.MustBeginParse()
			if loader.BitsLeft() == 32 && loader.RefsNum() == 0 && loader.MustLoadUInt(32) == collatedSeparatorTag {
				afterSeparator = true
			}
		}
	}
	if cut == 0 {
		tb.Fatal("the cell to cut is not carried by the candidate's collated proofs")
	}

	tampered := *candidate
	if tampered.CollatedData, err = cell.ToBOCWithOptionsErr(roots, cell.BOCSerializeOptions{WithCRC32C: true}); err != nil {
		tb.Fatal(err)
	}
	tampered.CollatedFileHash = sha256.Sum256(tampered.CollatedData)

	return &tampered
}

// requireBoundaryRejection asserts err is the rejection a proof boundary met
// by the emulator earns: an invalid candidate, raised by the virtualization
// error itself.
func requireBoundaryRejection(tb testing.TB, err error) {
	tb.Helper()

	if err == nil {
		tb.Fatal("a candidate whose proof omits a cell the replay reads was accepted")
	}
	if !errors.Is(err, ErrInvalidInput) {
		tb.Fatalf("proof boundary was not reported as an invalid candidate: %v", err)
	}
	if errors.Is(err, ErrSemanticExecution) {
		tb.Fatalf("proof boundary was reported as a local execution fault, which abstains instead of rejecting: %v", err)
	}
	if !strings.Contains(err.Error(), "unresolved pruned branch") {
		// Any other invalid-input verdict means the replay read through the
		// boundary, finished the transaction and only then disagreed with the
		// block — which a producer that executed over the same pruned view
		// would not have.
		tb.Fatalf("candidate was rejected, but not by the boundary itself: %v", err)
	}
}

func TestProofBackedReplayRejectsXLOADOfPrunedCell(t *testing.T) {
	contract := address.NewAddress(0, 0, bytes.Repeat([]byte{0x61}, 32))
	target := proofBoundaryChain(0xD1, 3)
	ops := append(proofBoundaryPrologue(), proofBoundaryFirstDataRef()...)
	// The quiet form is the one that used to keep running: over a boundary it
	// pushed false where the full state pushes the cell and true.
	ops = append(ops, cellsliceop.XLOADQ().Serialize())
	init := &tlb.StateInit{
		Code: proofBoundaryCode(t, ops...),
		Data: cell.BeginCell().MustStoreRef(target).EndCell(),
	}

	for _, version := range proofBoundaryVersions {
		t.Run(fmt.Sprintf("version %d", version), func(t *testing.T) {
			fixture := buildProofBoundaryFixture(t, version, contract, init)
			fixture.requireComputed(t, contract)

			carried := collatedProofCells(t, fixture.candidate)
			if _, ok := carried[target.HashKey()]; !ok {
				t.Fatal("the cell XLOAD loaded is missing from the collated proof")
			}
			// XLOAD opens the cell and nothing below it. The child staying
			// pruned is what makes the assertion above a statement about the
			// read record and not about a proof that carries everything.
			if _, ok := carried[proofBoundaryDescend(t, target, 1).HashKey()]; ok {
				t.Fatal("the collated proof carries a cell nothing read")
			}
			if err := fixture.verify(t, fixture.candidate); err != nil {
				t.Fatalf("replay on the candidate's own proof: %v", err)
			}

			requireBoundaryRejection(t, fixture.verify(t, collatedWithout(t, fixture.candidate, target.HashKey())))
		})
	}
}

// A reference pushed from inside an inline continuation reaches the stack with
// no trace and no load. XLOAD's own registered load is then the only report of
// the cell there is, and the proof has to be built from it.
func TestProofBackedReplayRejectsXLOADOfPrunedContinuationReference(t *testing.T) {
	contract := address.NewAddress(0, 0, bytes.Repeat([]byte{0x62}, 32))
	target := proofBoundaryChain(0xD2, 3)
	continuation := proofBoundaryCode(t,
		stackop.PUSHREF(target).Serialize(),
		cellsliceop.XLOADQ().Serialize(),
	)
	ops := append(proofBoundaryPrologue(),
		stackop.PUSHCONT(continuation).Serialize(),
		execop.JMPX().Serialize(),
	)
	init := &tlb.StateInit{
		Code: proofBoundaryCode(t, ops...),
		Data: cell.BeginCell().EndCell(),
	}

	for _, version := range proofBoundaryVersions {
		t.Run(fmt.Sprintf("version %d", version), func(t *testing.T) {
			fixture := buildProofBoundaryFixture(t, version, contract, init)
			fixture.requireComputed(t, contract)

			carried := collatedProofCells(t, fixture.candidate)
			if _, ok := carried[target.HashKey()]; !ok {
				t.Fatal("the cell XLOAD loaded is missing from the collated proof")
			}
			if err := fixture.verify(t, fixture.candidate); err != nil {
				t.Fatalf("replay on the candidate's own proof: %v", err)
			}

			requireBoundaryRejection(t, fixture.verify(t, collatedWithout(t, fixture.candidate, target.HashKey())))
		})
	}
}

// A library cell is loaded by XLOAD before it is resolved, so the boundary
// check stands in front of the resolution: a pruned library reference aborts
// the replay whether or not the library it names exists. The library is
// published in the masterchain here, which is where a shard resolves one at
// every version and which no shard proof has to carry.
func TestProofBackedReplayRejectsXLOADOfPrunedLibraryCell(t *testing.T) {
	contract := address.NewAddress(0, 0, bytes.Repeat([]byte{0x63}, 32))
	library := proofBoundaryChain(0xA1, 2)
	reference := proofBoundaryLibraryCell(t, library)
	ops := append(proofBoundaryPrologue(), proofBoundaryFirstDataRef()...)
	// CTOS opens what XLOAD returned: the library root itself, which only the
	// resolution can have produced.
	ops = append(ops, cellsliceop.XLOAD().Serialize(), cellsliceop.CTOS().Serialize())
	init := &tlb.StateInit{
		Code: proofBoundaryCode(t, ops...),
		Data: cell.BeginCell().MustStoreRef(reference).EndCell(),
	}

	for _, version := range proofBoundaryVersions {
		t.Run(fmt.Sprintf("version %d", version), func(t *testing.T) {
			req := proofBoundaryRequest(t, version, contract, init)
			req.Masterchain.Libraries = []*cell.Cell{proofBoundaryLibraries(t, library).AsCell()}
			fixture := collateProofBoundaryFixture(t, version, req)
			fixture.requireComputed(t, contract)

			carried := collatedProofCells(t, fixture.candidate)
			if _, ok := carried[reference.HashKey()]; !ok {
				t.Fatal("the library cell XLOAD loaded is missing from the collated proof")
			}
			if err := fixture.verify(t, fixture.candidate); err != nil {
				t.Fatalf("replay on the candidate's own proof: %v", err)
			}

			requireBoundaryRejection(t, fixture.verify(t, collatedWithout(t, fixture.candidate, reference.HashKey())))
		})
	}
}

// Below global version 15 the account's own libraries are part of the VM
// library set, and they are searched before the masterchain ones
// (Transaction::compute_vm_libraries). The search is a dictionary lookup over
// predecessor cells that charges no gas and registers no load, so nothing but
// the traversal trace reports it — and the reference validator aborts on a
// boundary anywhere along it, the lookup of a library the account does not
// even hold included.
func TestProofBackedReplayRejectsPrunedAccountLibraryLookup(t *testing.T) {
	const version = 14

	contract := address.NewAddress(0, 0, bytes.Repeat([]byte{0x64}, 32))
	libraries := []*cell.Cell{
		proofBoundaryChain(0xA1, 1),
		proofBoundaryChain(0xA2, 1),
		proofBoundaryChain(0xA3, 1),
		proofBoundaryChain(0xA4, 1),
	}
	wanted := libraries[2]
	dict := proofBoundaryLibraries(t, libraries...)
	ops := append(proofBoundaryPrologue(), proofBoundaryFirstDataRef()...)
	ops = append(ops, cellsliceop.XLOAD().Serialize(), cellsliceop.CTOS().Serialize())
	init := &tlb.StateInit{
		Code: proofBoundaryCode(t, ops...),
		Data: cell.BeginCell().MustStoreRef(proofBoundaryLibraryCell(t, wanted)).EndCell(),
		Lib:  dict,
	}

	fixture := buildProofBoundaryFixture(t, version, contract, init)
	fixture.requireComputed(t, contract)
	if err := fixture.verify(t, fixture.candidate); err != nil {
		t.Fatalf("replay on the candidate's own proof: %v", err)
	}

	// The lookup path is every dictionary node from the root down to the edge
	// that holds the library; the other libraries hang off it unread.
	carried := collatedProofCells(t, fixture.candidate)
	var path []*cell.Cell
	node := dict.AsCell()
	for node.HashKey() != wanted.HashKey() {
		path = append(path, node)
		var next *cell.Cell
		for i := 0; i < int(node.RefsNum()); i++ {
			ref, err := node.PeekRef(i)
			if err != nil {
				t.Fatal(err)
			}
			if proofBoundaryReaches(t, ref, wanted.HashKey()) {
				next = ref
			}
		}
		if next == nil {
			t.Fatal("the library dictionary does not hold the library under test")
		}
		node = next
	}
	if len(path) < 3 {
		t.Fatalf("the lookup path has %d dictionary nodes; the fixture needs forks to prune beside", len(path))
	}
	for depth, node := range path {
		if _, ok := carried[node.HashKey()]; !ok {
			t.Fatalf("library dictionary node %d of the lookup path is missing from the collated proof", depth)
		}
	}
	if _, ok := carried[wanted.HashKey()]; !ok {
		t.Fatal("the library root the transaction opened is missing from the collated proof")
	}
	for i, library := range libraries {
		if library == wanted {
			continue
		}
		if _, ok := carried[library.HashKey()]; ok {
			t.Fatalf("library %d was never looked up, yet the collated proof carries it", i)
		}
	}

	for depth, node := range path {
		t.Run(fmt.Sprintf("dictionary node %d", depth), func(t *testing.T) {
			requireBoundaryRejection(t, fixture.verify(t, collatedWithout(t, fixture.candidate, node.HashKey())))
		})
	}
}

// proofBoundaryBody is a message body whose only content is a reference to
// subtree. A body is written into the message cell itself when it fits, so its
// own root is not a cell of the tree; what it references always is.
func proofBoundaryBody(subtree *cell.Cell) *cell.Cell {
	return cell.BeginCell().MustStoreRef(subtree).EndCell()
}

// proofBoundaryReaches reports whether target is root or lies below it.
func proofBoundaryReaches(tb testing.TB, root *cell.Cell, target cell.Hash) bool {
	tb.Helper()

	if root.HashKey() == target {
		return true
	}
	for i := 0; i < int(root.RefsNum()); i++ {
		ref, err := root.PeekRef(i)
		if err != nil {
			tb.Fatal(err)
		}
		if proofBoundaryReaches(tb, ref, target) {
			return true
		}
	}

	return false
}

// The action phase sizes every message it is asked to send by walking its
// StateInit and body, whether or not the send then succeeds, and charges the
// forwarding fee from what it counted. The message here is a predecessor
// subtree the code hands to SENDRAWMSG without opening a single cell of it, so
// the walk is the only reader those cells have.
func TestProofBackedReplayRejectsPrunedOutboundMessageSubtree(t *testing.T) {
	contract := address.NewAddress(0, 0, bytes.Repeat([]byte{0x65}, 32))
	destination := address.NewAddress(0, 0, bytes.Repeat([]byte{0x66}, 32))

	type shape struct {
		name string
		// message builds the outbound message and names the subtree the size
		// walk must visit.
		message func(t *testing.T) (*cell.Cell, *cell.Cell)
		sent    bool
	}
	shapes := []shape{
		{
			name: "internal message body",
			sent: true,
			message: func(t *testing.T) (*cell.Cell, *cell.Cell) {
				subtree := proofBoundaryChain(0xB1, 8)
				message, err := tlb.ToCell(&tlb.InternalMessage{
					IHRDisabled: true,
					SrcAddr:     address.NewAddressNone(),
					DstAddr:     destination,
					Amount:      tlb.FromNanoTONU(1_000_000_000),
					Body:        proofBoundaryBody(subtree),
				})
				if err != nil {
					t.Fatal(err)
				}
				return message, subtree
			},
		},
		{
			name: "internal message state init",
			sent: true,
			message: func(t *testing.T) (*cell.Cell, *cell.Cell) {
				code := proofBoundaryChain(0xB2, 8)
				message, err := tlb.ToCell(&tlb.InternalMessage{
					IHRDisabled: true,
					SrcAddr:     address.NewAddressNone(),
					DstAddr:     destination,
					Amount:      tlb.FromNanoTONU(1_000_000_000),
					StateInit:   &tlb.StateInit{Code: code},
					Body:        cell.BeginCell().EndCell(),
				})
				if err != nil {
					t.Fatal(err)
				}
				return message, code
			},
		},
		{
			name: "external message body",
			sent: true,
			message: func(t *testing.T) (*cell.Cell, *cell.Cell) {
				subtree := proofBoundaryChain(0xB3, 8)
				message, err := tlb.ToCell(&tlb.ExternalMessageOut{
					SrcAddr: address.NewAddressNone(),
					DstAddr: address.NewAddressNone(),
					Body:    proofBoundaryBody(subtree),
				})
				if err != nil {
					t.Fatal(err)
				}
				return message, subtree
			},
		},
		{
			// The value exceeds the balance, so the send fails — after the
			// message was sized, which is the order of the reference.
			name: "unaffordable internal message body",
			message: func(t *testing.T) (*cell.Cell, *cell.Cell) {
				subtree := proofBoundaryChain(0xB4, 8)
				message, err := tlb.ToCell(&tlb.InternalMessage{
					IHRDisabled: true,
					SrcAddr:     address.NewAddressNone(),
					DstAddr:     destination,
					Amount:      tlb.FromNanoTONU(1_000_000_000_000_000),
					Body:        proofBoundaryBody(subtree),
				})
				if err != nil {
					t.Fatal(err)
				}
				return message, subtree
			},
		},
	}

	for _, shape := range shapes {
		for _, version := range proofBoundaryVersions {
			t.Run(fmt.Sprintf("%s/version %d", shape.name, version), func(t *testing.T) {
				message, subtree := shape.message(t)
				ops := append(proofBoundaryPrologue(), proofBoundaryFirstDataRef()...)
				ops = append(ops,
					stackop.PUSHINT(big.NewInt(0)).Serialize(),
					funcsop.SENDRAWMSG().Serialize(),
				)
				init := &tlb.StateInit{
					Code: proofBoundaryCode(t, ops...),
					Data: cell.BeginCell().MustStoreRef(message).EndCell(),
				}

				fixture := buildProofBoundaryFixture(t, version, contract, init)
				description := fixture.requireComputed(t, contract)
				action := description.ActionPhase
				if action == nil || action.TotalActions != 1 {
					t.Fatalf("fixture transaction has no send action: %+v", action)
				}
				if sent := action.Success && action.MessagesCreated == 1; sent != shape.sent {
					t.Fatalf("send succeeded = %v, want %v: %+v", sent, shape.sent, action)
				}

				carried := collatedProofCells(t, fixture.candidate)
				for depth, link := 0, subtree; ; depth++ {
					if _, ok := carried[link.HashKey()]; !ok {
						t.Fatalf("cell %d of the sized subtree is missing from the collated proof", depth)
					}
					if link.RefsNum() == 0 {
						break
					}
					link = proofBoundaryDescend(t, link, 1)
				}
				if err := fixture.verify(t, fixture.candidate); err != nil {
					t.Fatalf("replay on the candidate's own proof: %v", err)
				}

				// A cell in the middle of the subtree: its parents are there for
				// the walk to descend through, and only the walk reaches it.
				inner := proofBoundaryDescend(t, subtree, 4)
				requireBoundaryRejection(t, fixture.verify(t, collatedWithout(t, fixture.candidate, inner.HashKey())))
			})
		}
	}
}

// The two readers behave the same whatever started the transaction. This block
// has no external message at all: an internal message is imported from the
// shard's own queue, its transaction sends a message cut out of the
// predecessor state, and that message is delivered in the same block to a
// second account whose code XLOADs a cell of its own data. The first boundary
// is met while sizing a message in a transaction an imported message started,
// the second by a load in a transaction a generated message started.
func TestProofBackedReplayRejectsBoundariesOfImportedAndGeneratedMessages(t *testing.T) {
	origin := address.NewAddress(0, 0, bytes.Repeat([]byte{0x67}, 32))
	sender := address.NewAddress(0, 0, bytes.Repeat([]byte{0x68}, 32))
	receiver := address.NewAddress(0, 0, bytes.Repeat([]byte{0x69}, 32))

	subtree := proofBoundaryChain(0xB5, 6)
	forwarded, err := tlb.ToCell(&tlb.InternalMessage{
		IHRDisabled: true,
		SrcAddr:     address.NewAddressNone(),
		DstAddr:     receiver,
		Amount:      tlb.FromNanoTONU(1_000_000_000),
		Body:        proofBoundaryBody(subtree),
	})
	if err != nil {
		t.Fatal(err)
	}
	senderOps := append(proofBoundaryPrologue(), proofBoundaryFirstDataRef()...)
	senderOps = append(senderOps,
		stackop.PUSHINT(big.NewInt(0)).Serialize(),
		funcsop.SENDRAWMSG().Serialize(),
	)
	target := proofBoundaryChain(0xD3, 3)
	receiverOps := append(proofBoundaryPrologue(), proofBoundaryFirstDataRef()...)
	receiverOps = append(receiverOps, cellsliceop.XLOADQ().Serialize())

	for _, version := range proofBoundaryVersions {
		t.Run(fmt.Sprintf("version %d", version), func(t *testing.T) {
			req := proofBoundaryBase(t, version,
				proofBoundaryContract{address: sender, init: &tlb.StateInit{
					Code: proofBoundaryCode(t, senderOps...),
					Data: cell.BeginCell().MustStoreRef(forwarded).EndCell(),
				}},
				proofBoundaryContract{address: receiver, init: &tlb.StateInit{
					Code: proofBoundaryCode(t, receiverOps...),
					Data: cell.BeginCell().MustStoreRef(target).EndCell(),
				}},
			)
			req.Masterchain.Config.capabilities |= capFullCollatedData

			fee := tlb.FromNanoTONU(100_000)
			queued, enqueued := queuedInternal(t, origin, sender, requestStartLT(t, req)-10, req.Header.GenUtime-1,
				fee, fee, routingAddressBits, msgpool.ShardIdent{Workchain: 0, Shard: msgpool.ShardAll})
			req.Previous.State = stateWithQueueMessage(t, req.Previous.State, queued.Key, enqueued)
			queueSize := uint64(1)
			req.Previous.OutQueueSize = &queueSize
			// A complete cut: with nothing left to import the generated message
			// is delivered in this block instead of being enqueued.
			req.Internals = &msgpool.Cut{Messages: []*msgpool.InternalMessage{queued}}
			finishBoundFixture(t, &req)

			fixture := collateProofBoundaryFixture(t, version, req)
			stats := fixture.candidate.Stats
			if stats.InternalsImported != 1 || stats.ImmediateDelivered != 1 || stats.Transactions != 2 ||
				stats.ExternalIncluded != 0 {
				t.Fatalf("fixture did not import one message and deliver the one it generated: %+v", stats)
			}
			if action := fixture.requireComputed(t, sender).ActionPhase; action == nil || !action.Success ||
				action.MessagesCreated != 1 {
				t.Fatalf("the imported message's transaction did not send: %+v", action)
			}
			fixture.requireComputed(t, receiver)

			if err := fixture.verify(t, fixture.candidate); err != nil {
				t.Fatalf("replay on the candidate's own proof: %v", err)
			}

			t.Run("message sized by the imported transaction", func(t *testing.T) {
				inner := proofBoundaryDescend(t, subtree, 3)
				requireBoundaryRejection(t, fixture.verify(t, collatedWithout(t, fixture.candidate, inner.HashKey())))
			})
			t.Run("cell loaded by the generated transaction", func(t *testing.T) {
				requireBoundaryRejection(t, fixture.verify(t, collatedWithout(t, fixture.candidate, target.HashKey())))
			})
		})
	}
}

// proofBoundaryEmbeddedProof is a Merkle proof cell meant to live inside an
// account: its body keeps the root of a small tree and prunes what is below.
// The pruned branch it returns is content of the account, not a boundary of
// anybody's proof, and that is how every reader has to treat it.
func proofBoundaryEmbeddedProof(tb testing.TB, tag uint64) (proof, pruned *cell.Cell) {
	tb.Helper()

	proof, err := proofBoundaryChain(tag, 2).CreateProof(cell.CreateProofSkeleton())
	if err != nil {
		tb.Fatal(err)
	}
	body, err := proof.PeekRef(0)
	if err != nil {
		tb.Fatal(err)
	}
	if pruned, err = body.PeekRef(0); err != nil {
		tb.Fatal(err)
	}
	if !proof.IsSpecial() || proof.Level() != 0 || pruned.GetType() != cell.PrunedCellType {
		tb.Fatal("fixture is not a level-0 Merkle proof over a pruned branch")
	}

	return proof, pruned
}

// A pruned branch is a boundary only above the level its position is read at.
// One that sits under a Merkle proof cell stored in the account is ordinary
// content: the reference loads it (load_cell_slice_special raises VmVirtError
// for effective_level < level and for nothing else), XLOADQ reports it as a
// special cell that is not a library, and the size walks count it. Treating it
// as a boundary would reject — and, in the collator, fail to produce — blocks
// the reference accepts.
func TestProofBackedReplayReadsEmbeddedPrunedBranchAsContent(t *testing.T) {
	contract := address.NewAddress(0, 0, bytes.Repeat([]byte{0x6A}, 32))
	destination := address.NewAddress(0, 0, bytes.Repeat([]byte{0x6B}, 32))

	type scenario struct {
		name string
		init func(t *testing.T) (*tlb.StateInit, *cell.Cell)
		// sends is whether the transaction emits a message.
		sends bool
	}
	scenarios := []scenario{
		{
			// Descend to the pruned branch itself and XLOADQ it: a special cell
			// that is not a library, so the quiet form answers false.
			name: "XLOADQ",
			init: func(t *testing.T) (*tlb.StateInit, *cell.Cell) {
				proof, pruned := proofBoundaryEmbeddedProof(t, 0xE1)
				ops := append(proofBoundaryPrologue(), proofBoundaryFirstDataRef()...)
				ops = append(ops,
					// The proof cell is special; XCTOS opens it and reports so.
					cellsliceop.XCTOS().Serialize(), stackop.DROP().Serialize(),
					cellsliceop.LDREF().Serialize(), stackop.DROP().Serialize(),
					// The proof body is an ordinary cell above level 0.
					cellsliceop.CTOS().Serialize(),
					cellsliceop.LDREF().Serialize(), stackop.DROP().Serialize(),
					cellsliceop.XLOADQ().Serialize(),
				)
				return &tlb.StateInit{
					Code: proofBoundaryCode(t, ops...),
					Data: cell.BeginCell().MustStoreRef(proof).EndCell(),
				}, pruned
			},
		},
		{
			name:  "message size walk",
			sends: true,
			init: func(t *testing.T) (*tlb.StateInit, *cell.Cell) {
				proof, pruned := proofBoundaryEmbeddedProof(t, 0xE2)
				message, err := tlb.ToCell(&tlb.InternalMessage{
					IHRDisabled: true,
					SrcAddr:     address.NewAddressNone(),
					DstAddr:     destination,
					Amount:      tlb.FromNanoTONU(1_000_000_000),
					Body:        proofBoundaryBody(proof),
				})
				if err != nil {
					t.Fatal(err)
				}
				ops := append(proofBoundaryPrologue(), proofBoundaryFirstDataRef()...)
				ops = append(ops,
					stackop.PUSHINT(big.NewInt(0)).Serialize(),
					funcsop.SENDRAWMSG().Serialize(),
				)
				return &tlb.StateInit{
					Code: proofBoundaryCode(t, ops...),
					Data: cell.BeginCell().MustStoreRef(message).EndCell(),
				}, pruned
			},
		},
		{
			// New data makes the state-limit check walk it from the root.
			name: "account state walk",
			init: func(t *testing.T) (*tlb.StateInit, *cell.Cell) {
				proof, pruned := proofBoundaryEmbeddedProof(t, 0xE3)
				holder := cell.BeginCell().MustStoreUInt(0xE3, 8).MustStoreRef(proof).EndCell()
				ops := append(proofBoundaryPrologue(),
					stackop.PUSHREF(holder).Serialize(),
					execop.POPCTR(4).Serialize(),
				)
				return &tlb.StateInit{
					Code: proofBoundaryCode(t, ops...),
					Data: cell.BeginCell().EndCell(),
				}, pruned
			},
		},
	}

	for _, scenario := range scenarios {
		for _, version := range proofBoundaryVersions {
			t.Run(fmt.Sprintf("%s/version %d", scenario.name, version), func(t *testing.T) {
				init, pruned := scenario.init(t)
				fixture := buildProofBoundaryFixture(t, version, contract, init)
				description := fixture.requireComputed(t, contract)
				if action := description.ActionPhase; action == nil || !action.Success ||
					(action.MessagesCreated == 1) != scenario.sends {
					t.Fatalf("fixture transaction did not complete its action phase as intended: %+v", action)
				}

				// The embedded pruned branch travels in the collated proof as the
				// cell it is. Were it cut to a boundary there, this would be a
				// test of a missing cell rather than of a present one.
				found := false
				roots, err := cell.FromBOCMultiRootWithOptions(fixture.candidate.CollatedData, cell.BOCParseOptions{
					AllowNonZeroLevelRoot: true,
				})
				if err != nil {
					t.Fatal(err)
				}
				for _, root := range roots {
					found = found || proofBoundaryHolds(t, root, pruned)
				}
				if !found {
					t.Fatal("the embedded pruned branch is not carried by the collated proof as content")
				}

				if err = fixture.verify(t, fixture.candidate); err != nil {
					t.Fatalf("replay on the candidate's own proof: %v", err)
				}
			})
		}
	}
}

// proofBoundaryHolds reports whether the tree under root contains a cell with
// the bits of want — the embedded pruned branch, byte for byte, as opposed to
// a boundary a proof cut in its place, which carries another level mask.
func proofBoundaryHolds(tb testing.TB, root, want *cell.Cell) bool {
	tb.Helper()

	if root.GetType() == cell.PrunedCellType {
		return root.BitsSize() == want.BitsSize() && bytes.Equal(root.Hash(0), want.Hash(0)) &&
			root.Level() == want.Level()
	}
	for i := 0; i < int(root.RefsNum()); i++ {
		ref, err := root.PeekRef(i)
		if err != nil {
			tb.Fatal(err)
		}
		if proofBoundaryHolds(tb, ref, want) {
			return true
		}
	}

	return false
}

// In production the collator's predecessor is read from the store a cell at a
// time, so the cell XLOAD is handed and the cells the size walk descends into
// are placeholders that have not been loaded yet. They have to reach the read
// record all the same: the proof is selected by hash, and a placeholder that
// was recorded under another identity, or not at all, is a boundary on every
// peer.
func TestCollationOverStoreBackedPredecessorProvesItsReads(t *testing.T) {
	contract := address.NewAddress(0, 0, bytes.Repeat([]byte{0x6C}, 32))
	destination := address.NewAddress(0, 0, bytes.Repeat([]byte{0x6D}, 32))

	type scenario struct {
		name string
		init func(t *testing.T) (*tlb.StateInit, *cell.Cell)
	}
	scenarios := []scenario{
		{
			name: "XLOADQ",
			init: func(t *testing.T) (*tlb.StateInit, *cell.Cell) {
				target := proofBoundaryChain(0xD4, 3)
				ops := append(proofBoundaryPrologue(), proofBoundaryFirstDataRef()...)
				ops = append(ops, cellsliceop.XLOADQ().Serialize())
				return &tlb.StateInit{
					Code: proofBoundaryCode(t, ops...),
					Data: cell.BeginCell().MustStoreRef(target).EndCell(),
				}, target
			},
		},
		{
			name: "message size walk",
			init: func(t *testing.T) (*tlb.StateInit, *cell.Cell) {
				subtree := proofBoundaryChain(0xB6, 8)
				message, err := tlb.ToCell(&tlb.InternalMessage{
					IHRDisabled: true,
					SrcAddr:     address.NewAddressNone(),
					DstAddr:     destination,
					Amount:      tlb.FromNanoTONU(1_000_000_000),
					Body:        proofBoundaryBody(subtree),
				})
				if err != nil {
					t.Fatal(err)
				}
				ops := append(proofBoundaryPrologue(), proofBoundaryFirstDataRef()...)
				ops = append(ops,
					stackop.PUSHINT(big.NewInt(0)).Serialize(),
					funcsop.SENDRAWMSG().Serialize(),
				)
				return &tlb.StateInit{
					Code: proofBoundaryCode(t, ops...),
					Data: cell.BeginCell().MustStoreRef(message).EndCell(),
				}, proofBoundaryDescend(t, subtree, 4)
			},
		},
	}

	for _, scenario := range scenarios {
		for _, version := range proofBoundaryVersions {
			t.Run(fmt.Sprintf("%s/version %d", scenario.name, version), func(t *testing.T) {
				init, read := scenario.init(t)
				req := proofBoundaryRequest(t, version, contract, init)

				stored := req
				stored.Previous.State = newAdvLazifier().root(t, req.Previous.State)
				lazy := collateProofBoundaryFixture(t, version, stored)
				lazy.requireComputed(t, contract)
				if _, ok := collatedProofCells(t, lazy.candidate)[read.HashKey()]; !ok {
					t.Fatal("a cell the transaction read is missing from the collated proof")
				}

				// Validated against the resident request on purpose: the proof
				// has to stand on its own, whatever tree it was built from.
				resident := proofBoundaryFixture{request: req, candidate: lazy.candidate}
				if err := resident.verify(t, lazy.candidate); err != nil {
					t.Fatalf("replay on the candidate's own proof: %v", err)
				}
				requireBoundaryRejection(t, resident.verify(t, collatedWithout(t, lazy.candidate, read.HashKey())))
			})
		}
	}
}

// The collator executes on the complete predecessor, where no boundary exists.
// Should one be met anyway, the reference lets VmVirtError leave the
// transaction: collator.cpp catches vm::VmError only, the exception ends the
// do_collate coroutine, and the attempt is a fatal error with no block. The
// same has to hold here for every way a transaction is started — in
// particular an external message must not be written off as "not accepted"
// and dropped, and no transaction computed over the boundary may be shipped.
// The attempts after it, like the reference's, may go without the external.
func TestCollationOverProofBoundaryFails(t *testing.T) {
	contract := address.NewAddress(0, 0, bytes.Repeat([]byte{0x6E}, 32))
	destination := address.NewAddress(0, 0, bytes.Repeat([]byte{0x6F}, 32))

	type scenario struct {
		name string
		init func(t *testing.T) (*tlb.StateInit, *cell.Cell)
	}
	scenarios := []scenario{
		{
			name: "XLOADQ",
			init: func(t *testing.T) (*tlb.StateInit, *cell.Cell) {
				target := proofBoundaryChain(0xD5, 3)
				ops := append(proofBoundaryPrologue(), proofBoundaryFirstDataRef()...)
				ops = append(ops, cellsliceop.XLOADQ().Serialize())
				return &tlb.StateInit{
					Code: proofBoundaryCode(t, ops...),
					Data: cell.BeginCell().MustStoreRef(target).EndCell(),
				}, target
			},
		},
		{
			name: "message size walk",
			init: func(t *testing.T) (*tlb.StateInit, *cell.Cell) {
				subtree := proofBoundaryChain(0xB7, 8)
				message, err := tlb.ToCell(&tlb.InternalMessage{
					IHRDisabled: true,
					SrcAddr:     address.NewAddressNone(),
					DstAddr:     destination,
					Amount:      tlb.FromNanoTONU(1_000_000_000),
					Body:        proofBoundaryBody(subtree),
				})
				if err != nil {
					t.Fatal(err)
				}
				ops := append(proofBoundaryPrologue(), proofBoundaryFirstDataRef()...)
				ops = append(ops,
					stackop.PUSHINT(big.NewInt(0)).Serialize(),
					funcsop.SENDRAWMSG().Serialize(),
				)
				return &tlb.StateInit{
					Code: proofBoundaryCode(t, ops...),
					Data: cell.BeginCell().MustStoreRef(message).EndCell(),
				}, proofBoundaryDescend(t, subtree, 4)
			},
		},
	}

	for _, scenario := range scenarios {
		for _, version := range proofBoundaryVersions {
			t.Run(fmt.Sprintf("%s/version %d", scenario.name, version), func(t *testing.T) {
				init, boundary := scenario.init(t)
				req := proofBoundaryRequest(t, version, contract, init)

				// The whole predecessor but one cell, as a virtualized view.
				proof, err := req.Previous.State.CreateHashUsageProof(func(hash cell.Hash) bool {
					return hash != boundary.HashKey()
				})
				if err != nil {
					t.Fatal(err)
				}
				narrowed, err := unwrapCollatedProof(proof)
				if err != nil {
					t.Fatal(err)
				}
				req.Previous.State = narrowed

				candidate, err := testBuilder().buildShardAttempt(t.Context(), req, collationAttempt{})
				if err == nil || candidate != nil {
					t.Fatalf("collation over a proof boundary produced a block (error %v)", err)
				}
				if code, coded := vmerr.ErrorCode(err); !coded || code != vmerr.CodeVirtualization {
					t.Fatalf("collation failed, but not with the boundary the transaction met: %v", err)
				}

				candidate, err = testBuilder().BuildShard(t.Context(), req)
				if err == nil && candidate.Stats.Transactions != 0 {
					t.Fatalf("a rebuild shipped %d transactions computed over a proof boundary", candidate.Stats.Transactions)
				}
			})
		}
	}
}

// Tick and tock transactions exist on the masterchain only, which a validator
// replays on its complete resident state: collated data carries no masterchain
// state proof to prune. The classification is still the reference's — one
// catch around every kind of transaction — so a boundary met by a tick/tock
// replay is the same rejection, not a local fault to abstain on. The replay is
// driven directly here, over an account view with one cell pruned, because no
// candidate can put a masterchain replay in that position.
func TestSemanticReplayRejectsProofBoundaryInTickTockTransaction(t *testing.T) {
	replay, _ := semanticOrdinaryReplay(t)
	replay.candidate.block.BlockInfo.NotMaster = false

	contract := address.NewAddress(0, 0, bytes.Repeat([]byte{0x70}, 32))
	data := proofBoundaryChain(0xD6, 2)
	init := &tlb.StateInit{
		TickTock: &tlb.TickTock{Tick: true, Tock: true},
		// Opening c4 is the first thing the code does.
		Code: proofBoundaryCode(t, stackop.PUSHCTR(4).Serialize(), cellsliceop.CTOS().Serialize()),
		Data: data,
	}
	root := proofBoundaryShardAccount(t, contract, init, nil, replay.candidate.block.BlockInfo.GenUtime)
	transaction := &tlb.TransactionLean{
		LT:   replay.candidate.block.BlockInfo.StartLt + 1,
		Kind: tlb.TransactionKindTickTock,
	}

	prepare := func(t *testing.T, view *cell.Cell) *tvm.PreparedAccount {
		t.Helper()

		var shardAccount tlb.ShardAccount
		if err := tlb.LoadFromCell(&shardAccount, view.MustBeginParse()); err != nil {
			t.Fatal(err)
		}
		account, err := tvm.PrepareAccount(&shardAccount, contract)
		if err != nil {
			t.Fatal(err)
		}

		return account
	}

	// The control: on the complete account the same replay runs to the end, so
	// what follows is caused by the missing cell and nothing else.
	result, _, err := replay.replayTransaction(prepare(t, root), nil, transaction)
	if err != nil {
		t.Fatalf("tick replay on the complete account: %v", err)
	}
	if result.ExitCode != 0 {
		t.Fatalf("tick replay on the complete account exited with %d", result.ExitCode)
	}

	proof, err := root.CreateHashUsageProof(func(hash cell.Hash) bool { return hash != data.HashKey() })
	if err != nil {
		t.Fatal(err)
	}
	view, err := unwrapCollatedProof(proof)
	if err != nil {
		t.Fatal(err)
	}
	for _, tock := range []bool{false, true} {
		transaction.IsTock = tock
		result, _, err = replay.replayTransaction(prepare(t, view), nil, transaction)
		if result != nil {
			t.Fatalf("replay over a boundary returned a transaction (tock=%v)", tock)
		}
		requireBoundaryRejection(t, err)
	}
}

// proofBoundaryReferencedMessage is an internal message whose StateInit and
// body are both references, written out field by field because the encoder
// keeps a part in the message cell whenever it fits.
func proofBoundaryReferencedMessage(destination *address.Address, stateInit, body *cell.Cell) *cell.Cell {
	return cell.BeginCell().
		MustStoreUInt(0b0100, 4). // int_msg_info, ihr_disabled
		MustStoreUInt(0b00, 2).   // src: addr_none
		MustStoreAddr(destination).
		MustStoreBigCoins(new(big.Int).SetUint64(1_000_000_000)).
		MustStoreDict(nil).
		MustStoreBigCoins(new(big.Int)). // extra_flags
		MustStoreBigCoins(new(big.Int)). // fwd_fee
		MustStoreUInt(0, 64+32).         // created_lt, created_at
		MustStoreUInt(0b11, 2).          // init: just, by reference
		MustStoreRef(stateInit).
		MustStoreBoolBit(true). // body: by reference
		MustStoreRef(body).
		EndCell()
}

// Before a message is sized it is parsed: the action phase loads its root,
// then a referenced StateInit, then a referenced body, to see that each is a
// cell of the right kind. None of the three is opened by the code that hands
// the message to SENDRAWMSG, so the action phase is their only reader. A proof
// without one of them used to read as a message that cannot be sent — failing
// the action phase, or with mode 2 silently dropping the send — and the replay
// completed a transaction no full node computes.
//
// The message root is rejected one step earlier here. Its parent, the data
// root, is read by the code, so the state update of the candidate spells the
// message root out, and applying that update to a proof without it fails
// before the replay starts. What the replay itself does with a pruned message
// root is pinned in the emulator (TestEmulateTransactionStoredMessageProofBoundaryIsFatal).
func TestProofBackedReplayRejectsPrunedOutboundMessageParts(t *testing.T) {
	contract := address.NewAddress(0, 0, bytes.Repeat([]byte{0x6B}, 32))
	destination := address.NewAddress(0, 0, bytes.Repeat([]byte{0x6C}, 32))

	stateInit, err := tlb.ToCell(&tlb.StateInit{
		Code: proofBoundaryChain(0xD1, 1),
		Data: proofBoundaryChain(0xD2, 1),
	})
	if err != nil {
		t.Fatal(err)
	}
	body := proofBoundaryChain(0xD3, 2)
	message := proofBoundaryReferencedMessage(destination, stateInit, body)
	parts := []struct {
		name string
		root *cell.Cell
		// replayed is false for a cell the candidate's state update names.
		replayed bool
	}{
		{name: "message root", root: message},
		{name: "referenced state init", root: stateInit, replayed: true},
		{name: "referenced body", root: body, replayed: true},
	}

	for _, mode := range []int64{0, 2} {
		for _, version := range proofBoundaryVersions {
			t.Run(fmt.Sprintf("mode %d/version %d", mode, version), func(t *testing.T) {
				ops := append(proofBoundaryPrologue(), proofBoundaryFirstDataRef()...)
				ops = append(ops,
					stackop.PUSHINT(big.NewInt(mode)).Serialize(),
					funcsop.SENDRAWMSG().Serialize(),
				)
				req := proofBoundaryRequest(t, version, contract, &tlb.StateInit{
					Code: proofBoundaryCode(t, ops...),
					Data: cell.BeginCell().MustStoreRef(message).EndCell(),
				})
				deliverProofBoundaryMessages(&req)
				fixture := collateProofBoundaryFixture(t, version, req)
				action := fixture.requireComputed(t, contract).ActionPhase
				if action == nil || !action.Success || action.MessagesCreated != 1 || action.SkippedActions != 0 {
					t.Fatalf("fixture transaction did not send its message: %+v", action)
				}
				if err := fixture.verify(t, fixture.candidate); err != nil {
					t.Fatalf("replay on the candidate's own proof: %v", err)
				}

				carried := collatedProofCells(t, fixture.candidate)
				for _, part := range parts {
					if _, ok := carried[part.root.HashKey()]; !ok {
						t.Fatalf("the %s is missing from the collated proof", part.name)
					}
					err := fixture.verify(t, collatedWithout(t, fixture.candidate, part.root.HashKey()))
					if part.replayed {
						requireBoundaryRejection(t, err)
						continue
					}
					if !errors.Is(err, ErrInvalidInput) || errors.Is(err, ErrSemanticExecution) {
						t.Fatalf("a candidate whose proof omits the %s was not rejected as invalid: %v", part.name, err)
					}
				}
			})
		}
	}
}

// An account whose storage usage is not on record has it counted from the
// whole state by the transaction (Transaction::compute_state: storage_used
// cells above 25 with no storage dictionary hash), and that count loads every
// cell. The code here reads nothing of its data, so the count is the only
// reader the data has. A pruned cell used to be counted as a leaf.
//
// The count is done by two walks in turn: a bounded one that settles a small
// state without building the storage dictionary, and gives up after 48 cells,
// and the one that builds the dictionary. The first pruned cell is within
// reach of the bounded walk, the second only of the full one.
func TestProofBackedReplayRejectsPrunedCellOfStorageRecount(t *testing.T) {
	contract := address.NewAddress(0, 0, bytes.Repeat([]byte{0x71}, 32))

	for _, version := range proofBoundaryVersions {
		t.Run(fmt.Sprintf("version %d", version), func(t *testing.T) {
			data := proofBoundaryChain(0xC1, 80)
			code := proofBoundaryCode(t, proofBoundaryPrologue()...)

			req := emptyCandidateRequest(t)
			req.Masterchain.Config = testConfigAtGlobalVersion(t, req.Masterchain.Config, version)
			req.Masterchain.Groups.ConfigRootHash = req.Masterchain.Config.execution.Root().HashKey()
			accounts, err := tlb.NewShardAccountsAugDict()
			if err != nil {
				t.Fatal(err)
			}
			key := cell.BeginCell().MustStoreSlice(contract.Data(), 256).EndCell()
			account := executionReadShardAccount(t, contract, code, cell.BeginCell().MustStoreRef(data).EndCell(), req.Header.GenUtime)
			if err = accounts.Set(key, account); err != nil {
				t.Fatal(err)
			}
			req.Previous.State = stateWithAccounts(t, req.Previous.State, accounts)
			req = advanceCandidateRequest(t, req)
			req.Masterchain.Config.capabilities |= capFullCollatedData
			attachFullCollatedTestNeighbors(t, &req)
			external, err := tlb.ToCell(&tlb.ExternalMessage{DstAddr: contract, Body: cell.BeginCell().EndCell()})
			if err != nil {
				t.Fatal(err)
			}
			req.Externals = []ExternalInput{externalInput(t, external)}

			fixture := collateProofBoundaryFixture(t, version, req)
			fixture.requireComputed(t, contract)
			if err = fixture.verify(t, fixture.candidate); err != nil {
				t.Fatalf("replay on the candidate's own proof: %v", err)
			}

			carried := collatedProofCells(t, fixture.candidate)
			for _, depth := range []int{20, 60} {
				deep := proofBoundaryDescend(t, data, depth)
				if _, ok := carried[deep.HashKey()]; !ok {
					t.Fatalf("cell %d of the recounted data is missing from the collated proof", depth)
				}
				requireBoundaryRejection(t, fixture.verify(t, collatedWithout(t, fixture.candidate, deep.HashKey())))
			}
		})
	}
}

// proofBoundaryDictionaryNodes lists the nodes of a dictionary, a node before
// its subtrees. It is for dictionaries whose leaves hold at most one
// reference, so a node with two is a fork.
func proofBoundaryDictionaryNodes(tb testing.TB, root *cell.Cell) []*cell.Cell {
	tb.Helper()

	nodes := []*cell.Cell{root}
	if root.RefsNum() != 2 {
		return nodes
	}
	for i := range 2 {
		child, err := root.PeekRef(i)
		if err != nil {
			tb.Fatal(err)
		}
		nodes = append(nodes, proofBoundaryDictionaryNodes(tb, child)...)
	}

	return nodes
}

func proofBoundaryCurrencies(tb testing.TB, amount uint64, ids ...uint64) *cell.Dictionary {
	tb.Helper()

	dict := cell.NewDict(32)
	for _, id := range ids {
		key := cell.BeginCell().MustStoreUInt(id, 32).EndCell()
		if err := dict.Set(key, cell.BeginCell().MustStoreVarUInt(amount, 32).EndCell()); err != nil {
			tb.Fatal(err)
		}
	}

	return dict
}

// proofBoundarySendStoredOps sends the first reference of the data with the
// given mode, without opening it.
func proofBoundarySendStoredOps(mode int64) []*cell.Builder {
	ops := append(proofBoundaryPrologue(), proofBoundaryFirstDataRef()...)

	return append(ops,
		stackop.PUSHINT(big.NewInt(mode)).Serialize(),
		funcsop.SENDRAWMSG().Serialize(),
	)
}

// requireEveryNodeIsABoundary asserts the candidate's own proof carries every
// one of nodes, and that a proof without any single one of them is rejected by
// the boundary the replay meets there.
func (f proofBoundaryFixture) requireEveryNodeIsABoundary(t *testing.T, what string, nodes []*cell.Cell) {
	t.Helper()

	carried := collatedProofCells(t, f.candidate)
	for i, node := range nodes {
		if _, ok := carried[node.HashKey()]; !ok {
			t.Fatalf("%s node %d is missing from the collated proof", what, i)
		}
		requireBoundaryRejection(t, f.verify(t, collatedWithout(t, f.candidate, node.HashKey())))
	}
}

// Below global version 18 the libraries of an out_msg StateInit are validated
// when the message is sent: the action phase walks the library dictionary node
// by node (validate_message_relaxed_libs) before it looks at anything else of
// the message. A proof without one of those nodes used to read as a message
// with invalid libraries — failing the action phase with code 34, or with mode
// 2 silently dropping the send — and the replay completed a transaction no
// full node computes.
func TestProofBackedReplayRejectsPrunedOutboundMessageLibraries(t *testing.T) {
	contract := address.NewAddress(0, 0, bytes.Repeat([]byte{0x72}, 32))
	destination := address.NewAddress(0, 0, bytes.Repeat([]byte{0x73}, 32))

	libraries := proofBoundaryLibraries(t,
		proofBoundaryChain(0xA1, 0),
		proofBoundaryChain(0xA2, 0),
		proofBoundaryChain(0xA3, 0),
	)
	stateInit, err := tlb.ToCell(&tlb.StateInit{
		Code: proofBoundaryChain(0xD1, 1),
		Data: proofBoundaryChain(0xD2, 1),
		Lib:  libraries,
	})
	if err != nil {
		t.Fatal(err)
	}
	message := proofBoundaryReferencedMessage(destination, stateInit, proofBoundaryChain(0xD3, 1))
	nodes := proofBoundaryDictionaryNodes(t, libraries.AsCell())
	if len(nodes) != 5 {
		t.Fatalf("the library dictionary has %d nodes, want a root, an inner fork and three leaves", len(nodes))
	}

	for _, mode := range []int64{0, 2} {
		for _, version := range []uint32{14, 17} {
			t.Run(fmt.Sprintf("mode %d/version %d", mode, version), func(t *testing.T) {
				fixture := buildProofBoundaryFixture(t, version, contract, &tlb.StateInit{
					Code: proofBoundaryCode(t, proofBoundarySendStoredOps(mode)...),
					Data: cell.BeginCell().MustStoreRef(message).EndCell(),
				})
				action := fixture.requireComputed(t, contract).ActionPhase
				if action == nil || !action.Success || action.MessagesCreated != 1 || action.SkippedActions != 0 {
					t.Fatalf("fixture transaction did not send its message: %+v", action)
				}
				if err := fixture.verify(t, fixture.candidate); err != nil {
					t.Fatalf("replay on the candidate's own proof: %v", err)
				}

				fixture.requireEveryNodeIsABoundary(t, "library dictionary", nodes)
			})
		}
	}
}

// Since global version 18 the extra currencies of an out_msg are opaque to the
// validation of the message and are walked by a dictionary filter when the
// message is sent (CurrencyCollection::validate_normalize_extra_currencies).
// The filter loads every node it visits. A proof without one of them used to
// read as an invalid dictionary — failing the action phase with code 44, or
// with mode 2 silently dropping the send — where the account, which holds the
// currencies, sends the message on the full state.
//
// The message is queued here, so the check of new queue entries, which runs
// before the replay as in the reference, meets the missing node first. The
// filter itself is pinned in the emulator
// (TestEmulateTransactionStoredMessageExtraCurrencyDictionaryProofBoundary).
func TestProofBackedReplayRejectsPrunedOutboundMessageExtraCurrencies(t *testing.T) {
	contract := address.NewAddress(0, 0, bytes.Repeat([]byte{0x74}, 32))
	destination := address.NewAddress(0, 0, bytes.Repeat([]byte{0x75}, 32))

	sent := proofBoundaryCurrencies(t, 5, 3, 4)
	message, err := tlb.ToCell(&tlb.InternalMessage{
		IHRDisabled:     true,
		SrcAddr:         address.NewAddressNone(),
		DstAddr:         destination,
		Amount:          tlb.FromNanoTONU(1_000_000_000),
		ExtraCurrencies: sent,
		Body:            cell.BeginCell().MustStoreUInt(1, 8).EndCell(),
	})
	if err != nil {
		t.Fatal(err)
	}
	nodes := proofBoundaryDictionaryNodes(t, sent.AsCell())
	if len(nodes) != 3 {
		t.Fatalf("the extra-currency dictionary has %d nodes, want a fork and two leaves", len(nodes))
	}

	for _, mode := range []int64{0, 2} {
		for _, version := range []uint32{classicBlockVersion, compactStateUpdateVersion} {
			t.Run(fmt.Sprintf("mode %d/version %d", mode, version), func(t *testing.T) {
				req := proofBoundaryContractRequest(t, version, proofBoundaryContract{
					address: contract,
					init: &tlb.StateInit{
						Code: proofBoundaryCode(t, proofBoundarySendStoredOps(mode)...),
						Data: cell.BeginCell().MustStoreRef(message).EndCell(),
					},
					extra: proofBoundaryCurrencies(t, 1_000_000, 3, 4),
				})
				fixture := collateProofBoundaryFixture(t, version, req)
				action := fixture.requireComputed(t, contract).ActionPhase
				if action == nil || !action.Success || action.MessagesCreated != 1 || action.SkippedActions != 0 {
					t.Fatalf("fixture transaction did not send its message: %+v", action)
				}
				if err := fixture.verify(t, fixture.candidate); err != nil {
					t.Fatalf("replay on the candidate's own proof: %v", err)
				}

				for i, node := range nodes {
					err := fixture.verify(t, collatedWithout(t, fixture.candidate, node.HashKey()))
					if !errors.Is(err, ErrInvalidInput) || errors.Is(err, ErrSemanticExecution) ||
						!strings.Contains(err.Error(), "not covered by the proof") {
						t.Fatalf("a candidate whose proof omits currency node %d = %v, want the queue entry rejected", i, err)
					}
				}
			})
		}
	}
}

// proofBoundaryDictionaryCut is a dictionary node to cut out of a collated
// proof. replayed is false for a node the candidate's state update names: a
// proof without it fails the application of that update, one step before the
// replay.
type proofBoundaryDictionaryCut struct {
	name     string
	node     *cell.Cell
	replayed bool
}

// change_library removes a library with a dictionary delete over the account's
// library dictionary (Transaction::try_action_change_library). The delete
// loads the nodes on the path of the key and the sibling it merges into the
// parent, and nothing else of the transaction reads them before it. A proof
// without one of them used to read as a dictionary error — failing the action
// phase with code 42 — where the full state removes the library.
//
// The forks of the path and the merged sibling are replaced in the new state,
// so the state update of the candidate spells them out and a proof without one
// is rejected before the replay starts. The leaf that is removed is named by
// nothing but the delete: what the replay does at a boundary shows there. The
// other nodes are pinned in the emulator
// (TestTransactionChangeLibraryDictionaryProofBoundary).
//
// Below global version 15 any account may change its libraries; since then
// only a special one, and a masterchain block carries no state proof.
func TestProofBackedReplayRejectsPrunedLibraryDictionaryOfChangeLibrary(t *testing.T) {
	const version = 14

	contract := address.NewAddress(0, 0, bytes.Repeat([]byte{0x76}, 32))
	libraries := []*cell.Cell{
		proofBoundaryChain(0xA1, 1),
		proofBoundaryChain(0xA2, 1),
		proofBoundaryChain(0xA3, 1),
		proofBoundaryChain(0xA4, 1),
	}
	removed := libraries[2]
	dict := proofBoundaryLibraries(t, libraries...)
	ops := append(proofBoundaryPrologue(),
		stackop.PUSHINT(new(big.Int).SetBytes(removed.Hash())).Serialize(),
		stackop.PUSHINT(big.NewInt(0)).Serialize(),
		funcsop.CHANGELIB().Serialize(),
	)

	fixture := buildProofBoundaryFixture(t, version, contract, &tlb.StateInit{
		Code: proofBoundaryCode(t, ops...),
		Data: cell.BeginCell().EndCell(),
		Lib:  dict,
	})
	action := fixture.requireComputed(t, contract).ActionPhase
	if action == nil || !action.Success || action.SpecActions != 1 {
		t.Fatalf("fixture transaction did not remove its library: %+v", action)
	}
	if err := fixture.verify(t, fixture.candidate); err != nil {
		t.Fatalf("replay on the candidate's own proof: %v", err)
	}

	// The path of the delete is every dictionary node from the root down to
	// the leaf that holds the library.
	var path []*cell.Cell
	node := dict.AsCell()
	for node.HashKey() != removed.HashKey() {
		path = append(path, node)
		var next *cell.Cell
		for i := 0; i < int(node.RefsNum()); i++ {
			ref, err := node.PeekRef(i)
			if err != nil {
				t.Fatal(err)
			}
			if proofBoundaryReaches(t, ref, removed.HashKey()) {
				next = ref
			}
		}
		if next == nil {
			t.Fatal("the library dictionary does not hold the library under test")
		}
		node = next
	}
	if len(path) < 2 {
		t.Fatalf("the delete path has %d dictionary nodes; the fixture needs a fork above the leaf", len(path))
	}

	forks, leaf := path[:len(path)-1], path[len(path)-1]
	cuts := []proofBoundaryDictionaryCut{{name: "leaf of the removed library", node: leaf, replayed: true}}
	for depth, fork := range forks {
		cuts = append(cuts, proofBoundaryDictionaryCut{name: fmt.Sprintf("fork %d of the path", depth), node: fork})
	}
	// The leaf's sibling under the last fork is merged into that fork's edge.
	last := forks[len(forks)-1]
	for i := 0; i < int(last.RefsNum()); i++ {
		ref, err := last.PeekRef(i)
		if err != nil {
			t.Fatal(err)
		}
		if ref.HashKey() != leaf.HashKey() {
			cuts = append(cuts, proofBoundaryDictionaryCut{name: "merged sibling", node: ref})
		}
	}

	carried := collatedProofCells(t, fixture.candidate)
	for _, cut := range cuts {
		t.Run(cut.name, func(t *testing.T) {
			if _, ok := carried[cut.node.HashKey()]; !ok {
				t.Fatal("the node is missing from the collated proof")
			}
			err := fixture.verify(t, collatedWithout(t, fixture.candidate, cut.node.HashKey()))
			if cut.replayed {
				requireBoundaryRejection(t, err)

				return
			}
			if !errors.Is(err, ErrInvalidInput) || errors.Is(err, ErrSemanticExecution) {
				t.Fatalf("a candidate whose proof omits the node was not rejected as invalid: %v", err)
			}
		})
	}
}

// A change of libraries is checked against the state limits even when a later
// action fails the phase, because the change stays (enforce_state_limits on the
// error path of Transaction::prepare_action_phase). The check reads the
// libraries the contract left alone too, so a proof without a cell of one is
// incomplete: the candidate is rejected, and the replay never builds a
// transaction from the half-finished action phase.
func TestProofBackedReplayRejectsPrunedLibraryOfFailedActionPhase(t *testing.T) {
	const version = 14

	contract := address.NewAddress(0, 0, bytes.Repeat([]byte{0x76}, 32))
	removed, kept := proofBoundaryChain(0xA1, 2), proofBoundaryChain(0xA2, 2)
	ops := append(proofBoundaryPrologue(),
		stackop.PUSHINT(new(big.Int).SetBytes(removed.Hash())).Serialize(),
		stackop.PUSHINT(big.NewInt(0)).Serialize(),
		funcsop.CHANGELIB().Serialize(),
		// More than the account holds.
		stackop.PUSHINT(new(big.Int).SetUint64(900_000_000_000)).Serialize(),
		stackop.PUSHINT(big.NewInt(0)).Serialize(),
		funcsop.RAWRESERVE().Serialize(),
	)

	fixture := buildProofBoundaryFixture(t, version, contract, &tlb.StateInit{
		Code: proofBoundaryCode(t, ops...),
		Data: cell.BeginCell().EndCell(),
		Lib:  proofBoundaryLibraries(t, removed, kept),
	})
	action := fixture.requireComputed(t, contract).ActionPhase
	if action == nil || action.Success || action.ResultCode != 37 || action.SpecActions != 1 {
		t.Fatalf("fixture transaction did not fail its reserve after removing a library: %+v", action)
	}
	if err := fixture.verify(t, fixture.candidate); err != nil {
		t.Fatalf("replay on the candidate's own proof: %v", err)
	}

	cut := proofBoundaryDescend(t, kept, 1).HashKey()
	if _, ok := collatedProofCells(t, fixture.candidate)[cut]; !ok {
		t.Fatal("the cell of the kept library is missing from the collated proof")
	}
	requireBoundaryRejection(t, fixture.verify(t, collatedWithout(t, fixture.candidate, cut)))
}
