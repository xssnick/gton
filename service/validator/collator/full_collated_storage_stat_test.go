package collator

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/xssnick/tonutils-go/address"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm"
	"github.com/xssnick/tonutils-go/tvm/cell"

	"github.com/xssnick/gton/service/validator/msgpool"
)

// statOracleEnv names a stat-oracle binary built from the C++ node; its source
// is tvm/testdata/stat-oracle/stat-oracle.cpp of tonutils-go.
const statOracleEnv = "GTON_STAT_ORACLE"

// Operations of storageStatContract.
const (
	storageStatStore     = 1  // store the referenced cell as data
	storageStatIncrement = 2  // count up in data, keep its subtree
	storageStatDrop      = 3  // count up in data, drop its subtree
	storageStatDestroy   = 4  // destroy the account
	storageStatRedeploy  = 99 // another account deploys the destroyed one again
)

// Several transactions of one account in one block share its storage stat. What
// an earlier one learned about the dictionary decides which cells a later one
// reads, so a collator and a validator that carry it differently refuse each
// other's blocks: the proofs lack what the other side asks for.
func TestFullCollatedStorageStatLivesThroughTheBlock(t *testing.T) {
	seeds := uint64(1)
	if os.Getenv(statOracleEnv) != "" {
		seeds = 10
	}

	for _, scenario := range []struct {
		name string
		ops  []int
	}{
		{"destroy, redeploy", []int{storageStatDestroy, storageStatRedeploy}},
		{"rewrite, rewrite, drop", []int{storageStatIncrement, storageStatIncrement, storageStatDrop}},
		{"rewrite, drop", []int{storageStatIncrement, storageStatDrop}},
		{"drop, drop", []int{storageStatDrop, storageStatDrop}},
		{"rewrite, destroy, redeploy", []int{storageStatIncrement, storageStatDestroy, storageStatRedeploy}},
	} {
		for _, version := range []uint32{15, 18, compactStateUpdateVersion} {
			t.Run(fmt.Sprintf("%s/GV%d", scenario.name, version), func(t *testing.T) {
				for seed := range seeds {
					testFullCollatedStorageStat(t, version, seed+1, scenario.ops)
				}
			})
		}
	}
}

func testFullCollatedStorageStat(t *testing.T, version uint32, seed uint64, ops []int) {
	t.Helper()

	code := storageStatContract(storageStatChain(20, 2*seed))
	initData := cell.BeginCell().MustStoreUInt(seed, 32).EndCell()
	stateInit := cell.BeginCell().MustStoreUInt(0, 2).MustStoreMaybeRef(code).MustStoreMaybeRef(initData).MustStoreUInt(0, 1).EndCell()
	addr := address.NewAddress(0, 0, stateInit.Hash())
	deployer := address.NewAddress(0, 0, bytes.Repeat([]byte{0x72}, 32))

	var sequence uint64
	external := func(to *address.Address, op uint64, ref *cell.Cell) ExternalInput {
		sequence++
		body := cell.BeginCell().MustStoreUInt(op, 8).MustStoreUInt(sequence, 32)
		if ref != nil {
			body.MustStoreRef(ref)
		}
		message, err := tlb.ToCell(&tlb.ExternalMessage{DstAddr: to, Body: body.EndCell()})
		if err != nil {
			t.Fatal(err)
		}
		return externalInput(t, message)
	}

	// The first block makes the executor write the storage usage and the
	// dictionary hash of the account.
	req := emptyCandidateRequest(t)
	req.Previous.State = stateWithAccounts(t, req.Previous.State, activeContracts(t, req.Header.GenUtime,
		activeContract{address: addr, code: code, balance: 100_000_000_000},
		activeContract{address: deployer, code: code, balance: 100_000_000_000},
	))
	subtree := storageStatChain(21, 2*seed+1)
	data := cell.BeginCell().MustStoreUInt(5, 32).MustStoreRef(subtree).EndCell()
	req.Externals = []ExternalInput{external(addr, storageStatStore, data)}
	req = advanceCandidateRequest(t, req)
	dictHash := assertSharedStorageDict(t, req, addr)

	req.Masterchain.Config.capabilities |= capFullCollatedData
	req.Masterchain.Config.globalVersion = version
	attachFullCollatedTestNeighbors(t, &req)
	req.Externals = nil
	req.Internals = &msgpool.Cut{}
	for _, op := range ops {
		switch op {
		case storageStatRedeploy:
			req.Externals = append(req.Externals, external(deployer, 9, storageStatMessage(addr, 2_000_000_000, stateInit)))
		case storageStatDestroy:
			sink := address.NewAddress(0, 0, bytes.Repeat([]byte{0x33}, 32))
			req.Externals = append(req.Externals, external(addr, storageStatDestroy, storageStatMessage(sink, 0, nil)))
		default:
			req.Externals = append(req.Externals, external(addr, uint64(op), nil))
		}
	}

	candidate, err := testBuilder().BuildShard(context.Background(), req)
	if err != nil {
		t.Fatalf("seed %d: collate: %v", seed, err)
	}
	transactions := storageStatTransactions(t, candidate, addr)
	if len(transactions) != len(ops) {
		t.Fatalf("seed %d: the account has %d transactions, want %d", seed, len(transactions), len(ops))
	}
	var state tlb.ShardStateUnsplit
	if err = parseExact(&state, candidate.State); err != nil {
		t.Fatal(err)
	}
	account, _, err := semanticLoadAccount(state.Accounts.ShardAccounts, [32]byte(addr.Data()))
	if err != nil {
		t.Fatal(err)
	}
	if prepared, prepareErr := tvm.PrepareAccount(account, addr); prepareErr != nil || prepared.State().Status != tlb.AccountStatusActive {
		t.Fatalf("seed %d: the account does not end active: %v", seed, prepareErr)
	}

	verification := shardVerificationRequest(req, candidate)
	verification.Neighbors = collatedNeighborQueues(t, req, candidate)
	verification.NeighborShardEndLT = req.NeighborShardEndLT
	verification.Semantics = NewSemanticVerifier(tvm.NewTVM())
	if err = verifyShardCandidateForTest(context.Background(), verification); err != nil {
		t.Errorf("seed %d: Go refuses the candidate: %v", seed, err)
	}

	// Every scenario ends without the original subtree. Removing it asks the
	// dictionary for the reference count of each cell, also when the account was
	// destroyed in between: its stat outlives it.
	shipped := collatedAccountStorageProofs(t, candidate)[dictHash]
	if shipped == nil {
		t.Fatalf("seed %d: the candidate carries no storage dictionary proof", seed)
	}
	for c := subtree; ; c = c.MustPeekRef(0) {
		if _, err = shipped.AsDict(256).LoadValueByBytesKey(c.Hash()); err != nil {
			t.Fatalf("seed %d: the dictionary proof cannot serve cell %x of the removed subtree: %v", seed, c.Hash(), err)
		}
		if c.RefsNum() == 0 {
			break
		}
	}

	if oracle := os.Getenv(statOracleEnv); oracle != "" {
		assertReferenceReplaysAccount(t, oracle, req, candidate, addr, shipped, transactions)
	}
}

// storageStatContract accepts every external message and runs the operation in
// its first byte. The unused reference carries the state over the
// storage-dictionary threshold.
func storageStatContract(ballast *cell.Cell) *cell.Cell {
	const increment, drop = "ED44D0D31FD43001A4C8CB1FCCC9ED54", "ED44D0D31F30A4C8CB1FC9ED54"
	code := "30F800D307D31F3101"
	for op, body := range []string{
		"3030",
		"30D430ED54",
		"3030" + increment,
		"3030" + drop,
		"30D4308100A0FB00" + increment,
	} {
		code += fmt.Sprintf("20C00%d8E%02X%sE0", op, len(body)/2, body)
	}
	// Any other operation sends the referenced message.
	raw, err := hex.DecodeString(code + "30D43071FB00DB30")
	if err != nil {
		panic(err)
	}
	return cell.BeginCell().MustStoreSlice(raw, uint(len(raw)*8)).MustStoreRef(ballast).EndCell()
}

func storageStatChain(n int, tag uint64) *cell.Cell {
	var c *cell.Cell
	for i := range n {
		builder := cell.BeginCell().MustStoreUInt(tag*1000+uint64(i), 64).MustStoreUInt(tag, 64)
		if c != nil {
			builder.MustStoreRef(c)
		}
		c = builder.EndCell()
	}
	return c
}

func storageStatMessage(to *address.Address, amount uint64, stateInit *cell.Cell) *cell.Cell {
	message := cell.BeginCell().MustStoreUInt(0b0100, 4).MustStoreUInt(0, 2).MustStoreAddr(to).MustStoreCoins(amount).
		MustStoreBoolBit(false).MustStoreCoins(0).MustStoreCoins(0).MustStoreUInt(0, 64).MustStoreUInt(0, 32)
	if stateInit != nil {
		message.MustStoreUInt(0b11, 2).MustStoreRef(stateInit)
	} else {
		message.MustStoreUInt(0, 1)
	}
	// The body is the idle operation 0 with a zero sequence number.
	return message.MustStoreUInt(0, 1).MustStoreUInt(0, 40).EndCell()
}

// assertReferenceReplaysAccount replays the account in the C++ node from the
// proofs the candidate ships.
func assertReferenceReplaysAccount(
	t *testing.T,
	oracle string,
	req ShardRequest,
	candidate *Candidate,
	addr *address.Address,
	shipped *cell.Cell,
	transactions []accountTransaction,
) {
	t.Helper()

	account, _, err := semanticLoadAccount(loadPreviousShardState(t, req).Accounts.ShardAccounts, [32]byte(addr.Data()))
	if err != nil {
		t.Fatal(err)
	}
	shardAccount, err := tlb.ToCell(account)
	if err != nil {
		t.Fatal(err)
	}

	collated, err := verifyCollatedData(candidate, nil, req.Header.GenUtime)
	if err != nil {
		t.Fatal(err)
	}
	state, err := collatedStateRoot(&collated, req.Previous.ID)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := tvm.PrepareAccount(account, addr)
	if err != nil {
		t.Fatal(err)
	}
	blockContext, err := req.Masterchain.Config.execution.NewBlockContext(tvm.BlockOptions{
		Now: req.Header.GenUtime, RandSeed: make([]byte, 32),
	})
	if err != nil {
		t.Fatal(err)
	}
	dict, err := blockContext.ComputeAccountStorageStat(prepared)
	if err != nil {
		t.Fatal(err)
	}

	boc := func(root *cell.Cell) string { return base64.StdEncoding.EncodeToString(root.ToBOC()) }
	config, err := os.ReadFile("../../testdata/blockchain_config_mainnet.boc")
	if err != nil {
		t.Fatal(err)
	}
	var input strings.Builder
	fmt.Fprintf(&input, "config %s\nnow %d\nlt %d\nseed %x\naddr %x\naccount %s\ndict %s\n",
		base64.StdEncoding.EncodeToString(config), req.Header.GenUtime, transactions[0].startLT, make([]byte, 32), addr.Data(),
		boc(storageStatProof(t, shardAccount, state)), boc(storageStatProof(t, dict, shipped)))
	for _, item := range transactions {
		var transaction tlb.TransactionLean
		if err = parseSemanticTransaction(&transaction, item.root); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&input, "msg %s\n", boc(transaction.InMsg))
	}

	cmd := exec.Command(oracle, "validate")
	cmd.Stdin = strings.NewReader(input.String())
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("stat oracle: %v: %s", err, output)
	}
	if !strings.Contains(string(output), "\nOK") {
		t.Errorf("C++ refuses the candidate: %s", output)
	}
	for i, item := range transactions {
		if !strings.Contains(string(output), fmt.Sprintf("TX %d %X", i, item.root.Hash())) {
			t.Errorf("transaction %d %X differs from C++: %s", i, item.root.Hash(), output)
		}
	}
}

// storageStatProof proves the cells of root that are present in the virtual tree
// proven, which holds root or a part of it.
func storageStatProof(t *testing.T, root, proven *cell.Cell) *cell.Cell {
	t.Helper()

	present := map[cell.Hash]bool{root.HashKey(): true}
	seen := map[*cell.Cell]bool{}
	var walk func(*cell.Cell)
	walk = func(c *cell.Cell) {
		if seen[c] || c.GetType() == cell.PrunedCellType {
			return
		}
		seen[c] = true
		present[c.HashKey(0)] = true
		for i := range int(c.RefsNum()) {
			walk(c.MustPeekRef(i))
		}
	}
	walk(proven)

	proof, err := root.CreateHashUsageProof(func(hash cell.Hash) bool { return present[hash] })
	if err != nil {
		t.Fatal(err)
	}
	return proof
}

func storageStatTransactions(t *testing.T, candidate *Candidate, addr *address.Address) []accountTransaction {
	t.Helper()

	var block tlb.Block
	if err := parseExact(&block, candidateBlock(t, candidate)); err != nil {
		t.Fatal(err)
	}
	var blocks tlb.ShardAccountBlocks
	if err := parseExact(&blocks, block.Extra.ShardAccountBlocks); err != nil {
		t.Fatal(err)
	}
	value, err := blocks.Accounts.LoadValue(accountBlockKeyCell([32]byte(addr.Data())))
	if err != nil {
		t.Fatal(err)
	}
	var accountBlock tlb.AccountBlock
	if err = loadExactSlice(&accountBlock, value); err != nil {
		t.Fatal(err)
	}
	return accountBlockTransactionPairs(t, accountBlock)
}
