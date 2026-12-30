package liteserver

import (
	"bytes"
	"context"
	"math/big"
	"strings"
	"testing"

	"github.com/xssnick/gton/service/blockproof"
	"github.com/xssnick/gton/service/liveview"
	"github.com/xssnick/gton/service/storage"

	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
	funcsop "github.com/xssnick/tonutils-go/tvm/op/funcs"
	stackop "github.com/xssnick/tonutils-go/tvm/op/stack"
	tupleop "github.com/xssnick/tonutils-go/tvm/op/tuple"
)

type runMethodFixture struct {
	code        *cell.Cell
	data        *cell.Cell
	accountLibs []*cell.Cell
	version     uint32
	methodID    uint64
}

func (f runMethodFixture) run(t *testing.T, mode uint32) any {
	t.Helper()

	accountID := bytes.Repeat([]byte{0x3b}, 32)
	base := ton.BlockIDExt{Workchain: masterchainID, Shard: masterchainShard, SeqNo: 17}
	stateRoot, _ := testMasterStateWithActiveAccountLibrarySets(t, base, accountID, f.code, f.data, nil, f.accountLibs, f.version)
	id, blockRoot := testBlockForState(t, masterchainID, masterchainShard, base.SeqNo, stateRoot)
	store := &fakeStore{
		blocks: map[storage.BlockRootHash][]byte{
			storage.BlockKey(id): testBlockBOC(blockRoot),
		},
		blockStates: map[storage.BlockRootHash]*storage.BlockState{
			storage.BlockKey(id): {Block: id, StateRootHash: stateRoot.Hash(0), Cell: stateRoot},
		},
	}

	return testServer(store).handleQuery(context.Background(), ton.RunSmcMethod{
		Mode:     mode,
		ID:       blockproof.CloneBlockID(id),
		Account:  ton.AccountID{Workchain: masterchainID, ID: accountID},
		MethodID: f.methodID,
	})
}

func runMethodResultTop(t *testing.T, resp any) any {
	t.Helper()

	result, ok := resp.(ton.RunMethodResult)
	if !ok {
		t.Fatalf("response = %+v, want ton.RunMethodResult", resp)
	}
	if result.ExitCode != 0 || result.Result == nil {
		t.Fatalf("exit code = %d, result = %v", result.ExitCode, result.Result)
	}

	var stack tlb.Stack
	if err := stack.LoadFromCell(result.Result.MustBeginParse()); err != nil {
		t.Fatalf("load result stack: %v", err)
	}
	// A decoded stack pops from the bottom of the VM stack.
	var top any
	for stack.Depth() > 0 {
		var err error
		if top, err = stack.Pop(); err != nil {
			t.Fatalf("pop result: %v", err)
		}
	}
	return top
}

func requireRunMethodInt(t *testing.T, resp any, want int64) {
	t.Helper()

	top := runMethodResultTop(t, resp)
	if value, ok := top.(*big.Int); !ok || value.Cmp(big.NewInt(want)) != 0 {
		t.Fatalf("result = %v, want %d", top, want)
	}
}

// sharedPairsCode leaves one tuple whose size doubles with every level while the
// VM keeps a single node per level.
func sharedPairsCode(t *testing.T, levels int) *cell.Cell {
	t.Helper()

	ops := []*cell.Builder{stackop.PUSHINT(big.NewInt(1)).Serialize()}
	for range levels {
		ops = append(ops, stackop.DUP().Serialize(), tupleop.TUPLE(2).Serialize())
	}
	return testCodeFromBuilders(t, ops...)
}

func TestRunSmcMethodLimitsResultStack(t *testing.T) {
	data := cell.BeginCell().EndCell()

	small := runMethodFixture{code: sharedPairsCode(t, 6), data: data, version: 18}
	if top, ok := runMethodResultTop(t, small.run(t, 4|2)).([]any); !ok || len(top) != 2 {
		t.Fatalf("small result = %#v, want a pair", top)
	}

	// Twelve levels already need 2^13 operations.
	large := runMethodFixture{code: sharedPairsCode(t, 12), data: data, version: 18}
	for _, mode := range []uint32{0, 2, 4, 4 | 8 | 32} {
		resp := large.run(t, mode)
		lsErr, ok := resp.(ton.LSError)
		if !ok || !strings.HasPrefix(lsErr.Text, "cannot serialize resulting stack") {
			t.Fatalf("mode %d: response = %+v, want a serialization error", mode, resp)
		}
		if len(lsErr.Text) > 100 {
			t.Fatalf("mode %d: error text grows with nesting: %d bytes", mode, len(lsErr.Text))
		}
	}
}

func TestRunMethodStackLimitsParams(t *testing.T) {
	for _, tc := range []struct {
		depth   int
		wantErr bool
	}{
		// The stack itself takes one operation.
		{depth: liveview.RunMethodStackOps - 1},
		{depth: liveview.RunMethodStackOps, wantErr: true},
	} {
		params := tlb.NewStack()
		for range tc.depth {
			params.Push(nil)
		}
		paramsCell, err := params.ToCell()
		if err != nil {
			t.Fatal(err)
		}

		_, err = runMethodStack(1, testRunMethodParamsBOC(t, paramsCell))
		if (err != nil) != tc.wantErr {
			t.Fatalf("%d parameters: error = %v, want error %v", tc.depth, err, tc.wantErr)
		}
	}
}

func TestRunSmcMethodIgnoresAccountLibrariesSinceVersion15(t *testing.T) {
	code := testCodeFromBuilders(t, stackop.PUSHINT(big.NewInt(13)).Serialize())
	codeRef, err := cell.BeginCell().
		MustStoreUInt(uint64(cell.LibraryCellType), 8).
		MustStoreSlice(code.Hash(), 256).
		EndCellSpecial(true)
	if err != nil {
		t.Fatal(err)
	}

	for _, mode := range []uint32{4, 4 | 2} {
		fixture := runMethodFixture{
			code:        codeRef,
			data:        cell.BeginCell().EndCell(),
			accountLibs: []*cell.Cell{code},
			version:     14,
		}
		requireRunMethodInt(t, fixture.run(t, mode), 13)

		fixture.version = 15
		result, ok := fixture.run(t, mode).(ton.RunMethodResult)
		if !ok || result.ExitCode != 9 {
			t.Fatalf("mode %d: result = %+v, want exit code 9", mode, result)
		}
	}
}

func TestRunSmcMethodExecutesAccountWithoutData(t *testing.T) {
	fixture := runMethodFixture{
		code:    testCodeFromBuilders(t, stackop.PUSHINT(big.NewInt(7)).Serialize()),
		version: 18,
	}
	for _, mode := range []uint32{4, 4 | 2} {
		requireRunMethodInt(t, fixture.run(t, mode), 7)
	}
}

func TestRunSmcMethodPassesNegativeMethodID(t *testing.T) {
	fixture := runMethodFixture{
		code:     testCodeFromBuilders(t, stackop.DUP().Serialize()),
		data:     cell.BeginCell().EndCell(),
		version:  18,
		methodID: ^uint64(0),
	}
	requireRunMethodInt(t, fixture.run(t, 4), -1)
}

func TestRunSmcMethodBalanceWithoutExtraCurrenciesIsNull(t *testing.T) {
	fixture := runMethodFixture{
		code: testCodeFromBuilders(t,
			funcsop.BALANCE().Serialize(),
			tupleop.INDEX(1).Serialize(),
			tupleop.ISNULL().Serialize(),
		),
		data:    cell.BeginCell().EndCell(),
		version: 18,
	}
	requireRunMethodInt(t, fixture.run(t, 4), -1)
}

func TestMissingShardIsReportedAsInvalidWorkchain(t *testing.T) {
	shardBlock := ton.BlockIDExt{
		Workchain: 0,
		Shard:     masterchainShard,
		SeqNo:     77,
		RootHash:  bytes.Repeat([]byte{0x77}, 32),
		FileHash:  bytes.Repeat([]byte{0x88}, 32),
	}
	base := ton.BlockIDExt{Workchain: masterchainID, Shard: masterchainShard, SeqNo: 13}
	stateRoot := testMasterStateWithShardHashes(t, base, testShardHashes(t, shardBlock))
	master, blockRoot := testBlockForState(t, masterchainID, masterchainShard, base.SeqNo, stateRoot)
	srv := testServer(&fakeStore{
		blocks: map[storage.BlockRootHash][]byte{
			storage.BlockKey(master): testBlockBOC(blockRoot),
		},
		blockStates: map[storage.BlockRootHash]*storage.BlockState{
			storage.BlockKey(master): {Block: master, StateRootHash: stateRoot.Hash(0), Cell: stateRoot},
		},
	})

	requireMissing := func(name string, shard *ton.BlockIDExt) {
		t.Helper()
		if shard == nil || shard.Workchain != workchainInvalid || shard.Shard != 0 || shard.SeqNo != 0 {
			t.Fatalf("%s: shard = %+v, want the invalid workchain", name, shard)
		}
	}

	// 256 keeps the low byte of the existing workchain 0.
	for _, workchain := range []int32{5, 256} {
		account := ton.AccountID{Workchain: workchain, ID: bytes.Repeat([]byte{0x33}, 32)}

		state, ok := srv.handleQuery(context.Background(), ton.GetAccountState{ID: &master, Account: account}).(ton.AccountState)
		if !ok {
			t.Fatalf("workchain %d: getAccountState failed", workchain)
		}
		requireMissing("getAccountState", state.Shard)
		if len(state.ShardProof) != 2 || state.State != nil {
			t.Fatalf("workchain %d: shard proof = %d, state = %v", workchain, len(state.ShardProof), state.State)
		}

		method, ok := srv.handleQuery(context.Background(), ton.RunSmcMethod{ID: &master, Account: account}).(ton.RunMethodResult)
		if !ok || method.ExitCode != ton.ErrCodeContractNotInitialized {
			t.Fatalf("workchain %d: runSmcMethod = %+v", workchain, method)
		}
		requireMissing("runSmcMethod", method.ShardBlock)

		info, ok := srv.handleQuery(context.Background(), ton.GetShardInfo{ID: &master, Workchain: workchain, Shard: masterchainShard}).(ton.ShardInfo)
		if !ok {
			t.Fatalf("workchain %d: getShardInfo failed", workchain)
		}
		requireMissing("getShardInfo", info.ShardBlock)
	}
}
