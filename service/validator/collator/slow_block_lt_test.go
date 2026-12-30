package collator

import (
	"bytes"
	"math/big"
	"testing"

	"github.com/xssnick/tonutils-go/address"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm/cell"
	execop "github.com/xssnick/tonutils-go/tvm/op/exec"
	funcsop "github.com/xssnick/tonutils-go/tvm/op/funcs"
	stackop "github.com/xssnick/tonutils-go/tvm/op/stack"
)

// externalSendLoopCode accepts an external message and sends message count
// times.
func externalSendLoopCode(tb testing.TB, message *cell.Cell, count int64) *cell.Cell {
	tb.Helper()

	body := cell.BeginCell()
	for _, op := range []*cell.Builder{
		stackop.PUSHREF(message).Serialize(),
		stackop.PUSHINT(big.NewInt(0)).Serialize(),
		funcsop.SENDRAWMSG().Serialize(),
	} {
		if err := body.StoreBuilder(op); err != nil {
			tb.Fatal(err)
		}
	}
	code := externalAcceptCode(tb).ToBuilder()
	for _, op := range []*cell.Builder{
		stackop.PUSHINT(big.NewInt(count)).Serialize(),
		stackop.PUSHCONT(body.EndCell()).Serialize(),
		execop.REPEAT().Serialize(),
	} {
		if err := code.StoreBuilder(op); err != nil {
			tb.Fatal(err)
		}
	}

	return code.EndCell()
}

// sendLoopRequest is a block gap seconds after its predecessor with externals
// messages to a contract that answers each with sends messages of its own.
func sendLoopRequest(t *testing.T, gap uint32, externals int, sends int64) ShardRequest {
	t.Helper()

	req := emptyCandidateRequest(t)
	contract := address.NewAddress(0, 0, bytes.Repeat([]byte{0x78}, 32))
	message := inShardMessage(t, address.NewAddress(0, 0, bytes.Repeat([]byte{0x79}, 32)), 1_000_000)
	previous := loadPreviousShardState(t, req)
	req.Header.GenUtime = max(previous.GenUTime+gap, req.Masterchain.GenUtime+1)
	if req.Header.GenUtime != previous.GenUTime+gap {
		t.Fatalf("fixture cannot place a block %d seconds after its predecessor", gap)
	}
	req.Header.GenUtimeMS = uint64(req.Header.GenUtime) * 1_000
	req.Previous.State = stateWithAccounts(t, req.Previous.State, activeContracts(t, previous.GenUTime,
		activeContract{address: contract, code: externalSendLoopCode(t, message, sends), balance: 1_000_000_000_000}))
	for i := range externals {
		root, err := tlb.ToCell(&tlb.ExternalMessage{
			DstAddr: contract,
			Body:    cell.BeginCell().MustStoreUInt(uint64(i), 32).EndCell(),
		})
		if err != nil {
			t.Fatal(err)
		}
		req.Externals = append(req.Externals, externalInput(t, root))
	}

	return req
}

// A slow block lowers the logical time marks at which the collator stops taking
// work. A block that ran past them is still valid under the configured limit.
func TestSlowBlockMayPassTheLoweredLTMarks(t *testing.T) {
	type slowBlock struct {
		name      string
		externals int
		sends     int64
	}
	for _, test := range []slowBlock{
		{name: "one transaction", externals: 1, sends: 220},
		{name: "two transactions", externals: 2, sends: 110},
	} {
		t.Run(test.name, func(t *testing.T) {
			req := sendLoopRequest(t, 16, test.externals, test.sends)
			candidate, err := testBuilder().BuildShard(t.Context(), req)
			if err != nil {
				t.Fatalf("build slow block: %v", err)
			}
			if candidate.Stats.ExternalIncluded != uint32(test.externals) || candidate.Stats.CollationAttempts != 1 {
				t.Fatalf("slow block stats = %+v, want every external on the first attempt", candidate.Stats)
			}
			if err = verifyShardCandidateForTest(t.Context(), shardVerificationRequest(req, candidate)); err != nil {
				t.Fatalf("verify slow block: %v", err)
			}
		})
	}
}

func TestSlowBlockLTIsNoHardOverflow(t *testing.T) {
	limits := blockLimits{hardLTDelta: 1_000}
	loose := limitThresholds{1 << 29, 1 << 30, 1 << 31, 1 << 32}
	limits.bytes, limits.gas, limits.collatedData = loose, loose, loose
	limits.ltDelta = limitThresholds{10, 100, 550, 1_000}
	limits, err := blockLimitsAtTime(limits, 100, 116)
	if err != nil {
		t.Fatal(err)
	}

	status := newBlockLimitStatus(limits, 0, nil, 0, 0, false)
	status.endLT = 1_000
	if axis, value, limit, over := status.hardOverflow(); over {
		t.Fatalf("%s %d reported over its limit %d", axis, value, limit)
	}
	status.endLT++
	if _, _, limit, over := status.hardOverflow(); !over || limit != 1_000 {
		t.Fatalf("lt delta above the configured limit: over=%t limit=%d", over, limit)
	}
}

// A fault an external message causes is gone once an attempt goes without
// external messages, and so must be the failure of the slot.
func TestBuildShardDropsExternalsAfterRepeatedFault(t *testing.T) {
	req := sendLoopRequest(t, 1, 1, 100)
	req.Masterchain.Config.basechain.limits.hardLTDelta = 50

	candidate, err := testBuilder().BuildShard(t.Context(), req)
	if err != nil {
		t.Fatalf("collation did not get past a fault of an external: %v", err)
	}
	if candidate.Stats.ExternalIncluded != 0 || candidate.Stats.CollationAttempts != 3 {
		t.Fatalf("rebuilt block stats = %+v, want no externals on the third attempt", candidate.Stats)
	}
}
