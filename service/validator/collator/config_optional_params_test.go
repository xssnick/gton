package collator

import (
	"bytes"
	"testing"

	"github.com/xssnick/tonutils-go/address"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm"
	"github.com/xssnick/tonutils-go/tvm/cell"
	funcsop "github.com/xssnick/tonutils-go/tvm/op/funcs"
	stackop "github.com/xssnick/tonutils-go/tvm/op/stack"
)

func TestPrepareConfigWithoutBlockCreateFees(t *testing.T) {
	root := epochConfigWithoutParam(t, loadMainnetConfig(t).execution.Root(), tlb.ConfigParamBlockCreateFees)

	config := epochConfigOf(t, root)
	for _, fee := range []tlb.Coins{config.basechain.createFee, config.masterchain.createFee} {
		if fee.Nano().Sign() != 0 {
			t.Fatalf("block creation fee = %s, want zero without parameter 14", fee)
		}
	}
}

// The global id of blocks and states comes from the masterchain state. The
// parameter only feeds the TVM context, so a contract asking for it without one
// fails with a type check instead of reading the id of the state.
func TestGlobalIDInstructionFollowsConfigParameter(t *testing.T) {
	const typeCheckExitCode = 7

	contract := address.NewAddress(0, 0, bytes.Repeat([]byte{0x77}, 32))
	code := externalAcceptCode(t).ToBuilder()
	for _, op := range []*cell.Builder{
		funcsop.GLOBALID().Serialize(),
		stackop.DROP().Serialize(),
	} {
		if err := code.StoreBuilder(op); err != nil {
			t.Fatal(err)
		}
	}
	codeRoot := code.EndCell()
	external, err := tlb.ToCell(&tlb.ExternalMessage{DstAddr: contract, Body: cell.BeginCell().EndCell()})
	if err != nil {
		t.Fatal(err)
	}

	for name, exitCode := range map[string]int32{"present": 0, "absent": typeCheckExitCode} {
		t.Run(name, func(t *testing.T) {
			req := emptyCandidateRequest(t)
			req.Previous.State = stateWithAccounts(t, req.Previous.State, activeContracts(t, req.Header.GenUtime,
				activeContract{address: contract, code: codeRoot, balance: 100_000_000_000}))
			if name == "absent" {
				req.Masterchain.Config = epochConfigOf(t,
					epochConfigWithoutParam(t, req.Masterchain.Config.execution.Root(), tlb.ConfigParamGlobalID))
				snapshot := *req.Masterchain.Groups
				snapshot.ConfigRootHash = req.Masterchain.Config.execution.Root().HashKey()
				req.Masterchain.Groups = &snapshot
			}
			req.Externals = []ExternalInput{externalInput(t, external)}

			candidate, err := testBuilder().BuildShard(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			var block tlb.Block
			if err = parseExact(&block, candidateBlock(t, candidate)); err != nil {
				t.Fatal(err)
			}
			transactions, err := block.ListTransactions()
			if err != nil {
				t.Fatal(err)
			}
			if len(transactions) != 1 {
				t.Fatalf("block has %d transactions, want 1", len(transactions))
			}
			description, ok := transactions[0].Description.(tlb.TransactionDescriptionOrdinary)
			if !ok {
				t.Fatalf("transaction description = %T, want ordinary", transactions[0].Description)
			}
			compute, ok := description.ComputePhase.Phase.(tlb.ComputePhaseVM)
			if !ok {
				t.Fatalf("compute phase = %T, want VM", description.ComputePhase.Phase)
			}
			if compute.Details.ExitCode != exitCode {
				t.Fatalf("GLOBALID exit code = %d, want %d", compute.Details.ExitCode, exitCode)
			}

			verification := shardVerificationRequest(req, candidate)
			verification.Semantics = NewSemanticVerifier(tvm.NewTVM())
			if err = verifyShardCandidateForTest(t.Context(), verification); err != nil {
				t.Fatalf("the verifier replays GLOBALID differently: %v", err)
			}
		})
	}
}
