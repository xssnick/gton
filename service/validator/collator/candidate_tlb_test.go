package collator

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xssnick/gton/service/validator/msgpool"

	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

// Costs measured with the generated block.tlb from TON 9b6dabee, using
// ValidateQuery's transaction cache and the same counter for both roots.
func TestCandidateTLBVersionBoundary(t *testing.T) {
	for _, test := range []struct {
		name         string
		block, state int
	}{
		{"key", 144, 29},
		{"first", 36, 26},
		{"second", 36, 28},
	} {
		t.Run(test.name, func(t *testing.T) {
			data, err := os.ReadFile(filepath.Join(versionBoundaryFixtureDir, "block_"+test.name+".boc"))
			if err != nil {
				t.Fatal(err)
			}
			root, err := cell.FromBOC(data)
			if err != nil {
				t.Fatal(err)
			}
			update := root.MustPeekRef(2)
			raw, err := cell.MerkleUpdateNewRoot(update)
			if err != nil {
				t.Fatal(err)
			}
			for _, delta := range []int{0, -1} {
				v := candidateTLB{ctx: t.Context(), left: test.block + test.state + delta}
				if !v.check(root, shapeBlock, 0) || v.left != test.state+delta {
					t.Fatalf("block remaining budget %d, want %d", v.left, test.state+delta)
				}
				v.weak = true
				if ok := v.check(raw, shapeState, 0); ok != (delta == 0) || v.left != delta {
					t.Fatalf("state verdict %t, remaining budget %d, delta %d", ok, v.left, delta)
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if err = validateCandidateTLB(ctx, root, update); !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled validation: %v", err)
			}
		})
	}
}

func TestCandidateTLBRepeatedTransactionChargedByHash(t *testing.T) {
	messages := cell.BeginCell().MustStoreUInt(0, 2).EndCell()
	update := cell.BeginCell().MustStoreUInt(0x72, 8).MustStoreSlice(make([]byte, 64), 512).EndCell()
	storage := cell.BeginCell().MustStoreUInt(1, 4).MustStoreUInt(0, 6).EndCell()
	tx := cell.BeginCell().MustStoreUInt(7, 4).MustStoreSlice(make([]byte, 87), 691).
		MustStoreRef(messages).MustStoreUInt(0, 5).MustStoreRef(update).MustStoreRef(storage).EndCell()
	same := tx.ToBuilder().EndCell()

	v := candidateTLB{ctx: t.Context(), left: 4}
	if !v.check(tx, shapeTransaction, 0) || v.left != 0 {
		t.Fatalf("first transaction remaining budget %d", v.left)
	}
	if !v.check(same, shapeTransaction, 0) || v.left != 0 {
		t.Fatal("identical transaction charged twice")
	}
	if v.check(update, shapeHashUpdate, 0) || v.left != -1 {
		t.Fatal("non-transaction reference was free")
	}
}

func TestCandidateTLBWeakBoundariesAndSharedBranches(t *testing.T) {
	proof, pruned := proofBoundaryEmbeddedProof(t, 1)
	v := candidateTLB{ctx: t.Context(), left: 3}
	if v.check(pruned, shapeAccount, 0) {
		t.Fatal("strict block accepted pruned account")
	}
	v.weak = true
	if !v.check(pruned, shapeAccount, 0) || v.check(proof, shapeAccount, 0) || v.left != 0 {
		t.Fatal("weak state must accept and charge only a pruned boundary")
	}

	// A small DAG can encode a large tree. An identical dictionary edge
	// referenced on two paths must be charged on both.
	edge := cell.BeginCell().MustStoreUInt(0, 2).EndCell()
	const depth = 10
	for range depth {
		edge = cell.BeginCell().MustStoreUInt(0, 2).MustStoreRef(edge).MustStoreRef(edge).EndCell()
	}
	const visits = 1<<(depth+1) - 1
	for _, budget := range []int{visits, visits - 1} {
		v.left = budget
		if ok := v.check(edge, dictPublishers, depth); ok != (budget == visits) || v.left != budget-visits {
			t.Fatalf("shared edges with budget %d: verdict %t, remaining %d", budget, ok, v.left)
		}
	}
}

func TestCandidateTLBRejectsMalformedRightBranchBeforeApply(t *testing.T) {
	for _, version := range []uint32{classicBlockVersion, compactStateUpdateVersion} {
		req := withGlobalVersion(emptyCandidateRequest(t), version)
		req.Internals = &msgpool.Cut{}
		base, err := testBuilder().BuildShard(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}

		for _, name := range []string{"library", "publishers", "mc-extra", "processed-short", "processed-long"} {
			t.Run(fmt.Sprintf("GV%d/%s", version, name), func(t *testing.T) {
				var err error
				var state tlb.ShardStateUnsplit
				if err := parseExact(&state, base.State); err != nil {
					t.Fatal(err)
				}
				bad := cell.BeginCell().MustStoreUInt(5, 3).EndCell()
				switch name {
				case "library", "publishers":
					var stats tlb.ShardStateStats
					if err := parseExact(&stats, state.Stats); err != nil {
						t.Fatal(err)
					}
					stats.Libraries = cell.NewDict(256)
					if name == "publishers" {
						// LibDescr with an empty label but no children.
						bad = cell.BeginCell().MustStoreUInt(0, 2).MustStoreRef(bad).MustStoreUInt(0, 2).EndCell()
					}
					if err := stats.Libraries.Set(cell.BeginCell().MustStoreUInt(0, 256).EndCell(), bad); err != nil {
						t.Fatal(err)
					}
					state.Stats, err = stats.ToCell()
				case "mc-extra":
					state.McStateExtra = bad
				case "processed-short", "processed-long":
					var queue tlb.OutMsgQueueInfo
					if err := parseExact(&queue, state.OutMsgQueueInfo); err != nil {
						t.Fatal(err)
					}
					if name == "processed-long" {
						bad = cell.BeginCell().MustStoreSlice(make([]byte, 41), 321).EndCell()
					}
					key := cell.BeginCell().MustStoreUInt(1<<63, 64).MustStoreUInt(1, 32).EndCell()
					if err := queue.ProcInfo.Set(key, bad); err != nil {
						t.Fatal(err)
					}
					state.OutMsgQueueInfo, err = queue.ToCell()
				}
				if err != nil {
					t.Fatal(err)
				}

				candidate := cloneVerificationCandidate(base)
				candidate.State, err = tlb.ToCell(&state)
				if err != nil {
					t.Fatal(err)
				}
				if version == compactStateUpdateVersion {
					candidate.StateUpdate, err = cell.NewReadSet(req.Previous.State).CreateCompactMerkleUpdate(candidate.State)
				} else {
					candidate.StateUpdate, err = cell.CreateMerkleUpdate(req.Previous.State, candidate.State)
				}
				if err != nil {
					t.Fatal(err)
				}
				rewriteVerificationShardBlock(t, candidate, func(b *tlb.Block) { b.StateUpdate = candidate.StateUpdate })

				p, err := prepareValidationCandidate(t.Context(), candidateValidationArtifact(candidate), req.CreatedBy, collatedDataPolicy{}, []PreviousBlock{req.Previous})
				if err != nil {
					t.Fatal(err)
				}
				if err = p.bindConfig(t.Context(), req.Masterchain.Config); !errors.Is(err, ErrInvalidInput) || !strings.Contains(err.Error(), "raw shard state TL-B") {
					t.Fatalf("raw state check: %v", err)
				}
				if p.stateApplied || p.stateRoot != nil || p.verified.stateUpdate != nil {
					t.Fatal("invalid raw state reached apply")
				}
			})
		}
	}
}

func BenchmarkCandidateTLB(b *testing.B) {
	for _, version := range []uint32{classicBlockVersion, compactStateUpdateVersion} {
		b.Run(fmt.Sprintf("GV%d", version), func(b *testing.B) {
			req := benchMainnetCollatedRequest(b, 1)
			req.Masterchain.Config.globalVersion = version
			candidate, err := testBuilder().BuildShard(b.Context(), req)
			if err != nil {
				b.Fatal(err)
			}
			root, err := cell.FromBOC(candidate.BlockBOC)
			if err != nil {
				b.Fatal(err)
			}
			update := root.MustPeekRef(2)
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				if err = validateCandidateTLB(ctx, root, update); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
