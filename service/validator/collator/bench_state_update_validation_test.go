package collator

import (
	"context"
	"fmt"
	"runtime"
	"testing"

	"github.com/xssnick/tonutils-go/tvm"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

// benchStateUpdateCandidate is the mainnet block collated with full collated
// data at one global version, with the three parents a validator applies its
// state update to.
type benchStateUpdateCandidate struct {
	req       ShardRequest
	candidate *Candidate
	// resident is the full previous state as collation left it in memory,
	// lazy the same state as it comes from the node store, proven the one the
	// candidate's own collated data carries.
	resident *cell.Cell
	lazy     *cell.Cell
	proven   *cell.Cell
}

func newBenchStateUpdateCandidate(b *testing.B, version uint32, repeat int) benchStateUpdateCandidate {
	b.Helper()

	req := benchMainnetCollatedRequest(b, repeat)
	req.Masterchain.Config.globalVersion = version
	candidate, err := testBuilder().BuildShard(context.Background(), req)
	if err != nil {
		b.Fatal(err)
	}
	assertBenchMainnetCollated(b, candidate)
	prepared, err := prepareValidationCandidate(
		context.Background(),
		candidateValidationArtifact(candidate),
		req.CreatedBy,
		collatedDataPolicy{},
		[]PreviousBlock{req.Previous},
	)
	if err != nil {
		b.Fatal(err)
	}
	if !prepared.substituted {
		b.Fatal("the fixture candidate is not proof-backed")
	}
	lazy, _ := storeShapedTree(b, req.Previous.State.WithoutTrace(), nil)

	return benchStateUpdateCandidate{
		req:       req,
		candidate: candidate,
		resident:  req.Previous.State.WithoutTrace(),
		lazy:      lazy,
		proven:    prepared.previous[0].State,
	}
}

// BenchmarkStateUpdateApply is the state transition of candidate validation
// and of the validator runtime, by format, on the mainnet block: what deciding
// the parent-independent part costs, and what each apply costs over the three
// parents it runs on.
//
//   - proven: the verdict apply of the full-collated shard path
//     (bindProofBackedState).
//   - resident: the apply bindConfig performs for the masterchain and for a
//     shard without full collated data, and ChainState.apply over a state this
//     session built.
//   - store-shaped: the announced live-parent apply and ChainState.apply over a
//     parent reloaded from the node store. The loader here is a map lookup and
//     a record decode, so the number is the walk plus decode, without disk.
//
// The compact rows are the default apply, which recomputes every hash of the
// result; the hinted rows are the variant that takes them from the update, shown
// only to price the choice — nothing in the node calls it.
//
// The compact apply rows are measured with the library's pooled apply tables
// warm, which is not what the node sees: a garbage collection between two
// applies empties the pool, and with a slot of other allocation between
// candidates that is the common case, so the first apply of a candidate
// rebuilds the tables (about 0.8 MB more per apply on the mainnet block). The
// apply-cold rows are that case, each apply behind two collections. Neither
// row alone is the production figure, and the isolated rows are not the place
// to compare the two formats: the old one also pays prepare, the new one pays
// nothing there. Compare them on BenchmarkVerifyBlockFormat.
//
// Every apply runs under a context that can end, as a candidate validation's
// does, so the compact rows include the cancellation polls of the old-state
// walk.
func BenchmarkStateUpdateApply(b *testing.B) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	for _, workload := range []struct {
		name   string
		repeat int
	}{{"mainnet", 1}, {"mainnet-heavy", benchMainnetHeavyRepeat}} {
		for _, version := range []uint32{classicBlockVersion, compactStateUpdateVersion} {
			fixture := newBenchStateUpdateCandidate(b, version, workload.repeat)
			update := fixture.candidate.StateUpdate
			name := fmt.Sprintf("%s/GV%d", workload.name, version)

			b.Run(name+"/prepare", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if _, err := PrepareStateUpdate(update, false); err != nil {
						b.Fatal(err)
					}
				}
			})
			if version < compactStateUpdateVersion {
				b.Run(name+"/prepare-planned", func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						if _, err := PrepareStateUpdate(update, true); err != nil {
							b.Fatal(err)
						}
					}
				})
			}

			plain, err := PrepareStateUpdate(update, false)
			if err != nil {
				b.Fatal(err)
			}
			planned, err := PrepareStateUpdate(update, true)
			if err != nil {
				b.Fatal(err)
			}
			parents := []struct {
				name     string
				root     *cell.Cell
				prepared *PreparedStateUpdate
			}{
				// The capsule each path carries in production: plans only where
				// the caller applies a second time.
				{"proven", fixture.proven, planned},
				{"resident", fixture.resident, plain},
				{"store-shaped", fixture.lazy, planned},
			}
			for _, parent := range parents {
				b.Run(name+"/apply/"+parent.name, func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						root, err := parent.prepared.ApplyTo(ctx, parent.root)
						if err != nil {
							b.Fatal(err)
						}
						if root.HashKeyAt(0) != fixture.candidate.State.HashKeyAt(0) {
							b.Fatal("the apply produced another state")
						}
					}
				})
				if version >= compactStateUpdateVersion {
					b.Run(name+"/apply-cold/"+parent.name, func(b *testing.B) {
						b.ReportAllocs()
						for b.Loop() {
							// Two collections: a sync.Pool survives one in
							// its victim cache.
							b.StopTimer()
							runtime.GC()
							runtime.GC()
							b.StartTimer()

							if _, err := parent.prepared.ApplyTo(ctx, parent.root); err != nil {
								b.Fatal(err)
							}
						}
					})
					b.Run(name+"/apply-hinted/"+parent.name, func(b *testing.B) {
						b.ReportAllocs()
						for b.Loop() {
							if _, err := cell.ApplyCompactMerkleUpdateHinted(ctx, parent.root, update); err != nil {
								b.Fatal(err)
							}
						}
					})
				}
			}
		}
	}
}

// BenchmarkVerifyBlockFormat is candidate verification of the same mainnet
// block in both forms: the old one (MERKLE_UPDATE, block bytes with per-cell
// hashes) and the version 19 one (CompactMerkleUpdate, bytes without them),
// with and without full collated data.
func BenchmarkVerifyBlockFormat(b *testing.B) {
	for _, workload := range []struct {
		name     string
		repeat   int
		collated bool
	}{
		{"mainnet", 1, false},
		{"mainnet-collated", 1, true},
		{"mainnet-heavy", benchMainnetHeavyRepeat, false},
		{"mainnet-heavy-collated", benchMainnetHeavyRepeat, true},
	} {
		for _, version := range []uint32{classicBlockVersion, compactStateUpdateVersion} {
			var req ShardRequest
			if workload.collated {
				req = benchMainnetCollatedRequest(b, workload.repeat)
			} else {
				req, _ = benchMainnetRequestRepeated(b, benchMainnetFiller, workload.repeat)
			}
			req.Masterchain.Config.globalVersion = version
			candidate, err := testBuilder().BuildShard(context.Background(), req)
			if err != nil {
				b.Fatal(err)
			}
			verification := shardVerificationRequest(req, candidate)
			verification.NeighborShardEndLT = req.NeighborShardEndLT
			verification.Semantics = NewSemanticVerifier(tvm.NewTVM())
			ctx := context.Background()
			if err = verifyShardCandidateForTest(ctx, verification); err != nil {
				b.Fatalf("verify the GV%d %s candidate: %v", version, workload.name, err)
			}

			b.Run(fmt.Sprintf("%s/GV%d", workload.name, version), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if err := verifyShardCandidateForTest(ctx, verification); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				reportMainnetCollated(b, candidate)
			})
		}
	}
}
