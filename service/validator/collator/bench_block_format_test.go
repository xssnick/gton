package collator

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/xssnick/tonutils-go/tvm/cell"
)

// The block format is decided by the global version of the reference
// masterchain state, and the regular collation rows run at whatever version
// their fixture's configuration carries. These rows pin the version on both
// sides of the switch, on one workload, so the two formats are compared on the
// same transactions: version 18 is the last MERKLE_UPDATE and mode-31 block,
// version 19 the first compact update and mode-23 block.

// benchBlockFormatStages are the finish stages the block format moves, in the
// order they run.
var benchBlockFormatStages = []struct {
	stage CollationStage
	name  string
}{
	{CollationStageBuildStateUpdate, "build-state-update"},
	{CollationStageSerializeBlock, "serialize-block"},
	{CollationStageValidationClosure, "validation-closure"},
	{CollationStageSerializeCandidate, "serialize-candidate"},
	{CollationStageFinalizeCandidate, "finalize-candidate"},
}

type benchBlockFormatSpans struct {
	stages   [collationStageCount]time.Duration
	blockBOC time.Duration
}

func (s *benchBlockFormatSpans) add(durations *candidateAssemblyDurations) {
	for stage := range durations.stages {
		s.stages[stage] += durations.stages[stage]
	}
	for _, substage := range durations.substages {
		if substage.stage == CollationStageSerializeCandidate && substage.name == "block_boc" {
			s.blockBOC += substage.duration
		}
	}
}

func (s *benchBlockFormatSpans) report(b *testing.B) {
	for _, entry := range benchBlockFormatStages {
		b.ReportMetric(float64(s.stages[entry.stage].Nanoseconds())/float64(b.N), entry.name+"-ns/op")
	}
	// The block BOC is written on its own goroutine and overlaps the closure and
	// the collated serialization, so it is a span beside the stages and not one
	// of them.
	b.ReportMetric(float64(s.blockBOC.Nanoseconds())/float64(b.N), "block-boc-ns/op")
}

func benchBlockFormatVersions() []uint32 {
	return []uint32{classicBlockVersion, compactStateUpdateVersion}
}

func BenchmarkCollateBlockFormat(b *testing.B) {
	for _, workload := range []struct {
		name   string
		repeat int
	}{
		{name: benchMainnetProfileName, repeat: 1},
		{name: benchMainnetHeavyProfileName, repeat: benchMainnetHeavyRepeat},
	} {
		for _, version := range benchBlockFormatVersions() {
			b.Run(fmt.Sprintf("%s/GV%d", workload.name, version), func(b *testing.B) {
				req := benchMainnetCollatedRequest(b, workload.repeat)
				req.Masterchain.Config.globalVersion = version
				builder := testBuilder()
				ctx := context.Background()
				candidate, err := builder.BuildShard(ctx, req)
				if err != nil {
					b.Fatal(err)
				}
				assertBenchMainnetCollated(b, candidate)
				assertCandidateBlockFormat(b, candidate, version)

				var spans benchBlockFormatSpans
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					var durations candidateAssemblyDurations
					timed := req
					timed.assembly = &durations
					if _, err = builder.BuildShard(ctx, timed); err != nil {
						b.Fatal(err)
					}
					spans.add(&durations)
				}
				b.StopTimer()
				spans.report(b)
				reportMainnetCollated(b, candidate)
				b.ReportMetric(float64(stateUpdateBytes(b, candidate.StateUpdate)), "updateB")
			})
		}
	}
}

func BenchmarkCollateMasterBlockFormat(b *testing.B) {
	for _, profile := range benchMasterProfiles {
		for _, version := range benchBlockFormatVersions() {
			b.Run(fmt.Sprintf("%s/GV%d", profile.name, version), func(b *testing.B) {
				req := benchMasterBlockFormatRequest(b, profile, version)
				builder := testBuilder()
				ctx := context.Background()
				candidate, err := builder.BuildMaster(ctx, req)
				if err != nil {
					b.Fatal(err)
				}
				assertCandidateBlockFormat(b, candidate, version)

				var spans benchBlockFormatSpans
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					var durations candidateAssemblyDurations
					timed := req
					timed.assembly = &durations
					if _, err = builder.BuildMaster(ctx, timed); err != nil {
						b.Fatal(err)
					}
					spans.add(&durations)
				}
				b.StopTimer()
				spans.report(b)
				b.ReportMetric(float64(candidate.Stats.Transactions), "tx/block")
				b.ReportMetric(float64(len(candidate.BlockBOC)), "blockB")
				b.ReportMetric(float64(stateUpdateBytes(b, candidate.StateUpdate)), "updateB")
			})
		}
	}
}

// benchMasterBlockFormatRequest is the masterchain workload at a version past
// 17, which needs the global balance of the previous state supplied.
func benchMasterBlockFormatRequest(tb testing.TB, profile benchMasterProfile, version uint32) MasterRequest {
	tb.Helper()

	req := benchMasterRequest(tb, profile)
	req.Config.globalVersion = version
	req.GlobalBalance = &masterBalanceTestCalculator{}

	return req
}

// stateUpdateBytes is the update's own share of the block: its cells
// serialized alone, without an index or hashes.
func stateUpdateBytes(tb testing.TB, update *cell.Cell) int {
	tb.Helper()

	boc, err := update.ToBOCWithOptionsErr(cell.BOCSerializeOptions{})
	if err != nil {
		tb.Fatal(err)
	}

	return len(boc)
}
