package collator

import (
	"context"
	"fmt"
	"testing"

	"github.com/xssnick/tonutils-go/tvm/cell"
)

// The block size estimate is what admission stops a block on, so it has to stay
// an upper bound of the bytes the block is then serialized into, and stay close
// enough to them that the block is not closed early. Both formats are measured
// on the same workloads: before global version 19 the estimate carries the
// proof walk of a MERKLE_UPDATE's new side and the block is written with
// per-cell hashes, from 19 on it carries the right side of a compact update and
// the block is written without them.
//
// The slack figure is the estimate over the produced bytes. It is asserted only
// from below, and from above only loosely: the estimate deliberately counts
// what each sampled dictionary root rebuilt, which the finished block carries
// once.
func TestBlockSizeEstimateBoundsProducedBlock(t *testing.T) {
	if testing.Short() {
		t.Skip("collates the mainnet workloads")
	}

	type measurement struct {
		estimate  uint64
		admission uint64
		candidate *Candidate
	}
	check := func(t *testing.T, version uint32, m measurement) {
		t.Helper()

		assertCandidateBlockFormat(t, m.candidate, version)
		produced := uint64(len(m.candidate.BlockBOC))
		// The same cells with per-cell hashes, which is the serialization the
		// estimate's weights were calibrated on: it separates what the compact
		// update changed in the estimate from what dropping the hashes took off
		// the file without the reference estimating it.
		hashed, err := candidateBlock(t, m.candidate).ToBOCWithOptionsErr(cell.BOCSerializeOptions{
			WithCRC32C: true, WithIndex: true, WithCacheBits: true, WithIntHashes: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("GV%d: %d transactions, block %d B (%d B with per-cell hashes), state update %d B, "+
			"final estimate %d B (x%.3f, x%.3f of the hashed form), admission estimate %d B (x%.3f, x%.3f)",
			version, m.candidate.Stats.Transactions, produced, len(hashed), stateUpdateBytes(t, m.candidate.StateUpdate),
			m.estimate, float64(m.estimate)/float64(produced), float64(m.estimate)/float64(len(hashed)),
			m.admission, float64(m.admission)/float64(produced), float64(m.admission)/float64(len(hashed)))
		if m.estimate < produced {
			t.Fatalf("GV%d final estimate %d is below the produced block of %d bytes", version, m.estimate, produced)
		}
		if m.admission < produced {
			t.Fatalf("GV%d admission estimate %d is below the produced block of %d bytes", version, m.admission, produced)
		}
		if m.estimate > 3*produced {
			t.Fatalf("GV%d final estimate %d is more than three times the produced block of %d bytes",
				version, m.estimate, produced)
		}
	}

	shard := func(t *testing.T, req ShardRequest, version uint32) measurement {
		t.Helper()

		req.Masterchain.Config.globalVersion = version
		c := collateThroughAccounts(t, testBuilder(), req, newPhaseTimer())
		candidate, err := c.finish()
		if err != nil {
			t.Fatalf("finish GV%d collation: %v", version, err)
		}

		return measurement{estimate: c.limits.estimatedBytes(), admission: c.limits.admissionEstimate, candidate: candidate}
	}
	for _, workload := range []struct {
		name    string
		request func(t *testing.T) ShardRequest
	}{
		{name: benchMainnetProfileName, request: func(t *testing.T) ShardRequest { return benchMainnetCollatedRequest(t, 1) }},
		{name: benchMainnetHeavyProfileName, request: func(t *testing.T) ShardRequest {
			return benchMainnetCollatedRequest(t, benchMainnetHeavyRepeat)
		}},
		{name: "light", request: func(t *testing.T) ShardRequest { return benchRequest(t, benchProfiles[1]) }},
		{name: "mid", request: func(t *testing.T) ShardRequest { return benchRequest(t, benchProfiles[2]) }},
		{name: "heavy", request: func(t *testing.T) ShardRequest { return benchRequest(t, benchProfiles[4]) }},
	} {
		for _, version := range benchBlockFormatVersions() {
			t.Run(fmt.Sprintf("%s/GV%d", workload.name, version), func(t *testing.T) {
				check(t, version, shard(t, workload.request(t), version))
			})
		}
	}

	// A masterchain block is small and most of it is state the collation writes
	// after admission — the configuration, the shard registry, the block
	// history — which no admission estimate sees, in the reference or here. The
	// estimate is not a bound there in either format, so what is held is that
	// the compact one is no further below the block than the classic one was.
	for _, profile := range benchMasterProfiles {
		t.Run("master-"+profile.name, func(t *testing.T) {
			var slack [2][2]float64
			for i, version := range benchBlockFormatVersions() {
				req := benchMasterBlockFormatRequest(t, profile, version)
				// BuildMaster's own preamble, repeated here because the collation is
				// taken apart below to read its limiter.
				ctx := context.Background()
				var err error
				req.previousGlobalBalance, err = req.GlobalBalance.CalculateGlobalBalance(ctx, req.Previous, version)
				if err != nil {
					t.Fatal(err)
				}
				c, err := testBuilder().prepareMasterPhases(ctx, req, collationAttempt{})
				if err != nil {
					t.Fatal(err)
				}
				if err = c.processExternals(); err != nil {
					c.stopWaves()
					t.Fatal(err)
				}
				candidate, err := c.finishMaster(req)
				c.stopWaves()
				if err != nil {
					t.Fatal(err)
				}
				assertCandidateBlockFormat(t, candidate, version)
				produced := float64(len(candidate.BlockBOC))
				slack[i] = [2]float64{
					float64(c.limits.estimatedBytes()) / produced,
					float64(c.limits.admissionEstimate) / produced,
				}
				t.Logf("GV%d: %d transactions, block %d B, state update %d B, final estimate %d B (x%.3f), admission estimate %d B (x%.3f)",
					version, candidate.Stats.Transactions, len(candidate.BlockBOC), stateUpdateBytes(t, candidate.StateUpdate),
					c.limits.estimatedBytes(), slack[i][0], c.limits.admissionEstimate, slack[i][1])
			}
			if slack[1][0] < slack[0][0] || slack[1][1] < slack[0][1] {
				t.Fatalf("compact estimate is further below the block (x%.3f final, x%.3f admission) than the classic one (x%.3f, x%.3f)",
					slack[1][0], slack[1][1], slack[0][0], slack[0][1])
			}
		})
	}
}

// The compact estimate's own term against what it estimates: the right side of
// the update the block ended up carrying.
func TestCompactUpdateEstimateBoundsTheRightSide(t *testing.T) {
	for _, repeat := range []int{1, benchMainnetHeavyRepeat} {
		t.Run(fmt.Sprintf("repeat%d", repeat), func(t *testing.T) {
			req := benchMainnetCollatedRequest(t, repeat)
			req.Masterchain.Config.globalVersion = compactStateUpdateVersion
			c := collateThroughAccounts(t, testBuilder(), req, newPhaseTimer())
			candidate, err := c.finish()
			if err != nil {
				t.Fatal(err)
			}

			right := candidate.StateUpdate.MustPeekRef(1)
			rightBytes, err := right.ToBOCWithOptionsErr(cell.BOCSerializeOptions{})
			if err != nil {
				t.Fatal(err)
			}
			bitmapBytes, err := candidate.StateUpdate.MustPeekRef(0).ToBOCWithOptionsErr(cell.BOCSerializeOptions{})
			if err != nil {
				t.Fatal(err)
			}
			estimate := c.limits.updateRight.EstimateSize()
			t.Logf("right side %d B, estimated %d B (x%.3f) over %d cells; bitmap %d B (not estimated, as in the reference), account path stand-in %d B",
				len(rightBytes), estimate, float64(estimate)/float64(len(rightBytes)), c.limits.updateRight.Cells(),
				len(bitmapBytes), c.limits.accountPathBytes)
			if estimate < uint64(len(rightBytes)) {
				t.Fatalf("right-side estimate %d is below the %d bytes the update's right side serializes to",
					estimate, len(rightBytes))
			}
		})
	}
}
