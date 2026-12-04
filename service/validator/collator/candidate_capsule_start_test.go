package collator

import (
	"bytes"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"

	"github.com/xssnick/gton/service/validator/simplex"
)

// The broadcast payload is the third serialization of one candidate's cells,
// and on the mainnet fixture it costs more than the two component
// serializations put together. Where it starts therefore decides what delivery
// pays: encodeForBroadcast blocks in payloadFor until the capsule is ready, so
// every millisecond the capsule has not overlapped with something is a
// millisecond the block waits before it is on the wire.
//
// Both root sets are final before either component BOC exists — the block root
// since the block was assembled, the collated roots the moment buildCollatedRoots
// returns — so the capsule is started there. Started after the join instead, the
// only work left to overlap was finalization, signing, the marker fsync and the
// commit, and the collated serialization it could have run underneath had
// already been paid serially.
//
// This is the structural half of the pin: the runtime half is
// TestBroadcastCapsuleStartsAfterVerdictDuringSerialization below.
func TestBroadcastCapsuleStartsWithItsRootsNotWithTheBOCs(t *testing.T) {
	order := methodCallOrder(t, "build.go", "serializeCollatedData", "c", "cell", "simplex")
	roots := slices.Index(order, "buildCollatedRoots")
	launch := slices.Index(order, "PrepareCandidateAsync")
	serialize := slices.Index(order, "ToBOCWithOptionsErr")
	switch {
	case launch < 0:
		t.Fatalf("serializeCollatedData no longer starts the broadcast payload: %v", order)
	case roots < 0:
		t.Fatalf("serializeCollatedData no longer builds the collated roots: %v", order)
	case launch < roots:
		t.Fatalf("the broadcast payload is started before its collated roots exist: %v", order)
	case serialize < 0:
		t.Fatalf("serializeCollatedData no longer serializes the collated data: %v", order)
	case serialize < launch:
		t.Fatalf(
			"the broadcast payload is started after the collated data is serialized, "+
				"so it no longer overlaps it: %v",
			order,
		)
	}

	// And the far side of the same pin. finish() joins the two component
	// serializations before it does anything else; a capsule started there is a
	// capsule that overlaps neither of them, which is the whole defect.
	if joined := methodCallOrder(t, "build.go", "finish", "simplex"); slices.Contains(joined, "PrepareCandidateAsync") {
		t.Fatalf("finish() starts the broadcast payload after joining both serializations: %v", joined)
	}
}

// broadcastCandidate is the consensus identity of a locally built candidate: the
// four values the capsule is bound against before it is asked for a payload.
func broadcastCandidate(candidate *Candidate) simplex.Candidate {
	broadcast := simplex.Candidate{
		Block: ton.BlockIDExt{
			Workchain: candidate.ID.Workchain,
			Shard:     candidate.ID.Shard,
			SeqNo:     candidate.ID.SeqNo,
			RootHash:  candidate.ID.RootHash,
			FileHash:  candidate.ID.FileHash,
		},
		CollatedFileHash: candidate.CollatedFileHash,
	}
	broadcast.ID = broadcast.ComputeID(0)

	return broadcast
}

// Hold the collated BOC writer inside a real cell read while the block-size
// verdict is outstanding. Once the verdict arrives, only the V2 compressor can
// read the block root. Seeing that read before releasing the BOC writer proves
// the two serializers actually overlap, including when the verdict arrives late.
func TestBroadcastCapsuleStartsAfterVerdictDuringSerialization(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var collatedRead, blockRead atomic.Bool
		release := make(chan struct{})
		collatedCell := cell.BeginCell().MustStoreUInt(1, 8).EndCell()
		collatedRoot := lazyStubWithLoader(t, collatedCell, func(cell.Hash) (*cell.Cell, error) {
			collatedRead.Store(true)
			<-release
			return collatedCell, nil
		})
		blockCell := cell.BeginCell().MustStoreUInt(2, 8).EndCell()
		blockRoot := lazyStubWithLoader(t, blockCell, func(cell.Hash) (*cell.Cell, error) {
			blockRead.Store(true)
			return blockCell, nil
		})

		c := collation{
			ctx:    t.Context(),
			config: &Config{maxCollatedBytes: 1 << 20},
			limits: &blockLimitStatus{},
			master: &masterCollation{shardTops: []ShardTop{{}}, topBlockDescrSet: collatedRoot},
		}
		verdict := make(chan bool, 1)
		done := make(chan error, 1)
		go func() {
			_, _, _, err := c.serializeCollatedData(nil, blockRoot, 1, 1, verdict)
			done <- err
		}()
		synctest.Wait()
		if !collatedRead.Load() || blockRead.Load() {
			t.Errorf("before the block verdict: collated cell read %v, block cell read %v", collatedRead.Load(), blockRead.Load())
		}

		verdict <- true
		synctest.Wait()
		if !blockRead.Load() {
			t.Error("compression never read the block while the collated BOC writer was blocked")
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

// A finished mainnet candidate must deliver the same wire bytes through the
// collator's prebuilt capsule and through ordinary synchronous serialization.
func TestBroadcastCapsuleMatchesMainnetCandidate(t *testing.T) {
	req := benchMainnetCollatedRequest(t, 1)
	candidate, err := testBuilder().BuildShard(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	assertBenchMainnetCollated(t, candidate)

	broadcast := broadcastCandidate(candidate)
	got, err := simplex.SerializeCandidateForBroadcastPrepared(broadcast, candidate.prepared)
	if err != nil {
		t.Fatal(err)
	}
	want, err := simplex.SerializeCandidateForBroadcast(broadcast, candidate.BlockBOC, candidate.CollatedData)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.Data, want.Data) || !bytes.Equal(got.Extra, want.Extra) {
		t.Fatal("the prepared mainnet candidate differs from the synchronously serialized broadcast")
	}
}

// Measure the delivery latency separately from the time a fresh payload takes
// over the same resident roots. Both arms include framing the candidate.
func BenchmarkBroadcastCapsuleDeliveryMainnet(b *testing.B) {
	req := benchMainnetCollatedRequest(b, 1)
	builder := testBuilder()
	var delivery, fresh time.Duration
	for b.Loop() {
		candidate, err := builder.BuildShard(b.Context(), req)
		if err != nil {
			b.Fatal(err)
		}
		broadcast := broadcastCandidate(candidate)

		started := time.Now()
		if _, err = simplex.SerializeCandidateForBroadcastPrepared(broadcast, candidate.prepared); err != nil {
			b.Fatal(err)
		}
		delivery += time.Since(started)

		started = time.Now()
		prepared, err := simplex.PrepareCandidate(candidate.ID.SeqNo, candidate.built.root, candidate.built.collated,
			[32]byte(candidate.ID.FileHash), candidate.CollatedFileHash,
			simplex.PayloadCellHint(candidate.BlockBOC, candidate.CollatedData))
		if err != nil {
			b.Fatal(err)
		}
		if _, err = simplex.SerializeCandidateForBroadcastPrepared(broadcast, prepared); err != nil {
			b.Fatal(err)
		}
		fresh += time.Since(started)
	}
	b.ReportMetric(float64(delivery.Nanoseconds())/float64(b.N), "delivery-ns/op")
	b.ReportMetric(float64(fresh.Nanoseconds())/float64(b.N), "fresh-ns/op")
}
