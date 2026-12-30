package collator

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/xssnick/tonutils-go/address"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm/cell"

	"github.com/xssnick/gton/service/validator/msgpool"
	"github.com/xssnick/gton/service/validator/simplex"
)

func TestExternalWindowDeduplicatesNormalizedMessagesAcrossBlocks(t *testing.T) {
	for _, workers := range []int{-1, 1, 4} {
		t.Run(fmt.Sprintf("workers_%d", workers), func(t *testing.T) {
			req := newExternalWaveFixture(t, 1, 1, 2).request
			req.internalWaveWorkers = workers
			inputs := req.Externals
			invalidRoot, err := tlb.ToCell(&tlb.ExternalMessage{
				DstAddr: address.NewAddress(0, 1, make([]byte, 32)),
				Body:    cell.BeginCell().EndCell(),
			})
			if err != nil {
				t.Fatal(err)
			}
			invalid := externalInput(t, invalidRoot)
			variant := func(input ExternalInput, fee uint64) ExternalInput {
				message := *input.message.Message().AsExternalIn()
				message.ImportFee = tlb.FromNanoTONU(fee)
				root, err := tlb.ToCell(&message)
				if err != nil {
					t.Fatal(err)
				}
				result := externalInput(t, root)
				if result.Ref.Hash == input.Ref.Hash || result.normalizedHash != input.normalizedHash {
					t.Fatal("fixture must change the raw hash while preserving the normalized hash")
				}
				return result
			}

			// Each block receives fresh wire encodings of all prior messages. The
			// first block also has a budget skip which must remain eligible later.
			batches := [][]ExternalInput{
				{invalid, variant(invalid, 1), inputs[0], variant(inputs[0], 1), inputs[1], inputs[2]},
				{variant(invalid, 2), variant(inputs[0], 2), variant(inputs[1], 2), inputs[2]},
				{variant(invalid, 3), variant(inputs[0], 3), variant(inputs[1], 3), variant(inputs[2], 3)},
			}
			for block, batch := range batches {
				req.Externals = batch
				req.MaxExternalAttempts = 2
				candidate, err := testBuilder().BuildShard(context.Background(), req)
				if err != nil {
					t.Fatalf("block %d: %v", block, err)
				}
				stats := candidate.Stats
				switch block {
				case 0:
					if stats.ExternalIncluded != 1 || stats.ExternalNotAccepted != 1 || stats.ExternalInvalid != 1 ||
						stats.ExternalSkippedLimit != 1 || stats.ExternalSkippedDuplicate != 2 {
						t.Fatalf("first block stats: %+v", stats)
					}
				case 1:
					if stats.ExternalIncluded != 1 || stats.ExternalAttempts != 1 || stats.ExternalSkippedDuplicate != 3 {
						t.Fatalf("second block stats: %+v", stats)
					}
				case 2:
					if stats.ExternalAttempts != 0 || stats.ExternalSkippedDuplicate != 4 || len(candidate.Externals) != 0 {
						t.Fatalf("third block retried a processed message: %+v", stats)
					}
				}
				want := [][32]byte{invalid.normalizedHash, inputs[0].normalizedHash, inputs[1].normalizedHash}
				if block > 0 {
					want = append(want, inputs[2].normalizedHash)
				}
				if !slices.Equal(candidate.processedExternals, want) {
					t.Fatalf("block %d processed hashes = %x, want %x", block, candidate.processedExternals, want)
				}
				root, err := cell.FromBOC(candidate.BlockBOC)
				if err != nil {
					t.Fatal(err)
				}
				queueSize := candidate.Stats.OutQueueSize
				req.Previous = PreviousBlock{ID: candidate.ID, Block: root, State: candidate.State, OutQueueSize: &queueSize}
				req.processedExternals = candidate.processedExternals
				req.Header.GenUtime++
				req.Header.GenUtimeMS = uint64(req.Header.GenUtime) * 1000
			}
		})
	}
}

func TestExternalWindowHistorySurvivesArtifactReplayAndResetsAtNextWindow(t *testing.T) {
	fixture := newRuntimeFixture(t, 1, 1, nil, nil, nil)
	defer fixture.close(t)
	session, _ := fixture.session(0x75, 3, 0, time.Now())
	window := productionWindow{
		ID:         WindowID{SessionID: session.ID, StartSlot: 0},
		Leader:     0,
		Authority:  CandidateAuthoritySelf,
		SelfSigner: &runtimeCountingSigner{private: fixture.leaderPriv},
	}
	built := preparedRouteCandidate(t, session, 0, session.Validators[0].PublicKey)
	want := [][32]byte{{1}, {2}, {3}}
	built.processedExternals = want
	emitted, err := fixture.service.signArtifact(session, window, 0, simplex.Genesis(), built)
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := fixture.service.artifactFromRecord(session, window, recordFromArtifact(emitted), emitted.retained(), true)
	if err != nil {
		t.Fatal(err)
	}
	parent, previous := successorLineage(replayed)
	request := slotBuildRequest(ActivatedSession{Session: session}, SessionRecord{}, window, 1, parent, previous, 1, time.Time{})
	if !slices.Equal(request.excludeExternals, want) {
		t.Fatalf("replayed successor history = %x, want %x", request.excludeExternals, want)
	}
	empty, err := fixture.service.signEmptyArtifact(session, window, 1, parent, replayed.Candidate.Block)
	if err != nil {
		t.Fatal(err)
	}
	empty.processedExternals = request.excludeExternals
	empty, err = fixture.service.artifactFromRecord(session, window, recordFromArtifact(empty), empty.retained(), true)
	if err != nil {
		t.Fatal(err)
	}
	parent, previous = successorLineage(empty)
	request = slotBuildRequest(ActivatedSession{Session: session}, SessionRecord{}, window, 2, parent, previous, 1, time.Time{})
	if !slices.Equal(request.excludeExternals, want) {
		t.Fatalf("empty replay lost window history: %x", request.excludeExternals)
	}
	window.ID.StartSlot = session.SlotsPerLeaderWindow
	request = slotBuildRequest(ActivatedSession{Session: session}, SessionRecord{}, window, window.ID.StartSlot, parent, previous, 1, time.Time{})
	if len(request.excludeExternals) != 0 {
		t.Fatalf("new leader window inherited exclusions: %x", request.excludeExternals)
	}
}

// An external that makes the build fail gets no verdict from the attempts it
// failed. The rest of the window must go without it, or every slot of it would
// repeat the fault and lose the other messages as well.
func TestFaultingExternalIsLeftOutOfTheRestOfTheWindow(t *testing.T) {
	type faultCase struct {
		name    string
		workers int
		// finish makes the message fail the block at finish instead of its own
		// execution.
		finish bool
		// included is the number of externals in each of the three slots; the
		// pool gets one more message before the second one.
		included [3]uint32
		attempts [3]uint32
	}
	for _, test := range []faultCase{
		{name: "execution, sequential", workers: -1, included: [3]uint32{0, 3, 0}, attempts: [3]uint32{2, 1, 1}},
		{name: "execution, waves", workers: 4, included: [3]uint32{0, 3, 0}, attempts: [3]uint32{2, 1, 1}},
		{name: "finish", workers: 4, finish: true, included: [3]uint32{0, 1, 0}, attempts: [3]uint32{3, 1, 1}},
	} {
		t.Run(test.name, func(t *testing.T) {
			req := emptyCandidateRequest(t)
			req.internalWaveWorkers = test.workers
			req.MaxExternalAttempts = 100
			good := address.NewAddress(0, 0, bytes.Repeat([]byte{0x11}, 32))
			poison := address.NewAddress(0, 0, bytes.Repeat([]byte{0x78}, 32))
			output := inShardMessage(t, address.NewAddress(0, 0, bytes.Repeat([]byte{0x79}, 32)), 1_000_000)
			code := externalSendLoopCode(t, output, 100)
			req.Previous.State = stateWithAccounts(t, req.Previous.State, activeContracts(t, req.Header.GenUtime,
				activeContract{address: poison, code: code, balance: 1_000_000_000_000},
				activeContract{address: good, code: externalAcceptCode(t), balance: 1_000_000_000_000},
			))
			if test.finish {
				req.Masterchain.Config.basechain.limits.hardLTDelta = 50
			} else {
				proof, err := req.Previous.State.CreateHashUsageProof(func(hash cell.Hash) bool {
					return hash != code.HashKey()
				})
				if err != nil {
					t.Fatal(err)
				}
				if req.Previous.State, err = unwrapCollatedProof(proof); err != nil {
					t.Fatal(err)
				}
			}

			pool := msgpool.New(msgpool.Config{})
			defer pool.Close()
			addReadyExternal(t, pool, good, 1)
			addReadyExternal(t, pool, poison, 2)
			addReadyExternal(t, pool, good, 3)
			for slot := range test.included {
				if slot == 1 {
					addReadyExternal(t, pool, good, 4)
				}
				stream, err := pool.OpenExternalStreamExcluding(targetShardIdent(req.Shard), 16, req.processedExternals)
				if err != nil {
					t.Fatal(err)
				}
				candidate, _, err := testBuilder().buildShardWithReadyExternals(
					t.Context(), req, stream, time.Time{}, time.Time{}, 16, time.Time{}, time.Time{})
				_ = stream.Close()
				if err != nil {
					t.Fatalf("slot %d: %v", slot, err)
				}
				if candidate.Stats.ExternalIncluded != test.included[slot] ||
					candidate.Stats.CollationAttempts != test.attempts[slot] {
					t.Fatalf("slot %d included %d externals in %d attempts, want %d in %d", slot,
						candidate.Stats.ExternalIncluded, candidate.Stats.CollationAttempts,
						test.included[slot], test.attempts[slot])
				}
				if err = pool.Complete(candidate.Externals); err != nil {
					t.Fatal(err)
				}
				req.processedExternals = candidate.processedExternals
			}
			if pooled := pool.Stats().Pooled; pooled != 4 {
				t.Fatalf("pool holds %d messages, want all 4", pooled)
			}
		})
	}
}

// Messages of a block that did not fit are not at fault and stay available to
// the next slot of the window.
func TestOverflowDoesNotExcludeExternals(t *testing.T) {
	processed := [][32]byte{{1}}
	transcript := []ExternalInput{{normalizedHash: [32]byte{2}}}
	var excluded [][32]byte
	_, err := retryCollation(t.Context(), func(attempt collationAttempt) (*Candidate, error) {
		if !attempt.skipExternals() {
			return nil, sizeLimitError{estimate: 200, produced: 200, limit: 100}
		}
		excluded = attempt.excludedExternals(processed, transcript)

		return &Candidate{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(excluded, processed) {
		t.Fatalf("excluded after an overflow = %x, want %x", excluded, processed)
	}
}
