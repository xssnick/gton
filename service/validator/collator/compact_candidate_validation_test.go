package collator

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/xssnick/tonutils-go/tvm"
	"github.com/xssnick/tonutils-go/tvm/cell"

	"github.com/xssnick/gton/service/validator/msgpool"
	"github.com/xssnick/gton/service/validator/simplex"
)

// withGlobalVersion is req with its own copy of the reference masterchain
// config at version, so a candidate collated under one version can be offered
// to a validator whose reference state is at another.
func withGlobalVersion(req ShardRequest, version uint32) ShardRequest {
	config := *req.Masterchain.Config
	config.globalVersion = version
	req.Masterchain.Config = &config

	return req
}

// Candidate validation is the one place that binds a block's form to the
// global version of its reference masterchain state, and it binds both parts
// in both directions: the serialization flag (ValidateQuery
// try_unpack_mc_state, "wrong serialize_mode_23 flag in block info") and the
// state update format (compute_next_state calls the apply of exactly one
// format). A candidate in the form of the other version is a rejection, never
// an abstain.
func TestCandidateValidationBindsBlockFormatToGlobalVersion(t *testing.T) {
	t.Parallel()

	base, _ := benchMainnetRequest(t, benchMainnetFiller)
	for _, built := range []uint32{classicBlockVersion, compactStateUpdateVersion} {
		req := withGlobalVersion(base, built)
		candidate, err := testBuilder().BuildShard(t.Context(), req)
		if err != nil {
			t.Fatalf("collate at version %d: %v", built, err)
		}
		format := assertCandidateBlockFormat(t, candidate, built)

		for _, judged := range []uint32{classicBlockVersion, compactStateUpdateVersion} {
			t.Run(fmt.Sprintf("built at %d, judged at %d", built, judged), func(t *testing.T) {
				prepared, err := runLazyBudgetValidation(
					t, withGlobalVersion(req, judged), candidate, nil, nil, nil,
				)
				if built == judged {
					if err != nil {
						t.Fatalf("a candidate in the form of its own version was refused: %v", err)
					}
					if prepared.verified.stateUpdate.Header().Compact != format.header.Compact {
						t.Fatal("validation decided an update of another format than the block carries")
					}
					return
				}
				if !errors.Is(err, ErrInvalidInput) ||
					!strings.Contains(err.Error(), "wrong serialize_mode_23 flag in block info") {
					t.Fatalf("a candidate in the form of version %d judged at %d = %v, want the flag rejection",
						built, judged, err)
				}
			})
		}

		// The two halves are separate rules. With the flag as the judging
		// version wants it and the update still in the other format, the
		// rejection moves to the update — it does not disappear.
		for _, judged := range []uint32{classicBlockVersion, compactStateUpdateVersion} {
			if judged == built {
				continue
			}
			prepared, err := prepareValidationCandidate(
				t.Context(),
				candidateValidationArtifact(candidate),
				req.CreatedBy,
				collatedDataPolicy{},
				[]PreviousBlock{req.Previous},
			)
			if err != nil {
				t.Fatal(err)
			}
			prepared.verified.block.BlockInfo.Flags ^= blockInfoFlagNoIntHashes
			err = prepared.bindConfig(t.Context(), withGlobalVersion(req, judged).Masterchain.Config)
			if !errors.Is(err, ErrInvalidInput) || !strings.Contains(err.Error(), "state update format") {
				t.Fatalf("update of version %d under the flag of version %d = %v, want the format rejection",
					built, judged, err)
			}
			if prepared.stateRoot != nil || prepared.verified.stateUpdate != nil {
				t.Fatal("an update in the wrong format was applied before it was refused")
			}
		}
	}
}

// flags <= 3 is the whole of what the header itself allows; anything above is
// not a BlockInfo at any version.
func TestVerifyHeaderAndIDAllowsTheSerializationFlag(t *testing.T) {
	req := emptyCandidateRequest(t)
	candidate, err := testBuilder().BuildShard(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	header := parseCandidateBlockFormat(t, candidate).block.BlockInfo
	for flags := uint32(0); flags < 8; flags++ {
		probe := header
		probe.Flags = flags&^1 | header.Flags&1
		err = verifyHeaderAndID(&probe, candidate)
		if flags <= 3 && err != nil {
			t.Fatalf("header flags %#x refused: %v", probe.Flags, err)
		}
		if flags > 3 && (!errors.Is(err, ErrInvalidInput) || !strings.Contains(err.Error(), "unsupported block header flags")) {
			t.Fatalf("header flags %#x = %v, want the flags rejection", probe.Flags, err)
		}
	}
}

// The reference rejects an unaligned start lt in ValidateQuery::init_parse for
// shard and masterchain blocks alike.
func TestVerifyHeaderAndIDRequiresAlignedStartLT(t *testing.T) {
	candidate, err := testBuilder().BuildShard(t.Context(), emptyCandidateRequest(t))
	if err != nil {
		t.Fatal(err)
	}
	header := parseCandidateBlockFormat(t, candidate).block.BlockInfo
	if err = verifyHeaderAndID(&header, candidate); err != nil {
		t.Fatal(err)
	}

	header.StartLt++
	header.EndLt++
	err = verifyHeaderAndID(&header, candidate)
	if !errors.Is(err, ErrInvalidInput) || !strings.Contains(err.Error(), "is not aligned") {
		t.Fatalf("unaligned start lt = %v, want the alignment rejection", err)
	}
}

// The full-collated shard path at version 19: validation judges the compact
// update over the predecessor the candidate's own proof carries, hands back no
// state of its own, and the caller's announced apply over the full parent it
// holds produces the same successor.
//
// The I/O of that apply on a store-shaped parent is exact and is pinned: one
// load per cell the bitmap descends, the root excepted, and none for anything
// else. It is NOT bounded by what the old format read. The compact right side
// prunes every reused cell a pruned branch is smaller than, childless ones
// included, where a MERKLE_UPDATE built here ships small subtrees whole — so
// more parents have to be descended to reach the boundaries, and the same
// mainnet block costs about a fifth more loads (2542 against 2141) while its
// bytes shrink by a sixth. That is a property of the update, not of this
// apply: whoever applies this bitmap has to open the cells it descends.
func TestCompactCandidateProofBackedValidationAndLiveApply(t *testing.T) {
	t.Parallel()

	loads := map[uint32]int{}
	for _, version := range []uint32{classicBlockVersion, compactStateUpdateVersion} {
		req := benchMainnetCollatedRequest(t, 1)
		req.Masterchain.Config.globalVersion = version
		candidate, err := testBuilder().BuildShard(t.Context(), req)
		if err != nil {
			t.Fatalf("collate the mainnet fixture at version %d: %v", version, err)
		}
		assertBenchMainnetCollated(t, candidate)
		assertCandidateBlockFormat(t, candidate, version)

		lazified := newAdvLazifier()
		lazyReq := req
		lazyReq.Previous.State = lazified.root(t, req.Previous.State)
		done := make(chan probeApplyResult, 1)
		announcements := 0
		prepared, err := runLazyBudgetValidation(
			t,
			lazyReq,
			candidate,
			func(update *PreparedStateUpdate) {
				announcements++
				go probeLiveSuccessorApply(lazyReq.Previous.State, update, done)
			},
			NewSemanticVerifier(tvm.NewTVM()),
			func(request *ShardVerificationRequest) {
				request.Neighbors = collatedNeighborQueues(t, req, candidate)
			},
		)
		if err != nil {
			t.Fatalf("validate the version %d proof-backed candidate: %v", version, err)
		}
		if !prepared.substituted || announcements != 1 {
			t.Fatalf("version %d: substituted=%t, announced %d times", version, prepared.substituted, announcements)
		}
		if _, opened := prepared.liveSuccessor().Over(lazyReq.Previous.State, lazyReq.Previous.State); opened {
			t.Fatalf("version %d: a proof-backed run offered its narrow root back", version)
		}
		result := <-done
		if result.err != nil {
			t.Fatalf("version %d: announced apply over the full parent: %v", version, result.err)
		}
		if result.root.HashKeyAt(0) != prepared.stateRoot.HashKeyAt(0) || result.root == prepared.stateRoot {
			t.Fatalf("version %d: the live successor is not a separate tree of the asserted state", version)
		}
		total, _ := advLazyLoads(lazified)
		asyncLoads := advLazySiteLoads(lazified, "collator.probeLiveSuccessorApply")
		if total != asyncLoads || asyncLoads == 0 {
			t.Fatalf("version %d: validation itself read %d cells of the resident parent; the live apply read %d",
				version, total-asyncLoads, asyncLoads)
		}
		loads[version] = asyncLoads
		if version == compactStateUpdateVersion {
			opened := compactUpdateOpenedCells(t, req.Previous.State.WithoutTrace(), candidate.StateUpdate)
			if asyncLoads != len(opened)-1 {
				t.Fatalf("the compact apply made %d loads for a bitmap that descends %d cells below the root",
					asyncLoads, len(opened)-1)
			}
		}
	}
	t.Logf("live-parent apply loads on the mainnet block: MERKLE_UPDATE %d, CompactMerkleUpdate %d",
		loads[classicBlockVersion], loads[compactStateUpdateVersion])
}

// A candidate whose collated previous-state proof leaves out a cell its
// bitmap descends is rejected, as the reference rejects it with VmVirtError —
// and it is rejected by the apply, the only check that can see it: the
// candidate is otherwise intact.
func TestCompactCandidateRejectsAProofNarrowerThanItsBitmap(t *testing.T) {
	t.Parallel()

	req := benchMainnetCollatedRequest(t, 1)
	req.Masterchain.Config.globalVersion = compactStateUpdateVersion
	candidate, err := testBuilder().BuildShard(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := prepareValidationCandidate(
		t.Context(),
		candidateValidationArtifact(candidate),
		req.CreatedBy,
		collatedDataPolicy{},
		[]PreviousBlock{req.Previous},
	)
	if err != nil {
		t.Fatal(err)
	}
	if !prepared.substituted {
		t.Fatal("the fixture candidate is not proof-backed")
	}

	// The honest proof first, so the narrow one fails for the reason tested.
	honest := prepared.previous[0].State
	update, err := PrepareStateUpdate(candidate.StateUpdate, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = update.ApplyTo(context.Background(), honest); err != nil {
		t.Fatalf("the candidate's own proof does not carry its update: %v", err)
	}

	// The narrowest proof of the same state: its root and nothing below.
	reads := cell.NewReadSet(req.Previous.State.WithoutTrace())
	if _, err = reads.Root().BeginParse(); err != nil {
		t.Fatal(err)
	}
	proof, err := reads.Proof()
	if err != nil {
		t.Fatal(err)
	}
	narrow, err := cell.UnwrapProofVirtualized(proof, honest.Hash())
	if err != nil {
		t.Fatal(err)
	}
	prepared.previous[0].State = narrow
	err = prepared.bindConfig(t.Context(), req.Masterchain.Config)
	if !errors.Is(err, ErrInvalidInput) || !strings.Contains(err.Error(), "pruned previous state cell") {
		t.Fatalf("a proof narrower than the bitmap = %v, want the pruned-source rejection", err)
	}
	if prepared.stateRoot != nil {
		t.Fatal("a successor was kept from an apply that failed")
	}
}

// A previous-state cell this node cannot read fails the validation of a
// compact candidate as a local error. Classified as ErrInvalidInput it would
// become a vote against a block this node never judged.
func TestCompactCandidateStoreReadFailureIsNotAVerdict(t *testing.T) {
	t.Parallel()

	req, _ := benchMainnetRequest(t, benchMainnetFiller)
	req = withGlobalVersion(req, compactStateUpdateVersion)
	candidate, err := testBuilder().BuildShard(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}

	// The first cell below the root that the bitmap descends is the one whose
	// read fails; the walk reaches it on every apply.
	lazified := newAdvLazifier()
	healthy := lazified.root(t, req.Previous.State)
	update, err := PrepareStateUpdate(candidate.StateUpdate, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = update.ApplyTo(context.Background(), healthy); err != nil {
		t.Fatalf("apply over the healthy store-shaped parent: %v", err)
	}
	lazified.mu.Lock()
	var victim cell.Hash
	for hash := range lazified.seen {
		victim = hash
		break
	}
	lazified.mu.Unlock()

	readFailure := errors.New("pebble: i/o timeout")
	broken, _ := storeShapedTree(t, req.Previous.State, map[cell.Hash]error{victim: readFailure})
	lazyReq := req
	lazyReq.Previous.State = broken
	_, err = runLazyBudgetValidation(t, lazyReq, candidate, nil, nil, nil)
	if err == nil {
		t.Fatal("validation over a parent with a failing read succeeded")
	}
	if !errors.Is(err, cell.ErrMerkleUpdateSourceLoad) || !errors.Is(err, readFailure) {
		t.Fatalf("the read failure lost its class or its cause: %v", err)
	}
	if errors.Is(err, ErrInvalidInput) || errors.Is(err, ErrUnsupported) || errors.Is(err, ErrSizeLimit) ||
		errors.Is(err, ErrCollatedRootNotFound) || errors.Is(err, ErrAcquisitionNotReady) {
		t.Fatalf("a local read failure was classified as a candidate verdict: %v", err)
	}
}

// The masterchain session path through the real entry point: the acquisition
// reads the version from the previous masterchain state, so a candidate
// collated in the version 19 form over a version 18 state is rejected there.
func TestSessionValidationRejectsTheFormatOfAnotherVersion(t *testing.T) {
	fixture, shardState := localValidationMasterFixture(t)
	if fixture.request.Config.globalVersion >= compactStateUpdateVersion {
		t.Fatal("the masterchain fixture state is already at the compact version")
	}
	session := localMasterTestSession(t, fixture.request.Groups)
	fixture.request.CreatedBy = session.Validators[0].PublicKey

	// The collator is told version 19; the state it builds on still says 18.
	config := *fixture.request.Config
	config.globalVersion = compactStateUpdateVersion
	request := fixture.request
	request.Config = &config
	request.GlobalBalance = &masterBalanceTestCalculator{}
	candidate, err := testBuilder().BuildMaster(t.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	assertCandidateBlockFormat(t, candidate, compactStateUpdateVersion)

	pool := msgpool.New(msgpool.Config{})
	t.Cleanup(pool.Close)
	acquisition, err := NewLocalAcquisition(LocalAcquisitionOptions{
		Builder: testBuilder(),
		Store: &localValidationStore{states: []localValidationState{
			{block: fixture.request.Previous.ID, root: fixture.request.Previous.State},
			{block: fixture.oldShard, root: shardState},
		}},
		Groups:    &localAcquisitionTestGroups{snapshot: fixture.request.Groups},
		Messages:  pool,
		Semantics: testCandidateTransitionVerifier,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = acquisition.ValidateCandidate(t.Context(), ValidationRequest{
		Session:  session,
		Update:   localValidationSessionUpdate(t, session.Session, fixture.request.Groups, fixture.request.Previous.ID),
		Previous: []PreviousBlock{fixture.request.Previous},
		Candidate: simplex.Candidate{
			Leader:           0,
			Block:            candidate.ID,
			CollatedFileHash: candidate.CollatedFileHash,
		},
		BlockBOC:     candidate.BlockBOC,
		CollatedData: candidate.CollatedData,
	})
	if !errors.Is(err, ErrInvalidInput) || !strings.Contains(err.Error(), "wrong serialize_mode_23 flag in block info") {
		t.Fatalf("a version 19 masterchain candidate over a version 18 state = %v, want the flag rejection", err)
	}
}
