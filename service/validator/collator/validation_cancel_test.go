package collator

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

// candidateVerdictClasses are the error classes the session backend turns into
// a vote against the candidate (classifyLocalCandidateError), plus the local
// replay failure it captures for offline analysis.
var candidateVerdictClasses = []error{
	ErrInvalidInput, ErrUnsupported, ErrSizeLimit, ErrCollatedRootNotFound, ErrSemanticExecution,
}

func requireCancellationNotVerdict(t *testing.T, what string, err error) {
	t.Helper()

	if err == nil {
		t.Fatalf("%s: a cancelled validation reported success", what)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("%s: the cancellation lost its cause: %v", what, err)
	}
	for _, class := range candidateVerdictClasses {
		if errors.Is(err, class) {
			t.Fatalf("%s: a cancellation was classified as a candidate verdict (%v): %v", what, class, err)
		}
	}
}

// An apply interrupted through its context reached no verdict, on every route
// candidate validation applies a compact update through. The reference draws
// the same line in ValidateQuery::compute_next_state: a cancelled
// CompactMerkleUpdate::apply is a fatal_error carrying the cancellation, never
// "cannot apply CompactMerkleUpdate from block".
func TestCancelledStateUpdateApplyIsNotAVerdict(t *testing.T) {
	fixture := newStateUpdateFixture(t, 0x31)
	prepared, err := PrepareStateUpdate(fixture.compact, false)
	if err != nil {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	_, err = prepared.ApplyTo(cancelled, fixture.parent)
	if !errors.Is(err, cell.ErrMerkleUpdateCanceled) || !errors.Is(err, context.Canceled) {
		t.Fatalf("apply under an ended context = %v, want ErrMerkleUpdateCanceled wrapping context.Canceled", err)
	}
	classified := candidateStateUpdateError("apply", err)
	requireCancellationNotVerdict(t, "classified apply error", classified)
	if !errors.Is(classified, cell.ErrMerkleUpdateCanceled) {
		t.Fatalf("the classified error lost its class: %v", classified)
	}

	previous := []PreviousBlock{{State: fixture.parent}}
	for name, route := range map[string]func() error{
		"prepared apply": func() error {
			_, _, _, applyErr := applyPreparedCandidateStateUpdate(cancelled, previous, prepared)
			return applyErr
		},
		"standalone transition check": func() error {
			return verifyStateTransition(cancelled, fixture.parent, fixture.successor, prepared)
		},
		"proof-backed bind": func() error {
			capsule := &preparedValidationCandidate{}
			capsule.verified.stateUpdate = prepared
			return capsule.bindProofBackedState(cancelled, fixture.provenParent)
		},
	} {
		requireCancellationNotVerdict(t, name, route())
	}

	// Under a live context the same update applies to the same parent, so what
	// was reported above is the cancellation and nothing about the fixture.
	if err = verifyStateTransition(context.Background(), fixture.parent, fixture.successor, prepared); err != nil {
		t.Fatalf("standalone transition check under a live context: %v", err)
	}

	// A MERKLE_UPDATE has no cancellation point, here as in the reference.
	classic, err := PrepareStateUpdate(fixture.classic, false)
	if err != nil {
		t.Fatal(err)
	}
	root, err := classic.ApplyTo(cancelled, fixture.parent)
	if err != nil {
		t.Fatalf("MERKLE_UPDATE apply under an ended context: %v", err)
	}
	if root.HashKeyAt(0) != fixture.successor.HashKeyAt(0) {
		t.Fatal("MERKLE_UPDATE apply under an ended context produced another state")
	}
}

// pollLimitedContext ends at its limit-th poll: Err reports nothing for the
// first limit calls and the cancellation from then on. Candidate validation
// observes its context by polling, so stepping the limit through a run places
// the cancellation at every point the run can notice it.
type pollLimitedContext struct {
	context.Context

	limit int64
	polls atomic.Int64
	once  sync.Once
	done  chan struct{}
}

func newPollLimitedContext(limit int64) *pollLimitedContext {
	return &pollLimitedContext{Context: context.Background(), limit: limit, done: make(chan struct{})}
}

func (c *pollLimitedContext) Err() error {
	if c.polls.Add(1) <= c.limit {
		return nil
	}
	c.once.Do(func() { close(c.done) })

	return context.Canceled
}

func (c *pollLimitedContext) Done() <-chan struct{} { return c.done }

// sessionValidationForTest is the session path of one candidate under ctx:
// the capsule stages in the order LocalAcquisition.ValidateCandidate runs them,
// with the real replay. It reports whether the run stood on the candidate's
// own proof instead of the resident predecessor.
func sessionValidationForTest(ctx context.Context, req ShardRequest, candidate *Candidate) (bool, error) {
	prepared, err := prepareValidationCandidate(
		ctx,
		candidateValidationArtifact(candidate),
		req.CreatedBy,
		collatedDataPolicy{},
		[]PreviousBlock{req.Previous},
	)
	if err != nil {
		return false, err
	}
	if err = prepared.bindConfig(ctx, req.Masterchain.Config); err != nil {
		return prepared.substituted, err
	}
	verification := shardVerificationRequest(req, prepared.candidate)
	verification.NeighborShardEndLT = req.NeighborShardEndLT
	verification.Semantics = NewSemanticVerifier(tvm.NewTVM())

	return prepared.substituted, verifyPreparedShardCandidate(ctx, verification, prepared)
}

// Wherever a validation notices that it was cancelled — the capsule stages, the
// compact apply, an account lane, a transaction — it ends as cancelled. It
// never ends as a rejection of the candidate, which would make this node log
// and count a vote against a block the network has already finalized, and
// never as a success.
//
// The candidate is the mainnet block in the version 19 form, validated the
// three ways a compact update is applied: over the resident predecessor
// (session path without collated data), over the candidate's own proof (session
// path with full collated data) and on the standalone route.
//
// Each route re-runs the validation once per cancellation point. Under -short
// the sweep is thinner: the per-account and per-transaction tail is sampled at
// a quarter of the points, and the two session routes cancel one by one only at
// their first 48 polls. The standalone route keeps all 192, because the polls
// of the compact apply lie among them and it is the route that has to see a
// cancellation land there.
func TestCandidateValidationCancelledAtAnyPollIsNotAVerdict(t *testing.T) {
	plain := withGlobalVersion(benchMainnetRequestForCancel(t, false), compactStateUpdateVersion)
	collated := withGlobalVersion(benchMainnetRequestForCancel(t, true), compactStateUpdateVersion)

	for _, route := range []struct {
		name        string
		req         ShardRequest
		proofBacked bool
		// applyReports says the route hands the apply's own error back, so a
		// cancellation that lands inside the apply is visible as its class. The
		// session path instead polls its context right after joining the apply.
		applyReports bool
		// shortDense is how many leading polls are still cancelled at one by
		// one under -short.
		shortDense int64
		run        func(ctx context.Context, req ShardRequest, candidate *Candidate) (bool, error)
	}{
		{name: "session/resident", req: plain, shortDense: 48, run: sessionValidationForTest},
		{name: "session/proof-backed", req: collated, proofBacked: true, shortDense: 48, run: sessionValidationForTest},
		{
			name: "standalone", req: plain, applyReports: true, shortDense: 192,
			run: func(ctx context.Context, req ShardRequest, candidate *Candidate) (bool, error) {
				verification := shardVerificationRequest(req, candidate)
				verification.NeighborShardEndLT = req.NeighborShardEndLT
				verification.Semantics = NewSemanticVerifier(tvm.NewTVM())

				return false, verifyShardCandidateForTest(ctx, verification)
			},
		},
	} {
		t.Run(route.name, func(t *testing.T) {
			candidate, err := testBuilder().BuildShard(t.Context(), route.req)
			if err != nil {
				t.Fatalf("collate: %v", err)
			}
			if !assertCandidateBlockFormat(t, candidate, compactStateUpdateVersion).header.Compact {
				t.Fatal("the fixture candidate does not carry a compact update")
			}

			unlimited := newPollLimitedContext(1 << 62)
			proofBacked, err := route.run(unlimited, route.req, candidate)
			if err != nil {
				t.Fatalf("validation under a live context: %v", err)
			}
			if proofBacked != route.proofBacked {
				t.Fatalf("the run stood on the candidate's proof: %t, want %t", proofBacked, route.proofBacked)
			}
			polls := unlimited.polls.Load()
			if polls < 32 {
				t.Fatalf("the run polled its context %d times, too few for this test to mean anything", polls)
			}

			// Every poll up to a bound, then evenly through the rest: the first
			// polls are the distinct stages and the apply, the long tail is the
			// per-account and per-transaction ones.
			dense, sparse := int64(192), int64(96)
			if testing.Short() {
				dense, sparse = route.shortDense, 24
			}
			step := max((polls-dense)/sparse, 1)
			checked, insideApply := 0, 0
			for limit := int64(0); limit < polls; limit++ {
				if limit >= dense && (limit-dense)%step != 0 {
					continue
				}
				_, err = route.run(newPollLimitedContext(limit), route.req, candidate)
				requireCancellationNotVerdict(t, fmt.Sprintf("cancelled at poll %d of %d", limit, polls), err)
				if errors.Is(err, cell.ErrMerkleUpdateCanceled) {
					insideApply++
				}
				checked++
			}
			if route.applyReports && insideApply == 0 {
				t.Fatal("no cancellation point landed inside the compact apply")
			}
			t.Logf("%d polls in a complete run, %d cancellation points checked, %d of them reported by the apply",
				polls, checked, insideApply)
		})
	}
}

func benchMainnetRequestForCancel(t *testing.T, collated bool) ShardRequest {
	t.Helper()

	if collated {
		return benchMainnetCollatedRequest(t, 1)
	}
	req, _ := benchMainnetRequest(t, benchMainnetFiller)

	return req
}

// cancellingBalanceCalculator ends the validation while the global balance of
// the candidate's own state is being computed, and reports that balance off by
// one — a result that, taken at face value, rejects the candidate.
type cancellingBalanceCalculator struct {
	candidateSeqno uint32
	cancel         context.CancelFunc
}

func (c *cancellingBalanceCalculator) CalculateGlobalBalance(
	ctx context.Context,
	master PreviousBlock,
	version uint32,
) (*big.Int, error) {
	honest := masterBalanceTestCalculator{}
	result, err := honest.CalculateGlobalBalance(ctx, master, version)
	if err != nil || master.ID.SeqNo != c.candidateSeqno {
		return result, err
	}
	c.cancel()

	return result.Add(result, big.NewInt(1)), nil
}

// The reference polls its limits between the global balance it waited for and
// the verdict on it (ValidateQuery::finish_query). A masterchain validation
// that was cancelled during that wait therefore ends as cancelled, whatever the
// balance it was handed says about the candidate.
func TestMasterValidationCancelledDuringGlobalBalanceIsNotAVerdict(t *testing.T) {
	fixture := newMasterBuildFixture(t, false)
	req := fixture.request
	req.Config.globalVersion = compactStateUpdateVersion
	req.ShardTops = nil
	req.GlobalBalance = &masterBalanceTestCalculator{}
	candidate, err := testBuilder().BuildMaster(t.Context(), req)
	if err != nil {
		t.Fatalf("collate masterchain block: %v", err)
	}
	verification := MasterVerificationRequest{
		Previous:  req.Previous,
		Config:    req.Config,
		Groups:    req.Groups,
		Semantics: NewSemanticVerifier(tvm.NewTVM()),
		Candidate: candidate,
	}

	// The off-by-one balance alone is a rejection: this is the verdict the
	// cancellation must take precedence over.
	verification.GlobalBalance = &masterBalanceTestCalculator{nextDelta: 1}
	err = verifyMasterCandidateForTest(t.Context(), verification)
	if !errors.Is(err, ErrInvalidInput) || !strings.Contains(err.Error(), "stored global balance") {
		t.Fatalf("validation with a wrong candidate balance = %v, want the balance rejection", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	verification.GlobalBalance = &cancellingBalanceCalculator{candidateSeqno: candidate.ID.SeqNo, cancel: cancel}
	err = verifyMasterCandidateForTest(ctx, verification)
	if ctx.Err() == nil {
		t.Fatal("the candidate's global balance was never computed, so nothing was cancelled")
	}
	requireCancellationNotVerdict(t, "validation cancelled during the candidate's global balance", err)
}

// An account lane polls the cancellation before anything else, as the
// reference's CheckAccountTxs::try_check polls its limits in its first
// statement. The lane here is one that could only be refused — it carries no
// account block — so a replay that looked at the lane first would report a
// verdict on a validation that is already over.
func TestAccountReplayPollsCancellationFirst(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	replay := &semanticReplay{ctx: ctx}

	live := replay.replayAccount(&semanticAccountLane{})
	if !errors.Is(live, ErrInvalidInput) {
		t.Fatalf("replay of a lane without an account block = %v, want it refused", live)
	}

	cancel()
	requireCancellationNotVerdict(t, "replay of an account lane under an ended context",
		replay.replayAccount(&semanticAccountLane{}))
}

// The descriptor check polls the context itself, so a cancellation can surface
// from inside it. That says nothing about the descriptor either.
func TestCancelledTopBlockDescrCheckIsNotAVerdict(t *testing.T) {
	fx := newMasterBuildFixture(t, false)
	acquisition := &LocalAcquisition{configs: localConfigCache{entries: make(map[localConfigKey]localPreparedConfig)}}
	master, err := acquisition.masterView(fx.request.Previous, fx.oldState, fx.request.Groups)
	if err != nil {
		t.Fatal(err)
	}
	sf := newTopSignaturesFixture(t, 3)
	var root *cell.Cell
	{
		old := masterBuildShardBlockRoot(t, tlb.ShardIdent{WorkchainID: 0}, 0, fx.oldShard.SeqNo+1, fx.request.Header.GenUtime, 0, nil)
		var h tlb.BlockHeader
		info, _ := old.PeekRef(0)
		if err := tlb.Parse(&h, info); err != nil {
			t.Fatal(err)
		}
		h.GenCatchainSeqno = sf.prepared.CatchainSeqno()
		h.GenValidatorListHashShort = sf.prepared.Hash()
		id := master.context.ID
		h.MasterRef = &tlb.ExtBlkRef{SeqNo: id.SeqNo, RootHash: id.RootHash, FileHash: id.FileHash}
		ic, err := h.ToCell()
		if err != nil {
			t.Fatal(err)
		}
		flow, _ := old.PeekRef(1)
		empty, err := cell.CreateMerkleUpdate(cell.BeginCell().MustStoreUInt(1, 8).EndCell(), cell.BeginCell().MustStoreUInt(2, 8).EndCell())
		if err != nil {
			t.Fatal(err)
		}
		in := cell.BeginCell().EndCell()
		extra := cell.BeginCell().MustStoreUInt(0x4a33f6fd, 32).MustStoreRef(in).MustStoreRef(in).MustStoreRef(in).
			MustStoreSlice(bytes.Repeat([]byte{1}, 32), 256).MustStoreSlice(bytes.Repeat([]byte{2}, 32), 256).MustStoreBoolBit(false).EndCell()
		root = cell.BeginCell().MustStoreUInt(blockTag, 32).MustStoreInt(0, 32).MustStoreRef(ic).MustStoreRef(flow).MustStoreRef(empty).MustStoreRef(extra).EndCell()
	}
	h := root.HashKey()
	block := ton.BlockIDExt{Workchain: 0, Shard: fx.newShard.Shard, SeqNo: fx.newShard.SeqNo, RootHash: bytes.Clone(h[:]), FileHash: bytes.Repeat([]byte{0x52}, 32)}
	proof, err := cell.CreateMerkleProof(root)
	if err != nil {
		t.Fatal(err)
	}
	descr := masterBuildTopBlockDescrEnvelope(t, block, proof, sf.ordinaryCell(t))
	dict := cell.NewDict(96)
	key := cell.BeginCell().MustStoreInt(int64(block.Workchain), 32).MustStoreUInt(uint64(block.Shard), 64).EndCell()
	if err = dict.Set(key, cell.BeginCell().MustStoreRef(descr).EndCell()); err != nil {
		t.Fatal(err)
	}
	b := cell.BeginCell().MustStoreUInt(0x4ac789f3, 32)
	if err = b.StoreDict(dict); err != nil {
		t.Fatal(err)
	}
	var v verifiedCandidate
	v.block.Extra = &tlb.BlockExtra{Custom: &tlb.McBlockExtra{ShardHashes: masterBuildShardHashes(t, masterBuildShardDescriptor(t, block, 0, fx.request.Header.GenUtime))}}
	v.collated.roots = []*cell.Cell{b.EndCell()}

	for limit := int64(0); limit < 2; limit++ {
		_, _, err = acquisition.masterValidationTops(newPollLimitedContext(limit), master, &v)
		requireCancellationNotVerdict(t, fmt.Sprintf("tops after %d polls", limit), err)
	}
}
