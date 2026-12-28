package validator

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/xssnick/tonutils-go/tvm/cell"

	"github.com/xssnick/gton/service/validator/blockstats"
	"github.com/xssnick/gton/service/validator/collator"
	"github.com/xssnick/gton/service/validator/simplex"
)

// validationOutcomeObserver records what a candidate validation reports about
// itself: the in-flight gauge, the terminal observation, the semantic task and
// the self-rejection alarm.
type validationOutcomeObserver struct {
	selfRejectionObserver

	mu            sync.Mutex
	inflight      int
	inflightCalls int
	validations   []ValidationObservation
	tasks         []ValidationTaskObservation
	selfRejects   int
}

func (o *validationOutcomeObserver) AddValidationInflight(_ ValidationContext, delta int) {
	o.mu.Lock()
	o.inflight += delta
	o.inflightCalls++
	o.mu.Unlock()
}

func (o *validationOutcomeObserver) ObserveValidation(observation ValidationObservation) {
	o.mu.Lock()
	o.validations = append(o.validations, observation)
	o.mu.Unlock()
}

func (o *validationOutcomeObserver) ObserveValidationTask(observation ValidationTaskObservation) {
	o.mu.Lock()
	o.tasks = append(o.tasks, observation)
	o.mu.Unlock()
}

func (o *validationOutcomeObserver) AddSelfRejectedCandidate(collator.MetricChain) {
	o.mu.Lock()
	o.selfRejects++
	o.mu.Unlock()
}

type validationCancelFixture struct {
	runtime  *sessionRuntime
	backend  *runtimeTestBackend
	observer *validationOutcomeObserver
	stats    *blockstats.Accumulator
	artifact *CandidateArtifact
	logs     *runtimeTestLogBuffer
	// fatal is the session error the test delivers itself; the run is then
	// expected to end with it instead of with the fixture's cancellation.
	fatal error
}

// supersededLogLine is what the runtime logs for a validation consensus
// finalized past.
const supersededLogLine = "consensus advanced past the slot"

// newValidationCancelFixture starts a session runtime whose validations report
// into a recording observer and into the validator-engine block counters, with
// one candidate of the local validator staged for validation.
func newValidationCancelFixture(t *testing.T, id byte) *validationCancelFixture {
	t.Helper()

	network := newRuntimeTestNetwork()
	backend := newRuntimeTestBackend()
	runtime, privateKey := prepareRuntimeTest(t, id, newRuntimeTestStorage(), network, backend)
	fixture := &validationCancelFixture{
		runtime:  runtime,
		backend:  backend,
		observer: &validationOutcomeObserver{},
		stats:    blockstats.New(),
		logs:     &runtimeTestLogBuffer{},
	}
	runtime.metrics = NewBlockStatsObserver(fixture.stats, fixture.observer)
	logger := zerolog.New(fixture.logs).Level(zerolog.DebugLevel)
	runtime.log = &logger
	// The fixture's candidate is produced by leader 0: with this index it is
	// our own, so a rejection of it would raise the self-rejection alarm.
	runtime.config.Identity.Validator = &ValidatorIdentity{Index: 0}

	runCtx, cancel := context.WithCancel(context.Background())
	runResult := make(chan error, 1)
	go func() { runResult <- runtime.Run(runCtx, runtimeTestStart()) }()
	t.Cleanup(func() {
		cancel()
		if err := <-runResult; !errors.Is(err, fixture.fatal) {
			t.Errorf("run ended with %v, want %v", err, fixture.fatal)
		}
		runtime.Close()
	})
	select {
	case <-network.started:
	case <-time.After(5 * time.Second):
		t.Fatal("network did not start")
	}

	fixture.artifact = runtimeOrdinaryArtifact(t, runtime.config, privateKey, 0, simplex.Genesis())
	if err := runtime.candidates.stage(fixture.artifact, []byte{0x01}); err != nil {
		t.Fatal(err)
	}

	return fixture
}

func (f *validationCancelFixture) validatedBlocks() uint64 {
	snapshot := f.stats.BlockStats().Validated

	return snapshot.Master.OK + snapshot.Master.Error + snapshot.Shard.OK + snapshot.Shard.Error
}

func awaitValidation(t *testing.T, done <-chan error) error {
	t.Helper()

	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("candidate validation did not complete")

		return nil
	}
}

// Consensus finalizes past a slot while this node still validates its
// candidate. Whatever the validation was doing when it noticed, the outcome is
// the cancellation and nothing accuses the candidate. It is observed once,
// under its own class, so the validations this node ran slower than the network
// finalized stay visible; the validator-engine counters record nothing, as the
// reference records no statistics for a cancelled ValidateQuery.
func TestSessionRuntimeSupersededValidationIsRecordedAsSuperseded(t *testing.T) {
	for i, tc := range []struct {
		name string
		// report is what the backend returns once it has noticed that its
		// context ended.
		report func(ctx context.Context) error
	}{
		{"the context error", func(ctx context.Context) error { return ctx.Err() }},
		{"an interrupted state update apply", func(ctx context.Context) error {
			return fmt.Errorf("validator runtime: apply validated candidate to the live parent: %w",
				fmt.Errorf("%w: %w", cell.ErrMerkleUpdateCanceled, ctx.Err()))
		}},
		{"a local failure", func(context.Context) error { return errors.New("local state is unavailable") }},
		{"a state that is not ready", func(context.Context) error { return ErrBlockNotReady }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newValidationCancelFixture(t, byte(0x70+i))
			entered := make(chan struct{})
			fixture.backend.validation = func(
				ctx context.Context,
				_ *ChainState,
				_ *CandidateArtifact,
			) (CandidateValidation, error) {
				close(entered)
				<-ctx.Done()
				if cause := context.Cause(ctx); cause != simplex.ErrSlotFinalized {
					return CandidateValidation{}, fmt.Errorf("validation context ended with cause %v", cause)
				}

				return CandidateValidation{}, tc.report(ctx)
			}

			slotCtx, endSlot := context.WithCancelCause(context.Background())
			defer endSlot(nil)
			done := make(chan error, 1)
			fixture.runtime.ValidateCandidate(slotCtx, &fixture.artifact.Candidate, func(err error) { done <- err })
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("the backend was never asked to validate")
			}
			endSlot(simplex.ErrSlotFinalized)

			err := awaitValidation(t, done)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("superseded validation = %v, want the cancellation", err)
			}
			if errors.Is(err, ErrCandidateRejected) {
				t.Fatalf("superseded validation was reported as a rejection: %v", err)
			}

			observer := fixture.observer
			observer.mu.Lock()
			defer observer.mu.Unlock()
			if len(observer.validations) != 1 || observer.validations[0].Result != ValidationResultSuperseded {
				t.Fatalf("recorded outcomes = %+v, want one superseded validation", observer.validations)
			}
			if !strings.Contains(fixture.logs.String(), supersededLogLine) {
				t.Fatal("a superseded validation did not log that consensus advanced past its slot")
			}
			if observer.inflight != 0 || observer.inflightCalls != 2 {
				t.Fatalf("in-flight gauge = %d after %d updates, want it raised and returned to zero",
					observer.inflight, observer.inflightCalls)
			}
			if observer.selfRejects != 0 {
				t.Fatal("a superseded validation raised the self-rejection alarm")
			}
			for _, task := range observer.tasks {
				if task.Result == ValidationTaskRejected {
					t.Fatal("a superseded validation recorded a rejected semantic task")
				}
			}
			if counted := fixture.validatedBlocks(); counted != 0 {
				t.Fatalf("the validator-engine counters recorded %d validations for a superseded one", counted)
			}
		})
	}
}

// A verdict the validation reached before it noticed the cancellation is still
// that verdict. The reference sets its cancelled flag only for an error that is
// the cancellation; a reject_query that ran first rejects, logs and is counted,
// and it is the consensus engine that drops the result with the slot.
func TestSessionRuntimeVerdictReachedUnderSupersededContextIsReported(t *testing.T) {
	fixture := newValidationCancelFixture(t, 0x78)
	rejection := fmt.Errorf("%w: outbound queue entry remains without a dequeue descriptor", ErrCandidateRejected)
	entered := make(chan struct{})
	fixture.backend.validation = func(
		ctx context.Context,
		_ *ChainState,
		_ *CandidateArtifact,
	) (CandidateValidation, error) {
		close(entered)
		<-ctx.Done()

		return CandidateValidation{}, rejection
	}

	slotCtx, endSlot := context.WithCancelCause(context.Background())
	defer endSlot(nil)
	done := make(chan error, 1)
	fixture.runtime.ValidateCandidate(slotCtx, &fixture.artifact.Candidate, func(err error) { done <- err })
	<-entered
	endSlot(simplex.ErrSlotFinalized)

	if err := awaitValidation(t, done); !errors.Is(err, ErrCandidateRejected) {
		t.Fatalf("validation = %v, want the rejection the backend reached", err)
	}
	observer := fixture.observer
	observer.mu.Lock()
	defer observer.mu.Unlock()
	if len(observer.validations) != 1 || observer.validations[0].Result != ValidationResultRejected {
		t.Fatalf("recorded outcomes = %+v, want one rejection", observer.validations)
	}
	if observer.selfRejects != 1 {
		t.Fatalf("self-rejection alarms = %d, want one for our own candidate", observer.selfRejects)
	}
	if rejected := fixture.stats.BlockStats().Validated.Shard.Error; rejected != 1 {
		t.Fatalf("validator-engine failed validations = %d, want 1", rejected)
	}
}

// A slot finalized before its validation task got to run costs nothing: the
// reference checks the token before it announces the validation, and the
// backend is never asked here either.
func TestSessionRuntimeValidationOfAFinalizedSlotNeverStarts(t *testing.T) {
	fixture := newValidationCancelFixture(t, 0x79)
	asked := make(chan struct{}, 1)
	fixture.backend.validation = func(
		context.Context,
		*ChainState,
		*CandidateArtifact,
	) (CandidateValidation, error) {
		asked <- struct{}{}

		return CandidateValidation{}, errors.New("a validation of a finalized slot reached the backend")
	}

	slotCtx, endSlot := context.WithCancelCause(context.Background())
	endSlot(simplex.ErrSlotFinalized)
	done := make(chan error, 1)
	fixture.runtime.ValidateCandidate(slotCtx, &fixture.artifact.Candidate, func(err error) { done <- err })

	if err := awaitValidation(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("validation of a finalized slot = %v, want the cancellation", err)
	}
	select {
	case <-asked:
		t.Fatal("the backend was asked to validate a candidate of a finalized slot")
	default:
	}
	observer := fixture.observer
	observer.mu.Lock()
	defer observer.mu.Unlock()
	if observer.inflightCalls != 0 || len(observer.validations) != 0 || len(observer.tasks) != 0 {
		t.Fatalf("a validation that never started reported %d gauge updates, %d outcomes, %d tasks",
			observer.inflightCalls, len(observer.validations), len(observer.tasks))
	}
}

// Only the consensus cancellation is the superseded class. A validation
// stopped with the session, or one that ran into its deadline, is recorded as
// it always was.
func TestSessionRuntimeOtherValidationEndingsKeepTheirOutcome(t *testing.T) {
	for i, tc := range []struct {
		name string
		ctx  func() (context.Context, context.CancelFunc)
		want ValidationResult
	}{
		{"session shutdown", func() (context.Context, context.CancelFunc) {
			return context.WithCancel(context.Background())
		}, ValidationResultCanceled},
		{"deadline", func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), 20*time.Millisecond)
		}, ValidationResultDeadline},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newValidationCancelFixture(t, byte(0x7a+i))
			ctx, cancel := tc.ctx()
			defer cancel()
			fixture.backend.validation = func(
				ctx context.Context,
				_ *ChainState,
				_ *CandidateArtifact,
			) (CandidateValidation, error) {
				if tc.want == ValidationResultCanceled {
					cancel()
				}
				<-ctx.Done()

				return CandidateValidation{}, ctx.Err()
			}

			err := fixture.runtime.validateCandidate(ctx, &fixture.artifact.Candidate)
			if err == nil {
				t.Fatal("an interrupted validation reported success")
			}
			observer := fixture.observer
			observer.mu.Lock()
			defer observer.mu.Unlock()
			if len(observer.validations) != 1 || observer.validations[0].Result != tc.want {
				t.Fatalf("recorded outcomes = %+v, want one with result %d", observer.validations, tc.want)
			}
			if observer.inflight != 0 {
				t.Fatalf("in-flight gauge = %d, want zero", observer.inflight)
			}
		})
	}
}

// The consensus cancellation and the end of the validation race on purpose.
// Each validation that started either completes and is recorded as a success,
// or ends on the cancellation and is recorded as superseded; no other outcome
// exists, only the successes reach the validator-engine counters, the gauge
// returns to zero and every continuation fires exactly once. Run with -race.
func TestSessionRuntimeSupersedeRacesValidationCompletion(t *testing.T) {
	const rounds = 64

	fixture := newValidationCancelFixture(t, 0x7c)
	var release chan struct{}
	fixture.backend.validation = func(
		ctx context.Context,
		parent *ChainState,
		artifact *CandidateArtifact,
	) (CandidateValidation, error) {
		select {
		case <-ctx.Done():
			return CandidateValidation{}, ctx.Err()
		case <-release:
			return testCandidateValidation(parent, artifact)
		}
	}

	delays := []time.Duration{0, 20 * time.Microsecond, 100 * time.Microsecond, 500 * time.Microsecond}
	succeeded, superseded := 0, 0
	for round := range rounds {
		// Written before the validation starts; the task that reads it is
		// spawned by the call below.
		release = make(chan struct{})
		slotCtx, endSlot := context.WithCancelCause(context.Background())
		done := make(chan error, 2)
		fixture.runtime.ValidateCandidate(slotCtx, &fixture.artifact.Candidate, func(err error) { done <- err })

		var racers sync.WaitGroup
		racers.Add(2)
		go func() {
			defer racers.Done()
			time.Sleep(delays[round%len(delays)])
			endSlot(simplex.ErrSlotFinalized)
		}()
		go func(release chan struct{}) {
			defer racers.Done()
			time.Sleep(delays[(round/len(delays))%len(delays)])
			close(release)
		}(release)
		racers.Wait()

		err := awaitValidation(t, done)
		switch {
		case err == nil:
			succeeded++
		case errors.Is(err, context.Canceled) && !errors.Is(err, ErrCandidateRejected):
			superseded++
		default:
			t.Fatalf("round %d: validation = %v, want success or the cancellation", round, err)
		}
		select {
		case extra := <-done:
			t.Fatalf("round %d: the continuation fired twice, second time with %v", round, extra)
		default:
		}
	}

	observer := fixture.observer
	observer.mu.Lock()
	defer observer.mu.Unlock()
	if observer.inflight != 0 {
		t.Fatalf("in-flight gauge = %d after every validation ended", observer.inflight)
	}
	// A slot that was over before its validation task ran never starts and
	// reports nothing; every validation that did start raised the gauge once
	// and lowered it once.
	started := observer.inflightCalls / 2
	if len(observer.validations) != started {
		t.Fatalf("%d outcomes recorded for %d started validations", len(observer.validations), started)
	}
	recordedSuccess, recordedSuperseded := 0, 0
	for _, observation := range observer.validations {
		switch observation.Result {
		case ValidationResultSuccess:
			recordedSuccess++
		case ValidationResultSuperseded:
			recordedSuperseded++
		default:
			t.Fatalf("a racing validation recorded result %d", observation.Result)
		}
	}
	if recordedSuccess != succeeded || recordedSuperseded != started-succeeded {
		t.Fatalf("recorded %d successes and %d superseded for %d completed and %d cancelled validations, %d of them started",
			recordedSuccess, recordedSuperseded, succeeded, superseded, started)
	}
	validated := fixture.stats.BlockStats().Validated
	if validated.Shard.OK != uint64(succeeded) || validated.Shard.Error != 0 || validated.Master.OK+validated.Master.Error != 0 {
		t.Fatalf("validator-engine counters = %+v, want only the %d completed validations", validated, succeeded)
	}
	if observer.selfRejects != 0 {
		t.Fatal("a racing validation raised the self-rejection alarm")
	}
	t.Logf("%d validations completed, %d ended on the consensus cancellation (%d before they started)",
		succeeded, superseded, superseded-recordedSuperseded)
}

// An engine that stops or fails ends the slot contexts as well, with the plain
// cancellation as the cause: no slot was finalized. Such a validation is
// recorded as cancelled, exactly as one stopped with the session, and is not
// reported as one consensus advanced past. After a fatal the slot cancellation
// and the session teardown both reach the validation, in an order the
// scheduler picks; the classification is the same for every distance between
// the two.
func TestSessionRuntimeHaltedEngineValidationIsRecordedAsCanceled(t *testing.T) {
	for i, tc := range []struct {
		name string
		// fatal says whether the engine reports a fatal session error after it
		// has cancelled the slot contexts, as Engine.fatal does; without it
		// only the slot context ends.
		fatal bool
		gap   time.Duration
	}{
		{"the slot context alone", false, 0},
		{"a fatal right behind", true, 0},
		{"a fatal 5us behind", true, 5 * time.Microsecond},
		{"a fatal 50us behind", true, 50 * time.Microsecond},
		{"a fatal 1ms behind", true, time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newValidationCancelFixture(t, byte(0x90+i))
			entered := make(chan struct{})
			fixture.backend.validation = func(
				ctx context.Context,
				_ *ChainState,
				_ *CandidateArtifact,
			) (CandidateValidation, error) {
				close(entered)
				<-ctx.Done()

				return CandidateValidation{}, ctx.Err()
			}

			slotCtx, abandonValidations := context.WithCancel(context.Background())
			defer abandonValidations()
			done := make(chan error, 1)
			fixture.runtime.ValidateCandidate(slotCtx, &fixture.artifact.Candidate, func(err error) { done <- err })
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("the backend was never asked to validate")
			}

			abandonValidations()
			if tc.fatal {
				fixture.fatal = errors.New("simplex: vote journal write failed")
				for spinUntil := time.Now().Add(tc.gap); time.Now().Before(spinUntil); {
				}
				fixture.runtime.OnFatal(fixture.fatal)
			}

			if err := awaitValidation(t, done); !errors.Is(err, context.Canceled) {
				t.Fatalf("validation of a halted engine = %v, want the cancellation", err)
			}
			observer := fixture.observer
			observer.mu.Lock()
			defer observer.mu.Unlock()
			if len(observer.validations) != 1 || observer.validations[0].Result != ValidationResultCanceled {
				t.Fatalf("recorded outcomes = %+v, want one cancelled validation", observer.validations)
			}
			if strings.Contains(fixture.logs.String(), supersededLogLine) {
				t.Fatal("a validation of a halted engine was logged as one consensus advanced past")
			}
			if failed := fixture.stats.BlockStats().Validated.Shard.Error; failed != 1 {
				t.Fatalf("validator-engine failed validations = %d, want 1", failed)
			}
		})
	}
}

// The live-parent apply of a compact update runs under the context of the
// validation it belongs to. Once that validation is over the apply ends on the
// context, and what it reports is the cancellation — never a verdict on the
// candidate, and never a state that is merely not ready. A MERKLE_UPDATE has
// no cancellation point, here as in the reference, and still applies.
func TestLiveParentApplyEndsWithTheValidationContext(t *testing.T) {
	fixture := newUpdateFormatFixture(t, 0x81)
	ended, cancel := context.WithCancel(context.Background())
	cancel()

	for name, update := range map[string]*cell.Cell{"compact": fixture.compact, "classic": fixture.classic} {
		t.Run(name, func(t *testing.T) {
			block := withStateUpdate(updateFormatBlock(t), update)
			artifact := updateFormatArtifact(t, block)
			prepared, err := collator.PrepareStateUpdate(update, false)
			if err != nil {
				t.Fatal(err)
			}
			successor := CandidateSuccessor{
				BlockRoot: block, StateUpdate: update, Prepared: prepared,
				StateHash: fixture.successor.HashKeyAt(0),
			}
			state := updateFormatChainState(t, fixture.parent, 0x82)

			pending := state.pendingSuccessor(ended)
			pending.announce(prepared)
			if pending.done != nil {
				t.Fatal("a validation that is over still started a walk of the live parent")
			}
			next, err := state.validatedCandidateState(artifact, successor, pending)
			if !prepared.Header().Compact {
				if err != nil || next.root.HashKeyAt(0) != fixture.successor.HashKeyAt(0) {
					t.Fatalf("MERKLE_UPDATE apply under an ended context = %v, %v", next, err)
				}

				return
			}

			if !errors.Is(err, cell.ErrMerkleUpdateCanceled) || !errors.Is(err, context.Canceled) {
				t.Fatalf("compact apply under an ended context = %v, want the cancellation", err)
			}
			// As the voter receives it: through the backend's classification
			// and the runtime's wrap.
			verdict := fmt.Errorf("validator runtime: validate candidate: %w", classifyLocalCandidateError(err))
			var rejection simplex.CandidateRejection
			if errors.Is(verdict, ErrCandidateRejected) || errors.As(verdict, &rejection) {
				t.Fatalf("a cancelled apply reached consensus as a rejection: %v", verdict)
			}
			if errors.Is(verdict, ErrBlockNotReady) {
				t.Fatalf("a cancelled apply was reported as a block that is not ready: %v", verdict)
			}

			// The same handle shape under a live context applies the update.
			live := state.pendingSuccessor(t.Context())
			live.announce(prepared)
			next, err = state.validatedCandidateState(artifact, successor, live)
			if err != nil || next.root.HashKeyAt(0) != fixture.successor.HashKeyAt(0) {
				t.Fatalf("compact apply under a live context = %v, %v", next, err)
			}
			// And the state of an unvalidated parent is built whatever any one
			// validation's context says: it answers a shared resolver flight.
			if _, err = state.apply(artifact); err != nil {
				t.Fatalf("chain state apply: %v", err)
			}
		})
	}
}
