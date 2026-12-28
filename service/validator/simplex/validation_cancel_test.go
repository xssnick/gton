package simplex

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// deliveryRecordingHooks additionally records what the validation context
// looked like at the moment the hook was delivered.
type deliveryRecordingHooks struct {
	*recHooks
	deliveredWith map[CandidateID]error
}

func (h *deliveryRecordingHooks) ValidateCandidate(ctx context.Context, c *Candidate, done func(error)) {
	h.deliveredWith[c.ID] = ctx.Err()
	h.recHooks.ValidateCandidate(ctx, c, done)
}

func (env *testEnv) validationCtx(id CandidateID) context.Context {
	env.t.Helper()

	ctx := env.hooks.validationCtx[id]
	if ctx == nil {
		env.t.Fatalf("candidate %s has no validation", id)
	}

	return ctx
}

// The rest of the network finalizes a slot while this node is still validating
// its candidate. The reference cancels the validation with the slot state
// (SlotState::validation_cancellation), and whatever the validation still
// reports is dropped: no vote, and no rejection or abstention counted against a
// block that is already final.
func TestFinalizationPastSlotCancelsItsValidation(t *testing.T) {
	for _, late := range []struct {
		name    string
		verdict error
	}{
		{"the cancellation", context.Canceled},
		{"an acceptance", nil},
		{"a rejection", testCandidateRejection{"bad state root"}},
		{"a local failure", errors.New("local state is unavailable")},
	} {
		t.Run("then reports "+late.name, func(t *testing.T) {
			env := newTestEnv(t, withLocal(1))
			env.start()

			cand := env.makeCandidate(0, Genesis(), 0x51)
			if err := env.eng.SubmitCandidate(cand); err != nil {
				t.Fatal(err)
			}
			ctx := env.validationCtx(cand.ID)
			if err := ctx.Err(); err != nil {
				t.Fatalf("validation started on an ended context: %v", err)
			}
			requireEqual(t, len(env.eng.voter.validations), 1, "validations in flight")

			env.eng.HandleMessage(peer(2), 2, env.buildCert(FinalizeVote(cand.ID), 0, 2, 3).Serialize())
			requireEqual(t, len(env.hooks.finalized), 1, "finalization observed")
			if !errors.Is(ctx.Err(), context.Canceled) {
				t.Fatalf("validation context after finalization = %v, want cancelled", ctx.Err())
			}
			requireEqual(t, len(env.eng.voter.validations), 0, "validations in flight after finalization")

			env.completeValidation(cand.ID, late.verdict)
			requireEqual(t, len(env.trans.broadcasts), 0, "votes of a cancelled validation")
			stats := env.eng.Stats()
			requireEqual(t, stats.OwnVotesCast, uint64(0), "own votes cast")
			requireEqual(t, stats.CandidatesRejected, uint64(0), "reject counter")
			requireEqual(t, stats.CandidatesAbstained, uint64(0), "abstain counter")
			env.requireNoFatal()
		})
	}
}

// Finalization cancels the validations of the slots it advanced past — the
// finalized one and everything before it — and no other: a later slot keeps
// validating and still gets this node's vote.
func TestFinalizationCancelsOnlyTheSlotsItPassed(t *testing.T) {
	env := newTestEnv(t, withLocal(1))
	env.start()

	first := env.makeCandidate(0, Genesis(), 0x52)
	second := env.makeCandidate(1, Parent(first.ID), 0x53)
	third := env.makeCandidate(2, Parent(second.ID), 0x54)
	for _, step := range []struct {
		cand  *Candidate
		notar bool
	}{{first, true}, {second, true}, {third, false}} {
		if err := env.eng.SubmitCandidate(step.cand); err != nil {
			t.Fatal(err)
		}
		if step.notar {
			env.eng.HandleMessage(peer(2), 2, env.buildCert(NotarizeVote(step.cand.ID), 0, 2, 3).Serialize())
		}
	}
	requireEqual(t, len(env.eng.voter.validations), 3, "validations in flight")
	firstCtx, secondCtx, thirdCtx := env.validationCtx(first.ID), env.validationCtx(second.ID), env.validationCtx(third.ID)

	env.eng.HandleMessage(peer(2), 2, env.buildCert(FinalizeVote(second.ID), 0, 2, 3).Serialize())
	if firstCtx.Err() == nil || secondCtx.Err() == nil {
		t.Fatalf("validations of finalized slots: %v, %v, want both cancelled", firstCtx.Err(), secondCtx.Err())
	}
	if err := thirdCtx.Err(); err != nil {
		t.Fatalf("validation of the slot after the finalized one ended: %v", err)
	}
	requireEqual(t, len(env.eng.voter.validations), 1, "validations in flight after finalization")

	env.completeValidation(first.ID, nil)
	env.completeValidation(second.ID, nil)
	requireEqual(t, env.trans.countVotes(VoteNotarize), 0, "votes for finalized slots")

	env.completeValidation(third.ID, nil)
	requireEqual(t, env.trans.countVotes(VoteNotarize), 1, "vote for the live slot")
	requireEqual(t, len(env.eng.voter.validations), 0, "validations in flight at the end")
	if thirdCtx.Err() == nil {
		t.Fatal("the context of an answered validation was not released")
	}
	env.requireNoFatal()
}

// A skip certificate does not retire the slot state — only finalization does —
// so the validation of a skipped slot keeps running, as in the reference.
func TestSkipCertificateLeavesValidationRunning(t *testing.T) {
	env := newTestEnv(t, withLocal(1))
	env.start()

	cand := env.makeCandidate(0, Genesis(), 0x55)
	if err := env.eng.SubmitCandidate(cand); err != nil {
		t.Fatal(err)
	}
	env.eng.HandleMessage(peer(2), 2, env.buildCert(SkipVote(0), 0, 2, 3).Serialize())

	if err := env.validationCtx(cand.ID).Err(); err != nil {
		t.Fatalf("validation of a skipped, non-finalized slot ended: %v", err)
	}
	requireEqual(t, len(env.eng.voter.validations), 1, "validations in flight")
	env.requireNoFatal()
}

// The engine delivers the validation hook from its notification queue, so
// another notification of the same turn can run between the decision to
// validate and the delivery. When that notification is the finalization of the
// slot, the hook must start on a context that is already over — the reference
// checks its token right before it publishes the validation request. The
// context is therefore bound to the slot when the decision is made, and this
// drives the two notifications in that order to pin it.
func TestValidationDeliveredAfterFinalizationStartsCancelled(t *testing.T) {
	hooks := &deliveryRecordingHooks{deliveredWith: map[CandidateID]error{}}
	env := newTestEnv(t, withLocal(1), func(env *testEnv, cfg *Config) {
		hooks.recHooks = env.hooks
		cfg.Hooks = hooks
	})
	env.start()

	parent := env.makeCandidate(0, Genesis(), 0x56)
	child := env.makeCandidate(1, Parent(parent.ID), 0x57)
	if err := env.eng.SubmitCandidate(parent); err != nil {
		t.Fatal(err)
	}
	if err := env.eng.SubmitCandidate(child); err != nil {
		t.Fatal(err)
	}
	if _, started := env.hooks.validationCtx[child.ID]; started {
		t.Fatal("the child started validating before its parent was notarized")
	}
	pending := env.eng.voter.slots.peek(child.ID.Slot).pending

	env.eng.run(func() {
		env.eng.enqueue(func() { env.eng.onParentWaitDone(pending, parentWaitOutcome{}) })
		env.eng.enqueue(func() { env.eng.voterFinalizationObserved(child.ID) })
	})

	deliveredWith, delivered := hooks.deliveredWith[child.ID]
	if !delivered {
		t.Fatal("the child validation was never delivered")
	}
	if !errors.Is(deliveredWith, context.Canceled) {
		t.Fatalf("validation delivered after finalization started with %v, want a cancelled context", deliveredWith)
	}
	requireEqual(t, len(env.eng.voter.validations), 0, "validations in flight")

	env.completeValidation(child.ID, nil)
	requireEqual(t, env.trans.countVotes(VoteNotarize), 0, "votes for the finalized slot")
	env.requireNoFatal()
}

// A halting engine drops every verdict, so it stops the work that would
// produce them: on Stop, as the reference does in tear_down, and on a fatal
// session error.
func TestHaltedEngineCancelsValidations(t *testing.T) {
	t.Run("stop", func(t *testing.T) {
		env := newTestEnv(t, withLocal(1))
		env.start()
		cand := env.makeCandidate(0, Genesis(), 0x58)
		if err := env.eng.SubmitCandidate(cand); err != nil {
			t.Fatal(err)
		}
		ctx := env.validationCtx(cand.ID)

		env.eng.Stop()
		if !errors.Is(ctx.Err(), context.Canceled) {
			t.Fatalf("validation context after Stop = %v, want cancelled", ctx.Err())
		}
		env.completeValidation(cand.ID, nil)
		requireEqual(t, len(env.trans.broadcasts), 0, "votes of a stopped engine")
	})

	t.Run("fatal", func(t *testing.T) {
		env := newTestEnv(t, withLocal(1))
		env.start()
		cand := env.makeCandidate(0, Genesis(), 0x59)
		if err := env.eng.SubmitCandidate(cand); err != nil {
			t.Fatal(err)
		}
		ctx := env.validationCtx(cand.ID)

		// A slot both skipped and finalized by quorum fails the session.
		env.eng.HandleMessage(peer(2), 2, env.buildCert(SkipVote(0), 0, 2, 3).Serialize())
		env.eng.HandleMessage(peer(2), 2, env.buildCert(FinalizeVote(cand.ID), 0, 2, 3).Serialize())
		requireEqual(t, len(env.hooks.fatals), 1, "fatal reported")
		if !errors.Is(ctx.Err(), context.Canceled) {
			t.Fatalf("validation context after a fatal error = %v, want cancelled", ctx.Err())
		}
		env.completeValidation(cand.ID, nil)
		requireEqual(t, env.trans.countVotes(VoteNotarize), 0, "votes of a failed engine")
	})
}

// The slot context says why it ended. Only finalization advancing past the
// slot leaves ErrSlotFinalized as the cause. An engine that stops or fails, and
// the release of an answered validation, leave the plain cancellation, so the
// hooks never take a halted validation for one the network outran.
func TestSlotContextCauseTellsFinalizationFromHalt(t *testing.T) {
	validating := func(t *testing.T, fill byte) (*testEnv, *Candidate, context.Context) {
		t.Helper()

		env := newTestEnv(t, withLocal(1))
		// The store is completed by hand, so that a failing one can halt the
		// engine while the validation is in flight.
		env.hooks.storeDefer = true
		env.start()
		cand := env.makeCandidate(0, Genesis(), fill)
		if err := env.eng.SubmitCandidate(cand); err != nil {
			t.Fatal(err)
		}
		ctx := env.validationCtx(cand.ID)
		if cause := context.Cause(ctx); cause != nil {
			t.Fatalf("validation started on a context that ended with %v", cause)
		}

		return env, cand, ctx
	}
	requireCause := func(t *testing.T, ctx context.Context, want error) {
		t.Helper()

		if !errors.Is(ctx.Err(), context.Canceled) {
			t.Fatalf("slot context error = %v, want the cancellation", ctx.Err())
		}
		if cause := context.Cause(ctx); cause != want {
			t.Fatalf("slot context cause = %v, want %v", cause, want)
		}
	}

	t.Run("finalization", func(t *testing.T) {
		env, cand, ctx := validating(t, 0x5a)

		env.eng.HandleMessage(peer(2), 2, env.buildCert(FinalizeVote(cand.ID), 0, 2, 3).Serialize())
		requireEqual(t, len(env.hooks.finalized), 1, "finalization observed")
		requireCause(t, ctx, ErrSlotFinalized)
		env.requireNoFatal()
	})

	t.Run("stop", func(t *testing.T) {
		env, _, ctx := validating(t, 0x5b)

		env.eng.Stop()
		requireCause(t, ctx, context.Canceled)
	})

	t.Run("fatal", func(t *testing.T) {
		env, _, ctx := validating(t, 0x5c)

		// A candidate that cannot be stored fails the session; nothing was
		// finalized.
		env.hooks.storeErr = errors.New("candidate store is gone")
		env.completeStores()
		requireEqual(t, len(env.hooks.fatals), 1, "fatal reported")
		requireEqual(t, len(env.hooks.finalized), 0, "finalization observed")
		requireCause(t, ctx, context.Canceled)
	})

	t.Run("answered", func(t *testing.T) {
		env, cand, ctx := validating(t, 0x5d)

		env.completeValidation(cand.ID, nil)
		requireCause(t, ctx, context.Canceled)
		env.requireNoFatal()
	})
}

// racingHooks validates off the engine goroutine, as the session runtime does:
// each validation ends either on its context or on the release the test sends,
// whichever comes first.
type racingHooks struct {
	acceptingHooks

	release   chan struct{}
	finalized chan CandidateID
	running   sync.WaitGroup

	mu        sync.Mutex
	contexts  []context.Context
	cancelled map[CandidateID]bool
	fatal     error
}

func (h *racingHooks) ValidateCandidate(ctx context.Context, c *Candidate, done func(error)) {
	h.mu.Lock()
	h.contexts = append(h.contexts, ctx)
	h.mu.Unlock()

	id, release := c.ID, h.release
	h.running.Add(1)
	go func() {
		defer h.running.Done()

		select {
		case <-ctx.Done():
			h.mu.Lock()
			h.cancelled[id] = true
			h.mu.Unlock()
			done(ctx.Err())
		case <-release:
			done(nil)
		}
	}()
}

func (h *racingHooks) OnFinalized(id CandidateID, _ VerifiedCertificate) { h.finalized <- id }

func (h *racingHooks) OnFatal(err error) {
	h.mu.Lock()
	h.fatal = err
	h.mu.Unlock()
}

// lockedTransport counts this node's notarize votes per candidate from any
// goroutine.
type lockedTransport struct {
	mu      sync.Mutex
	notars  map[CandidateID]int
	foreign atomic.Uint64
}

func (t *lockedTransport) BroadcastToAll(msg []byte) {
	vote, _, err := parseSignedVote(msg)
	if err != nil || vote.Kind != VoteNotarize {
		t.foreign.Add(1)

		return
	}
	t.mu.Lock()
	t.notars[vote.ID]++
	t.mu.Unlock()
}

func (t *lockedTransport) BroadcastToValidators(msg []byte) { t.BroadcastToAll(msg) }

func (t *lockedTransport) BroadcastToRandom(uint32, []byte) {}

// The cancellation and the completion of one validation race on purpose: the
// certificate that finalizes the slot and the release of its validation are
// sent from two goroutines, slot after slot, the release at a varying distance
// behind the certificate so that all three orders occur — the verdict
// lands first and is voted on, the slot is retired while the verdict is on its
// way, the validation ends on its context. Whichever it is, a validation that
// ended on its context never yields a vote, every context is released, and no
// validation goroutine is left behind. Run with -race.
func TestRunnerValidationCancellationRacesCompletion(t *testing.T) {
	const slots = 48

	hooks := &racingHooks{
		finalized: make(chan CandidateID, slots),
		cancelled: map[CandidateID]bool{},
	}
	transport := &lockedTransport{notars: map[CandidateID]int{}}
	env := newTestEnv(t, withLocal(1), func(_ *testEnv, cfg *Config) {
		cfg.Hooks = hooks
		cfg.Transport = transport
	})
	env.eng.clock = SystemClock{}
	// Nothing here should time out: the slots are driven by certificates.
	params := env.params
	params.FirstBlockTimeout = time.Hour
	params.FirstBlockTimeoutCap = time.Hour
	params.StandstillTimeout = time.Hour
	if err := env.eng.UpdateParams(params); err != nil {
		t.Fatal(err)
	}
	env.eng.voter.firstBlockTimeout = params.FirstBlockTimeout
	runner := NewRunner(env.eng)

	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- runner.Run(ctx) }()

	// From "before the certificate is even verified" to "long after the slot is
	// gone", with or without the race detector slowing the loop down.
	releaseDelays := []time.Duration{0, 150 * time.Microsecond, 600 * time.Microsecond, 3 * time.Millisecond, 12 * time.Millisecond}

	candidates := make([]*Candidate, 0, slots)
	parent := Genesis()
	for slot := uint32(0); slot < slots; slot++ {
		cand := env.makeCandidate(slot, parent, byte(slot))
		parent = Parent(cand.ID)
		candidates = append(candidates, cand)

		release := make(chan struct{})
		// Written before the candidate is submitted and read by the hook on the
		// loop goroutine, which the submission synchronizes with.
		hooks.release = release
		if err := runner.SubmitCandidate(cand); err != nil {
			t.Fatal(err)
		}

		finalize := env.buildCert(FinalizeVote(cand.ID), 0, 2, 3).Serialize()
		var racers sync.WaitGroup
		racers.Add(2)
		go func() {
			defer racers.Done()
			runner.HandleMessage(peer(2), 2, finalize)
		}()
		go func() {
			defer racers.Done()
			time.Sleep(releaseDelays[slot%uint32(len(releaseDelays))])
			close(release)
		}()
		racers.Wait()

		select {
		case id := <-hooks.finalized:
			if id != cand.ID {
				t.Fatalf("slot %d finalized %s, want %s", slot, id, cand.ID)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("slot %d was not finalized", slot)
		}
	}

	hooks.running.Wait()
	// Every completion was posted before its goroutine returned; one round
	// trip through the loop puts them all behind us.
	stats := runner.Stats()
	cancel()
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}

	hooks.mu.Lock()
	defer hooks.mu.Unlock()
	transport.mu.Lock()
	defer transport.mu.Unlock()

	if hooks.fatal != nil {
		t.Fatalf("fatal session error: %v", hooks.fatal)
	}
	requireEqual(t, len(hooks.contexts), slots, "validations started")
	for i, validationCtx := range hooks.contexts {
		if validationCtx.Err() == nil {
			t.Fatalf("the context of validation %d was never released", i)
		}
	}
	for _, cand := range candidates {
		votes := transport.notars[cand.ID]
		if votes > 1 {
			t.Fatalf("slot %d: %d notarize votes", cand.ID.Slot, votes)
		}
		if hooks.cancelled[cand.ID] && votes != 0 {
			t.Fatalf("slot %d: a cancelled validation produced a notarize vote", cand.ID.Slot)
		}
	}
	requireEqual(t, stats.CandidatesRejected, uint64(0), "reject counter")
	requireEqual(t, stats.CandidatesAbstained, uint64(0), "abstain counter")
	requireEqual(t, stats.SlotsFinalized, uint64(slots), "finalized slots")
	t.Logf("of %d validations: %d ended on their context, %d were voted on, %d reported into a retired slot",
		slots, len(hooks.cancelled), len(transport.notars), slots-len(hooks.cancelled)-len(transport.notars))
}
