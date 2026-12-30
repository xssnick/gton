package collator

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
	"github.com/xssnick/tonutils-go/ton"

	"github.com/xssnick/gton/service/validator/groups"
	"github.com/xssnick/gton/service/validator/msgpool"
	"github.com/xssnick/gton/service/validator/simplex"
)

const (
	productionRetryInitialDelay = 5 * time.Millisecond
	productionRetryMaxDelay     = 20 * time.Millisecond
	deferredUpdateRetryDelay    = 20 * time.Millisecond
	// productionBarrierMinWait and productionBarrierMaxWait clamp the unwind
	// window productionBarrierWait derives from the slot rate, so neither an
	// unset nor an absurd TargetRate can turn the barrier into a TryLock or into
	// a stall of the session control lock.
	productionBarrierMinWait = 50 * time.Millisecond
	productionBarrierMaxWait = time.Second
	// Session writes cross their caller-visible commit boundary when the opaque
	// pipeline accepts the update. Persistence then retries under the service
	// lifetime with a bounded cadence.
	sessionWriteRetryInitialDelay = 100 * time.Millisecond
	sessionWriteRetryMaxDelay     = 2 * time.Second
	// prepareRollbackTimeout bounds compensation after the caller which began a
	// tentative session has already gone away. The cleanup is derived from the
	// service lifetime, so an RPC deadline cannot poison the deterministic
	// session ID while shutdown still cancels it promptly.
	prepareRollbackTimeout = 10 * time.Second
	// retiredTombstoneLimit bounds the retirement fence. Session IDs are
	// deterministic per validator-group generation, so a retired ID is
	// essentially never admitted again and the fence would otherwise grow one
	// permanent entry per rotation for the process lifetime. A tombstone only
	// has to outlive the operations that resolved a handle before its
	// retirement, which the newest entries always cover.
	retiredTombstoneLimit = 1024
)

// ServiceOptions assembles one collator runtime with a fixed authority mode.
type ServiceOptions struct {
	ProductionMode ProductionMode
	Storage        CollatorStorage
	Pipeline       Pipeline
	Keys           SigningKeys
	CollatorKeyID  [32]byte
	Observer       CollationObserver
	// Logger receives one completion event per block collation. A zero logger
	// disables the optional instrumentation without changing production flow.
	Logger zerolog.Logger
	// AllowedValidators is operator policy keyed by the authenticated ADNL ID
	// of a validator. An empty set permits nobody unless AllowAllValidators is
	// explicitly enabled.
	AllowedValidators map[[32]byte]struct{}
	// AllowAllValidators admits every authenticated validator in the prepared
	// session roster. It is used by the in-process validator collator and by a
	// standalone operator who explicitly disables the extra allowlist.
	AllowAllValidators bool
	Emit               EmitCandidate
	// SyncLag reports the largest applied-chain timestamp lag.
	SyncLag func() (time.Duration, error)
}

type serviceState uint8

const (
	serviceNew serviceState = iota
	serviceStarting
	serviceRunning
	serviceClosing
	serviceClosed
)

// Service is a crash-safe local collator backend. It does not own
// Storage, Pipeline, SigningKeys, or the candidate emitter.
type Service struct {
	opts      ServiceOptions
	log       zerolog.Logger
	publicKey ed25519.PublicKey
	allowed   map[[32]byte]struct{}
	allowAll  bool
	// trustedPipeline is fixed at construction because the Pipeline is: a
	// candidate produced later cannot change which implementation returned it.
	trustedPipeline bool

	startMu  ctxMutex
	closeMu  ctxMutex
	mu       sync.Mutex
	state    serviceState
	started  bool
	runCtx   context.Context
	cancel   context.CancelFunc
	sessions map[[32]byte]*managedCollatorSession
	// Certificate bookkeeping is session-local. Only bounded numeric estimates
	// survive rotations with an equivalent committee and production schedule.
	pacesMu     sync.Mutex
	paces       map[[32]byte]*sessionPace
	paceHistory map[paceHistoryKey]paceHistoryEntry
	retired     map[[32]byte]struct{}
	// retiredOrder mirrors the keys of retired in insertion order so the fence
	// can be evicted oldest-first. Both are mutated only under mu.
	retiredOrder    [][32]byte
	productions     sync.WaitGroup
	productionWait  sync.Once
	productionsDone chan struct{}
	productionDone  sync.Once

	active        atomic.Int64
	retrying      atomic.Int64
	completed     atomic.Uint64
	failed        atomic.Uint64
	statusMu      sync.Mutex
	lastError     string
	lastCompleted time.Time
}

var _ ControllerBackend = (*Service)(nil)

type managedCollatorSession struct {
	controlMu      ctxMutex
	mu             sync.Mutex
	policyMu       sync.Mutex
	productionMu   ctxMutex
	sessionWriteMu ctxMutex
	record         SessionRecord
	emptyPolicy    simplex.EmptyBlockPolicy
	policyStarted  bool
	ready          bool
	// pipelineReady distinguishes a durable recovered descriptor from the
	// opaque acquisition session which materializes it. Startup may recover the
	// descriptor before the authenticated message topology contains its shard;
	// the descriptor stays visible for exact reconciliation or retirement while
	// every production gate remains closed until PrepareSession succeeds.
	pipelineReady   bool
	activationReady bool
	progressReady   bool
	// Admission policy is ephemeral and unavailable on recovery until the
	// authenticated group projection refreshes it. Prepared windows retain
	// their admission if sync status or policy changes before commit.
	admissionReady        bool
	admissionFutureWindow uint32
	admissionMaxSyncDelay time.Duration
	preparedDelegations   map[WindowID]bool // true once a checked delegation signature fails
	// sessionWritePending records that the pipeline accepted managed.record,
	// but storage has not confirmed that exact revision yet. The in-memory
	// record is authoritative from that point: callers advance their mirror.
	// Consensus progress may arm production immediately; ordinary session
	// updates keep it closed until the service-owned writer catches up.
	sessionWritePending     bool
	progressReadyAfterWrite bool
	sessionWriteRevision    uint64
	sessionWriteAdmitted    uint64
	sessionAdmissionWake    chan struct{}
	// sessionWriteReserved counts opaque-pipeline mutations which crossed the
	// point where they may commit but have not published their accepted record
	// yet. The reservation starts the writer under Service.mu before that point,
	// so Close cannot begin waiting between the pipeline commit and WAL handoff.
	sessionWriteReserved uint32
	sessionWriteRunning  bool
	sessionWriteWake     chan struct{}
	// deferredUpdate is the newest routine masterchain refresh waiting for the
	// current producer to release its immutable window snapshot. It is not part
	// of record until Pipeline.UpdateSession accepts it.
	deferredUpdate        *SessionUpdate
	deferredUpdateRunning bool
	deferredUpdateWake    chan struct{}
	authorizations        map[WindowID]delegatedAuthorization
	selfWindows           map[WindowID]SelfWindowRequest
	productions           map[WindowID]*productionJob
	// speculation holds at most one first-slot build begun before its window was
	// observed. It is guarded by its own mutex rather than mu: it is installed
	// from the validation path, collected from the producer goroutine and
	// settled from consensus progress, and none of those three should have to
	// take the session lock to reach it.
	speculation speculationSlot
	updating    bool
	retiring    bool
	unavailable bool
	// prepareCleanupPending distinguishes a failed tentative-prepare rollback
	// from a terminal active-session failure. An exact Prepare may retry only
	// this cleanup; a conflicting descriptor must never retire its generation.
	prepareCleanupPending bool
	// emitted keeps the artifacts this process signed for the window it is
	// currently producing, so a retried production re-emits the same bytes
	// instead of collating a second candidate for a slot it already broadcast.
	// The persisted record is only the signature marker, so this memory is the
	// entire difference between resuming a window and ending it. One window is
	// held at a time: remembering a slot of a new window drops the previous one.
	emittedMu     sync.Mutex
	emittedWindow WindowID
	emitted       map[uint32]CandidateArtifact
}

func (m *managedCollatorSession) rememberEmitted(id WindowID, artifact CandidateArtifact) {
	// This map holds every slot of the window until it completes, so it keeps the
	// retained form. The replay that reads it back re-parses instead, which is
	// the same work a candidate restored from the store already does.
	artifact = artifact.retained()

	m.emittedMu.Lock()
	defer m.emittedMu.Unlock()

	if m.emitted == nil || m.emittedWindow != id {
		m.emittedWindow = id
		m.emitted = make(map[uint32]CandidateArtifact)
	}
	m.emitted[artifact.Candidate.ID.Slot] = artifact
}

func (m *managedCollatorSession) recallEmitted(id WindowID, slot uint32) (CandidateArtifact, bool) {
	m.emittedMu.Lock()
	defer m.emittedMu.Unlock()

	if m.emittedWindow != id {
		return CandidateArtifact{}, false
	}
	artifact, found := m.emitted[slot]

	return artifact, found
}

// forgetEmitted releases a window's payloads once nothing produces it again. A
// production cancelled by the session lifecycle keeps them: it stays eligible
// for relaunch, and relaunching without them would end the window at its first
// already signed slot.
func (m *managedCollatorSession) forgetEmitted(id WindowID) {
	m.emittedMu.Lock()
	defer m.emittedMu.Unlock()

	if m.emittedWindow == id {
		m.emittedWindow = WindowID{}
		m.emitted = nil
	}
}

type productionJob struct {
	session        *managedCollatorSession
	window         productionWindow
	ctx            context.Context
	deliveryCtx    context.Context
	cancelWork     context.CancelCauseFunc
	cancelDelivery context.CancelFunc
}

func (j *productionJob) supersede() {
	j.cancelWork(errProductionSuperseded)
}

func (j *productionJob) stop() {
	j.cancelDelivery()
	j.cancelWork(context.Canceled)
}

type productionWindow struct {
	ID                  WindowID
	Leader              uint32
	Authority           CandidateAuthority
	DelegationSignature []byte
	SelfSigner          simplex.Signer
	Deadline            time.Time
}

type delegatedAuthorizationState uint8

const (
	delegatedAuthorizationPending delegatedAuthorizationState = iota + 1
	delegatedAuthorizationCompleted
	delegatedAuthorizationCancelled
)

type delegatedAuthorization struct {
	ID                  WindowID
	Leader              uint32
	SourceADNL          [32]byte
	CollatorKeyID       [32]byte
	DelegationSignature []byte
	State               delegatedAuthorizationState
}

func delegatedProductionWindow(window delegatedAuthorization) productionWindow {
	return productionWindow{
		ID:                  window.ID,
		Leader:              window.Leader,
		Authority:           CandidateAuthorityDelegated,
		DelegationSignature: append([]byte(nil), window.DelegationSignature...),
	}
}

func selfProductionWindow(session Session, request SelfWindowRequest) productionWindow {
	leader := request.StartSlot / session.SlotsPerLeaderWindow % uint32(len(session.Validators))

	return productionWindow{
		ID:         WindowID{SessionID: request.SessionID, StartSlot: request.StartSlot},
		Leader:     leader,
		Authority:  CandidateAuthoritySelf,
		SelfSigner: request.Signer,
		Deadline:   request.Deadline,
	}
}

type managedSessionRef struct {
	id      [32]byte
	managed *managedCollatorSession
}

type candidateBuildResult struct {
	candidate *Candidate
	elapsed   time.Duration
	err       error
}

type candidateBuildFuture struct {
	request      BuildRequest
	hardDeadline time.Time
	started      time.Time
	result       chan candidateBuildResult
	done         chan struct{}
	cancel       context.CancelFunc
}

func candidateBytes(candidate *Candidate) int {
	if candidate == nil {
		return 0
	}
	return len(candidate.BlockBOC)
}

func candidateCollatedBytes(candidate *Candidate) int {
	if candidate == nil {
		return 0
	}
	return len(candidate.CollatedData)
}

var errHardBuildDeadline = errors.New("collator runtime: hard build deadline exceeded")

// errCollationMustBeEmpty reports that no masterchain view lets this slot carry
// a real block — the shard chain has run past what any admissible view
// registers, or the only views that would admit it are unusable. The slot
// degrades to an empty candidate, which is a consensus-level skip carrying the
// predecessor's block and is therefore always protocol-valid.
//
// It exists because produceWindowWithRetry has no attempt cap and its retry
// delay saturates: a refusal that is merely retryable would spin for the rest
// of the window and emit nothing at all, which is strictly worse than the empty
// candidate this produces.
var errCollationMustBeEmpty = errors.New("collator runtime: slot must degrade to an empty candidate")

// slotRebuildDelay is how long a slot whose build failed for good waits before it
// is built again, when no empty candidate may stand in for it. The reference
// producer waits the same time.
const slotRebuildDelay = 100 * time.Millisecond

// errSlotRebuild reports a slot that has to be built again from the start. It
// never leaves the window: only that slot is repeated, and the ones already on
// the wire are not restored or emitted again.
var errSlotRebuild = errors.New("collator runtime: slot must be built again")

// Why a slot shipped an empty candidate. They are separate defects with separate
// fixes, and the block itself records none of them.
const (
	// emptyReasonProducePolicy is EmptyBlockPolicy: a shard more than eight
	// blocks past its masterchain-finalized inclusion, a masterchain session
	// more than one past its own, or a shard about to split.
	emptyReasonProducePolicy = "produce_policy"
	// emptyReasonSoftTimeout is a build that had not finished by one target
	// rate past its slot start.
	emptyReasonSoftTimeout = "soft_timeout"
	// emptyReasonNoMasterView is the view pick finding no masterchain view
	// this slot may build on.
	emptyReasonNoMasterView = "no_master_view"
	// emptyReasonBuildFailed is a build that ended with an error the same inputs
	// would only repeat.
	emptyReasonBuildFailed = "build_failed"
)

// ErrSessionUpdateDeferred reports routine lifecycle work which must be
// retried: either a session refresh accepted for the next production boundary
// or consensus progress delivered while reconciliation owns the session lock.
// The pipeline and published Session record keep the preceding accepted view
// until the deferred work succeeds.
var ErrSessionUpdateDeferred = errors.New("collator runtime: session update deferred")

// errProductionSuperseded cancels builds from an older consensus view without
// revoking a candidate that view already committed. The job's delivery context
// deliberately survives this cause until the candidate is emitted.
var errProductionSuperseded = errors.New("collator runtime: production superseded")

// errWindowNotResumable ends a window whose already signed slot cannot be
// re-emitted, because the artifact behind its persisted marker did not survive
// into this process. Retrying cannot help: the marker exists but the
// payload is not coming back, so this error is deliberately terminal.
var errWindowNotResumable = errors.New("collator runtime: signed window cannot be resumed")

func (f *candidateBuildFuture) stop() {
	f.cancel()
	<-f.done
}

// abandon cancels a build whose result nobody will read and lets it unwind on
// its own goroutine.
//
// The cancellation is the half that matters and it is immediate: the build stops
// making progress the moment this returns. The join is not — a doomed build
// inside a TVM execution or a store read notices its cancelled context at the
// next check, and every caller here is on a path where that wait lands
// somewhere it must not: in front of a rebuild, in front of the first
// slot of a window, or inside the barrier a superseding consensus progress
// waits on. speculativeProduction.abandon has said the same thing since the
// speculation went in; the pipelined successor simply did not get the same
// treatment.
//
// Nothing observes the join: the slot no longer holds the future, its result
// channel is buffered, and the goroutine ends on its own.
func (f *candidateBuildFuture) abandon() {
	f.cancel()
	go func() { <-f.done }()
}

// viable reports whether this future can still be handed to a producer as the
// build for its slot.
//
// It exists for the speculative first slot, which is the one build a producer
// can adopt without having started it. A build that has already failed, or one
// whose own deadline has passed while the window it was for had not opened yet,
// would be adopted as this slot's build and its error returned as the slot's
// error — and a hard-deadline error is not a retryable production failure, so
// the window would be lost rather than collated the ordinary way. Refusing the
// adoption costs the head start and nothing else.
//
// A finished result is put back: this runs before the future has an owner, the
// channel holds exactly one result and the producer is its only consumer.
func (f *candidateBuildFuture) viable(now time.Time) bool {
	if !now.Before(f.hardDeadline) {
		return false
	}
	select {
	case result := <-f.result:
		f.result <- result

		return result.err == nil
	default:
		return true
	}
}

// NewService validates dependencies and resolves the collator public key.
func NewService(opts ServiceOptions) (*Service, error) {
	if opts.ProductionMode != ProductionModeSelf && opts.ProductionMode != ProductionModeDelegated {
		return nil, errors.New("collator runtime: production mode is invalid")
	}
	if opts.ProductionMode == ProductionModeDelegated && opts.SyncLag == nil {
		return nil, errors.New("collator runtime: sync lag source is required for delegated production")
	}
	if opts.Storage == nil {
		return nil, errors.New("collator runtime: storage is required")
	}
	if opts.Pipeline == nil {
		return nil, errors.New("collator runtime: pipeline is required")
	}
	if opts.Keys == nil {
		return nil, errors.New("collator runtime: signing keys are required")
	}
	if opts.Emit == nil {
		return nil, errors.New("collator runtime: candidate emitter is required")
	}
	if opts.CollatorKeyID == ([32]byte{}) {
		return nil, errors.New("collator runtime: collator key id is zero")
	}
	if !slices.Contains(opts.Keys.KeyIDs(), opts.CollatorKeyID) {
		return nil, fmt.Errorf("collator runtime: collator key %x is unavailable", opts.CollatorKeyID)
	}

	publicKey, err := opts.Keys.PublicKeyFor(opts.CollatorKeyID)
	if err != nil {
		return nil, fmt.Errorf("collator runtime: resolve collator public key: %w", err)
	}
	if len(publicKey) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("collator runtime: collator public key has length %d", len(publicKey))
	}
	if simplex.KeyNodeIDShort(publicKey) != opts.CollatorKeyID {
		return nil, errors.New("collator runtime: collator key id does not match public key")
	}

	allowed := make(map[[32]byte]struct{}, len(opts.AllowedValidators))
	for id := range opts.AllowedValidators {
		allowed[id] = struct{}{}
	}

	return &Service{
		opts:            opts,
		log:             opts.Logger,
		startMu:         newCtxMutex(),
		closeMu:         newCtxMutex(),
		publicKey:       append(ed25519.PublicKey(nil), publicKey...),
		allowed:         allowed,
		allowAll:        opts.AllowAllValidators,
		trustedPipeline: pipelineBuildsOwnCandidates(opts.Pipeline),
		state:           serviceNew,
		sessions:        make(map[[32]byte]*managedCollatorSession),
		retired:         make(map[[32]byte]struct{}),
		productionsDone: make(chan struct{}),
	}, nil
}

// CollatorID returns the node ID of the signing key used for delegations and
// candidate signatures.
func (s *Service) CollatorID() [32]byte {
	return s.opts.CollatorKeyID
}

// Session returns the effective view of a prepared session. It includes a
// pipeline-accepted update whose durable callback is still unresolved, because
// callers must reconcile from the state the opaque pipeline actually holds.
// After restart the durable store again defines this view.
func (s *Service) Session(ctx context.Context, sessionID [32]byte) (SessionRecord, error) {
	if err := ctx.Err(); err != nil {
		return SessionRecord{}, err
	}
	managed, err := s.runningSession(sessionID)
	if err != nil {
		return SessionRecord{}, err
	}

	managed.mu.Lock()
	defer managed.mu.Unlock()
	if managed.retiring {
		return SessionRecord{}, ErrSessionRetired
	}
	if managed.prepareCleanupPending {
		return SessionRecord{}, ErrSessionRetired
	}
	if managed.unavailable {
		return SessionRecord{}, ErrSessionUnavailable
	}
	if !managed.ready {
		return SessionRecord{}, ErrNotFound
	}

	return cloneSessionRecord(managed.record), nil
}

// Start restores durable sessions. Delegation authority exists only in receiver
// memory and is deliberately not recovered after a process restart.
// Repeated calls after success are idempotent.
func (s *Service) Start(ctx context.Context) error {
	s.startMu.Lock()
	startLocked := true
	defer func() {
		if startLocked {
			s.startMu.Unlock()
		}
	}()

	startCtx, cancel := context.WithCancel(ctx)
	s.mu.Lock()
	switch s.state {
	case serviceRunning:
		s.mu.Unlock()
		cancel()
		return nil
	case serviceClosing, serviceClosed:
		s.mu.Unlock()
		cancel()
		return ErrClosed
	case serviceStarting:
		s.mu.Unlock()
		cancel()
		return errors.New("collator runtime: start is already in progress")
	}
	s.state = serviceStarting
	s.runCtx = startCtx
	s.cancel = cancel
	s.mu.Unlock()

	recovered := make(map[[32]byte]*managedCollatorSession)
	records, err := s.opts.Storage.Sessions(startCtx)
	if err != nil {
		return s.failStart(startCtx, recovered, fmt.Errorf("collator runtime: load sessions: %w", err))
	}

	recovered = make(map[[32]byte]*managedCollatorSession, len(records))
	for i := range records {
		record := cloneSessionRecord(records[i])
		if err = validateSessionRecord(record); err != nil {
			return s.failStart(startCtx, recovered, fmt.Errorf("collator runtime: recover session: %w", err))
		}
		if _, duplicate := recovered[record.Session.ID]; duplicate {
			return s.failStart(startCtx, recovered,
				fmt.Errorf("%w: duplicate recovered session %x", ErrSessionConflict, record.Session.ID))
		}
		pipelineReady := true
		if err = s.opts.Pipeline.PrepareSession(startCtx, record.Session, record.Update); err != nil {
			if !errors.Is(err, ErrAcquisitionNotReady) {
				return s.failStart(startCtx, recovered,
					fmt.Errorf("collator runtime: recover pipeline session %x: %w", record.Session.ID, err))
			}
			pipelineReady = false
			s.log.Debug().
				Err(err).
				Hex("session_id", record.Session.ID[:]).
				Msg("recovered collator session is waiting for acquisition topology")
		}

		managed := newManagedCollatorSession(record, true)
		managed.pipelineReady = pipelineReady
		recovered[record.Session.ID] = managed
		if record.Activation != nil && pipelineReady {
			if err = s.opts.Pipeline.ActivateSession(startCtx, *record.Activation, record.Update); err != nil {
				// A durable session can legitimately lag the latest node view: the
				// validator supervisor has not yet replayed its current update while
				// the collator starts. Keep the tentative pipeline session alive so
				// that replay can advance it and retry this exact activation. Failing
				// startup here would prevent the supervisor from ever doing so.
				if !errors.Is(err, ErrAcquisitionNotReady) {
					return s.failStart(startCtx, recovered,
						fmt.Errorf("collator runtime: recover active pipeline session %x: %w", record.Session.ID, err))
				}
			} else {
				managed.activationReady = true
			}
		}
	}

	s.mu.Lock()
	if s.state != serviceStarting {
		s.mu.Unlock()
		return s.failStart(startCtx, recovered, ErrClosed)
	}
	s.sessions = recovered
	s.state = serviceRunning
	s.started = true
	s.mu.Unlock()

	go func() {
		<-startCtx.Done()
		s.beginClose()
	}()

	s.startMu.Unlock()
	startLocked = false
	return nil
}

func (s *Service) failStart(
	ctx context.Context,
	recovered map[[32]byte]*managedCollatorSession,
	cause error,
) error {
	cleanupErr := s.retireRecovered(ctx, recovered)

	s.mu.Lock()
	stop := s.cancel
	for id, managed := range recovered {
		managed.mu.Lock()
		managed.unavailable = true
		managed.mu.Unlock()
		s.sessions[id] = managed
	}
	closing := s.state == serviceClosing || len(recovered) != 0
	if closing {
		s.state = serviceClosing
	} else if s.state == serviceStarting {
		s.state = serviceNew
		s.runCtx = nil
		s.cancel = nil
	}
	s.mu.Unlock()

	if stop != nil {
		stop()
	}
	if closing {
		s.startProductionWait()
	}
	return errors.Join(cause, cleanupErr)
}

func (s *Service) retireRecovered(
	ctx context.Context,
	recovered map[[32]byte]*managedCollatorSession,
) error {
	var cleanupErrs []error
	for id := range recovered {
		if err := s.opts.Pipeline.RetireSession(ctx, id); err != nil && !isRetiredSessionError(err) {
			cleanupErrs = append(cleanupErrs,
				fmt.Errorf("%w: retire recovered session %x: %w", ErrSessionUnavailable, id, err))
			continue
		}
		delete(recovered, id)
	}
	return errors.Join(cleanupErrs...)
}

// Close cancels accepted production and waits for window goroutines and pipeline session
// retirement up to ctx's deadline. Receiver delegations are process-local and must be resent.
func (s *Service) Close(ctx context.Context) error {
	s.beginClose()
	if err := s.startMu.LockCtx(ctx); err != nil {
		return err
	}
	s.startMu.Unlock()

	s.mu.Lock()
	state := s.state
	s.mu.Unlock()
	if state == serviceClosed {
		return nil
	}

	select {
	case <-s.productionsDone:
	case <-ctx.Done():
		return ctx.Err()
	}

	if err := s.closeMu.LockCtx(ctx); err != nil {
		return err
	}
	defer s.closeMu.Unlock()

	s.mu.Lock()
	if s.state == serviceClosed {
		s.mu.Unlock()
		return nil
	}
	sessions := make([]managedSessionRef, 0, len(s.sessions))
	for id, managed := range s.sessions {
		sessions = append(sessions, managedSessionRef{id: id, managed: managed})
	}
	s.mu.Unlock()

	var closeErrs []error
	for _, session := range sessions {
		if err := session.managed.controlMu.LockCtx(ctx); err != nil {
			closeErrs = append(closeErrs, err)
			break
		}
		s.mu.Lock()
		current := s.sessions[session.id] == session.managed
		s.mu.Unlock()
		if current {
			session.managed.mu.Lock()
			prepareCleanupPending := session.managed.prepareCleanupPending
			session.managed.mu.Unlock()
			if prepareCleanupPending {
				if err := s.rollbackPreparedSession(ctx, session.managed, session.id); err != nil {
					closeErrs = append(closeErrs, err)
				}
			} else if err := s.opts.Pipeline.RetireSession(ctx, session.id); err != nil &&
				!isRetiredSessionError(err) {
				closeErrs = append(closeErrs, fmt.Errorf("retire session %x: %w", session.id, err))
			}
		}
		session.managed.controlMu.Unlock()
	}

	if len(closeErrs) != 0 {
		return errors.Join(closeErrs...)
	}
	s.mu.Lock()
	s.state = serviceClosed
	s.sessions = nil
	// runningStateError rejects every caller with ErrClosed before it can read a
	// tombstone, so freeing the fence here is observationally inert.
	s.retired = nil
	s.retiredOrder = nil
	s.mu.Unlock()

	return nil
}

// ctxMutex is the package's cancellable mutex. A buffered channel hands the
// lock over the moment it is released, where the polling loop it replaces made
// every contended waiter — including produceWindow, which takes productionMu
// immediately before a leader window starts building — observe the release up
// to a tick late and burn a runtime timer for the whole wait. Waiters are FIFO
// rather than barging, so a slow holder no longer starves anyone.
//
// Its zero value is unusable on purpose: an owner that skipped its constructor
// would otherwise block forever on a nil channel. Unlock panics on an
// unbalanced release, keeping the safety net sync.Mutex gives the hand-balanced
// non-defer unlock sites in this file.
type ctxMutex struct {
	ch chan struct{}
}

func newCtxMutex() ctxMutex {
	return ctxMutex{ch: make(chan struct{}, 1)}
}

func (m *ctxMutex) TryLock() bool {
	select {
	case m.ch <- struct{}{}:
		return true
	default:
		return false
	}
}

// tryProductionBarrier claims the barrier without waiting. It serves the
// callers whose rejection is cheap because something retries them: UpdateSession
// is replayed by the validator supervisor, which classifies exactly this error
// and reschedules the session update.
func tryProductionBarrier(ctx context.Context, barrier *ctxMutex) error {
	if barrier.TryLock() {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	return errProductionRunning()
}

// waitProductionBarrier claims the barrier, giving a production that the caller
// has just cancelled a bounded window to unwind. Cancellation is asynchronous:
// the producer still has to return from its in-flight build or storage wait,
// retire its bookkeeping and only then release the barrier, so a TryLock issued
// microseconds after the cancel loses that race by construction. Losing it is
// not a slot but a whole leader window — a rejected consensus progress leaves
// production disarmed until the next one arrives, and the runtime never even
// opens the window it rejected.
//
// The wait stays a fraction of a slot because the caller holds the session
// control lock and the window pump for its whole duration. Waiting out a
// producer that is genuinely wedged is not the goal; giving a cancelled one
// time to notice is.
func waitProductionBarrier(ctx context.Context, barrier *ctxMutex, wait time.Duration) error {
	if barrier.TryLock() {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if wait <= 0 {
		return errProductionRunning()
	}

	waitCtx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	if err := barrier.LockCtx(waitCtx); err == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	return errProductionRunning()
}

// productionBarrierWait derives the unwind window from the session slot rate. A
// quarter slot is orders of magnitude longer than a cancelled producer needs to
// return from a cancellable wait, and still leaves the rest of the slot to
// materialize the progress this call is carrying.
func productionBarrierWait(update SessionUpdate) time.Duration {
	wait := update.TargetRate / 4
	if wait < productionBarrierMinWait {
		return productionBarrierMinWait
	}
	if wait > productionBarrierMaxWait {
		return productionBarrierMaxWait
	}

	return wait
}

func errProductionRunning() error {
	return fmt.Errorf("%w: local production is still running", ErrAcquisitionNotReady)
}

// Lock blocks until the lock is free. It serves the barriers that are not
// scoped to a caller's context, such as the start/close handshake.
func (m *ctxMutex) Lock() {
	m.ch <- struct{}{}
}

// LockCtx acquires a free lock before consulting ctx, so an already expired
// caller still wins an uncontended lock exactly as the TryLock-first poll did.
func (m *ctxMutex) LockCtx(ctx context.Context) error {
	if m.TryLock() {
		return nil
	}
	select {
	case m.ch <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *ctxMutex) Unlock() {
	select {
	case <-m.ch:
	default:
		panic("collator runtime: unlock of unlocked ctxMutex")
	}
}

func (s *Service) beginClose() {
	s.mu.Lock()
	wait := false
	switch s.state {
	case serviceNew:
		s.state = serviceClosed
		s.productionDone.Do(func() { close(s.productionsDone) })
	case serviceStarting, serviceRunning:
		s.state = serviceClosing
		if s.cancel != nil {
			s.cancel()
		}
		wait = true
	case serviceClosing:
		wait = true
	}
	s.mu.Unlock()
	if wait {
		s.startProductionWait()
	}
}

func (s *Service) startProductionWait() {
	s.productionWait.Do(func() {
		go func() {
			s.productions.Wait()
			s.productionDone.Do(func() { close(s.productionsDone) })
		}()
	})
}

// PrepareSession makes one shard session durable and ready for delegation.
func (s *Service) PrepareSession(ctx context.Context, session Session, update SessionUpdate) (resultErr error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	record := cloneSessionRecord(SessionRecord{Session: session, Update: update})
	if err := validateSessionRecord(record); err != nil {
		return err
	}

	managed, created, err := s.admitPreparedSession(record)
	if err != nil {
		return err
	}

	if !created {
		if err = managed.controlMu.LockCtx(ctx); err != nil {
			return err
		}
	}
	defer managed.controlMu.Unlock()
	defer func() {
		if resultErr == nil {
			managed.refreshAdmission(update)
		}
	}()
	created, err = s.recheckPreparedSession(record.Session.ID, managed, created)
	if err != nil {
		return err
	}
	managed.mu.Lock()
	if managed.retiring {
		managed.mu.Unlock()
		return ErrSessionRetired
	}
	prepareCleanupPending := managed.prepareCleanupPending
	if prepareCleanupPending && !managed.record.Session.Equal(record.Session) {
		managed.mu.Unlock()

		return ErrSessionConflict
	}
	if prepareCleanupPending {
		managed.mu.Unlock()
		if err = managed.productionMu.LockCtx(ctx); err != nil {
			return err
		}
		cleanupErr := s.rollbackPreparedSession(s.runCtx, managed, record.Session.ID)
		managed.productionMu.Unlock()
		if cleanupErr != nil {
			return cleanupErr
		}

		// This call resolved the quarantined generation. Its handle is now gone;
		// the next supervisor retry must pass through normal admission and create
		// a fresh generation rather than continue using the retired pointer.
		return ErrSessionRetired
	}

	if managed.unavailable {
		managed.mu.Unlock()
		return ErrSessionUnavailable
	}
	if managed.ready {
		// Preparation describes only the tentative session. Once activation has
		// durably attached its anchors, replaying the same descriptor remains an
		// idempotent prepare rather than conflicting with that extra state.
		exact := managed.record.Session.Equal(record.Session) &&
			managed.record.Update.Equal(record.Update)
		pipelineReady := managed.pipelineReady
		managed.mu.Unlock()
		if !exact {
			return ErrSessionConflict
		}
		if pipelineReady {
			return nil
		}

		if err = managed.productionMu.LockCtx(ctx); err != nil {
			return err
		}
		err = s.ensurePipelineSession(ctx, managed, record)
		managed.productionMu.Unlock()

		return err
	}
	if managed.record.Session.ID != ([32]byte{}) && !managed.record.Session.Equal(record.Session) {
		managed.mu.Unlock()
		if created {
			s.removePreparedSession(record.Session.ID, managed)
		}
		return ErrSessionConflict
	}
	managed.mu.Unlock()

	if err = managed.productionMu.LockCtx(ctx); err != nil {
		if created {
			s.removePreparedSession(record.Session.ID, managed)
		}
		return err
	}
	defer managed.productionMu.Unlock()

	if err := s.opts.Pipeline.PrepareSession(ctx, record.Session, record.Update); err != nil {
		if created {
			s.removePreparedSession(record.Session.ID, managed)
		}
		return fmt.Errorf("collator runtime: prepare pipeline session: %w", err)
	}
	if err := awaitSessionWrite(ctx, func(done func(error)) {
		s.opts.Storage.SaveSession(ctx, record, done)
	}); err != nil {
		saveErr := fmt.Errorf("collator runtime: save session: %w", err)
		if cleanupErr := s.rollbackPreparedSession(s.runCtx, managed, record.Session.ID); cleanupErr != nil {
			return errors.Join(saveErr, cleanupErr)
		}

		return saveErr
	}

	managed.mu.Lock()
	managed.record = record
	managed.ready = true
	managed.pipelineReady = true
	managed.prepareCleanupPending = false
	managed.mu.Unlock()
	return s.reconcileWindows(ctx, managed)
}

// ensurePipelineSession materializes one durable descriptor which startup had
// to defer because its authenticated message topology was not available yet.
// The caller owns controlMu and productionMu, so no activation, update,
// retirement, or producer can observe a half-prepared opaque session.
func (s *Service) ensurePipelineSession(
	ctx context.Context,
	managed *managedCollatorSession,
	record SessionRecord,
) error {
	managed.mu.Lock()
	ready := managed.pipelineReady
	managed.mu.Unlock()
	if ready {
		return nil
	}

	if err := s.opts.Pipeline.PrepareSession(ctx, record.Session, record.Update); err != nil {
		return fmt.Errorf("collator runtime: recover deferred pipeline session: %w", err)
	}

	managed.mu.Lock()
	managed.pipelineReady = true
	managed.mu.Unlock()

	return nil
}

// rollbackPreparedSession compensates a pipeline prepare whose durable session
// save failed or has an unknown outcome. SaveSession admission completed while
// controlMu was held, so DeleteSession is FIFO-after any late commit. Both
// opaque and durable state must be gone before the handle can be admitted
// again. A partial cleanup stays quarantined so exact Prepare and permanent
// retirement can both retry it without admitting production.
func (s *Service) rollbackPreparedSession(
	baseCtx context.Context,
	managed *managedCollatorSession,
	sessionID [32]byte,
) error {
	cleanupCtx, cancel := context.WithTimeout(baseCtx, prepareRollbackTimeout)
	defer cancel()

	retireErr := s.opts.Pipeline.RetireSession(cleanupCtx, sessionID)
	if isRetiredSessionError(retireErr) {
		retireErr = nil
	}
	deleteErr := s.opts.Storage.DeleteSession(cleanupCtx, sessionID)
	if isRetiredSessionError(deleteErr) {
		deleteErr = nil
	}
	if retireErr == nil && deleteErr == nil {
		managed.mu.Lock()
		managed.unavailable = false
		managed.prepareCleanupPending = false
		managed.mu.Unlock()
		s.removePreparedSession(sessionID, managed)

		return nil
	}

	managed.mu.Lock()
	managed.unavailable = true
	managed.prepareCleanupPending = true
	managed.mu.Unlock()

	var cleanupErrs []error
	if retireErr != nil {
		cleanupErrs = append(cleanupErrs, fmt.Errorf("retire pipeline session: %w", retireErr))
	}
	if deleteErr != nil {
		cleanupErrs = append(cleanupErrs, fmt.Errorf("delete durable session: %w", deleteErr))
	}

	return fmt.Errorf(
		"%w: roll back prepared session %x: %w",
		ErrSessionUnavailable,
		sessionID,
		errors.Join(cleanupErrs...),
	)
}

// ActivateSession durably binds exact predecessor anchors to a tentative
// session, then activates the already prepared pipeline in place. Persistence
// intentionally precedes the idempotent pipeline call: a crash or pipeline
// failure leaves an activated durable record which an exact retry or restart
// can finish without guessing whether opaque pipeline state changed.
func (s *Service) ActivateSession(ctx context.Context, activation SessionActivation) (resultErr error) {
	activation = cloneSessionActivation(activation)
	managed, err := s.beginSessionOp(ctx, activation.SessionID)
	if err != nil {
		return err
	}
	defer managed.controlMu.Unlock()

	managed.mu.Lock()
	current := cloneSessionRecord(managed.record)
	if managed.retiring {
		managed.mu.Unlock()
		return ErrSessionRetired
	}
	if !managed.ready {
		managed.mu.Unlock()
		return ErrNotFound
	}
	if err = validateSessionActivation(current.Session, activation); err != nil {
		managed.mu.Unlock()
		return err
	}
	if current.Activation != nil {
		if !current.Activation.Equal(activation) {
			managed.mu.Unlock()
			return ErrSessionConflict
		}
		if managed.activationReady && !managed.unavailable {
			managed.mu.Unlock()
			return nil
		}
	} else if managed.unavailable {
		managed.mu.Unlock()
		return ErrSessionUnavailable
	}
	pipelineReady := managed.pipelineReady
	managed.updating = true
	managed.mu.Unlock()
	defer func() {
		managed.mu.Lock()
		managed.updating = false
		managed.mu.Unlock()
	}()

	// Timed per phase: a session's first window is due against the committee's
	// first-block timeout, and what this activation costs is on that path.
	activationStarted := time.Now()
	var ensureTook, saveTook, pipelineTook time.Duration
	if err = managed.productionMu.LockCtx(ctx); err != nil {
		return err
	}
	defer managed.productionMu.Unlock()
	lockWait := time.Since(activationStarted)
	if !pipelineReady {
		ensureAt := time.Now()
		if err = s.ensurePipelineSession(ctx, managed, current); err != nil {
			return err
		}
		ensureTook = time.Since(ensureAt)
	}

	if current.Activation == nil {
		current.Activation = &activation
		if err = managed.sessionWriteMu.LockCtx(ctx); err != nil {
			return err
		}
		saveAt := time.Now()
		if err = awaitSessionWrite(ctx, func(done func(error)) {
			s.opts.Storage.SaveSession(ctx, current, done)
		}); err != nil {
			managed.sessionWriteMu.Unlock()
			return fmt.Errorf("collator runtime: save session activation: %w", err)
		}
		saveTook = time.Since(saveAt)
		managed.mu.Lock()
		managed.record = cloneSessionRecord(current)
		managed.mu.Unlock()
		// Publish while sessionWriteMu still excludes the asynchronous writer.
		// Otherwise it can snapshot the pre-activation record and enqueue that
		// older revision after the durable activation write.
		managed.sessionWriteMu.Unlock()
	}

	pipelineAt := time.Now()
	if err = s.opts.Pipeline.ActivateSession(ctx, activation, current.Update); err != nil {
		managed.mu.Lock()
		managed.activationReady = false
		if errors.Is(err, ErrAcquisitionNotReady) {
			managed.unavailable = false
			managed.mu.Unlock()

			return fmt.Errorf("collator runtime: activate pipeline session: %w", err)
		}
		managed.unavailable = true
		managed.mu.Unlock()

		return fmt.Errorf("%w: activate pipeline session: %v", ErrSessionUnavailable, err)
	}
	pipelineTook = time.Since(pipelineAt)
	managed.observeSessionStart(activation, current.Update)

	managed.mu.Lock()
	managed.activationReady = true
	managed.unavailable = false
	managed.updating = false
	managed.mu.Unlock()
	s.log.Info().
		Hex("session_id", activation.SessionID[:]).
		Int32("workchain", current.Session.Shard.Workchain).
		Int64("shard", current.Session.Shard.Shard).
		Dur("lock_wait", lockWait).
		Dur("pipeline_ensure", ensureTook).
		Dur("save", saveTook).
		Dur("pipeline_activate", pipelineTook).
		Dur("total", time.Since(activationStarted)).
		Msg("collator session activated")

	return s.reconcileWindows(s.runCtx, managed)
}

// UpdateSession atomically publishes a newer observed-window view to the
// pipeline and production lifecycle. Advancing the window cancels prior production.
func (s *Service) UpdateSession(ctx context.Context, update SessionUpdate) (resultErr error) {
	managed, err := s.beginSessionOp(ctx, update.SessionID)
	if err != nil {
		return err
	}
	defer managed.controlMu.Unlock()
	defer func() {
		if resultErr == nil || errors.Is(resultErr, ErrSessionUpdateDeferred) {
			managed.refreshAdmission(update)
		}
	}()

	managed.mu.Lock()
	current := cloneSessionRecord(managed.record)
	effective := current.Update
	if managed.deferredUpdate != nil {
		effective = cloneSessionUpdate(*managed.deferredUpdate)
	}
	if managed.retiring {
		managed.mu.Unlock()
		return ErrSessionRetired
	}
	if managed.unavailable {
		managed.mu.Unlock()
		return ErrSessionUnavailable
	}
	if err = validateSessionUpdate(current.Session, update); err != nil {
		managed.mu.Unlock()
		return err
	}
	pipelineChanged := !effective.Equal(update)
	pipelineReady := managed.pipelineReady
	writePending := managed.sessionWritePending
	progressReadyAfterWrite := managed.progressReady
	if writePending {
		progressReadyAfterWrite = managed.progressReadyAfterWrite
	}
	if !pipelineChanged && pipelineReady {
		deferred := managed.deferredUpdate != nil
		managed.mu.Unlock()
		if deferred {
			return ErrSessionUpdateDeferred
		}
		if !writePending {
			// Pipeline and session WAL state are already current. Reconciliation is
			// service-owned work after that commit boundary: a cleanup failure cannot
			// make the caller retain an older view than the one accepted here.
			s.reconcileFinishedSession(managed)
		}

		return nil
	}
	if pipelineChanged && effective.HasCurrentWindow && update.HasCurrentWindow &&
		update.CurrentWindowStart < effective.CurrentWindowStart {
		managed.mu.Unlock()
		return fmt.Errorf("%w: current window regressed", ErrStaleWindow)
	}
	if pipelineChanged {
		err = ValidateSessionUpdateAdvance(effective, update)
	}
	if err != nil {
		managed.mu.Unlock()
		return err
	}
	if pipelineChanged && effective.CurrentBase != update.CurrentBase {
		managed.mu.Unlock()

		return fmt.Errorf(
			"%w: ordinary session update cannot change the selected consensus base",
			ErrCandidateConflict,
		)
	}
	// The empty-block watermark is a masterchain observation, not a producer
	// decision. The reference feeds it from a plain bus event with no
	// production interlock, and update.FinalizedBlock is exactly that event's
	// payload: our shard's top registered in the newest masterchain state.
	//
	// Advancing it here rather than after the barrier is what lets a leader
	// window run past its eighth slot. During a window the call below is
	// refused by the barrier, staged as a deferred refresh and applied only
	// once the window is over — by which time the window it would have
	// unblocked no longer exists, and the shard branch of the policy
	// (LastMCFinalizedSeqno+8 < nextSeqno) has already degraded every remaining
	// slot to an empty candidate.
	//
	// It cannot lead the view a build stamps: the resident masterchain view is
	// installed before the reconciliation that produces this update, and the
	// per-slot view pick admits a view only after checking the same registry
	// rule the policy mirrors. Where no view admits the chain the slot degrades
	// through errCollationMustBeEmpty instead, so the two verdicts cannot
	// disagree in a way that produces a block.
	//
	// Masterchain sessions are excluded: their branch of the policy reads
	// LastConsensusFinalizedSeqno, which ObserveConsensusFinalized already
	// advances mid-window without touching the barrier, so feeding them here
	// would change behaviour on a chain that is healthy for no benefit.
	if !current.Session.Shard.IsMasterchain() {
		managed.observeMasterchainFinalized(update)
	}
	deferAtBoundary := current.Update.sameProductionView(update)
	if managed.deferredUpdate != nil {
		managed.mu.Unlock()
		if !deferAtBoundary {
			return fmt.Errorf("%w: non-routine update cannot overtake a deferred refresh", ErrSessionConflict)
		}
		if err = s.stageDeferredUpdate(managed, update); err != nil {
			return err
		}

		return ErrSessionUpdateDeferred
	}
	managed.updating = true
	if pipelineChanged && update.HasCurrentWindow && (!current.Update.HasCurrentWindow ||
		update.CurrentWindowStart > current.Update.CurrentWindowStart) {
		for id, job := range managed.productions {
			if id.StartSlot < update.CurrentWindowStart {
				job.supersede()
			}
		}
	}
	managed.mu.Unlock()
	defer func() {
		managed.mu.Lock()
		deferred := resultErr != nil && errors.Is(resultErr, ErrSessionUpdateDeferred)
		retrying := resultErr != nil && errors.Is(resultErr, ErrAcquisitionNotReady) &&
			managed.updating && !managed.unavailable && !managed.retiring
		resume := resultErr != nil && !retrying && !deferred && managed.updating &&
			!managed.unavailable && !managed.retiring
		if !retrying || deferred {
			managed.updating = false
		}
		managed.mu.Unlock()
		if resume {
			_ = s.reconcileWindows(s.runCtx, managed)
		}
	}()

	if err = tryProductionBarrier(ctx, &managed.productionMu); err != nil {
		if deferAtBoundary && errors.Is(err, ErrAcquisitionNotReady) {
			if err = s.stageDeferredUpdate(managed, update); err != nil {
				return err
			}

			return ErrSessionUpdateDeferred
		}

		return err
	}
	if !pipelineReady {
		if err = s.ensurePipelineSession(ctx, managed, current); err != nil {
			managed.productionMu.Unlock()

			return err
		}
		if !pipelineChanged {
			managed.productionMu.Unlock()
			managed.mu.Lock()
			managed.updating = false
			managed.mu.Unlock()
			if !writePending {
				s.reconcileFinishedSession(managed)
			}

			return nil
		}
	}

	if pipelineChanged {
		if err = s.reserveSessionWrite(managed); err != nil {
			managed.productionMu.Unlock()

			return err
		}
		if err = s.opts.Pipeline.UpdateSession(ctx, current.Session, update); err != nil {
			s.releaseSessionWriteReservation(managed)
			managed.productionMu.Unlock()
			return fmt.Errorf("collator runtime: update pipeline session: %w", err)
		}
		current.Update = cloneSessionUpdate(update)
	}
	s.publishSessionWrite(managed, current, progressReadyAfterWrite, nil)
	managed.observeMasterchainFinalized(update)
	managed.productionMu.Unlock()
	// Pipeline acceptance is the public commit boundary. The service-owned
	// writer now makes this exact revision durable; production and stale-window
	// reconciliation remain closed until its callback succeeds.

	return nil
}

// sameProductionView reports whether next changes only the authenticated
// masterchain/config refresh around one immutable producer view. Such a change
// can wait for the window boundary; moving the window or selected base cannot.
func (u SessionUpdate) sameProductionView(next SessionUpdate) bool {
	return u.HasCurrentWindow == next.HasCurrentWindow &&
		u.CurrentWindowStart == next.CurrentWindowStart &&
		u.CurrentWindowObservedSlot == next.CurrentWindowObservedSlot &&
		u.CurrentWindowStartAt.Equal(next.CurrentWindowStartAt) &&
		u.CurrentBase == next.CurrentBase
}

// stageDeferredUpdate coalesces routine refreshes without publishing them as
// effective state. The caller owns controlMu; managed.mu and Service.mu make
// worker admission atomic with Close starting its Wait.
func (s *Service) stageDeferredUpdate(managed *managedCollatorSession, update SessionUpdate) error {
	managed.mu.Lock()
	s.mu.Lock()
	if err := runningStateError(s.state); err != nil {
		s.mu.Unlock()
		managed.mu.Unlock()

		return err
	}
	managed.deferredUpdate = sessionUpdatePointer(update)
	start := !managed.deferredUpdateRunning
	if start {
		managed.deferredUpdateRunning = true
		s.productions.Add(1)
	}
	s.mu.Unlock()
	managed.mu.Unlock()
	managed.wakeDeferredUpdate()
	if start {
		go s.runDeferredUpdates(managed)
	}

	return nil
}

func sessionUpdatePointer(update SessionUpdate) *SessionUpdate {
	cloned := cloneSessionUpdate(update)

	return &cloned
}

func (m *managedCollatorSession) wakeDeferredUpdate() {
	select {
	case m.deferredUpdateWake <- struct{}{}:
	default:
	}
}

// runDeferredUpdates applies the newest staged view at a gap between producer
// windows. It never waits for production while holding controlMu, so delegation,
// progress and finalization ingress remain available during a long window.
func (s *Service) runDeferredUpdates(managed *managedCollatorSession) {
	defer s.productions.Done()

	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-s.runCtx.Done():
			managed.stopDeferredUpdateWorker()

			return
		case <-managed.deferredUpdateWake:
		case <-timer.C:
		}

		pending, err := s.applyDeferredUpdate(managed)
		if err == nil {
			if !pending {
				if managed.stopDeferredUpdateWorkerIfIdle() {
					return
				}
			}
			timer.Reset(0)

			continue
		}
		if errors.Is(err, ErrSessionUpdateDeferred) || errors.Is(err, ErrAcquisitionNotReady) {
			timer.Reset(deferredUpdateRetryDelay)

			continue
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, ErrClosed) || errors.Is(err, ErrSessionRetired) {
			managed.stopDeferredUpdateWorker()

			return
		}

		managed.mu.Lock()
		managed.unavailable = true
		managed.deferredUpdateRunning = false
		managed.mu.Unlock()
		s.recordProductionError(fmt.Errorf("collator runtime: apply deferred session update: %w", err))

		return
	}
}

// stopDeferredUpdateWorkerIfIdle is the worker's exit handshake with staging.
// A concurrent stage either lands before this lock and keeps the worker alive,
// or observes running=false afterwards and starts a replacement.
func (m *managedCollatorSession) stopDeferredUpdateWorkerIfIdle() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.deferredUpdate != nil {
		return false
	}
	m.deferredUpdateRunning = false

	return true
}

func (m *managedCollatorSession) stopDeferredUpdateWorker() {
	m.mu.Lock()
	m.deferredUpdateRunning = false
	m.mu.Unlock()
}

// applyDeferredUpdate makes one non-blocking attempt. It holds controlMu only
// while probing the production barrier and committing the pipeline update.
func (s *Service) applyDeferredUpdate(managed *managedCollatorSession) (bool, error) {
	managed.mu.Lock()
	if managed.deferredUpdate == nil {
		managed.mu.Unlock()

		return false, nil
	}
	sessionID := managed.record.Session.ID
	managed.mu.Unlock()

	currentManaged, err := s.beginSessionOp(s.runCtx, sessionID)
	if err != nil {
		return true, err
	}
	defer currentManaged.controlMu.Unlock()
	if currentManaged != managed {
		return true, ErrSessionRetired
	}

	managed.mu.Lock()
	if managed.deferredUpdate == nil {
		managed.mu.Unlock()

		return false, nil
	}
	current := cloneSessionRecord(managed.record)
	update := cloneSessionUpdate(*managed.deferredUpdate)
	if current.Update.Equal(update) {
		managed.deferredUpdate = nil
		managed.mu.Unlock()

		return false, nil
	}
	if err = validateSessionUpdate(current.Session, update); err == nil {
		err = ValidateSessionUpdateAdvance(current.Update, update)
	}
	if err != nil {
		managed.mu.Unlock()

		return true, err
	}
	pipelineReady := managed.pipelineReady
	progressReadyAfterWrite := managed.progressReady
	if managed.sessionWritePending {
		progressReadyAfterWrite = managed.progressReadyAfterWrite
	}
	managed.updating = true
	managed.mu.Unlock()

	if err = tryProductionBarrier(s.runCtx, &managed.productionMu); err != nil {
		managed.mu.Lock()
		managed.updating = false
		managed.mu.Unlock()

		return true, ErrSessionUpdateDeferred
	}
	if !pipelineReady {
		if err = s.ensurePipelineSession(s.runCtx, managed, current); err != nil {
			managed.productionMu.Unlock()
			managed.mu.Lock()
			managed.updating = false
			managed.mu.Unlock()

			return true, err
		}
	}
	if err = s.reserveSessionWrite(managed); err != nil {
		managed.productionMu.Unlock()
		managed.mu.Lock()
		managed.updating = false
		managed.mu.Unlock()

		return true, err
	}
	if err = s.opts.Pipeline.UpdateSession(s.runCtx, current.Session, update); err != nil {
		s.releaseSessionWriteReservation(managed)
		managed.productionMu.Unlock()
		managed.mu.Lock()
		managed.updating = false
		managed.mu.Unlock()

		return true, fmt.Errorf("collator runtime: update pipeline session: %w", err)
	}
	current.Update = cloneSessionUpdate(update)
	managed.mu.Lock()
	managed.deferredUpdate = nil
	managed.mu.Unlock()
	s.publishSessionWrite(managed, current, progressReadyAfterWrite, nil)
	managed.observeMasterchainFinalized(update)
	managed.productionMu.Unlock()
	s.reconcileFinishedSession(managed)

	return false, nil
}

// ApplyConsensusProgress installs the resolver-owned exact selected state and
// publishes its observed window. The pipeline changes the base and session
// update atomically; its recoverable NoSync WAL is written independently.
func (s *Service) ApplyConsensusProgress(
	ctx context.Context,
	progress ConsensusProgress,
) (resultErr error) {
	managed, err := s.beginSessionOp(ctx, progress.SessionID)
	if err != nil {
		return err
	}
	defer managed.controlMu.Unlock()

	managed.mu.Lock()
	current := cloneSessionRecord(managed.record)
	// A routine refresh staged behind the producer barrier is already the
	// newest admitted chain view. Consensus progress may overtake its worker at
	// that same barrier, so fold the pending refresh into the atomic base advance
	// instead of constructing next from the older published record. controlMu
	// keeps this exact pointer stable until the pipeline attempt returns.
	absorbedDeferred := managed.deferredUpdate
	effective := current.Update
	if absorbedDeferred != nil {
		effective = cloneSessionUpdate(*absorbedDeferred)
	}
	if managed.retiring {
		managed.mu.Unlock()
		return ErrSessionRetired
	}
	if managed.unavailable || !managed.ready || !managed.pipelineReady ||
		!managed.activationReady || current.Activation == nil {
		managed.mu.Unlock()
		return ErrSessionUnavailable
	}
	if err = validateConsensusProgress(current.Session, progress); err != nil {
		managed.mu.Unlock()
		return err
	}
	next := cloneSessionUpdate(effective)
	next.HasCurrentWindow = true
	next.CurrentWindowStart = progress.Window.StartSlot
	next.CurrentWindowObservedSlot = progress.Window.ObservedSlot
	if effective.HasCurrentWindow && effective.CurrentWindowStart == progress.Window.StartSlot {
		next.CurrentWindowStartAt = effective.CurrentWindowStartAt
	} else if progress.Window.ObservedSlot == progress.Window.StartSlot {
		next.CurrentWindowStartAt = progress.StartAt
	} else {
		next.CurrentWindowStartAt = time.Time{}
	}
	next.CurrentBase = progress.Window.Base
	if err = validateSessionUpdate(current.Session, next); err != nil {
		managed.mu.Unlock()
		return err
	}
	if err = ValidateSessionUpdateAdvance(current.Update, next); err != nil {
		managed.mu.Unlock()
		return err
	}
	writePending := managed.sessionWritePending

	managed.updating = true
	// This progress supersedes production from the previously observed view.
	// If local base adoption fails, C++ drops that producer task; it does not
	// restart an authorization against the older base. A later successfully
	// materialized progress view arms production again.
	managed.progressReady = false
	// A newer progress attempt disarms every older pending WAL revision before
	// adoption starts. If adoption fails, an older callback must not
	// re-arm production against the superseded base.
	managed.progressReadyAfterWrite = false
	if !current.Update.HasCurrentWindow || next.CurrentWindowStart > current.Update.CurrentWindowStart {
		for id, job := range managed.productions {
			if id.StartSlot < next.CurrentWindowStart {
				job.supersede()
			}
		}
	}
	managed.mu.Unlock()
	defer func() {
		managed.mu.Lock()
		resume := resultErr != nil && managed.updating && !managed.unavailable && !managed.retiring
		managed.updating = false
		managed.mu.Unlock()
		if resume {
			_ = s.reconcileWindows(s.runCtx, managed)
		}
	}()

	// The cancels above are asynchronous, so this call must outlive the unwind
	// of the productions it just superseded. Rejecting here is the expensive
	// outcome: it disarms production and the runtime skips the window outright.
	if err = waitProductionBarrier(ctx, &managed.productionMu, productionBarrierWait(next)); err != nil {
		return err
	}
	defer managed.productionMu.Unlock()

	if err = s.reserveSessionWrite(managed); err != nil {
		return err
	}
	if err = s.opts.Pipeline.AdvanceConsensusBase(ctx, ConsensusBaseUpdate{
		Session: activatedSession(current.Session, *current.Activation),
		Update:  next,
		Base:    progress.Base,
	}); err != nil {
		s.releaseSessionWriteReservation(managed)
		return fmt.Errorf("collator runtime: advance consensus base: %w", err)
	}

	changed := writePending || absorbedDeferred != nil || !current.Update.Equal(next)
	current.Update = cloneSessionUpdate(next)
	if changed {
		s.publishSessionWrite(managed, current, true, absorbedDeferred)
		if absorbedDeferred != nil {
			// UpdateSession advances the same policy watermark after accepting an
			// ordinary refresh. The combined progress path must preserve that side
			// effect when it consumes the refresh itself.
			managed.observeMasterchainFinalized(next)
		}
		// The session WAL is a recoverable NoSync checkpoint. Once the opaque
		// pipeline has accepted this exact progress, it is the producer's live
		// view and must not wait for the asynchronous storage callback.
		managed.mu.Lock()
		managed.progressReady = true
		managed.mu.Unlock()
	} else {
		s.releaseSessionWriteReservation(managed)
		managed.mu.Lock()
		managed.record = current
		managed.progressReady = true
		managed.updating = false
		managed.mu.Unlock()
	}
	// Settled here, and deliberately before production is scheduled below: this
	// is the moment the guess a speculative build was started on either became
	// the selected base or stopped being reachable. A bet that matches is left
	// parked for the producer this call is about to arm; anything else is taken
	// down now rather than left running beside the collation that replaces it.
	// Reported by the bet itself, on this path and on the three that have no
	// caller to report for them. See speculativeProduction.settle.
	managed.speculation.dropOutdated(next.CurrentWindowStart, next.CurrentBase)
	// Cleanup and production scheduling belong to the service lifetime. The
	// managed session-write worker independently drains the accepted revision.
	s.reconcileFinishedSession(managed)

	return nil
}

// ObserveConsensusFinalized advances the producer watermark as soon as a
// final certificate is observed. This deliberately does not wait for the
// asynchronously accepted block to appear in the node database: the C++
// BlockProducer and CollatorProducer consume the same FinalizeBlock event.
func (s *Service) ObserveConsensusFinalized(
	ctx context.Context,
	sessionID [32]byte,
	block ton.BlockIDExt,
) error {
	managed, err := s.beginSessionOp(ctx, sessionID)
	if err != nil {
		return err
	}
	defer managed.controlMu.Unlock()

	managed.mu.Lock()
	if managed.retiring {
		managed.mu.Unlock()
		return ErrSessionRetired
	}
	// Finalization only advances the producer policy watermark. Recovery may
	// replay its durable prefix before ActivateSession binds the exact genesis;
	// retain that watermark so activation can seed the policy monotonically.
	// A recovered durable activation may also still be waiting for the node view
	// which makes its pipeline ready, but C++ delivers FinalizeBlock meanwhile.
	if managed.unavailable || !managed.ready {
		managed.mu.Unlock()
		return ErrSessionUnavailable
	}
	shard := managed.record.Session.Shard
	managed.mu.Unlock()

	if err = validateBlockID(block); err != nil || block.Workchain != shard.Workchain || block.Shard != shard.Shard {
		return fmt.Errorf("%w: finalized block does not belong to the session shard", ErrInvalidInput)
	}
	managed.observeConsensusFinalized(block.SeqNo)

	return nil
}

func (s *Service) existingPace(sessionID [32]byte) *committeePace {
	s.pacesMu.Lock()
	defer s.pacesMu.Unlock()

	if active := s.paces[sessionID]; active != nil {
		return active.pace
	}

	return nil
}

// ObserveConsensusNotarized records the committee's certificate on a candidate.
// Only candidates this service emitted with transactions become samples.
// Other certificates still release superseded slots from backpressure. It runs
// on the consensus hook and never waits for admission or a build.
func (s *Service) ObserveConsensusNotarized(sessionID [32]byte, id simplex.CandidateID, at time.Time) {
	if pace := s.existingPace(sessionID); pace != nil {
		before := pace.snapshot()
		pace.noteCertified(id, at)
		s.rememberPace(sessionID, pace, at)
		after := pace.snapshot()
		if before.fraction != after.fraction {
			s.log.Info().
				Hex("session_id", sessionID[:]).
				Uint32("slot", id.Slot).
				Float64("previous_fraction", before.fraction).
				Float64("pace_fraction", after.fraction).
				Dur("pace_finish_reserve", after.finishReserve).
				Uint32("pace_samples", after.samples).
				Msg("collation pace adjusted")
		}
	}
}

// RetireSession cancels production, retires the pipeline, and removes durable
// session state. Pipeline and storage operations are idempotent by contract.
func (s *Service) RetireSession(ctx context.Context, sessionID [32]byte) error {
	managed, err := s.beginSessionOp(ctx, sessionID)
	if err != nil {
		return err
	}
	defer managed.controlMu.Unlock()

	managed.mu.Lock()
	wasRetiring := managed.retiring
	wasUnavailable := managed.unavailable
	durable := managed.ready
	managed.retiring = true
	for _, job := range managed.productions {
		job.stop()
	}
	managed.mu.Unlock()
	// A retiring session will never produce the window a bet was placed on.
	managed.speculation.close()
	managed.wakeSessionWrite()

	if err = managed.productionMu.LockCtx(ctx); err != nil {
		if !wasRetiring {
			managed.mu.Lock()
			managed.retiring = false
			managed.mu.Unlock()
			managed.wakeSessionWrite()
			if !wasUnavailable {
				_ = s.reconcileWindows(s.runCtx, managed)
			}
		}
		return err
	}
	if err = managed.sessionWriteMu.LockCtx(ctx); err != nil {
		resume := false
		if !wasRetiring {
			managed.mu.Lock()
			managed.retiring = false
			managed.mu.Unlock()
			resume = !wasUnavailable
		}
		managed.productionMu.Unlock()
		managed.wakeSessionWrite()
		if resume {
			_ = s.reconcileWindows(s.runCtx, managed)
		}

		return err
	}
	if err = s.opts.Pipeline.RetireSession(ctx, sessionID); err != nil && !isRetiredSessionError(err) {
		resume := false
		if !wasRetiring {
			managed.mu.Lock()
			managed.retiring = false
			managed.mu.Unlock()
			resume = !wasUnavailable
		}
		managed.sessionWriteMu.Unlock()
		managed.productionMu.Unlock()
		managed.wakeSessionWrite()
		if resume {
			_ = s.reconcileWindows(s.runCtx, managed)
		}
		return fmt.Errorf("collator runtime: retire pipeline session: %w", err)
	}
	managed.mu.Lock()
	managed.unavailable = true
	managed.mu.Unlock()
	if err = s.opts.Storage.DeleteSession(ctx, sessionID); err != nil &&
		(durable || (!errors.Is(err, ErrNotFound) && !errors.Is(err, ErrSessionRetired))) {
		// RetireSession already changed the opaque pipeline. Keep the session
		// closed and retry the idempotent retirement instead of resuming work
		// against the stale durable descriptor.
		managed.sessionWriteMu.Unlock()
		managed.productionMu.Unlock()
		managed.wakeSessionWrite()
		return fmt.Errorf("collator runtime: delete session: %w", err)
	}
	managed.sessionWriteMu.Unlock()
	managed.productionMu.Unlock()
	managed.wakeSessionWrite()

	s.mu.Lock()
	delete(s.sessions, sessionID)
	s.fenceRetiredLocked(sessionID)
	s.mu.Unlock()

	s.pacesMu.Lock()
	s.rememberPaceLocked(sessionID, time.Now())
	delete(s.paces, sessionID)
	s.pacesMu.Unlock()

	return nil
}

// fenceRetiredLocked records a retirement tombstone and evicts the oldest ones
// beyond retiredTombstoneLimit. The caller holds mu.
func (s *Service) fenceRetiredLocked(id [32]byte) {
	if _, fenced := s.retired[id]; fenced {
		return
	}
	s.retired[id] = struct{}{}
	s.retiredOrder = append(s.retiredOrder, id)
	for len(s.retiredOrder) > retiredTombstoneLimit {
		delete(s.retired, s.retiredOrder[0])
		s.retiredOrder = s.retiredOrder[1:]
	}
}

// releaseRetiredLocked drops a tombstone together with its ordering entry, so a
// later eviction cannot reclaim a fence that a re-admission already cleared.
// The caller holds mu.
func (s *Service) releaseRetiredLocked(id [32]byte) {
	if _, fenced := s.retired[id]; !fenced {
		return
	}
	delete(s.retired, id)
	s.retiredOrder = slices.DeleteFunc(s.retiredOrder, func(fenced [32]byte) bool { return fenced == id })
}

// Probe remembers accepted preparation until the window has passed.
func (s *Service) Probe(ctx context.Context, preparation WindowPreparation) error {
	if s.opts.ProductionMode != ProductionModeDelegated {
		return ErrUnsupported
	}
	managed, err := s.beginSessionOp(ctx, preparation.SessionID)
	if err != nil {
		return err
	}
	defer managed.controlMu.Unlock()
	managed.mu.Lock()
	defer managed.mu.Unlock()
	_, err = s.prepareDelegationLocked(managed, preparation.SourceADNL, preparation.StartSlot)
	return err
}

// CommitDelegation accepts final authorization for a prepared or newly admitted window.
func (s *Service) CommitDelegation(ctx context.Context, request WindowRequest) error {
	if s.opts.ProductionMode != ProductionModeDelegated {
		return ErrUnsupported
	}
	managed, err := s.beginSessionOp(ctx, request.SessionID)
	if err != nil {
		return err
	}
	defer managed.controlMu.Unlock()
	id := request.ID()
	managed.mu.Lock()
	defer managed.mu.Unlock()
	leader, err := s.prepareDelegationLocked(managed, request.SourceADNL, id.StartSlot)
	if err != nil {
		return err
	}
	if _, exists := managed.authorizations[id]; exists {
		return nil
	}
	if !simplex.VerifyDelegationSignature(
		ed25519.PublicKey(managed.record.Session.Validators[leader].PublicKey[:]),
		request.SessionID, id.StartSlot, s.opts.CollatorKeyID, request.PleaseCollate.Signature,
	) {
		managed.preparedDelegations[id] = true
		return errors.New("collator runtime: delegation signature is invalid")
	}
	window := delegatedAuthorization{
		ID: id, Leader: leader, SourceADNL: request.SourceADNL,
		CollatorKeyID:       s.opts.CollatorKeyID,
		DelegationSignature: append([]byte(nil), request.PleaseCollate.Signature...),
		State:               delegatedAuthorizationPending,
	}
	managed.authorizations[id] = window
	if managed.productionEligibleLocked(id.StartSlot) {
		_ = s.launchProductionLocked(managed, delegatedProductionWindow(window))
	}
	return nil
}

func (m *managedCollatorSession) refreshAdmission(update SessionUpdate) {
	m.mu.Lock()
	m.admissionReady = true
	m.record.Update.CollatorMaxFutureWindow = update.CollatorMaxFutureWindow
	m.record.Update.CollatorMaxSyncDelay = update.CollatorMaxSyncDelay
	m.admissionFutureWindow = update.CollatorMaxFutureWindow
	m.admissionMaxSyncDelay = update.CollatorMaxSyncDelay
	m.mu.Unlock()
}

// prepareDelegationLocked always authenticates source and age, and applies
// operator/config admission policy only once per window.
func (s *Service) prepareDelegationLocked(m *managedCollatorSession, source [32]byte, start uint32) (uint32, error) {
	if m.retiring {
		return 0, ErrSessionRetired
	}
	if m.unavailable {
		return 0, ErrSessionUnavailable
	}
	leader, err := s.validateWindowSource(m.record, source, start)
	if err != nil {
		return 0, err
	}
	id := WindowID{SessionID: m.record.Session.ID, StartSlot: start}
	if banned, exists := m.preparedDelegations[id]; exists {
		if banned {
			return 0, errors.New("collator runtime: delegation window is banned")
		}
		return leader, nil
	}
	if !m.admissionReady {
		return 0, fmt.Errorf("%w: fresh delegation admission config is not ready", ErrAcquisitionNotReady)
	}
	if _, allowed := s.allowed[source]; !s.allowAll && !allowed {
		return 0, ErrUnauthorized
	}
	baseline := uint32(0)
	if m.record.Update.HasCurrentWindow {
		baseline = m.record.Update.CurrentWindowStart
	}
	if (start-baseline)/m.record.Session.SlotsPerLeaderWindow >= m.admissionFutureWindow {
		return 0, ErrWindowTooFar
	}
	lag, err := s.opts.SyncLag()
	if err != nil {
		return 0, fmt.Errorf("%w: read sync lag: %w", ErrAcquisitionNotReady, err)
	}
	if lag > m.admissionMaxSyncDelay {
		return 0, fmt.Errorf("%w: sync lag %s exceeds %s", ErrAcquisitionNotReady, lag, m.admissionMaxSyncDelay)
	}
	m.preparedDelegations[id] = false
	return leader, nil
}

// ActivateSelfWindow opens one local-validator production window in memory.
// Its persisted authority is the session/progress WAL plus each candidate's
// anti-equivocation marker; there is deliberately no delegation fsync at
// activation. A late WAL completion cannot start work after Deadline.
func (s *Service) ActivateSelfWindow(ctx context.Context, request SelfWindowRequest) error {
	if s.opts.ProductionMode != ProductionModeSelf {
		return ErrUnsupported
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if request.Signer == nil {
		return fmt.Errorf("%w: self-window signer is absent", ErrInvalidInput)
	}
	if request.Deadline.IsZero() {
		return fmt.Errorf("%w: self-window deadline is absent", ErrInvalidInput)
	}
	if !time.Now().Before(request.Deadline) {
		return ErrStaleWindow
	}

	managed, err := s.beginSessionOp(ctx, request.SessionID)
	if err != nil {
		return err
	}
	defer managed.controlMu.Unlock()

	managed.mu.Lock()
	defer managed.mu.Unlock()
	if managed.retiring {
		return ErrSessionRetired
	}
	if managed.unavailable || !managed.ready {
		return ErrSessionUnavailable
	}
	current := managed.record
	if request.StartSlot%current.Session.SlotsPerLeaderWindow != 0 {
		return fmt.Errorf("%w: self window is not aligned", ErrInvalidInput)
	}
	if !productionWindowReady(current.Update) || current.Update.CurrentWindowStart != request.StartSlot {
		return ErrStaleWindow
	}
	id := WindowID{SessionID: request.SessionID, StartSlot: request.StartSlot}
	if _, exists := managed.authorizations[id]; exists {
		return ErrWindowConflict
	}
	if existing, exists := managed.selfWindows[id]; exists {
		if !existing.Deadline.Equal(request.Deadline) {
			return ErrWindowConflict
		}

		return nil
	}
	if managed.productions[id] != nil {
		return ErrWindowConflict
	}

	managed.selfWindows[id] = request
	if managed.productionEligibleLocked(request.StartSlot) {
		return s.launchProductionLocked(managed, selfProductionWindow(current.Session, request))
	}

	return nil
}

// SpeculateWindow starts the first slot of the leader window that is about
// to open, before consensus has observed it.
//
// The window opens when the certificate notarizing request.Base arrives. This
// node already knows that candidate — a validator because it validated it, a
// standalone collator because it observed the broadcast and resolved the state
// it produces — and by the measurements this exists for, the certificate lands
// roughly three hundred milliseconds later, which is about what one collation
// costs. Starting now means the block is in the hands of every other validator
// when they finish applying the base, instead of three hundred milliseconds
// after they finish and go idle waiting for it.
//
// What it deliberately does NOT do is install anything. The session update, the
// acquisition's candidate map and the message branch are left exactly as they
// are; the predecessor travels inside the request. A bet that loses therefore
// costs one collation's CPU and cannot cost a window: the producer that starts
// on the real base finds the session in the state it would have been in anyway.
// See speculativeBase for why installing a guess is not merely wasteful but
// unrepresentable.
//
// The candidate this produces is never published from here. It waits for the
// producer, which takes it only if the observed window names the same base;
// publishing before that would be equivocation the moment the guess is wrong,
// because the leader of a slot may broadcast exactly one candidate for it.
func (s *Service) SpeculateWindow(ctx context.Context, request SpeculativeWindowRequest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if request.Base == nil {
		return fmt.Errorf("%w: speculative window carries no base state", ErrInvalidInput)
	}
	if request.StartAt.IsZero() || request.Deadline.IsZero() {
		return fmt.Errorf("%w: speculative window has no schedule", ErrInvalidInput)
	}
	if !time.Now().Before(request.Deadline) {
		return ErrStaleWindow
	}
	managed, err := s.runningSession(request.SessionID)
	if err != nil {
		return err
	}

	managed.mu.Lock()
	record := cloneSessionRecord(managed.record)
	blocked := managed.retiring || managed.unavailable || !managed.ready ||
		!managed.pipelineReady || !managed.activationReady || record.Activation == nil
	_, producing := managed.productions[WindowID{SessionID: request.SessionID, StartSlot: request.StartSlot}]
	managed.mu.Unlock()

	chain := metricChain(record.Session.Shard.IsMasterchain())
	decline := func() error {
		s.observePipelineHandoff(chain, PipelineHandoffSpeculativeDeclined)

		return nil
	}
	if blocked || producing {
		return decline()
	}
	// Masterchain is excluded for the reason the pipeline excludes it: its
	// external source is a snapshot taken when the build opens rather than a
	// following stream, so a build started early admits a different set of
	// messages rather than the same set sooner.
	if record.Session.Shard.IsMasterchain() {
		return decline()
	}
	// The bet is only meaningful for the window immediately after the one the
	// session is in. Anything else is either a window already observed — whose
	// producer resolves its own predecessor — or one far enough ahead that the
	// base it would be built on is not the base consensus will select.
	if !record.Update.HasCurrentWindow ||
		request.StartSlot != record.Update.CurrentWindowStart+record.Session.SlotsPerLeaderWindow {
		return decline()
	}
	if request.StartSlot%record.Session.SlotsPerLeaderWindow != 0 {
		return decline()
	}
	if uint64(request.Leader) >= uint64(len(record.Session.Validators)) {
		return fmt.Errorf("%w: speculative leader index is outside the roster", ErrInvalidInput)
	}
	// A delegated collator has no window of its own to speak for. Its authority
	// is the delegation the leader of that window committed to it, which arrives
	// a whole window ahead — so by the time the candidate this bets on is
	// broadcast, the authorization either exists or this bet is not ours to
	// place. The leader the caller derived from the schedule must be the one
	// that signed it, because AcquireShard stamps the block's creator from it
	// and the producer refuses a candidate created by anyone else.
	if s.opts.ProductionMode == ProductionModeDelegated {
		leader, authorized := managed.delegatedWindowLeader(WindowID{
			SessionID: request.SessionID,
			StartSlot: request.StartSlot,
		})
		if !authorized || leader != request.Leader {
			return decline()
		}
	}
	if start, base, exists := managed.speculation.pending(); exists {
		// A bet already parked gives way only to a fresher one for the same
		// window. The base consensus opens on is the last candidate of the
		// window before that gets notarized, so of several bets the one on the
		// later slot is the better guess; see nextWindowBet for why more than
		// the last slot places one.
		if start != request.StartSlot || base.Slot >= request.Base.candidate.Slot {
			return decline()
		}
		managed.speculation.supersede(start, base)
	}
	// The same verdict the producer would take at the slot, taken here from the
	// state the base produced — and safe to take early for the reason the
	// pipeline documents: the shard predicate is LastMCFinalizedSeqno+8 <
	// nextSeqno, the watermark only grows and nextSeqno is fixed by this base, so
	// a verdict of "collate" still reads "collate" at the slot. An early "empty"
	// only forfeits the head start; the producer reaches the slot and runs the
	// full check on schedule.
	if managed.shouldGenerateEmpty(false, request.Base.successor) {
		return decline()
	}

	// The request keeps the session's own update, unchanged. That is what lets
	// the acquisition bind this build to the session it is really in, while the
	// slot, the predecessor and every deadline below describe the window it is
	// for.
	build := BuildRequest{
		Session: activatedSession(record.Session, *record.Activation),
		Update:  record.Update,
		Slot:    request.StartSlot,
		Leader:  request.Leader,
		Parent:  simplex.Parent(request.Base.candidate),
		// The first slot of the window this bets on, so the cap the scheduled
		// first slot carries applies here too; see firstSlotTransactions.
		MaxTransactions: firstSlotTransactions,
	}
	build.speculative = &speculativeBase{state: request.Base, at: request.StartAt}
	// The schedule of the window this is for, derived from the estimate rather
	// than from the session — which still describes the window before it.
	//
	// A speculative first slot uses the predicted slot start exactly as the
	// reference producer uses the observed one: shard admission ends there, while
	// the producer may await the completed candidate for one more target rate.
	// Starting before the prediction is the head start; it must not turn into an
	// extra admission slot after it. The external wait and processing boundary
	// therefore coincide with the collation soft deadline.
	build.ExternalWaitUntil = request.StartAt
	build.ExternalProcessUntil = request.StartAt
	build.CollationSoftDeadline = request.StartAt
	build.CandidateAwaitDeadline = request.StartAt.Add(record.Update.TargetRate)
	build.PaceStartedAt = request.StartAt

	// The build's own deadline is the one the slot would have: the producer
	// adopts this future as it is, context included, and a future bounded by the
	// bet's lifetime instead would fail a slow slot with the error the producer
	// treats as terminal — and lose the window rather than collate it late. The
	// bet's lifetime, request.Deadline, bounds only how long it waits to be
	// collected; speculativeProduction.expiry is where it goes.
	// The bet hands over a successor like any other build; it just has nowhere
	// to hand it to yet, so the offer waits here for the producer that collects
	// the bet. See speculativeHandoff.
	handoff := &speculativeHandoff{}
	build.onSuccessor = handoff.park
	build.revokeSuccessor = handoff.withdraw

	future := s.startBuildFuture(s.runCtx, build, speculativeHardDeadline(record, request))
	if !managed.speculation.install(&speculativeProduction{
		startSlot: request.StartSlot,
		base:      request.Base.candidate,
		future:    future,
		handoff:   handoff,
		expiry:    request.Deadline,
		report:    func(outcome PipelineHandoffOutcome) { s.observePipelineHandoff(chain, outcome) },
	}) {
		future.stop()

		return decline()
	}
	s.observePipelineHandoff(chain, PipelineHandoffSpeculativeStarted)

	return nil
}

// Status reports active production and shared-database pressure.
// SpeculateSessionStart builds the first slot of window zero of a freshly
// activated session ahead of consensus. On the stand, at a shard split, the
// committee's first-block timeout for window zero ran from its own session
// start, and our first candidate — collated only once the consensus engine had
// started and observed the window — was notarized in the very instant the
// committee's skip for the whole window landed. The build needs nothing that
// consensus provides: the parent is the session genesis and the leader of
// window zero is fixed by the schedule. So it starts here, at activation, and
// the producer that opens window zero on the genesis adopts it exactly as it
// adopts a next-window bet.
func (s *Service) SpeculateSessionStart(ctx context.Context, request SpeculativeSessionStartRequest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if request.StartAt.IsZero() || request.Deadline.IsZero() {
		return fmt.Errorf("%w: speculative session start has no schedule", ErrInvalidInput)
	}
	if !time.Now().Before(request.Deadline) {
		return ErrStaleWindow
	}
	managed, err := s.runningSession(request.SessionID)
	if err != nil {
		return err
	}
	managed.mu.Lock()
	record := cloneSessionRecord(managed.record)
	blocked := managed.retiring || managed.unavailable || !managed.ready ||
		!managed.pipelineReady || !managed.activationReady || record.Activation == nil
	_, producing := managed.productions[WindowID{SessionID: request.SessionID, StartSlot: 0}]
	managed.mu.Unlock()
	chain := metricChain(record.Session.Shard.IsMasterchain())
	decline := func() error {
		s.observePipelineHandoff(chain, PipelineHandoffSpeculativeDeclined)
		return nil
	}
	if blocked || producing || record.Session.Shard.IsMasterchain() {
		return decline()
	}
	// Consensus has opened a window already: window zero belongs to its
	// producer, or has passed.
	if record.Update.HasCurrentWindow || record.Update.CurrentBase.Exists {
		return decline()
	}
	if uint64(request.Leader) >= uint64(len(record.Session.Validators)) {
		return fmt.Errorf("%w: speculative leader index is outside the roster", ErrInvalidInput)
	}
	if s.opts.ProductionMode == ProductionModeDelegated {
		leader, authorized := managed.delegatedWindowLeader(WindowID{
			SessionID: request.SessionID,
			StartSlot: 0,
		})
		if !authorized || leader != request.Leader {
			return decline()
		}
	}
	if _, _, exists := managed.speculation.pending(); exists {
		return decline()
	}
	build := BuildRequest{
		Session:         activatedSession(record.Session, *record.Activation),
		Update:          record.Update,
		Slot:            0,
		Leader:          request.Leader,
		Parent:          simplex.Genesis(),
		MaxTransactions: firstSlotTransactions,
	}
	predicted := record
	predicted.Update.CurrentWindowStart = 0
	predicted.Update.CurrentWindowStartAt = request.StartAt
	build.sessionStartAt = request.StartAt
	build.ExternalWaitUntil = externalWaitUntil(predicted, 0)
	build.ExternalProcessUntil = externalProcessUntil(predicted, 0)
	build.CollationSoftDeadline = collationSoftDeadline(predicted, 0)
	build.CandidateAwaitDeadline = candidateAwaitDeadline(predicted, 0)
	build.PaceStartedAt = request.StartAt
	handoff := &speculativeHandoff{}
	build.onSuccessor = handoff.park
	build.revokeSuccessor = handoff.withdraw
	future := s.startBuildFuture(s.runCtx, build, hardBuildDeadline(predicted, 0))
	if !managed.speculation.install(&speculativeProduction{
		startSlot: 0,
		genesis:   true,
		future:    future,
		handoff:   handoff,
		expiry:    request.Deadline,
		report:    func(outcome PipelineHandoffOutcome) { s.observePipelineHandoff(chain, outcome) },
	}) {
		future.stop()
		return decline()
	}
	s.observePipelineHandoff(chain, PipelineHandoffSpeculativeStarted)

	return nil
}

func (s *Service) Status(ctx context.Context) (Status, error) {
	storage, err := s.opts.Storage.Status(ctx)
	if err != nil {
		return Status{}, fmt.Errorf("collator runtime: storage status: %w", err)
	}
	s.mu.Lock()
	state := s.state
	started := s.started
	s.mu.Unlock()
	s.statusMu.Lock()
	lastError := s.lastError
	lastCompleted := s.lastCompleted
	s.statusMu.Unlock()

	return Status{
		Started:          started,
		Closing:          state == serviceClosing,
		Closed:           state == serviceClosed,
		ActiveWindows:    int(s.active.Load()),
		RetryingWindows:  int(s.retrying.Load()),
		CompletedWindows: s.completed.Load(),
		FailedWindows:    s.failed.Load(),
		LastError:        lastError,
		LastCompleted:    lastCompleted,
		Storage:          storage,
	}, nil
}

func runningStateError(state serviceState) error {
	switch state {
	case serviceRunning:
		return nil
	case serviceNew, serviceStarting:
		return ErrNotStarted
	default:
		return ErrClosed
	}
}

func (s *Service) admitPreparedSession(record SessionRecord) (*managedCollatorSession, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := runningStateError(s.state); err != nil {
		return nil, false, err
	}
	id := record.Session.ID
	managed := s.sessions[id]
	if managed != nil {
		return managed, false, nil
	}
	// A session ID can legitimately disappear from a tentative topology and be
	// admitted again when that same validator group becomes active. Retirement
	// is a generation boundary, not a permanent ban on the consensus ID. Clear
	// the tombstone only while publishing the new generation under Service.mu;
	// preparations already queued on the retired handle still fail the recheck
	// below or conflict with this new pointer.
	s.releaseRetiredLocked(id)

	managed = newManagedCollatorSession(record, false)
	// Publish an unprepared handle only after its creator owns the lifecycle
	// lock. Every competing operation can resolve the pointer under Service.mu,
	// but cannot observe or mutate it before PrepareSession finishes or removes
	// it on an atomic failure.
	managed.controlMu.Lock()
	s.sessions[id] = managed
	return managed, true, nil
}

func (s *Service) recheckPreparedSession(
	id [32]byte,
	managed *managedCollatorSession,
	created bool,
) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := runningStateError(s.state); err != nil {
		return false, err
	}
	if _, retired := s.retired[id]; retired {
		return false, ErrSessionRetired
	}
	current := s.sessions[id]
	if current == nil {
		s.sessions[id] = managed
		return true, nil
	}
	if current != managed {
		return false, ErrSessionConflict
	}
	return created, nil
}

func (s *Service) runningSession(id [32]byte) (*managedCollatorSession, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := runningStateError(s.state); err != nil {
		return nil, err
	}
	if _, retired := s.retired[id]; retired {
		return nil, ErrSessionRetired
	}
	managed := s.sessions[id]
	if managed == nil {
		return nil, ErrNotFound
	}
	return managed, nil
}

// beginSessionOp resolves a running session and hands the caller its lifecycle
// lock. On success the caller owns controlMu and must release it; on every
// error path the lock is already released here, because the caller cannot have
// armed its defer yet.
func (s *Service) beginSessionOp(ctx context.Context, id [32]byte) (*managedCollatorSession, error) {
	managed, err := s.runningSession(id)
	if err != nil {
		return nil, err
	}
	if err = managed.controlMu.LockCtx(ctx); err != nil {
		return nil, err
	}
	if err = s.recheckRunningSession(id, managed); err != nil {
		managed.controlMu.Unlock()

		return nil, err
	}

	return managed, nil
}

// recheckRunningSession closes the gap between admission and controlMu. The
// caller holds controlMu, while Service.mu is held only for this bounded state
// check, so Close can never retire the handle concurrently or be blocked on a
// global lock held across pipeline/storage I/O.
func (s *Service) recheckRunningSession(id [32]byte, managed *managedCollatorSession) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := runningStateError(s.state); err != nil {
		return err
	}
	if _, retired := s.retired[id]; retired {
		return ErrSessionRetired
	}
	current := s.sessions[id]
	if current == nil {
		return ErrNotFound
	}
	if current != managed {
		return ErrSessionConflict
	}
	return nil
}

func (s *Service) removePreparedSession(id [32]byte, managed *managedCollatorSession) {
	s.mu.Lock()
	if s.sessions[id] == managed {
		delete(s.sessions, id)
	}
	s.mu.Unlock()
}

func newManagedCollatorSession(record SessionRecord, ready bool) *managedCollatorSession {
	managed := &managedCollatorSession{
		controlMu:           newCtxMutex(),
		productionMu:        newCtxMutex(),
		sessionWriteMu:      newCtxMutex(),
		record:              cloneSessionRecord(record),
		ready:               ready,
		pipelineReady:       ready,
		authorizations:      make(map[WindowID]delegatedAuthorization),
		preparedDelegations: make(map[WindowID]bool),
		selfWindows:         make(map[WindowID]SelfWindowRequest),
		productions:         make(map[WindowID]*productionJob),
		sessionWriteWake:    make(chan struct{}, 1),
		deferredUpdateWake:  make(chan struct{}, 1),
	}
	if record.Activation != nil {
		managed.observeSessionStart(*record.Activation, record.Update)
	}

	return managed
}

func (m *managedCollatorSession) observeSessionStart(
	activation SessionActivation,
	update SessionUpdate,
) {
	seqno := uint32(0)
	for i := range activation.Genesis {
		seqno = max(seqno, activation.Genesis[i].SeqNo)
	}

	m.policyMu.Lock()
	m.emptyPolicy.ObserveSessionStart(seqno)
	if update.HasFinalizedBlock {
		m.emptyPolicy.ObserveMCFinalized(update.FinalizedBlock.SeqNo)
	}
	m.policyStarted = true
	m.policyMu.Unlock()
}

func (m *managedCollatorSession) observeConsensusFinalized(seqno uint32) {
	m.policyMu.Lock()
	m.emptyPolicy.ObserveConsensusFinalized(seqno)
	m.policyMu.Unlock()
}

func (m *managedCollatorSession) observeMasterchainFinalized(update SessionUpdate) {
	if !update.HasFinalizedBlock {
		return
	}

	m.policyMu.Lock()
	if m.policyStarted {
		m.emptyPolicy.ObserveMCFinalized(update.FinalizedBlock.SeqNo)
	}
	m.policyMu.Unlock()
}

func (m *managedCollatorSession) shouldGenerateEmpty(
	isMasterchain bool,
	state CandidateState,
) bool {
	m.policyMu.Lock()
	defer m.policyMu.Unlock()

	return m.policyStarted && m.emptyPolicy.ShouldGenerateEmptyBlock(
		isMasterchain,
		state.BeforeSplit,
		state.NextSeqno,
	)
}

// emptyPolicyWatermarks reports the two seqnos the empty-block policy decides
// on, for the log line that says why a slot degraded to an empty candidate.
func (m *managedCollatorSession) emptyPolicyWatermarks() (mcFinalized, consensusFinalized uint32) {
	m.policyMu.Lock()
	defer m.policyMu.Unlock()

	return m.emptyPolicy.LastMCFinalizedSeqno, m.emptyPolicy.LastConsensusFinalizedSeqno
}

func (m *managedCollatorSession) allowEmptyOnGenerationFailure(timeout time.Duration) bool {
	m.policyMu.Lock()
	defer m.policyMu.Unlock()

	return m.policyStarted && m.emptyPolicy.AllowEmptyOnGenerationFailure(timeout)
}

func (s *Service) validateWindowSource(record SessionRecord, source [32]byte, start uint32) (uint32, error) {
	session := record.Session
	update := record.Update
	if start%session.SlotsPerLeaderWindow != 0 {
		return 0, errors.New("collator runtime: window start is not aligned")
	}
	baseline := uint32(0)
	if update.HasCurrentWindow {
		baseline = update.CurrentWindowStart
		if start < baseline {
			return 0, ErrStaleWindow
		}
	}
	leader := start / session.SlotsPerLeaderWindow % uint32(len(session.Validators))
	if session.Validators[leader].ADNLID != source {
		return 0, ErrUnauthorized
	}
	return leader, nil
}

// reconcileWindows forgets receiver-memory authority which progress has moved
// past and starts production for authority matching the published window.
func (s *Service) reconcileWindows(ctx context.Context, managed *managedCollatorSession) error {
	managed.mu.Lock()
	defer managed.mu.Unlock()

	if managed.retiring || managed.unavailable ||
		(managed.sessionWritePending && !managed.progressReady) {
		return nil
	}
	current := managed.record.Update.CurrentWindowStart
	now := time.Now()
	for id, request := range managed.selfWindows {
		if id.StartSlot < current || !now.Before(request.Deadline) {
			delete(managed.selfWindows, id)
			managed.forgetEmitted(id)
		}
	}
	for id := range managed.preparedDelegations {
		if id.StartSlot < current {
			delete(managed.preparedDelegations, id)
		}
	}
	for id := range managed.authorizations {
		if id.StartSlot < current {
			delete(managed.authorizations, id)
			managed.forgetEmitted(id)
		}
	}
	if !managed.productionEligibleLocked(current) {
		return nil
	}

	return s.launchCurrentProductionsLocked(ctx, managed, current)
}

// launchCurrentProductionsLocked starts every authorization that opens the
// published window and is not already running. The caller holds managed.mu and
// has validated productionEligibleLocked(current) under that same acquisition.
func (s *Service) launchCurrentProductionsLocked(
	ctx context.Context,
	managed *managedCollatorSession,
	current uint32,
) error {
	for id, window := range managed.authorizations {
		if id.StartSlot != current || window.State != delegatedAuthorizationPending || managed.productions[id] != nil {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := s.launchProductionLocked(managed, delegatedProductionWindow(window)); err != nil {
			return err
		}
	}
	for id, request := range managed.selfWindows {
		if id.StartSlot != current || managed.productions[id] != nil {
			continue
		}
		if !time.Now().Before(request.Deadline) {
			delete(managed.selfWindows, id)

			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := s.launchProductionLocked(
			managed,
			selfProductionWindow(managed.record.Session, request),
		); err != nil {
			return err
		}
	}

	return nil
}

func productionWindowReady(update SessionUpdate) bool {
	return update.HasCurrentWindow && update.CurrentWindowObservedSlot == update.CurrentWindowStart
}

// delegatedWindowLeader reports the leader of a window this collator already
// holds an unstarted delegation for. It is the authority a cross-window
// successor needs before it may be built: the block it produces will be signed
// with that leader's delegation, and AcquireShard stamps the creator from the
// leader index the request carries.
//
// It takes m.mu itself, unlike the Locked helpers below, because its caller is
// the producer between slots and holds nothing.
func (m *managedCollatorSession) delegatedWindowLeader(id WindowID) (uint32, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	window, exists := m.authorizations[id]
	if !exists || window.State != delegatedAuthorizationPending {
		return 0, false
	}

	return window.Leader, true
}

// productionEligibleLocked is the single definition of "this session may start
// producing the window opening at start right now". Every launch decision must
// go through it so a new gate cannot be added to one caller and forgotten in
// the other. The caller holds m.mu.
func (m *managedCollatorSession) productionEligibleLocked(start uint32) bool {
	return m.deferredUpdate == nil && !m.updating && !m.retiring && !m.unavailable &&
		m.pipelineReady && m.activationReady && m.progressReady &&
		m.record.Activation != nil && productionWindowReady(m.record.Update) &&
		m.record.Update.CurrentWindowStart == start
}

func (s *Service) launchProductionLocked(managed *managedCollatorSession, window productionWindow) error {
	s.mu.Lock()
	if err := runningStateError(s.state); err != nil {
		s.mu.Unlock()

		return err
	}
	var deliveryCtx context.Context
	var cancelDelivery context.CancelFunc
	if window.Authority == CandidateAuthoritySelf {
		if !time.Now().Before(window.Deadline) {
			s.mu.Unlock()

			return ErrStaleWindow
		}
		deliveryCtx, cancelDelivery = context.WithDeadline(s.runCtx, window.Deadline)
	} else {
		deliveryCtx, cancelDelivery = context.WithCancel(s.runCtx)
	}
	ctx, cancelWork := context.WithCancelCause(deliveryCtx)
	window.DelegationSignature = append([]byte(nil), window.DelegationSignature...)
	job := &productionJob{
		session:        managed,
		window:         window,
		ctx:            ctx,
		deliveryCtx:    deliveryCtx,
		cancelWork:     cancelWork,
		cancelDelivery: cancelDelivery,
	}
	managed.productions[window.ID] = job
	s.productions.Add(1)
	s.mu.Unlock()

	go s.produceWindow(job)

	return nil
}

func (s *Service) produceWindow(job *productionJob) {
	defer s.productions.Done()
	defer job.stop()
	s.active.Add(1)
	defer s.active.Add(-1)

	var err error
	if s.opts.Observer != nil {
		job.session.mu.Lock()
		chain := metricChain(job.session.record.Session.Shard.IsMasterchain())
		job.session.mu.Unlock()
		started := time.Now()
		s.opts.Observer.AddCollationWindowInflight(chain, 1)
		defer func() {
			s.opts.Observer.AddCollationWindowInflight(chain, -1)
			s.opts.Observer.ObserveCollationWindow(WindowObservation{
				Chain:    chain,
				Result:   collationResult(err),
				Duration: time.Since(started),
			})
		}()
	}

	err = job.session.productionMu.LockCtx(job.ctx)
	if err == nil {
		err = s.produceWindowWithRetry(job)
		// Bookkeeping lands before the production barrier is released, so a
		// duplicate receiver call and advancing progress see one coherent state.
		job.session.releaseProduction(job.window.ID, err)
		job.session.productionMu.Unlock()
	} else {
		job.session.releaseProduction(job.window.ID, err)
	}

	if errors.Is(err, context.Canceled) || errors.Is(err, ErrStaleWindow) {
		// Lifecycle calls cancel accepted work before joining production. If that
		// call later aborts, reconciling after removal closes both completion orders.
		s.reconcileFinishedSession(job.session)
	}

	if err != nil && !errors.Is(err, context.Canceled) {
		s.failed.Add(1)
		s.recordProductionError(err)
	} else if err == nil {
		s.completed.Add(1)
		s.statusMu.Lock()
		s.lastCompleted = time.Now()
		s.statusMu.Unlock()
	}
}

// releaseProduction drops the running job. A terminal result stays in receiver
// memory as an idempotency record until progress moves past its window, and
// releases the payloads remembered for a relaunch, since nothing produces that
// window again. A lifecycle cancellation remains pending so an aborted update
// can resume it.
func (m *managedCollatorSession) releaseProduction(id WindowID, resultErr error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.productions, id)
	terminal := resultErr == nil || !errors.Is(resultErr, context.Canceled)
	if terminal {
		if window, exists := m.authorizations[id]; exists {
			if resultErr == nil {
				window.State = delegatedAuthorizationCompleted
			} else {
				window.State = delegatedAuthorizationCancelled
			}
			m.authorizations[id] = window
		}
		delete(m.selfWindows, id)
		m.forgetEmitted(id)
	}
}

func (s *Service) produceWindowWithRetry(job *productionJob) error {
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	retries := 0
	wait := productionInputWait{start: time.Now()}
	for {
		err := s.runProduction(job)
		if errors.Is(err, ErrAcquisitionNotReady) {
			wait.observe(err)
		}
		if !retryableProductionError(err) {
			s.logProductionInputWait(job, wait, err)

			return err
		}
		if s.opts.Observer != nil {
			job.session.mu.Lock()
			chain := metricChain(job.session.record.Session.Shard.IsMasterchain())
			job.session.mu.Unlock()
			s.opts.Observer.ObserveCollationRetry(chain, productionRetryReason(err))
		}

		s.recordProductionError(err)
		delay := productionRetryDelay(retries)
		retries++
		if delay == 0 {
			if err = job.ctx.Err(); err != nil {
				return err
			}

			continue
		}

		s.retrying.Add(1)
		if timer == nil {
			timer = time.NewTimer(delay)
		} else {
			timer.Reset(delay)
		}
		select {
		case <-job.ctx.Done():
			s.retrying.Add(-1)

			return job.ctx.Err()
		case <-timer.C:
			s.retrying.Add(-1)
		}
	}
}

// productionInputWait accumulates one leader window's wait for local inputs.
// The per-attempt failure is not an event worth a line — the same window
// produces a burst of identical ones — so the window reports what it waited for
// once, when it stops waiting.
type productionInputWait struct {
	start    time.Time
	attempts int
	first    error
}

func (w *productionInputWait) observe(err error) {
	w.attempts++
	if w.first == nil {
		w.first = err
	}
}

// logProductionInputWait emits that one line. Its message is deliberately
// distinct from "block collation failed" so a search for genuine build failures
// does not have to filter this out — which is exactly what the previous shared
// message forced, and what made a 0.18% real failure rate read as 39%.
func (s *Service) logProductionInputWait(job *productionJob, wait productionInputWait, err error) {
	if wait.attempts == 0 {
		return
	}
	event := s.log.Debug()
	if event == nil {
		return
	}

	event.
		Hex("session_id", job.window.ID.SessionID[:]).
		Uint32("window_start", job.window.ID.StartSlot).
		Uint32("leader", job.window.Leader).
		Int("attempts", wait.attempts).
		Dur("waited", time.Since(wait.start)).
		AnErr("first_error", wait.first).
		AnErr("outcome", err).
		Msg("collation window waited for inputs")
}

func productionRetryDelay(retries int) time.Duration {
	if retries == 0 {
		return 0
	}
	delay := productionRetryInitialDelay << min(retries-1, 2)
	if delay > productionRetryMaxDelay {
		return productionRetryMaxDelay
	}

	return delay
}

func (s *Service) recordProductionError(err error) {
	s.statusMu.Lock()
	s.lastError = err.Error()
	s.statusMu.Unlock()
}

// reserveSessionWrite joins the service lifetime before an opaque pipeline
// mutation may commit. beginClose changes the service state under the same
// Service.mu before waiting for productions, so it cannot start its wait in
// the gap between Pipeline.UpdateSession and publication of the accepted view.
func (s *Service) reserveSessionWrite(managed *managedCollatorSession) error {
	start := false
	managed.mu.Lock()
	if managed.retiring {
		managed.mu.Unlock()

		return ErrSessionRetired
	}
	if managed.unavailable {
		managed.mu.Unlock()

		return ErrSessionUnavailable
	}
	s.mu.Lock()
	if err := runningStateError(s.state); err != nil {
		s.mu.Unlock()
		managed.mu.Unlock()

		return err
	}
	managed.sessionWriteReserved++
	if !managed.sessionWriteRunning {
		managed.sessionWriteRunning = true
		s.productions.Add(1)
		start = true
	}
	s.mu.Unlock()
	managed.mu.Unlock()

	if start {
		go s.runSessionWrites(managed)
	}

	return nil
}

// releaseSessionWriteReservation closes a pipeline attempt which did not
// commit or whose accepted view was already durable. The joined worker remains
// responsible for deciding when no reservation or pending revision remains.
func (s *Service) releaseSessionWriteReservation(managed *managedCollatorSession) {
	managed.mu.Lock()
	if managed.sessionWriteReserved == 0 {
		managed.mu.Unlock()
		panic("collator runtime: release of unreserved session write")
	}
	managed.sessionWriteReserved--
	managed.mu.Unlock()
	managed.wakeSessionWrite()
}

// publishSessionWrite records the view the opaque pipeline has accepted and
// transfers its pre-commit reservation to one pending durable revision.
// Callers still hold the production barrier, so production cannot observe the
// revision between the pipeline commit and this publication.
func (s *Service) publishSessionWrite(
	managed *managedCollatorSession,
	record SessionRecord,
	progressReady bool,
	absorbedDeferred *SessionUpdate,
) {
	managed.mu.Lock()
	if managed.sessionWriteReserved == 0 {
		managed.mu.Unlock()
		panic("collator runtime: publish of unreserved session write")
	}
	// Only the exact refresh folded into this successful pipeline mutation may
	// be removed. Pointer identity makes a later coalesced refresh impossible to
	// erase if the control-lock invariant is ever relaxed.
	if absorbedDeferred != nil && managed.deferredUpdate == absorbedDeferred {
		managed.deferredUpdate = nil
	}
	managed.record = cloneSessionRecord(record)
	managed.sessionWriteRevision++
	managed.sessionWritePending = true
	managed.progressReadyAfterWrite = progressReady
	managed.progressReady = false
	managed.updating = false
	managed.sessionWriteReserved--
	managed.mu.Unlock()
	managed.wakeSessionWrite()
}

func (m *managedCollatorSession) wakeSessionWrite() {
	select {
	case m.sessionWriteWake <- struct{}{}:
	default:
	}
}

// runSessionWrites coalesces accepted revisions and persists only the newest
// one after any in-flight write completes. sessionWriteMu linearizes each
// synchronous store admission with RetireSession's DeleteSession admission;
// the callback may complete later, but FIFO ordering then guarantees delete
// remains the last durable operation for that generation.
func (s *Service) runSessionWrites(managed *managedCollatorSession) {
	defer s.productions.Done()
	retryDelay := sessionWriteRetryInitialDelay

	for {
		select {
		case <-managed.sessionWriteWake:
		default:
		}

		managed.sessionWriteMu.Lock()

		managed.mu.Lock()
		if managed.unavailable {
			managed.sessionWriteRunning = false
			managed.mu.Unlock()
			managed.sessionWriteMu.Unlock()

			return
		}
		if managed.retiring {
			managed.mu.Unlock()
			managed.sessionWriteMu.Unlock()
			<-managed.sessionWriteWake

			continue
		}
		if !managed.sessionWritePending {
			if managed.sessionWriteReserved == 0 {
				managed.sessionWriteRunning = false
				managed.mu.Unlock()
				managed.sessionWriteMu.Unlock()

				return
			}
			managed.mu.Unlock()
			managed.sessionWriteMu.Unlock()
			<-managed.sessionWriteWake

			continue
		}
		revision := managed.sessionWriteRevision
		record := cloneSessionRecord(managed.record)
		managed.mu.Unlock()

		result := make(chan error, 1)
		// Once the pipeline has accepted a revision, service shutdown drains its
		// WAL independently of the caller and run contexts. Close joins this
		// worker and may time out, but it cannot silently discard the revision.
		s.opts.Storage.SaveSession(context.WithoutCancel(s.runCtx), record, func(err error) { result <- err })
		managed.mu.Lock()
		managed.sessionWriteAdmitted = revision
		if managed.sessionAdmissionWake != nil {
			close(managed.sessionAdmissionWake)
			managed.sessionAdmissionWake = nil
		}
		managed.mu.Unlock()
		managed.sessionWriteMu.Unlock()
		err := <-result

		managed.mu.Lock()
		latest := revision == managed.sessionWriteRevision
		if err == nil && latest && !managed.retiring && !managed.unavailable {
			managed.sessionWritePending = false
			managed.progressReady = managed.progressReadyAfterWrite
			managed.progressReadyAfterWrite = false
			reserved := managed.sessionWriteReserved != 0
			if !reserved {
				managed.sessionWriteRunning = false
			}
			managed.mu.Unlock()
			s.reconcileFinishedSession(managed)
			if reserved {
				continue
			}

			return
		}
		if managed.unavailable {
			managed.sessionWriteRunning = false
			managed.mu.Unlock()

			return
		}
		managed.mu.Unlock()

		if err == nil || !latest {
			retryDelay = sessionWriteRetryInitialDelay

			continue
		}
		s.recordSessionWriteError(managed, err)

		timer := time.NewTimer(retryDelay)
		select {
		case <-managed.sessionWriteWake:
			timer.Stop()
			retryDelay = sessionWriteRetryInitialDelay
		case <-timer.C:
			retryDelay = min(retryDelay*2, sessionWriteRetryMaxDelay)
		}
	}
}

func (s *Service) recordSessionWriteError(managed *managedCollatorSession, err error) {
	managed.mu.Lock()
	id := managed.record.Session.ID
	managed.mu.Unlock()

	s.statusMu.Lock()
	s.lastError = fmt.Sprintf("collator runtime: persist accepted session %x: %v", id, err)
	s.statusMu.Unlock()
	s.log.Warn().
		Err(err).
		Hex("session_id", id[:]).
		Msg("collator session persistence retry failed")
}

func (s *Service) reconcileFinishedSession(managed *managedCollatorSession) {
	s.recordReconcileError(s.reconcileWindows(s.runCtx, managed))
}

func (s *Service) recordReconcileError(err error) bool {
	if err == nil || errors.Is(err, ErrClosed) || errors.Is(err, context.Canceled) {
		return false
	}

	s.statusMu.Lock()
	s.lastError = err.Error()
	s.statusMu.Unlock()

	return true
}

func retryableProductionError(err error) bool {
	return err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, errHardBuildDeadline) &&
		!errors.Is(err, ErrStaleWindow) && !errors.Is(err, errWindowNotResumable) &&
		!errors.Is(err, ErrCandidateConflict) && !errors.Is(err, ErrWindowConflict) &&
		!errors.Is(err, ErrSessionConflict) && !errors.Is(err, ErrInvalidInput) &&
		!errors.Is(err, ErrUnsupported) && !errors.Is(err, ErrSizeLimit) &&
		!errors.Is(err, ErrCollatedRootNotFound) && !errors.Is(err, errCollationMustBeEmpty)
}

// permanentBuildError reports a build failure the same inputs would only repeat.
// It costs the slot it happened in and says nothing about the slots after it.
func permanentBuildError(err error) bool {
	return errors.Is(err, ErrInvalidInput) || errors.Is(err, ErrUnsupported) ||
		errors.Is(err, ErrSizeLimit) || errors.Is(err, ErrCollatedRootNotFound)
}

// windowProducer owns one attempt to produce a leader window. The record and
// active session are immutable snapshots. parent, previous and future belong to
// the producer goroutine; producerSlot and successors are the only state touched
// by the handoff callbacks running on build goroutines.
type windowProducer struct {
	service       *Service
	job           *productionJob
	managed       *managedCollatorSession
	record        SessionRecord
	activeSession ActivatedSession
	chain         MetricChain
	end           uint32

	parent   simplex.ParentID
	previous *CandidateArtifact
	future   *candidateBuildFuture
	// adoptedFirstSlot marks a first-slot build that finished before consensus
	// opened its window. It has already spent the head-start interval doing the
	// work an observed producer would only begin now, so once adopted it is due
	// immediately rather than at an estimated or newly recomputed slot instant.
	adoptedFirstSlot bool
	// lastEmittedAt is when this producer's previous candidate left. An
	// underloaded slot is not shipped sooner than one target rate after it:
	// see underloadedNotBefore.
	lastEmittedAt time.Time

	successors successorSlot
	// nextWindow holds a successor built for the first slot of the window after
	// this one. It is a separate cell from successors on purpose: the slot loop
	// must never adopt it, because it carries the next window's leader and
	// schedule, and it must outlive this producer.
	nextWindow   successorSlot
	producerSlot atomic.Uint32
	// nextWindowLeader is the leader of the window after this one when this
	// collator already holds a delegation for it, and -1 otherwise. The producer
	// refreshes it once per slot; acceptHandoff reads it on a build goroutine,
	// where taking the session lock would stand in front of the predecessor's
	// own commit.
	nextWindowLeader atomic.Int64

	acceptSuccessor func(SuccessorOffer)
	revokeSuccessor func(*successorToken, [32]byte, PipelineHandoffOutcome)
}

func (p *windowProducer) stop() {
	// Cancel both before joining either. The two builds then unwind beside each
	// other rather than one after the other, which matters because this runs
	// with productionMu held and a superseding consensus progress waits only
	// waitProductionBarrier for it.
	parked := p.successors.closeCancelled()
	// A cross-window successor that was never promoted belongs to a window this
	// producer will not open. Promotion empties this cell first, so the common
	// case cancels nothing.
	crossWindow := p.nextWindow.closeCancelled()
	if p.future != nil {
		p.future.cancel()
	}
	if parked != nil {
		<-parked.done
	}
	if crossWindow != nil {
		<-crossWindow.done
	}
	if p.future != nil {
		<-p.future.done
	}
}

// revokeHandoff withdraws a parked successor named by its offer token and the
// predecessor root it was started on. Named rather than blanket: by the time a
// revoke arrives the slot may already hold a successor from a later, valid
// offer — including one with the same deterministic root — and taking that one
// down would turn a recovered retry into a lost slot.
func (p *windowProducer) revokeHandoff(
	token *successorToken,
	root [32]byte,
	outcome PipelineHandoffOutcome,
) {
	if parked := p.nextWindow.takeIf(token, root); parked != nil {
		parked.stop()
		p.service.observePipelineHandoff(p.chain, outcome)
	}
	if parked := p.successors.takeIf(token, root); parked != nil {
		// Joined, not merely cancelled: when this returns the revoked future has
		// finished touching shared acquisition state. revokeOffered keeps the
		// wait off the predecessor's collation goroutine.
		parked.stop()
		p.service.observePipelineHandoff(p.chain, outcome)
	}
}

// acceptHandoff starts the next slot's build as soon as the predecessor has
// installed all state that build may read. It runs on the block-BOC branch of
// the predecessor's collation and, of the producer-owned mutable state, only
// touches the mutex-guarded successor slot.
func (p *windowProducer) acceptHandoff(offer SuccessorOffer) {
	outcome := PipelineHandoffDeclinedBusy
	defer func() {
		p.service.observePipelineHandoff(p.chain, outcome)
	}()

	if p.record.Session.Shard.IsMasterchain() {
		outcome = PipelineHandoffDeclinedMasterchain

		return
	}
	next := offer.predecessorSlot + 1
	if next <= p.producerSlot.Load() {
		outcome = PipelineHandoffDeclinedBusy

		return
	}
	if next > p.end {
		outcome = PipelineHandoffDeclinedWindowEnd

		return
	}
	if p.job.ctx.Err() != nil {
		outcome = PipelineHandoffDeclinedWindowEnd

		return
	}
	if next == p.end {
		outcome = p.offerNextWindow(offer)

		return
	}
	lead := time.Until(buildStartTime(p.record, next))
	if lead >= maxPipelinedBuildLead(p.record) {
		outcome = PipelineHandoffDeclinedLead

		return
	}
	// The only empty-policy evaluation the next slot gets, and it is taken
	// from the state the predecessor produced rather than resolved again —
	// resolving would mean taking the session lock in front of the commit that
	// is about to need it. Safe in one direction only, and it is the direction
	// that holds: the shard predicate is LastMCFinalizedSeqno+8 < nextSeqno
	// (simplex/produce_policy.go), the watermark only ever grows and nextSeqno
	// is fixed by this predecessor, so the predicate goes from "empty" to
	// "collate" and never back. A verdict of "collate" taken early still reads
	// "collate" at the slot, while an early "empty" only forfeits the head
	// start: the loop reaches the slot and runs the full check on schedule.
	if p.managed.shouldGenerateEmpty(false, offer.Policy) {
		outcome = PipelineHandoffDeclinedEmpty

		return
	}

	// The underloaded floor is one rate past the instant the predecessor stopped
	// gathering externals, so this slot gathers a rate's worth of its own. That
	// instant is where the predecessor's wait ended, or its handoff when it
	// shipped before reaching it. On schedule it is the predecessor's slot
	// boundary and the floor is this slot's own, which changes nothing; in a
	// window behind its schedule the slots gather one rate apart. Taken from the
	// handoff instead, the floor would carry the predecessor's tail, and each
	// underloaded slot of a window on schedule would start its wait later than the
	// last until the soft deadline turned one empty. It is never past the loop's
	// floor, one rate past the predecessor's emission.
	//
	// underloadedNotBefore is not read. Every emission it can report is of the
	// slot before the predecessor, and the producer goroutine writes it while
	// this runs.
	gathered := offer.externalWaitEnd
	if offer.handoffAt.Before(gathered) {
		gathered = offer.handoffAt
	}
	notBefore := gathered.Add(p.record.Update.TargetRate)
	pending := offer
	request := slotBuildRequest(
		p.activeSession,
		p.record,
		p.job.window,
		next,
		simplex.ParentID{},
		nil,
		p.transactionCap(next),
		notBefore,
	)
	request.PreviousPending = &pending
	request.excludeExternals = offer.Exclude
	request.onSuccessor = p.acceptSuccessor
	request.revokeSuccessor = p.revokeSuccessor
	started := p.service.startBuildFuture(
		p.job.ctx,
		request,
		hardBuildDeadline(p.record, next),
	)
	if !p.successors.install(started, [32]byte(offer.ID.RootHash), offer.token, nil) {
		// The slot is closed or already holds a successor; this one was never
		// anybody's and is cancelled where it was started. This runs on the
		// predecessor's block-BOC branch, which its own collation joins before
		// returning a candidate, so a wait here would hold up the block that
		// made the offer.
		started.abandon()

		return
	}
	outcome = PipelineHandoffStarted
	if offer.adopt != nil {
		offer.adopt()
	}
	if p.service.opts.Observer != nil {
		// Both series, and both for the same reason: every slot must report its
		// build-start lateness exactly once, or the series stops describing the
		// producer and starts describing which slots happened to be pipelined.
		// A build begun at or before its schedule is not late, which the
		// observer's clamp already says; build_lead is where the head start
		// itself is readable.
		p.service.opts.Observer.ObserveScheduleLateness(
			p.chain,
			ScheduleEventBuildStart,
			time.Since(buildStartTime(p.record, next)),
		)
		p.service.opts.Observer.ObserveScheduleLateness(p.chain, ScheduleEventBuildLead, lead)
	}
}

// refreshNextWindowLeader publishes, for the build goroutines, whether this
// collator may already produce the window after this one. It runs on the
// producer goroutine so that acceptHandoff never has to take the session lock,
// which the predecessor's own commit is queued behind.
func (p *windowProducer) refreshNextWindowLeader() {
	leader, authorized := p.managed.delegatedWindowLeader(WindowID{
		SessionID: p.job.window.ID.SessionID,
		StartSlot: p.end,
	})
	if !authorized {
		p.nextWindowLeader.Store(-1)

		return
	}
	p.nextWindowLeader.Store(int64(leader))
}

// offerNextWindow starts the first slot of the window after this one from the
// block this producer is finishing, and parks it where the next window's
// producer collects it.
//
// It is the same bet SpeculateWindow places, made from the other side. That
// one bets on a candidate this node validated; this one bets on a candidate this
// node is building, which makes the predecessor a pipelined one — carried by
// value in the offer, needing no lineage walk and no seeding. What both have in
// common is the part that matters: the build installs nothing, and the producer
// for that window adopts it only if consensus really opened on the block it was
// built from.
//
// It runs only when this collator already holds a delegation for that window.
// A validator collating for itself never leads two windows in a row — the leader
// of window w is w mod len(validators) — so this is delegation's case alone: one
// standalone collator serving several validators of the same group, where
// consecutive windows are ordinary. That authorization is committed during the
// window before its own, so by the time this producer reaches its last slot it
// is already in receiver memory.
func (p *windowProducer) offerNextWindow(offer SuccessorOffer) PipelineHandoffOutcome {
	leader := p.nextWindowLeader.Load()
	if leader < 0 {
		return PipelineHandoffDeclinedWindowEnd
	}
	targetRate := p.record.Update.TargetRate
	if targetRate <= 0 {
		return PipelineHandoffDeclinedWindowEnd
	}
	// The same verdict acceptHandoff takes for an in-window slot, and safe for
	// the same reason: the shard predicate only ever goes from "empty" to
	// "collate" as the finalized watermark grows, and nextSeqno is fixed by this
	// predecessor.
	if p.managed.shouldGenerateEmpty(false, offer.Policy) {
		return PipelineHandoffDeclinedEmpty
	}

	// The window this build is for has not been observed, so its schedule is an
	// extrapolation of this one: the same linear rule every slot instant uses,
	// carried one window further. It reaches the deadlines only — Update stays
	// the session's own, because the acquisition binds the build to the session
	// it is really in.
	predicted := p.record
	predicted.Update.CurrentWindowStart = p.end
	predicted.Update.CurrentWindowStartAt = slotStartTime(p.record, p.end)

	pending := offer
	request := BuildRequest{
		Session:         p.activeSession,
		Update:          p.record.Update,
		Slot:            p.end,
		Leader:          uint32(leader),
		PreviousPending: &pending,
		crossWindowBet:  true,
		// The first slot of the next window; see firstSlotTransactions.
		MaxTransactions: firstSlotTransactions,
	}
	// Never idle on the estimated window opening: this bet starts from the
	// predecessor's handoff and consumes what is already pooled. Its admission
	// boundaries still stop at the predicted slot start, exactly like an
	// ordinary shard build; only candidate completion may run one rate beyond it.
	now := time.Now()
	request.ExternalWaitUntil = now
	request.ExternalProcessUntil = predicted.Update.CurrentWindowStartAt
	request.CollationSoftDeadline = predicted.Update.CurrentWindowStartAt
	request.CandidateAwaitDeadline = predicted.Update.CurrentWindowStartAt.Add(targetRate)
	// The pace is measured from the instant this build really begins rather than
	// from the slot it is for. The clamp exists so a build started ahead of
	// schedule reports what an on-time build would have; here there is no
	// on-time reading to report, and the span this build actually spends is the
	// honest sample for the overload history it writes into the block.
	request.PaceStartedAt = now

	// The offer this build makes in turn has nowhere to go yet either: the
	// producer that would start the second slot of the next window does not
	// exist. It waits with the bet and is collected in the same motion.
	handoff := &speculativeHandoff{}
	request.onSuccessor = handoff.park
	request.revokeSuccessor = handoff.withdraw

	// The session's context, not the window's: this build has to outlive the
	// producer that started it. Its deadline is the one the slot it is for would
	// have had, so a producer that adopts it does not inherit a build already
	// running out of time.
	started := p.service.startBuildFuture(
		p.service.runCtx,
		request,
		hardBuildDeadline(predicted, p.end),
	)
	if !p.nextWindow.install(started, [32]byte(offer.ID.RootHash), offer.token, handoff) {
		started.abandon()

		return PipelineHandoffDeclinedBusy
	}
	if offer.adopt != nil {
		offer.adopt()
	}

	return PipelineHandoffStarted
}

// promoteNextWindowBet hands the cross-window successor to the session, where
// the next window's producer finds it by the same rule it finds a speculative
// first slot: the window it is for, and the base consensus really selected.
//
// It runs after the last slot committed, which is the first instant the
// predecessor has a candidate id at all — that id is what the adoption is keyed
// on. Before it the build has no name consensus could match.
func (p *windowProducer) promoteNextWindowBet() {
	parked, root, handoff := p.nextWindow.take()
	if parked == nil {
		return
	}
	// The same question runSlot asks of an in-window offer: is this the block
	// the producer went on to commit? Another attempt moves the root, and a
	// build started on the old one describes a state that never existed.
	if p.previous == nil || len(p.previous.Candidate.Block.RootHash) != 32 ||
		root != [32]byte(p.previous.Candidate.Block.RootHash) {
		parked.abandon()
		p.service.observePipelineHandoff(p.chain, PipelineHandoffAbandonedSuperseded)

		return
	}
	if !p.managed.speculation.install(&speculativeProduction{
		startSlot: p.end,
		base:      p.previous.Candidate.ID,
		future:    parked,
		handoff:   handoff,
		expiry:    slotStartTime(p.record, p.end).Add(3 * p.record.Update.TargetRate),
		report: func(outcome PipelineHandoffOutcome) {
			p.service.observePipelineHandoff(p.chain, outcome)
		},
	}) {
		parked.abandon()
		p.service.observePipelineHandoff(p.chain, PipelineHandoffAbandonedSuperseded)

		return
	}
	p.service.observePipelineHandoff(p.chain, PipelineHandoffSpeculativeStarted)
}

func (s *Service) runProduction(job *productionJob) error {
	managed := job.session
	if err := job.ctx.Err(); err != nil {
		return err
	}

	managed.mu.Lock()
	record := cloneSessionRecord(managed.record)
	managed.mu.Unlock()
	chain := metricChain(record.Session.Shard.IsMasterchain())
	if record.Activation == nil {
		return ErrSessionUnavailable
	}
	activeSession := activatedSession(record.Session, *record.Activation)
	if !productionWindowReady(record.Update) || record.Update.CurrentWindowStart != job.window.ID.StartSlot {
		return ErrStaleWindow
	}

	producer := &windowProducer{
		service:       s,
		job:           job,
		managed:       managed,
		record:        record,
		activeSession: activeSession,
		chain:         chain,
		end:           job.window.ID.StartSlot + record.Session.SlotsPerLeaderWindow,
		parent:        record.Update.CurrentBase,
	}
	// producerSlot is where the loop has got to. A build can be committed at a
	// later slot than the one it was requested for — a soft-timeout carry-over
	// does exactly that — so the slot a handoff names is the slot its build was
	// asked for, not the slot its block will occupy. Offering a successor for a
	// slot the producer has already reached is offering work nobody can adopt.
	producer.producerSlot.Store(job.window.ID.StartSlot)
	producer.nextWindowLeader.Store(-1)
	defer producer.stop()

	if producer.end < job.window.ID.StartSlot {
		return errors.New("collator runtime: leader window overflows slot space")
	}
	// pipeline starts the next slot's build the instant this slot's candidate
	// state is installed, while the rest of persistAndEmit — the scheduled
	// broadcast instant, the marker join and the emission — still runs. Every
	// input a build reads is written by recordCandidateLocked, which the commit
	// has already run; nothing below the commit is readable by a build. The
	// commit itself does not move, and this starts a build, which installs
	// nothing and emits nothing.
	//
	// This is deliberately EARLIER than the reference. C++ advances slot_start at
	// the bottom of its window loop (window-producer.cpp:135), so the sleep that
	// opens its next collation targets the same instant buildStartTime returns
	// here; it issues the next collate_block when the previous candidate is
	// published, and this issues it when the previous candidate is committed. The
	// distance between those two points is the whole change.
	//
	// Masterchain is excluded. Its external source is a snapshot taken when the
	// build opens rather than a following stream, and its phase budgets are
	// measured from now because ExternalWaitUntil is zero for it, so a build
	// started early would admit a different set of messages rather than the same
	// set sooner. The reference draws the same line: it starts masterchain
	// collation at the slot, not before it.
	//
	// acceptHandoff runs on the block-BOC branch of the predecessor's own
	// collation, not on this goroutine, so it touches nothing the producer owns
	// except the slot it parks its result in — which is mutex-guarded for exactly
	// that reason.
	producer.acceptSuccessor = producer.acceptHandoff
	producer.revokeSuccessor = producer.revokeHandoff
	// A first slot begun before this window was observed, collected only when the
	// window opened on the very base it was started on. The empty-block verdict
	// it needed was taken when the bet was placed, from the state that base
	// produced, exactly as a pipelined successor takes it from its predecessor;
	// what the loop below skips for an adopted build is the wait for a schedule
	// that has already passed.
	//
	// Collected here rather than at the top of this function because a
	// speculative build hands over a successor of its own, and the offer it
	// parked can only be started once onHandoff and revokeHandoff exist. That
	// offer is the slot 0 to slot 1 boundary — the one boundary in the window
	// that the pipeline could not cover, because when a speculative build hands
	// over there is no producer yet to hand to.
	if adopted, handoff, taken := producer.managed.speculation.takeMatching(
		job.window.ID.StartSlot,
		producer.parent,
	); taken {
		producer.future = adopted
		producer.adoptedFirstSlot = true
		s.observePipelineHandoff(producer.chain, PipelineHandoffSpeculativeAdopted)
		// Once per window, and the two numbers the bet is judged by: how long it
		// had been running when the window opened, and whether it was already
		// finished — a bet that is still building when the window opens has
		// spent its head start on itself.
		built := false
		select {
		case <-adopted.done:
			built = true
		default:
		}
		s.log.Info().
			Hex("session_id", record.Session.ID[:]).
			Uint32("window_start", job.window.ID.StartSlot).
			Dur("head_start", time.Since(adopted.started)).
			Bool("built_before_window", built).
			Msg("speculative first slot adopted")
		if s.opts.Observer != nil {
			// The head start actually realized: how long the speculative build had
			// been running when the window opened. It is the whole quantity this
			// change exists to produce, and it is reported on the same series a
			// pipelined build reports its lead on.
			s.opts.Observer.ObserveScheduleLateness(
				producer.chain,
				ScheduleEventBuildLead,
				time.Since(adopted.started),
			)
		}
		// Ownership of the parked offer moves to this producer along with the
		// build: from here a withdrawal reaches revokeHandoff, which knows the
		// successor that was really started and the queue node it installed.
		handoff.adopt(producer.acceptSuccessor, producer.revokeSuccessor)
	}
	for slot := job.window.ID.StartSlot; slot < producer.end; {
		err := producer.runSlot(slot)
		if errors.Is(err, errSlotRebuild) {
			s.recordProductionError(err)
			if s.opts.Observer != nil {
				s.opts.Observer.ObserveCollationRetry(producer.chain, productionRetryReason(err))
			}
			if err = waitUntil(job.ctx, time.Now().Add(slotRebuildDelay)); err != nil {
				return err
			}

			continue
		}
		if err != nil {
			return err
		}
		slot++
	}
	// The window is complete and its last block is committed, so the successor
	// started across the boundary can finally be named by the candidate it
	// extends. Promotion happens before the deferred stop, which would otherwise
	// cancel it with everything else this producer owns.
	producer.promoteNextWindowBet()

	return nil
}

func (p *windowProducer) runSlot(slot uint32) error {
	if err := p.job.ctx.Err(); err != nil {
		return err
	}
	p.producerSlot.Store(slot)
	// Refreshed per slot rather than once: the delegation for the next window is
	// committed while this one runs, so a producer that asked only at its start
	// would never see it.
	p.refreshNextWindowLeader()
	// Adopt whatever the previous slot handed over, but only if it was built
	// on the predecessor this producer went on to commit. Another attempt
	// rebuilds that block and moves its root, so a mismatched offer does not
	// describe a stale state — it describes one that never existed.
	if p.future == nil {
		if parked, root, _ := p.successors.take(); parked != nil {
			// Two questions, and both must answer yes. The root is whether
			// the offer describes the predecessor this producer went on to
			// commit — another attempt rebuilds that block and moves its
			// hash, so a mismatched offer does not describe a stale state,
			// it describes one that never existed.
			//
			// Viability is whether the build can still serve at all. A
			// successor that gave the slot back — its acquisition may not
			// seed while the predecessor is still finishing, and says so
			// with ErrAcquisitionNotReady — has already failed by now.
			// Adopting it would make that refusal the slot's error and send
			// the whole window back through produceWindowWithRetry, which
			// re-restores and re-emits every slot already on the wire.
			// Declining costs the head start and nothing else: the loop
			// below starts this slot's build on schedule.
			switch {
			case p.previous == nil || len(p.previous.Candidate.Block.RootHash) != 32 ||
				root != [32]byte(p.previous.Candidate.Block.RootHash):
				parked.abandon()
				p.service.observePipelineHandoff(p.chain, PipelineHandoffAbandonedSuperseded)
			case !parked.viable(time.Now()):
				parked.abandon()
				p.service.observePipelineHandoff(p.chain, PipelineHandoffAbandonedFailed)
			default:
				p.future = parked
				p.service.observePipelineHandoffPickup(p.chain, parked.request)
			}
		}
	}
	stored, err := p.service.opts.Storage.Candidate(p.job.ctx, p.job.window.ID, slot)
	if err == nil {
		if p.future != nil {
			// Unreachable by construction: this branch emits directly and
			// never goes through persistAndEmit, so the hook cannot have
			// fired from a resumed slot, and the markers this reads are
			// written in slot order by this same goroutine. Kept because
			// without it a build started for this slot would hold the
			// acquisition session while the slot is restored instead.
			p.future.stop()
			p.future = nil
		}
		productionStarted := p.service.metricStageStarted()
		remembered, found := p.managed.recallEmitted(p.job.window.ID, slot)
		artifact, artifactErr := p.service.artifactFromRecord(
			p.record.Session,
			p.job.window,
			stored,
			remembered,
			found,
		)
		if artifactErr != nil {
			p.service.observeCandidateProduction(p.chain, CandidateKindRecovered, productionStarted, artifactErr)

			return artifactErr
		}
		if artifact.Candidate.Parent != p.parent {
			p.service.observeCandidateProduction(
				p.chain,
				CandidateKindRecovered,
				productionStarted,
				ErrCandidateConflict,
			)

			return ErrCandidateConflict
		}
		var finalizedAnchor *ton.BlockIDExt
		if p.previous == nil && p.record.Update.HasFinalizedBlock &&
			sameBlockID(artifact.Candidate.Block, p.record.Update.FinalizedBlock) {
			anchor := cloneBlockID(p.record.Update.FinalizedBlock)
			finalizedAnchor = &anchor
		}
		restore := BuildRequest{
			Session:         p.activeSession,
			Update:          p.record.Update,
			Slot:            slot,
			Leader:          p.job.window.Leader,
			Parent:          p.parent,
			Previous:        p.previous,
			FinalizedAnchor: finalizedAnchor,
		}
		stageStarted := p.service.metricStageStarted()
		if err = p.service.opts.Pipeline.RestoreCandidate(p.job.ctx, restore, artifact); err != nil {
			p.service.observeMetricStage(p.chain, CollationStageRestoreCandidate, stageStarted)
			p.service.observeCandidateProduction(p.chain, CandidateKindRecovered, productionStarted, err)

			return fmt.Errorf("collator runtime: restore candidate state: %w", err)
		}
		p.service.observeMetricStage(p.chain, CollationStageRestoreCandidate, stageStarted)
		stageStarted = p.service.metricStageStarted()
		if err = waitUntilCommittedBroadcast(
			p.job.ctx,
			p.job.deliveryCtx,
			p.broadcastAt(slot, artifact.Candidate.Empty),
		); err != nil {
			p.service.observeMetricStage(p.chain, CollationStageWaitBroadcastSlot, stageStarted)
			p.service.observeCandidateProduction(p.chain, CandidateKindRecovered, productionStarted, err)

			return err
		}
		p.service.observeMetricStage(p.chain, CollationStageWaitBroadcastSlot, stageStarted)
		if p.service.opts.Observer != nil {
			p.service.opts.Observer.ObserveScheduleLateness(
				p.chain,
				ScheduleEventBroadcast,
				time.Since(broadcastTime(p.record, slot)),
			)
		}
		stageStarted = p.service.metricStageStarted()
		if err = p.service.opts.Emit(p.job.deliveryCtx, artifact); err != nil {
			p.service.observeMetricStage(p.chain, CollationStageDeliverCandidate, stageStarted)
			p.service.observeCandidateProduction(p.chain, CandidateKindRecovered, productionStarted, err)

			return fmt.Errorf("collator runtime: emit recovered candidate: %w", err)
		}
		p.service.observeMetricStage(p.chain, CollationStageDeliverCandidate, stageStarted)
		p.service.logEmittedCandidate(p.record, artifact, true)
		p.service.observeCandidateProduction(p.chain, CandidateKindRecovered, productionStarted, nil)
		p.parent, p.previous = successorLineage(artifact)
		return nil
	}
	if !errors.Is(err, ErrNotFound) {
		return fmt.Errorf("collator runtime: load candidate: %w", err)
	}

	request := slotBuildRequest(
		p.activeSession,
		p.record,
		p.job.window,
		slot,
		p.parent,
		p.previous,
		p.transactionCap(slot),
		p.underloadedNotBefore(),
	)
	request.onSuccessor = p.acceptSuccessor
	request.revokeSuccessor = p.revokeSuccessor
	// emitEmpty commits this slot as an empty candidate. It deliberately does
	// not touch future: the soft-timeout path keeps its live build for the
	// next slot, and the commit always carries the current slot's request
	// rather than the one the surviving future was started from.
	emitEmpty := func(block ton.BlockIDExt, reason string, nextSeqno uint32) error {
		started := time.Now()
		// An empty slot costs a whole block of transactions, and the reasons
		// behind one need entirely different fixes: a watermark this node has
		// not been told about yet, a build that ran past its slot, a view pick
		// that found nothing to build on, or a failed build. Reported once, with the
		// two policy watermarks, so a measurement says which rule fired
		// instead of leaving them indistinguishable in the block log.
		if event := p.service.log.Info(); event != nil {
			mcFinalized, consensusFinalized := p.managed.emptyPolicyWatermarks()
			event.
				Hex("session_id", p.record.Session.ID[:]).
				Int32("workchain", p.record.Session.Shard.Workchain).
				Int64("shard", p.record.Session.Shard.Shard).
				Uint32("slot", slot).
				Str("reason", reason).
				Uint32("next_seqno", nextSeqno).
				Uint32("mc_finalized", mcFinalized).
				Uint32("consensus_finalized", consensusFinalized).
				Msg("empty candidate selected")
		}
		stageStarted := p.service.metricStageStarted()
		artifact, emptyErr := p.service.signEmptyArtifact(
			p.record.Session,
			p.job.window,
			slot,
			p.parent,
			block,
		)
		p.service.observeMetricStage(p.chain, CollationStageSignCandidate, stageStarted)
		if emptyErr != nil {
			p.service.observeCandidateProduction(p.chain, CandidateKindEmpty, started, emptyErr)

			return emptyErr
		}
		artifact.processedExternals = request.excludeExternals
		p.service.logCollatedCandidate(
			request,
			&artifact.Candidate,
			0,
			0,
			nil,
			time.Since(started),
		)
		if emptyErr = p.service.persistAndEmit(
			p.job.ctx,
			p.job.deliveryCtx,
			p.broadcastAt(slot, true),
			p.managed,
			p.record,
			artifact,
			&CandidateCommit{
				Request:  request,
				Artifact: artifact,
			},
			started,
			CandidateKindEmpty,
		); emptyErr != nil {
			return emptyErr
		}
		p.lastEmittedAt = time.Now()
		p.parent, p.previous = successorLineage(artifact)

		return nil
	}
	if p.future == nil {
		if err = waitUntil(p.job.ctx, earliestBuildStart(p.record, slot)); err != nil {
			return err
		}
		// The first shard slot cannot be scheduled one target rate before a
		// window whose start time is only established after resolving its base.
		// C++ starts it immediately too. Counting that inherent deficit makes
		// build_start p95 converge on TargetRate instead of showing carry-over
		// from the preceding slot, which is the actionable lateness here.
		if p.service.opts.Observer != nil &&
			(p.record.Session.Shard.IsMasterchain() || slot != p.job.window.ID.StartSlot) {
			p.service.opts.Observer.ObserveScheduleLateness(
				p.chain,
				ScheduleEventBuildStart,
				time.Since(buildStartTime(p.record, slot)),
			)
		}
		if p.parent.Exists {
			stageStarted := p.service.metricStageStarted()
			state, stateErr := p.service.opts.Pipeline.ResolveCandidateState(p.job.ctx, request)
			p.service.observeMetricStage(p.chain, CollationStageResolveCandidateState, stageStarted)
			if stateErr != nil {
				return fmt.Errorf("collator runtime: resolve candidate state for slot %d: %w", slot, stateErr)
			}
			masterchain := p.record.Session.Shard.IsMasterchain()
			if p.managed.shouldGenerateEmpty(masterchain, state) && time.Now().Before(buildStartTime(p.record, slot)) {
				// An early "empty" is not a verdict, it is a forfeit: the shard
				// predicate only ever goes from "empty" to "collate" as the
				// finalized watermark grows (simplex/produce_policy.go), so the
				// same question asked at the schedule may well say "collate".
				// The handoff path declines in this case and leaves the slot to
				// the loop for exactly this reason; the loop waits for the
				// schedule and asks again.
				if err = waitUntil(p.job.ctx, buildStartTime(p.record, slot)); err != nil {
					return err
				}
				stageStarted = p.service.metricStageStarted()
				state, stateErr = p.service.opts.Pipeline.ResolveCandidateState(p.job.ctx, request)
				p.service.observeMetricStage(p.chain, CollationStageResolveCandidateState, stageStarted)
				if stateErr != nil {
					return fmt.Errorf("collator runtime: resolve candidate state for slot %d: %w", slot, stateErr)
				}
			}
			if p.managed.shouldGenerateEmpty(masterchain, state) {
				if err = emitEmpty(state.Block, emptyReasonProducePolicy, state.NextSeqno); err != nil {
					return err
				}
				return nil
			}
		}
		p.future = p.service.startBuildFuture(p.job.ctx, request, hardBuildDeadline(p.record, slot))
	}

	result, softTimeout, waitErr := awaitBuildUntil(p.job.ctx, p.future, request.CandidateAwaitDeadline)
	if waitErr != nil {
		return waitErr
	}
	if softTimeout {
		if !p.managed.allowEmptyOnGenerationFailure(p.record.Update.NoEmptyBlocksOnErrTimeout) {
			if p.service.opts.Observer != nil {
				// Distinct from an ordinary wait: this producer is not slow, it
				// is forbidden to emit the empty block that would end the wait
				// because the session has not finalized for
				// NoEmptyBlocksOnErrTimeout. Reported as the same action, the
				// two are indistinguishable — and in the field this one was the
				// reason both Go nodes stayed silent in their own windows.
				p.service.opts.Observer.ObserveCollationDeadline(
					p.chain,
					CollationDeadlineSoft,
					DeadlineActionWaitNoEmpty,
				)
			}
			result, waitErr = awaitBuild(p.job.ctx, p.future)
			if waitErr != nil {
				return waitErr
			}
			softTimeout = false
		}
	}
	if softTimeout {
		decision, decisionErr := p.service.opts.Pipeline.SoftTimeout(p.job.ctx, SoftTimeoutRequest{
			Active:  p.future.request,
			Current: request,
		})
		if decisionErr != nil {
			if p.service.opts.Observer != nil {
				p.service.opts.Observer.ObserveCollationDeadline(
					p.chain,
					CollationDeadlineSoft,
					DeadlineActionAbort,
				)
			}

			return fmt.Errorf("collator runtime: decide soft timeout for slot %d: %w", slot, decisionErr)
		}
		switch decision.Action {
		case SoftTimeoutWait:
			if p.service.opts.Observer != nil {
				p.service.opts.Observer.ObserveCollationDeadline(
					p.chain,
					CollationDeadlineSoft,
					DeadlineActionWait,
				)
			}
			result, waitErr = awaitBuild(p.job.ctx, p.future)
			if waitErr != nil {
				return waitErr
			}
		case SoftTimeoutEmitEmpty:
			if p.service.opts.Observer != nil {
				p.service.opts.Observer.ObserveCollationDeadline(
					p.chain,
					CollationDeadlineSoft,
					DeadlineActionEmitEmpty,
				)
			}
			if err = emitEmpty(decision.Block, emptyReasonSoftTimeout, 0); err != nil {
				return err
			}
			return nil
		default:
			if p.service.opts.Observer != nil {
				p.service.opts.Observer.ObserveCollationDeadline(
					p.chain,
					CollationDeadlineSoft,
					DeadlineActionAbort,
				)
			}

			return fmt.Errorf("%w: pipeline returned an invalid soft-timeout action", ErrCandidateConflict)
		}
	}
	finishedFuture := p.future
	p.future.stop()
	p.future = nil
	if result.err != nil {
		bet := finishedFuture.request.speculative != nil || finishedFuture.request.crossWindowBet
		if bet && errors.Is(result.err, ErrSessionConflict) {
			// The window can advance acquisition before an adopted speculation
			// enters it. Its old update then conflicts, but the current window
			// remains valid. Retry ordinary production with its current inputs.
			return fmt.Errorf("%w: adopted speculative build used an outdated session update", ErrAcquisitionNotReady)
		}
		mustBeEmpty := errors.Is(result.err, errCollationMustBeEmpty)
		buildFailed := permanentBuildError(result.err)
		// The first block of a session has no predecessor an empty candidate
		// could carry, and a session that has not finalized for too long may not
		// grow its chain with empty candidates. A bet ran on a predicted time and
		// an older masterchain view, so its failure says nothing about a build from
		// the current inputs, and the slot gets one before it is given up.
		if p.parent.Exists && (mustBeEmpty || buildFailed && !bet &&
			p.managed.allowEmptyOnGenerationFailure(p.record.Update.NoEmptyBlocksOnErrTimeout)) {
			reason := emptyReasonNoMasterView
			if !mustBeEmpty {
				p.service.recordProductionError(fmt.Errorf("collator runtime: build slot %d: %w", slot, result.err))
				reason = emptyReasonBuildFailed
			}
			// ResolveCandidateState answers out of the session's own candidate
			// map and reads no masterchain view, so it still resolves the
			// predecessor the empty candidate has to carry even though the view
			// pick could not find a view to build on.
			state, stateErr := p.service.opts.Pipeline.ResolveCandidateState(p.job.ctx, request)
			if stateErr != nil {
				return fmt.Errorf("collator runtime: resolve candidate state for slot %d: %w", slot, stateErr)
			}

			return emitEmpty(state.Block, reason, state.NextSeqno)
		}
		if buildFailed {
			return fmt.Errorf("%w: slot %d: %w", errSlotRebuild, slot, result.err)
		}
		if errors.Is(result.err, context.DeadlineExceeded) && !time.Now().Before(finishedFuture.hardDeadline) {
			if p.service.opts.Observer != nil {
				p.service.opts.Observer.ObserveCollationDeadline(
					p.chain,
					CollationDeadlineHard,
					DeadlineActionAbort,
				)
			}
			return fmt.Errorf(
				"%w for slot %d: %v",
				errHardBuildDeadline,
				finishedFuture.request.Slot,
				result.err,
			)
		}
		return fmt.Errorf("collator runtime: build slot %d: %w", slot, result.err)
	}
	// Pipeline is public and may retain the pointer it returns. Take ownership
	// before signing so later extension-side mutation cannot change the bytes
	// being persisted or the metadata consumed by CommitCandidate.
	// The future may have started before the latest feedback (or in an earlier
	// slot). Feedback must describe the budget actually used to build it.
	request.MaxTransactions = finishedFuture.request.MaxTransactions
	request.PaceBudget = finishedFuture.request.PaceBudget
	request.PaceFinishReserve = finishedFuture.request.PaceFinishReserve
	request.paceOwner = finishedFuture.request.paceOwner
	request.paceRevision = finishedFuture.request.paceRevision
	request.paceTargetRate = finishedFuture.request.paceTargetRate
	request.paceArtificial = finishedFuture.request.paceArtificial
	built := p.service.ownBuiltCandidate(result.candidate)
	if request.paceOwner != nil {
		request.paceOwner.noteBuilt(
			paceBudget{duration: request.PaceBudget, finishReserve: request.PaceFinishReserve, revision: request.paceRevision},
			built.Stats.PaceElapsed,
			built.Stats.PaceTail,
			built.Stats.PaceLimited,
			request.paceArtificial,
		)
	}
	stageStarted := p.service.metricStageStarted()
	artifact, err := p.service.signArtifact(
		p.record.Session,
		p.job.window,
		slot,
		p.parent,
		built,
	)
	p.service.observeMetricStage(p.chain, CollationStageSignCandidate, stageStarted)
	if err != nil {
		p.service.observeCandidateProduction(p.chain, CandidateKindBlock, finishedFuture.started, err)

		return err
	}
	p.service.logCollatedCandidate(
		request,
		&artifact.Candidate,
		len(built.BlockBOC),
		len(built.CollatedData),
		&built.Stats,
		result.elapsed,
	)
	if err = p.service.persistAndEmit(
		p.job.ctx,
		p.job.deliveryCtx,
		p.broadcastAt(slot, false),
		p.managed,
		p.record,
		artifact,
		&CandidateCommit{
			// A future can survive an emitted empty slot. Its built state still
			// extends the same block, but the signed candidate belongs to the
			// current slot and parent.
			Request:  request,
			Built:    built,
			Artifact: artifact,
		},
		finishedFuture.started,
		CandidateKindBlock,
	); err != nil {
		return err
	}
	p.lastEmittedAt = time.Now()
	p.parent, p.previous = successorLineage(artifact)

	return nil
}

// broadcastAt is the instant slot's candidate may leave. Zero means now.
//
// A shard candidate that carries a block leaves as soon as it is committed. The
// committee's alarm for the slot is fixed by wall clock — window observed plus
// FirstBlockTimeout plus (slot offset + 1) target rates, simplex/voter.go — and
// every millisecond spent holding a finished block for the schedule is a
// millisecond taken from its validation. Measured on the stand: in one window
// the committee sat idle for 362, 15, 265 and 428 ms between notarizing a block
// and receiving the next one, which was ready the whole time; the 1.07 s that
// cost was most of the slack the window had, and the tail of the window was
// skipped. Simplex accepts a candidate whose parent is not notarized yet and
// holds it (simplex/pool.go, "Parent is not yet notarized, try again later"),
// so sending early is safe.
//
// An empty candidate keeps the schedule. It is emitted because the policy
// forbids a block here — the shard is too far ahead of the masterchain — or
// because nothing arrived, and shipping it early would only spend the next slot
// on the same emptiness sooner. So does the masterchain, whose collation starts
// at the slot and whose reference does the same.
func (p *windowProducer) broadcastAt(slot uint32, empty bool) time.Time {
	if p.adoptedFirstSlot && slot == p.job.window.ID.StartSlot {
		return time.Time{}
	}
	if !empty && !p.record.Session.Shard.IsMasterchain() {
		return time.Time{}
	}

	return broadcastTime(p.record, slot)
}

func (s *Service) startBuildFuture(
	ctx context.Context,
	request BuildRequest,
	hardDeadline time.Time,
) *candidateBuildFuture {
	if !request.Session.Shard.IsMasterchain() && request.Update.TargetRate > 0 {
		request.paceOwner = s.pace(request.Session.Session, request.Update.TargetRate)
		budget := request.paceOwner.budget(request.Update.TargetRate)
		request.PaceBudget = budget.duration
		request.PaceFinishReserve = budget.finishReserve
		request.paceRevision = budget.revision
		request.paceTargetRate = request.Update.TargetRate
		request.paceArtificial = request.MaxTransactions != 0
	}
	buildCtx, cancel := context.WithDeadline(ctx, hardDeadline)
	future := &candidateBuildFuture{
		request:      request,
		hardDeadline: hardDeadline,
		result:       make(chan candidateBuildResult, 1),
		done:         make(chan struct{}),
		cancel:       cancel,
	}
	// C++ starts Collator::perf_timer_ when the actor is constructed, before
	// its first scheduler turn. Start here for the same wall-clock boundary:
	// acquisition, collation and candidate serialization are included, while
	// empty-block policy, signing, persistence and broadcast stay outside.
	started := time.Now()
	future.started = started
	chain := metricChain(request.Session.Shard.IsMasterchain())
	// A bet is not a collation of a slot this node owes anyone, and whether it
	// works out says nothing about the collator's health. Kept off these series
	// entirely — inflight, result and duration — because a bet that fails would
	// otherwise read as a failed collation on the error panel, and a bet running
	// through the rotation gap would read as a collation in flight while this
	// node is not even in the leader order. The bet is accounted for in full on
	// gton_collator_pipeline_handoffs_total; see PipelineHandoffSpeculativeFailed.
	//
	// Both bets this package places qualify: the observer's guess at a base, and
	// the producer's cross-window first slot. The second one is dropped by an
	// ordinary window opening elsewhere, which is not a failure and must not be
	// logged or counted as one.
	bet := request.speculative != nil || request.crossWindowBet
	if s.opts.Observer != nil && !bet {
		s.opts.Observer.AddCollationBuildInflight(chain, 1)
	}
	go func() {
		defer close(future.done)
		var candidate *Candidate
		var err error
		if request.paceOwner != nil && !request.paceArtificial {
			waiting := time.Now()
			err = request.paceOwner.waitForCapacity(buildCtx, request.paceTargetRate)
			if waited := time.Since(waiting); waited >= request.paceTargetRate {
				s.log.Info().Hex("session_id", request.Session.ID[:]).
					Uint32("slot", request.Slot).Dur("elapsed", waited).
					Err(err).Msg("collation pace capacity wait")
			}
		}
		if err == nil {
			candidate, err = s.opts.Pipeline.BuildCandidate(buildCtx, request)
		}
		elapsed := time.Since(started)
		if s.opts.Observer != nil && !bet {
			s.opts.Observer.AddCollationBuildInflight(chain, -1)
			s.opts.Observer.ObserveCollationBuild(CollationBuildObservation{
				Chain:    chain,
				Result:   collationResult(err),
				Duration: elapsed,
			})
		}
		// Said once, at info, under its own message: a failed bet is not a failed
		// collation, so it must not answer a search for one, and it must not be
		// silent either — every bet dying at acquisition is exactly how a
		// speculation that stopped ever being adopted stayed invisible.
		if bet && err != nil {
			if event := s.log.Info(); event != nil {
				event.
					Hex("session_id", request.Session.ID[:]).
					Uint32("slot", request.Slot).
					Dur("elapsed", elapsed).
					Err(err).
					Msg("speculative build discarded")
			}
		}
		// A build that stopped because a local input has not arrived is not a
		// failure and is deliberately silent here. The window producer retries it
		// on a 0/5/10/20/20 ms schedule, so one waiting window used to emit
		// around twenty-one of these lines in well under a second — measured on
		// the test network as 27,027 of 27,103 "block collation failed" lines in
		// five hours, which made the collator read as failing 39% of its builds.
		// The wait is reported once per window by logProductionInputWait, and
		// counted honestly by gton_collator_retries_total{reason="not_ready"}.
		// A cancelled build is this node's own decision, never a failure of the
		// collator: the producer abandons a pipelined successor whose
		// predecessor moved, drops the build it holds when a slot is restored
		// from storage, and cancels everything in flight when the window ends
		// or the session retires. Reported at info under its own message so a
		// search for genuine build failures does not answer with them — on the
		// test network these were the only two WARN lines in a ten-minute
		// window and both were ordinary handoffs.
		if !bet && err != nil && errors.Is(err, context.Canceled) {
			if event := s.log.Info(); event != nil {
				event.
					Hex("session_id", request.Session.ID[:]).
					Uint32("slot", request.Slot).
					Dur("elapsed", elapsed).
					Msg("block collation canceled")
			}
		}
		if !bet && err != nil && !errors.Is(err, ErrAcquisitionNotReady) &&
			!errors.Is(err, context.Canceled) {
			if event := s.log.Warn(); event != nil {
				event.
					Hex("session_id", request.Session.ID[:]).
					Int32("workchain", request.Session.Shard.Workchain).
					Int64("shard", request.Session.Shard.Shard).
					Uint32("slot", request.Slot).
					Uint32("leader", request.Leader).
					Uint32("window_start", request.Update.CurrentWindowStart).
					Uint32("window_end", request.Update.CurrentWindowStart+request.Session.SlotsPerLeaderWindow).
					Dur("elapsed", elapsed).
					Err(err).
					Msg("block collation failed")
			}
		}
		future.result <- candidateBuildResult{candidate: candidate, elapsed: elapsed, err: err}
	}()
	return future
}

func (s *Service) logCollatedCandidate(
	request BuildRequest,
	candidate *simplex.Candidate,
	blockBytes int,
	collatedBytes int,
	stats *Stats,
	elapsed time.Duration,
) {
	event := s.log.Info()
	if event == nil && s.opts.Observer == nil {
		return
	}

	var values Stats
	if stats != nil {
		values = *stats
	}
	if s.opts.Observer != nil {
		kind := CandidateKindBlock
		if candidate.Empty {
			kind = CandidateKindEmpty
		}
		s.opts.Observer.ObserveCollationCandidate(CandidateObservation{
			Chain:             metricChain(request.Session.Shard.IsMasterchain()),
			Origin:            CandidateOriginCollation,
			Kind:              kind,
			Shard:             shardMetricLabel(request.Session.Shard),
			BlockBytes:        blockBytes,
			CollatedBytes:     collatedBytes,
			Shape:             values.CollationShape(),
			Stats:             values,
			PaceBudget:        request.PaceBudget,
			PaceFinishReserve: request.PaceFinishReserve,
		})
	}

	if event == nil {
		return
	}

	event.
		Hex("session_id", request.Session.ID[:]).
		Int32("workchain", request.Session.Shard.Workchain).
		Int64("shard", request.Session.Shard.Shard).
		Uint32("slot", request.Slot).
		Uint32("leader", request.Leader).
		Uint32("window_start", request.Update.CurrentWindowStart).
		Uint32("window_end", request.Update.CurrentWindowStart+request.Session.SlotsPerLeaderWindow).
		Bool("is_empty", candidate.Empty).
		Uint32("block_seqno", candidate.Block.SeqNo).
		Hex("candidate_hash", candidate.ID.Hash[:]).
		Hex("block_root_hash", candidate.Block.RootHash).
		Hex("block_file_hash", candidate.Block.FileHash).
		Int("block_bytes", blockBytes).
		Int("collated_bytes", collatedBytes).
		Uint32("transactions", values.Transactions).
		Uint32("tx_cap", request.MaxTransactions).
		Dur("pace_budget", request.PaceBudget).
		Dur("pace_finish_reserve", request.PaceFinishReserve).
		Dur("pace_elapsed", values.PaceElapsed).
		Dur("pace_tail", values.PaceTail).
		Bool("pace_limited", values.PaceLimited).
		Bool("pace_artificial", request.paceArtificial).
		Uint64("pace_revision", request.paceRevision).
		Uint32("external_messages", values.ExternalIncluded).
		Uint32("internal_messages", values.InternalsImported).
		Uint64("gas_used", values.GasUsed).
		Uint64("out_queue_size", values.OutQueueSize).
		Uint8("load_class", uint8(values.Load)).
		Dur("elapsed", elapsed).
		Msg("block collated")
}

// logEmittedCandidate is the production boundary visible to the lab. A
// "block collated" event above means the candidate was built and signed; the
// commit, marker write, scheduled delivery, or Emit can still fail afterwards.
// This event is written only after Emit accepts the artifact. Replays are
// logged too because Emit is intentionally at-least-once; report aggregation
// deduplicates the full (session, slot, candidate hash) identity.
func (s *Service) logEmittedCandidate(
	record SessionRecord,
	artifact CandidateArtifact,
	replayed bool,
) {
	event := s.log.Info()
	if event == nil {
		return
	}

	windowStart := artifact.WindowID.StartSlot
	leader := windowStart / record.Session.SlotsPerLeaderWindow % uint32(len(record.Session.Validators))
	event.
		Hex("session_id", artifact.SessionID[:]).
		Int32("workchain", record.Session.Shard.Workchain).
		Int64("shard", record.Session.Shard.Shard).
		Uint32("slot", artifact.Candidate.ID.Slot).
		Uint32("leader", leader).
		Uint32("window_start", windowStart).
		Uint32("window_end", windowStart+record.Session.SlotsPerLeaderWindow).
		Bool("is_empty", artifact.Candidate.Empty).
		Uint32("block_seqno", artifact.Candidate.Block.SeqNo).
		Hex("candidate_hash", artifact.Candidate.ID.Hash[:]).
		Hex("block_root_hash", artifact.Candidate.Block.RootHash).
		Hex("block_file_hash", artifact.Candidate.Block.FileHash).
		Bool("replayed", replayed).
		Msg("candidate emitted")
}

func awaitBuildUntil(
	ctx context.Context,
	future *candidateBuildFuture,
	softDeadline time.Time,
) (candidateBuildResult, bool, error) {
	select {
	case result := <-future.result:
		return result, false, nil
	default:
	}
	delay := time.Until(softDeadline)
	if delay <= 0 {
		return candidateBuildResult{}, true, nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return candidateBuildResult{}, false, ctx.Err()
	case result := <-future.result:
		return result, false, nil
	case <-timer.C:
		return candidateBuildResult{}, true, nil
	}
}

func awaitBuild(ctx context.Context, future *candidateBuildFuture) (candidateBuildResult, error) {
	select {
	case <-ctx.Done():
		return candidateBuildResult{}, ctx.Err()
	case result := <-future.result:
		return result, nil
	}
}

// waitSessionAdmission orders a candidate marker after its session checkpoint
// in the storage FIFO. Building may overlap the checkpoint, and neither this
// barrier nor marker admission waits for the session's WAL callback.
func (m *managedCollatorSession) waitSessionAdmission(ctx context.Context) error {
	for {
		m.mu.Lock()
		if !m.sessionWritePending || m.sessionWriteAdmitted == m.sessionWriteRevision {
			m.mu.Unlock()

			return nil
		}
		if m.sessionAdmissionWake == nil {
			m.sessionAdmissionWake = make(chan struct{})
		}
		wake := m.sessionAdmissionWake
		m.mu.Unlock()

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-wake:
		}
	}
}

func (s *Service) persistAndEmit(
	ctx context.Context,
	deliveryCtx context.Context,
	broadcastAt time.Time,
	managed *managedCollatorSession,
	record SessionRecord,
	artifact CandidateArtifact,
	commit *CandidateCommit,
	productionStarted time.Time,
	kind CandidateKind,
) (resultErr error) {
	chain := metricChain(record.Session.Shard.IsMasterchain())
	if s.opts.Observer != nil {
		defer func() {
			s.observeCandidateProduction(chain, kind, productionStarted, resultErr)
		}()
	}

	if err := managed.waitSessionAdmission(ctx); err != nil {
		return err
	}

	candidateRecord := recordFromArtifact(artifact)
	// Remember before the marker lands, never after. A marker that lands
	// while its payload was never remembered is unresumable, and the write is
	// abandonable, so its outcome can be unknown to this goroutine.
	managed.rememberEmitted(artifact.WindowID, artifact)
	// Submit now so the WAL write overlaps the candidate-state commit and makes
	// progress toward the scheduled broadcast instant. The callback means Pebble
	// accepted the marker into its WAL; NoSync deliberately does not promise
	// stable media.
	markerWrite := startStorageWrite(func(done func(error)) {
		s.opts.Storage.SaveCandidate(candidateRecord, done)
	})
	var stageStarted time.Time
	if commit != nil {
		stageStarted = s.metricStageStarted()
		if err := s.opts.Pipeline.CommitCandidate(ctx, *commit); err != nil {
			s.observeMetricStage(chain, CollationStageCommitCandidateState, stageStarted)

			return fmt.Errorf("collator runtime: commit candidate state: %w", err)
		}
		s.observeMetricStage(chain, CollationStageCommitCandidateState, stageStarted)
	}
	// Join the marker while cancellation can still abandon a writer blocked
	// before its callback exists. Once both the pipeline commit and this marker
	// have succeeded, however, the signed transition is irrevocable: a progress
	// update superseding this producer may stop later builds, but suppressing
	// this candidate's Emit would strand a transition the pipeline already
	// exposes. The distinct delivery context keeps it alive across supersession
	// while still stopping it on retirement, deadline, or service shutdown.
	stageStarted = s.metricStageStarted()
	if err := markerWrite.wait(ctx); err != nil {
		s.observeMetricStage(chain, CollationStagePersistCandidate, stageStarted)

		return fmt.Errorf("collator runtime: save candidate: %w", err)
	}
	s.observeMetricStage(chain, CollationStagePersistCandidate, stageStarted)
	stageStarted = s.metricStageStarted()
	if err := waitUntilCommittedBroadcast(ctx, deliveryCtx, broadcastAt); err != nil {
		s.observeMetricStage(chain, CollationStageWaitBroadcastSlot, stageStarted)

		return err
	}
	s.observeMetricStage(chain, CollationStageWaitBroadcastSlot, stageStarted)
	if s.opts.Observer != nil {
		s.opts.Observer.ObserveScheduleLateness(
			chain,
			ScheduleEventBroadcast,
			time.Since(broadcastTime(record, artifact.Candidate.ID.Slot)),
		)
	}
	var emittedPace *committeePace
	if commit != nil && commit.Built != nil && commit.Request.paceOwner != nil {
		// The certificate for this candidate, when it comes, measures the
		// committee from this instant; see committee_pace.go.
		emittedPace = commit.Request.paceOwner
		emittedPace.noteEmitted(artifact.Candidate.ID, paceEmission{
			at:         time.Now(),
			targetRate: commit.Request.paceTargetRate,
			budget: paceBudget{
				duration:      commit.Request.PaceBudget,
				finishReserve: commit.Request.PaceFinishReserve,
				revision:      commit.Request.paceRevision,
			},
			window:       artifact.WindowID,
			parent:       artifact.Candidate.Parent,
			transactions: commit.Built.Stats.Transactions,
			elapsed:      commit.Built.Stats.PaceElapsed,
			tail:         commit.Built.Stats.PaceTail,
			limited:      commit.Built.Stats.PaceLimited,
			demand:       commit.Built.Stats.PaceLimited || commit.Built.Stats.Load >= LoadSoft,
			artificial:   commit.Request.paceArtificial || artifact.Candidate.ID.Slot == artifact.WindowID.StartSlot,
		})
	}
	stageStarted = s.metricStageStarted()
	if err := s.opts.Emit(deliveryCtx, artifact); err != nil {
		if emittedPace != nil {
			emittedPace.discardEmission(artifact.Candidate.ID)
		}
		s.observeMetricStage(chain, CollationStageDeliverCandidate, stageStarted)

		return fmt.Errorf("collator runtime: emit candidate: %w", err)
	}
	s.observeMetricStage(chain, CollationStageDeliverCandidate, stageStarted)
	s.logEmittedCandidate(record, artifact, false)
	return nil
}

func (s *Service) candidateDelegation(window productionWindow) *simplex.Delegation {
	if window.Authority != CandidateAuthorityDelegated {
		return nil
	}

	return &simplex.Delegation{
		CollatorKey: append(ed25519.PublicKey(nil), s.publicKey...),
		Signature:   append([]byte(nil), window.DelegationSignature...),
	}
}

func (s *Service) signWindowCandidate(
	session Session,
	window productionWindow,
	id simplex.CandidateID,
) ([]byte, error) {
	var signer simplex.Signer
	var publicKey ed25519.PublicKey
	switch window.Authority {
	case CandidateAuthoritySelf:
		signer = window.SelfSigner
		publicKey = session.Validators[window.Leader].PublicKey[:]
	case CandidateAuthorityDelegated:
		signer = boundCollatorSigner{keys: s.opts.Keys, keyID: s.opts.CollatorKeyID}
		publicKey = s.publicKey
	default:
		return nil, fmt.Errorf("%w: candidate authority is invalid", ErrCandidateConflict)
	}
	if signer == nil {
		return nil, fmt.Errorf("%w: candidate signer is absent", ErrCandidateConflict)
	}

	signature, err := simplex.SignCandidate(signer, session.ID, id)
	if err != nil {
		return nil, fmt.Errorf("collator runtime: sign candidate: %w", err)
	}
	if !simplex.VerifyCandidateSignature(publicKey, session.ID, id, signature) {
		return nil, fmt.Errorf("%w: signing key returned an invalid candidate signature", ErrCandidateConflict)
	}

	return signature, nil
}

func (s *Service) signArtifact(
	session Session,
	window productionWindow,
	slot uint32,
	parent simplex.ParentID,
	built *Candidate,
) (CandidateArtifact, error) {
	if built == nil {
		return CandidateArtifact{}, fmt.Errorf("%w: pipeline returned no candidate", ErrCandidateConflict)
	}
	if built.ID.Workchain != session.Shard.Workchain || built.ID.Shard != session.Shard.Shard {
		return CandidateArtifact{}, fmt.Errorf("%w: candidate belongs to another shard", ErrCandidateConflict)
	}
	if built.CreatedBy != session.Validators[window.Leader].PublicKey {
		return CandidateArtifact{}, fmt.Errorf("%w: candidate creator is not the delegated leader", ErrCandidateConflict)
	}
	if len(built.ID.RootHash) != sha256.Size || len(built.ID.FileHash) != sha256.Size {
		return CandidateArtifact{}, fmt.Errorf("%w: candidate block hashes have invalid length", ErrCandidateConflict)
	}
	// Pipeline is a public ownership boundary. A decorator can call the
	// canonical builder, mutate the exported Candidate fields, and return the
	// same pointer with every unexported optimization capsule still attached.
	// Re-derive both digests here before signing; an unexported boolean cannot
	// prove that mutable bytes still match it.
	//
	// GIVEN UP ON THE TRUSTED PATH, DELIBERATELY. When the pipeline is this
	// package's own acquisition there is no decorator between finish() and here,
	// and the candidate's seal states that these two hashes were taken from
	// these two buffers in the composite literal that carries them — so the
	// re-derivation compares each digest with itself. Skipping it gives up
	// detection of a bit flip in the block or collated buffer between
	// serialization and signature, i.e. local memory corruption, which this node
	// would then sign and every other validator would reject. The price paid for
	// it was a sha256 of both payloads on every produced candidate. An unsealed
	// candidate is not trusted even on that path: without the seal nothing has
	// stated where its hashes came from.
	fileHash := [32]byte(built.ID.FileHash)
	collatedFileHash := built.CollatedFileHash
	if !s.trustsBuiltCandidate(built) {
		fileHash = sha256.Sum256(built.BlockBOC)
		if !bytes.Equal(fileHash[:], built.ID.FileHash) {
			return CandidateArtifact{}, fmt.Errorf("%w: candidate file hash does not match block BOC", ErrCandidateConflict)
		}
		collatedFileHash = sha256.Sum256(built.CollatedData)
		if collatedFileHash != built.CollatedFileHash {
			return CandidateArtifact{}, fmt.Errorf("%w: collated file hash does not match collated data", ErrCandidateConflict)
		}
	}

	// A foreign Pipeline has no private provenance and therefore takes the
	// generic serialization/commit path. A canonical candidate that still has
	// provenance but no longer binds it was mutated after Builder returned;
	// rejecting here avoids signing a valid block together with poisoned local
	// queue/storage/feedback metadata.
	if built.provenance == nil {
		built.prepared = nil
		built.built = nil
	} else if !built.provenance.binds(built, fileHash, collatedFileHash) {
		return CandidateArtifact{}, fmt.Errorf("%w: canonical candidate changed after build", ErrCandidateConflict)
	}

	candidate := simplex.Candidate{
		Parent:           parent,
		Leader:           window.Leader,
		Block:            cloneBlockID(built.ID),
		CollatedFileHash: built.CollatedFileHash,
		Delegation:       s.candidateDelegation(window),
	}
	candidate.ID = candidate.ComputeID(slot)
	signature, err := s.signWindowCandidate(session, window, candidate.ID)
	if err != nil {
		return CandidateArtifact{}, err
	}
	candidate.Signature = signature

	artifact := CandidateArtifact{
		SessionID:          session.ID,
		WindowID:           window.ID,
		Candidate:          candidate,
		BlockBOC:           built.BlockBOC,
		CollatedData:       built.CollatedData,
		processedExternals: built.processedExternals,
		prepared:           built.prepared,
		// Either the builder took both digests of these very buffers, or the
		// block above just re-derived them and compared. Both are the same
		// statement, and it is the one the leader's own validation of this
		// candidate would otherwise re-establish by hashing the collated data
		// again.
		digested: true,
	}
	// The roots the two BOCs above were written from, carried to this node's own
	// validation of this candidate, which would otherwise parse both back.
	//
	// What makes that sound is the seal, not the capsule: provenance binds the
	// two file hashes recomputed above to the ones finish() took of its own
	// serializations of these roots, so BlockBOC is those bytes and CollatedData
	// is those bytes, short of a sha256 collision. A foreign Pipeline has no
	// seal and lost its capsule a few lines up, so it cannot reach here. The
	// receiving capsule still checks the root hash against the candidate ID on
	// every path, which is the one thing the dropped parse used to establish
	// about the block rather than about the serializer.
	if built.built != nil && len(built.built.collated) != 0 {
		artifact.blockRoot = built.built.root
		artifact.builtSuccessor = built.built.live
		artifact.collatedRoots = built.built.collated
		artifact.generationTimeMS = built.built.genUTimeMS
		artifact.generationTimeKnown = true
	}

	return artifact, nil
}

// pipelineBuildsOwnCandidates reports whether Service drives this package's own
// in-process acquisition rather than an implementation supplied from outside it.
//
// The test is on the concrete type on purpose. An unexported marker method would
// not do: a foreign decorator embedding *LocalAcquisition inherits the promoted
// method and would answer yes to it, while overriding BuildCandidate — which is
// exactly the shape the ownership boundary exists to catch.
func pipelineBuildsOwnCandidates(pipeline Pipeline) bool {
	_, own := pipeline.(*LocalAcquisition)

	return own
}

// trustsBuiltCandidate reports whether a produced candidate reached Service
// without crossing the public Pipeline ownership boundary, so the defenses that
// boundary requires are answering a question no one here can pose.
//
// Both halves are load-bearing. The pipeline must be our own acquisition, which
// is what says no foreign code held this pointer between finish() and the
// signature. And the candidate must carry the digested seal together with its
// provenance, which is the builder's own statement about where the two hashes
// beside its buffers came from; a Candidate assembled field by field carries
// neither and takes the defensive route unchanged.
func (s *Service) trustsBuiltCandidate(candidate *Candidate) bool {
	return s.trustedPipeline && candidate != nil && candidate.digested && candidate.provenance != nil
}

// ownBuiltCandidate returns the candidate Service signs, persists and commits.
//
// GIVEN UP ON THE TRUSTED PATH, DELIBERATELY. There this is the pipeline's own
// pointer, so a local producer that kept a reference to the Candidate it
// returned — or to either of its byte slices — could still change them while the
// signature and the storage write are in flight. That is a defense against this
// package's own LocalAcquisition, which retains neither, and it is traded here
// for the copy of both payloads it cost on every slot. Any other Pipeline — an
// extension, a decorator wrapping our acquisition, a test double — keeps it.
func (s *Service) ownBuiltCandidate(source *Candidate) *Candidate {
	if s.trustsBuiltCandidate(source) {
		return source
	}

	return clonePipelineCandidate(source)
}

// clonePipelineCandidate takes ownership of the mutable fields returned by a
// public Pipeline. Cell trees are immutable and stay shared; byte slices, block
// ID hashes, maps and feedback slices can be changed by the producer and must
// not alias the candidate persisted and committed by Service.
func clonePipelineCandidate(source *Candidate) *Candidate {
	if source == nil {
		return nil
	}

	owned := *source
	owned.ID = cloneBlockID(source.ID)
	owned.BlockBOC = bytes.Clone(source.BlockBOC)
	owned.CollatedData = bytes.Clone(source.CollatedData)
	owned.StorageStats = make(AccountStorageStats, len(source.StorageStats))
	for hash, stat := range source.StorageStats {
		owned.StorageStats[hash] = stat
	}
	owned.Externals = append([]msgpool.ExternalFeedback(nil), source.Externals...)
	owned.processedExternals = append([][32]byte(nil), source.processedExternals...)

	return &owned
}

func (s *Service) signEmptyArtifact(
	session Session,
	window productionWindow,
	slot uint32,
	parent simplex.ParentID,
	block ton.BlockIDExt,
) (CandidateArtifact, error) {
	if !parent.Exists {
		return CandidateArtifact{}, fmt.Errorf("%w: empty candidate has no consensus parent", ErrCandidateConflict)
	}
	if err := validateBlockID(block); err != nil {
		return CandidateArtifact{}, fmt.Errorf("%w: empty candidate block: %v", ErrCandidateConflict, err)
	}
	if block.Workchain != session.Shard.Workchain || block.Shard != session.Shard.Shard {
		return CandidateArtifact{}, fmt.Errorf("%w: empty candidate block belongs to another shard", ErrCandidateConflict)
	}
	candidate := simplex.Candidate{
		Parent:     parent,
		Leader:     window.Leader,
		Empty:      true,
		Block:      cloneBlockID(block),
		Delegation: s.candidateDelegation(window),
	}
	candidate.ID = candidate.ComputeID(slot)
	signature, err := s.signWindowCandidate(session, window, candidate.ID)
	if err != nil {
		return CandidateArtifact{}, err
	}
	candidate.Signature = signature
	return CandidateArtifact{SessionID: session.ID, WindowID: window.ID, Candidate: candidate}, nil
}

// artifactFromRecord rebinds a persisted signature marker to the artifact this
// process still holds for that slot. The marker alone cannot produce an
// artifact — it carries no payload — so a producer that no longer remembers the
// slot it signed reports errWindowNotResumable and ends the window rather than
// collating a second candidate for it.
func (s *Service) artifactFromRecord(
	session Session,
	window productionWindow,
	record CandidateRecord,
	remembered CandidateArtifact,
	found bool,
) (CandidateArtifact, error) {
	if record.WindowID != window.ID || record.Authority != window.Authority ||
		record.ID.Slot < window.ID.StartSlot ||
		record.ID.Slot >= window.ID.StartSlot+session.SlotsPerLeaderWindow ||
		record.Leader != window.Leader {
		return CandidateArtifact{}, ErrCandidateConflict
	}
	var delegation *simplex.Delegation
	var signerKey ed25519.PublicKey
	switch window.Authority {
	case CandidateAuthoritySelf:
		if record.DelegationKey != ([ed25519.PublicKeySize]byte{}) || len(record.DelegationSignature) != 0 {
			return CandidateArtifact{}, ErrCandidateConflict
		}
		signerKey = session.Validators[window.Leader].PublicKey[:]
	case CandidateAuthorityDelegated:
		if record.DelegationKey != [ed25519.PublicKeySize]byte(s.publicKey) ||
			!bytes.Equal(record.DelegationSignature, window.DelegationSignature) {
			return CandidateArtifact{}, ErrCandidateConflict
		}
		delegation = &simplex.Delegation{
			CollatorKey: append(ed25519.PublicKey(nil), record.DelegationKey[:]...),
			Signature:   record.DelegationSignature,
		}
		signerKey = s.publicKey
	default:
		return CandidateArtifact{}, ErrCandidateConflict
	}
	if record.Block.Workchain != session.Shard.Workchain || record.Block.Shard != session.Shard.Shard ||
		validateBlockID(record.Block) != nil {
		return CandidateArtifact{}, ErrCandidateConflict
	}
	candidate := simplex.Candidate{
		ID:               record.ID,
		Parent:           record.Parent,
		Leader:           record.Leader,
		Empty:            record.Empty,
		Block:            record.Block,
		CollatedFileHash: record.CollatedFileHash,
		Signature:        record.Signature,
		Delegation:       delegation,
	}
	if candidate.ComputeID(candidate.ID.Slot) != candidate.ID ||
		!simplex.VerifyCandidateSignature(signerKey, session.ID, candidate.ID, candidate.Signature) {
		return CandidateArtifact{}, ErrCandidateConflict
	}
	if candidate.Empty && (!candidate.Parent.Exists || record.CollatedFileHash != ([32]byte{})) {
		return CandidateArtifact{}, ErrCandidateConflict
	}
	if !found {
		return CandidateArtifact{}, fmt.Errorf(
			"%w: slot %d was signed by an earlier producer whose candidate is gone",
			errWindowNotResumable,
			record.ID.Slot,
		)
	}
	// The marker is the authority. An artifact that does not answer to the
	// signed candidate ID is a different block, and emitting it under that
	// signature is exactly the equivocation the marker exists to prevent.
	if remembered.Candidate.ID != record.ID || remembered.SessionID != session.ID ||
		remembered.WindowID != window.ID {
		return CandidateArtifact{}, ErrCandidateConflict
	}
	if candidate.Empty {
		if len(remembered.BlockBOC) != 0 || len(remembered.CollatedData) != 0 {
			return CandidateArtifact{}, ErrCandidateConflict
		}
	} else {
		if sha256.Sum256(remembered.CollatedData) != record.CollatedFileHash {
			return CandidateArtifact{}, ErrCandidateConflict
		}
		fileHash := sha256.Sum256(remembered.BlockBOC)
		if !bytes.Equal(fileHash[:], record.Block.FileHash) {
			return CandidateArtifact{}, ErrCandidateConflict
		}
	}

	// The capsule rides along for the same reason the BOCs do: this artifact is
	// the one this process built, and the two hash checks just above are exactly
	// the binding a serializer would otherwise re-derive by parsing both BOCs
	// again. Keeping it is also what makes rememberEmitted's retention of it pay
	// for itself instead of holding a compressed payload nobody reads.
	return CandidateArtifact{
		SessionID:          session.ID,
		WindowID:           window.ID,
		Candidate:          candidate,
		BlockBOC:           remembered.BlockBOC,
		CollatedData:       remembered.CollatedData,
		processedExternals: remembered.processedExternals,
		prepared:           remembered.prepared,
		// Established by the two hash checks above, which had to run here: they
		// bind the payload this process still holds in memory to the digests the
		// persisted marker recorded for the candidate this window already signed.
		// An empty candidate takes neither of them and carries no payload to
		// have digested.
		digested:            !candidate.Empty,
		generationTimeMS:    remembered.generationTimeMS,
		generationTimeKnown: remembered.generationTimeKnown,
	}, nil
}

type boundCollatorSigner struct {
	keys  SigningKeys
	keyID [32]byte
}

func (s boundCollatorSigner) Sign(payload []byte) ([]byte, error) {
	return s.keys.Sign(s.keyID, payload)
}

// awaitSessionWrite synchronously admits a session record while the caller
// still owns its lifecycle lock, then waits abandonably for the durable
// callback. Once submit returns, a later retirement is necessarily behind this
// write in the store FIFO even if ctx expires before the callback arrives.
func awaitSessionWrite(ctx context.Context, submit func(func(error))) error {
	result := make(chan error, 1)
	submit(func(err error) { result <- err })

	select {
	case err := <-result:
		return err
	case <-ctx.Done():
	}
	// Prefer a callback which completed at the cancellation boundary. Treating
	// that known result as unknown would create needless session recovery work.
	select {
	case err := <-result:
		return err
	default:
		return ctx.Err()
	}
}

// awaitStorageWrite submits one storage write and waits for its callback until
// ctx is done. The submission runs on its own goroutine on purpose: the shared
// store enqueues under a global lock behind a bounded queue, so a saturated
// writer blocks the submitting goroutine before any callback exists at all.
// Waiting abandonably on the callback while the enqueue can still pin the
// caller indefinitely would leave the whole point of the cancellable wait
// unmet — that caller is the producer, and it holds the production barrier.
//
// Abandoning a wait never cancels the write. The store commits an exact
// duplicate idempotently and rejects a conflicting one, so an abandoned wait
// leaves an unknown outcome: retry the whole step, never assume either result.
// In particular an abandoned candidate write must not be treated as persisted.
// Persist-before-emit normally stops a restarted producer from signing a second
// candidate for a slot it already broadcast. NoSync stores explicitly accept
// losing the latest WAL tail on an abrupt machine failure.
//
// Ordering across two writes from one caller survives, because a completed wait
// means the callback has already fired. Only an abandoned wait can leave a
// straggler that lands later, and every write this package abandons is either
// idempotent on retry or belongs to a window that is being torn down.
func awaitStorageWrite(ctx context.Context, submit func(func(error))) error {
	return startStorageWrite(submit).wait(ctx)
}

// storageWriteFlight is one submitted write whose outcome has not been
// collected yet. It exists so a caller can put the write in the store's queue
// at the point in its sequence where it belongs and collect the result at the
// point where the write actually has to have landed.
type storageWriteFlight struct {
	result chan error
}

func startStorageWrite(submit func(func(error))) *storageWriteFlight {
	flight := &storageWriteFlight{result: make(chan error, 1)}
	go submit(func(err error) { flight.result <- err })

	return flight
}

func (f *storageWriteFlight) wait(ctx context.Context) error {
	select {
	case err := <-f.result:
		return err
	case <-ctx.Done():
	}
	// A write that landed while ctx was expiring is a known outcome, and the
	// select above picks between two ready cases at random. Reporting a
	// committed write as abandoned would send the caller down the retry path it
	// keeps for genuinely unknown results.
	select {
	case err := <-f.result:
		return err
	default:
		return ctx.Err()
	}
}

func waitUntil(ctx context.Context, at time.Time) error {
	delay := time.Until(at)
	if delay <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// waitUntilCommittedBroadcast preserves two different cancellation scopes. A
// lifecycle cancellation (retirement, deadline, or service shutdown) still
// aborts delivery. A newer consensus view only supersedes further production:
// once this candidate is committed and its marker is accepted, that cause makes
// the candidate due immediately so the old producer releases its barrier and
// the new window can be adopted without waiting for a stale schedule.
func waitUntilCommittedBroadcast(
	workCtx context.Context,
	deliveryCtx context.Context,
	at time.Time,
) error {
	delay := time.Until(at)
	if delay <= 0 {
		return deliveryCtx.Err()
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-deliveryCtx.Done():
		return deliveryCtx.Err()
	case <-workCtx.Done():
		if errors.Is(context.Cause(workCtx), errProductionSuperseded) {
			return deliveryCtx.Err()
		}

		return workCtx.Err()
	case <-timer.C:
		return nil
	}
}

// successorLineage is the consensus lineage the slot after this artifact must
// build on: its parent, and the retained form of the artifact itself.
//
// The retained form is what BuildRequest.Previous carries. It lives for the rest
// of the window and a build future may carry it across a slot, and no consumer
// of Previous reads the roots — the predecessor is resolved from the committed
// candidate state, not from this pointer.
func successorLineage(artifact CandidateArtifact) (simplex.ParentID, *CandidateArtifact) {
	lineage := artifact.retained()

	return simplex.Parent(artifact.Candidate.ID), &lineage
}

// slotBuildRequest is the request one slot of a leader window builds from. It
// exists so the producer loop and anything that starts a build ahead of the loop
// derive every deadline from the same place: a field set in one and forgotten in
// the other is a build running to a different schedule than the slot it is for,
// and nothing downstream would say so.
func slotBuildRequest(
	session ActivatedSession,
	record SessionRecord,
	window productionWindow,
	slot uint32,
	parent simplex.ParentID,
	previous *CandidateArtifact,
	maxTransactions uint32,
	notBefore time.Time,
) BuildRequest {
	request := BuildRequest{
		Session:                session,
		Update:                 record.Update,
		Slot:                   slot,
		Leader:                 window.Leader,
		Parent:                 parent,
		Previous:               previous,
		ExternalWaitUntil:      externalWaitUntil(record, slot),
		ExternalProcessUntil:   externalProcessUntil(record, slot),
		CollationSoftDeadline:  collationSoftDeadline(record, slot),
		CandidateAwaitDeadline: candidateAwaitDeadline(record, slot),
		MaxTransactions:        maxTransactions,
		PaceStartedAt:          buildStartTime(record, slot),
	}
	if previous != nil && previous.WindowID == window.ID {
		request.excludeExternals = previous.processedExternals
	}
	// The schedule is the window's, computed from its start; when the window
	// opened late the early slots' schedule is already in the past, and a build
	// that finds the pool empty would ship an empty block at once rather than
	// wait for what the slot would have gathered. notBefore is the producer's
	// floor for that wait — one target rate past the previous slot, see
	// underloadedNotBefore and acceptHandoff — and it only ever extends the
	// schedule, never shortens it. A loaded block still
	// ships the moment it is built: the floor bounds the wait, not the block.
	if !notBefore.IsZero() && !request.ExternalWaitUntil.IsZero() {
		request.ExternalWaitUntil = laterOf(request.ExternalWaitUntil, notBefore)
		request.ExternalProcessUntil = laterOf(request.ExternalProcessUntil, notBefore)
		request.CollationSoftDeadline = laterOf(request.CollationSoftDeadline, notBefore)
		request.CandidateAwaitDeadline = laterOf(
			request.CandidateAwaitDeadline,
			notBefore.Add(record.Update.TargetRate),
		)
	}

	return request
}

func laterOf(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}

	return a
}

// underloadedNotBefore is the instant before which this producer's next
// underloaded slot must not ship: one target rate after the previous emission.
// Measured on the stand (2026-09-04, sixteen shards under load): the leader
// windows opened late against their own schedule, the pipeline built slots one
// to three inside 140 ms with the pool drained by the first, and in almost
// every window two of the sixteen slots left with nothing in them — "100 88 0
// 0", "100 90 8 0", "100 64 0 0" — while the reference, which collates one
// block per notarization, gathers a slot's worth of externals into each.
func (p *windowProducer) underloadedNotBefore() time.Time {
	if p.lastEmittedAt.IsZero() {
		return time.Time{}
	}

	return p.lastEmittedAt.Add(p.record.Update.TargetRate)
}

// transactionCap keeps the independent first-slot safety policy. Ordinary shard
// blocks use the measured work budget and protocol limits, not a count of tx.
func (p *windowProducer) transactionCap(slot uint32) uint32 {
	if slot == p.job.window.ID.StartSlot {
		return firstSlotTransactions
	}
	if p.record.Session.Shard.IsMasterchain() {
		// This controller is shard-only. Preserve the previous, untrained
		// masterchain cap instead of changing masterchain policy implicitly.
		return 400
	}

	return 0
}

// firstSlotTransactions independently bounds the first block of a leader window.
//
// The committee's alarm for that slot is fixed by wall clock: the window as it
// observed it, plus FirstBlockTimeout, plus one target rate (simplex/voter.go
// voterWindowObserved). Everything the block costs — our build, its delivery and
// the committee's sequential validation — has to fit inside it, and there is no
// earlier slot whose slack could absorb an overrun. A first block of 1.31 MB and
// 391 transactions was still being validated when the alarm fired, and the skip
// certificate that followed covered the whole window. The reference's own first
// blocks are a kilobyte.
//
// One hundred transactions is what the head start can carry. The first slot is
// built before the window opens, on a bet placed when the candidate it would
// extend is validated (LocalSessionBackend.speculateNextWindow), and the
// window opens roughly one certificate later: 200-300 ms, measured. At about
// one millisecond per transaction of our own collation, a block of this size
// is finished and waiting when the window opens instead of finishing after it
// — a 200-transaction first block took 207 ms to build and left 27 ms after the
// window had already opened, which is where the head start went. The committee
// then certifies it in about 200 ms, against 513 ms for the larger one, and
// that difference is slack every later slot of the window gets to spend.
const firstSlotTransactions = 100

// pipelinedBuildLeadSlots is how many slots ahead of its schedule a shard build
// may begin, whether the handoff starts it or the producer loop does.
//
// Candidates leave when they are committed (broadcastAt), so the lead a shard
// gains on the committee accumulates instead of being re-anchored at every slot
// by a broadcast wait. It has to be bounded: a build opened several target rates
// early holds an external stream across slots that are not its own, and its
// blocks describe a chain that runs ahead of the masterchain registering it,
// which is what the empty-block policy (LastMCFinalizedSeqno+8) eventually cuts
// off. Two slots keeps the whole chain of a window inside the committee's
// validation pipeline — one block being validated while the next is already
// there — and no further.
const pipelinedBuildLeadSlots = 2

// maxPipelinedBuildLead caps how far ahead of its schedule a pipelined build may
// begin: pipelinedBuildLeadSlots target rates before buildStartTime.
//
// When the cap declines a handoff, the loop does not fall back to the schedule
// and give the whole lead away: it starts the build at earliestBuildStart, which
// holds the lead at the cap.
func maxPipelinedBuildLead(record SessionRecord) time.Duration {
	return pipelinedBuildLeadSlots * record.Update.TargetRate
}

// earliestBuildStart is the first instant the producer loop may open a build for
// slot when no handoff started one: the scheduled build start less the lead cap.
// Masterchain builds start at their slot, as the reference's do.
func earliestBuildStart(record SessionRecord, slot uint32) time.Time {
	start := buildStartTime(record, slot)
	if record.Session.Shard.IsMasterchain() {
		return start
	}
	return start.Add(-maxPipelinedBuildLead(record))
}

func buildStartTime(record SessionRecord, slot uint32) time.Time {
	start := slotStartTime(record, slot)
	if record.Session.Shard.IsMasterchain() {
		return start
	}
	return start.Add(-record.Update.TargetRate)
}

func broadcastTime(record SessionRecord, slot uint32) time.Time {
	return slotStartTime(record, slot)
}

func externalWaitUntil(record SessionRecord, slot uint32) time.Time {
	if record.Session.Shard.IsMasterchain() {
		return time.Time{}
	}
	return slotStartTime(record, slot)
}

func externalProcessUntil(record SessionRecord, slot uint32) time.Time {
	start := slotStartTime(record, slot)
	if record.Session.Shard.IsMasterchain() {
		return start.Add(record.Update.TargetRate * 3 / 4)
	}
	return start
}

// shardMetricLabel names a shard for a metric label: the first four hex digits
// of its identifier, which is how the shard is written everywhere else an
// operator reads one, and short enough to keep the label set small. The
// masterchain has exactly one shard and says so.
//
// Splits and merges retire a label and introduce two others. That is the
// intended cardinality — the shards a node leads over a session are a handful —
// and a retired label's counters simply stop advancing.
func shardMetricLabel(shard groups.ShardID) string {
	if shard.IsMasterchain() {
		return "master"
	}

	return fmt.Sprintf("%016x", uint64(shard.Shard))[:4]
}

func slotStartTime(record SessionRecord, slot uint32) time.Time {
	offset := time.Duration(slot-record.Update.CurrentWindowStart) * record.Update.TargetRate
	return record.Update.CurrentWindowStartAt.Add(offset)
}

func collationSoftDeadline(record SessionRecord, slot uint32) time.Time {
	start := slotStartTime(record, slot)
	if record.Session.Shard.IsMasterchain() {
		return start.Add(record.Update.TargetRate)
	}

	return start
}

func candidateAwaitDeadline(record SessionRecord, slot uint32) time.Time {
	return slotStartTime(record, slot).Add(record.Update.TargetRate)
}

func hardBuildDeadline(record SessionRecord, slot uint32) time.Time {
	slotStart := record.Update.CurrentWindowStartAt.Add(
		time.Duration(slot-record.Update.CurrentWindowStart) * record.Update.TargetRate,
	)
	return slotStart.Add(max(3*record.Update.TargetRate, 60*time.Second))
}

// speculativeHardDeadline is hardBuildDeadline for the first slot of a window
// that has not been observed yet, computed against the schedule the bet
// predicts rather than the one the session is still in. Same formula, same
// margin: the build it bounds is the one the producer will run as that slot's
// build, so it must not be cut shorter than an ordinary slot's would be.
func speculativeHardDeadline(record SessionRecord, request SpeculativeWindowRequest) time.Time {
	predicted := record
	predicted.Update.CurrentWindowStart = request.StartSlot
	predicted.Update.CurrentWindowStartAt = request.StartAt

	return hardBuildDeadline(predicted, request.StartSlot)
}
