package validator

import (
	"context"
	"crypto/ed25519"
	"errors"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	corestorage "github.com/xssnick/gton/service/storage"
	"github.com/xssnick/gton/service/validator/groups"
	"github.com/xssnick/gton/service/validator/simplex"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

// recoveryTestJournal hands a restarted session the certificates it had saved.
type recoveryTestJournal struct {
	runtimeTestJournal

	certificates []*simplex.Certificate
}

func (j *recoveryTestJournal) Bootstrap() (*simplex.BootstrapState, error) {
	return &simplex.BootstrapState{Certificates: j.certificates}, nil
}

// recoveryTestStorage adds the durable index a restarted session loads.
type recoveryTestStorage struct {
	*runtimeTestStorage

	stored StoredSessionState
}

func (s *recoveryTestStorage) LoadSession(
	_ context.Context,
	session SessionStorageID,
) (StoredSessionState, error) {
	stored := s.stored
	stored.ID = session

	return stored, nil
}

func recoveryTestMasterchainConfig(id byte) (SessionConfig, ed25519.PrivateKey) {
	config, privateKey := runtimeTestConfig(id, &runtimeTestJournal{})
	config.Shard = groups.ShardID{Workchain: -1, Shard: math.MinInt64}
	config.StorageID.Shard = config.Shard
	// A second member makes a missing candidate something a peer may still have.
	config.OverlayMembers = append(config.OverlayMembers, [32]byte{0xee})

	return config, privateKey
}

func recoveryTestStart() SessionStart {
	start := runtimeTestStart()
	start.Genesis[0].Workchain = -1

	return start
}

func recoveryTestWire(t *testing.T, config SessionConfig, artifact *CandidateArtifact) []byte {
	t.Helper()

	codec, err := newCandidateCodec(config, CandidateLimits{MaxBlockBytes: 1 << 20, MaxCollatedDataBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	wire, _, err := codec.encodeForBroadcast(artifact)
	if err != nil {
		t.Fatal(err)
	}

	return wire
}

// recoveryTestEmpty is an empty candidate one slot after the block it repeats.
func recoveryTestEmpty(
	t *testing.T,
	config SessionConfig,
	privateKey ed25519.PrivateKey,
	block *CandidateArtifact,
) *CandidateArtifact {
	t.Helper()

	candidate := simplex.Candidate{
		Parent: simplex.Parent(block.Candidate.ID),
		Empty:  true,
		Block:  block.Candidate.Block,
	}
	candidate.ID = candidate.ComputeID(block.Candidate.ID.Slot + 1)
	var err error
	candidate.Signature, err = simplex.SignCandidate(
		runtimeTestSigner{key: privateKey},
		config.SessionID,
		candidate.ID,
	)
	if err != nil {
		t.Fatal(err)
	}

	return &CandidateArtifact{Candidate: candidate}
}

// A journaled finalization whose candidate or notarization is not held here can
// only be completed by a peer, and peers answer only after the session network
// has started. Recovery must therefore not wait for it, and no newer block may
// be submitted before it, in whatever order the engine delivers the certificates.
func TestMasterchainRecoveryDoesNotWaitForPeerData(t *testing.T) {
	for _, test := range []struct {
		name           string
		bodyStored     bool
		notarJournaled bool
		// emptyBetween puts an empty candidate without a final certificate
		// between the two blocks.
		emptyBetween bool
		newestFirst  bool
	}{
		{name: "candidate missing", notarJournaled: true},
		{name: "notarization missing", bodyStored: true},
		{name: "empty candidate between", notarJournaled: true, emptyBetween: true},
		{name: "empty candidate between, newest certificate first", notarJournaled: true, emptyBetween: true, newestFirst: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			config, privateKey := recoveryTestMasterchainConfig(0x81)
			first := runtimeBlockArtifact(t, config, privateKey, 3, simplex.Genesis(), 1, 0x81)
			tail := first
			if test.emptyBetween {
				tail = recoveryTestEmpty(t, config, privateKey, first)
			}
			second := runtimeBlockArtifact(t, config, privateKey, tail.Candidate.ID.Slot+1, simplex.Parent(tail.Candidate.ID), 2, 0x82)
			firstID, secondID := first.Candidate.ID, second.Candidate.ID
			firstWire := recoveryTestWire(t, config, first)
			firstNotarization := runtimeTestCertificate(t, config.SessionID, privateKey, simplex.NotarizeVote(firstID))

			storage := &recoveryTestStorage{runtimeTestStorage: newRuntimeTestStorage()}
			save := func(id simplex.CandidateID, wire []byte) {
				storage.SaveCandidate(config.StorageID, CandidateRecord{ID: id, Wire: wire}, func(error) {})
				storage.stored.CandidateIDs = append(storage.stored.CandidateIDs, id)
			}
			// The newest finalization is held completely, the older one is not.
			save(secondID, recoveryTestWire(t, config, second))
			journal := &recoveryTestJournal{certificates: []*simplex.Certificate{
				runtimeTestCertificate(t, config.SessionID, privateKey, simplex.FinalizeVote(firstID)),
				runtimeTestCertificate(t, config.SessionID, privateKey, simplex.NotarizeVote(secondID)),
				runtimeTestCertificate(t, config.SessionID, privateKey, simplex.FinalizeVote(secondID)),
			}}
			if test.emptyBetween {
				save(tail.Candidate.ID, recoveryTestWire(t, config, tail))
				journal.certificates = append(journal.certificates,
					runtimeTestCertificate(t, config.SessionID, privateKey, simplex.NotarizeVote(tail.Candidate.ID)))
			}
			if test.bodyStored {
				save(firstID, firstWire)
			}
			if test.notarJournaled {
				journal.certificates = append(journal.certificates, firstNotarization)
			}
			if test.newestFirst {
				slices.Reverse(journal.certificates)
			}
			config.Journal = journal

			network := newRuntimeTestNetwork()
			network.request = func(_ context.Context, request CandidateRequest) (CandidateResponse, error) {
				select {
				case <-network.started:
				default:
					return CandidateResponse{}, errors.New("session is not active")
				}
				if request.ID != firstID {
					return CandidateResponse{}, ErrCandidateUnavailable
				}

				var response CandidateResponse
				if request.WantCandidate {
					response.CandidateWire = firstWire
				}
				if request.WantNotarization {
					response.Notarization = firstNotarization
				}

				return response, nil
			}

			backend := newRuntimeTestBackend()
			accepted := make(chan BlockAcceptance, 4)
			backend.acceptance = func(_ context.Context, acceptance BlockAcceptance) error {
				accepted <- acceptance

				return nil
			}
			session, err := PrepareSessionRuntime(t.Context(), config, runtimeTestState(), RuntimeOptions{
				Storage: storage,
				Network: network,
				Backend: backend,
				Limits:  CandidateLimits{MaxBlockBytes: 1 << 20, MaxCollatedDataBytes: 1 << 20},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close()

			recoverCtx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			if err = session.Recover(recoverCtx, recoveryTestStart()); err != nil {
				t.Fatalf("recovery waited for a peer: %v", err)
			}
			if len(accepted) != 0 {
				t.Fatalf("recovery submitted %d blocks past the missing one", len(accepted))
			}

			runResult := make(chan error, 1)
			go func() { runResult <- session.Run(t.Context(), recoveryTestStart()) }()
			for _, want := range []simplex.CandidateID{firstID, secondID} {
				select {
				case acceptance := <-accepted:
					if got := acceptance.Candidate.Candidate.ID; got != want {
						t.Fatalf("accepted slot %d, want slot %d", got.Slot, want.Slot)
					}
					if acceptance.Certificate.Vote() != simplex.FinalizeVote(want) || !acceptance.Replay {
						t.Fatalf("slot %d accepted with vote %v, replay %t", want.Slot, acceptance.Certificate.Vote(), acceptance.Replay)
					}
				case err = <-runResult:
					t.Fatalf("session stopped: %v", err)
				case <-time.After(5 * time.Second):
					t.Fatalf("slot %d was not replayed", want.Slot)
				}
			}
		})
	}
}

// A finalization that arrives while an older one still waits for its candidate
// must not overtake it. The older one is submitted first and with the certificate
// from the journal.
func TestNewFinalizationSubmitsItsDeferredParentFirst(t *testing.T) {
	storage := newRuntimeTestStorage()
	candidates := newResolverForTest(storage, newRuntimeTestNetwork(), 2, simplex.DefaultParams())
	defer candidates.close()

	config, privateKey := recoveryTestMasterchainConfig(resolverTestSessionTag)
	parent := runtimeBlockArtifact(t, config, privateKey, 3, simplex.Genesis(), 1, 0x83)
	child := runtimeBlockArtifact(t, config, privateKey, 4, simplex.Parent(parent.Candidate.ID), 2, 0x84)
	parentID, childID := parent.Candidate.ID, child.Candidate.ID

	var mu sync.Mutex
	var accepted []BlockAcceptance
	backend := newRuntimeTestBackend()
	backend.acceptance = func(_ context.Context, acceptance BlockAcceptance) error {
		mu.Lock()
		defer mu.Unlock()
		accepted = append(accepted, acceptance)

		return nil
	}
	// The parent also has the finalized marker, so applied-prefix detection has
	// to step over it as well.
	resolver := newStateResolver(
		config.Shard, SessionStorageID{}, storage, backend, candidates,
		StoredSessionState{Finalized: []simplex.CandidateID{parentID}},
		[]simplex.VerifiedCertificate{resolverTestSeal(t, simplex.FinalizeVote(parentID))},
		simplex.DefaultParams(), 4,
	)
	defer resolver.close()

	startCtx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := resolver.start(startCtx, recoveryTestStart()); err != nil {
		t.Fatal(err)
	}
	if len(accepted) != 0 {
		t.Fatalf("start submitted %d blocks it does not hold", len(accepted))
	}

	for i, artifact := range []*CandidateArtifact{parent, child} {
		if err := candidates.stage(artifact, []byte{byte(i + 1)}); err != nil {
			t.Fatal(err)
		}
		candidates.observeNotarization(artifact.Candidate.ID, resolverTestSeal(t, simplex.NotarizeVote(artifact.Candidate.ID)))
	}
	if err := resolver.finalize(t.Context(), childID, resolverTestSeal(t, simplex.FinalizeVote(childID))); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(accepted) != 2 || accepted[0].Candidate.Candidate.ID != parentID || accepted[1].Candidate.Candidate.ID != childID {
		t.Fatalf("accepted %d blocks, want the deferred parent and then its child", len(accepted))
	}
	if accepted[0].Certificate.Vote() != simplex.FinalizeVote(parentID) {
		t.Fatalf("parent accepted with %v, want its own final certificate", accepted[0].Certificate.Vote())
	}
}

// A block the node has applied proves the finalizations before it applied too. One
// that lost its candidate and never got its marker must not hold back the rest.
func TestAppliedRecoveryCoversFinalizationsWithoutAMarker(t *testing.T) {
	storage := newRuntimeTestStorage()
	network := newRuntimeTestNetwork()
	network.request = func(context.Context, CandidateRequest) (CandidateResponse, error) {
		return CandidateResponse{}, ErrCandidateUnavailable
	}
	candidates := newResolverForTest(storage, network, 2, simplex.DefaultParams())
	defer candidates.close()

	config, privateKey := recoveryTestMasterchainConfig(resolverTestSessionTag)
	lost := runtimeBlockArtifact(t, config, privateKey, 3, simplex.Genesis(), 1, 0x86)
	applied := runtimeBlockArtifact(t, config, privateKey, 4, simplex.Parent(lost.Candidate.ID), 2, 0x87)
	next := runtimeBlockArtifact(t, config, privateKey, 5, simplex.Parent(applied.Candidate.ID), 3, 0x88)
	lostID, appliedID, nextID := lost.Candidate.ID, applied.Candidate.ID, next.Candidate.ID
	for i, artifact := range []*CandidateArtifact{applied, next} {
		if err := candidates.stage(artifact, []byte{byte(i + 1)}); err != nil {
			t.Fatal(err)
		}
		candidates.observeNotarization(artifact.Candidate.ID, resolverTestSeal(t, simplex.NotarizeVote(artifact.Candidate.ID)))
	}

	accepted := make(chan simplex.CandidateID, 4)
	backend := newRuntimeTestBackend()
	backend.acceptance = func(_ context.Context, acceptance BlockAcceptance) error {
		accepted <- acceptance.Candidate.Candidate.ID

		return nil
	}
	resolver := newStateResolver(
		config.Shard, SessionStorageID{}, storage, backend, candidates,
		StoredSessionState{Finalized: []simplex.CandidateID{appliedID}},
		[]simplex.VerifiedCertificate{
			resolverTestSeal(t, simplex.FinalizeVote(lostID)),
			resolverTestSeal(t, simplex.FinalizeVote(appliedID)),
		},
		simplex.DefaultParams(), 4,
	)
	defer resolver.close()

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := resolver.start(ctx, recoveryTestStart()); err != nil {
		t.Fatal(err)
	}
	if err := resolver.finalize(ctx, nextID, resolverTestSeal(t, simplex.FinalizeVote(nextID))); err != nil {
		t.Fatalf("a new finalization waited for an applied one: %v", err)
	}
	if len(accepted) != 1 || <-accepted != nextID {
		t.Fatal("only the new block should have been submitted")
	}
}

// An empty candidate finalizes the block of its parent, so a replay needs that
// parent as well.
func TestLocalFinalizationFollowsEmptyCandidates(t *testing.T) {
	candidates := newResolverForTest(newRuntimeTestStorage(), newRuntimeTestNetwork(), 2, simplex.DefaultParams())
	defer candidates.close()

	config, privateKey := recoveryTestMasterchainConfig(resolverTestSessionTag)
	block := runtimeBlockArtifact(t, config, privateKey, 3, simplex.Genesis(), 1, 0x85)
	empty := &CandidateArtifact{Candidate: simplex.Candidate{
		ID:     simplex.CandidateID{Slot: 4, Hash: [32]byte{0x04}},
		Parent: simplex.Parent(block.Candidate.ID),
		Empty:  true,
		Block:  block.Candidate.Block,
	}}
	hold := func(artifact *CandidateArtifact) {
		if err := candidates.stage(artifact, []byte{byte(artifact.Candidate.ID.Slot)}); err != nil {
			t.Fatal(err)
		}
		candidates.observeNotarization(artifact.Candidate.ID, resolverTestSeal(t, simplex.NotarizeVote(artifact.Candidate.ID)))
	}

	hold(empty)
	if err := candidates.localFinalization(t.Context(), empty.Candidate.ID); !errors.Is(err, corestorage.ErrNotFound) {
		t.Fatalf("empty candidate without its block: err = %v, want ErrNotFound", err)
	}
	hold(block)
	if err := candidates.localFinalization(t.Context(), empty.Candidate.ID); err != nil {
		t.Fatal(err)
	}
}

// The deadline of a shared resolution counts from the caller that started it. A
// window that joins late must outlive it and ask again.
func TestWindowOutlivesAnOlderResolutionDeadline(t *testing.T) {
	for _, test := range []struct {
		name    string
		resolve func(context.Context, *sessionRuntime, simplex.Window, ton.BlockIDExt) error
	}{
		{
			name: "window base",
			resolve: func(ctx context.Context, runtime *sessionRuntime, window simplex.Window, _ ton.BlockIDExt) error {
				_, err := runtime.resolveWindowBase(ctx, window)

				return err
			},
		},
		{
			name: "window ancestry",
			resolve: func(ctx context.Context, runtime *sessionRuntime, window simplex.Window, block ton.BlockIDExt) error {
				return runtime.verifyWindowAncestry(ctx, window, &block)
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			config, privateKey := runtimeTestConfig(0x86, &runtimeTestJournal{})
			config.OverlayMembers = append(config.OverlayMembers, [32]byte{0xee})
			// An empty candidate has the state of its parent, which is known here.
			parent := simplex.CandidateID{Slot: 2, Hash: [32]byte{0x02}}
			artifact := nocopyEmptyArtifact(t, config, privateKey, parent)
			id := artifact.Candidate.ID
			wire := recoveryTestWire(t, config, artifact)
			notarization := runtimeTestCertificate(t, config.SessionID, privateKey, simplex.NotarizeVote(id))

			var available atomic.Bool
			network := newRuntimeTestNetwork()
			network.request = func(context.Context, CandidateRequest) (CandidateResponse, error) {
				if !available.Load() {
					return CandidateResponse{}, ErrCandidateUnavailable
				}

				return CandidateResponse{CandidateWire: wire, Notarization: notarization}, nil
			}
			state := runtimeTestState()
			state.Params.TargetRate = 10 * time.Millisecond
			state.Params.MaxLeaderWindowDesync = 1
			state.Params.CandidateResolveTimeout = 10 * time.Millisecond
			state.Params.CandidateResolveTimeoutCap = 200 * time.Millisecond
			session, err := PrepareSessionRuntime(t.Context(), config, state, RuntimeOptions{
				Storage: newRuntimeTestStorage(),
				Network: network,
				Backend: newRuntimeTestBackend(),
				Limits:  CandidateLimits{MaxBlockBytes: 1 << 20, MaxCollatedDataBytes: 1 << 20},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close()
			runtime := session.(*sessionRuntime)
			if err = runtime.Recover(t.Context(), runtimeTestStart()); err != nil {
				t.Fatal(err)
			}

			root := cell.BeginCell().EndCell()
			runtime.states.rememberValidatedState(parent, ResolvedState{State: &ChainState{
				shard: config.Shard,
				tips:  []ChainTip{{ID: artifact.Candidate.Block, State: root}},
				root:  root,
			}})

			owner := make(chan error, 1)
			go func() {
				_, err := runtime.candidates.resolveFinalization(t.Context(), id)
				available.Store(true)
				owner <- err
			}()

			windowCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			window := simplex.Window{Base: simplex.Parent(id), StartSlot: 4, EndSlot: 8}
			if err = test.resolve(windowCtx, runtime, window, artifact.Candidate.Block); err != nil {
				t.Fatalf("window gave up with its own deadline ahead: %v", err)
			}
			if err = <-owner; !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("older resolution ended with %v, want its deadline", err)
			}
		})
	}
}

// A window whose base or ancestry cannot be resolved costs this node that
// window. Consensus keeps voting, and the next window is served.
func TestUnresolvableWindowSkipsOnlyThatWindow(t *testing.T) {
	for _, name := range []string{"base", "ancestry"} {
		t.Run(name, func(t *testing.T) {
			backend := newRuntimeTestBackend()
			runtime, _ := prepareRuntimeTest(t, 0x87, newRuntimeTestStorage(), newRuntimeTestNetwork(), backend)
			defer runtime.Close()
			var logs runtimeTestLogBuffer
			logger := zerolog.New(&logs)
			runtime.log = &logger
			runtime.state.FinalizedBlock = &runtimeTestStart().Genesis[0]
			// The only overlay member does not have this candidate.
			missing := simplex.CandidateID{Slot: 99, Hash: [32]byte{0x99}}
			if name == "ancestry" {
				// The state of the base is known, so only the walk from it to the
				// finalized block asks for the candidate.
				runtime.states.rememberValidatedState(missing, ResolvedState{State: &ChainState{}})
			}

			runResult := make(chan error, 1)
			go func() { runResult <- runtime.Run(t.Context(), runtimeTestStart()) }()
			next := func(want uint32) {
				t.Helper()

				select {
				case window := <-backend.windows:
					if window.Window.StartSlot != want {
						t.Fatalf("leader window start = %d, want %d", window.Window.StartSlot, want)
					}
				case err := <-runResult:
					t.Fatalf("session stopped: %v", err)
				case <-time.After(5 * time.Second):
					t.Fatalf("leader window %d was not delivered", want)
				}
			}
			next(0)

			window := simplex.Window{
				Base:              simplex.Parent(missing),
				ObservedSlot:      100,
				StartSlot:         100,
				EndSlot:           104,
				ObservedAt:        time.Now(),
				FirstBlockTimeout: simplex.DefaultParams().FirstBlockTimeout,
			}
			runtime.HandleWindow(window)
			// The next window cancels this one, so let its own outcome come first.
			for deadline := time.Now().Add(5 * time.Second); !strings.Contains(logs.String(), "skipping window"); {
				select {
				case err := <-runResult:
					t.Fatalf("session stopped: %v", err)
				case <-time.After(5 * time.Millisecond):
				}
				if time.Now().After(deadline) {
					t.Fatal("the unresolvable window had no outcome")
				}
			}
			window.Base = simplex.Genesis()
			window.ObservedSlot, window.StartSlot, window.EndSlot = 104, 104, 108
			runtime.HandleWindow(window)
			next(104)
		})
	}
}
