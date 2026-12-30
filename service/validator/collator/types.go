package collator

import (
	"context"
	"errors"
	"math/big"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm"
	"github.com/xssnick/tonutils-go/tvm/cell"
	"github.com/xssnick/tonutils-go/tvm/tuple"

	"github.com/xssnick/gton/service/validator/groups"
	"github.com/xssnick/gton/service/validator/msgpool"
	"github.com/xssnick/gton/service/validator/simplex"
)

var (
	ErrInvalidInput         = errors.New("collator: invalid input")
	ErrUnsupported          = errors.New("collator: unsupported block")
	ErrSizeLimit            = errors.New("collator: candidate size limit exceeded")
	ErrCollatedRootNotFound = errors.New("collator: collated proof root not found")
	// ErrMandatoryDequeueOverflow ends a collation whose predecessor left more
	// already-processed own-shard queue entries than one block can dequeue. It
	// is deliberately not an ErrSizeLimit: that one is answered by a lower byte
	// ceiling, and this drain is not admission — there is nothing optional in it
	// to give up. See cleanupMandatoryDrain.
	ErrMandatoryDequeueOverflow = errors.New("collator: mandatory own-shard dequeue exceeds the block limits")
)

// collationParallelism is the total worker budget for independent Patricia and
// Merkle-proof branches. Small operations remain sequential inside tonutils.
const collationParallelism = 16

type PreviousBlock struct {
	ID ton.BlockIDExt
	// Block is required for a non-zerostate predecessor when
	// capFullCollatedData is active. Its state update binds ID.RootHash to
	// State in the collated proof set; a zerostate ID is bound directly to
	// State because there is no preceding block cell.
	Block *cell.Cell
	State *cell.Cell
	// OutQueueSize is storage-verified metadata required for a non-empty queue
	// when State does not store it.
	OutQueueSize *uint64
	// Proven marks State as a Merkle proof taken from the candidate's own
	// collated data rather than a full live tree. It is set exactly where that
	// substitution happens — proofBackedPredecessors and provenPredecessorStates
	// — and read where a full tree is required for something other than
	// continuing this candidate: a proof covers what the candidate's replay
	// reads and may stop at a pruned boundary anywhere else, so a proven state
	// must never be taken as a neighbour source (see loadExpectedNeighbors).
	// The field is process-local: PreviousBlock is not serialized, so nothing on
	// the wire can claim a narrow state is full.
	Proven bool
}

// MasterchainContext contains data verified against the state identified by ID.
// Its shard descriptor must admit Previous as a linear successor.
type MasterchainContext struct {
	ID        ton.BlockIDExt
	EndLT     uint64
	GenUtime  uint32
	VertSeqno uint32
	Config    *Config
	// OutMsgQueueInfo is the exact queue field of the state identified by ID.
	// Full-collated shard validation uses this already-authenticated state view
	// because the protocol does not duplicate the masterchain state proof in
	// CollatedData.
	OutMsgQueueInfo *cell.Cell
	// Groups is the immutable validator-group view derived from ID. The
	// candidate header session fields are taken from it rather than supplied
	// independently, so a stale session cannot be mixed with a newer state.
	Groups     *groups.Snapshot
	PrevBlocks tuple.Tuple
	Libraries  []*cell.Cell
}

type HeaderParams struct {
	GenUtime   uint32
	GenUtimeMS uint64
}

// Neighbor is the processed frontier of one topology neighbor, verified from
// the state of its Block. EndLT is recorded in dequeue descriptors when that
// neighbor already imported one of our outbound messages.
type Neighbor struct {
	Block     ton.BlockIDExt
	Shard     msgpool.ShardIdent
	EndLT     uint64
	Processed []tlb.ProcessedUptoRecord
	// OutMsgQueueInfo is the exact queue field authenticated by Block's state.
	// Semantic validation uses it to prove that every imported message existed
	// in its source queue. Full-collated validation additionally binds the same
	// field to the state proof exposed through CollatedProofs.
	OutMsgQueueInfo *cell.Cell
}

// FullCollatedProofRequest identifies the authenticated block and state proofs
// that the acquisition pipeline must materialize for non-masterchain
// neighbors. The collator already constructs predecessor and account-storage
// proofs itself.
type FullCollatedProofRequest struct {
	Previous  PreviousBlock
	Previous2 *PreviousBlock
	Neighbors []Neighbor
	// Internals is the exact acquired cut. It is retained so the proof provider
	// can bind every acquired envelope to the authenticated queue it traverses.
	Internals []*msgpool.InternalMessage
	// QueueScan is the greatest queue position the candidate may claim after
	// processing Internals. Proof providers traverse every neighbor queue up to
	// this boundary, including entries already covered by predecessor
	// ProcessedInfo: validators must see those entries before accepting the new
	// frontier even though the message pool correctly omits them from Internals.
	QueueScan *FullCollatedQueueScan
}

// FullCollatedQueueScan is the authenticated outbound-queue prefix required by
// semantic validation of one candidate ProcessedInfo update.
type FullCollatedQueueScan struct {
	Target msgpool.ShardIdent
	LT     uint64
	Hash   [32]byte
	// Budget caps how many queue entries the trace may visit per neighbour.
	// Zero means unbounded, which is what a scan bounded by an imported
	// message asks for: that prefix is exactly what the block consumed and is
	// owed in full.
	//
	// A drained claim is different. It says "everything below the reference lt
	// is processed" without a single message to show for it, and proving it
	// means walking every neighbour's whole prefix. The reference only makes
	// that claim when its own merger reached the end of the queues while
	// importing (collator.cpp: inbound_queues_empty_ = nb_out_msgs_->is_eof()),
	// so the walk is already paid for and the claim is free. Ours comes from
	// the message pool instead, so it can be made over a deep backlog the pool
	// simply did not see — measured on the stand as 3.4 MB of collated proof on
	// a block carrying 2.3 kB of content, which puts the block over the collated
	// limit before a single message can be admitted. The budget is what keeps
	// that claim to the case where it is cheap, which is the case where the
	// reference would have reached EOF too.
	Budget uint32
}

// FullCollatedProofs is what the provider returns: the proof roots, and whether
// the queue scan it was asked for reached the end of every neighbour's prefix
// within its budget. The collation may only claim the drained bound when it
// did — the claim and the proof that backs it have to be decided by one fact.
type FullCollatedProofs struct {
	Roots []*cell.Cell
	// ScanExhausted is meaningless unless the request carried a budgeted scan.
	ScanExhausted bool
}

// FullCollatedProofProvider supplies Merkle proofs for neighbor blocks and the
// queue-bearing state views used during collation. The deterministic core
// validates their shape and block-to-state bindings before serializing them.
type FullCollatedProofProvider interface {
	BuildFullCollatedProofs(context.Context, FullCollatedProofRequest) (FullCollatedProofs, error)
}

// AccountStorageStats is a content-addressed cache of account storage
// dictionaries used to update large account states incrementally.
type AccountStorageStats map[cell.Hash]*cell.Cell

// DispatchAccount identifies one account in the node-local dispatch policy.
// AccountID is the rewritten 256-bit account identifier used as a dispatch
// queue key.
type DispatchAccount struct {
	Workchain int32
	AccountID [32]byte
}

// DispatchPolicy contains the node-local controls for DispatchQueue selection and creation of new deferred messages.
// It is deliberately supplied with every request instead of being hidden in
// blockchain Config. The zero value disables the optional phase-2/phase-3
// passes and creation-time deferral; the mandatory first pass still takes one
// queued message per account.
type DispatchPolicy struct {
	AttemptIndex uint32

	DeferringEnabled       bool
	DeferMessagesAfter     uint32
	DeferOutQueueSizeLimit uint64

	Phase2MaxTotal        uint32
	Phase2MaxPerInitiator uint32
	Phase3MaxTotal        uint32
	Phase3MaxPerInitiator uint32
	// Phase3AdaptivePerInitiator selects the queue-size rule (10 at
	// <=256 messages, 2 at <=512, 1 at <=1500, otherwise 0). It cannot be
	// combined with an explicit Phase3MaxPerInitiator.
	Phase3AdaptivePerInitiator bool

	Whitelist    []DispatchAccount
	PriorityList []DispatchAccount
}

// ReferenceDispatchPolicy is the policy every collator is expected to run
// with. The zero DispatchPolicy turns deferring off and
// skips dispatch phases 2 and 3 entirely, which drains DispatchQueue at one
// message per account per block — a silently different message schedule from
// every other collator in the same shard. Candidate validation does not check
// the policy, so the divergence shows up as throughput and fairness rather than a
// rejected block; a composition root with no reason to deviate starts here.
func ReferenceDispatchPolicy() DispatchPolicy {
	return DispatchPolicy{
		DeferringEnabled:           true,
		DeferMessagesAfter:         10,
		DeferOutQueueSizeLimit:     2048,
		Phase2MaxTotal:             150,
		Phase2MaxPerInitiator:      20,
		Phase3MaxTotal:             150,
		Phase3AdaptivePerInitiator: true,
	}
}

// ShardRequest contains every state, epoch and session input used to build one
// shardchain block. BuildShard derives the topology transition, block
// references, sequence numbers, EndLt and load flags from these inputs.
type ShardRequest struct {
	// Shard is the explicit target because a parent predecessor does not say
	// which child is being built after a split.
	Shard    groups.ShardID
	Previous PreviousBlock
	// Previous2 is present only for the merge of two sibling shard states.
	Previous2   *PreviousBlock
	Masterchain MasterchainContext
	Header      HeaderParams
	// BeforeSplit is the decision verified from the current masterchain shard
	// descriptor. It marks this candidate and its next state as the final
	// parent block consumed by two child sessions.
	BeforeSplit bool

	RandSeed  [32]byte
	CreatedBy [32]byte

	Externals          []ExternalInput
	processedExternals [][32]byte
	// MaxExternalAttempts is the local work budget for TVM admission attempts.
	// It must be positive when Externals is non-empty. Messages past the budget
	// are reported as msgpool.ExternalSkippedLimit and remain retryable.
	MaxExternalAttempts int
	StorageStats        AccountStorageStats
	Dispatch            DispatchPolicy

	// Internals is the pool cut of inbound internal messages, taken as one
	// value so the slice and its completeness cannot come apart:
	// (EnqueuedLT, MsgHash)-ordered messages with exact queue envelope
	// cells, and the More flag marking a window cut short. The import phase
	// consumes it before externals. An incomplete window (More, or a nil cut
	// — queues never inspected) forces generated messages into the outbound
	// queue, as when inbound queues are not
	// drained: immediate delivery would advance the processed bound past
	// the unimported queue tail and lose it. A pageable cut is consumed in place:
	// BuildShard may append pages to Messages and clear More. It must have one
	// build owner and must not be used by concurrent builds; sequential retries
	// and rebuilds remain valid.
	Internals *msgpool.Cut

	// Neighbors contains the individual processed frontiers of the topology
	// neighbors. Keeping records grouped by owner is required for multishard
	// cleanup: one uncovered frontier must not stop scanning another neighbor.
	Neighbors []Neighbor
	// FullCollatedProofs is required when capFullCollatedData is active and a
	// non-masterchain neighbor is not one of the candidate predecessors.
	FullCollatedProofs FullCollatedProofProvider
	// NeighborShardEndLT resolves the registered end lt of the shard holding
	// an account prefix as of a record's masterchain seqno — the
	// shard end lt binding, clamped by the supplier to the states it
	// has, clamped to min(record seqno, Masterchain.ID.SeqNo).
	// Required for Neighbors and whenever a parent ProcessedUpto
	// record may cover a message generated outside that record's shard,
	// without it the coverage check cannot decide those messages.
	NeighborShardEndLT ShardEndLTSource
	// QueueCleanupUntil is the wall-clock instant out-queue cleanup stops at,
	// the port of C++ Collator::queue_cleanup_timeout_. Zero disables the
	// budget, which is what every deterministic entry point wants: BuildShard,
	// restore requests and the whole test surface leave it zero and reproduce
	// the pre-budget candidate byte for byte. Derive it with queueCleanupUntil.
	QueueCleanupUntil time.Time
	// InternalMsgUntil is the wall-clock instant the three internal message
	// phases — inbound internals, dispatch queue, generated messages — stop
	// admitting work at, the port of C++ Collator::internal_msg_timeout_. Zero
	// disables the budget under the same convention QueueCleanupUntil uses.
	// Derive it with internalMsgUntil.
	InternalMsgUntil time.Time
	// MaxTransactions, when non-zero, caps the transactions this block admits:
	// once reached the block counts as full for every phase below the hard
	// class. The producer sets it on the first slot of a leader window, where
	// the committee's time to notarize is what bounds the block rather than the
	// byte limits; see firstSlotTransactions. Zero, the deterministic default,
	// leaves the block bounded by its limits alone.
	MaxTransactions uint32
	// PaceBudget bounds local active collation work, excluding acquisition and
	// waiting for external messages. PaceFinishReserve leaves room for queue
	// closure, proofs and serialization after admission stops. Zero disables
	// this local policy; protocol limits and the build context remain unchanged.
	PaceBudget        time.Duration
	PaceFinishReserve time.Duration

	accountPrewarmer AccountPrewarmer
	assembly         *candidateAssemblyDurations
	// internalWaveWorkers overrides the worker count of the internal, external
	// and generated message waves; see collation.internalWaveParallelism. Tests
	// use it to compare the sequential loop, inline waves and concurrent waves.
	internalWaveWorkers int

	// successor is the door through which this build hands its result to the
	// next slot before serializing it. Installed by the acquisition layer, which
	// is the only party that knows the chain the handoff has to carry; nil
	// everywhere else, and a nil port is what keeps every deterministic entry
	// point on the sequential path.
	successor *successorPort
}

// MasterRequest contains the previous masterchain state and the deterministic
// inputs selected for one masterchain block. Each ShardTop binds an exact
// TopBlockDescr selected by the acquisition pipeline to the transition that
// the builder validates and applies atomically.
type MasterRequest struct {
	Previous              PreviousBlock
	Config                *Config
	Groups                *groups.Snapshot
	Header                HeaderParams
	GlobalBalance         GlobalBalanceCalculator
	previousGlobalBalance *big.Int

	RandSeed  [32]byte
	CreatedBy [32]byte

	Externals           []ExternalInput
	processedExternals  [][32]byte
	MaxExternalAttempts int
	// SkipExternals builds the block without external messages, whatever the
	// pool offers. See overdueMasterSkips.
	SkipExternals bool
	StorageStats  AccountStorageStats
	Dispatch      DispatchPolicy
	// Internals follows ShardRequest.Internals' completeness and single-owner
	// paging contract. BuildMaster may materialize its continuation in place.
	Internals          *msgpool.Cut
	Neighbors          []Neighbor
	NeighborShardEndLT ShardEndLTSource
	// FullCollatedProofs supplies the post-transition shard-neighbor block and
	// state proofs when capFullCollatedData is active. The masterchain
	// predecessor state is already authenticated by Previous.
	FullCollatedProofs FullCollatedProofProvider
	// QueueCleanupUntil bounds out-queue cleanup exactly as the shardchain
	// field does. Masterchain builds carry no external wait, so the derivation
	// gives them a quarter of the remaining soft budget.
	QueueCleanupUntil time.Time
	// InternalMsgUntil bounds the internal message phases exactly as the
	// shardchain field does; with no external wait the derivation gives the
	// masterchain half of the remaining soft budget.
	InternalMsgUntil time.Time

	ShardTops []ShardTop

	accountPrewarmer AccountPrewarmer
	assembly         *candidateAssemblyDurations
}

// CandidateTransitionVerifier closes the semantic validation boundary that
// needs acquisition-verified neighbor queues and auxiliary states. A
// successful implementation must replay transactions and derive account,
// message, queue, processed-frontier, library and dynamic value-flow changes;
// when CandidateTransition.FullCollatedData is set, it must also require every
// acquisition-verified non-masterchain neighbor queue to be covered by the
// collated proof set. The structural core never treats an absent verifier as
// success.
type CandidateTransitionVerifier interface {
	VerifyCandidateTransition(context.Context, CandidateTransition) error
}

// CollatedProofView exposes the virtual roots already authenticated by the
// structural verifier. Returned cells are immutable views and must not be
// modified by semantic replay.
type CollatedProofView interface {
	Full() bool
	StateRoot(ton.BlockIDExt) (*cell.Cell, error)
	AccountStorageRoot(cell.Hash) (*cell.Cell, error)
}

// CandidateTransition binds a candidate to the exact predecessor and epoch
// inputs already checked by the deterministic core. Masterchain is present for
// shard candidates; ShardTops are present for masterchain candidates.
type CandidateTransition struct {
	Config           *Config
	Previous         PreviousBlock
	Previous2        *PreviousBlock
	Masterchain      *MasterchainContext
	ShardTops        []ShardTop
	Neighbors        []Neighbor
	Candidate        *Candidate
	FullCollatedData bool
	CollatedProofs   CollatedProofView
	// NeighborShardEndLT is the state-acquisition implementation of the
	// shard end lt query. It is required whenever a
	// ProcessedUpto record covers a message generated outside its owner shard.
	NeighborShardEndLT ShardEndLTSource

	// prepared is populated only by the structural verifier. It lets the
	// production semantic verifier reuse the already decoded candidate and
	// effective predecessor (including split/merge normalization) without a
	// second BOC parse on the validation hot path.
	prepared *preparedCandidateTransition
}

type preparedCandidateTransition struct {
	candidate     *verifiedCandidate
	previous      *tlb.ShardStateUnsplit
	minimumBurned tlb.CurrencyCollection
	// previousStats and previousInfo are the predecessor statistics and block
	// info the masterchain structural pass already decoded. They are nil on the
	// shard path; a masterchain semantic transition requires both.
	previousStats *tlb.ShardStateStats
	previousInfo  *tlb.McStateExtraBlockInfo
}

// ShardVerificationRequest contains the authenticated context and semantic
// verifier required for a complete shard candidate decision.
type ShardVerificationRequest struct {
	Previous  PreviousBlock
	Previous2 *PreviousBlock

	Masterchain MasterchainContext
	Neighbors   []Neighbor
	// NeighborShardEndLT must be derived from the authenticated masterchain
	// history used to acquire Neighbors.
	NeighborShardEndLT ShardEndLTSource
	Semantics          CandidateTransitionVerifier
	Candidate          *Candidate
}

// MasterVerificationRequest contains the deterministic inputs required to
// validate a masterchain candidate. ShardTops are supplied only after the
// acquisition pipeline has verified their proof chains and signatures; this
// core binds those exact descriptors and creator lists to the candidate.
type MasterVerificationRequest struct {
	Previous      PreviousBlock
	Config        *Config
	Groups        *groups.Snapshot
	GlobalBalance GlobalBalanceCalculator

	ShardTops []ShardTop
	Neighbors []Neighbor
	// NeighborShardEndLT must be derived from authenticated masterchain state.
	NeighborShardEndLT ShardEndLTSource
	Semantics          CandidateTransitionVerifier
	Candidate          *Candidate
}

// acquiredPredecessorState is a predecessor state parse together with the exact
// root it was parsed from. The root is what makes the plumbing assertion on the
// receiving side a real one: a state carries no identity of its own — two
// forks at the same sequence number in the same shard produce states that agree
// on every field the verifier could compare — while the tree it came from is
// the very cell the rest of verification runs against, and can be compared to
// it by pointer.
type acquiredPredecessorState struct {
	root  *cell.Cell
	state tlb.ShardStateUnsplit
}

// internalsIncomplete reports whether the inbound window is not fully
// drained — a cut short window or no cut at all.
func (r *ShardRequest) internalsIncomplete() bool {
	return r.Internals == nil || r.Internals.More
}

type collationRequest struct {
	previous  PreviousBlock
	previous2 *PreviousBlock
	header    HeaderParams

	randSeed  [32]byte
	createdBy [32]byte

	externals           []ExternalInput
	processedExternals  [][32]byte
	maxExternalAttempts int
	storageStats        AccountStorageStats
	dispatch            DispatchPolicy
	internals           *msgpool.Cut
	neighbors           []Neighbor
	neighborShardEndLT  ShardEndLTSource
	fullCollatedProofs  FullCollatedProofProvider
	// queueCleanupUntil bounds out-queue cleanup in wall-clock time. Zero
	// leaves the budget inert, which is what every deterministic entry point
	// relies on; see queueCleanupUntil for the derivation.
	queueCleanupUntil time.Time
	// internalMsgUntil bounds the inbound-internal, dispatch-queue and
	// generated-message phases in wall-clock time. Zero leaves the budget
	// inert; see internalMsgUntil for the derivation.
	internalMsgUntil time.Time
	// maxTransactions is ShardRequest.MaxTransactions, carried through. A
	// masterchain build leaves it zero.
	maxTransactions  uint32
	accountPrewarmer AccountPrewarmer
	assembly         *candidateAssemblyDurations
	// internalWaveWorkers is ShardRequest's message-wave override, carried
	// through. A masterchain build leaves it zero.
	internalWaveWorkers int
	// successor is ShardRequest's port, carried through. A masterchain build
	// leaves it nil: its external source is a snapshot taken when the build
	// opens and its phase budgets are measured from its own start, so a
	// masterchain successor started early would admit a different set of
	// messages rather than the same set sooner.
	successor *successorPort
}

func shardCollationRequest(req ShardRequest) collationRequest {
	return collationRequest{
		previous:            req.Previous,
		previous2:           req.Previous2,
		header:              req.Header,
		randSeed:            req.RandSeed,
		createdBy:           req.CreatedBy,
		externals:           req.Externals,
		processedExternals:  req.processedExternals,
		maxExternalAttempts: req.MaxExternalAttempts,
		storageStats:        req.StorageStats,
		dispatch:            req.Dispatch,
		internals:           req.Internals,
		neighbors:           req.Neighbors,
		neighborShardEndLT:  req.NeighborShardEndLT,
		fullCollatedProofs:  req.FullCollatedProofs,
		queueCleanupUntil:   req.QueueCleanupUntil,
		internalMsgUntil:    req.InternalMsgUntil,
		maxTransactions:     req.MaxTransactions,
		accountPrewarmer:    req.accountPrewarmer,
		assembly:            req.assembly,
		internalWaveWorkers: req.internalWaveWorkers,
		successor:           req.successor,
	}
}

func masterCollationRequest(req MasterRequest) collationRequest {
	return collationRequest{
		previous:            req.Previous,
		header:              req.Header,
		randSeed:            req.RandSeed,
		createdBy:           req.CreatedBy,
		externals:           req.Externals,
		processedExternals:  req.processedExternals,
		maxExternalAttempts: req.MaxExternalAttempts,
		storageStats:        req.StorageStats,
		dispatch:            req.Dispatch,
		internals:           req.Internals,
		neighbors:           req.Neighbors,
		neighborShardEndLT:  req.NeighborShardEndLT,
		fullCollatedProofs:  req.FullCollatedProofs,
		queueCleanupUntil:   req.QueueCleanupUntil,
		internalMsgUntil:    req.InternalMsgUntil,
		accountPrewarmer:    req.accountPrewarmer,
		assembly:            req.assembly,
	}
}

func (r *collationRequest) internalMessages() []*msgpool.InternalMessage {
	if r.internals == nil {
		return nil
	}
	return r.internals.Messages
}

func (r *collationRequest) internalsIncomplete() bool {
	return r.internals == nil || r.internals.More
}

// ExternalInput binds a prepared message to the exact pool generation that
// selected it. Candidate.Externals can therefore be passed directly to
// msgpool.Pool.Complete without a hash-based reconciliation step.
type ExternalInput struct {
	Ref            msgpool.ExternalRef
	message        *tvm.PreparedMessage
	normalizedHash [32]byte
	priority       int
}

// NewExternalInput prepares one immutable pool snapshot for collation.
func NewExternalInput(snapshot msgpool.ExternalSnapshot) (ExternalInput, error) {
	prepared, err := tvm.PrepareMessage(snapshot.Root())
	if err != nil {
		return ExternalInput{}, err
	}

	return ExternalInput{
		Ref:            snapshot.Reference(),
		message:        prepared,
		normalizedHash: snapshot.NormalizedHash(),
		priority:       snapshot.Priority(),
	}, nil
}

type LoadClass uint8

const (
	LoadUnderload LoadClass = iota
	LoadNormal
	LoadSoft
	LoadMedium
	LoadHard
)

type Stats struct {
	// PaceElapsed includes the local build body and serialization, but not
	// acquisition or explicit external waits. PaceTail starts when paced
	// admission closes (before speculative workers join), or at finalization
	// for a build which did not hit its pace budget. These are local timings,
	// not protocol data. Zero means pacing was disabled.
	PaceElapsed              time.Duration
	PaceTail                 time.Duration
	PaceLimited              bool
	Transactions             uint32
	ExternalAttempts         uint32
	ExternalIncluded         uint32
	ExternalInvalid          uint32
	ExternalNotAccepted      uint32
	ExternalSkippedLimit     uint32
	ExternalSkippedDuplicate uint32
	ExternalBatches          uint32
	ExternalWait             time.Duration
	ExternalStop             ExternalStopReason
	InternalsImported        uint32
	InternalsSkipped         uint32
	// ImmediateMessages counts msg_import_imm: a message this block generated
	// and delivered inside itself, because its destination is in this shard.
	// It is neither an external nor an imported internal, so both of those
	// counters are blind to it — and in a network of one shard it is nearly
	// every message there is, which is what made a full block read as empty
	// on the produced-contents panel.
	ImmediateMessages uint32
	// InternalsSpeculated counts inbound internal transactions that were
	// emulated ahead of their admission by the wave executor, and
	// InternalsDiscarded those among them the block turned out to have no room
	// for, whose work was thrown away. They describe the producer's scheduling
	// and nothing about the block: a sequential run reports zero for both and
	// produces the same block.
	InternalsSpeculated uint32
	InternalsDiscarded  uint32
	// InternalsChained counts the speculated transactions a worker started
	// straight off their in-wave predecessor's emulated post-state instead of
	// waiting for that predecessor to retire. Like the two above it describes
	// scheduling, not the block.
	InternalsChained uint32
	// CollationAttempts is how many passes through the collator this block took,
	// counting the one that produced it: 1 for a block that fit at once, more
	// for one rebuilt after a failed attempt under retryCollation's escalating
	// concessions. The block itself is indistinguishable from one that was built
	// at once, and every value above 1 cost the slot a full rebuild.
	CollationAttempts  uint32
	ImmediateDelivered uint32
	NewMessages        uint32
	EnqueuedMessages   uint32
	DeferredMessages   uint32
	DispatchedMessages uint32
	GasUsed            uint64
	EndLT              uint64
	OutQueueSize       uint64
	QueueCleaned       uint32
	QueueCleanupStop   CleanupStopReason
	// InternalMsgTimeouts counts the internal phases that stopped admitting work
	// because the ported internal_msg_timeout_ had passed rather than because a
	// limit axis filled. Non-zero means the block was truncated by wall clock,
	// which is a legal published block on both sides but the only signal that it
	// happened.
	InternalMsgTimeouts uint32
	Load                LoadClass
	OverloadReason      OverloadReason

	// ProcessedScanTraceError is empty on every healthy block. It is set when
	// traceProcessedQueueValidationClosure could not finish replaying the
	// validator's predecessor-queue scan, which leaves the collated proof short
	// of what a proof-backed validator will open. The block still ships — see
	// that function for why refusing to ship is worse — but it is very likely
	// to be rejected, and this carries the real reason, which the rejection
	// itself will not.
	ProcessedScanTraceError string
}

// CleanupStopReason records why out-queue cleanup stopped. It is local
// observability state, not block data: a partially cleaned ordinary block is
// legal on both sides (see queueCleanupUntil), so nothing downstream can tell
// these apart from the block alone. C++ carries the same information as two
// LOG(WARNING) lines and stats_.msg_queue_cleaned.
type CleanupStopReason uint8

const (
	// CleanupStopExhausted is the normal end: every neighbor's frontier ran out
	// of entries or hit its first undelivered message.
	CleanupStopExhausted CleanupStopReason = iota
	CleanupStopBlockFull
	CleanupStopBudget
	cleanupStopReasonCount
)

func (r CleanupStopReason) String() string {
	switch r {
	case CleanupStopExhausted:
		return "exhausted"
	case CleanupStopBlockFull:
		return "block_full"
	case CleanupStopBudget:
		return "budget"
	default:
		return "unknown"
	}
}

// OverloadReason records why a collation set the overload bit that eventually
// makes a shard want to split. It is local observability state, not block data:
// the bit itself travels in the state, its cause does not.
type OverloadReason uint8

const (
	OverloadNone OverloadReason = iota
	// OverloadBlockLimit is a block-limit axis at or above its soft threshold.
	// It also covers the reference node's separate "long dispatch queue
	// processing" cause, which has no flag of its own here: reaching the
	// dispatch total limit raises the peak load class to soft instead.
	OverloadBlockLimit
	// OverloadForceSplitQueue is the outbound queue reaching the force-split
	// size while the block itself was not overloaded.
	OverloadForceSplitQueue
	// OverloadLongCollation is a CPU-bound collation: the block stayed under
	// every limit but took too long to build.
	OverloadLongCollation
)

func (r OverloadReason) String() string {
	switch r {
	case OverloadNone:
		return "none"
	case OverloadBlockLimit:
		return "block_limit"
	case OverloadForceSplitQueue:
		return "force_split_queue"
	case OverloadLongCollation:
		return "long_collation"
	default:
		return "unknown"
	}
}

// ExternalStopReason records why a live shard collation stopped consuming
// ready external messages. It is local observability state, not block data.
type ExternalStopReason uint8

const (
	ExternalStopUnknown ExternalStopReason = iota
	ExternalStopReadyDrained
	ExternalStopSoftLimit
	ExternalStopDeadline
	ExternalStopAttemptLimit
	// ExternalStopQueueBrake is a phase that ended while the outbound-queue
	// brake (skipExternalsQueueSize) was closed. The stop the phase would
	// otherwise report — drained or deadline — is true but useless then: the
	// intake was refusing every ordinary message, and only high-priority ones
	// could enter the block. This reason is what makes a load period where
	// blocks carry few or no externals attributable from the stop metric alone,
	// instead of reading as ordinary slot-boundary deadlines the way it did on
	// the test stand.
	ExternalStopQueueBrake
	// ExternalStopLoaded is a phase that did not wait for the slot boundary
	// because the block was already past the soft limit — full, in the
	// reference's sense: it had work to ship and shipped it. See
	// buildShardReadyAttempt.
	ExternalStopLoaded
	// ExternalStopSkipped is a phase that never started because an overdue
	// masterchain block was drawn to go without external messages.
	ExternalStopSkipped
)

func (r ExternalStopReason) String() string {
	switch r {
	case ExternalStopReadyDrained:
		return "ready_drained"
	case ExternalStopSoftLimit:
		return "soft_limit"
	case ExternalStopDeadline:
		return "deadline"
	case ExternalStopAttemptLimit:
		return "attempt_limit"
	case ExternalStopQueueBrake:
		return "queue_brake"
	case ExternalStopSkipped:
		return "skipped"
	case ExternalStopLoaded:
		return "loaded"
	default:
		return "unknown"
	}
}

type Candidate struct {
	ID               ton.BlockIDExt
	CreatedBy        [32]byte
	BlockBOC         []byte
	CollatedData     []byte
	CollatedFileHash [32]byte
	State            *cell.Cell
	StateUpdate      *cell.Cell
	StorageStats     AccountStorageStats

	Externals          []msgpool.ExternalFeedback
	processedExternals [][32]byte
	Stats              Stats

	// failedAttempts is what ended each collation attempt before the one that
	// produced this block. The reports read it; nothing about the block depends
	// on it.
	failedAttempts []error

	// prepared is the broadcast payload of this candidate, compressed in the
	// background from the roots the build produced. It is set only by the
	// canonical build path; a Pipeline that returns a Candidate of its own
	// leaves it nil and its candidate is serialized from the BOCs as before.
	prepared *simplex.PreparedCandidate

	// provenance binds every mutable field an optimization capsule depends on
	// to the exact values the complete Builder entry point produced. A Pipeline
	// may decorate the canonical builder and return the same Candidate pointer,
	// so an unexported flag alone is not provenance: the exported fields can
	// have changed while the flag survives. Service checks this seal at the
	// public Pipeline boundary before retaining prepared or built.
	provenance *candidateProvenance

	// built is the derivation finish() already performed for this block: its
	// parsed root, the header's start logical time, the successor state's
	// generation time and the predecessor states the update was built over.
	// The field is unexported so that only the canonical build path can claim
	// it — a Pipeline implemented outside this package returns a Candidate with
	// no capsule, and its block is committed by replaying the bytes, which is
	// genuine work there. See candidate_built_commit.go.
	built *builtCandidate

	// digested records that ID.FileHash and CollatedFileHash are the digests
	// finish() computed from these very BlockBOC and CollatedData buffers, in
	// the same composite literal that carries them. Nothing between there and
	// the signature touches either slice, so re-deriving the two digests to
	// compare them with themselves is a megabyte of sha256 that can only fail
	// on local memory corruption.
	//
	// It is separate from built, which may legitimately be nil for a build whose
	// predecessor list a capsule cannot describe, and it is unexported for the
	// same reason built is: a Pipeline supplied from outside this package
	// returns a Candidate whose hashes this process did not compute, and there
	// the comparison is the only thing standing between a mis-serialized block
	// and a signature over an ID nobody else will reproduce.
	digested bool
}

// Builder carries no state a candidate depends on and may build independent
// candidates concurrently.
type Builder struct {
	machine  *tvm.TVM
	software tlb.GlobalVersion

	// readSetCells is how many cells the last finished build recorded. It sizes
	// the next build's recorder, which otherwise reaches six figures of cells
	// from sixteen slots per shard by doubling, reallocating and rehashing at
	// every step. Consecutive blocks of one chain read the same order of
	// magnitude, and a wrong estimate only costs the growth it failed to avoid,
	// so this is a hint and nothing reads it for anything else.
	//
	// Indexed by chain, as are the three below: one Builder serves every chain
	// the node collates, interleaved, and a build sized from the other chain's
	// figures presizes megabytes of tables it never fills or grows its own by
	// doubling. On the collator benchmarks a heavy shard build recorded 12,599
	// cells and walked 11,189 storage cells, a light masterchain build 3,447
	// and 146.
	readSetCells [metricChainCount]atomic.Int64

	// The three below are the same idea for the other scratch structures a build
	// fills, and they are separate counters because the read count does not
	// predict any of them. Measured over four mainnet block shapes the storage
	// walk's populations were 0.57-0.85 of the read set and the update memo's was
	// 0.27-0.50 of it, so the read hint sizes them anywhere from a fifth to three
	// times over — and over-sizing here is megabytes per block, since a slot in
	// these tables drags 40 to 56 bytes of entry with it. Each population is
	// steady from block to block in its own right, which is what makes the
	// previous build the right ruler for it.
	//
	// CAPACITY ONLY — these are integers, deliberately. Nothing that holds cells
	// may be carried from one build to the next: the proof arena hands out
	// interior pointers that become cells of the produced block and of the
	// collated data a background goroutine is still serializing, so a reused
	// buffer aliases one block's proof into the next one's.
	storageCells      [metricChainCount]atomic.Int64
	storageProofCells [metricChainCount]atomic.Int64
	updateMemoCells   [metricChainCount]atomic.Int64
	// neighborProofBytes is what the last build's neighbour proofs serialized
	// to, per shard the build was for. The next build of that shard charges it
	// against the collated budget before it has walked anything, because the
	// walk that produces the real number runs after the block has decided what
	// to import.
	//
	// Keyed by shard rather than chain, because this one is not a capacity: it
	// is charged against a limit, and one Builder serves every chain the node
	// collates, interleaved. On the stand that is the masterchain and one
	// shard, 3,416 chain switches in a day, with neighbour proofs of 3 kB on
	// the masterchain against a p90 of 339 kB and a maximum of 2.7 MB on the
	// shard. A single figure would have let a backed-up shard's proof close
	// the next masterchain block before its first message (collated limits on
	// this network are the block's byte band, medium at 768 kB), and let every
	// masterchain build reset the shard's charge to a few kB right before the
	// backlog build the charge exists for.
	neighborProofMu    sync.Mutex
	neighborProofBytes map[msgpool.ShardIdent]int64
}

// NewBuilder creates a candidate builder backed by a prepared TVM instance.
func NewBuilder(machine *tvm.TVM, software tlb.GlobalVersion) *Builder {
	return &Builder{machine: machine, software: software}
}

func (b *Builder) readSetHint(chain MetricChain) int {
	return int(b.readSetCells[chain].Load())
}

// storageHints sizes the next build's storage stat: how many distinct ordinary
// cells it walked and how many cells its proofs held outside the read set. For
// a block with a compact state update the second figure is the cell count of
// the update's right-side stat, which stands where the proof set does.
func (b *Builder) storageHints(chain MetricChain) (cells, proofCells int) {
	return int(b.storageCells[chain].Load()), int(b.storageProofCells[chain].Load())
}

// updateMemoMaxPresizedCells bounds what the memo hint asks for, so a figure
// wrong by orders of magnitude sizes a bounded table rather than an arbitrary
// one — the same ceiling readSetMaxPresizedCells, storageSeenMaxPresizedCells
// and proofSeenMaxPresizedCells carry for their own structures.
//
// What it protects against is specific to this hint. The walk it sizes used to
// be sized from rs.Size(), the count of cells the build in front of it had just
// read: an over-estimate, but one that could not exceed the block being built.
// The hint replaces that bound with a number carried over from the previous
// build of the chain, and the shards of one chain share it, so a backed-up
// shard's memo can size the next build of an idle one. This is what stops that
// from becoming an allocation nothing in the current block justifies.
const updateMemoMaxPresizedCells = 1 << 20

// updateMemoHint sizes the memo the next state update's destination walk fills.
// An eighth is added because the walk grows its entry array by doubling, so
// landing just under costs a copy of everything memoised so far, while landing
// an eighth over costs an eighth of one array.
func (b *Builder) updateMemoHint(chain MetricChain) int {
	if b == nil {
		return 0
	}
	cells := int(b.updateMemoCells[chain].Load())
	if cells > updateMemoMaxPresizedCells {
		cells = updateMemoMaxPresizedCells
	}
	hint := cells + cells/8
	if hint > updateMemoMaxPresizedCells {
		hint = updateMemoMaxPresizedCells
	}
	return hint
}

// neighborProofHint is the collated charge a build of shard carries for its
// neighbour proofs before it has built them. It is deliberately generous: the
// walk that produces the real number runs at the end, so an under-charge lets
// the block admit work it then cannot prove within the limit and pays for it
// with a size-limit rebuild, while an over-charge costs only a little admitted
// work on one block and corrects itself on the next. A shard this Builder has
// not finished a build for yet — a fresh process, or the first block after a
// split or merge — charges nothing.
func (b *Builder) neighborProofHint(shard msgpool.ShardIdent) int {
	if b == nil {
		return 0
	}
	b.neighborProofMu.Lock()
	bytes := int(b.neighborProofBytes[shard])
	b.neighborProofMu.Unlock()
	if bytes <= 0 {
		return 0
	}
	return bytes + bytes/4
}

func (b *Builder) observeNeighborProofBytes(shard msgpool.ShardIdent, size int) {
	if b == nil || size < 0 {
		return
	}
	b.neighborProofMu.Lock()
	if b.neighborProofBytes == nil {
		b.neighborProofBytes = make(map[msgpool.ShardIdent]int64)
	}
	b.neighborProofBytes[shard] = int64(size)
	b.neighborProofMu.Unlock()
}

// observeBuildSizes records what a finished build measured, for the next one to
// size against. Only a build that produced a candidate reports, so a run
// abandoned part-way cannot shrink the next recorder to the size it stopped at.
//
// All four are written unconditionally, because they are one observation of one
// build rather than four running maxima. A build that legitimately reports zero
// for a field is reporting that the structure behind it was not filled, and the
// next build is better sized from that than from a figure left behind by a build
// two ago: a zero costs the ordinary lazy growth, which is what every one of
// these structures did before there were hints at all.
func (b *Builder) observeBuildSizes(chain MetricChain, readSetCells, storageCells, storageProofCells, updateMemoCells int) {
	b.readSetCells[chain].Store(int64(readSetCells))
	b.storageCells[chain].Store(int64(storageCells))
	b.storageProofCells[chain].Store(int64(storageProofCells))
	b.updateMemoCells[chain].Store(int64(updateMemoCells))
}
