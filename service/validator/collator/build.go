package collator

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xssnick/tonutils-go/address"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm"
	"github.com/xssnick/tonutils-go/tvm/cell"

	"github.com/xssnick/gton/service/validator/groups"
	"github.com/xssnick/gton/service/validator/msgpool"
	"github.com/xssnick/gton/service/validator/simplex"
)

const (
	capCreateStats          = uint64(1 << 1)
	capBounceMsgBody        = uint64(1 << 2)
	capReportVersion        = uint64(1 << 3)
	capShortDequeue         = uint64(1 << 5)
	capStoreOutMsgQueueSize = uint64(1 << 6)
	capMsgMetadata          = uint64(1 << 7)
	capDeferMessages        = uint64(1 << 8)
	capFullCollatedData     = groups.CapFullCollatedData
	logicalTimeAlignment    = uint64(1_000_000)
	maxOutMsgQueueSize      = uint64(1<<48 - 1)
	candidateBOCHeadroom    = uint64(32)
	consensusExtraDataTag   = uint64(0x638eb292)
)

const supportedSoftwareVersion = uint32(19)

// SupportedSoftware reports the block software version and capabilities this
// builder emits. The list is part of the protocol contract: a capability
// claimed here must actually be honoured by collation, and one that is honoured
// but not claimed makes the block unacceptable to peers.
func SupportedSoftware() tlb.GlobalVersion {
	return tlb.GlobalVersion{
		Version: supportedSoftwareVersion,
		Capabilities: capCreateStats | capBounceMsgBody | capReportVersion |
			capShortDequeue | capStoreOutMsgQueueSize | capMsgMetadata |
			capDeferMessages | capFullCollatedData,
	}
}

type collation struct {
	// Wave state owns the reusable plan arenas, dependency indexes and worker
	// pools for inbound internals, externals and generated messages.
	waves          waveState
	externalWaves  externalWaveState
	generatedWaves generatedWaveState
	admission      admissionPace
	// treeReadVisited is recordCellTreeReads' hash dedup set, kept across roots
	// rather than allocated for every transaction action list and message. The
	// retire goroutine owns both scratch sets.
	treeReadVisited   map[cell.Hash]struct{}
	treeSafetyVisited map[*cell.Cell]struct{}

	ctx      context.Context
	builder  *Builder
	req      collationRequest
	header   tlb.BlockHeader
	shard    msgpool.ShardIdent
	topology shardTopology
	config   *Config
	master   *masterCollation

	usage               *cell.ReadSet
	shardEndLT          *shardEndLTResolver
	oldRoot             *cell.Cell
	oldState            tlb.ShardStateUnsplit
	oldStats            tlb.ShardStateStats
	accountSources      [2]predecessorAccountSource
	dispatchSources     [2]predecessorDispatchSource
	dispatchSourceCount int
	blockCtx            *tvm.BlockContext
	limits              *blockLimitStatus
	hardLTDelta         uint64
	peakLoad            LoadClass
	queueSize           uint64
	// mediumMark raises this block's full mark from the soft boundary to the
	// medium one. See escalateToMediumMark.
	mediumMark bool
	// blockFullTimeout records that blockFull was latched by the internal
	// message timeout rather than by a limit, which is the one reason a raised
	// mark may not clear.
	blockFullTimeout bool
	// internalsCursor is the index of the first inbound internal this block has
	// not imported, so a later pass can resume the queue's canonical order
	// exactly where the first one stopped.
	internalsCursor int
	// toppedUp makes the top-up one-shot; see topUpInternals.
	toppedUp     bool
	oldQueueSize uint64
	queueOps     uint64
	dispatchOps  uint64
	inDescr      descriptorBatch
	outDescr     descriptorBatch

	accounts *tlb.ShardAccountsAugDict
	// accountMutationDiff is the exact closure captured by the one final
	// ShardAccounts bulk write. A destroyed account keeps this nil because its
	// later individual delete cannot be composed with that receipt without
	// retaining an intermediate Patricia shape; the post-state closure then uses
	// the canonical full diff for that rare block.
	accountMutationDiff *cell.AugmentedDictionaryDiff
	oldOutQueue         *tlb.OutMsgQueueAugDict
	outQueue            *tlb.OutMsgQueueAugDict
	// Queue mutations are accumulated by kind. Switching from adds to deletes
	// or back flushes the older kind first, so observation order stays the same
	// as the former per-entry mutations while runs of one kind share a descent.
	queuePendingAdd         []queuePendingAdd
	queuePendingAddEntries  []cell.AugmentedBytesEntry
	queuePendingAddSet      map[msgpool.QueueKey]struct{}
	queuePendingDelete      []msgpool.QueueKey
	queuePendingDeleteViews [][]byte
	queuePendingDeleteSet   map[msgpool.QueueKey]struct{}
	processed               *cell.Dictionary
	processedMinMC          uint32
	inMessages              *tlb.InMsgDescrAugDict
	outMessages             *tlb.OutMsgDescrAugDict
	accountBlocks           *tlb.ShardAccountBlocksAugDict
	oldDispatchQueue        *tlb.DispatchQueueAugDict
	oldDispatchAccounts     map[[32]byte]*tlb.AccountDispatchQueue
	dispatchQueue           *tlb.DispatchQueueAugDict
	dispatchChanged         map[[32]byte]struct{}

	lanes map[[32]byte]*accountLane
	// accountStorageProofs holds one traced storage-stat proof builder per
	// initial dictionary hash, shared by every account that binds it. See
	// sharedAccountStorageProof for why the sharing is what makes the emitted
	// proof serve all of them.
	accountStorageProofs map[cell.Hash]*accountStorageProof
	accountSiblings      *accountSiblingPrefetch
	new                  newMessageHeap
	prewarmedAccounts    map[prewarmAccountKey]struct{}

	senderGenerated              map[[32]byte]uint32
	lastDispatchEmitted          map[[32]byte]uint64
	unprocessedDeferred          map[[32]byte]uint32
	pendingDispatchMessages      uint64
	haveUnprocessedDispatchQueue bool

	// lastProcLT and lastProcHash track the newest processed inbound internal
	// message (queue imports and immediate deliveries) for the ProcessedUpto
	// bound; blockFull records that the normal limit class stopped inbound
	// processing, forcing the remaining generated messages into the queue.
	lastProcLT   uint64
	lastProcHash [32]byte
	blockFull    bool
	// processedClaim is the (lt, hash) bound updateProcessedInfo wrote into the
	// candidate's ProcessedInfo, and processedClaimed says the dictionary moved
	// because of it. Only the validation-closure replay reads them: the scan a
	// validator runs over the predecessor outbound queue is bounded by exactly
	// this pair, so the proof has to be widened to exactly this pair.
	processedClaim   semanticMessageBound
	processedClaimed bool
	// enqueueOnlyLatched is the reference's enqueue_only flag for generated
	// messages: per block and only ever raised (collator.cpp:4843-4860). Every
	// new-message pass ORs it in. It is separate from blockFull on purpose:
	// blockFull is a limit latch that escalateToMediumMark legitimately clears
	// so a backlogged block keeps delivering — but a pass that already
	// ENQUEUED a self-directed message has fixed that message's lt in the
	// outbound queue, and any immediate delivery afterwards advances the
	// ProcessedInfo claim past it. Both validators refuse exactly that
	// (validate-query.cpp:5204, semantic_verify_processed.go): "ProcessedInfo
	// crosses a newly enqueued message". Measured on the stand as a
	// self-rejected block: four self-directed enqueues at lt+2, thirteen
	// immediate deliveries at lt+4, claim at lt+4.
	enqueueOnlyLatched bool
	// collatedCheapEstimate is the fixed collated cost known before execution:
	// the consensus extra and the predecessor block proofs. The neighbour
	// proofs are added to it once they exist.
	collatedCheapEstimate uint64
	// drainedClaimProvable says the block may claim the drained bound — that
	// everything below the reference lt is processed — because the proof for it
	// was affordable. It is true unless a budgeted queue scan came back short:
	// with the capability off there is no proof to pay for, and with messages
	// imported the bound is theirs and is owed in full either way.
	drainedClaimProvable bool
	localCleanup         *localCleanupFrontier
	// claimedPrefix hands the cells cleanupClaimedLocalDequeues parsed over that
	// same prefix to the closure, which is the only pass allowed to record them.
	claimedPrefix claimedPrefixCells
	// processedRecords caches the parsed parent ProcessedInfo entries; both
	// constructors seed it from the parse they already do for processedMinMC.
	// updateProcessedInfo hands the slice to InsertProcessedUpto and
	// CompactifyProcessedUpto, which sort and compact it in place, so a reader
	// added after that phase sees the compacted records rather than the parent's.
	processedRecords []tlb.ProcessedUptoRecord
	processedParsed  bool

	maxLT                uint64
	stats                Stats
	externals            []msgpool.ExternalFeedback
	processedExternals   [][32]byte
	processedExternalSet map[[32]byte]struct{}
	storageStats         AccountStorageStats
	burned               tlb.CurrencyCollection

	// fullCollated is capFullCollatedData as it stood when this collation was
	// prepared. It is a field rather than a config read because it also has to
	// answer for collations assembled directly in tests, which carry no config,
	// and because the capability must not be able to change mid-collation.
	fullCollated        bool
	previousBlockProofs [2]*cell.Cell
	fullCollatedProofs  []*cell.Cell
	// collatedProofEstimate accumulates the previous-state proof the shard
	// candidate will carry. Only the shard path installs the read-set record
	// callback that feeds it (see prepareMaster), so the masterchain path leaves
	// it nil and size() answers zero for it.
	collatedProofEstimate *proofSizeEstimator
	collatedFixedEstimate uint64
	// updateMemoCells is how many cells the state update's destination walk
	// memoised, carried from where the update is built to finish(), which is
	// where the builder's hints are updated — a build that never produced a
	// candidate must not resize the next one.
	updateMemoCells int
	// updateSourceCells are the predecessor cells the compact state update's
	// bitmap opens, as the generator reported them. Applying the update loads
	// exactly these, so the collated previous-state proof has to carry every
	// one of them unpruned. Nil for a MERKLE_UPDATE, whose own source proof
	// names that set.
	updateSourceCells []cell.Hash

	// pace carries the wall-clock spans the split decision consults. Only the
	// live schedule installs one; a zero value disables the heuristic, which is
	// what every deterministic entry point leaves in place.
	pace collationPace

	// immediateQueueKeys are the outbound-queue keys of messages delivered in
	// this block without ever being queued. The validator proves each of them
	// absent from both queues, and collation has no other reason to touch those
	// paths, so they are collected here and replayed into the proof closure
	// once the block is built. Only full collated data needs them.
	immediateQueueKeys []msgpool.QueueKey
}

// collationInit is the common mutable working set prepared by the shard and
// masterchain entry points. Chain-specific validation stays with those entry
// points; this value only carries inputs whose ownership and initialization are
// identical once the predecessor has been accepted.
type collationInit struct {
	ctx      context.Context
	builder  *Builder
	request  collationRequest
	header   tlb.BlockHeader
	shard    msgpool.ShardIdent
	topology shardTopology
	config   *Config
	master   *masterCollation

	usage               *cell.ReadSet
	oldRoot             *cell.Cell
	oldState            tlb.ShardStateUnsplit
	oldStats            tlb.ShardStateStats
	accountSources      [2]predecessorAccountSource
	dispatchSources     [2]predecessorDispatchSource
	dispatchSourceCount int
	blockCtx            *tvm.BlockContext
	limits              *blockLimitStatus
	hardLTDelta         uint64
	queueInfo           tlb.OutMsgQueueInfo
	queueSize           uint64
	dispatchQueue       *tlb.DispatchQueueAugDict
	processedRecords    []tlb.ProcessedUptoRecord
	processedMinMC      uint32

	fullCollated          bool
	collatedProofEstimate *proofSizeEstimator
}

// newCollation establishes the non-nil dictionaries and scratch state shared
// by both chain variants. Copies here are ownership boundaries: old and mutable
// queue roots must remain independent while the candidate is assembled.
func newCollation(init *collationInit) (*collation, error) {
	accounts := &tlb.ShardAccountsAugDict{
		AugmentedDictionary: init.oldState.Accounts.ShardAccounts.Copy(),
	}
	oldOutQueue := &tlb.OutMsgQueueAugDict{
		AugmentedDictionary: init.queueInfo.OutQueue.Copy(),
	}
	outQueue := &tlb.OutMsgQueueAugDict{
		AugmentedDictionary: init.queueInfo.OutQueue.Copy(),
	}
	inMessages, err := tlb.NewInMsgDescrAugDict(init.config.globalVersion)
	if err != nil {
		return nil, err
	}
	outMessages, err := tlb.NewOutMsgDescrAugDict(init.config.globalVersion)
	if err != nil {
		return nil, err
	}
	accountBlocks, err := tlb.NewShardAccountBlocksAugDict()
	if err != nil {
		return nil, err
	}

	c := &collation{
		// True until a budgeted scan says otherwise: a block that imports
		// messages, and a block built without the full-collated capability,
		// both owe nothing extra for the bound they claim.
		drainedClaimProvable: true,
		ctx:                  init.ctx,
		builder:              init.builder,
		req:                  init.request,
		header:               init.header,
		shard:                init.shard,
		topology:             init.topology,
		config:               init.config,
		master:               init.master,
		usage:                init.usage,
		shardEndLT:           newShardEndLTResolver(init.request.neighborShardEndLT),
		oldRoot:              init.oldRoot,
		oldState:             init.oldState,
		oldStats:             init.oldStats,
		accountSources:       init.accountSources,
		dispatchSources:      init.dispatchSources,
		dispatchSourceCount:  init.dispatchSourceCount,
		blockCtx:             init.blockCtx,
		limits:               init.limits,
		hardLTDelta:          init.hardLTDelta,
		queueSize:            init.queueSize,
		oldQueueSize:         init.queueSize,
		accounts:             accounts,
		oldOutQueue:          oldOutQueue,
		outQueue:             outQueue,
		processed:            init.queueInfo.ProcInfo,
		processedMinMC:       init.processedMinMC,
		processedRecords:     init.processedRecords,
		processedParsed:      true,
		inMessages:           inMessages,
		outMessages:          outMessages,
		accountBlocks:        accountBlocks,
		oldDispatchQueue: &tlb.DispatchQueueAugDict{
			AugmentedDictionary: init.dispatchQueue.Copy(),
		},
		dispatchQueue:         init.dispatchQueue,
		lanes:                 make(map[[32]byte]*accountLane),
		senderGenerated:       make(map[[32]byte]uint32),
		lastDispatchEmitted:   make(map[[32]byte]uint64),
		unprocessedDeferred:   make(map[[32]byte]uint32),
		maxLT:                 init.header.StartLt + 1,
		externals:             make([]msgpool.ExternalFeedback, 0, len(init.request.externals)),
		fullCollated:          init.fullCollated,
		collatedProofEstimate: init.collatedProofEstimate,
	}
	if len(init.request.processedExternals) != 0 {
		c.processedExternals = append([][32]byte(nil), init.request.processedExternals...)
		c.processedExternalSet = make(map[[32]byte]struct{}, len(c.processedExternals))
		for _, hash := range c.processedExternals {
			c.processedExternalSet[hash] = struct{}{}
		}
	}
	c.prepareAccountPathRecorder()

	return c, nil
}

// BuildShard constructs a shardchain candidate from selected external and
// internal messages. It preserves inbound progress and queues generated
// internals.
func (b *Builder) BuildShard(ctx context.Context, req ShardRequest) (*Candidate, error) {
	var paceStarted time.Time
	if req.PaceBudget > 0 {
		paceStarted = time.Now()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req.Masterchain.Config == nil || req.Masterchain.Groups == nil {
		return nil, fmt.Errorf("%w: masterchain config or group snapshot is absent", ErrInvalidInput)
	}
	if req.FullCollatedProofs != nil && req.Masterchain.Config.capabilities&capFullCollatedData == 0 {
		return nil, fmt.Errorf("%w: full collated proof provider supplied without capability", ErrInvalidInput)
	}
	common := shardCollationRequest(req)
	if err := validateCollationRequest(&common); err != nil {
		return nil, err
	}
	candidate, err := retryUnderSizeLimit(ctx, func(attempt collationAttempt) (*Candidate, error) {
		return b.buildShardAttempt(ctx, req, attempt)
	})
	if err != nil {
		// A block that was handed over and then failed to finish leaves a
		// successor speculating on a slot that will produce nothing.
		req.successor.revokeOffered(PipelineHandoffAbandonedFailed)

		return candidate, err
	}
	if !paceStarted.IsZero() {
		candidate.Stats.PaceElapsed = time.Since(paceStarted)
	}
	if err = sealBuiltCandidate(candidate); err != nil {
		return nil, err
	}

	return candidate, nil
}

func (b *Builder) buildShardAttempt(ctx context.Context, req ShardRequest, attempt collationAttempt) (*Candidate, error) {
	return b.buildShardAttemptPaced(ctx, req, attempt, collationPace{})
}

func (b *Builder) buildShardAttemptPaced(
	ctx context.Context,
	req ShardRequest,
	attempt collationAttempt,
	pace collationPace,
) (*Candidate, error) {
	if attempt.index > 0 {
		// This block is being rebuilt, so the root the previous attempt handed
		// over is one no candidate will carry. Withdraw it, and hand nothing over
		// from here: a rebuild is already the slot's last chance, and a successor
		// speculating on it would be competing with it for the same cores.
		req.successor.revokeOffered(PipelineHandoffAbandonedRetry)
		req.successor = nil
	}
	c, err := b.prepareShardPhases(ctx, req, attempt)
	if err != nil {
		return nil, err
	}
	defer c.stopWaves()
	c.pace = pace
	timer := c.req.assembly.start(CollationStageExecuteExternalMessages)
	defer func() {
		timer.stop()
	}()
	// The stage is still entered and still measured when the attempt declines
	// externals, because the assembly guard asks whether every stage was reached
	// and an attempt that skipped one would read as a broken build rather than a
	// narrowed one.
	if !attempt.skipExternals() {
		if err = c.processExternals(); err != nil {
			return nil, err
		}
	}
	timer.stop()

	timer = c.req.assembly.start(CollationStageExecuteInternalMessages)
	// Only on the first attempt. A size retry exists to make the block smaller,
	// and it replays what attempt zero admitted; topping it up again would grow
	// the very block the retry was called to shrink.
	if attempt.index == 0 {
		if err = c.topUpInternals(); err != nil {
			return nil, err
		}
	}
	if err = c.processNewMessages(c.blockFull || c.haveUnprocessedDispatchQueue || req.internalsIncomplete()); err != nil {
		return nil, err
	}
	timer.stop()

	return c.finishShard()
}

func (b *Builder) prepareShardPhases(
	ctx context.Context,
	req ShardRequest,
	attempt collationAttempt,
) (*collation, error) {
	admission := newAdmissionPace(req.PaceBudget, req.PaceFinishReserve)
	timer := req.assembly.start(CollationStagePrepareState)
	defer func() {
		timer.stop()
	}()
	// req is this attempt's own copy, so the index reaches the dispatch queue
	// without any attempt writing into the caller's request. Assigned every
	// attempt and not only the ones that concede something: the field is exported
	// on an operator-supplied policy, and leaving a non-zero value in place would
	// let a composition root switch the dispatch tail off for every block a node
	// ever produces, with nothing downstream to notice.
	req.Dispatch.AttemptIndex = uint32(attempt.index)
	c, err := b.prepare(ctx, req)
	if err != nil {
		return nil, err
	}
	c.admission = admission
	c.limits.applyAttempt(attempt)
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	if err = c.limits.addProof(c.outQueue.RootCell()); err != nil {
		return nil, fmt.Errorf("initial outbound queue proof: %w", err)
	}
	if err = c.limits.addProof(c.dispatchQueue.RootCell()); err != nil {
		return nil, fmt.Errorf("initial dispatch queue proof: %w", err)
	}
	timer.stop()

	// The canonical phase order: cleanup of already-delivered own-queue
	// entries, dispatch queue, inbound internal messages, then externals and
	// newly-generated messages.
	timer = c.req.assembly.start(CollationStageCleanupOutQueue)
	if err = c.cleanupOutQueue(); err != nil {
		return nil, err
	}
	timer.stop()
	c.admission.startWork()

	timer = c.req.assembly.start(CollationStageExecuteInternalMessages)
	if err = c.processDispatchQueue(); err != nil {
		return nil, err
	}
	if err = c.processInternals(); err != nil {
		return nil, err
	}
	timer.stop()

	return c, nil
}

func (c *collation) finishShard() (*Candidate, error) {
	c.admission.close()
	// The neighbour proofs are built here, after execution, against the bound
	// the block is about to claim — the reference's order (create_collated_data
	// -> prepare_proofs, collator.cpp:6228). Before the block decided what to
	// import there was no such bound, only the message pool's offer, and paying
	// for the whole of that offer up front is what made a backed-up shard
	// produce blocks that were full before their first message.
	timer := c.req.assembly.start(CollationStageBuildCollatedProofs)
	if err := c.buildDeferredCollatedProofs(); err != nil {
		return nil, err
	}
	timer.stop()

	timer = c.req.assembly.start(CollationStageProcessedInfo)
	if err := c.updateProcessedInfo(); err != nil {
		return nil, err
	}
	timer.stop()
	timer = c.req.assembly.start(CollationStageClaimedLocalCleanup)
	if err := c.cleanupClaimedLocalDequeues(); err != nil {
		return nil, err
	}
	timer.stop()

	timer = c.req.assembly.start(CollationStageFinalizeAccounts)
	if err := c.finishAccounts(); err != nil {
		return nil, err
	}
	timer.stop()

	return c.finish()
}

func validateCollationRequest(req *collationRequest) error {
	if req.randSeed == ([32]byte{}) {
		return fmt.Errorf("%w: random seed is zero", ErrInvalidInput)
	}
	if len(req.externals) > 0 && req.maxExternalAttempts <= 0 {
		return fmt.Errorf("%w: external attempt limit must be positive", ErrInvalidInput)
	}
	if err := validateExternalInputs(req.externals); err != nil {
		return err
	}
	if err := validateInternalInputs(req.internalMessages()); err != nil {
		return err
	}
	if len(req.neighbors) > 0 && req.neighborShardEndLT == nil {
		// Neighbor records are unusable without the shard end lt binding: the
		// coverage check cannot decide messages generated outside a record's shard.
		return fmt.Errorf("%w: neighbor processed records require a shard end lt resolver", ErrInvalidInput)
	}
	if err := validateNeighbors(req.neighbors); err != nil {
		return err
	}
	if err := validateStorageStats(req.storageStats); err != nil {
		return err
	}
	if req.dispatch.DeferringEnabled && req.dispatch.DeferMessagesAfter == 0 {
		return fmt.Errorf("%w: defer-messages-after must be positive when message deferring is enabled", ErrInvalidInput)
	}
	if req.dispatch.Phase3AdaptivePerInitiator && req.dispatch.Phase3MaxPerInitiator != 0 {
		return fmt.Errorf("%w: adaptive and explicit phase-3 per-initiator dispatch limits are mutually exclusive", ErrInvalidInput)
	}

	return nil
}

func (b *Builder) prepare(ctx context.Context, req ShardRequest) (*collation, error) {
	usage, err := openPredecessorReadSet(req, b.readSetHint(MetricChainShardchain))
	if err != nil {
		return nil, err
	}
	storageCells, storageProofCells := b.storageHints(MetricChainShardchain)
	// The reference decides the format of the block from the global version of
	// the masterchain state it refers to (Collator::unpack_last_mc_state): a
	// compact state update, estimated by its own stat, from version 19 on.
	compactUpdate := req.Masterchain.Config.globalVersion >= compactStateUpdateVersion
	fullCollated := req.Masterchain.Config.capabilities&capFullCollatedData != 0
	var collatedProofEstimate *proofSizeEstimator
	if fullCollated {
		// The estimator and its callbacks are one unit: every insert into the
		// read record has to report to this estimator, because the collated
		// proof is selected from what the estimator was told. An estimator
		// opened without the callback would silently lose those hashes from the
		// proof, which peers report back as a pruned branch while the block
		// still verifies locally. collated_proof_selection_test.go pins it.
		collatedProofEstimate = newProofSizeEstimator(b.readSetHint(MetricChainShardchain))
		usage.SetRecordCallback(collatedProofEstimate.addLoadedCell)
		usage.SetRecordManyCallback(collatedProofEstimate.addLoadedCells)
	}
	predecessor, err := preparePredecessor(req, usage)
	if err != nil {
		return nil, err
	}
	oldRoot := predecessor.oldRoot
	oldState := predecessor.state
	oldStats := predecessor.stats
	queueInfo := predecessor.queueInfo
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	header, err := b.makeHeader(req, &predecessor)
	if err != nil {
		return nil, err
	}
	if err = validateBlockTime(header, &oldState, req.Masterchain.GenUtime, req.Masterchain.Config.globalVersion); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err = validatePredecessorMasterchainReference(req.Previous.ID, predecessor.firstMasterRef, header.MasterRef); err != nil {
		return nil, err
	}
	if predecessor.secondMasterRef != nil {
		if err = validatePredecessorMasterchainReference(req.Previous2.ID, predecessor.secondMasterRef, header.MasterRef); err != nil {
			return nil, err
		}
	}
	if err = bindShardTopologySession(req, &predecessor.topology); err != nil {
		return nil, err
	}
	if req.Masterchain.Config.capabilities&capFullCollatedData != 0 {
		if err = verifyFullCollatedNeighborSet(req.Masterchain, header.Shard, req.Neighbors); err != nil {
			return nil, err
		}
	}
	if req.Masterchain.Groups.LastKeyBlockSeqno > req.Masterchain.ID.SeqNo {
		return nil, fmt.Errorf("%w: previous key block is ahead of the masterchain context", ErrInvalidInput)
	}
	header.GenValidatorListHashShort = predecessor.topology.session.ValidatorSetHash
	header.GenCatchainSeqno = predecessor.topology.session.CatchainSeqno
	header.PrevKeyBlockSeqno = req.Masterchain.Groups.LastKeyBlockSeqno

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var dispatchQueue *tlb.DispatchQueueAugDict
	if queueInfo.Extra == nil {
		dispatchQueue, err = tlb.NewDispatchQueueAugDict()
		if err != nil {
			return nil, fmt.Errorf("create dispatch queue: %w", err)
		}
	} else {
		dispatchQueue = &tlb.DispatchQueueAugDict{
			AugmentedDictionary: queueInfo.Extra.DispatchQueue.Copy(),
		}
	}

	owner := msgpool.ShardIdent{
		Workchain: header.Shard.WorkchainID,
		Shard:     uint64(header.Shard.GetShardID()),
	}
	processedRecords, err := tlb.LoadProcessedUptoRecords(queueInfo.ProcInfo, owner.Shard)
	if err != nil {
		return nil, fmt.Errorf("%w: decode processed info: %v", ErrInvalidInput, err)
	}
	processedMinMC := minRecordedMCSeqno(processedRecords)

	queueSize := predecessor.queueSize

	limits, err := blockLimitsAtTime(
		req.Masterchain.Config.basechain.limits,
		oldState.GenUTime,
		header.GenUtime,
	)
	if err != nil {
		return nil, err
	}
	hardLTDelta := limits.ltDelta[3]
	blockCtx, err := req.Masterchain.Config.execution.NewBlockContext(tvm.BlockOptions{
		ConfigAddress: &req.Masterchain.Config.configAddress,
		Now:           header.GenUtime,
		BlockLT:       int64(header.StartLt),
		RandSeed:      req.RandSeed[:],
		PrevBlocks:    req.Masterchain.PrevBlocks,
		GlobalID:      oldState.GlobalID,
		Libraries:     req.Masterchain.Libraries,
	})
	if err != nil {
		return nil, fmt.Errorf("prepare transaction context: %w", err)
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}

	c, err := newCollation(&collationInit{
		ctx:                   ctx,
		builder:               b,
		request:               shardCollationRequest(req),
		header:                header,
		shard:                 owner,
		topology:              predecessor.topology,
		config:                req.Masterchain.Config,
		usage:                 usage,
		oldRoot:               oldRoot,
		oldState:              oldState,
		oldStats:              oldStats,
		accountSources:        predecessor.accountSources,
		dispatchSources:       predecessor.dispatchSources,
		dispatchSourceCount:   predecessor.dispatchSourceCount,
		blockCtx:              blockCtx,
		limits:                newBlockLimitStatus(limits, header.StartLt, usage, storageCells, storageProofCells, compactUpdate),
		hardLTDelta:           hardLTDelta,
		queueInfo:             queueInfo,
		queueSize:             queueSize,
		dispatchQueue:         dispatchQueue,
		processedRecords:      processedRecords,
		processedMinMC:        processedMinMC,
		fullCollated:          fullCollated,
		collatedProofEstimate: collatedProofEstimate,
	})
	if err != nil {
		return nil, err
	}
	c.limits.maxTransactions = uint64(req.MaxTransactions)
	if fullCollated {
		// The neighbour proofs are NOT built here. They are the expensive half
		// of the collated payload — their queue walk is proportional to the
		// inbound backlog — and building them before the block has admitted
		// anything charges that cost against the block's own budget, so a
		// backed-up shard produces blocks that are full before their first
		// message. The reference builds its proofs at the end instead
		// (create_collated_data -> prepare_proofs, collator.cpp:6228) and lets
		// the same limit stop the walk and the collation together. We do the
		// same in finishShard; what is charged here in the meantime is the last
		// build's measured size, so admission still sees a collated cost.
		fixedRoots := []*cell.Cell{consensusExtraRoot(req.Header.GenUtimeMS)}
		for i := 0; i < c.previousCount(); i++ {
			previous := c.previousAt(i)
			if previous.ID.SeqNo == 0 {
				if !equalCellHashBytes(previous.State.WithoutTrace(), previous.ID.RootHash) {
					return nil, fmt.Errorf("%w: previous zerostate root differs from its block id", ErrInvalidInput)
				}
				continue
			}
			c.previousBlockProofs[i], err = c.buildPreviousBlockStateProof(previous)
			if err != nil {
				return nil, err
			}
			fixedRoots = append(fixedRoots, c.previousBlockProofs[i])
		}
		fixedSize, err := collatedBOCSize(fixedRoots)
		if err != nil {
			return nil, fmt.Errorf("estimate fixed collated data: %w", err)
		}
		c.collatedCheapEstimate = fixedSize
		c.collatedFixedEstimate = fixedSize + uint64(c.builder.neighborProofHint(c.shard))
		c.updateCollatedEstimate()
	}

	return c, nil
}

func validateExternalInputs(inputs []ExternalInput) error {
	for i := range inputs {
		input := &inputs[i]
		if input.message == nil {
			return fmt.Errorf("%w: external %d has no prepared message", ErrInvalidInput, i)
		}
		if input.Ref.Generation == 0 {
			return fmt.Errorf("%w: external %d has no selection generation", ErrInvalidInput, i)
		}

		hash := input.message.Cell().HashKey()
		if input.Ref.Hash != hash {
			return fmt.Errorf("%w: external %d reference does not match its message", ErrInvalidInput, i)
		}
	}

	return nil
}

func validateStorageStats(stats AccountStorageStats) error {
	for hash, root := range stats {
		if root == nil || root.HashKey() != hash {
			return fmt.Errorf("%w: account storage stat %x does not match its content hash", ErrInvalidInput, hash)
		}
	}

	return nil
}

func (b *Builder) makeHeader(req ShardRequest, predecessor *preparedPredecessor) (tlb.BlockHeader, error) {
	topology := &predecessor.topology
	if topology.target.WorkchainID != 0 {
		return tlb.BlockHeader{}, fmt.Errorf("%w: only basechain blocks are supported", ErrUnsupported)
	}
	if err := verifyBasechainWorkchain(req.Masterchain.Config, req.Masterchain.GenUtime); err != nil {
		return tlb.BlockHeader{}, err
	}

	previous, err := blockReference(req.Previous.ID, predecessor.firstGenLT)
	if err != nil {
		return tlb.BlockHeader{}, fmt.Errorf("%w: previous block id: %v", ErrInvalidInput, err)
	}
	var previous2 *tlb.ExtBlkRef
	if req.Previous2 != nil {
		second, secondErr := blockReference(req.Previous2.ID, predecessor.secondGenLT)
		if secondErr != nil {
			return tlb.BlockHeader{}, fmt.Errorf("%w: second previous block id: %v", ErrInvalidInput, secondErr)
		}
		previous2 = &second
	}

	masterchain, err := blockReference(req.Masterchain.ID, req.Masterchain.EndLT)
	if err != nil {
		return tlb.BlockHeader{}, fmt.Errorf("%w: masterchain block id: %v", ErrInvalidInput, err)
	}
	if req.Masterchain.ID.Workchain != address.MasterchainID || req.Masterchain.ID.Shard != math.MinInt64 {
		return tlb.BlockHeader{}, fmt.Errorf("%w: reference block is not a masterchain block", ErrInvalidInput)
	}

	var header tlb.BlockHeader
	header.NotMaster = true
	header.AfterMerge = topology.kind == topologyAfterMerge
	header.BeforeSplit = req.BeforeSplit
	header.AfterSplit = topology.kind == topologyAfterSplit
	header.SeqNo = topology.seqno
	if req.Masterchain.VertSeqno < topology.previousVertSeqno {
		return tlb.BlockHeader{}, fmt.Errorf("%w: masterchain vertical seqno precedes the previous state", ErrInvalidInput)
	}
	header.VertSeqNo = req.Masterchain.VertSeqno
	header.Shard = topology.target
	header.GenUtime = req.Header.GenUtime
	if req.Header.GenUtimeMS/1000 != uint64(header.GenUtime) {
		return tlb.BlockHeader{}, fmt.Errorf("%w: millisecond generation time is outside the block second", ErrInvalidInput)
	}
	header.StartLt, err = nextBlockStartLT(topology.previousGenLT, req.Masterchain.EndLT)
	if err != nil {
		return tlb.BlockHeader{}, err
	}
	header.MasterRef = &masterchain
	header.PrevRef = tlb.BlkPrevInfo{Prev1: previous, Prev2: previous2}
	if req.Masterchain.Config.capabilities&capReportVersion != 0 {
		header.Flags = 1
		software := b.software
		header.GenSoftware = &software
	}
	// Bit 1 says the block file carries no per-cell hashes, and it goes with the
	// compact state update: the reference sets it from the same comparison on
	// the same masterchain state (Collator::unpack_last_mc_state), and a
	// validator rejects a block whose flag disagrees with that version.
	if req.Masterchain.Config.globalVersion >= compactStateUpdateVersion {
		header.Flags |= blockInfoFlagNoIntHashes
	}
	return header, nil
}

func blockReference(id ton.BlockIDExt, endLT uint64) (tlb.ExtBlkRef, error) {
	if len(id.RootHash) != 32 || len(id.FileHash) != 32 {
		return tlb.ExtBlkRef{}, errors.New("root and file hashes must be 256 bits")
	}
	return tlb.ExtBlkRef{
		EndLt:    endLT,
		SeqNo:    id.SeqNo,
		RootHash: id.RootHash,
		FileHash: id.FileHash,
	}, nil
}

// requireGenUtimeMonotonic is the single copy of the gen_utime monotonicity
// rule: from global version 13 the candidate may repeat its bound's second,
// below it the second must strictly advance. Shard and masterchain collation
// and validation all gate on it, and a version bump applied to only some of
// them would produce a collator emitting blocks its own validator rejects, so
// the comparison lives here once. subject names the bound in the rejection.
//
// The bound itself stays at each call site: shard uses max(predecessor,
// masterchain reference) while masterchain uses the predecessor alone, which
// mirrors the C++ split between Collator::init_utime and ValidateQuery.
func requireGenUtimeMonotonic(globalVersion, genUtime, minGenUtime uint32, subject string) error {
	if globalVersion >= 13 {
		if genUtime < minGenUtime {
			return fmt.Errorf("%w: generation time precedes %s", ErrInvalidInput, subject)
		}
		return nil
	}
	if genUtime <= minGenUtime {
		return fmt.Errorf("%w: generation time does not follow %s", ErrInvalidInput, subject)
	}

	return nil
}

func validateBlockTime(
	header tlb.BlockHeader,
	state *tlb.ShardStateUnsplit,
	referenceMasterchainGenUtime uint32,
	globalVersion uint32,
) error {
	return requireGenUtimeMonotonic(
		globalVersion,
		header.GenUtime,
		max(state.GenUTime, referenceMasterchainGenUtime),
		"the previous and masterchain states",
	)
}

func nextBlockStartLT(previousLT, masterchainLT uint64) (uint64, error) {
	startLT := max(previousLT, masterchainLT)
	// An aligned bound still has to advance: candidate validation requires
	// start_lt to be strictly greater than every predecessor/reference bound.
	increment := logicalTimeAlignment - startLT%logicalTimeAlignment
	if startLT > math.MaxUint64-increment {
		return 0, fmt.Errorf("%w: start lt overflow", ErrInvalidInput)
	}
	startLT += increment
	if startLT > math.MaxInt64 {
		return 0, fmt.Errorf("%w: start lt exceeds signed TVM range", ErrInvalidInput)
	}
	return startLT, nil
}

// validatePredecessorMasterchainReference verifies monotonic masterchain
// references across a shard transition. A shard zerostate has no predecessor
// masterchain view by definition; its first block establishes that reference.
func validatePredecessorMasterchainReference(
	previousBlock ton.BlockIDExt,
	previous, next *tlb.ExtBlkRef,
) error {
	if previous == nil {
		if previousBlock.SeqNo == 0 {
			return nil
		}
		return fmt.Errorf("%w: previous basechain state has no masterchain reference", ErrInvalidInput)
	}
	if next.SeqNo < previous.SeqNo || next.SeqNo > previous.SeqNo && next.EndLt <= previous.EndLt {
		return fmt.Errorf("%w: masterchain reference precedes the previous state reference", ErrInvalidInput)
	}
	if next.SeqNo == previous.SeqNo && (next.EndLt != previous.EndLt ||
		!bytes.Equal(next.RootHash, previous.RootHash) || !bytes.Equal(next.FileHash, previous.FileHash)) {
		return fmt.Errorf("%w: masterchain reference conflicts with the previous state reference", ErrInvalidInput)
	}
	return nil
}

func existingQueueSize(info *tlb.OutMsgQueueInfo, supplied *uint64) (uint64, error) {
	if info.Extra != nil && info.Extra.OutQueueSize != nil {
		stored := *info.Extra.OutQueueSize
		if supplied != nil && *supplied != stored {
			return 0, fmt.Errorf("%w: previous outbound queue size differs from state", ErrInvalidInput)
		}
		return stored, nil
	}
	if info.OutQueue.IsEmpty() {
		if supplied != nil && *supplied != 0 {
			return 0, fmt.Errorf("%w: previous outbound queue is empty but its supplied size is non-zero", ErrInvalidInput)
		}
		return 0, nil
	}
	if supplied == nil {
		return 0, fmt.Errorf("%w: previous outbound queue size is required", ErrInvalidInput)
	}
	if *supplied > maxOutMsgQueueSize {
		return 0, fmt.Errorf("%w: previous outbound queue size exceeds 48 bits", ErrInvalidInput)
	}
	return *supplied, nil
}

func parseExact(dst any, root *cell.Cell) error {
	if root == nil {
		return errors.New("cell is absent")
	}
	var s cell.Slice
	if err := root.BeginParseInto(&s); err != nil {
		return err
	}
	if err := tlb.LoadFromCell(dst, &s); err != nil {
		return err
	}
	if s.BitsLeft() != 0 || s.RefsNum() != 0 {
		return fmt.Errorf("trailing data: %d bits, %d refs", s.BitsLeft(), s.RefsNum())
	}
	return nil
}

func parseProofExact(dst any, root *cell.Cell) error {
	if root == nil {
		return errors.New("cell is absent")
	}
	var s cell.Slice
	if err := root.BeginParseInto(&s); err != nil {
		return err
	}
	if err := tlb.LoadFromCellAsProof(dst, &s); err != nil {
		return err
	}
	if s.BitsLeft() != 0 || s.RefsNum() != 0 {
		return fmt.Errorf("trailing data: %d bits, %d refs", s.BitsLeft(), s.RefsNum())
	}
	return nil
}

func (c *collation) finish() (*Candidate, error) {
	timer := c.req.assembly.start(CollationStageFlushBatches)
	defer func() {
		timer.stop()
	}()

	if err := c.ctx.Err(); err != nil {
		return nil, err
	}
	// Everything past this point reads the descriptor dictionaries rather than
	// writing them, so the batches have to land first.
	if err := c.flushDescriptors(); err != nil {
		return nil, err
	}
	if err := c.flushQueueDeletes(); err != nil {
		return nil, err
	}
	if err := c.limits.addProof(c.outQueue.RootCell()); err != nil {
		return nil, fmt.Errorf("final outbound queue proof: %w", err)
	}
	if err := c.limits.addProof(c.dispatchQueue.RootCell()); err != nil {
		return nil, fmt.Errorf("final dispatch queue proof: %w", err)
	}

	if c.maxLT-c.header.StartLt > c.hardLTDelta {
		return nil, fmt.Errorf("%w: block exceeds the logical time limit", ErrInvalidInput)
	}
	timer.stop()
	// The validation closure overlaps the state update from here. The closure
	// is pure reading — its five tasks replay checks against cells the block
	// has already fixed — and the update's source graph is the one consumer
	// that must not see those reads: a read recorded before the graph is built
	// widens the update's old side with cells the reference collator never
	// puts there. The deferred-recording window is what reconciles the two:
	// the closure's reads land in a buffer while the table stays frozen for
	// the graph, and the flush after the join puts them where they always
	// went — the collated-proof selection, which runs strictly later. The
	// estimators fed by the first-read callback see each cell exactly once,
	// at read time, same as before.
	//
	// The reference stays sequential here (prepare_proofs after
	// create_shard_state, collator.cpp:6297 vs :5806); the overlap changes
	// when the same reads happen, not what they record, and byte identity of
	// block and proof across the reorder is pinned by the full-collated
	// goldens on both predecessor shapes.
	//
	// Gated on the same predicate as the closure itself, because the window is
	// a property of the whole read set and not of the closure's goroutine: it
	// freezes the table for everything that runs inside the bracket, including
	// buildStateAndBlockParts below. Where there is no closure to hide — the
	// masterchain, which traceValidationClosure returns from immediately — the
	// window has no beneficiary and only costs: the masterchain state build is
	// the FIRST reader of the creator-statistics dictionary
	// (updateBlockCreateStats, master_state.go), so with the table frozen those
	// reads never reach it, the update's source graph cannot descend into the
	// dictionary, and every untouched subtree is copied into the state update
	// instead of pruned. Measured on the stand: 816 kB masterchain blocks
	// against the reference's 12.7 kB, all of it state update.
	if c.closureRecordsPredecessorReads() {
		c.usage.BeginDeferredRecording()
	}
	closureSpan := time.Duration(0)
	closureDone := make(chan error, 1)
	go func() {
		closureStart := time.Now()
		err := c.traceValidationClosure()
		closureSpan = time.Since(closureStart)
		closureDone <- err
	}()
	closureJoined := false
	joinClosure := func() error {
		if closureJoined {
			return nil
		}
		closureJoined = true
		err := <-closureDone
		c.usage.FlushDeferredRecording()
		return err
	}
	// A failure between here and the explicit join must still drain the
	// closure goroutine and close the window before the collation returns.
	defer func() {
		if !closureJoined {
			<-closureDone
			c.usage.FlushDeferredRecording()
			closureJoined = true
		}
	}()

	timer = c.req.assembly.start(CollationStageBuildStateUpdate)

	// Admission is over, so this is the estimate it stopped on: the scale a
	// size-limit rebuild has to do its arithmetic in, taken before anything below
	// widens it. Nothing in buildStateAndBlockParts moves the limiter, and the
	// over-cap failure of the compact update inside it already needs the figure.
	c.limits.admissionEstimate = c.limits.estimatedBytes()
	// The record is now what the state update will be built from, so the compact
	// estimate is brought up to it before the load class is taken for the
	// split/merge history inside buildStateAndBlockParts.
	c.limits.settleUpdateEstimate()
	parts, err := c.buildStateAndBlockParts()
	if err != nil {
		return nil, err
	}
	// The periodic samples above only ever saw the dictionary roots as they stood
	// at a sample point; the finished state is what the block actually carries.
	// Collator closes the same gap at the same place — create_shard_state adds the
	// proof right after generating the Merkle update (collator.cpp:5819) — and
	// without it every estimate this collation reports, including the one the
	// size-limit rebuild aims with and the load class that feeds split/merge
	// history, is short by whatever changed since the last sample.
	//
	// The read set prunes the walk at every cell the collation already touched, so
	// what this adds is the new state's own spine, not a second pass over the
	// predecessor.
	if err = c.limits.addProof(parts.state); err != nil {
		return nil, fmt.Errorf("final state proof: %w", err)
	}
	c.limits.settleUpdateEstimate()
	timer.stop()
	timer = c.req.assembly.start(CollationStageSerializeBlock)
	// The block root is built before the validation closure rather than after it,
	// so the branch that serializes it can start while the closure runs. The move
	// is inert with respect to the record: tlb.ToCell writes, it never parses, so
	// it takes no traced read and the closure still sees exactly the set it saw
	// when it ran second. The stage order in METRICS.md follows this order.
	var blockRoot *cell.Cell
	if parts.extraRoot == nil {
		blockRoot, err = tlb.ToCell(&tlb.Block{
			GlobalID:    c.oldState.GlobalID,
			BlockInfo:   parts.header,
			ValueFlow:   parts.valueFlow,
			StateUpdate: parts.stateUpdate,
			Extra:       parts.extra,
		})
	} else {
		blockRoot, err = serializeBlock(c.oldState.GlobalID, parts.header, parts.valueFlow, parts.stateUpdate, parts.extraRoot)
	}
	if err != nil {
		return nil, fmt.Errorf("serialize block: %w", err)
	}
	// The published state must be the target the update names. Everything else
	// verifyPredecessor used to restate about our own block is either impossible
	// by construction here or re-checked where the value is next used; this one
	// clause is the only failure that would be silent, and it is the worst kind:
	// a successor tree nobody else can reach, which forks this node from itself
	// rather than getting the block rejected. A header read and a hash-and-depth
	// compare, in either update format.
	updateHeader, err := cell.UnpackMerkleUpdateHeader(parts.stateUpdate)
	if err != nil {
		return nil, fmt.Errorf("read produced state update header: %w", err)
	}
	if err = updateHeader.CheckNewRoot(parts.state); err != nil {
		return nil, fmt.Errorf("produced state differs from the update it was built with: %w", err)
	}
	if err = c.ctx.Err(); err != nil {
		return nil, err
	}
	// c.limits must stay off every branch, so the hint is taken before the fork
	// and the collated size is recorded after the join, before classify() reads
	// it.
	storageCells, updateCells := c.limits.cellCounts()
	cellHint := storageCells + updateCells + int(candidateBOCHeadroom)
	timer.stop()

	// The block BOC moves to its own branch and everything that follows on this
	// goroutine — the validation closure, then the collated serialization —
	// overlaps it. The branch performs no traced load at all, because BOC
	// serialization never parses a cell, and cell hashes are precomputed at
	// finalization exactly so overlapping read walks are safe.
	//
	// The branch outlives the two returns inside the closure section below, so
	// the joins are deferred and their order is load-bearing: wg.Wait is
	// registered first and signalInert second, which by LIFO closes the gate and
	// only then waits. Registered the other way round a failed closure would park
	// the branch on <-inert for ever.
	var (
		boc      []byte
		bocErr   error
		fileHash [sha256.Size]byte
		bocSpan  time.Duration
		wg       sync.WaitGroup
	)
	// The block size limit is measured on the branch and consulted by the
	// collated serialization, where the broadcast payload is started against a
	// block that has to fit. Buffered and sent exactly once: the reader may
	// return before it reads, and this send must never block the branch the
	// verdict is about.
	blockFits := make(chan bool, 1)
	// inert is closed once this collation has stopped recording, which is the
	// only thing the branch has to wait for before anything may be handed to a
	// successor. permit says whether there is anything to hand over: it is set on
	// the success path alone, so a build that failed after the fork hands off
	// nothing even though the gate opens.
	inert := make(chan struct{})
	signalInert := sync.OnceFunc(func() { close(inert) })
	var permit atomic.Bool
	wg.Add(1)
	defer wg.Wait()
	defer signalInert()
	go func() {
		defer wg.Done()
		bocStart := time.Now()
		boc, bocErr = c.serializeBlockBOC(blockRoot, cellHint)
		// Published the instant it is known, ahead of the hash below, because the
		// reader is racing towards the point where it decides whether to start a
		// payload nothing can afterwards stop.
		blockFits <- bocErr == nil
		// Hashed on the branch, not after the join: the block bytes are final the
		// moment serializeBlockBOC returns and the digest is a pure function of
		// them, so this millisecond of sha256 runs alongside work that is still
		// going instead of being added to the serial tail.
		if bocErr == nil {
			fileHash = sha256.Sum256(boc)
		}
		bocSpan = time.Since(bocStart)
		// The fence, and the only thing the handoff waits for. Past it this
		// collation records nothing, so the state and the roots below can be read
		// by another collation without either of them touching the other's
		// record. permit is what distinguishes "the fence opened" from "the fence
		// opened because the build failed" — a deferred close opens it on every
		// return, and only the success path sets the flag.
		<-inert
		if bocErr == nil && permit.Load() {
			c.handOffSuccessor(fileHash, blockRoot, &parts)
		}
	}()

	timer = c.req.assembly.start(CollationStageValidationClosure)
	// The join with the overlapped closure: from here on the stage span
	// measures only what the closure failed to hide behind the state update
	// and the block BOC; the closure's own wall time is reported as the
	// overlapped_run substage.
	if err = joinClosure(); err != nil {
		return nil, err
	}
	c.req.assembly.substage(CollationStageValidationClosure, "overlapped_run", closureSpan)
	if err = c.ctx.Err(); err != nil {
		return nil, err
	}
	// The fence. Reading is over — the closure was the last thing that could
	// record — so the recorder is detached and every lane tracer standing in
	// front of it goes inert with it. The table itself stays: the collated proof
	// below is selected out of it, and resolving those cells again would mean
	// reading them from disk on the hot path. Seal, which does drop the table,
	// still happens where it always did, after the proof has been built.
	c.usage.Detach()
	for _, lane := range c.lanes {
		lane.tracer.seal()
	}
	permit.Store(true)
	signalInert()
	timer.stop()

	timer = c.req.assembly.start(CollationStageSerializeCandidate)
	collatedData, collatedRoots, prepared, collatedErr := c.serializeCollatedData(
		parts.stateUpdate, blockRoot, parts.header.SeqNo, cellHint, blockFits,
	)
	wg.Wait()
	if bocErr != nil {
		return nil, bocErr
	}
	if collatedErr != nil {
		return nil, collatedErr
	}
	c.req.assembly.substage(CollationStageSerializeCandidate, "block_boc", bocSpan)
	timer.stop()
	timer = c.req.assembly.start(CollationStageFinalizeCandidate)

	c.limits.collatedData = uint64(len(collatedData))
	collatedFileHash := sha256.Sum256(collatedData)
	rootHash := blockRoot.HashKey()

	// The broadcast payload has been compressing since the collated goroutine
	// had its roots; these two hashes are the last thing it is missing. They are
	// what the serializer checks the payload against, so declaring them here —
	// before the candidate below exists, and therefore before anything can reach
	// the capsule through it — is what makes that check possible at all.
	prepared.DeclareDigests(fileHash, collatedFileHash)

	// Recorded only for a build that produced a candidate, so a run abandoned
	// part-way cannot shrink the next recorder to the size it stopped at. These
	// are integers describing the scratch structures this build filled — nothing
	// that holds a cell crosses from one collation to the next.
	c.builder.observeBuildSizes(
		metricChain(c.master != nil),
		c.usage.Size(),
		storageCells,
		updateCells,
		c.updateMemoCells,
	)

	// The record has produced everything it exists for — the state update, the
	// collated proofs and the size estimates — and the collation is over. Closing
	// it here matters because the block this build is about to hand back embeds
	// cells that were read out of the predecessor and still carry this recorder's
	// trace: a handful in the inbound descriptors, envelopes reimported from our
	// own out-queue. Retaining that block would otherwise retain the whole record
	// — the predecessor tree and a six-figure table — for as long as the candidate
	// lives, and every later descent through one of those cells would both record
	// into a set nobody reads again and hand out a wrapped copy instead of the
	// shared cell. Nothing here or after reads the record: BOC serialization never
	// parses a cell, so the broadcast payload still being compressed in the
	// background cannot reach it.
	c.usage.Seal()
	// The lanes' tracers stand in front of the record on every cell a lane
	// read, and a block embeds such cells. Sealed together with the record,
	// for the same reason and with the same effect.
	for _, lane := range c.lanes {
		lane.tracer.seal()
	}

	c.stats.EndLT = c.maxLT
	c.stats.OutQueueSize = c.queueSize
	c.stats.Transactions = uint32(c.limits.transactions)
	c.stats.GasUsed = c.limits.gas
	c.stats.Load = max(c.peakLoad, c.limits.classify())
	c.admission.observe(&c.stats)
	candidate := &Candidate{
		ID: ton.BlockIDExt{
			Workchain: parts.header.Shard.WorkchainID,
			Shard:     int64(parts.header.Shard.GetShardID()),
			SeqNo:     parts.header.SeqNo,
			RootHash:  rootHash[:],
			FileHash:  fileHash[:],
		},
		CreatedBy:          c.req.createdBy,
		BlockBOC:           boc,
		CollatedData:       collatedData,
		CollatedFileHash:   collatedFileHash,
		State:              parts.state,
		StateUpdate:        parts.stateUpdate,
		StorageStats:       c.storageStats,
		Externals:          c.externals,
		processedExternals: c.processedExternals,
		Stats:              c.stats,
		prepared:           prepared,
		// ID.FileHash and CollatedFileHash above are fileHash and
		// collatedFileHash, taken from these very buffers a few statements ago.
		// signArtifact used to re-derive both to compare them against
		// themselves; C++'s window-producer accepts the collator's hashes as
		// they come out of collator.cpp:6445-6450 and hashes nothing.
		digested: true,
		// The commit that follows re-derived all of this from BlockBOC: a full
		// eager parse of the block, a second apply of the update over the
		// predecessor, and a re-validation of a predecessor this very build read.
		// The reference does strictly less at the same point — ChainState::apply
		// deserializes lazily and applies, and checks nothing about the parent.
	}
	// finish() creates the private derivation capsule, but the complete Builder
	// entry point seals it only after wrappers have written their final Stats.
	candidate.built = newBuiltCandidate(
		candidate.ID,
		blockRoot,
		collatedRoots,
		parts.state,
		parts.stateUpdate,
		parts.header.StartLt,
		parts.header.GenUtime,
		c.req.header.GenUtimeMS,
		c.builtPredecessors()...,
	)

	return candidate, nil
}

// builtPredecessors names the predecessor states this collation's Merkle update
// was built over, in the order openPredecessorReadSet combined them.
func (c *collation) builtPredecessors() []*PreviousBlock {
	previous := make([]*PreviousBlock, 0, 2)
	for i := range c.previousCount() {
		previous = append(previous, c.previousAt(i))
	}

	return previous
}

func (c *collation) serializeBlockBOC(blockRoot *cell.Cell, cellHint int) ([]byte, error) {
	// The reference block::serialize_block byte-for-byte: std_boc_serialize in
	// mode 31, or in mode 23 (no per-cell hashes) when the header this
	// collation wrote carries flag bit 1.
	boc, err := cell.ToBlockBOC(blockRoot, cellHint)
	if err != nil {
		return nil, fmt.Errorf("serialize block BOC: %w", err)
	}
	if err = c.ctx.Err(); err != nil {
		return nil, err
	}
	if uint64(len(boc)) > uint64(c.config.maxBlockBytes) {
		return nil, sizeLimitError{
			what:     "block BOC",
			produced: uint64(len(boc)),
			limit:    uint64(c.config.maxBlockBytes),
			estimate: c.limits.rebuildEstimate(),
		}
	}

	return boc, nil
}

// serializeCollatedData runs on a second goroutine during finish. It must stay
// read-only over c.limits: the collated size is recorded by the caller after
// the join so that classify() still observes it. blockCells is the caller's
// sizing for the block BOC, taken off c.limits before the fork for that reason.
//
// The broadcast payload is started here rather than returned to be started by
// the caller, because the roots it is a BOC of are final here and nowhere
// earlier: handing them back instead would delay it by this call's own
// serialization, and rebuilding them from the returned bytes would parse back
// what this call just wrote.
//
// The roots themselves are returned for that same reason, one consumer later:
// this node validates the candidate it produced, and the alternative there is
// parsing back the bytes written below.
//
// blockFits is the other branch's verdict on the block size limit, readable
// once. A nil capsule is returned when it says no; the caller returns that
// branch's error before anything reaches the capsule.
func (c *collation) serializeCollatedData(
	stateUpdate, blockRoot *cell.Cell,
	seqNo uint32,
	blockCells int,
	blockFits <-chan bool,
) ([]byte, []*cell.Cell, *simplex.PreparedCandidate, error) {
	collatedRoots, err := c.buildCollatedRoots(consensusExtraRoot(c.req.header.GenUtimeMS), stateUpdate)
	if err != nil {
		return nil, nil, nil, err
	}
	collatedCells := max(1, c.usage.Size()+len(collatedRoots))
	startPayload := func() *simplex.PreparedCandidate {
		return simplex.PrepareCandidateAsync(
			seqNo,
			blockRoot,
			collatedRoots,
			simplex.PayloadCellHintFromCounts(blockCells, collatedCells),
		)
	}

	// The broadcast payload is a third serialization of these same roots and
	// nothing before the broadcast reads it, so it starts at the first instant
	// both root sets are final rather than after the two component BOCs have
	// been written. From here it overlaps the collated serialization below, the
	// tail of the block serialization on the other goroutine, and everything the
	// caller does afterwards: signing, the candidate marker fsync, the state
	// commit and the scheduled broadcast wait. Started after the join it
	// overlapped only that last group, and delivery paid the rest.
	//
	// A third concurrent walk over these trees rests on the same argument the
	// two already running do: BOC serialization never parses a cell, so it
	// records nothing into the read set — which c.usage.Seal is about to empty
	// under it — and mutates nothing the others read.
	//
	// Neither BOC exists yet, so the hint cannot be the two counts read back out
	// of their headers. It is instead the sum of the two counts those
	// serializations are presized with, over the same two cell sets: the same
	// construction, with each half an estimate rather than a finished count. The
	// hint sizes scratch only and no byte of the payload depends on it.
	//
	// The two file hashes the payload is checked against do not exist yet
	// either; the caller declares them on this capsule as soon as it has hashed
	// both BOCs, which is before the candidate carrying it exists.
	//
	// Nothing can stop the payload once it runs — it takes no context, and the
	// candidate that is the only way to reach it is never built when this
	// collation fails — so it is started only if nothing already known says
	// this candidate is lost. Three things can say so, and all three are cheap
	// here:
	//
	//   - the deadline, read here as well as below;
	//   - the block size limit, measured on the sibling goroutine against the
	//     finished block BOC. Its verdict is taken without blocking: it
	//     normally lands about a millisecond before the roots above are
	//     finished, and waiting for the times it does not would put a block
	//     serialization in front of the collated one these two branches were
	//     forked to overlap;
	//   - the collated size limit, which cannot be measured yet because its
	//     bytes are written below. The collation's own estimate answers for it
	//     — the same figure admission stopped on, which stands above the bytes
	//     a collation actually produces, so an estimate already over the limit
	//     is a collation the check below cannot pass.
	//
	// Only that last one is an approximation, and it errs by starting the
	// payload late rather than by starting one that is thrown away. Retries are
	// what the whole gate is for: a size failure rebuilds the block up to four
	// more times under escalating concessions, on the largest blocks and against
	// the tightest
	// deadline, which is the worst moment to hand a core to a full candidate
	// compression for a block that no longer exists.
	// The verdict is waited for on its own goroutine rather than polled here.
	// This used to be a non-blocking select: the verdict normally landed while
	// the validation closure still ran sequentially between the block branch
	// and this call, so a single probe at this point caught it. The closure
	// overlaps the state update now and that gap is gone — the roots above are
	// ready several milliseconds sooner, the probe raced a verdict that had
	// not landed yet, and the capsule lost its head start (the capsule-ahead
	// test is what catches this drift). Waiting on a goroutine keeps both
	// properties at once: the collated serialization below never stands behind
	// the block one, and the payload starts at the instant the verdict lands
	// instead of at whichever fixed probe point happens to come after it.
	type payloadStart struct {
		prepared     *simplex.PreparedCandidate
		blockVerdict bool
	}
	started := make(chan payloadStart, 1)
	go func() {
		start := payloadStart{blockVerdict: <-blockFits}
		if start.blockVerdict && c.ctx.Err() == nil &&
			c.limits.collatedData <= uint64(c.config.maxCollatedBytes) {
			start.prepared = startPayload()
		}
		started <- start
	}()

	collatedData, err := cell.ToBOCWithOptionsErr(collatedRoots, cell.BOCSerializeOptions{
		WithCRC32C:     true,
		CellsCountHint: collatedCells,
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("serialize collated data: %w", err)
	}
	if err = c.ctx.Err(); err != nil {
		return nil, nil, nil, err
	}
	if uint64(len(collatedData)) > uint64(c.config.maxCollatedBytes) {
		return nil, nil, nil, sizeLimitError{
			what:     "collated data",
			produced: uint64(len(collatedData)),
			limit:    uint64(c.config.maxCollatedBytes),
			estimate: c.limits.rebuildEstimate(),
		}
	}

	// Both limits are settled now, so a payload the goroutine held back on the
	// estimate starts here, still ahead of the two file hashes, the candidate
	// assembly, the signature and the commit. The estimate stands above the
	// bytes a collation actually produces, so this late start only ever fires
	// when the estimate was over the limit while the written bytes are not —
	// the verdict itself was already waited for above.
	start := <-started
	prepared := start.prepared
	if prepared == nil && start.blockVerdict {
		prepared = startPayload()
	}

	return collatedData, collatedRoots, prepared, nil
}

// buildCollatedRoots runs on the collated-data goroutine, so it must stay
// read-only over c.usage, c.limits, c.lanes and c.collatedProofEstimate — the
// untraced c.oldRoot read below is what keeps the read set from recording new
// reads while the block branch serializes concurrently.
func (c *collation) buildCollatedRoots(consensusExtra, stateUpdate *cell.Cell) ([]*cell.Cell, error) {
	roots := []*cell.Cell{consensusExtra}
	if c.master != nil {
		var err error
		roots, err = c.masterCollatedPrefix(consensusExtra)
		if err != nil {
			return nil, err
		}
	}
	if c.config.capabilities&capFullCollatedData == 0 {
		return roots, nil
	}
	if err := c.ctx.Err(); err != nil {
		return nil, err
	}

	if c.master == nil {
		for i := 0; i < c.previousCount(); i++ {
			previous := c.previousAt(i)
			if previous.ID.SeqNo == 0 {
				continue
			}
			proof := c.previousBlockProofs[i]
			if proof == nil {
				var err error
				proof, err = c.buildPreviousBlockStateProof(previous)
				if err != nil {
					return nil, err
				}
			}
			roots = append(roots, proof)
		}

		// The reference full-collated path selects cells by the global hashes
		// observed by ProofStorageStat, not by the paths they were read through. A split
		// or merge can rebuild an equal dictionary subtree under a synthetic path;
		// the validator still needs the original predecessor occurrence of every
		// hash read through that view.
		loaded := c.collatedProofEstimate.loadedHashes()
		// Applying the state update walks predecessor cells no semantic read may
		// have reached, and a validator applies it to this very proof. Which
		// cells those are depends on the format: a MERKLE_UPDATE compares the
		// structure of its own source proof against the predecessor, a compact
		// update loads every cell its bitmap opens — and the reference
		// validator throws on one that the proof left pruned
		// (CompactMerkleUpdate::apply over the virtualized previous state).
		// The compact generator already walked the bitmap and reported the
		// set, so nothing is derived again here.
		var updateSource proofSeenHashSet
		if c.config.globalVersion >= compactStateUpdateVersion {
			updateSource = compactUpdateSourceCells(c.updateSourceCells, loaded)
		} else {
			var err error
			updateSource, err = merkleUpdateSourceShape(stateUpdate)
			if err != nil {
				return nil, fmt.Errorf("collect state update source shape: %w", err)
			}
		}
		// The read set is handed in as the resolver because it holds the loaded
		// form of everything this walk keeps that the collation already touched;
		// without it a lazy predecessor is paged in a second time to build a proof
		// over cells that are already in memory. The selection is still the hash
		// predicate above, so the proof bytes do not depend on it.
		// The read set's size is handed over as the memo capacity. It is the only
		// figure available on this goroutine that bounds the walk — the proof
		// keeps the cells the record saw, plus the boundaries under them — and on
		// a mainnet block it is a third over, where reaching the same table by
		// doubling from sixteen entries allocates nearly three times what the
		// table ends up holding and discards the rest. Capacity only: the hash
		// predicate above is what decides the bytes.
		// Parallel like the state update's own two proofs: the walk clones and
		// hashes an already-resident selection (the read set holds the loaded
		// form of everything the predicate keeps), so branch workers split real
		// work — measured 2.9 → 1.35 ms on the mainnet block, which is most of
		// the serialize-candidate stage this call sits inside. Byte identity
		// across worker counts and both predecessor shapes is pinned by the
		// full-collated goldens and the payload-hint fixtures.
		previousStateProof, err := c.oldRoot.WithoutTrace().CreateHashUsageProofResolvedSizedParallel(func(hash cell.Hash) bool {
			return loaded.loaded(hash) || updateSource.emitted(hash)
		}, c.usage.RecordedCell, c.usage.Size(), collationParallelism)
		if err != nil {
			return nil, fmt.Errorf("build previous state proof: %w", err)
		}
		if c.topology.kind == topologyAfterMerge {
			body := previousStateProof.MustPeekRef(0)
			for i := 0; i < 2; i++ {
				proof, proofErr := cell.CreateMerkleProof(body.MustPeekRef(i))
				if proofErr != nil {
					return nil, fmt.Errorf("build merge predecessor state proof %d: %w", i, proofErr)
				}
				roots = append(roots, proof)
			}
		} else {
			roots = append(roots, previousStateProof)
		}

	}

	roots = append(roots, c.fullCollatedProofs...)

	var storageProofs map[cell.Hash]*cell.Cell
	var storageBuilders map[cell.Hash]*cell.MerkleProofBuilder
	for _, lane := range c.lanes {
		if !lane.touched || lane.initialStorageStat == nil {
			continue
		}
		// The emitted proof has to cover every dictionary node that any
		// transaction of this account reads, not only the first one's: the
		// verifier binds one proof per account and then replays the whole
		// sequence against it, so a branch a later transaction descends into
		// would meet a pruned boundary and the executor would refuse the
		// dictionary outright. The builder stays live for the whole collation;
		// its record callback accounts for proof growth without constructing an
		// intermediate proof, and this one CreateProof yields the union of every
		// read the account made.
		//
		// It also has to cover every OTHER account bound to the same dictionary,
		// for the same reason one step out: the collated data carries one proof
		// per dictionary hash, not per account, and each of those accounts
		// replays its own walk against it. That union is not assembled here —
		// it is already true of the builder, because sharedAccountStorageProof
		// hands every such account the same recorder. All this loop must do is
		// emit each distinct builder once; keying the emitted map by dictionary
		// hash while creating the proof per lane is exactly the defect this
		// guards against, since the last lane's assignment would win and every
		// other account's branches would reach the validator pruned.
		//
		// A missing builder is an internal invariant break, not a case to fall
		// back on: a lane gets its storage stat and its builder in the same
		// branch, and full collated data is exactly the mode that sets both. The
		// substitute this used to make — a plain Merkle proof of the whole
		// dictionary — is not the same object, since nothing prunes it, so it
		// would silently emit a BOC far larger than the size estimate admitted
		// against.
		if lane.storageProof == nil {
			return nil, fmt.Errorf("collated account storage proof: account %x has a storage stat without a proof builder", lane.key)
		}
		// An untouched builder produces an all-pruned proof. Shipping that proof
		// is not merely useless: the validator binds it as the account storage
		// dictionary and then cannot serve the first lookup. The reference omits
		// the proof when the transaction made no storage-stat updates. Any real
		// dictionary access starts at the root, so its presence in the read set is
		// the equivalent signal here.
		if !accountStorageProofUsed(lane.storageProof) {
			continue
		}
		hash := lane.initialStorageStat.HashKey()
		if shared, seen := storageBuilders[hash]; seen {
			// Two lanes on one dictionary that do not share a recorder cannot be
			// reconciled at this point — only one proof can be shipped for the
			// hash — so this is raised rather than papered over.
			if shared != lane.storageProof {
				return nil, fmt.Errorf(
					"collated account storage proof: account %x does not share the traced builder of storage dict %x",
					lane.key,
					hash,
				)
			}
			continue
		}
		proof, err := lane.storageProof.CreateProof()
		if err != nil {
			return nil, fmt.Errorf("build account storage stat proof %x: %w", hash, err)
		}
		proof = wrapAccountStorageProof(proof)
		if storageProofs == nil {
			storageProofs = make(map[cell.Hash]*cell.Cell)
			storageBuilders = make(map[cell.Hash]*cell.MerkleProofBuilder)
		}
		storageProofs[hash] = proof
		storageBuilders[hash] = lane.storageProof
	}
	hashes := make([]cell.Hash, 0, len(storageProofs))
	for hash := range storageProofs {
		hashes = append(hashes, hash)
	}
	sort.Slice(hashes, func(i, j int) bool {
		return bytes.Compare(hashes[i][:], hashes[j][:]) < 0
	})
	for _, hash := range hashes {
		roots = append(roots, storageProofs[hash])
	}
	if c.config.globalVersion >= 16 {
		var err error
		roots, err = encodeCollatedProofTrees(roots)
		if err != nil {
			return nil, err
		}
	}

	verified, err := verifyCollatedRoots(roots, c.header.GenUtime)
	if err != nil {
		return nil, fmt.Errorf("verify constructed full collated data: %w", err)
	}
	if c.master == nil {
		if err = verifyCollatedPredecessors(&verified, c.req.previous, c.req.previous2); err != nil {
			return nil, fmt.Errorf("verify constructed predecessor proofs: %w", err)
		}
	}
	if err = verifyCollatedNeighborStates(&verified, c.req.neighbors); err != nil {
		return nil, fmt.Errorf("verify constructed neighbor proofs: %w", err)
	}

	return roots, nil
}

// importedInternalMessages is the prefix of the acquired cut this block
// actually took. The proof walk stops at the bound the block claims, so only
// these messages can be found inside it — checking the whole cut against the
// walk would report every message the block declined to import as missing from
// its source, which is not a defect but the block limit doing its job.
func (c *collation) importedInternalMessages() []*msgpool.InternalMessage {
	all := c.req.internalMessages()
	if c.internalsCursor >= len(all) {
		return all
	}
	return all[:c.internalsCursor]
}

// buildDeferredCollatedProofs builds the neighbour proofs — for a shard from
// finishShard, for the masterchain from finishMaster, both after the import
// phase — and replaces the carried estimate with what they actually cost.
// Anything the walk added to the read set is charged through the ordinary proof
// estimator; only the fixed part moves here.
func (c *collation) buildDeferredCollatedProofs() error {
	if c.req.fullCollatedProofs == nil {
		return nil
	}
	if err := c.prepareFullCollatedProofs(); err != nil {
		return err
	}
	roots := make([]*cell.Cell, 0, len(c.fullCollatedProofs))
	roots = append(roots, c.fullCollatedProofs...)
	if c.config.globalVersion >= 16 {
		var err error
		roots, err = encodeCollatedProofTrees(roots)
		if err != nil {
			return err
		}
	}
	size, err := collatedBOCSize(roots)
	if err != nil {
		return fmt.Errorf("estimate neighbor collated proofs: %w", err)
	}
	c.builder.observeNeighborProofBytes(c.shard, int(min(size, uint64(math.MaxInt32))))
	c.collatedFixedEstimate = c.collatedCheapEstimate + size
	c.updateCollatedEstimate()

	return nil
}

func (c *collation) prepareFullCollatedProofs() error {
	if c.req.fullCollatedProofs == nil {
		return nil
	}
	scan := c.fullCollatedQueueScan()
	built, err := c.req.fullCollatedProofs.BuildFullCollatedProofs(c.ctx, FullCollatedProofRequest{
		Previous:  c.req.previous,
		Previous2: c.req.previous2,
		Neighbors: c.req.neighbors,
		Internals: c.importedInternalMessages(),
		QueueScan: scan,
	})
	if err != nil {
		return fmt.Errorf("build full collated neighbor proofs: %w", err)
	}
	if err = c.ctx.Err(); err != nil {
		return err
	}
	proofs, err := canonicalCollatedProofs(built.Roots)
	if err != nil {
		return err
	}
	c.fullCollatedProofs = proofs
	// A budgeted scan is the drained claim asking whether it can afford itself.
	// The answer decides updateProcessedInfo: claim only what this proof covers.
	if scan != nil && scan.Budget != 0 {
		c.drainedClaimProvable = built.ScanExhausted
	}

	return nil
}

// fullCollatedQueueScan is the prefix the block's collated proof must cover: the
// queue below the bound the block claims, which is exactly what the validator
// walks (verifySourceProcessed). It is read after execution, so the bound is
// what the block actually consumed rather than whatever the message pool
// offered — the reference bounds its proof the same way, by what its merger
// reached before the block limit stopped it.
func (c *collation) fullCollatedQueueScan() *FullCollatedQueueScan {
	bound, ok := c.prospectiveProcessedBound()
	if !ok {
		// No claim, so the validator starts no scan and nothing is owed.
		return nil
	}
	scan := &FullCollatedQueueScan{Target: c.shard, LT: bound.lt, Hash: bound.hash}
	if bound.hash == processedInfinityHash && c.master == nil {
		// The drained claim covers everything below the reference lt, which on a
		// backed-up shard is the whole prefix, bought for zero imported
		// messages. Budget it: if the walk does not finish, the claim is
		// abandoned rather than paid for.
		//
		// The masterchain is exempt, and claims unconditionally as the reference
		// does (update_processed_upto never drops a claim). The budget answers a
		// shard's backlog, where the prefix is every message the shard's
		// neighbours ever sent it; the masterchain's prefix is only what the
		// shards enqueued to the masterchain itself and have not dequeued yet —
		// a few entries in the ordinary case, and bounded by the shards' own
		// cleanup even when it is not. Budgeting it would have no proof to save
		// and a cost the shard case does not have: nearly every masterchain
		// block imports nothing (7 of 13.6k a day on the stand), so a shard
		// holding more than the budget of processed-but-undequeued entries would
		// stop every one of those blocks from advancing ProcessedInfo, silently,
		// until an import moved the bound the other way.
		scan.Budget = drainedQueueScanBudget
	}

	return scan
}

// trackAccountStorageProof charges growth of the account's shared storage-stat
// proof after every committed transaction. Reads feed the estimator directly
// from ReadSet's first-record callback, so this path neither walks the proof nor
// serializes it. The estimate prices every loaded cell with the BOC format's
// maximum reference width, every unread child as the boundary proof generation
// emits (a full terminal cell or a pruned branch), and the fixed wrapper/header
// overhead; it is therefore no smaller than the standalone wrapped proof BOC
// this function used to build.
//
// Accounts with the same initial dictionary share both recorder and estimator.
// charged is their common high-watermark, so a later account or transaction pays
// only growth of the one proof buildCollatedRoots will emit, never another copy.
func (c *collation) trackAccountStorageProof(lane *accountLane) {
	if !c.fullCollated || lane.initialStorageStat == nil {
		return
	}
	if !accountStorageProofUsed(lane.storageProof) {
		return
	}
	hash := lane.initialStorageStat.HashKey()
	shared := c.accountStorageProofs[hash]
	estimate := shared.estimatedBOCSize()
	if estimate <= shared.charged {
		return
	}
	charge := estimate - shared.charged
	shared.charged = estimate
	if math.MaxUint64-c.collatedFixedEstimate < charge {
		c.collatedFixedEstimate = math.MaxUint64
	} else {
		c.collatedFixedEstimate += charge
	}
	c.updateCollatedEstimate()
}

func accountStorageProofUsed(builder *cell.MerkleProofBuilder) bool {
	_, used := builder.ReadSet().Contains(builder.OriginalRoot().HashKey())
	return used
}

func wrapAccountStorageProof(proof *cell.Cell) *cell.Cell {
	return cell.BeginCell().
		MustStoreUInt(0x37c1e3fc, 32). // account_storage_dict_proof#37c1e3fc
		MustStoreRef(proof).
		EndCell()
}

func (c *collation) buildPreviousBlockStateProof(previous *PreviousBlock) (*cell.Cell, error) {
	blockRoot := previous.Block
	if blockRoot == nil {
		return nil, fmt.Errorf("%w: full collated data requires the previous block root", ErrInvalidInput)
	}
	if !equalCellHashBytes(blockRoot, previous.ID.RootHash) {
		return nil, fmt.Errorf("%w: previous block root differs from its block id", ErrInvalidInput)
	}

	var block tlb.Block
	if err := parseExact(&block, blockRoot.WithoutTrace()); err != nil {
		return nil, fmt.Errorf("%w: decode previous block: %v", ErrInvalidInput, err)
	}
	if block.BlockInfo.SeqNo != previous.ID.SeqNo ||
		block.BlockInfo.Shard.WorkchainID != previous.ID.Workchain ||
		int64(block.BlockInfo.Shard.GetShardID()) != previous.ID.Shard {
		return nil, fmt.Errorf("%w: previous block header differs from its block id", ErrInvalidInput)
	}
	// Binding the update to the supplied state is the whole check, and it is the
	// header and one hash-and-depth comparison. Walking the update to prove it
	// internally consistent is work the reference does not do —
	// create_block_state_proof validates the header and nothing more
	// (validator/impl/proof.cpp, AnyMerkleUpdate::unpack_validate_header) — and
	// for a MERKLE_UPDATE it is two full depth-first walks of the predecessor's
	// update on every collation attempt. A malformed update cannot pass the
	// comparison below: its header does not unpack, or the state it names is not
	// the one we were handed.
	//
	// The format is the previous block's own and not this collation's: the first
	// block of a new global version proves a predecessor written in the old one.
	updateHeader, err := cell.UnpackMerkleUpdateHeader(block.StateUpdate)
	if err != nil {
		return nil, fmt.Errorf("%w: previous block state update: %v", ErrInvalidInput, err)
	}
	if err = updateHeader.CheckNewRoot(previous.State.WithoutTrace()); err != nil {
		return nil, fmt.Errorf("%w: previous block state update does not produce the supplied state", ErrInvalidInput)
	}

	usage := cell.NewReadSet(blockRoot.WithoutTrace())
	var loader cell.Slice
	err = usage.Root().BeginParseInto(&loader)
	if err != nil {
		return nil, fmt.Errorf("build previous block proof: %w", err)
	}
	if _, err = loader.LoadUInt(64); err != nil {
		return nil, fmt.Errorf("build previous block proof: %w", err)
	}
	if _, err = loader.LoadRefCell(); err != nil {
		return nil, fmt.Errorf("build previous block info proof: %w", err)
	}
	if _, err = loader.LoadRefCell(); err != nil {
		return nil, fmt.Errorf("build previous value flow proof: %w", err)
	}
	stateUpdate, err := loader.LoadRefCell()
	if err != nil {
		return nil, fmt.Errorf("build previous state update proof: %w", err)
	}
	if _, err = loader.LoadRefCell(); err != nil {
		return nil, fmt.Errorf("build previous block extra proof: %w", err)
	}
	if loader.BitsLeft() != 0 || loader.RefsNum() != 0 {
		return nil, fmt.Errorf("%w: previous block has trailing data", ErrInvalidInput)
	}
	var updateLoader cell.Slice
	if err = stateUpdate.BeginParseInto(&updateLoader); err != nil {
		return nil, fmt.Errorf("load previous state update for proof: %w", err)
	}
	if updateHeader.Compact {
		// A compact update's header is plain data, and what vouches for the new
		// state hash in it is the right MERKLE_PROOF child: a reader of this
		// proof validates the header against that cell
		// (unpack_block_state_proof -> AnyMerkleUpdate::get_new_state_hash) and
		// fails on a proof that left it pruned. Its body and the old-state
		// bitmap stay out, as in the reference.
		right, rightErr := updateLoader.PeekRefCellAt(1)
		if rightErr != nil {
			return nil, fmt.Errorf("load previous state update proof child: %w", rightErr)
		}
		var rightLoader cell.Slice
		if err = right.BeginParseInto(&rightLoader); err != nil {
			return nil, fmt.Errorf("load previous state update proof child: %w", err)
		}
	}

	proof, err := usage.Proof()
	if err != nil {
		return nil, fmt.Errorf("build previous block state proof: %w", err)
	}
	return proof, nil
}

func (c *collation) previousCount() int {
	if c.req.previous2 != nil {
		return 2
	}
	return 1
}

func (c *collation) previousAt(index int) *PreviousBlock {
	if index == 0 {
		return &c.req.previous
	}
	return c.req.previous2
}

func (c *collation) updatePeakLoad() {
	c.updateCollatedEstimate()
	c.peakLoad = max(c.peakLoad, c.limits.classify())
}

func (c *collation) updateCollatedEstimate() {
	if !c.fullCollated || c.limits == nil {
		return
	}
	proofBytes := c.collatedProofEstimate.size()
	if c.config.globalVersion >= 16 {
		// A GV16 declaration occupies 38 bytes plus its four-byte root index;
		// the separator occupies another six bytes plus its index. Neighbor
		// declarations are included in their measured proofs, and storage
		// declarations fit within the existing standalone storage-proof bound.
		declarations := uint64(10)
		if c.master == nil {
			declarations += uint64(c.previousCount()) * 42
		}
		if math.MaxUint64-proofBytes < declarations {
			c.limits.collatedData = math.MaxUint64
			return
		}
		proofBytes += declarations
	}
	if math.MaxUint64-c.collatedFixedEstimate < proofBytes {
		c.limits.collatedData = math.MaxUint64
		return
	}
	c.limits.collatedData = c.collatedFixedEstimate + proofBytes
}

func consensusExtraRoot(genUtimeMS uint64) *cell.Cell {
	return cell.BeginCell().
		MustStoreUInt(consensusExtraDataTag, 32).
		MustStoreUInt(0, 32).
		MustStoreUInt(genUtimeMS, 64).
		EndCell()
}

func isMissingKey(err error) bool {
	return errors.Is(err, cell.ErrNoSuchKeyInDict)
}

// handOffSuccessor gives the next slot everything it needs to start building on
// this block, at the earliest instant it can be given: the record has just gone
// inert and nothing has been serialized yet. The whole of the tail below —
// the collated proof, both BOCs, the signature, the commit, the marker and the
// emission — then runs beside the successor instead of in front of it.
//
// It runs on the block-BOC branch rather than on the main goroutine because the
// main goroutine is already inside the collated serialization by the time the
// fence opens, and a handoff that waited for that would give away most of what
// it is for.
//
// Nothing here is speculative about the block: every value is final. What is
// speculative is that this block will be the one committed for its slot — a
// size-limit retry rebuilds it and moves its root — and that is settled by the
// producer, which adopts an offer only against the predecessor it went on to
// commit.
func (c *collation) handOffSuccessor(fileHash [32]byte, blockRoot *cell.Cell, parts *blockParts) {
	port := c.req.successor
	if port == nil || port.offer == nil {
		return
	}
	rootHash := blockRoot.HashKey()

	// The queue lineage the successor inherits, by the same rule
	// recordCandidateLocked applies when it installs this candidate: a block
	// whose predecessor was itself a candidate keeps that candidate's base,
	// while the first block of a chain becomes the base.
	queueBase := port.queueBase
	if port.candidateTip == nil {
		queueBase = port.previous
	}

	id := ton.BlockIDExt{
		Workchain: parts.header.Shard.WorkchainID,
		Shard:     int64(parts.header.Shard.GetShardID()),
		SeqNo:     parts.header.SeqNo,
		RootHash:  rootHash[:],
		FileHash:  fileHash[:],
	}
	port.noteOffered(rootHash)
	port.offer(SuccessorOffer{
		adopt: port.noteAdopted,
		token: &port.token,
		successorPayload: successorPayload{
			ID:           id,
			Root:         blockRoot,
			State:        parts.state,
			StateUpdate:  parts.stateUpdate,
			StartLT:      parts.header.StartLt,
			GenUTime:     parts.header.GenUtime,
			OutQueueSize: c.queueSize,
			StorageStats: c.storageStats,
			Externals:    c.externals,
		},
		QueueBase:    cloneQueueBase(queueBase),
		CandidateTip: cloneHashPointer(port.candidateTip),
		Previous:     clonePreviousBlocks(port.previous),
		Policy: CandidateState{
			Block:       cloneBlockID(id),
			NextSeqno:   parts.header.SeqNo + 1,
			BeforeSplit: port.policy.BeforeSplit,
		},
		Exclude:         c.processedExternals,
		predecessorSlot: port.slot,
		handoffAt:       time.Now(),
		externalWaitEnd: port.externalWaitEnd,
	})
}
