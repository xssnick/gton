package p2p

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xssnick/raptorq"
	"github.com/xssnick/tonutils-go/adnl/keys"
	"github.com/xssnick/tonutils-go/adnl/overlay"
	"github.com/xssnick/tonutils-go/tl"
)

const (
	plumtreeDeliveredLimit = 1000
	// Every announced part we lack takes an entry, so this is sized for a stall,
	// not for the steady state (~300). Together with plumtreeRepairTargetLimit it
	// is also the bound on buffered announcements.
	plumtreeMissingLimit = 4096
	// A broadcast is proven by one verified signature; the marker must outlive the
	// broadcast, so it is sized well past plumtreeMaxActiveStates.
	plumtreeProvenLimit       = 4096
	plumtreeActiveRepairLimit = 512
	plumtreeRepairTargetLimit = 5
	// OverlayOptions::PlumtreeFecOptions uses five active neighbours. Keeping
	// this exact matters for validators: every additional lazy destination gets
	// one IHAVE per FEC part.
	plumtreeActiveNeighbourLimit = 5
	plumtreeIHaveFanout          = plumtreeActiveNeighbourLimit

	plumtreeOriginalEagerLimit = 1
	plumtreeRegularEagerLimit  = 4

	plumtreePendingFeedbackTTL = 5 * time.Second
	// How long a silent eager neighbour keeps its slot. Well under
	// plumtreeBroadcastLifetime: the slot suppresses repairs for that part, so
	// waiting too long means losing the broadcast rather than repairing it.
	plumtreeEagerInactivityTTL = 30 * time.Second
	plumtreeRepairDelay        = 200 * time.Millisecond
	plumtreeRepairTimeout      = 5 * time.Second
	plumtreeRepairMTUOverhead  = 4096

	plumtreeMaxSentWithoutActivity = 50
)

// plumtreePeerSet is the required read-only view of QUIC broadcast routes.
type plumtreePeerSet interface {
	PlumtreeActivePeers(limit int) []PeerID
	PlumtreePeerReceivesBroadcasts(peer PeerID) bool
	// PlumtreePeersReceiveBroadcasts answers PlumtreePeerReceivesBroadcasts for
	// every candidate with one roster-lock acquisition, writing into out
	// (len(out) == len(peers)).
	PlumtreePeersReceiveBroadcasts(peers []PeerID, out []bool)
}

// One batched roster check, so a forward decision asks the peer set once instead
// of once per candidate. Built under e.mu from the same eager slots it answers
// for, so every looked-up peer is present by construction.
type plumtreeReceiveVerdicts struct {
	index    map[PeerID]int
	peers    []PeerID
	receives []bool
}

type plumtreeVerdictScratch struct {
	index         map[PeerID]int
	peerBuffer    [plumtreeActiveNeighbourLimit]PeerID
	receiveBuffer [plumtreeActiveNeighbourLimit]bool
	peers         []PeerID
	receives      []bool
}

func (s *plumtreeVerdictScratch) reset() {
	clear(s.index)
	if s.peers == nil {
		s.peers = s.peerBuffer[:0]
	} else {
		s.peers = s.peers[:0]
	}
	if s.receives == nil {
		s.receives = s.receiveBuffer[:0]
	} else {
		s.receives = s.receives[:0]
	}
}

func (s *plumtreeVerdictScratch) addUnique(peer PeerID) {
	if len(s.peers) < 16 {
		if slices.Contains(s.peers, peer) {
			return
		}
	} else {
		s.indexPeers()
		if _, ok := s.index[peer]; ok {
			return
		}
		s.index[peer] = len(s.peers)
	}
	s.peers = append(s.peers, peer)
}

// Larger public relay meshes share a lookup table across all 45 FEC parts.
func (s *plumtreeVerdictScratch) indexPeers() {
	if len(s.index) > 0 {
		return
	}
	if s.index == nil {
		s.index = make(map[PeerID]int, len(s.peers))
	}
	for i, peer := range s.peers {
		s.index[peer] = i
	}
}

func (v *plumtreeReceiveVerdicts) receivesBroadcasts(peer PeerID) bool {
	if len(v.index) > 0 {
		i, ok := v.index[peer]
		return ok && v.receives[i]
	}
	for i, candidate := range v.peers {
		if candidate == peer {
			return v.receives[i]
		}
	}
	return false
}

func (e *plumtreeEngine) resolveReceiveVerdictsLocked() plumtreeReceiveVerdicts {
	scratch := &e.verdictScratch
	scratch.receives = slices.Grow(scratch.receives, len(scratch.peers))
	scratch.receives = scratch.receives[:len(scratch.peers)]
	if len(scratch.peers) > 16 {
		scratch.indexPeers()
	}
	verdicts := plumtreeReceiveVerdicts{
		index:    scratch.index,
		peers:    scratch.peers,
		receives: scratch.receives,
	}
	if len(scratch.peers) == 0 {
		return verdicts
	}

	e.peers.PlumtreePeersReceiveBroadcasts(scratch.peers, scratch.receives)
	return verdicts
}

func (e *plumtreeEngine) slotReceiveVerdictsLocked(
	slot *plumtreeSlot,
) plumtreeReceiveVerdicts {
	scratch := &e.verdictScratch
	scratch.reset()
	scratch.peers = append(scratch.peers, slot.eager...)
	return e.resolveReceiveVerdictsLocked()
}

// The unique eager peers across every FEC slot, so OriginateFEC resolves the
// roster once for all 45 parts.
func (e *plumtreeEngine) fecEagerReceiveVerdictsLocked() plumtreeReceiveVerdicts {
	scratch := &e.verdictScratch
	scratch.reset()
	for treeIndex := plumtreeFECTreeOffset; treeIndex < plumtreeTreeSlots; treeIndex++ {
		slot := &e.slots[treeIndex]
		for i := range len(slot.eager) {
			scratch.addUnique(slot.eager[i])
		}
	}

	return e.resolveReceiveVerdictsLocked()
}

type plumtreeVerifier interface {
	VerifyPlumtree(ctx context.Context, request plumtreeVerification) (PeerID, error)
}

type plumtreeVerification struct {
	From        PeerID
	Source      keys.PublicKeyED25519
	Certificate plumtreeCertificate
	DataSize    uint32
	SignedData  []byte
	Signature   []byte
}

type plumtreeCertificateKind uint8

const (
	plumtreeCertificateUnknown plumtreeCertificateKind = iota
	plumtreeCertificateEmpty
	plumtreeCertificateLegacy
	plumtreeCertificateV2
)

type plumtreeCertificate struct {
	kind   plumtreeCertificateKind
	legacy overlay.Certificate
	v2     overlay.CertificateV2
}

func decodePlumtreeIdentity(
	sourceValue any,
	certificateValue any,
) (keys.PublicKeyED25519, plumtreeCertificate, error) {
	source, ok := sourceValue.(keys.PublicKeyED25519)
	if !ok {
		return keys.PublicKeyED25519{}, plumtreeCertificate{}, fmt.Errorf(
			"unsupported Plumtree source type %T",
			sourceValue,
		)
	}

	var certificate plumtreeCertificate
	switch value := certificateValue.(type) {
	case overlay.CertificateEmpty:
		certificate.kind = plumtreeCertificateEmpty
	case overlay.Certificate:
		certificate.kind = plumtreeCertificateLegacy
		certificate.legacy = value
	case overlay.CertificateV2:
		certificate.kind = plumtreeCertificateV2
		certificate.v2 = value
	default:
		return keys.PublicKeyED25519{}, plumtreeCertificate{}, fmt.Errorf(
			"unsupported Plumtree certificate type %T",
			certificateValue,
		)
	}

	return source, certificate, nil
}

func (c plumtreeCertificate) protocolValue() any {
	switch c.kind {
	case plumtreeCertificateEmpty:
		return overlay.CertificateEmpty{}
	case plumtreeCertificateLegacy:
		return c.legacy
	case plumtreeCertificateV2:
		return c.v2
	default:
		panic("invalid Plumtree certificate")
	}
}

// Ownership of both slices moves to the engine. Message is the one retained
// protocol buffer; Body and decoded byte fields backed by it are immutable
// views. Wire accounting therefore counts len(Message) exactly once.
type plumtreePayloadWire struct {
	Message []byte
	Body    []byte
}

type plumtreeSimpleEnvelope struct {
	Message BroadcastPlumtreeSimple
	Wire    plumtreePayloadWire
}

type plumtreeFECEnvelope struct {
	Message BroadcastPlumtreeFEC
	Wire    plumtreePayloadWire
}

type plumtreeOutboundKind uint8

const (
	plumtreeOutboundPayload plumtreeOutboundKind = iota + 1
	plumtreeOutboundIHave
	plumtreeOutboundPrune
	plumtreeOutboundUseful
)

type plumtreeOutboundControl struct {
	key       plumtreePartKey
	timestamp float64
	// IHAVE references protocol metadata that is immutable after verification.
	part *plumtreePartState
}

type plumtreeOutboundAction struct {
	Kind    plumtreeOutboundKind
	To      PeerID
	Wire    []byte
	Control plumtreeOutboundControl
}

type plumtreeRepairAction struct {
	ID            uint64
	To            PeerID
	Request       RepairPlumtreePart
	Timeout       time.Duration
	MaxAnswerSize uint64
}

type plumtreeDelivery struct {
	Source      PeerID
	SourceKey   ed25519.PublicKey
	Immediate   PeerID
	BroadcastID [sha256.Size]byte
	Data        []byte
}

type plumtreeActions struct {
	Outbounds  []plumtreeOutboundAction
	Deliveries []plumtreeDelivery
	// Buffered announcers of a part whose deadline has passed. The caller verifies
	// them off the engine lock and feeds the survivors back through
	// StartVerifiedRepair, which is the only place a repair query is built.
	Candidates []plumtreeRepairCandidate
}

type plumtreeEngineConfig struct {
	LocalID           PeerID
	IsOriginalSender  bool
	CanOriginate      bool
	RebroadcastFanout int
	Now               func() time.Time
}

type plumtreePartKey struct {
	broadcastID [sha256.Size]byte
	partIndex   int32
	treeIndex   int32
}

type plumtreePayloadContext struct {
	from        PeerID
	expectedKey plumtreePartKey
	partSource  plumtreePartSource
}

type plumtreePendingPeer struct {
	id   PeerID
	sent time.Time
}

type plumtreeSlot struct {
	eager   []PeerID
	pending []plumtreePendingPeer
}

type plumtreePeerActivity struct {
	references      uint16
	lastActive      time.Time
	sentSinceActive uint32
}

type plumtreePartState struct {
	partIndex   int32
	treeIndex   int32
	timestamp   float64
	dataSize    int32
	dataHash    [sha256.Size]byte
	sourceKey   keys.PublicKeyED25519
	certificate plumtreeCertificate
	signature   []byte
	wire        plumtreePayloadWire

	fullSentTo []PeerID
	// Each part is forwarded once against one active-neighbour snapshot.
	advertisedTo []PeerID
}

type plumtreeFECState struct {
	broadcastID           [sha256.Size]byte
	firstSource           PeerID
	fullDataHash          [sha256.Size]byte
	firstSeen             time.Time
	flags                 int32
	fullDataSize          int32
	partSize              int32
	isDelivered           bool
	hasDecodeFailed       bool
	partCount             uint8
	decoderPartCount      uint8
	retainedWireBytes     uint64
	decoderEstimatedBytes uint64

	// decodeMu serialises RaptorQ work for this broadcast outside the engine lock.
	// Lock order is decodeMu -> mu. decoder, decodeBuffer and decoderPartCount
	// belong to decodeMu; clearing decoder/decodeBuffer and setting decoderReleased
	// additionally require mu. The decoder is built lazily on the first symbol, so
	// "completed or failed" is decoderReleased, not a nil decoder.
	decodeMu        sync.Mutex
	decoder         *raptorq.Decoder
	decoderReleased bool
	decodeBuffer    []byte
	parts           [plumtreeFECTotalParts]*plumtreePartState

	previous *plumtreeFECState
	next     *plumtreeFECState
}

type plumtreeSimpleState struct {
	broadcastID       [sha256.Size]byte
	source            PeerID
	data              []byte
	firstSeen         time.Time
	part              plumtreePartState
	retainedWireBytes uint64

	previous *plumtreeSimpleState
	next     *plumtreeSimpleState
}

// A part we are waiting on, and the sole repair timer. repairAt is always
// creation + plumtreeRepairDelay, which is what keeps the list ordered by
// deadline and lets NextAlarm and the Alarm drain read only the head.
//
// announcers are the buffered IHAVEs for this part, capped so a part is never
// asked of more peers than plumtreeRepairTargetLimit. The first askedCount of
// them have already been handed out for repair (C++ sent_repair_targets).
type plumtreeMissingPart struct {
	key            plumtreePartKey
	repairAt       time.Time
	announcers     [plumtreeRepairTargetLimit]*plumtreeAnnouncement
	announcerCount uint8
	askedCount     uint8

	previous *plumtreeMissingPart
	next     *plumtreeMissingPart
}

type plumtreeRepairAttempt struct {
	from PeerID
	key  plumtreePartKey
}

type plumtreeEngine struct {
	mu sync.Mutex

	budget            *plumtreeMemoryBudget
	localID           PeerID
	isOriginalSender  bool
	canOriginate      bool
	localEagerLimit   int
	rebroadcastFanout int
	sampleScratch     []int
	sampleSet         map[int]struct{}
	now               func() time.Time
	peers             plumtreePeerSet
	verifier          plumtreeVerifier
	stats             *plumtreeStats
	// verdictScratch is reused only while mu is held. Returned verdict views
	// stay valid until the next roster resolution in the same critical section.
	verdictScratch plumtreeVerdictScratch

	slots           [plumtreeTreeSlots]plumtreeSlot
	activities      map[PeerID]plumtreePeerActivity
	simpleEager     sync.Map
	originalRole    atomic.Bool
	eagerMembership sync.Map // peer IDs with at least one eager tree, read by the roster without taking mu

	fecStates    map[[sha256.Size]byte]*plumtreeFECState
	fecOldest    *plumtreeFECState
	fecNewest    *plumtreeFECState
	simpleStates map[[sha256.Size]byte]*plumtreeSimpleState
	simpleOldest *plumtreeSimpleState
	simpleNewest *plumtreeSimpleState

	missing       map[plumtreePartKey]*plumtreeMissingPart
	missingOldest *plumtreeMissingPart
	missingNewest *plumtreeMissingPart

	// Unverified IHAVEs, bucketed per announcing peer. See
	// plumtree_announcements.go.
	announcements map[PeerID]*plumtreePeerAnnouncements
	// Broadcast ids proven to exist by one verified signature, so the rest of their
	// IHAVEs can be taken on trust. See plumtree_announcements.go.
	proven plumtreeRingSet[[sha256.Size]byte]
	// Earliest retention deadline, cached so NextAlarm stays an O(1) read instead
	// of a scan on every run-loop turn.
	stateExpireNext   time.Time
	pendingExpireNext time.Time

	repairs      map[uint64]plumtreeRepairAttempt
	nextRepairID uint64

	delivered    plumtreeRingSet[[sha256.Size]byte]
	notFoundBody []byte
	closed       bool
}

// newPlumtreeEngine requires the node-owned budget shared by all its engines.
func newPlumtreeEngine(
	config plumtreeEngineConfig,
	budget *plumtreeMemoryBudget,
	peers plumtreePeerSet,
	verifier plumtreeVerifier,
	stats *plumtreeStats,
) (*plumtreeEngine, error) {
	notFoundBody, err := tl.Serialize(BroadcastNotFound{}, true)
	if err != nil {
		return nil, fmt.Errorf("serialize Plumtree not-found answer: %w", err)
	}

	localEagerLimit := plumtreeRegularEagerLimit
	if config.RebroadcastFanout > 0 {
		config.IsOriginalSender = true
		localEagerLimit = config.RebroadcastFanout
	} else if config.IsOriginalSender {
		localEagerLimit = plumtreeOriginalEagerLimit
	}

	if stats != nil {
		stats.original.Store(config.IsOriginalSender)
	}
	engine := &plumtreeEngine{
		rebroadcastFanout: config.RebroadcastFanout,
		budget:            budget,
		localID:           config.LocalID,
		isOriginalSender:  config.IsOriginalSender,
		canOriginate:      config.CanOriginate || config.IsOriginalSender,
		localEagerLimit:   localEagerLimit,
		now:               config.Now,
		peers:             peers,
		verifier:          verifier,
		stats:             stats,
		activities:        make(map[PeerID]plumtreePeerActivity),
		fecStates:         make(map[[sha256.Size]byte]*plumtreeFECState),
		simpleStates:      make(map[[sha256.Size]byte]*plumtreeSimpleState),
		missing:           make(map[plumtreePartKey]*plumtreeMissingPart),
		announcements:     make(map[PeerID]*plumtreePeerAnnouncements),
		repairs:           make(map[uint64]plumtreeRepairAttempt),
		delivered:         newPlumtreeRingSet[[sha256.Size]byte](plumtreeDeliveredLimit),
		proven:            newPlumtreeRingSet[[sha256.Size]byte](plumtreeProvenLimit),
		notFoundBody:      notFoundBody,
	}
	engine.originalRole.Store(config.IsOriginalSender)
	return engine, nil
}

func (e *plumtreeEngine) Close() {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return
	}
	e.closed = true

	for e.fecOldest != nil {
		e.removeFECStateLocked(e.fecOldest)
	}
	for e.simpleOldest != nil {
		e.removeSimpleStateLocked(e.simpleOldest)
	}

	e.slots = [plumtreeTreeSlots]plumtreeSlot{}
	e.activities = nil
	e.eagerMembership.Clear()
	e.simpleEager.Clear()
	e.fecStates = nil
	e.simpleStates = nil
	e.missing = nil
	e.missingOldest = nil
	e.missingNewest = nil
	e.announcements = nil
	e.repairs = nil
	e.delivered = plumtreeRingSet[[sha256.Size]byte]{}
	e.proven = plumtreeRingSet[[sha256.Size]byte]{}
	e.verdictScratch = plumtreeVerdictScratch{}
	e.notFoundBody = nil
}

// SetOriginalSender updates the public-overlay role derived from an active
// local validator session. C++ recreates the overlay when this role changes;
// clearing the peer topology here gives the same routing transition without
// discarding retained broadcast and repair state.
func (e *plumtreeEngine) SetOriginalSender(original bool) {
	e.mu.Lock()
	defer e.mu.Unlock()

	original = original || e.rebroadcastFanout > 0
	if e.closed || e.isOriginalSender == original {
		return
	}

	e.isOriginalSender = original
	e.originalRole.Store(original)
	if e.stats != nil {
		e.stats.original.Store(original)
	}
	e.localEagerLimit = plumtreeRegularEagerLimit
	if original {
		e.localEagerLimit = plumtreeOriginalEagerLimit
	}

	for i := range e.slots {
		slot := &e.slots[i]
		for len(slot.eager) > 0 {
			e.removeEagerAtLocked(slot, len(slot.eager)-1)
		}
		slot.pending = nil
	}
}

func (s *plumtreeSlot) hasEager(peer PeerID) bool {
	return slices.Contains(s.eager, peer)
}

func (s *plumtreeSlot) eagerIndex(peer PeerID) int {
	for i := range len(s.eager) {
		if s.eager[i] == peer {
			return i
		}
	}
	return -1
}

func (s *plumtreeSlot) pendingIndex(peer PeerID) int {
	for i := range len(s.pending) {
		if s.pending[i].id == peer {
			return i
		}
	}
	return -1
}

func (s *plumtreeSlot) removePendingAt(index int) {
	last := len(s.pending) - 1
	s.pending[index] = s.pending[last]
	s.pending[last] = plumtreePendingPeer{}
	s.pending = s.pending[:last]
}

func (s *plumtreeSlot) removePending(peer PeerID) bool {
	index := s.pendingIndex(peer)
	if index < 0 {
		return false
	}
	s.removePendingAt(index)
	return true
}

func (s *plumtreeSlot) expirePending(now time.Time) {
	expiredBefore := now.Add(-plumtreePendingFeedbackTTL)
	for i := 0; i < len(s.pending); {
		if !s.pending[i].sent.After(expiredBefore) {
			s.removePendingAt(i)
			continue
		}
		i++
	}
}

func (s *plumtreeSlot) reservePending(peer PeerID, now time.Time) {
	if index := s.pendingIndex(peer); index >= 0 {
		s.pending[index].sent = now
		return
	}

	s.pending = append(s.pending, plumtreePendingPeer{
		id:   peer,
		sent: now,
	})
}

func (p *plumtreePartState) wasSentTo(peer PeerID) bool {
	return slices.Contains(p.fullSentTo, peer)
}

func (p *plumtreePartState) addFullSent(peer PeerID) {
	p.fullSentTo = append(p.fullSentTo, peer)
}

func (p *plumtreePartState) wasAdvertisedTo(peer PeerID) bool {
	return slices.Contains(p.advertisedTo, peer)
}

func (p *plumtreePartState) addAdvertised(peer PeerID) {
	p.advertisedTo = append(p.advertisedTo, peer)
}

func (e *plumtreeEngine) canReserveFeedbackLocked(
	slot *plumtreeSlot,
	peer PeerID,
	now time.Time,
) bool {
	slot.expirePending(now)
	if slot.hasEager(peer) || slot.pendingIndex(peer) >= 0 {
		return true
	}
	return len(slot.eager)+len(slot.pending) < e.localEagerLimit
}

func (e *plumtreeEngine) acceptsEagerMTU(peer PeerID) bool {
	return !e.originalRole.Load() && e.isEager(peer)
}

func (e *plumtreeEngine) isEager(peer PeerID) bool {
	_, ok := e.eagerMembership.Load(peer)
	return ok
}

func (e *plumtreeEngine) addEagerReferenceLocked(peer PeerID, now time.Time) {
	activity := e.activities[peer]
	activity.references++
	if activity.references == 1 {
		activity.lastActive = now
		e.eagerMembership.Store(peer, struct{}{})
	}
	e.activities[peer] = activity
}

func (e *plumtreeEngine) removeEagerReferenceLocked(peer PeerID) {
	activity := e.activities[peer]
	activity.references--
	if activity.references == 0 {
		delete(e.activities, peer)
		e.eagerMembership.Delete(peer)
		return
	}
	e.activities[peer] = activity
}

func (e *plumtreeEngine) noteActiveLocked(peer PeerID, now time.Time) {
	activity, ok := e.activities[peer]
	if !ok {
		return
	}
	activity.lastActive = now
	activity.sentSinceActive = 0
	e.activities[peer] = activity
}

func (e *plumtreeEngine) removeEagerAtLocked(slot *plumtreeSlot, index int) {
	peer := slot.eager[index]
	last := len(slot.eager) - 1
	slot.eager[index] = slot.eager[last]
	slot.eager[last] = PeerID{}
	slot.eager = slot.eager[:last]
	if slot == &e.slots[plumtreeSimpleTree] {
		e.simpleEager.Delete(peer)
	}
	e.removeEagerReferenceLocked(peer)
}

func (e *plumtreeEngine) removeEagerLocked(slot *plumtreeSlot, peer PeerID) {
	if index := slot.eagerIndex(peer); index >= 0 {
		e.removeEagerAtLocked(slot, index)
	}
	slot.removePending(peer)
}

func (e *plumtreeEngine) promoteEagerLocked(
	slot *plumtreeSlot,
	peer PeerID,
	force bool,
	now time.Time,
) {
	slot.expirePending(now)
	slot.removePending(peer)
	if peer.IsZero() || slot.hasEager(peer) {
		return
	}
	if !force && len(slot.eager) >= e.localEagerLimit {
		return
	}
	if force && len(slot.eager) >= e.localEagerLimit {
		e.removeEagerAtLocked(slot, rand.IntN(len(slot.eager)))
	}

	slot.eager = append(slot.eager, peer)
	if slot == &e.slots[plumtreeSimpleTree] {
		e.simpleEager.Store(peer, struct{}{})
	}
	e.addEagerReferenceLocked(peer, now)
}

// Resolves the roster once for all slots rather than per slot. The verdicts must
// cover the simple tree too: receivesBroadcasts reports false for a peer it was
// not asked about, which would read as "gone" for a healthy one.
func (e *plumtreeEngine) expireInactiveEagerLocked(now time.Time) {
	scratch := &e.verdictScratch
	scratch.reset()
	for i := range e.slots {
		slot := &e.slots[i]
		for j := range len(slot.eager) {
			scratch.addUnique(slot.eager[j])
		}
	}
	if len(scratch.peers) == 0 {
		return
	}

	verdicts := e.resolveReceiveVerdictsLocked()
	for i := range e.slots {
		e.removeInactiveEagerLocked(&e.slots[i], now, &verdicts)
	}
}

func (e *plumtreeEngine) removeInactiveEagerLocked(
	slot *plumtreeSlot,
	now time.Time,
	verdicts *plumtreeReceiveVerdicts,
) {
	inactiveBefore := now.Add(-plumtreeEagerInactivityTTL)
	for i := 0; i < len(slot.eager); {
		peer := slot.eager[i]
		activity, ok := e.activities[peer]
		if !ok || activity.lastActive.After(inactiveBefore) {
			i++
			continue
		}

		isInactive := !verdicts.receivesBroadcasts(peer) ||
			activity.sentSinceActive > plumtreeMaxSentWithoutActivity
		if !isInactive {
			i++
			continue
		}

		slot.removePending(peer)
		e.removeEagerAtLocked(slot, i)
	}
}

func (e *plumtreeEngine) registerFullSendLocked(
	slot *plumtreeSlot,
	part *plumtreePartState,
	peer PeerID,
	now time.Time,
) {
	if slot.hasEager(peer) {
		slot.removePending(peer)
		activity := e.activities[peer]
		activity.sentSinceActive++
		e.activities[peer] = activity
	} else {
		slot.reservePending(peer, now)
		e.notePendingDeadlineLocked(now.Add(plumtreePendingFeedbackTTL))
	}
	part.addFullSent(peer)
}

func (e *plumtreeEngine) RemovePeer(peer PeerID) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return
	}

	for i := range e.slots {
		e.removeEagerLocked(&e.slots[i], peer)
	}
	e.dropPeerAnnouncementsLocked(peer)
}

func (e *plumtreeEngine) statsEagerPeers(
	treeIndex int32,
) plumtreeStatsEagerPeers {
	e.mu.Lock()
	defer e.mu.Unlock()

	return plumtreeStatsEagerPeers{peers: slices.Clone(e.slots[treeIndex].eager)}
}

func (e *plumtreeEngine) statsEagerSnapshot(
	rotatingTree int32,
) plumtreeStatsEagerSnapshot {
	e.mu.Lock()
	defer e.mu.Unlock()

	return plumtreeStatsEagerSnapshot{
		simple:   plumtreeStatsEagerPeers{peers: slices.Clone(e.slots[plumtreeSimpleTree].eager)},
		rotating: plumtreeStatsEagerPeers{peers: slices.Clone(e.slots[rotatingTree].eager)},
	}
}
