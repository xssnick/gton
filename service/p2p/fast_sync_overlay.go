package p2p

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xssnick/gton/service/p2p/internal/fastsync"
	sharddomain "github.com/xssnick/gton/service/shard"
	"github.com/xssnick/tonutils-go/adnl/overlay"
	"github.com/xssnick/tonutils-go/ton"
)

const fastSyncRandomPeersTimeout = 5 * time.Second

// FastSyncState is the config and current shard set needed to reconcile
// FastSync overlays after a masterchain state transition.
type FastSyncState struct {
	Roster                     FastSyncValidatorRoster
	Registry                   *ProtectedOverlayRegistry
	MasterchainUnixTime        uint32
	PublicWarmupPeriod         time.Duration
	Shards                     []FastSyncShard
	MasterchainPlumtreeEnabled bool
	ShardPlumtreeEnabled       bool
}

type fastSyncOverlaySpec struct {
	roster            FastSyncValidatorRoster
	registry          *ProtectedOverlayRegistry
	rosterFingerprint [sha256.Size]byte

	localValidator            bool
	receivePlumtreeBroadcasts bool
	plumtreeEnabled           bool
	permanentFlags            uint32
}

type fastSyncOverlayRuntime struct {
	spec       fastSyncOverlaySpec
	membership *fastsync.Membership
	peers      *fastsync.PeerRuntime

	plumtreePolicy atomic.Pointer[PlumtreePolicy]

	rootsMu        sync.Mutex
	aliveRoots     []PeerID
	aliveRootIndex map[PeerID]int
}

func newFastSyncOverlayRuntime(
	node *Node,
	shortID []byte,
	spec fastSyncOverlaySpec,

) (*fastSyncOverlayRuntime, error) {
	overlayID, err := fastSyncShortIDFromBytes(shortID)
	if err != nil {
		return nil, err
	}

	membership := fastsync.NewMembership(spec.roster.adnlIDsRef(), spec.registry.protectedIDs(), spec.permanentFlags)
	peers, err := fastsync.NewPeerRuntime(node.privKey, overlayID,
		fastSyncLocalMemberFlags(spec.receivePlumtreeBroadcasts), membership)
	if err != nil {
		return nil, err
	}
	if PeerID(peers.LocalID()) != node.localID {
		return nil, errors.New("fast sync local peer id does not match ADNL id")
	}

	runtime := &fastSyncOverlayRuntime{
		spec:       spec,
		membership: membership,
		peers:      peers,

		aliveRoots:     make([]PeerID, 0, spec.roster.Len()),
		aliveRootIndex: make(map[PeerID]int, spec.roster.Len()),
	}
	policy := NewPlumtreePolicy(spec.roster.adnlIDsRef())
	runtime.plumtreePolicy.Store(&policy)
	return runtime, nil
}

func fastSyncShortIDFromBytes(
	value []byte,
) (FastSyncOverlayShortID, error) {
	var id FastSyncOverlayShortID
	if len(value) != len(id) {
		return id, fmt.Errorf(
			"fast sync overlay id length is %d, want %d",
			len(value),
			len(id),
		)
	}
	copy(id[:], value)
	return id, nil
}

func fastSyncLocalMemberFlags(receivePlumtreeBroadcasts bool) uint32 {
	if receivePlumtreeBroadcasts {
		return 0
	}
	return overlayMemberDoNotReceivePlumtreeBroadcasts
}

func (r *fastSyncOverlayRuntime) matches(spec fastSyncOverlaySpec) bool {
	return r.spec.localValidator == spec.localValidator &&
		r.spec.receivePlumtreeBroadcasts == spec.receivePlumtreeBroadcasts &&
		r.spec.plumtreeEnabled == spec.plumtreeEnabled &&
		r.spec.permanentFlags == spec.permanentFlags
}

func (r *fastSyncOverlayRuntime) contains(id PeerID) bool {
	return r.membership.Contains(fastsync.ID(id))
}

func (r *fastSyncOverlayRuntime) permanent(id PeerID) bool {
	return r.membership.IsPermanent(fastsync.ID(id))
}

// declinesPlumtreeBroadcasts matches the local bit-1 member flag. Ordinary
// simple/FEC and two-step broadcasts remain enabled for every overlay member.
func (r *fastSyncOverlayRuntime) declinesPlumtreeBroadcasts() bool {
	return r.spec.localValidator && !r.spec.receivePlumtreeBroadcasts
}

func (r *fastSyncOverlayRuntime) peerReceivesPlumtreeBroadcasts(id PeerID) bool {
	flags, err := r.membership.PeerFlags(fastsync.ID(id))
	return err == nil && flags&overlayMemberDoNotReceivePlumtreeBroadcasts == 0
}

func (r *fastSyncOverlayRuntime) setValidatorAlive(
	id PeerID,
	alive bool,
) {
	r.rootsMu.Lock()
	if !r.spec.roster.ContainsADNL(id) {
		r.rootsMu.Unlock()
		return
	}
	index, found := r.aliveRootIndex[id]
	if alive == found {
		r.rootsMu.Unlock()
		return
	}

	if alive {
		r.aliveRootIndex[id] = len(r.aliveRoots)
		r.aliveRoots = append(r.aliveRoots, id)
		r.rootsMu.Unlock()
		return
	}

	last := len(r.aliveRoots) - 1
	if index != last {
		moved := r.aliveRoots[last]
		r.aliveRoots[index] = moved
		r.aliveRootIndex[moved] = index
	}
	r.aliveRoots = r.aliveRoots[:last]
	delete(r.aliveRootIndex, id)
	r.rootsMu.Unlock()
}

// aliveRootsSnapshot copies the validators currently known to answer, so a
// rebuilt overlay can start from what the old one had learned.
func (r *fastSyncOverlayRuntime) aliveRootsSnapshot() []PeerID {
	r.rootsMu.Lock()
	defer r.rootsMu.Unlock()
	return slices.Clone(r.aliveRoots)
}

// seedAliveRoots re-arms liveness after a rebuild. setValidatorAlive filters
// against the new roster, so validators dropped by the key block are discarded
// here rather than needing to be filtered by the caller.
func (r *fastSyncOverlayRuntime) seedAliveRoots(ids []PeerID) {
	for _, id := range ids {
		r.setValidatorAlive(id, true)
	}
}

// seedFastSyncLiveness carries liveness into a rebuilt overlay, but only for
// validators this subscription already holds an open transport to.
//
// The filter is the whole point. ready() is a count of aliveRoots and nothing
// else, so seeding before the transports are attached would make the overlay
// announce itself query-ready while owning no peers: readyFastSyncQuerySubscription
// would hand it to querySubscriptionForBlock in preference to the public
// overlay, and fastSyncQueryCandidates would then walk the whole roster finding
// no peer, mark every seeded validator dead and return nothing — a download
// failure where the unseeded path would simply have fallen back. Call this only
// after attachSubscriptionPeers.
func (s *overlaySubscription) seedFastSyncLiveness(ids []PeerID) {
	if s.fastSync == nil || len(ids) == 0 {
		return
	}
	connected := make([]PeerID, 0, len(ids))
	for _, id := range ids {
		peer := s.peerByID(id)
		if peer == nil || s.queryConnectionClosed(peer, nil) {
			continue
		}
		connected = append(connected, id)
	}
	s.fastSync.seedAliveRoots(connected)
}

func (r *fastSyncOverlayRuntime) setPeerAlive(
	id PeerID,
	alive bool,
) {
	r.setValidatorAlive(id, alive)
	// Permanent validators can be queried before they publish NodeV2.
	// Their readiness lives in aliveRoots; the descriptor state is optional.
	_ = r.peers.SetAlive(fastsync.ID(id), alive)
}

func (r *fastSyncOverlayRuntime) validatorAlive(id PeerID) bool {
	r.rootsMu.Lock()
	defer r.rootsMu.Unlock()
	_, alive := r.aliveRootIndex[id]
	return alive
}

// ready reports the alive-validator quorum of the reference protected overlay:
// more than min(roster/2, 20) validators answer.
func (r *fastSyncOverlayRuntime) ready() bool {
	r.rootsMu.Lock()
	ready := len(r.aliveRoots) > min(r.spec.roster.Len()/2, 20)
	r.rootsMu.Unlock()
	return ready
}

// selectValidator picks a random alive validator to send a query to.
//
// requireMinPeers is the argument of the reference
// FullNodeProtectedOverlay::get_query_sender. With it the overlay answers only
// above the ready() quorum, so a thin roster leaves the query to a public
// overlay. Without it any alive validator is used: the caller has no other
// overlay to send the query through.
func (r *fastSyncOverlayRuntime) selectValidator(
	random uint64,
	requireMinPeers bool,
) (PeerID, error) {
	r.rootsMu.Lock()
	defer r.rootsMu.Unlock()

	if requireMinPeers && len(r.aliveRoots) <= min(r.spec.roster.Len()/2, 20) {
		return PeerID{}, ErrFastSyncNotReady
	}
	if len(r.aliveRoots) == 0 {
		return PeerID{}, ErrFastSyncNotReady
	}
	return r.aliveRoots[random%uint64(len(r.aliveRoots))], nil
}

func (r *fastSyncOverlayRuntime) validatorPingTargets(
	random uint64,
	limit int,
	localID PeerID,
) []PeerID {
	ids := r.currentRoster().adnlIDsRef()
	if limit <= 0 || len(ids) == 0 {
		return nil
	}
	if limit > len(ids) {
		limit = len(ids)
	}

	selected := make([]PeerID, 0, limit)
	start := int(random % uint64(len(ids)))
	step := 1
	if len(ids) > 1 {
		step = int((random>>32)%uint64(len(ids)-1)) + 1
		for greatestCommonDivisor(step, len(ids)) != 1 {
			step++
			if step == len(ids) {
				step = 1
			}
		}
	}
	for visited := 0; visited < len(ids) && len(selected) < limit; visited++ {
		id := ids[(start+visited*step)%len(ids)]
		if id != localID {
			selected = append(selected, id)
		}
	}
	return selected
}

func greatestCommonDivisor(left, right int) int {
	for right != 0 {
		left, right = right, left%right
	}
	return left
}

func (n *Node) SetFastSyncOverlays(state FastSyncState) error {
	n.fastSyncStateMx.Lock()
	defer n.fastSyncStateMx.Unlock()
	n.replaceProtectedRegistry(state.Registry)

	if n.privateNetwork != nil {
		if err := n.privateNetwork.SetFastSyncOverlays(state); err != nil {
			return err
		}
	}

	if len(n.chainNode().zeroStateFileHash) == 0 {
		return nil
	}

	localValidator := state.Roster.ContainsADNL(n.localID)

	desiredShards, err := n.fastSyncDesiredShards(state.Shards)
	if err != nil {
		return err
	}
	if !localValidator && !state.Registry.authorizes(n.localID) {
		desiredShards = nil
	}

	desired := make(map[FastSyncShard]overlaySpec, len(desiredShards))
	for _, shard := range desiredShards {
		plumtreeEnabled := state.ShardPlumtreeEnabled
		if shard.Workchain == -1 {
			plumtreeEnabled = state.MasterchainPlumtreeEnabled
		}
		spec, err := n.buildFastSyncOverlaySpec(
			state.Roster,
			shard,
			localValidator,
			plumtreeEnabled,
		)
		if err != nil {
			return err
		}
		spec.FastSync.registry = state.Registry
		desired[shard] = spec
	}

	if err := n.reconcileFastSyncOverlays(desired); err != nil {
		return err
	}
	// Both networks must have reconciled the same registry snapshot before
	// deciding whether their shared public transports can be disabled.
	if n.primaryNetwork == nil && n.validatorOrCollator && !n.publicRebroadcast {
		until := n.isolationDeadline(state)
		previous := n.publicDisabledUntil.Swap(until)
		n.refreshPublicOverlayMode(time.Now())
		if previous != until {
			select {
			case n.publicModeWake <- struct{}{}:
			default:
			}
		}
	}
	return nil
}

func (n *Node) fastSyncDesiredShards(
	shards []FastSyncShard,
) ([]FastSyncShard, error) {
	desired := make([]FastSyncShard, 0, len(shards)+1)
	desired = append(desired, FastSyncShard{
		Workchain: -1,
		Shard:     topShard,
	})
	for _, candidate := range shards {
		prefixLen, err := sharddomain.PrefixLength(candidate.Shard)
		if err != nil {
			return nil, fmt.Errorf("invalid fast-sync shard %d:%016x: %w", candidate.Workchain, uint64(candidate.Shard), err)
		}
		if candidate.Workchain == -1 {
			continue
		}
		depth := n.chainNode().monitorMinSplitDepthForWorkchain(candidate.Workchain)
		if prefixLen > depth {
			ancestor, err := sharddomain.Ancestor(candidate.Shard, depth)
			if err != nil {
				return nil, fmt.Errorf("normalize fast-sync shard %d:%016x: %w", candidate.Workchain, uint64(candidate.Shard), err)
			}
			candidate.Shard = ancestor
		}
		desired = append(desired, candidate)
	}
	return NewFastSyncShardSet(desired).shardsRef(), nil
}

func (n *Node) buildFastSyncOverlaySpec(
	roster FastSyncValidatorRoster,
	shard FastSyncShard,
	localValidator,
	plumtreeEnabled bool,
) (overlaySpec, error) {
	var zeroHash FastSyncFileHash
	if len(n.chainNode().zeroStateFileHash) != len(zeroHash) {
		return overlaySpec{}, fmt.Errorf(
			"zero-state file hash length is %d, want %d",
			len(n.chainNode().zeroStateFileHash),
			len(zeroHash),
		)
	}
	copy(zeroHash[:], n.chainNode().zeroStateFileHash)

	identity := NewFastSyncOverlayIdentity(zeroHash, shard)
	// No FixedNodeIDs: acceptsPeerID answers from the live membership runtime
	// for a FastSync overlay and never reaches the configured-roster lookup, so
	// a roster-sized set per shard per masterchain block would only be built to
	// be ignored.
	fixedNodes := roster.adnlIDsRef()
	authorizedKeys := make(map[string]uint32, len(fixedNodes))
	for _, id := range fixedNodes {
		authorizedKeys[string(id[:])] = maxOverlayPayloadSize
	}

	receivePlumtreeBroadcasts := true
	if plumtreeEnabled {
		receivePlumtreeBroadcasts = !localValidator
	}
	permanentFlags := uint32(0)
	if plumtreeEnabled {
		permanentFlags = overlayMemberDoNotReceivePlumtreeBroadcasts
	}

	fastSyncSpec := fastSyncOverlaySpec{
		roster:                    roster,
		rosterFingerprint:         roster.Fingerprint(),
		localValidator:            localValidator,
		receivePlumtreeBroadcasts: receivePlumtreeBroadcasts,
		plumtreeEnabled:           plumtreeEnabled,
		permanentFlags:            permanentFlags,
	}
	protoMajor := int32(shardchainProtoVersionMajor)
	protoMinor := int32(shardchainProtoVersionMinor)
	if shard.Workchain == -1 {
		protoMajor = int32(masterchainProtoVersionMajor)
		protoMinor = int32(masterchainProtoVersionMinor)
	}

	return overlaySpec{
		Name: fmt.Sprintf(
			"fast-sync.%d.%016x",
			shard.Workchain,
			uint64(shard.Shard),
		),
		Kind:              overlayKindFastSync,
		Workchain:         shard.Workchain,
		Shard:             shard.Shard,
		FullID:            identity.FullID[:],
		ShortID:           identity.ShortID[:],
		ProtoVersionMajor: protoMajor,
		ProtoVersionMinor: protoMinor,
		FixedNodes:        fixedNodes,
		QueryAcceptors:    fixedNodes,
		AuthorizedKeys:    authorizedKeys,
		UseQUIC:           true,
		SendQueries:       true,
		AcceptQueries:     true,
		RandomPeers:       true,
		QueryCapabilities: true,
		FastSync:          &fastSyncSpec,
	}, nil
}

func (n *Node) reconcileFastSyncOverlays(
	desired map[FastSyncShard]overlaySpec,
) error {
	var removed, updated []*overlaySubscription
	type pendingFastSyncSubscription struct {
		shard      FastSyncShard
		spec       overlaySpec
		sub        *overlaySubscription
		aliveRoots []PeerID
	}
	start := make([]pendingFastSyncSubscription, 0, len(desired))
	// A change of local sender role or transport mode rebuilds the receiver.
	// Keep known live validators across that transition.
	carriedAlive := make(map[FastSyncShard][]PeerID)

	n.subscriptionsMx.Lock()
	for shard, sub := range n.fastSyncSubscriptions {
		spec, keep := desired[shard]
		if keep && sub.fastSync != nil &&
			sub.fastSync.matches(*spec.FastSync) {
			if sub.updateProtectedMembers(spec) {
				updated = append(updated, sub)
			}
			delete(desired, shard)
			continue
		}

		if sub.fastSync != nil {
			carriedAlive[shard] = sub.fastSync.aliveRootsSnapshot()
		}
		removed = append(removed, sub)
	}

	for shard, spec := range desired {
		sub, err := n.newOverlaySubscription(spec)
		if err != nil {
			n.subscriptionsMx.Unlock()
			for _, pending := range start {
				pending.sub.close()
			}
			return err
		}
		start = append(start, pendingFastSyncSubscription{
			shard:      shard,
			spec:       spec,
			sub:        sub,
			aliveRoots: carriedAlive[shard],
		})
	}
	for _, sub := range removed {
		delete(
			n.fastSyncSubscriptions,
			FastSyncShard{
				Workchain: sub.spec.Workchain,
				Shard:     sub.spec.Shard,
			},
		)
		delete(n.subscriptions, overlaySpecKey(sub.spec))
	}
	for _, pending := range start {
		n.subscriptions[overlaySpecKey(pending.spec)] = pending.sub
		n.fastSyncSubscriptions[pending.shard] = pending.sub
	}
	n.publishPublicBroadcastReceiversLocked()
	n.subscriptionsMx.Unlock()

	for _, sub := range updated {
		sub.pruneProtectedMembers()
	}
	for _, sub := range removed {
		sub.close()
	}
	for _, pending := range start {
		n.attachSubscriptionPeers(pending.sub)
		pending.sub.seedFastSyncLiveness(pending.aliveRoots)
		if n.networkStarted.Load() {
			n.startSubscription(pending.sub)
		}
	}
	return nil
}

// protectedQueriesRequireMinPeers reports whether a query sent through this
// protected overlay could be served by a public overlay instead.
//
// The reference FullNodeImpl::get_query_sender passes
// network_mode_ != NetworkMode::Isolated: while public overlays run, a
// protected overlay below its alive-validator quorum declines the query and
// the public shard overlay takes it. A node with paused public overlays has no
// such fallback, so the quorum would leave it unable to download anything.
//
// The pause belongs to the chain node. A dedicated private network owns its
// protected subscriptions but never pauses public overlays itself.
func (s *overlaySubscription) protectedQueriesRequireMinPeers() bool {
	return !s.node.chainNode().publicPaused.Load()
}

func (s *overlaySubscription) fastSyncQueryCandidates(
	requiredVersionMajor,
	requiredVersionMinor int32,
) []*overlayPeer {
	if s.fastSync == nil {
		return nil
	}

	requireMinPeers := s.protectedQueriesRequireMinPeers()
	for attempts := s.fastSync.currentRoster().Len(); attempts > 0; attempts-- {
		id, err := s.fastSync.selectValidator(rand.Uint64(), requireMinPeers)
		if err != nil {
			return nil
		}
		peer := s.peerByID(id)
		if peer == nil || s.queryConnectionClosed(peer, nil) {
			s.fastSync.setPeerAlive(id, false)
			continue
		}
		stats := peer.statsSnapshot()
		if !peerEligibleVersion(
			stats.versionMajor,
			stats.versionMinor,
			requiredVersionMajor,
			requiredVersionMinor,
		) {
			return nil
		}
		return []*overlayPeer{peer}
	}
	return nil
}

func (s *overlaySubscription) warmupFastSyncPeer(
	ctx context.Context,
	peer *overlayPeer,
) {
	if !s.probeFastSyncPeerCapabilities(ctx, peer) {
		return
	}
	s.exchangeFastSyncRandomPeers(ctx, peer)
}

func (s *overlaySubscription) pingFastSyncValidators(
	ctx context.Context,
) {
	if !s.isActive() || s.fastSync == nil {
		return
	}

	// Expire stale signed descriptors before choosing ping targets.
	s.fastSync.peers.Prune(time.Now())

	ids := s.fastSync.validatorPingTargets(
		rand.Uint64(),
		fastSyncPingFanout,
		s.node.localID,
	)
	peers := make([]*overlayPeer, 0, len(ids))
	for _, id := range ids {
		if peer := s.peerByID(id); peer != nil {
			peers = append(peers, peer)
		}
	}
	s.runPeerMaintenance(
		ctx,
		peers,
		fastSyncPingFanout,
		s.pingFastSyncPeer,
	)
}

func (s *overlaySubscription) pingFastSyncPeer(
	ctx context.Context,
	peer *overlayPeer,
) {
	s.probeFastSyncPeerCapabilities(ctx, peer)
}

func (s *overlaySubscription) probeFastSyncPeerCapabilities(
	ctx context.Context,
	peer *overlayPeer,
) bool {
	startedAt := time.Now()
	capabilities, err := peer.probeCapabilities(ctx, peer.isPending())
	if err != nil {
		s.fastSync.setPeerAlive(peer.id, false)
		s.handlePeerQueryFailure(peer, err)
		s.log.Debug().
			Err(err).
			Str("peer", peer.addr).
			Msg("FastSync capabilities query failed")
		return false
	}

	if !peer.fixedMember && !peerEligibleVersion(capabilities.VersionMajor, capabilities.VersionMinor, minPeerProtoVersionMajor, minPeerProtoVersionMinor) {
		s.removePeerIfCurrent(peer)
		return false
	}
	peer.applyCapabilities(capabilities)
	s.fastSync.setPeerAlive(peer.id, true)
	if peer.querySuccess(time.Since(startedAt)) {
		s.peerPromoted(peer)
	}
	return true
}

func (s *overlaySubscription) startFastSyncPeerPing(peer *overlayPeer) {
	if !s.isActive() || !peer.tryBeginWarmup() {
		return
	}

	s.node.runAsync(func() {
		defer peer.finishWarmup()
		s.pingFastSyncPeer(s.node.runCtx, peer)
	})
}

func (s *overlaySubscription) exchangeFastSyncRandomPeers(
	ctx context.Context,
	peer *overlayPeer,
) {
	if !s.isActive() || s.fastSync == nil {
		return
	}

	advertisement, err := s.fastSync.peers.RandomPeers(time.Now(), rand.Uint64())
	if err != nil {
		s.log.Debug().
			Err(err).
			Msg("failed to create protected peer advertisement")
		return
	}

	queryCtx, cancel := context.WithTimeout(
		ctx,
		fastSyncRandomPeersTimeout,
	)
	defer cancel()

	var response overlay.NodesV2
	err = peer.queryTransport.Query(queryCtx, overlayPeerExchangeMaxAnswer,
		overlay.GetRandomPeersV2{Peers: advertisement}, &response)
	if err != nil {
		s.log.Debug().
			Err(err).
			Str("peer", peer.addr).
			Msg("FastSync random peer exchange failed")
		return
	}
	// A peer may configure nodes_to_send above our own reply size in cppnode.
	s.learnFastSyncNodes(boundedAdvertisedNodes(response.Nodes), time.Now())
}

func (s *overlaySubscription) handleFastSyncRandomPeers(
	query overlay.GetRandomPeersV2,
) (overlay.NodesV2, error) {
	now := time.Now()
	// nodes_to_send limits our answer, not the incoming request in cppnode.
	s.learnFastSyncNodes(boundedAdvertisedNodes(query.Peers.Nodes), now)
	return s.fastSync.peers.RandomPeers(now, rand.Uint64())
}

func (s *overlaySubscription) learnFastSyncNodes(
	nodes []overlay.NodeV2,
	now time.Time,
) {
	if len(nodes) == 0 {
		return
	}

	// Enrol first, unconditionally: gossip arrives about once a second, while a
	// dial round walks its whole list at dhtSeedPeerTimeout each, so gating
	// enrolment on the dial guard would drop most of what we learn whenever a
	// batch of unreachable peers is being tried. EnrollNode is already bounded
	// by the peer runtime's descriptor window.
	learned := make([]PeerID, 0, len(nodes))
	for _, node := range nodes {
		id, err := s.fastSync.peers.EnrollNode(node, now)
		if errors.Is(err, fastsync.ErrPeerIsLocal) {
			continue
		}
		if err != nil {
			s.log.Debug().
				Err(err).
				Msg("rejected FastSync node descriptor")
			continue
		}
		learned = append(learned, PeerID(id))
	}

	if len(learned) == 0 {
		return
	}

	// Only the dial loop is single-flight.
	if !s.advertisedPeerLearning.CompareAndSwap(false, true) {
		return
	}

	s.node.runAsync(func() {
		defer s.advertisedPeerLearning.Store(false)

		for _, id := range learned {
			if s.node.runCtx.Err() != nil || s.peerByID(id) != nil {
				continue
			}
			connectCtx, cancel := context.WithTimeout(
				s.node.runCtx,
				dhtSeedPeerTimeout,
			)
			_, err := s.connectFixedNode(connectCtx, id)
			cancel()
			if err != nil {
				s.log.Debug().
					Err(err).
					Str("peer_id", id.String()).
					Msg("failed to connect learned FastSync peer")
			}
		}
	})
}

func (n *Node) readyFastSyncQuerySubscription(
	block ton.BlockIDExt,
) (*overlaySubscription, error) {
	sub, err := n.fastSyncSubscriptionForBlock(block)
	if err != nil {
		return nil, err
	}
	if sub == nil || sub.fastSync == nil || !sub.fastSync.ready() {
		return nil, nil
	}
	return sub, nil
}

func (n *Node) fastSyncSubscriptionForBlock(
	block ton.BlockIDExt,
) (*overlaySubscription, error) {
	if n.privateNetwork != nil {
		private, err := n.privateNetwork.fastSyncSubscriptionForBlock(block)
		if err != nil {
			return nil, err
		}
		if private != nil && private.fastSync.spec.localValidator {
			return private, nil
		}
		primary, err := n.localFastSyncSubscriptionForBlock(block)
		if err != nil || primary != nil && primary.fastSync.spec.localValidator || private == nil {
			return primary, err
		}
		return private, nil
	}
	return n.localFastSyncSubscriptionForBlock(block)
}

func (n *Node) localFastSyncSubscriptionForBlock(block ton.BlockIDExt) (*overlaySubscription, error) {
	depth, err := sharddomain.PrefixLength(block.Shard)
	if err != nil {
		return nil, fmt.Errorf("invalid fast-sync block shard %d:%016x: %w", block.Workchain, uint64(block.Shard), err)
	}

	shard := FastSyncShard{
		Workchain: block.Workchain,
		Shard:     block.Shard,
	}
	if shard.Workchain == -1 {
		shard.Shard = topShard
		depth = 0
	}

	n.subscriptionsMx.RLock()
	defer n.subscriptionsMx.RUnlock()

	for {
		sub := n.fastSyncSubscriptions[shard]
		if sub != nil {
			return sub, nil
		}
		if depth == 0 {
			return nil, nil
		}
		parent, err := sharddomain.Parent(shard.Shard)
		if err != nil {
			return nil, fmt.Errorf("parent fast-sync shard %d:%016x: %w", shard.Workchain, uint64(shard.Shard), err)
		}
		shard.Shard = parent
		depth--
	}
}
