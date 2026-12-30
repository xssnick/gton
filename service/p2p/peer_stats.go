package p2p

import (
	"bytes"
	"cmp"
	"math"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/xssnick/gton/service/p2p/internal/fastsync"
	"github.com/xssnick/tonutils-go/adnl/overlay"
)

type peerStats struct {
	versionMajor      int32
	versionMinor      int32
	capabilitiesFlags uint32
	roundtrip         time.Duration
	unreliability     float64
	alive             bool
	pending           bool
	lastReceiveAt     time.Time
	lastSuccessAt     time.Time
	failedQueries     uint64
	downloadBytesSec  float64
	downloadCount     uint64
	downloadSlowUntil time.Time
	lastPongAt        time.Time
	probeFailures     uint32
	queryResponds     bool
	queryIgnoreUntil  time.Time
}

func (p *overlayPeer) hasOpenADNLConnection() bool {
	if p.overlay.ADNLWrapper == nil || p.overlay.ADNL == nil {
		return true
	}

	select {
	case <-p.overlay.GetCloserCtx().Done():
		return false
	default:
		return true
	}
}

func (s *overlaySubscription) hasFreshAnnouncementLocked(p *overlayPeer, now time.Time) bool {
	// Protected peers keep their signed NodeV2 in PeerRuntime, where gossip
	// also refreshes descriptors of peers that are already attached.
	if s.fastSync != nil {
		return s.fastSync.peers.HasFreshDescriptor(fastsync.ID(p.id), now)
	}
	return announcedNodeIsFresh(p.announced, now)
}

func (s *overlaySubscription) isKnownOverlayPeer(p *overlayPeer, now time.Time) bool {
	if p.fixedMember {
		return true
	}

	p.statsMx.Lock()
	defer p.statsMx.Unlock()

	return !p.pending && s.hasFreshAnnouncementLocked(p, now)
}

func (s *overlaySubscription) isAliveKnownOverlayPeer(p *overlayPeer, now time.Time) bool {
	p.statsMx.Lock()
	var alive bool
	if p.fixedMember {
		alive = p.alive && (!p.lastReceiveAt.IsZero() || !p.lastSuccessAt.IsZero())
	} else {
		alive = p.alive && !p.pending && s.hasFreshAnnouncementLocked(p, now)
	}
	p.statsMx.Unlock()
	return alive && !s.queryConnectionClosed(p, nil)
}

func (p *overlayPeer) advertisedNodeSnapshot(now time.Time) *overlay.NodeV2 {
	return cloneOverlayNode(p.advertisedNodeRef(now))
}

// advertisedNodeRef is advertisedNodeSnapshot without the copy. p.announced is
// only ever replaced by mergeAnnouncement, never mutated in place, so the
// returned node is safe to read after the lock is dropped - but it must not be
// handed to a caller that mutates or retains it, hence the clone above for
// everyone who does not clone the selection itself.
func (p *overlayPeer) advertisedNodeRef(now time.Time) *overlay.NodeV2 {
	p.statsMx.Lock()
	defer p.statsMx.Unlock()

	if p.pending || p.announced == nil || !announcedNodeIsFresh(p.announced, now) || !p.alive {
		return nil
	}
	return p.announced
}

func (p *overlayPeer) mergeAnnouncement(node *overlay.NodeV2) {
	p.statsMx.Lock()
	defer p.statsMx.Unlock()

	if node != nil && (p.announced == nil || node.Version >= p.announced.Version) {
		p.announced = cloneOverlayNode(node)
	}
}

func (p *overlayPeer) receivesPlumtreeBroadcasts() bool {
	p.statsMx.Lock()
	defer p.statsMx.Unlock()

	return p.announced == nil || p.announced.Flags&overlayMemberDoNotReceivePlumtreeBroadcasts == 0
}

func (p *overlayPeer) statsSnapshot() peerStats {
	p.statsMx.Lock()
	defer p.statsMx.Unlock()

	return peerStats{
		versionMajor:      p.versionMajor,
		versionMinor:      p.versionMinor,
		capabilitiesFlags: p.capabilitiesFlags,
		roundtrip:         p.roundtrip,
		unreliability:     p.unreliability,
		alive:             p.alive,
		pending:           p.pending,
		lastReceiveAt:     p.lastReceiveAt,
		lastSuccessAt:     p.lastSuccessAt,
		failedQueries:     p.failedQueries,
		downloadBytesSec:  p.downloadBytesSec,
		downloadCount:     p.downloadCount,
		downloadSlowUntil: p.downloadSlowUntil,
		lastPongAt:        p.lastPongAt,
		probeFailures:     p.probeFailures,
		queryResponds:     p.queryResponds,
		queryIgnoreUntil:  p.queryIgnoreUntil,
	}
}

func (p *overlayPeer) applyCapabilities(cap Capabilities) {
	p.statsMx.Lock()
	defer p.statsMx.Unlock()

	p.versionMajor = cap.VersionMajor
	p.versionMinor = cap.VersionMinor
	p.capabilitiesFlags = cap.Flags
}

func (p *overlayPeer) queryProbeSuccess(cap Capabilities, rtt time.Duration) (bool, bool) {
	p.statsMx.Lock()
	defer p.statsMx.Unlock()

	becameReady := !p.queryResponds
	p.versionMajor = cap.VersionMajor
	p.versionMinor = cap.VersionMinor
	p.capabilitiesFlags = cap.Flags
	p.queryResponds = true

	promoted := p.noteSuccessLocked(time.Now())
	if rtt <= 0 {
		return promoted, becameReady
	}
	if p.roundtrip == 0 {
		p.roundtrip = rtt
		return promoted, becameReady
	}
	p.roundtrip = (p.roundtrip + rtt) / 2
	return promoted, becameReady
}

func (p *overlayPeer) queryProbeFailed() bool {
	p.statsMx.Lock()
	changed := p.queryResponds
	p.queryResponds = false
	p.statsMx.Unlock()
	return changed
}

func (p *overlayPeer) ignoreApplicationQueries(until time.Time) {
	p.statsMx.Lock()
	p.queryIgnoreUntil = until
	p.statsMx.Unlock()
}

func (p *overlayPeer) queryReady(now time.Time, requiredVersionMajor, requiredVersionMinor int32) bool {
	p.statsMx.Lock()
	defer p.statsMx.Unlock()

	return p.queryResponds &&
		!now.Before(p.queryIgnoreUntil) &&
		peerEligibleVersion(p.versionMajor, p.versionMinor, requiredVersionMajor, requiredVersionMinor)
}

func (p *overlayPeer) querySuccess(rtt time.Duration) bool {
	p.outboundOK.Store(true)
	p.statsMx.Lock()
	defer p.statsMx.Unlock()

	now := time.Now()
	promoted := p.noteSuccessLocked(now)
	if rtt <= 0 {
		return promoted
	}
	if p.roundtrip == 0 {
		p.roundtrip = rtt
		return promoted
	}
	p.roundtrip = (p.roundtrip + rtt) / 2
	return promoted
}

func (p *overlayPeer) queryFailed() {
	p.statsMx.Lock()
	defer p.statsMx.Unlock()

	p.missedPings++
	p.unreliability++
	p.failedQueries++
	if p.fixedMember {
		if p.lastReceiveAt.IsZero() && p.lastSuccessAt.IsZero() {
			p.alive = false
		}
		return
	}
	if p.missedPings >= 3 && !p.lastReceiveAt.IsZero() && time.Since(p.lastReceiveAt) >= 15*time.Second {
		p.alive = false
	}
}

func (p *overlayPeer) downloadSuccess(bytes int64, elapsed time.Duration, slowThreshold float64, slowPenalty time.Duration) {
	if bytes <= 0 || elapsed <= 0 {
		return
	}

	speed := float64(bytes) / elapsed.Seconds()

	p.statsMx.Lock()
	defer p.statsMx.Unlock()

	now := time.Now()
	p.downloadCount++
	if p.downloadBytesSec == 0 {
		p.downloadBytesSec = speed
	} else {
		p.downloadBytesSec = p.downloadBytesSec*0.7 + speed*0.3
	}
	if speed < slowThreshold {
		p.downloadSlowUntil = now.Add(slowPenalty)
	} else {
		p.downloadSlowUntil = time.Time{}
	}
}

func (p *overlayPeer) noteSuccessLocked(now time.Time) bool {
	promoted := p.pending && peerEligibleVersion(p.versionMajor, p.versionMinor, minPeerProtoVersionMajor, minPeerProtoVersionMinor)
	if promoted {
		p.pending = false
	}
	p.missedPings = 0
	p.reviveLocked()
	p.lastReceiveAt = now
	p.lastSuccessAt = now
	p.unreliability--
	if p.unreliability < 0 {
		p.unreliability = 0
	}
	return promoted
}

// reviveLocked marks the peer alive. A peer that was dead starts with a clean
// failure record, as the C++ node gives one that it dropped and admitted again:
// every poll sent while it was away counted as a failure, and working that debt
// off one success at a time would keep a returned peer unused for long.
func (p *overlayPeer) reviveLocked() {
	if !p.alive {
		p.unreliability = 0
	}
	p.alive = true
}

func (p *overlayPeer) downloadFailed(slowPenalty time.Duration) {
	p.statsMx.Lock()
	defer p.statsMx.Unlock()

	p.downloadSlowUntil = time.Now().Add(slowPenalty)
}

func (p *overlayPeer) noteReceive() bool {
	p.statsMx.Lock()
	defer p.statsMx.Unlock()

	promoted := p.pending && peerEligibleVersion(p.versionMajor, p.versionMinor, minPeerProtoVersionMajor, minPeerProtoVersionMinor)
	if promoted {
		p.pending = false
	}
	p.missedPings = 0
	p.reviveLocked()
	p.lastReceiveAt = time.Now()
	return promoted
}

func (p *overlayPeer) markPending() {
	if p.fixedMember {
		return
	}

	p.statsMx.Lock()
	defer p.statsMx.Unlock()

	p.pending = true
	p.alive = false
	p.lastReceiveAt = time.Time{}
	p.lastSuccessAt = time.Time{}
}

func (p *overlayPeer) isPending() bool {
	p.statsMx.Lock()
	defer p.statsMx.Unlock()

	return p.pending
}

func (p *overlayPeer) tryBeginWarmup() bool {
	p.statsMx.Lock()
	defer p.statsMx.Unlock()

	if p.warmupRunning {
		return false
	}
	p.warmupRunning = true
	return true
}

func (p *overlayPeer) finishWarmup() {
	p.statsMx.Lock()
	p.warmupRunning = false
	p.statsMx.Unlock()
}

func (p *overlayPeer) shouldStopQuerying() bool {
	p.statsMx.Lock()
	defer p.statsMx.Unlock()

	return p.unreliability > peerStopUnreliability
}

func announcedNodeIsFresh(node *overlay.NodeV2, now time.Time) bool {
	if node == nil {
		return false
	}
	nodeTime := time.Unix(int64(node.Version), 0)
	return !nodeTime.Before(now.Add(-overlayPeerTTL)) && !nodeTime.After(now.Add(overlayFutureSkew))
}

func (s *overlaySubscription) eligiblePeers(major, minor int32) []*overlayPeer {
	known := s.knownPeersSnapshot()
	candidates := known[:0]
	for _, peer := range known {
		if peer.eligibleVersion(major, minor) {
			candidates = append(candidates, peer)
		}
	}
	return candidates
}

// Keep the sort and repeated draws independent of the much larger peerStats.
type rankedPeer struct {
	peer                       *overlayPeer
	versionMajor, versionMinor int32
	roundtrip                  time.Duration
	unreliability              float64
	weight                     int
}

func (p *overlayPeer) rankingSnapshot() rankedPeer {
	p.statsMx.Lock()
	defer p.statsMx.Unlock()

	return rankedPeer{
		peer:          p,
		versionMajor:  p.versionMajor,
		versionMinor:  p.versionMinor,
		roundtrip:     p.roundtrip,
		unreliability: p.unreliability,
	}
}

func rankPeers(peers []*overlayPeer) []rankedPeer {
	ranked := make([]rankedPeer, len(peers))
	for i, p := range peers {
		ranked[i] = p.rankingSnapshot()
	}
	return ranked
}

func (s *overlaySubscription) orderPreferredPeers(candidates []*overlayPeer, major, minor int32) []*overlayPeer {
	if len(candidates) == 0 {
		return nil
	}
	if len(candidates) == 1 {
		return []*overlayPeer{candidates[0]}
	}

	remaining := rankPeers(candidates)
	selected := make([]*overlayPeer, 0, len(candidates))
	weights := s.peerWeights(remaining, major, minor)
	for len(selected) < weightedPeerDrawLimit && weights.total > 0 {
		// A single uniform ticket partitions the sum into intervals of length
		// weight[i], so each neighbour is drawn with probability
		// w_i / sum(w) for one random number per selection.
		idx := peerIndexForTicket(remaining, rand.IntN(weights.total))
		chosen := remaining[idx]
		selected = append(selected, chosen.peer)
		remaining[idx] = remaining[len(remaining)-1]
		remaining = remaining[:len(remaining)-1]
		if len(remaining) == 0 || len(selected) == weightedPeerDrawLimit {
			break
		}
		if weights.remove(chosen) {
			weights = s.peerWeights(remaining, major, minor)
		}
	}

	sortRankedPeersByPreference(remaining)
	for i := range remaining {
		selected = append(selected, remaining[i].peer)
	}
	return selected
}

// The two minima include all version-eligible peers, even those currently
// over the failure threshold. Track ties so a draw only invalidates the
// remaining weights when it removes the last holder of a minimum.
type peerWeights struct {
	minUnreliability        float64
	minRTT                  time.Duration
	bestCount, fastestCount int
	total                   int
}

func (w *peerWeights) remove(chosen rankedPeer) bool {
	w.total -= chosen.weight
	if chosen.unreliability == w.minUnreliability {
		w.bestCount--
	}
	if w.minRTT > 0 && chosen.roundtrip == w.minRTT {
		w.fastestCount--
	}
	return w.bestCount == 0 || w.minRTT > 0 && w.fastestCount == 0
}

func (s *overlaySubscription) peerWeights(peers []rankedPeer, major, minor int32) peerWeights {
	w := peerWeights{minUnreliability: math.MaxFloat64}
	for i := range peers {
		p := &peers[i]
		if !peerEligibleVersion(p.versionMajor, p.versionMinor, major, minor) {
			continue
		}
		if p.unreliability < w.minUnreliability {
			w.minUnreliability = p.unreliability
		}
		if p.roundtrip > 0 && (w.minRTT == 0 || p.roundtrip < w.minRTT) {
			w.minRTT = p.roundtrip
		}
	}
	if w.minUnreliability == math.MaxFloat64 {
		return w
	}

	for i := range peers {
		p := &peers[i]
		p.weight = 0
		if !peerEligibleVersion(p.versionMajor, p.versionMinor, major, minor) {
			continue
		}
		if p.unreliability == w.minUnreliability {
			w.bestCount++
		}
		if p.roundtrip == w.minRTT {
			w.fastestCount++
		}
		unr := uint32(math.Max(0, p.unreliability-w.minUnreliability))
		if p.versionMajor < s.spec.ProtoVersionMajor {
			unr += 4
		} else if p.versionMajor == s.spec.ProtoVersionMajor && p.versionMinor < s.spec.ProtoVersionMinor {
			unr += 2
		}
		unr += peerRoundtripPenalty(p.roundtrip, w.minRTT)
		if unr > uint32(peerFailUnreliability) {
			continue
		}
		p.weight = 1 << (uint32(peerFailUnreliability) - unr)
		w.total += p.weight
	}
	return w
}

// ticket is in [0, sum of weights).
func peerIndexForTicket(peers []rankedPeer, ticket int) int {
	for i := range peers {
		ticket -= peers[i].weight
		if ticket < 0 {
			return i
		}
	}
	panic("peer ticket outside weight sum")
}

func peerRoundtripPenalty(roundtrip, minRoundtrip time.Duration) uint32 {
	if roundtrip <= 0 || minRoundtrip <= 0 {
		return 0
	}

	var penalty uint32
	if roundtrip > minRoundtrip*4 && roundtrip-minRoundtrip > 250*time.Millisecond {
		penalty += 2
	} else if roundtrip > minRoundtrip*2 && roundtrip-minRoundtrip > 150*time.Millisecond {
		penalty++
	}
	if roundtrip > 2*time.Second {
		penalty += 2
	}
	return penalty
}

func (p *overlayPeer) eligibleVersion(major, minor int32) bool {
	p.statsMx.Lock()
	defer p.statsMx.Unlock()

	return peerEligibleVersion(p.versionMajor, p.versionMinor, major, minor)
}

func peerEligibleVersion(versionMajor, versionMinor, requiredVersionMajor, requiredVersionMinor int32) bool {
	return versionMajor > requiredVersionMajor ||
		(versionMajor == requiredVersionMajor && versionMinor >= requiredVersionMinor)
}

func nextNeighbourReloadDelay() time.Duration {
	if neighbourReloadJitter <= 0 {
		return neighbourReloadMinDelay
	}
	return neighbourReloadMinDelay + time.Duration(rand.Int64N(int64(neighbourReloadJitter)))
}

func nextPeerRefreshDelay() time.Duration {
	if peerRefreshJitter <= 0 {
		return peerRefreshMinDelay
	}
	return peerRefreshMinDelay + time.Duration(rand.Int64N(int64(peerRefreshJitter)))
}

func sortPeersByPreference(peers []*overlayPeer) {
	if len(peers) < 2 {
		return
	}
	ranked := rankPeers(peers)
	sortRankedPeersByPreference(ranked)
	for i := range ranked {
		peers[i] = ranked[i].peer
	}
}

func sortRankedPeersByPreference(peers []rankedPeer) {
	// Both the neighbour set and the known-peer map have unique IDs. The
	// final ID comparison gives a total order, so no stable merge is needed.
	slices.SortFunc(peers, func(a, b rankedPeer) int {
		if a.unreliability != b.unreliability {
			return cmp.Compare(a.unreliability, b.unreliability)
		}
		if a.versionMajor != b.versionMajor {
			return cmp.Compare(b.versionMajor, a.versionMajor)
		}
		if a.versionMinor != b.versionMinor {
			return cmp.Compare(b.versionMinor, a.versionMinor)
		}
		if a.roundtrip != b.roundtrip {
			if a.roundtrip == 0 {
				return 1
			}
			if b.roundtrip == 0 {
				return -1
			}
			return cmp.Compare(a.roundtrip, b.roundtrip)
		}
		return bytes.Compare(a.peer.id[:], b.peer.id[:])
	})
}

func nextDHTSeedCooldownDelay() time.Duration {
	if dhtSeedCooldownJitter <= 0 {
		return dhtSeedCooldownMinDelay
	}
	return dhtSeedCooldownMinDelay + time.Duration(rand.Int64N(int64(dhtSeedCooldownJitter)))
}

// refreshTargets draws an alive peer and, like OverlayImpl::alarm, one more peer
// regardless of liveness. Nothing else contacts a dead peer on purpose: it is
// not a neighbour, and gossip and promotion skip attached peers. Without the
// second draw a peer that restarted would stay dead for this node.
func (s *overlaySubscription) refreshTargets() []*overlayPeer {
	peers := s.knownPeersSnapshot()
	if len(peers) == 0 {
		return nil
	}
	anyPeer := peers[rand.IntN(len(peers))]

	alive := peers[:0]
	for _, peer := range peers {
		if peer.statsSnapshot().alive {
			alive = append(alive, peer)
		}
	}
	if len(alive) > 0 {
		peers = alive
	}
	if len(peers) > 1 {
		rand.Shuffle(len(peers), func(i, j int) {
			peers[i], peers[j] = peers[j], peers[i]
		})
	}
	if len(peers) > peerRefreshFanout {
		peers = peers[:peerRefreshFanout]
	}
	if !slices.Contains(peers, anyPeer) {
		peers = append(peers, anyPeer)
	}
	return peers
}

func (s *overlaySubscription) publicQueryCandidates(requiredVersionMajor, requiredVersionMinor int32) []*overlayPeer {
	neighbours := s.preferredNeighbourPeers(requiredVersionMajor, requiredVersionMinor)
	candidates := s.eligiblePeers(requiredVersionMajor, requiredVersionMinor)
	others := s.orderPreferredPeers(candidates, requiredVersionMajor, requiredVersionMinor)
	peers := mergePeerCandidates(neighbours, others)
	if len(peers) > 0 {
		return peers
	}

	// C++ has a direct random-peer fallback after its neighbour roster is
	// exhausted. It may still return a previously verified alive peer whose
	// announcement is older than the normal 10-minute admission window.
	return s.publicRandomQueryFallback(requiredVersionMajor, requiredVersionMinor)
}

func (s *overlaySubscription) hedgedQueryCandidates(requiredVersionMajor, requiredVersionMinor int32, limit int) []*overlayPeer {
	peers := s.queryCandidates(requiredVersionMajor, requiredVersionMinor)
	if limit <= 0 || len(peers) <= limit {
		return peers
	}
	if s.spec.preservesQueryCandidateOrder() {
		return peers[:limit]
	}

	neighbours := s.preferredNeighbourPeers(requiredVersionMajor, requiredVersionMinor)
	neighbourSlots := limit / 2
	if neighbourSlots < 1 {
		neighbourSlots = 1
	}
	if len(neighbours) < neighbourSlots {
		neighbourSlots = len(neighbours)
	}

	res := make([]*overlayPeer, 0, limit)
	seen := make(map[PeerID]struct{}, limit)
	res = appendUniquePeerCandidates(res, seen, neighbours[:neighbourSlots], limit)

	// This tail is deterministically sorted, so no weighted draw is needed.
	preferred := s.eligiblePeers(requiredVersionMajor, requiredVersionMinor)
	sortPeersByPreference(preferred)
	return appendUniquePeerCandidates(res, seen, preferred, limit)
}

// weightedPeerDrawLimit caps the random prefix. Any remaining candidates
// follow in deterministic preference order.
const weightedPeerDrawLimit = 32

// broadcastTargetsTTL bounds how stale the cached broadcast fan-out peer set
// may be: FEC relay peer sets are consulted for every received FEC part, so
// the set is rebuilt at most once per TTL instead of per part. Membership
// changes additionally invalidate the cache via notifyPeersChangedLocked.
const broadcastTargetsTTL = 200 * time.Millisecond

var noBroadcastTargets broadcastTargetsSnapshot

type broadcastTargetsSnapshot struct {
	generation uint64
	builtAt    time.Time
	peers      []*overlayPeer
	broadcast  []overlay.BroadcastPeer
	// relay is the bounded subset of broadcast used to forward FEC parts of
	// somebody else's broadcast. It must stay small and independent of the
	// roster size: the relay fires per received FEC part, so a roster-sized
	// set multiplies egress by the roster (C++ forwards each part to
	// propagate_broadcast_to=5 of its neighbours regardless of peer count).
	relay []overlay.BroadcastPeer
	// simpleRelay is the same sample as relay without the relay budget, used
	// to forward accepted simple broadcasts.
	simpleRelay []overlay.BroadcastPeer
	plumtree    []PeerID
}

// broadcastTargetsSnapshot returns the deduplicated union of neighbour and
// known peers. Whole-roster overlays keep every known member; mesh overlays
// prefer alive peers when any exist and use everything known otherwise. The
// slices are cached and shared between callers and must not be modified.
func (s *overlaySubscription) broadcastTargetsSnapshot() *broadcastTargetsSnapshot {
	if s.chainBroadcastsPaused() {
		return &noBroadcastTargets
	}
	generation := s.broadcastTargetsGen.Load()
	if snap := s.broadcastTargets.Load(); snap != nil && snap.generation == generation && time.Since(snap.builtAt) < broadcastTargetsTTL {
		return snap
	}

	s.broadcastTargetsMx.Lock()
	defer s.broadcastTargetsMx.Unlock()

	generation = s.broadcastTargetsGen.Load()
	if snap := s.broadcastTargets.Load(); snap != nil && snap.generation == generation && time.Since(snap.builtAt) < broadcastTargetsTTL {
		return snap
	}

	// A membership change during the build leaves the snapshot stamped with
	// the older generation, so the next caller rebuilds; consumers already
	// tolerate snapshots up to the TTL stale.
	snap := s.buildBroadcastTargetsSnapshot()
	snap.generation = generation
	s.broadcastTargets.Store(snap)
	return snap
}

func (s *overlaySubscription) buildBroadcastTargetsSnapshot() *broadcastTargetsSnapshot {
	now := time.Now()
	neighbours := s.neighbourPeerSnapshots()
	known := s.knownPeersSnapshot()

	capacity := len(neighbours) + len(known)
	all := make([]*overlayPeer, 0, capacity)
	alive := make([]*overlayPeer, 0, capacity)
	seen := make(map[PeerID]struct{}, capacity)
	for _, list := range [2][]*overlayPeer{neighbours, known} {
		for _, peer := range list {
			if _, ok := seen[peer.id]; ok {
				continue
			}
			seen[peer.id] = struct{}{}
			all = append(all, peer)
			if peer.statsSnapshot().alive {
				alive = append(alive, peer)
			}
		}
	}
	peers := all
	if len(alive) > 0 && !s.spec.floodsWholeRoster() {
		peers = alive
	}
	receivers := make([]*overlayPeer, 0, len(peers))
	broadcast := make([]overlay.BroadcastPeer, 0, len(peers))
	plumtree := make([]PeerID, 0, len(peers))
	// Ordinary gossip includes peers which decline only Plumtree delivery.
	for _, peer := range peers {
		receivers = append(receivers, peer)
		broadcast = append(broadcast, peer.broadcastPeer)
		var receivesPlumtree bool
		if s.fastSync != nil {
			receivesPlumtree = s.fastSync.peerReceivesPlumtreeBroadcasts(peer.id)
		} else {
			receivesPlumtree = peer.receivesPlumtreeBroadcasts()
		}
		if receivesPlumtree && peer.statsSnapshot().alive && peer.route.QUICReady(now) {
			plumtree = append(plumtree, peer.id)
		}
	}
	relay := s.broadcastRelaySample(alive)
	return &broadcastTargetsSnapshot{
		builtAt:     now,
		peers:       receivers,
		broadcast:   broadcast,
		relay:       s.budgetRelayPeers(relay),
		simpleRelay: relay,
		plumtree:    plumtree,
	}
}

// Sample the live roster once per snapshot. Simple-tree eager neighbours
// are additional destinations for both conventional simple and FEC broadcasts.
func (s *overlaySubscription) broadcastRelaySample(alive []*overlayPeer) []overlay.BroadcastPeer {
	size := min(len(alive), broadcastFECRelayFanout)
	relay := make([]overlay.BroadcastPeer, 0, size)
	for i := range size {
		j := i + rand.IntN(len(alive)-i)
		alive[i], alive[j] = alive[j], alive[i]
		relay = append(relay, alive[i].broadcastPeer)
	}
	if s.plumtree != nil {
		for _, p := range alive[size:] {
			if _, eager := s.plumtree.engine.simpleEager.Load(p.id); eager {
				relay = append(relay, p.broadcastPeer)
			}
		}
	}
	return relay
}

func mergePeerCandidates(first, second []*overlayPeer) []*overlayPeer {
	if len(first) == 0 {
		return second
	}
	if len(second) == 0 {
		return first
	}

	seen := make(map[PeerID]struct{}, len(first))
	res := make([]*overlayPeer, 0, len(first)+len(second))
	res = appendUniquePeerCandidates(res, seen, first, 0)
	return appendUniquePeerCandidates(res, seen, second, 0)
}

func appendUniquePeerCandidates(res []*overlayPeer, seen map[PeerID]struct{}, peers []*overlayPeer, limit int) []*overlayPeer {
	for _, peer := range peers {
		if limit > 0 && len(res) >= limit {
			break
		}
		if _, ok := seen[peer.id]; ok {
			continue
		}
		seen[peer.id] = struct{}{}
		res = append(res, peer)
	}
	return res
}
