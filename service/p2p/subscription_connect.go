package p2p

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"time"

	"github.com/xssnick/tonutils-go/adnl"
	adnladdr "github.com/xssnick/tonutils-go/adnl/address"
	"github.com/xssnick/tonutils-go/adnl/keys"
	"github.com/xssnick/tonutils-go/adnl/overlay"
	adnlquic "github.com/xssnick/tonutils-go/adnl/quic"
	"github.com/xssnick/tonutils-go/adnl/rldp"
	"github.com/xssnick/tonutils-go/tl"
)

type overlayNodeIdentity struct {
	pub    ed25519.PublicKey
	peerID PeerID
	self   bool
}

func (s *overlaySubscription) connectDHTOverlayNode(ctx context.Context, node overlay.Node) (bool, error) {
	connectCtx, cancel := context.WithTimeout(ctx, dhtSeedPeerTimeout)
	defer cancel()
	return s.connectOverlayNode(connectCtx, overlayNodeFromV1(node))
}

func (s *overlaySubscription) connectOverlayNode(ctx context.Context, node overlay.NodeV2) (bool, error) {
	if !s.isActive() {
		return false, errors.New("shard is inactive")
	}
	if s.spec.isPublicShard() {
		node.Certificate = overlay.EmptyMemberCertificate{}
	}
	identity, err := s.overlayNodeIdentity(node)
	if err != nil {
		return false, err
	}
	if identity.self {
		return false, nil
	}

	peerID := identity.peerID

	s.mx.Lock()
	if peer := s.peers[peerID]; peer != nil {
		peer.mergeAnnouncement(&node)
		s.mx.Unlock()
		s.reloadNeighbours()
		s.retryPendingPeerWarmup(peer)
		return false, nil
	}
	s.mx.Unlock()

	// Resolve rather than reuse the filed address. A DHT lookup is expensive,
	// but nothing else re-checks an endpoint: acquirePeerEndpoint does no I/O
	// (the ADNL handshake is lazy), so a dial to a peer that has moved fails
	// silently later, and attachPooledPeer writes the same dead address back
	// into the directory. Re-resolving on every gossip mention is what keeps a
	// moved peer reachable at all. The other discovery paths that dial straight
	// from a filed address - promotion and the peer cache - are seeded by this
	// one, so this is where the address has to stay honest.
	endpoint, err := s.resolvePeerEndpoint(ctx, peerID)
	if err != nil {
		return false, err
	}

	// File what we learned before deciding whether to dial: the address and the
	// announcement are the valuable part, and they cost nothing to keep. A full
	// live tier may still dial an eligible replacement; attachPooledPeer repeats
	// the selection under the same lock before it commits the swap.
	s.mx.Lock()
	if s.publicIPFullLocked(peerID, endpoint.quicAddr) {
		s.mx.Unlock()
		return false, nil
	}
	// Proven: the endpoint came from this peer's own signed DHT record and the
	// dial is our decision, not something a gossip flood can drive.
	s.rememberDirectoryPeerLocked(
		identity.peerID,
		identity.pub,
		endpoint.adnlAddr,
		endpoint.quicAddr,
		&node,
		time.Now(),
		directoryProven,
	)
	canAttach := len(s.peers) < s.livePeerLimit()
	if !canAttach {
		protected := s.node.protectedPeerIDs()
		evictID := s.peerReplacementCandidateLocked(peerID, time.Now(), protected)
		canAttach = !evictID.IsZero()
	}
	s.mx.Unlock()
	if !canAttach {
		return false, nil
	}

	pooled, releaseEndpoint, err := s.node.acquirePeerEndpoint(identity.peerID, endpoint, identity.pub)
	if err != nil {
		return false, fmt.Errorf("connect overlay peer endpoint: %w", err)
	}
	attached := s.attachPooledPeer(pooled, &node)
	s.node.attachPrivateOverlayPeer(pooled)
	releaseEndpoint()
	if attached {
		event := s.log.Debug()
		if s.aliveKnownPeerCount() <= 3 {
			event = s.log.Info()
		}
		event.
			Str("peer", pooled.addr).
			Str("peer_id", pooled.id.String()).
			Msg("connected overlay peer")
	}
	return attached, nil
}

// resolvePeerEndpoint finds a peer's endpoint in the DHT.
func (s *overlaySubscription) resolvePeerEndpoint(ctx context.Context, id PeerID) (peerEndpoint, error) {
	addrList, _, err := s.node.resolvePeerAddresses(ctx, id)
	if err != nil {
		return peerEndpoint{}, fmt.Errorf("find ADNL addresses: %w", err)
	}
	if len(addrList.Addresses) == 0 {
		return peerEndpoint{}, fmt.Errorf("overlay node has no addresses")
	}

	return peerEndpointFromAddresses(addrList.Addresses)
}

func (s *overlaySubscription) connectFixedNode(ctx context.Context, nodeID PeerID) (bool, error) {
	if s.node.usesCustomQUICEndpoint(nodeID) {
		return s.connectConfiguredNode(ctx, nodeID)
	}

	addrList, pub, err := s.node.resolvePeerAddresses(ctx, nodeID)
	if err != nil {
		return false, fmt.Errorf("find ADNL addresses: %w", err)
	}
	if len(addrList.Addresses) == 0 {
		return false, fmt.Errorf("fixed node has no addresses")
	}

	pubID, err := tl.Hash(keys.PublicKeyED25519{Key: pub})
	if err != nil {
		return false, fmt.Errorf("hash fixed node public key: %w", err)
	}
	if !bytes.Equal(pubID, nodeID[:]) {
		return false, fmt.Errorf("fixed node public key does not match requested ADNL id")
	}

	endpoint, err := peerEndpointFromAddresses(addrList.Addresses)
	if err != nil {
		return false, err
	}
	if s.spec.UseQUIC && endpoint.quicAddr == "" {
		return false, errQUICRouteMissing
	}
	return s.attachFixedNode(nodeID, endpoint, pub)
}

// connectConfiguredNode attaches a custom overlay member known by its
// configured endpoint. The config carries no public key and discovery is not
// consulted for such a member, so the QUIC handshake supplies the key.
func (s *overlaySubscription) connectConfiguredNode(ctx context.Context, nodeID PeerID) (bool, error) {
	path := quicPeerPath{node: s.node, id: nodeID, route: s.node.peerRoutes.Get(nodeID)}
	peer, err := path.dialForMessage(ctx)
	if err != nil {
		return false, err
	}

	endpoint := peerEndpoint{quicAddr: s.node.customQUICEndpoints[nodeID].String()}
	return s.attachFixedNode(nodeID, endpoint, peer.PeerKey())
}

func (s *overlaySubscription) attachFixedNode(nodeID PeerID, endpoint peerEndpoint, pub ed25519.PublicKey) (bool, error) {
	pooled, releaseEndpoint, err := s.node.acquirePeerEndpoint(nodeID, endpoint, pub)
	if err != nil {
		return false, fmt.Errorf("connect fixed node endpoint: %w", err)
	}
	if !s.spec.UseQUIC {
		reinitFreshFixedTransport(pooled)
	}
	attached := s.attachPooledPeer(pooled, nil)
	s.node.attachPrivateOverlayPeer(pooled)
	releaseEndpoint()
	if attached {
		s.log.Debug().
			Str("peer", pooled.addr).
			Str("peer_id", pooled.id.String()).
			Msg("connected fixed custom overlay peer")
	}
	return attached, nil
}

// reinitFreshFixedTransport restores restart semantics for an
// outbound-created transport: registerClient copies the gateway address
// list, whose ReinitDate is the process start time, so without this a
// rebuilt connection would keep the previous reinit epoch and a remote that
// remembers our old sequence numbers would drop the fresh low-seqno packets
// as duplicates. Reinit is applied only before any traffic in either
// direction: inbound means the pair already works, outbound means a channel
// may be pending and resetting it mid-handshake could collide with another
// overlay attaching the same peer.
func reinitFreshFixedTransport(pooled *pooledPeer) {
	stats := pooled.adnl.Stats()
	if stats.Inbound.Packets != 0 || stats.Outbound.Packets != 0 {
		return
	}
	if reiniter, ok := pooled.adnl.ADNL.(adnlReiniter); ok {
		reiniter.Reinit()
	}
}

func firstADNLEndpoint(addresses []adnladdr.Address) (string, error) {
	for _, addr := range addresses {
		// An unspecified address or a zero port parses but cannot be dialed.
		if adnladdr.IsZero(addr) || uint16(adnladdr.PortValue(addr)) == 0 {
			continue
		}

		endpoint, err := adnladdr.DialString(addr)
		if err == nil {
			return endpoint, nil
		}
	}
	return "", errors.New("peer has no supported endpoint")
}

func peerEndpointFromAddresses(addresses []adnladdr.Address) (peerEndpoint, error) {
	udp, udpErr := firstADNLEndpoint(addresses)
	quic, quicErr := peerQUICRouteFromAddresses(addresses)
	if udpErr != nil && quicErr != nil {
		return peerEndpoint{}, errors.Join(udpErr, quicErr)
	}
	return peerEndpoint{adnlAddr: udp, quicAddr: quic}, nil
}

func peerQUICRouteFromAddresses(addresses []adnladdr.Address) (string, error) {
	endpoint, err := adnlquic.PeerEndpoint(addresses)
	if err != nil {
		return "", fmt.Errorf("peer QUIC endpoint: %w", err)
	}
	if endpoint.Addr().IsUnspecified() || endpoint.Port() == 0 {
		return "", fmt.Errorf("peer QUIC endpoint: %w", adnlquic.ErrNoPeerEndpoint)
	}
	return endpoint.String(), nil
}

func (s *overlaySubscription) overlayNodeIdentity(node overlay.NodeV2) (overlayNodeIdentity, error) {
	pub, ok := node.ID.(keys.PublicKeyED25519)
	if !ok {
		return overlayNodeIdentity{}, fmt.Errorf("unsupported overlay node key type %T", node.ID)
	}
	if len(pub.Key) != ed25519.PublicKeySize {
		return overlayNodeIdentity{}, fmt.Errorf("invalid overlay node key size %d", len(pub.Key))
	}

	if err := node.CheckSignature(); err != nil {
		return overlayNodeIdentity{}, fmt.Errorf("overlay node signature: %w", err)
	}
	now := time.Now()
	nodeTime := time.Unix(int64(node.Version), 0)
	if nodeTime.Before(now.Add(-overlayPeerTTL)) || nodeTime.After(now.Add(overlayFutureSkew)) {
		return overlayNodeIdentity{}, fmt.Errorf("stale overlay node version: %d", node.Version)
	}
	if !bytes.Equal(node.Overlay, s.spec.ShortID) {
		return overlayNodeIdentity{}, fmt.Errorf("overlay id mismatch")
	}

	if selfPub, ok := s.node.privKey.Public().(ed25519.PublicKey); ok && bytes.Equal(pub.Key, selfPub) {
		return overlayNodeIdentity{self: true}, nil
	}

	nodeID, err := tl.Hash(node.ID)
	if err != nil {
		return overlayNodeIdentity{}, fmt.Errorf("hash overlay node id: %w", err)
	}
	peerID, err := NewPeerID(nodeID)
	if err != nil {
		return overlayNodeIdentity{}, fmt.Errorf("parse overlay node id: %w", err)
	}

	return overlayNodeIdentity{
		pub:    append(ed25519.PublicKey(nil), pub.Key...),
		peerID: peerID,
	}, nil
}

func (s *overlaySubscription) attachPooledPeer(pooled *pooledPeer, announced *overlay.NodeV2) bool {
	if !s.acceptsPeerID(pooled.id) {
		return false
	}

	if s.spec.isPublicShard() && announced != nil {
		node := *announced
		node.Certificate = overlay.EmptyMemberCertificate{}
		announced = &node
	}

	s.mx.Lock()
	if s.removed {
		s.mx.Unlock()
		return false
	}
	if peer := s.peers[pooled.id]; peer != nil {
		peer.mergeAnnouncement(announced)
		release := s.refreshQUICPeerADNLLocked(peer, pooled)
		s.mx.Unlock()
		if release != nil {
			release()
		}
		s.prewarmQUICPeer(peer)
		return false
	}

	if !pooled.route.QUICAddressStale() && s.publicIPFullLocked(pooled.id, pooled.route.QUICAddress()) {
		s.mx.Unlock()
		return false
	}

	var evicted *overlayPeer
	var evictID PeerID
	if len(s.peers) >= s.livePeerLimit() {
		protected := s.node.protectedPeerIDs()
		evictID = s.attachPeerEvictionCandidateLocked(pooled.id, protected)
		if evictID.IsZero() {
			s.mx.Unlock()
			return false
		}
	}

	fixedMember := s.spec.membersArePermanent()
	if s.fastSync != nil {
		fixedMember = s.fastSync.permanent(pooled.id)
	}
	state, err := s.newOverlayPeer(pooled, announced, fixedMember)
	if err != nil {
		s.mx.Unlock()
		s.log.Warn().
			Err(err).
			Str("peer", pooled.addr).
			Msg("failed to attach peer to overlay")
		return false
	}
	if !evictID.IsZero() {
		evicted = s.peers[evictID]
		delete(s.peers, evictID)
		s.removeNeighbourLocked(evictID)
		// Retain the directory row for rediscovery. It must pass a new probe
		// before we can advertise it again.
		s.markDirectoryLiveLocked(evictID, false)
	}
	if s.spec.peersStartPending() || (s.fastSync != nil && !fixedMember) {
		state.markPending()
	}
	state.initRebroadcastQueues()
	s.peers[pooled.id] = state
	s.rememberDirectoryPeerLocked(
		pooled.id,
		pooled.pub,
		pooled.addr,
		pooled.route.QUICAddress(),
		announced,
		time.Now(),
		directoryProven,
	)
	s.markDirectoryLiveLocked(pooled.id, true)
	s.notifyPeersChangedLocked()
	s.installHandlers(state)
	s.mx.Unlock()

	if evicted != nil {
		evicted.close()
	}
	s.startPeerRebroadcastWorker(state)
	s.reloadNeighbours()
	s.startPeerWarmup(state)
	s.prewarmQUICPeer(state)
	return true
}

func (s *overlaySubscription) newOverlayPeer(pooled *pooledPeer, announced *overlay.NodeV2, fixedMember bool) (*overlayPeer, error) {
	adnlOverlay, rldpOverlay, release, err := s.node.pool.acquireOverlay(pooled, s.broadcastReceiver, fixedMember)
	if err != nil {
		return nil, err
	}

	addr := pooled.addr
	if addr == "" {
		addr = pooled.route.QUICAddress()
	}
	peer := &overlayPeer{
		node:         s.node,
		id:           pooled.id,
		addr:         addr,
		adnlAddr:     pooled.addr,
		route:        pooled.route,
		pub:          pooled.pub,
		overlayID:    s.spec.ShortID,
		announced:    cloneOverlayNode(announced),
		fixedMember:  fixedMember,
		overlay:      adnlOverlay,
		rldp:         pooled.rldp,
		rldpOverlay:  rldpOverlay,
		release:      release,
		alive:        !fixedMember,
		attachedAt:   time.Now(),
		prioritySend: &pooled.attached.prioritySend,
	}
	if s.spec.UseQUIC {
		peer.queryTransport = quicPeerQueryTransport{
			peer:     peer,
			envelope: s.quicEnvelope,
		}
		route := quicRouteBroadcastPeer{
			peer:     peer,
			envelope: s.quicEnvelope,
		}
		peer.broadcastPeer = route
		peer.localBroadcastPeer = quicLocalBroadcastPeer{route: route}
	} else {
		peer.queryTransport = rldpPeerQueryTransport{
			overlay:   rldpOverlay,
			overlayID: s.spec.ShortID,
		}
		peer.broadcastPeer = peer.overlay
		peer.localBroadcastPeer = peer.overlay
	}
	return peer, nil
}

// Rebind compatibility handlers to the new ADNL generation without resetting
// QUIC queries, peer statistics, or broadcast queues. The caller holds s.mx
// and releases the superseded attachment after dropping it.
func (s *overlaySubscription) refreshQUICPeerADNLLocked(peer *overlayPeer, pooled *pooledPeer) func() {
	if !s.spec.UseQUIC || peer.overlay.ADNLWrapper == pooled.adnl || peer.hasOpenADNLConnection() {
		return nil
	}
	adnlOverlay, rldpOverlay, release, err := s.node.pool.acquireOverlay(pooled, s.broadcastReceiver, peer.fixedMember)
	if err != nil {
		return nil
	}
	oldRelease := peer.release
	peer.overlay, peer.rldp, peer.rldpOverlay, peer.release = adnlOverlay, pooled.rldp, rldpOverlay, release
	s.installHandlers(peer)
	return oldRelease
}

func (s *overlaySubscription) installHandlers(peer *overlayPeer) {
	adnlOverlay, rldpOverlay := peer.overlay, peer.rldpOverlay
	adnlOverlay.SetCustomMessageHandler(func(msg *adnl.MessageCustom) error {
		switch msg.Data.(type) {
		case ForgetPeer:
			s.removePeerIfCurrent(peer)
			return nil
		default:
			return s.handlePrivateOverlayMessage(s.node.runCtx, peer.id, msg.Data)
		}
	})
	adnlOverlay.SetQueryHandler(func(msg *adnl.MessageQuery) error {
		return s.answerADNLQuery(peer, adnlOverlay, msg)
	})
	rldpOverlay.SetOnQuery(func(transferID []byte, query *rldp.Query) error {
		return s.answerRLDPQuery(peer, rldpOverlay, transferID, query)
	})
	if s.spec.UseQUIC {
		return
	}
	adnlOverlay.SetDisconnectHandler(func(_ string, _ ed25519.PublicKey) {
		// Remove by pointer, not by id: the disconnect cascade runs
		// asynchronously and a recovery path may have already re-attached a
		// fresh peer object for the same id, which must survive this
		// stale callback.
		s.removePeerIfCurrent(peer)
	})
}
