package p2p

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"time"

	"github.com/xssnick/gton/service/p2p/internal/peerroute"
	"github.com/xssnick/tonutils-go/adnl"
	adnladdr "github.com/xssnick/tonutils-go/adnl/address"
	"github.com/xssnick/tonutils-go/adnl/dht"
	"github.com/xssnick/tonutils-go/adnl/overlay"
	adnlquic "github.com/xssnick/tonutils-go/adnl/quic"
	"github.com/xssnick/tonutils-go/tl"
)

var errQUICRouteMissing = errors.New("quic peer route is missing")
var errAuthenticatedQUICPeerNotFound = errors.New("authenticated quic peer is not connected")
var peerRouteRetryPolicy = peerroute.RetryPolicy{MinDelay: time.Second, MaxDelay: time.Minute}

var errQUICDialDeferred = errors.New("QUIC dial retry is deferred")

const (
	quicAddressCacheMaxAge      = 30 * time.Second
	quicPeerDiscoveryRetryDelay = 100 * time.Millisecond
	// outboundQUICDialParallelism bounds transport setup for the background
	// dials - the route prewarm, the redial a relay requests and the attempt
	// own messages share through dialForMessage - so simultaneous overlays
	// cannot multiply the handshake and DHT load. Relays never wait behind it;
	// an own broadcast or a consensus message waits for its shared attempt only
	// within its own send budget.
	outboundQUICDialParallelism = 16
)

// errQUICPeerOffline reports that a broadcast could not be sent because the peer
// has no live outbound QUIC connection: a relay found none, or an own broadcast
// found none and either skipped the wait on a failing route or did not get one
// from the shared dial within its send budget (the dial error is then wrapped
// too). Callers treat it as a dropped part, not a peer failure: a dial is
// already requested or in flight, and eviction of a genuinely dead peer is the
// ping path's job.
var errQUICPeerOffline = errors.New("quic peer has no live outbound connection")

// quicRelayDialTimeout bounds a background dial (DHT resolve plus QUIC
// handshake): the one a relay requests when it finds no live outbound
// connection, and the one dialForMessage starts for own broadcasts and
// consensus messages, which wait for it only within their own budgets.
const quicRelayDialTimeout = 10 * time.Second

// quicBroadcastSource adapts an authenticated source to BroadcastPeer. C++
// ignores FEC feedback, so sending a response is intentionally a no-op.
type quicBroadcastSource struct {
	// HandleMessage consumes the borrowed immutable ID synchronously.
	id *PeerID
}

// quicRouteBroadcastPeer is the relay identity of an outbound broadcast peer:
// receive-side FEC and simple relay, two-step relay and the queued rebroadcast
// of somebody else's broadcast all send through it, and it never dials inline.
// That is a deliberate deviation from C++, whose QuicSender makes every send,
// relayed or own, wait for the connection it creates. A relayed part is one of
// many copies other members forward too, so dropping it is redundancy loss,
// while waiting costs every relay path something it cannot spare:
// receive-side relays forward under short per-peer budgets on shared
// dispatchers (tonutils DefaultTwoStepRelayPeerTimeout = 750 ms), a queued
// two-step relay would hold its overlay's only queue worker, and a relay that
// resolved and handshook a cold peer inside its budget spent it on transport
// setup and then reported the expiry as a peer fault. Connection setup belongs
// to the paths that can afford to wait for it: the attach-time prewarm,
// requestBackgroundQUICDial, and the background dial shared through
// dialForMessage. Own broadcasts wait for that dial through
// quicLocalBroadcastPeer; this node's validator candidate goes out through
// quicPriorityBroadcastPeer. A vote's short delivery deadline never owns a dial.
type quicRouteBroadcastPeer struct {
	peer     *overlayPeer
	envelope *quicOverlayEnvelope
}

var _ overlay.BroadcastPeer = quicBroadcastSource{}
var _ overlay.BroadcastPeer = quicRouteBroadcastPeer{}
var _ overlay.PreparedBroadcastPeer = quicBroadcastSource{}
var _ overlay.PreparedBroadcastPeer = quicRouteBroadcastPeer{}

func (p quicBroadcastSource) ID() []byte {
	return p.id[:]
}

func (quicBroadcastSource) SendCustomMessage(
	context.Context,
	tl.Serializable,
) error {
	return nil
}

func (quicBroadcastSource) SendPreparedCustomMessage(context.Context, []byte) error {
	return nil
}

// A forget notice opens a new stream, which requires an outbound connection.
// A stale overlay can answer an arbitrary inbound peer: avoid resolving or
// dialing that peer while its query occupies an inbound admission slot.
func (s *overlaySubscription) sendForgetPeerOnConnectedPath(
	ctx context.Context,
	peer *authenticatedQUICPeer,
) {
	if peer.peer == nil {
		return
	}
	payload, err := s.quicEnvelope.Message(ForgetPeer{})
	if err != nil {
		return
	}
	_ = peer.peer.SendOutboundMessage(ctx, payload)
}

func (p quicRouteBroadcastPeer) ID() []byte {
	return p.peer.id[:]
}

// SendCustomMessage never dials inline: relayed parts go out only over an
// existing outbound connection, and at most one background dial per retry
// window brings a missing connection up. An offline peer yields
// errQUICPeerOffline so the caller can stop early and count the drop honestly
// rather than mistaking it for a delivery; dropping relayed parts for an
// unreachable peer is acceptable FEC redundancy loss.
//
// Every write through this type is relay traffic - somebody else's broadcast
// forwarded to the peer - and defers to this node's own candidate symbol in
// flight to the same peer (see quicPrioritySendLatch); the candidate itself
// goes out through quicPriorityBroadcastPeer and this node's other broadcasts
// through quicLocalBroadcastPeer.
func (p quicRouteBroadcastPeer) SendCustomMessage(ctx context.Context, req tl.Serializable) error {
	peer, err := p.outbound()
	if err != nil {
		return err
	}
	p.peer.awaitPrioritySend(ctx)
	return p.writeMessage(ctx, peer, req)
}

func (p quicRouteBroadcastPeer) SendPreparedCustomMessage(ctx context.Context, body []byte) error {
	peer, err := p.outbound()
	if err != nil {
		return err
	}
	p.peer.awaitPrioritySend(ctx)
	return p.writePrepared(ctx, peer, body)
}

// outbound is the live outbound connection to the peer or errQUICPeerOffline
// with a background dial requested; it never waits on anything.
func (p quicRouteBroadcastPeer) outbound() (*adnlquic.Peer, error) {
	peer, err := p.peer.node.quicGateway.OutboundPeerDefaultID(p.peer.id[:])
	if err != nil {
		p.peer.quicPath().requestBackgroundQUICDial()
		return nil, errQUICPeerOffline
	}
	return peer, nil
}

// quicLocalBroadcastPeer is the send identity of a broadcast this node
// originates in a custom or FastSync overlay: a queued rebroadcast request
// marked local, such as an external accepted from a client or a block this
// node publishes; the validator candidate goes through
// quicPriorityBroadcastPeer instead. Unlike a relay it waits for a missing
// outbound connection, as C++ QuicSender does for every message
// (quic-sender.cpp send_message_coro / wait_connection_ready): the send joins
// or starts the route's shared dial (dialForMessage, which runs it on the node
// context under quicRelayDialTimeout) and waits for it within its own send
// budget; the per-peer queues wait before the send, under a budget of their
// own (rebroadcastToPeer). The idle sweep, an LRU drop of the path or a
// graceful remote restart no dial failed against therefore costs one
// handshake, not the broadcast. A connection the peer opened to us is never
// written to, as in C++.
//
// A failed handshake makes local broadcasts skip that recipient until a shared
// redial succeeds or an authenticated inbound handshake clears the backoff.
// Fixed overlay members get one proactive probe per outage. Other peers can
// be dialed again by the next actual send, without delaying unrelated members.
//
// Writes defer to this node's own candidate symbol in flight to the same peer,
// like relay writes (see quicPrioritySendLatch).
type quicLocalBroadcastPeer struct {
	route quicRouteBroadcastPeer
}

var _ overlay.BroadcastPeer = quicLocalBroadcastPeer{}
var _ overlay.PreparedBroadcastPeer = quicLocalBroadcastPeer{}

func (p quicLocalBroadcastPeer) ID() []byte {
	return p.route.ID()
}

func (p quicLocalBroadcastPeer) SendCustomMessage(ctx context.Context, req tl.Serializable) error {
	peer, err := p.connection(ctx)
	if err != nil {
		return err
	}

	p.route.peer.awaitPrioritySend(ctx)
	return p.route.writeMessage(ctx, peer, req)
}

func (p quicLocalBroadcastPeer) SendPreparedCustomMessage(ctx context.Context, body []byte) error {
	peer, err := p.connection(ctx)
	if err != nil {
		return err
	}

	p.route.peer.awaitPrioritySend(ctx)
	return p.route.writePrepared(ctx, peer, body)
}

// connection returns the live outbound connection, waiting for the shared dial
// on a route that is not failing. Every error wraps errQUICPeerOffline, so
// callers drop the part without faulting the peer: a dial this node is still
// waiting for says nothing about the peer, and handlePeerQueryFailure would
// evict a peer with no open connection. A wait error also wraps why the wait
// ended, which classifyTwoStepSendFault reports in preference to the drop.
func (p quicLocalBroadcastPeer) connection(ctx context.Context) (*adnlquic.Peer, error) {
	member := p.route.peer

	// FEC bursts come here for every part, so the hit stays lock-free:
	// dialForMessage's own hit path takes the route and node-wide path locks.
	if peer, err := member.node.quicGateway.OutboundPeerDefaultID(member.id[:]); err == nil {
		return peer, nil
	}

	if member.route.QUICDialFailing() {
		return p.route.outbound()
	}

	peer, err := member.quicPath().dialForMessage(ctx)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errQUICPeerOffline, err)
	}
	return peer, nil
}

// localTwoStepPeerSet marks the peers of this node's own two-step broadcast.
// The freshly resolved set is rewritten in place like prioritizeTwoStepPeerSet
// does; RLDP peers have no QUIC connection to wait for and stay as they are.
func localTwoStepPeerSet(peers overlay.StaticBroadcastPeerSet) overlay.StaticBroadcastPeerSet {
	for i, peer := range peers {
		if route, ok := peer.(quicRouteBroadcastPeer); ok {
			peers[i] = quicLocalBroadcastPeer{route: route}
		}
	}
	return peers
}

// writeMessage and writePrepared are the route-bound writes shared by relay
// and priority sends; the caller decides how the peer's latch applies before
// opening the stream.
func (p quicRouteBroadcastPeer) writeMessage(ctx context.Context, peer *adnlquic.Peer, req tl.Serializable) error {
	payload, err := p.envelope.Message(req)
	if err != nil {
		return err
	}
	if err = peer.SendOutboundMessage(ctx, payload); err != nil {
		return fmt.Errorf("send quic overlay message: %w", err)
	}
	return nil
}

func (p quicRouteBroadcastPeer) writePrepared(ctx context.Context, peer *adnlquic.Peer, body []byte) error {
	prefix := p.envelope.messagePrefix
	if err := peer.SendOutboundMessageParts(ctx, prefix, body); err != nil {
		return fmt.Errorf("send prepared quic overlay message: %w", err)
	}
	return nil
}

// requestBackgroundQUICDial starts at most one asynchronous dial per retry
// window for this route; once the dial lands, subsequent sends find the live
// peer through the gateway.
func (p quicPeerPath) requestBackgroundQUICDial() {
	route := p.route
	now := time.Now()
	if !route.QUICDialPermitted(now) || p.cachedDiscoveryError(now) != nil {
		return
	}
	if !route.ClaimBackgroundQUICDial() {
		return
	}

	spawned := p.node.runAsync(func() {
		defer route.ReleaseBackgroundQUICDial()
		ctx, cancel := context.WithTimeout(p.node.runCtx, quicRelayDialTimeout)
		defer cancel()
		_, _ = p.dialBounded(ctx)
	})
	if !spawned {
		route.ReleaseBackgroundQUICDial()
	}
}

// handleInboundQUICHandshake runs once per authenticated inbound connection,
// including one replacing the peer's connection on an existing logical path.
// An inbound source port is not the peer's advertised listener. Recovery uses
// the signed DHT/registry route, through the usual bounded outbound dial flow.
func (n *Node) handleInboundQUICHandshake(peer *adnlquic.Peer) {
	id := PeerID(peer.PeerID())
	route := n.peerRoutes.Get(id)
	if !route.InboundQUICHandshake() {
		return
	}
	if _, err := n.quicGateway.OutboundPeerDefaultID(id[:]); err == nil || !n.probeInboundQUICMember(id) {
		return
	}

	n.log.Debug().Str("peer_id", id.String()).Msg("inbound QUIC handshake reopened a fixed member's failing route")
	path := quicPeerPath{node: n, id: id, publicKey: peer.PeerKey(), route: route}
	path.requestBackgroundQUICDial()
}

func (n *Node) probeInboundQUICMember(id PeerID) bool {
	n.subscriptionsMx.RLock()
	defer n.subscriptionsMx.RUnlock()

	for _, sub := range n.subscriptions {
		if sub.spec.membersArePermanent() && sub.acceptsPeerID(id) {
			return true
		}
	}
	return false
}

// prewarmQUICPeers resolves missing routes and opens connections for peers
// attached before subscription startup. Later peer and route arrivals are
// handled by prewarmQUICPeer from attachPooledPeer.
func (s *overlaySubscription) prewarmQUICPeers() {
	if !s.spec.UseQUIC {
		return
	}

	for _, peer := range s.peersSnapshot() {
		s.prewarmQUICPeer(peer)
	}
}

func (s *overlaySubscription) prewarmQUICPeer(peer *overlayPeer) {
	if !s.spec.UseQUIC {
		return
	}

	s.mx.Lock()
	current := s.cancel != nil && !s.removed && !s.inactive && s.peers[peer.id] == peer
	s.mx.Unlock()
	if !current {
		return
	}

	if _, err := s.node.quicGateway.OutboundPeerDefaultID(peer.id[:]); err == nil {
		return
	}
	peer.quicPath().requestBackgroundQUICDial()
}

func (p *overlayPeer) dialQUIC(ctx context.Context) (*adnlquic.Peer, error) {
	return p.quicPath().dialGated(ctx)
}

func (p *overlayPeer) quicPath() quicPeerPath {
	return quicPeerPath{
		node:      p.node,
		id:        p.id,
		publicKey: p.pub,
		route:     p.route,
	}
}

func (p *authenticatedQUICPeer) quicPath() quicPeerPath {
	return quicPeerPath{
		node:      p.node,
		id:        p.id,
		publicKey: p.publicKey,
		route:     p.route,
	}
}

func resolveQUICRoute(
	ctx context.Context,
	node *Node,
	id PeerID,
	publicKey ed25519.PublicKey,
	route *peerroute.Route,
) (string, error) {
	// Only a current registry or configured endpoint can authorize a new
	// isolated dial. A cached route may outlive the record that supplied it.
	parent := node.chainNode()
	custom, configured := node.customQUICEndpoints[id]
	var (
		addresses         *adnladdr.List
		resolvedPublicKey ed25519.PublicKey
		err               error
	)
	for {
		isolated := parent.publicPaused.Load()
		registry := parent.protectedRegistry.Load()
		if (configured || isolated) && !registry.hasQUICEndpoint(id) {
			if !configured {
				return "", adnl.ErrNetworkDisabled
			}
			addr := custom.String()
			if addr != route.QUICAddress() || route.QUICAddressStale() {
				route.RefreshQUICAddress(addr)
			}
			return addr, nil
		}
		if registry != nil {
			if entry, ok := registry.Addresses[id]; ok {
				if !bytes.Equal(entry.PublicKey, publicKey) {
					return "", errors.New("registry QUIC peer identity mismatch")
				}
				if addr, err := peerQUICRouteFromAddresses(entry.Addresses.Addresses); err == nil {
					if addr != route.QUICAddress() || route.QUICAddressStale() {
						route.RefreshQUICAddress(addr)
					}
					return addr, nil
				}
				// The record names no QUIC endpoint. The peer may still publish
				// one in the DHT, so it is resolved like an unregistered peer.
			}
		}
		if addr := route.QUICAddress(); addr != "" && !route.QUICAddressStale() {
			return addr, nil
		}
		if node.dht == nil {
			return "", errQUICRouteMissing
		}

		addresses, resolvedPublicKey, err = node.resolvePeerAddressesFresh(
			ctx,
			id,
			quicAddressCacheMaxAge,
		)
		// An address list discovered during a switch to isolation must pass
		// the same IPv4 endpoint checks as an already registered list.
		if parent.publicPaused.Load() {
			continue
		}
		if err == nil {
			break
		}
		if !errors.Is(err, dht.ErrDHTValueIsNotFound) {
			return "", fmt.Errorf("resolve QUIC peer: %w", err)
		}

		timer := time.NewTimer(quicPeerDiscoveryRetryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return "", fmt.Errorf("resolve QUIC peer: %w", ctx.Err())
		case <-timer.C:
		}
	}
	if !bytes.Equal(resolvedPublicKey, publicKey) {
		return "", errors.New("QUIC peer public key changed in DHT")
	}
	addr, err := peerQUICRouteFromAddresses(addresses.Addresses)
	if err != nil {
		return "", err
	}
	route.RefreshQUICAddress(addr)
	return addr, nil
}

// quicPeerPath is the single owner of outbound QUIC dialing for a peer. id is
// the peer's precomputed 32-byte ADNL short id (every roster and handshake
// identity is derived that way) and is what a dial authenticates. publicKey
// guards the address lookup; it is absent only while connectConfiguredNode
// learns it, for a member whose address needs no lookup.
type quicPeerPath struct {
	node      *Node
	id        PeerID
	publicKey ed25519.PublicKey
	route     *peerroute.Route
}

// An unusable DHT result has its own short TTL. Skip transport setup for
// each queued part during that interval, while permitting a newly learned
// endpoint or a dialable registry address to take effect immediately.
func (p quicPeerPath) cachedDiscoveryError(now time.Time) error {
	if p.route.QUICAddress() != "" && !p.route.QUICAddressStale() {
		return nil
	}
	if p.node.usesCustomQUICEndpoint(p.id) {
		return nil
	}
	resolver := &p.node.peerAddresses
	resolver.mx.Lock()
	entry, cached := resolver.cachedLocked(p.id, now, quicAddressCacheMaxAge)
	resolver.mx.Unlock()
	if !cached || entry.result.err == nil {
		return nil
	}
	if registry := p.node.chainNode().protectedRegistry.Load(); registry != nil {
		if entry, ok := registry.Addresses[p.id]; ok {
			if _, err := peerQUICRouteFromAddresses(entry.Addresses.Addresses); err == nil {
				return nil
			}
		}
	}
	return entry.result.err
}

// quicDialTurn is always one of two valid states: an established peer the
// caller can use immediately, or ownership of the route dial claim.
type quicDialTurn struct {
	peer  *adnlquic.Peer
	owner bool
}

// dialBounded runs the background route prewarm under a node-wide
// transport-setup budget. Its only caller is requestBackgroundQUICDial, whose
// context is the reachability probe itself (quicRelayDialTimeout), which is
// what makes dialClaimed's retry gate honest: a broadcast that entered here
// under its own send budget would arm the per-peer gate for a peer that
// was merely slower than one candidate. Waiting senders get the same
// reachability budget through dialForMessage, whose attempt runs on the node
// context under quicRelayDialTimeout while they only wait for it. A nil
// limiter is retained for hand-built nodes in narrow package tests; every node
// created through New has the bound.
func (p quicPeerPath) dialBounded(ctx context.Context) (*adnlquic.Peer, error) {
	turn, err := p.awaitQUICDialTurn(ctx)
	if err != nil {
		return nil, err
	}
	if !turn.owner {
		return turn.peer, nil
	}

	return p.dialClaimedBounded(ctx)
}

func (p quicPeerPath) dialClaimedBounded(ctx context.Context) (*adnlquic.Peer, error) {
	slots := p.node.quicOutboundDialSlots
	if slots == nil {
		return p.dialClaimed(ctx)
	}

	select {
	case slots <- struct{}{}:
		defer func() { <-slots }()
	case <-ctx.Done():
		p.route.FinishQUICDial(nil)
		return nil, fmt.Errorf("wait for QUIC dial slot: %w", ctx.Err())
	}

	return p.dialClaimed(ctx)
}

// dialForMessage lets independent latency-bounded messages - consensus messages
// and this node's own broadcasts - share one background reachability attempt.
// Expiring a vote only stops its wait: it must not abort a healthy cold
// handshake or arm the route's retry gate for later votes.
func (p quicPeerPath) dialForMessage(ctx context.Context) (*adnlquic.Peer, error) {
	retried := false
	for {
		if err := p.node.runCtx.Err(); err != nil {
			return nil, err
		}

		turn, err := p.awaitQUICDialTurn(ctx)
		if err != nil {
			return nil, err
		}
		if !turn.owner {
			return turn.peer, nil
		}

		type dialResult struct {
			peer *adnlquic.Peer
			err  error
		}
		result := make(chan dialResult, 1)
		spawned := p.node.runAsync(func() {
			dialCtx, cancel := context.WithTimeout(p.node.runCtx, quicRelayDialTimeout)
			defer cancel()
			peer, err := p.dialClaimedBounded(dialCtx)
			result <- dialResult{peer, err}
		})
		if !spawned {
			p.route.FinishQUICDial(nil)
			return nil, context.Canceled
		}
		select {
		case ready := <-result:
			if !retried && errors.Is(ready.err, adnlquic.ErrHandshakeFailed) && !p.route.QUICDialFailing() {
				// An authenticated inbound handshake arrived during the failed probe.
				retried = true
				continue
			}
			return ready.peer, ready.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (s *overlaySubscription) quicPeerPath(id PeerID) (quicPeerPath, error) {
	if peer := s.peerByID(id); peer != nil {
		return peer.quicPath(), nil
	}

	peer, err := s.node.authenticatedQUICPeer(id)
	if err != nil {
		return quicPeerPath{}, err
	}
	return peer.quicPath(), nil
}

// dialGated dials with the per-route retry gate: one in-flight attempt, and a
// failed attempt defers redials (including the DHT re-resolve) for the retry
// window.
func (p quicPeerPath) dialGated(ctx context.Context) (*adnlquic.Peer, error) {
	turn, err := p.awaitQUICDialTurn(ctx)
	if err != nil {
		return nil, err
	}
	if !turn.owner {
		return turn.peer, nil
	}

	return p.dialClaimed(ctx)
}

// awaitQUICDialTurn claims the route before entering tonutils Gateway, whose
// per-peer dial mutex is not context-aware. Contenders coalesce on the route's
// completion channel and therefore retain their own deadline while reusing a
// successful prewarm.
func (p quicPeerPath) awaitQUICDialTurn(ctx context.Context) (quicDialTurn, error) {
	for {
		if peer, err := p.node.quicGateway.OutboundPeerDefaultID(p.id[:]); err == nil {
			p.route.SucceedQUICDial(false)
			p.node.noteOutboundQUICPath(p.id)

			return quicDialTurn{peer: peer}, nil
		}
		if err := ctx.Err(); err != nil {
			return quicDialTurn{}, fmt.Errorf("dial QUIC peer: %w", err)
		}
		now := time.Now()
		if err := p.cachedDiscoveryError(now); err != nil {
			return quicDialTurn{}, fmt.Errorf("resolve QUIC peer: %w", err)
		}
		if p.route.BeginQUICDial(now) {
			return quicDialTurn{owner: true}, nil
		}
		if !p.route.QUICDialInFlight() {
			if p.route.QUICDialPermitted(time.Now()) {
				continue
			}
			return quicDialTurn{}, fmt.Errorf("dial QUIC peer: %w", errors.Join(errQUICDialDeferred, p.route.LastHandshakeError()))
		}
		if err := p.route.WaitQUICDial(ctx); err != nil {
			return quicDialTurn{}, fmt.Errorf("wait for QUIC peer dial: %w", err)
		}
	}
}

// dialClaimed enters the transport only after this caller owns the route. No
// second caller for the same peer can now block on tonutils' non-context
// dialMu; it waits on the route completion channel instead.
//
// A failure here arms the per-peer retry gate, so every caller's context must
// be a genuine reachability budget rather than a latency budget of its own:
// relays never arrive here, and own broadcasts and consensus messages arrive
// only through dialForMessage's background attempt, under quicRelayDialTimeout
// on the node context.
func (p quicPeerPath) dialClaimed(ctx context.Context) (*adnlquic.Peer, error) {
	peer, err := p.node.quicGateway.DialDefaultResolvedPeerID(
		ctx,
		p.id[:],
		func(ctx context.Context) (string, error) {
			return resolveQUICRoute(
				ctx,
				p.node,
				p.id,
				p.publicKey,
				p.route,
			)
		},
	)
	if err == nil {
		p.route.SucceedQUICDial(true)
		// Queries, two-step broadcasts, Plumtree fanout, repairs and background
		// relay dials all meet here, so the idle sweep can account for every
		// outbound path consistently.
		p.node.noteOutboundQUICPath(p.id)
		return peer, nil
	}
	if errors.Is(err, adnlquic.ErrHandshakeFailed) {
		p.route.MarkQUICAddressStale()
		p.route.FailQUICDial(time.Now(), err)
	} else if ctx.Err() != nil {
		p.route.FinishQUICDial(nil)
	} else {
		// Coalesced callers share discovery and local setup errors without
		// marking the authenticated peer as unreachable.
		p.route.FinishQUICDial(err)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, fmt.Errorf("dial QUIC peer: %w", ctxErr)
	}
	return nil, fmt.Errorf("dial QUIC peer: %w", err)
}
