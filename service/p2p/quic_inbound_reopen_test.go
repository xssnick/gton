package p2p

import (
	"context"
	"crypto/ed25519"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/xssnick/gton/service/p2p/internal/peerroute"
	adnlquic "github.com/xssnick/tonutils-go/adnl/quic"
)

const reopenedRouteLogMessage = "inbound QUIC handshake reopened a fixed member's failing route"

func TestProactiveInboundQUICProbeMembership(t *testing.T) {
	node := newTestNode(t)
	customMember := testPeerID("inbound-reopen-custom-member")
	privateMember := testPeerID("inbound-reopen-private-member")
	adnlMember := testPeerID("inbound-reopen-adnl-member")
	stranger := testPeerID("inbound-reopen-stranger")

	register := func(name string, kind overlayKind, useQUIC bool, roster ...PeerID) {
		overlayID := testPeerID("inbound-reopen-overlay:" + name)
		fixed := make(map[PeerID]struct{}, len(roster))
		for _, id := range roster {
			fixed[id] = struct{}{}
		}
		sub := testOverlaySubscription(&overlaySubscription{
			node: node,
			spec: overlaySpec{
				Name:         name,
				Kind:         kind,
				ShortID:      overlayID[:],
				UseQUIC:      useQUIC,
				FixedNodeIDs: fixed,
			},
			log:   discardLogger(),
			peers: map[PeerID]*overlayPeer{},
		})
		node.subscriptionsMx.Lock()
		node.subscriptions[string(overlayID[:])] = sub
		node.subscriptionsMx.Unlock()
	}
	register("custom", overlayKindCustomFixed, true, customMember)
	register("private", overlayKindPrivate, true, privateMember)
	register("custom-adnl", overlayKindCustomFixed, false, adnlMember)
	register("fast-sync", overlayKindFastSync, true)
	register("public", overlayKindPublicShard, true)

	for id, want := range map[PeerID]bool{
		customMember:  true,
		privateMember: true,
		adnlMember:    true,
		stranger:      false,
	} {
		if got := node.probeInboundQUICMember(id); got != want {
			t.Errorf("probeInboundQUICMember(%s) = %v, want %v", id, got, want)
		}
	}
}

func TestAuthenticatedQUICHandshakeClearsNonMemberGateWithoutDialingIt(t *testing.T) {
	h := newQUICRestartHarness(t, false)
	stranger := startLocalSendTestGateway(t)
	route := h.node.peerRoutes.Get(stranger.id)
	route.SetQUICAddress(stranger.addr)
	failQUICRouteDial(t, route)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := stranger.gateway.DialDefault(ctx, h.node.quicPublicKey, h.nodeAddr); err != nil {
		t.Fatalf("peer dial to node: %v", err)
	}
	awaitQUICPathRegistered(t, h.node, stranger.gateway.PublicKey(), stranger.id)
	quicRestartHolds(t, 100*time.Millisecond, "the peer's gate to be open without a proactive dial", func() bool {
		_, err := h.node.quicGateway.OutboundPeerDefaultID(stranger.id[:])
		return err != nil && !route.QUICDialFailing() && route.QUICDialPermitted(time.Now())
	})
}

func TestInboundQUICHandshakeJoiningExistingPathClearsGate(t *testing.T) {
	h := newQUICRestartHarness(t, true)
	route := h.peer.route
	quicRestartWait(t, quicRelayDialTimeout, "outbound path ready", func() bool {
		return h.hasOutbound() && !route.QUICDialInFlight()
	})
	firstPath := awaitQUICPathRegistered(t, h.node, h.remotePub, h.remoteID)
	failQUICRouteDial(t, route)
	h.remote.dialNode(t, h.node.quicPublicKey, h.nodeAddr)
	quicRestartWait(t, time.Second, "the physical inbound handshake on the live logical path", func() bool {
		return !route.QUICDialFailing()
	})
	if got := h.awaitInboundPath(t); got != firstPath {
		t.Fatal("replaced the logical peer")
	}
}

func TestInboundQUICHandshakeLeavesDialInFlightAndClearsStaleVerdict(t *testing.T) {
	h := newQUICRestartHarness(t, false)
	route := h.peer.route
	failedAt := time.Now().Add(-peerRouteRetryPolicy.MinDelay - time.Second)
	if !route.BeginQUICDial(failedAt) {
		t.Fatal("first dial rejected")
	}
	route.FailQUICDial(failedAt, adnlquic.ErrHandshakeFailed)
	if !route.BeginQUICDial(time.Now()) {
		t.Fatal("retry rejected")
	}
	h.remote.dialNode(t, h.node.quicPublicKey, h.nodeAddr)
	h.awaitInboundPath(t)
	if !route.QUICDialInFlight() || route.QUICDialFailing() {
		t.Fatal("inbound handshake changed ownership or retained failure")
	}
	route.FailQUICDial(time.Now(), adnlquic.ErrHandshakeFailed)
	if route.QUICDialFailing() || !route.QUICDialPermitted(time.Now()) {
		t.Fatal("stale verdict suppressed recovery")
	}
}

func TestInboundQUICReconnectResetsBackoffAndBoundsProactiveRedials(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for a 5s QUIC handshake to time out")
	}
	h := newQUICRestartHarness(t, false)
	dht := h.resolveRemoteThroughDHT(t, listenQUICBlackHole(t))
	route := h.peer.route
	failQUICRouteDial(t, route)
	route.MarkQUICAddressStale()
	h.remote.dialNode(t, h.node.quicPublicKey, h.nodeAddr)
	firstPath := h.awaitInboundPath(t)
	quicRestartWait(t, quicRelayDialTimeout, "the proactive dial to finish", func() bool {
		return dht.calls.Load() > 0 && route.QUICDialFailing() && !route.QUICDialInFlight()
	})
	if !route.QUICDialPermitted(time.Now().Add(peerRouteRetryPolicy.MinDelay)) {
		t.Fatal("failed probe did not start a new failure history")
	}
	h.remote.stop(true)
	h.returnRemote(t)
	quicRestartWait(t, 5*time.Second, "new authenticated inbound session", func() bool {
		current, err := h.node.authenticatedQUICPeer(h.remoteID)
		return err == nil && current != firstPath && !route.QUICDialFailing()
	})
	quicRestartHolds(t, 100*time.Millisecond, "later handshake to allow demand-driven dials", func() bool {
		return !route.QUICDialInFlight() && route.QUICDialPermitted(time.Now())
	})
	if got := strings.Count(h.logs.String(), reopenedRouteLogMessage); got != 1 {
		t.Fatalf("proactive probes %d, want 1", got)
	}
}

// listenQUICBlackHole returns a loopback UDP endpoint that never answers, so a
// QUIC dial to it fails on the handshake idle timeout.
func listenQUICBlackHole(t *testing.T) string {
	t.Helper()

	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("listen black hole: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn.LocalAddr().String()
}

// failQUICRouteDial records one failed dial now, arming the route's retry gate
// for its first backoff step.
func failQUICRouteDial(t *testing.T, route *peerroute.Route) {
	t.Helper()

	now := time.Now()
	if !route.BeginQUICDial(now) {
		t.Fatal("route rejected the dial that is about to fail")
	}
	route.FailQUICDial(now, adnlquic.ErrHandshakeFailed)
	if !route.QUICDialFailing() || route.QUICDialPermitted(now) {
		t.Fatal("precondition: the failed dial left the route healthy")
	}
}

// awaitQUICPathRegistered waits until node holds a gateway path to the peer and
// the connection handler has registered it.
func awaitQUICPathRegistered(t *testing.T, node *Node, pub ed25519.PublicKey, id PeerID) *authenticatedQUICPeer {
	t.Helper()

	var authenticated *authenticatedQUICPeer
	quicRestartWait(t, 5*time.Second, "the QUIC path to be registered", func() bool {
		path := node.quicGateway.Peer(node.quicPublicKey, pub)
		if path == nil {
			return false
		}
		current, err := node.authenticatedQUICPeer(id)
		if err != nil || current.peer != path {
			return false
		}
		authenticated = current
		return true
	})
	return authenticated
}

// quicRestartHolds fails unless cond holds throughout the period.
func quicRestartHolds(t *testing.T, period time.Duration, what string, cond func() bool) {
	t.Helper()

	deadline := time.Now().Add(period)
	for time.Now().Before(deadline) {
		if !cond() {
			t.Fatalf("expected %s for %s", what, period)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
