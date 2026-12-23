package p2p

import (
	"context"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/xssnick/tonutils-go/adnl/keys"
	"github.com/xssnick/tonutils-go/adnl/overlay"
	adnlquic "github.com/xssnick/tonutils-go/adnl/quic"
	"github.com/xssnick/tonutils-go/tl"
)

func testAdmissionSubscription(t *testing.T, node *Node, name string) *overlaySubscription {
	t.Helper()

	id := testPeerID(name)
	sub := testOverlaySubscription(&overlaySubscription{
		node: node,
		spec: overlaySpec{
			Kind:              overlayKindPublicShard,
			ShortID:           id[:],
			UseQUIC:           true,
			QueryCapabilities: true,
		},
		peers: make(map[PeerID]*overlayPeer),
		log:   discardLogger(),
	})
	t.Cleanup(sub.close)
	return sub
}

func testPendingAdmissionPeer(sub *overlaySubscription, entry *directoryEntry) *overlayPeer {
	peer := &overlayPeer{
		node:      sub.node,
		id:        entry.id,
		route:     newTestPeerRoute(entry.quicAddr),
		pub:       entry.pub,
		announced: entry.announced,
		pending:   true,
		release:   func() {},
	}
	peer.queryTransport = quicPeerQueryTransport{peer: peer, envelope: sub.quicEnvelope}
	sub.peers[entry.id] = peer
	sub.markDirectoryLiveLocked(entry.id, true)
	return peer
}

// Race eleven authenticated peers on different ports of the same IPv4.
// All are pending before probing so no pre-dial check can enforce the limit.
func TestPublicPeerIPv4Admission(t *testing.T) {
	node := newTestNode(t)
	t.Cleanup(func() { _ = node.quicGateway.Close() })
	sub := testAdmissionSubscription(t, node, "public")
	ip := netip.MustParseAddr("127.0.0.1")
	for range 11 {
		server, err := adnlquic.NewGateway(quicOutboundTestKey(t))
		if err != nil {
			t.Fatal(err)
		}
		server.SetConnectionHandler(func(p *adnlquic.Peer) error {
			p.SetQueryHandler(func(context.Context, []byte) ([]byte, error) {
				return tl.Serialize(Capabilities{VersionMajor: 3, VersionMinor: 5}, true)
			})
			return nil
		})
		addr := startQUICOutboundTestGateway(t, server)
		id, err := NewPeerID(server.ID())
		if err != nil {
			t.Fatal(err)
		}
		announced := &overlay.NodeV2{
			ID:      keys.PublicKeyED25519{Key: server.PublicKey()},
			Overlay: sub.spec.ShortID,
			Version: int32(time.Now().Unix()),
		}
		sub.rememberDirectoryPeerLocked(id, server.PublicKey(), "192.0.2.1:1234", addr, announced, time.Now(), directoryProven)
		testPendingAdmissionPeer(sub, sub.directory[id])
	}

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for _, peer := range sub.peersSnapshot() {
		wg.Go(func() { sub.pingPeer(ctx, peer) })
	}
	wg.Wait()

	if len(sub.peers) != 10 || sub.aliveKnownPeerCount() != 10 || sub.admittedPerIPv4[ip] != 10 {
		t.Fatalf("attached %d, alive %d, admitted %v", len(sub.peers), sub.aliveKnownPeerCount(), sub.admittedPerIPv4)
	}
	if got := len(sub.overlayNodesSnapshot(20)); got != 10 {
		t.Fatalf("advertised %d nodes, want 10", got)
	}
	if len(sub.promotionCandidates()) != 0 || len(sub.directoryGossipTargets()) != 0 {
		t.Fatal("would redial a rejected peer from a full IP")
	}

	var rejected *directoryEntry
	var current *overlayPeer
	for id, entry := range sub.directory {
		if !entry.live {
			rejected = entry
			continue
		}
		current = sub.peers[id]
	}
	if rejected == nil || rejected.quicCompatible || sub.admitPublicPeer(rejected.id, nil) {
		t.Fatal("directory-only probe bypassed the IP limit")
	}
	// A refreshed DHT record may disagree with the authenticated path.
	sub.rememberDirectoryPeerLocked(current.id, current.pub, "", "192.0.2.22:4242", nil, time.Now(), directoryProven)
	sub.pingPeer(ctx, current)
	if len(sub.admittedPerIPv4) != 1 || sub.admittedPerIPv4[ip] != 10 || sub.publicIPFullLocked(current.id, "127.0.0.1:42") {
		t.Fatal("reprobe changed the slot while the authenticated path stayed the same")
	}

	other := testAdmissionSubscription(t, node, "other")
	announcement := *rejected.announced
	announcement.Overlay = other.spec.ShortID
	other.rememberDirectoryPeerLocked(rejected.id, rejected.pub, "", rejected.quicAddr, &announcement, time.Now(), directoryProven)
	if !other.admitPublicPeer(rejected.id, nil) || other.admittedPerIPv4[ip] != 1 {
		t.Fatal("full IP affected another public overlay")
	}
	other.directory[rejected.id].announced.Version -= int32(2 * overlayPeerTTL / time.Second)
	other.directoryGossipTargets()
	if len(other.admittedPerIPv4) != 0 {
		t.Fatal("an expired directory row retained its slot")
	}

	sub.removePeerIfCurrent(current)
	if sub.admittedPerIPv4[ip] != 9 || sub.directory[current.id].quicCompatible {
		t.Fatal("removed peer retained its slot")
	}
	if !sub.admitPublicPeer(rejected.id, nil) {
		t.Fatal("directory peer could not claim a released slot")
	}
	replacement := testPendingAdmissionPeer(sub, rejected)
	sub.pingPeer(ctx, replacement)
	if replacement.isPending() || sub.admittedPerIPv4[ip] != 10 {
		t.Fatal("promotion failed to reuse a directory slot")
	}
	sub.removePeerIfCurrent(replacement)
	reconnected := testPendingAdmissionPeer(sub, rejected)
	if sub.admitPublicPeer(rejected.id, replacement) || sub.admitPublicPeer(rejected.id, nil) {
		t.Fatal("late probe changed admission after reconnect")
	}
	sub.pingPeer(ctx, reconnected)
	if reconnected.isPending() || sub.admittedPerIPv4[ip] != 10 {
		t.Fatal("reconnected peer could not reclaim its slot")
	}
}

func TestPublicPeerIPv4RequiresAuthenticatedPath(t *testing.T) {
	node := newTestNode(t)
	t.Cleanup(func() { _ = node.quicGateway.Close() })
	sub := testAdmissionSubscription(t, node, "no-path")
	id := testPeerID("peer")
	sub.rememberDirectoryPeerLocked(id, testDirectoryPub(t), "10.0.0.1:3030", "10.0.0.2:4242", nil, time.Now(), directoryProven)
	peer := testPendingAdmissionPeer(sub, sub.directory[id])
	peer.queryTransport = capabilitiesTestTransport(Capabilities{VersionMajor: 3, VersionMinor: 5}, nil)
	sub.pingPeer(t.Context(), peer)
	if !peer.isPending() || sub.peers[id] != nil || sub.directory[id].quicCompatible || len(sub.admittedPerIPv4) != 0 {
		t.Fatal("accepted a peer based on advertised addresses alone")
	}
	for _, endpoint := range []string{"", "not-an-ip:1234", "[2001:db8::1]:1234"} {
		if peerIPv4(endpoint).IsValid() {
			t.Fatalf("accepted non-IPv4 endpoint %q", endpoint)
		}
	}
	if peerIPv4("[::ffff:192.0.2.1]:4242") != peerIPv4("192.0.2.1:1234") {
		t.Fatal("IPv4-mapped endpoint bypasses the IPv4 limit")
	}
}

func BenchmarkPublicPeerIPv4Precheck(b *testing.B) {
	sub := &overlaySubscription{
		admittedPerIPv4: map[netip.Addr]uint8{netip.MustParseAddr("192.0.2.1"): maxPublicPeersPerIPv4},
	}
	id := testPeerID("new-peer")
	b.ReportAllocs()
	for b.Loop() {
		if !sub.publicIPFullLocked(id, "192.0.2.1:30303") {
			b.Fatal("missed full IP")
		}
	}
}
