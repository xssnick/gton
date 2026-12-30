package p2p

import (
	"context"
	"crypto/ed25519"
	"errors"
	"net"
	"testing"
	"time"

	adnladdr "github.com/xssnick/tonutils-go/adnl/address"
	"github.com/xssnick/tonutils-go/adnl/overlay"
	"github.com/xssnick/tonutils-go/tl"
)

var errTestPeerUnreachable = errors.New("peer is unreachable")

func newPeerRevivalSubscription(t *testing.T) (*overlaySubscription, *overlay.NodeV2, PeerID) {
	t.Helper()

	remotePub, remoteKey, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	node := newQUICRouteDiscoveryNode(t, &outboundRouteDHT{
		addresses: &adnladdr.List{Addresses: []adnladdr.Address{
			adnladdr.UDP{IP: net.IPv4(127, 0, 0, 1), Port: 24101},
		}},
		pub: remotePub,
	})
	spec, err := buildOverlaySpec(make([]byte, PeerIDSize), -1, topShard, "peer-revival")
	if err != nil {
		t.Fatal(err)
	}
	sub := testOverlaySubscription(&overlaySubscription{
		node:      node,
		log:       discardLogger(),
		spec:      spec,
		peers:     map[PeerID]*overlayPeer{},
		directory: map[PeerID]*directoryEntry{},
	})
	t.Cleanup(func() {
		sub.close()
		node.wg.Wait()
	})

	announced, err := newTestOverlayNode(spec.FullID, remoteKey)
	if err != nil {
		t.Fatal(err)
	}
	return sub, announced, peerIDForQUICOutboundTest(t, remotePub)
}

func addPeerRevivalPeer(sub *overlaySubscription, label string, alive bool, query func(context.Context) error) *overlayPeer {
	peer := testReadyQueryPeer(label)
	peer.route = newTestPeerRoute("")
	peer.announced = &overlay.NodeV2{Version: int32(time.Now().Unix())}
	peer.alive = alive
	peer.lastReceiveAt = time.Now().Add(-time.Minute)
	peer.queryTransport = fastSyncLivenessQueryTransport{
		query: func(ctx context.Context, _ uint64, _ tl.Serializable, _ tl.Serializable) error {
			return query(ctx)
		},
	}
	sub.peers[peer.id] = peer
	return peer
}

func TestRefreshTargetsIncludeDeadPeers(t *testing.T) {
	sub, _, _ := newPeerRevivalSubscription(t)
	answer := func(context.Context) error { return nil }
	alive := addPeerRevivalPeer(sub, "alive", true, answer)
	dead := addPeerRevivalPeer(sub, "dead", false, answer)

	deadDrawn := false
	for range 200 {
		targets := sub.refreshTargets()
		if len(targets) == 0 || targets[0] != alive {
			t.Fatalf("refresh targets = %v, want the alive peer first", targets)
		}
		if len(targets) == 1 {
			continue
		}
		if len(targets) != 2 || targets[1] != dead {
			t.Fatalf("refresh targets = %v, want the alive and the dead peer", targets)
		}
		deadDrawn = true
	}
	if !deadDrawn {
		t.Fatal("dead peer is never polled")
	}
}

func TestRefreshRevivesReturnedPeer(t *testing.T) {
	sub, _, _ := newPeerRevivalSubscription(t)
	addPeerRevivalPeer(sub, "alive", true, func(context.Context) error { return nil })

	reachable := false
	returned := addPeerRevivalPeer(sub, "returned", false, func(context.Context) error {
		if !reachable {
			return errTestPeerUnreachable
		}
		return nil
	})

	for range 200 {
		sub.refreshPeers(t.Context())
	}
	if stats := returned.statsSnapshot(); stats.alive || stats.unreliability <= peerStopUnreliability {
		t.Fatalf("unreachable peer: alive %v, unreliability %v", stats.alive, stats.unreliability)
	}

	reachable = true
	for range 200 {
		sub.refreshPeers(t.Context())
		if returned.statsSnapshot().alive {
			break
		}
	}
	if stats := returned.statsSnapshot(); !stats.alive || stats.unreliability != 0 {
		t.Fatalf("returned peer: alive %v, unreliability %v, want true and 0", stats.alive, stats.unreliability)
	}

	sub.reloadNeighbours()
	if !sub.hasNeighbourLocked(returned.id) {
		t.Fatal("returned peer did not become a neighbour")
	}
}

func TestInboundTrafficClearsDeadPeerFailures(t *testing.T) {
	peer := &overlayPeer{unreliability: peerStopUnreliability + 1}
	peer.noteReceive()
	if peer.shouldStopQuerying() {
		t.Fatal("peer that returned through inbound traffic kept the failures of its absence")
	}

	peer.unreliability = peerStopUnreliability + 1
	peer.noteReceive()
	if !peer.shouldStopQuerying() {
		t.Fatal("inbound traffic cleared the failures of an alive peer")
	}
}

func TestFailedAdmissionProbeFreesPeerForGossip(t *testing.T) {
	sub, announced, id := newPeerRevivalSubscription(t)
	sub.learnAdvertisedPeer(t.Context(), *announced)
	peer := sub.peerByID(id)
	if peer == nil || !peer.isPending() {
		t.Fatal("gossiped peer was not attached as pending")
	}
	waitForTestPeerWarmupIdle(t, peer)

	probes := 0
	peer.queryTransport = fastSyncLivenessQueryTransport{
		query: func(context.Context, uint64, tl.Serializable, tl.Serializable) error {
			probes++
			return errTestPeerUnreachable
		},
	}
	sub.pingPeer(t.Context(), peer)
	if probes != overlayAdmissionAttempts {
		t.Fatalf("admission probes = %d, want %d", probes, overlayAdmissionAttempts)
	}
	if sub.hasPeer(id) {
		t.Fatal("peer that failed its admission probes kept a live slot")
	}

	// Top-up must not dial the address that has just failed.
	sub.topUpLiveTier(t.Context())
	if sub.hasPeer(id) || sub.directorySize() != 0 {
		t.Fatal("top-up attached the failed peer again")
	}

	sub.learnAdvertisedPeer(t.Context(), *announced)
	if again := sub.peerByID(id); again == nil || again == peer || !again.isPending() {
		t.Fatal("next gossip did not attach the peer for a new probe")
	}
}

func TestAdmissionProbeFailureKeepsPeer(t *testing.T) {
	for _, name := range []string{"cancelled", "admitted meanwhile", "already admitted", "replaced"} {
		t.Run(name, func(t *testing.T) {
			sub, announced, id := newPeerRevivalSubscription(t)
			sub.learnAdvertisedPeer(t.Context(), *announced)
			peer := sub.peerByID(id)
			waitForTestPeerWarmupIdle(t, peer)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			admit := func() {
				peer.applyCapabilities(Capabilities{VersionMajor: minPeerProtoVersionMajor, VersionMinor: minPeerProtoVersionMinor})
				peer.noteReceive()
			}
			if name == "already admitted" {
				admit()
			}

			want := peer
			peer.queryTransport = fastSyncLivenessQueryTransport{
				query: func(context.Context, uint64, tl.Serializable, tl.Serializable) error {
					switch name {
					case "cancelled":
						cancel()
					case "admitted meanwhile":
						admit()
					case "replaced":
						if want == peer {
							sub.removePeerIfCurrent(peer)
							sub.learnAdvertisedPeer(t.Context(), *announced)
							want = sub.peerByID(id)
						}
					}
					return errTestPeerUnreachable
				},
			}
			sub.pingPeer(ctx, peer)

			if want == nil || sub.peerByID(id) != want || sub.directorySize() != 1 {
				t.Fatal("failed probe removed a peer it says nothing about")
			}
		})
	}
}

func TestFailedFastSyncProbeFreesRegisteredMember(t *testing.T) {
	membership, peers, remoteID := newFastSyncLearnedPeerRuntime(t)
	remoteKey := peerRuntimeTestKey(0xe2)
	node := newQUICRouteDiscoveryNode(t, &outboundRouteDHT{
		addresses: &adnladdr.List{Addresses: []adnladdr.Address{
			&adnladdr.QUIC{IP: net.IPv4(127, 0, 0, 1), Port: 24102},
		}},
		pub: remoteKey.Public().(ed25519.PublicKey),
	})
	runCtx, stop := context.WithCancel(context.Background())
	node.runCtx = runCtx

	overlayID := peerRuntimeTestOverlayID(0xe1)
	sub := testOverlaySubscription(&overlaySubscription{
		node:  node,
		spec:  overlaySpec{Kind: overlayKindFastSync, ShortID: overlayID[:], UseQUIC: true},
		log:   discardLogger(),
		peers: map[PeerID]*overlayPeer{},
		fastSync: &fastSyncOverlayRuntime{
			membership:     membership,
			peers:          peers,
			aliveRootIndex: make(map[PeerID]int),
		},
	})
	t.Cleanup(func() {
		stop()
		sub.close()
		node.wg.Wait()
	})

	failed := testReadyQueryPeer("registered-member")
	failed.id = remoteID
	failed.markPending()
	failed.route = newTestPeerRoute("")
	failed.queryTransport = fastSyncLivenessQueryTransport{
		query: func(context.Context, uint64, tl.Serializable, tl.Serializable) error {
			return errTestPeerUnreachable
		},
	}
	sub.peers[remoteID] = failed

	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	sub.warmupFastSyncPeer(cancelled, failed)
	if sub.peerByID(remoteID) != failed {
		t.Fatal("cancelled probe removed the member")
	}

	sub.warmupFastSyncPeer(t.Context(), failed)
	if sub.hasPeer(remoteID) {
		t.Fatal("member that failed its first probe stayed attached and pending")
	}

	gossiped := peerRuntimeTestNode(t, remoteKey, overlayID, 0, int32(time.Now().Unix()), overlay.EmptyMemberCertificate{})
	sub.learnFastSyncNodes([]overlay.NodeV2{gossiped}, time.Now())
	deadline := time.Now().Add(5 * time.Second)
	for !sub.hasPeer(remoteID) {
		if time.Now().After(deadline) {
			t.Fatal("next gossip did not connect the member again")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func answerTestCapabilities(_ context.Context, _ uint64, req, result tl.Serializable) error {
	if _, ok := req.(GetCapabilities); ok {
		*result.(*Capabilities) = Capabilities{VersionMajor: 3, VersionMinor: 4}
	}
	return nil
}

func TestFastSyncExchangeRevivesReturnedMember(t *testing.T) {
	membership, peers, remoteID := newFastSyncLearnedPeerRuntime(t)
	node := newTestNode(t)
	reachable := false
	member := testReadyQueryPeer("registered-member")
	member.id = remoteID
	member.route = newTestPeerRoute("")
	member.lastReceiveAt = time.Now().Add(-time.Minute)
	member.queryTransport = fastSyncLivenessQueryTransport{
		query: func(context.Context, uint64, tl.Serializable, tl.Serializable) error {
			if !reachable {
				return errTestPeerUnreachable
			}
			return nil
		},
	}
	sub := testOverlaySubscription(&overlaySubscription{
		node:  node,
		spec:  overlaySpec{Kind: overlayKindFastSync, UseQUIC: true},
		log:   discardLogger(),
		peers: map[PeerID]*overlayPeer{remoteID: member},
		fastSync: &fastSyncOverlayRuntime{
			membership:     membership,
			peers:          peers,
			aliveRootIndex: make(map[PeerID]int),
		},
	})
	t.Cleanup(func() {
		sub.close()
		node.wg.Wait()
	})

	for range 5 {
		sub.exchangeFastSyncRandomPeers(t.Context(), member)
	}
	if member.statsSnapshot().alive {
		t.Fatal("member that answers no exchange stayed alive")
	}

	reachable = true
	sub.exchangeFastSyncRandomPeers(t.Context(), member)
	if stats := member.statsSnapshot(); !stats.alive || stats.unreliability != 0 {
		t.Fatalf("returned member: alive %v, unreliability %v, want true and 0", stats.alive, stats.unreliability)
	}
}

func TestGossipProbesPeerAttachedDuringPause(t *testing.T) {
	sub, announced, id := newPeerRevivalSubscription(t)
	runCtx, stop := context.WithCancel(context.Background())
	t.Cleanup(stop)
	sub.node.runCtx = runCtx
	// Admission over QUIC needs a real connection, which this test has not.
	sub.spec.UseQUIC = false

	peer := testReadyQueryPeer("attached-during-pause")
	peer.id = id
	peer.route = newTestPeerRoute("")
	peer.markPending()
	peer.queryTransport = fastSyncLivenessQueryTransport{query: answerTestCapabilities}
	sub.peers[id] = peer

	sub.learnAdvertisedPeer(t.Context(), *announced)
	waitForTestAliveKnownPeerCount(t, sub, 1)
}

func TestPublicOverlayResumeProbesPendingPeers(t *testing.T) {
	n, err := New(privateNetworkTestOptions(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		n.EnterOffline("test complete")
		waitForNodeStop(t, n)
	})

	spec, err := buildOverlaySpec(make([]byte, PeerIDSize), -1, topShard, "resume-pending")
	if err != nil {
		t.Fatal(err)
	}
	// Admission over QUIC needs a real connection, which this test has not.
	spec.UseQUIC = false
	peer := testReadyQueryPeer("attached-during-pause")
	peer.route = newTestPeerRoute("")
	peer.announced = &overlay.NodeV2{Version: int32(time.Now().Unix())}
	peer.markPending()
	peer.queryTransport = fastSyncLivenessQueryTransport{query: answerTestCapabilities}
	sub := testOverlaySubscription(&overlaySubscription{
		node:      n,
		log:       discardLogger(),
		spec:      spec,
		peers:     map[PeerID]*overlayPeer{peer.id: peer},
		directory: map[PeerID]*directoryEntry{},
	})
	ensureTestBroadcastReceiver(t, sub)
	n.subscriptions[overlaySpecKey(spec)] = sub
	n.publicPaused.Store(true)
	n.isolatedRegistry = &ProtectedOverlayRegistry{}

	n.refreshPublicOverlayMode(time.Now())
	waitForTestAliveKnownPeerCount(t, sub, 1)
}
