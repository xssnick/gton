package p2p

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"testing"
	"time"

	"github.com/xssnick/gton/service/archive"
	"github.com/xssnick/tonutils-go/adnl/keys"
	"github.com/xssnick/tonutils-go/adnl/overlay"
	"github.com/xssnick/tonutils-go/tl"
)

// TestCapabilitiesAdvertiseProtocol35 pins the version every full-node overlay
// answers to tonNode.getCapabilities: the reference FullNode::PROTO_VERSION
// 3.5 with no flags.
func TestCapabilitiesAdvertiseProtocol35(t *testing.T) {
	node := newTestNode(t)
	node.zeroStateFileHash = make([]byte, PeerIDSize)

	subs := make(map[string]*overlaySubscription)
	for name, workchain := range map[string]int32{
		"public masterchain": -1,
		"public shardchain":  0,
	} {
		spec, err := buildOverlaySpec(node.zeroStateFileHash, workchain, topShard, name)
		if err != nil {
			t.Fatalf("build %s overlay spec: %v", name, err)
		}
		subs[name] = testOverlaySubscription(&overlaySubscription{
			node: node,
			spec: spec,
			log:  discardLogger(),
		})
	}

	roster := NewFastSyncValidatorRoster(nil, []FastSyncValidator{
		fastSyncOverlayTestValidator(0x11, node.localID),
		fastSyncOverlayTestValidator(0x22, testPeerID("capabilities-protected-remote")),
	}, nil)
	if err := node.SetFastSyncOverlays(FastSyncState{
		Roster: roster,
		Shards: []FastSyncShard{{Workchain: 0, Shard: topShard}},
	}); err != nil {
		t.Fatalf("set protected overlays: %v", err)
	}
	subs["protected masterchain"] = node.fastSyncSubscriptions[FastSyncShard{Workchain: -1, Shard: topShard}]
	subs["protected shardchain"] = node.fastSyncSubscriptions[FastSyncShard{Workchain: 0, Shard: topShard}]

	want := Capabilities{VersionMajor: 3, VersionMinor: 5}
	for name, sub := range subs {
		if sub == nil {
			t.Fatalf("%s overlay is missing", name)
		}
		response, err := sub.dispatchPeerQuery(t.Context(), GetCapabilities{})
		if err != nil {
			t.Fatalf("%s getCapabilities: %v", name, err)
		}
		if response != want {
			t.Fatalf("%s capabilities = %+v, want %+v", name, response, want)
		}
	}
}

// TestPeerAdmissionFloorIsProtocol34 drives every place that admits a probed
// peer by its tonNode.capabilities answer. The reference
// OverlayImpl::process_pending_peer drops a pending peer below 3.4, so a 3.3
// peer must be refused and a 3.4 peer admitted at each of them.
func TestPeerAdmissionFloorIsProtocol34(t *testing.T) {
	versions := []struct {
		major    int32
		minor    int32
		admitted bool
	}{
		{major: 2, minor: 9},
		{major: 3, minor: 0},
		{major: 3, minor: 3},
		{major: 3, minor: 4, admitted: true},
		{major: 3, minor: 5, admitted: true},
		{major: 4, minor: 0, admitted: true},
	}
	sites := []struct {
		name  string
		admit func(*testing.T, Capabilities) bool
	}{
		{name: "probe success promotes a pending peer", admit: admitPendingPeerByProbeSuccess},
		{name: "inbound traffic promotes a pending peer", admit: admitPendingPeerByInboundTraffic},
		{name: "public overlay ping", admit: admitPeerByPublicPing},
		{name: "protected overlay learned peer", admit: admitLearnedPeerByProtectedProbe},
		{name: "directory gossip", admit: admitPeerByDirectoryGossip},
		{name: "archive scout", admit: admitPeerByArchiveScout},
	}

	for _, site := range sites {
		for _, version := range versions {
			t.Run(fmt.Sprintf("%s/%d.%d", site.name, version.major, version.minor), func(t *testing.T) {
				capabilities := Capabilities{VersionMajor: version.major, VersionMinor: version.minor}
				if got := site.admit(t, capabilities); got != version.admitted {
					t.Fatalf("peer answering %d.%d admitted = %v, want %v", version.major, version.minor, got, version.admitted)
				}
			})
		}
	}
}

// The reference pings protected-overlay validators without a version floor
// (FullNodeProtectedOverlay::ping_peer): only peers that pass
// process_pending_peer are gated, and roster validators never do.
func TestProtectedOverlayValidatorIsNotVersionGated(t *testing.T) {
	validatorID := testPeerID("floor-protected-validator")
	_, peers, _ := peerRuntimeTestRootRuntime(t, peerRuntimeTestOverlayID(0xe3), time.Now())
	runtime := &fastSyncOverlayRuntime{
		spec: fastSyncOverlaySpec{
			roster: NewFastSyncValidatorRoster(nil, []FastSyncValidator{
				fastSyncOverlayTestValidator(0x61, validatorID),
			}, nil),
		},
		peers:          peers,
		aliveRootIndex: make(map[PeerID]int),
	}

	peer := testReadyQueryPeer("floor-protected-validator")
	peer.fixedMember = true
	peer.queryTransport = capabilitiesTestTransport(Capabilities{VersionMajor: 3, VersionMinor: 3}, nil)
	sub := testOverlaySubscription(&overlaySubscription{
		spec:     overlaySpec{Kind: overlayKindFastSync, UseQUIC: true},
		log:      discardLogger(),
		peers:    map[PeerID]*overlayPeer{validatorID: peer},
		fastSync: runtime,
	})

	if !sub.probeFastSyncPeerCapabilities(t.Context(), peer) {
		t.Fatal("validator answering 3.3 failed the protected overlay probe")
	}
	if sub.peerByID(validatorID) != peer || !runtime.validatorAlive(validatorID) {
		t.Fatal("validator answering 3.3 was dropped from the protected overlay")
	}
	if stats := peer.statsSnapshot(); stats.versionMajor != 3 || stats.versionMinor != 3 {
		t.Fatalf("validator version = %d.%d, want 3.3", stats.versionMajor, stats.versionMinor)
	}
}

// The reference FullNodeShardImpl::choose_neighbour adds 2 to the unreliability
// of a neighbour below its own PROTO_VERSION_MINOR. Advertising 3.5 therefore
// moves 3.4 peers behind current ones: with a 9-point unreliability gap the
// extra 2 crosses the fail threshold and the 3.4 peer is never drawn, while a
// 3.5 peer with the same gap still is (weight 2 against 1024 per draw).
func TestNeighbourBelowAdvertisedVersionIsPenalized(t *testing.T) {
	sub := &overlaySubscription{spec: overlaySpec{
		ProtoVersionMajor: shardchainProtoVersionMajor,
		ProtoVersionMinor: shardchainProtoVersionMinor,
	}}
	draws := func(lagging peerStats) int {
		current := &overlayPeer{versionMajor: 3, versionMinor: 5}
		other := &overlayPeer{versionMajor: lagging.versionMajor, versionMinor: lagging.versionMinor, unreliability: lagging.unreliability}
		peers := []*overlayPeer{current, other}
		chosen := 0
		for range 10000 {
			if sub.orderPreferredPeers(peers, 0, 0)[0] == other {
				chosen++
			}
		}
		return chosen
	}

	if got := draws(peerStats{versionMajor: 3, versionMinor: 4, unreliability: 9}); got != 0 {
		t.Fatalf("3.4 neighbour past the fail threshold was drawn %d times", got)
	}
	if got := draws(peerStats{versionMajor: 3, versionMinor: 5, unreliability: 9}); got == 0 {
		t.Fatal("3.5 neighbour with the same unreliability was never drawn")
	}
}

// capabilitiesTestTransport answers tonNode.getCapabilities and hands every
// other typed query to other.
func capabilitiesTestTransport(
	capabilities Capabilities,
	other func(req tl.Serializable, result tl.Serializable) error,
) peerQueryTransport {
	return fastSyncLivenessQueryTransport{
		query: func(_ context.Context, _ uint64, req tl.Serializable, result tl.Serializable) error {
			if _, ok := req.(GetCapabilities); ok {
				*result.(*Capabilities) = capabilities
				return nil
			}
			if other == nil {
				return fmt.Errorf("unexpected query %T", req)
			}
			return other(req, result)
		},
	}
}

func admitPendingPeerByProbeSuccess(t *testing.T, capabilities Capabilities) bool {
	t.Helper()

	peer := &overlayPeer{pending: true}
	peer.applyCapabilities(capabilities)
	promoted := peer.querySuccess(time.Millisecond)
	if promoted == peer.isPending() {
		t.Fatalf("promoted = %v but pending = %v", promoted, peer.isPending())
	}
	return promoted
}

func admitPendingPeerByInboundTraffic(t *testing.T, capabilities Capabilities) bool {
	t.Helper()

	peer := &overlayPeer{pending: true}
	peer.applyCapabilities(capabilities)
	promoted := peer.noteReceive()
	if promoted == peer.isPending() {
		t.Fatalf("promoted = %v but pending = %v", promoted, peer.isPending())
	}
	return promoted
}

func admitPeerByPublicPing(t *testing.T, capabilities Capabilities) bool {
	t.Helper()

	peer := &overlayPeer{
		id:        testPeerID("floor-public-ping"),
		addr:      "floor-public-ping",
		announced: &overlay.NodeV2{Version: int32(time.Now().Unix())},
		pending:   true,
		release:   func() {},
	}
	peer.queryTransport = capabilitiesTestTransport(capabilities, nil)
	sub := testOverlaySubscription(&overlaySubscription{
		log:       discardLogger(),
		spec:      overlaySpec{Kind: overlayKindPublicShard, QueryCapabilities: true},
		peers:     map[PeerID]*overlayPeer{peer.id: peer},
		directory: map[PeerID]*directoryEntry{},
	})
	sub.mx.Lock()
	sub.rememberDirectoryPeerLocked(peer.id, testDirectoryPub(t), "10.4.0.1:30303", "", nil, time.Now(), directoryProven)
	sub.mx.Unlock()

	sub.pingPeer(t.Context(), peer)

	attached := sub.peerByID(peer.id) == peer
	sub.mx.Lock()
	compatible := sub.directory[peer.id].quicCompatible
	sub.mx.Unlock()
	if attached == peer.isPending() || attached != compatible {
		t.Fatalf("attached = %v, pending = %v, directory compatible = %v", attached, peer.isPending(), compatible)
	}
	return attached
}

func admitLearnedPeerByProtectedProbe(t *testing.T, capabilities Capabilities) bool {
	t.Helper()

	membership, peers, remoteID := newFastSyncLearnedPeerRuntime(t)
	peer := testReadyQueryPeer("floor-protected-learned")
	peer.id = remoteID
	peer.queryTransport = capabilitiesTestTransport(capabilities, nil)
	sub := testOverlaySubscription(&overlaySubscription{
		spec:  overlaySpec{Kind: overlayKindFastSync, UseQUIC: true},
		log:   discardLogger(),
		peers: map[PeerID]*overlayPeer{remoteID: peer},
		fastSync: &fastSyncOverlayRuntime{
			membership:     membership,
			peers:          peers,
			aliveRootIndex: make(map[PeerID]int),
		},
	})

	admitted := sub.probeFastSyncPeerCapabilities(t.Context(), peer)

	attached := sub.peerByID(remoteID) == peer
	alive := peers.Counts().AliveNonPermanent == 1
	if admitted != attached || admitted != alive {
		t.Fatalf("probe = %v, attached = %v, alive = %v", admitted, attached, alive)
	}
	return admitted
}

func admitPeerByDirectoryGossip(t *testing.T, capabilities Capabilities) bool {
	t.Helper()

	answer, err := tl.Serialize(capabilities, true)
	if err != nil {
		t.Fatalf("serialize capabilities: %v", err)
	}
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate peer key: %v", err)
	}
	rawID, err := tl.Hash(keys.PublicKeyED25519{Key: pub})
	if err != nil {
		t.Fatalf("hash peer key: %v", err)
	}
	peerID, err := NewPeerID(rawID)
	if err != nil {
		t.Fatalf("parse peer id: %v", err)
	}
	_, localKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate local key: %v", err)
	}

	// The ephemeral transport is the pooled one. Its RLDP side answers every
	// query with the capabilities, so the getRandomPeers exchange that follows
	// an admission is observable as a second query.
	base := newTestOverlayADNL()
	rldpClient := &testArchiveRLDP{adnl: base, asyncResult: answer}
	pooled := &pooledPeer{
		id:              peerID,
		addr:            "10.5.0.1:30303",
		route:           newTestPeerRoute(""),
		pub:             pub,
		adnl:            overlay.CreateExtendedADNL(base),
		rldp:            overlay.CreateExtendedRLDP(rldpClient),
		adnlOverlayRefs: map[*overlay.ADNLOverlayWrapper]int{},
		rldpOverlayRefs: map[*overlay.RLDPOverlayWrapper]int{},
	}
	t.Cleanup(pooled.close)

	sub := testOverlaySubscription(&overlaySubscription{
		node: &Node{
			log:     discardLogger(),
			privKey: localKey,
			pool:    &peerPool{peers: map[PeerID]*pooledPeer{peerID: pooled}},
			peerUse: map[PeerID]peerUse{},
		},
		log:       discardLogger(),
		spec:      overlaySpec{Kind: overlayKindPublicShard, FullID: make([]byte, 32), RandomPeers: true},
		peers:     map[PeerID]*overlayPeer{},
		directory: map[PeerID]*directoryEntry{},
	})
	announced, err := newTestOverlayNode(sub.spec.FullID, priv)
	if err != nil {
		t.Fatalf("build overlay node: %v", err)
	}
	sub.mx.Lock()
	sub.rememberDirectoryPeerLocked(peerID, pub, pooled.addr, "", announced, time.Now(), directoryProven)
	entry := sub.directory[peerID].clone()
	sub.mx.Unlock()

	sub.exchangeRandomPeersEphemeral(t.Context(), entry)

	sub.mx.Lock()
	compatible := sub.directory[peerID].quicCompatible
	sub.mx.Unlock()
	queries := len(rldpClient.snapshot().asyncQueries)
	if (queries == 2) != compatible || queries < 1 {
		t.Fatalf("directory compatible = %v after %d queries", compatible, queries)
	}
	return compatible
}

func admitPeerByArchiveScout(t *testing.T, capabilities Capabilities) bool {
	t.Helper()

	sub := testOverlaySubscription(&overlaySubscription{
		log:  discardLogger(),
		node: newTestNode(t),
		spec: overlaySpec{
			Kind:              overlayKindPublicShard,
			FullID:            []byte{1},
			ShortID:           []byte{1},
			RandomPeers:       true,
			QueryCapabilities: true,
		},
		peers: map[PeerID]*overlayPeer{},
	})
	pool := testArchivePool(t, sub)
	beginTestArchiveRequest(t, pool, archive.ShardID{Workchain: -1, Shard: topShard}, 1)

	peer := testArchiveCandidate("floor-archive-scout")
	defer closeArchiveOnlyPeer(peer)
	probed := 0
	peer.queryTransport = capabilitiesTestTransport(capabilities, func(req tl.Serializable, result tl.Serializable) error {
		switch req.(type) {
		case overlay.GetRandomPeers:
			*result.(*overlay.NodesList) = overlay.NodesList{}
			return nil
		case GetArchiveInfo:
			probed++
			*result.(*tl.Serializable) = ArchiveNotFound{}
			return nil
		default:
			return fmt.Errorf("unexpected archive scout query %T", req)
		}
	})

	// The peer has no archive, so it never enters the roster. Passing the
	// floor is what lets the scout record its version and probe it at all.
	if pool.scoutConnectedTransientArchivePeer(peer, pool.probeSnapshots(4), false) {
		t.Fatal("peer without the requested archive entered the archive roster")
	}

	stats := peer.statsSnapshot()
	recorded := stats.versionMajor == capabilities.VersionMajor && stats.versionMinor == capabilities.VersionMinor
	blocked := pool.scout.retry.peerBlocked(peer.id, time.Now())
	if recorded != (probed == 1) || recorded == blocked {
		t.Fatalf("version recorded = %v, archive probes = %d, scout blocked = %v", recorded, probed, blocked)
	}
	return recorded
}
