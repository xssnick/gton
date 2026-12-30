package p2p

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/xssnick/gton/service/p2p/internal/fastsync"
	"github.com/xssnick/tonutils-go/adnl"
	"github.com/xssnick/tonutils-go/adnl/address"
	"github.com/xssnick/tonutils-go/adnl/overlay"
	adnlquic "github.com/xssnick/tonutils-go/adnl/quic"
)

func TestProtectedRegistryReconcilesRolesAndValidatorsInPlace(t *testing.T) {
	n := newTestNode(t)
	n.zeroStateFileHash = make([]byte, PeerIDSize)
	n.validatorOrCollator = true
	n.gateway.SetAddressList([]address.Address{address.UDP{IP: net.IPv4(192, 0, 2, 1), Port: 10000}})
	local := n.gateway.GetAddressList()
	addresses := map[PeerID]RegistryNode{n.localID: {Addresses: &local}}
	now := time.Now().Truncate(time.Second)
	client := testPeerID("registry client")
	root := fastSyncOverlayTestValidator(0x31, testPeerID("registry validator"))
	state := FastSyncState{
		Roster:              NewFastSyncValidatorRoster(nil, []FastSyncValidator{root}, nil),
		MasterchainUnixTime: uint32(now.Unix()),
		PublicWarmupPeriod:  10 * time.Minute,
		Registry:            &ProtectedOverlayRegistry{Authorized: map[PeerID]struct{}{n.localID: {}, client: {}}, Addresses: addresses},
	}
	if err := n.SetFastSyncOverlays(state); err != nil {
		t.Fatal(err)
	}
	shard := FastSyncShard{Workchain: -1, Shard: topShard}
	sub := n.fastSyncSubscriptions[shard]
	if sub == nil || sub.fastSync.spec.localValidator {
		t.Fatal("registry client did not join as a client")
	}
	if !sub.fastSync.contains(client) {
		t.Fatal("registry peer was not admitted")
	}
	if sub.fastSync.current().authorizes(client, 1) {
		t.Fatal("registry role authorized originating validator broadcasts")
	}
	announcement, err := sub.fastSync.peers.LocalNode(now)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := announcement.Certificate.(overlay.EmptyMemberCertificate); !ok {
		t.Fatal("registry node advertised a certificate")
	}
	if got := time.Unix(0, n.publicDisabledUntil.Load()); !got.Equal(now.Add(12*time.Hour-10*time.Minute)) || !n.publicPaused.Load() {
		t.Fatalf("public protected authority deadline = %v; paused=%v", got, n.publicPaused.Load())
	}
	other := fastSyncOverlayTestValidator(0x32, testPeerID("next validator"))
	state.Roster = NewFastSyncValidatorRoster(nil, []FastSyncValidator{other}, nil)
	state.Registry = &ProtectedOverlayRegistry{Authorized: map[PeerID]struct{}{n.localID: {}}, Addresses: addresses}
	if err := n.SetFastSyncOverlays(state); err != nil {
		t.Fatal(err)
	}
	if n.fastSyncSubscriptions[shard] != sub {
		t.Fatal("unchanged local sender role recreated protected overlay")
	}
	if sub.fastSync.contains(client) || sub.fastSync.permanent(root.ADNLID) {
		t.Fatal("revoked role or old validator retained membership")
	}
	if err := sub.serveInboundQuery(inboundQuery{source: client}, overlay.Ping{}); !errors.Is(err, errDetachedUnknownOverlay) {
		t.Fatalf("revoked attached peer query returned %v", err)
	}
	if disposition := sub.handleReceivedBroadcast(overlay.Ping{}, overlay.BroadcastInfo{ImmediatePeerID: client[:], Delivery: overlay.BroadcastDeliverySimple}); disposition != overlay.BroadcastDispositionRetry {
		t.Fatalf("broadcast from revoked peer returned %v", disposition)
	}
	if !sub.fastSync.permanent(other.ADNLID) || !sub.fastSync.current().authorizes(other.ADNLID, 1) {
		t.Fatal("next validator did not receive permanent membership and broadcast rights")
	}
	n.refreshPublicOverlayMode(now.Add(12*time.Hour - 10*time.Minute))
	if n.publicPaused.Load() {
		t.Fatal("public overlays did not enter the warmup window")
	}
	state.Registry = nil
	if err := n.SetFastSyncOverlays(state); err != nil {
		t.Fatal(err)
	}
	if n.fastSyncSubscriptions[shard] != nil || n.publicPaused.Load() {
		t.Fatal("local registry revocation retained protected authority")
	}
}

func TestProtectedIsolationRequiresMatchingLocalTransports(t *testing.T) {
	opts := privateNetworkTestOptions(t)
	opts.ValidatorOrCollator = true
	n, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.EnterOffline("test complete"); waitForNodeStop(t, n) })
	n.zeroStateFileHash = make([]byte, PeerIDSize)
	private := n.privateNetwork
	n.collatorADNLID = private.localID
	n.dhtGateway = adnl.NewGateway(n.privKey)
	n.gateway.SetAddressList([]address.Address{address.UDP{IP: net.IPv4(192, 0, 2, 1), Port: 10000}})
	private.gateway.SetAddressList([]address.Address{address.UDP{IP: net.IPv4(192, 0, 2, 2), Port: 11000}})
	local := n.gateway.GetAddressList()
	state := FastSyncState{MasterchainUnixTime: uint32(time.Now().Unix())}

	check := func(paused bool, port int32) {
		t.Helper()
		addresses := map[PeerID]RegistryNode{n.localID: {Addresses: &local}}
		if port != 0 {
			addresses[private.localID] = RegistryNode{Addresses: &address.List{Addresses: []address.Address{
				address.UDP{IP: net.IPv4(192, 0, 2, 2), Port: 11000},
				address.QUIC{IP: net.IPv4(192, 0, 2, 2), Port: port},
			}}}
		}
		state.Registry = &ProtectedOverlayRegistry{Authorized: map[PeerID]struct{}{n.localID: {}}, Addresses: addresses}
		if err := n.SetFastSyncOverlays(state); err != nil {
			t.Fatal(err)
		}
		if n.publicPaused.Load() != paused || n.gateway.NetworkEnabled() == paused ||
			private.gateway.NetworkEnabled() == paused || n.dhtGateway.NetworkEnabled() == paused {
			t.Fatalf("port %d: paused=%v, primary=%v private=%v dht=%v, want isolation=%v",
				port, n.publicPaused.Load(), n.gateway.NetworkEnabled(), private.gateway.NetworkEnabled(), n.dhtGateway.NetworkEnabled(), paused)
		}
	}

	check(false, 0)
	check(false, 12001)
	check(true, 12000)
	for _, node := range []*Node{n, private} {
		if _, _, err := node.resolvePeerAddressesFresh(t.Context(), testPeerID("unknown"), 0); !errors.Is(err, adnl.ErrNetworkDisabled) {
			t.Fatalf("unexpected lookup result while isolated: %v", err)
		}
		if got, _, err := node.resolvePeerAddressesFresh(t.Context(), n.localID, 0); err != nil || got != &local {
			t.Fatalf("registry lookup failed: %v", err)
		}
	}
	remote := startLocalSendTestGateway(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	defer n.quicGateway.Close()
	defer private.quicGateway.Close()
	for _, node := range []*Node{n, private} {
		if _, err := node.quicGateway.DialDefault(ctx, remote.gateway.PublicKey(), remote.addr); !errors.Is(err, adnlquic.ErrIPNotAllowed) {
			t.Fatalf("unexpected dial result for unregistered IP: %v", err)
		}
	}

	// Change only the allowed IPs. No role, isolation or timer change is needed.
	next := &ProtectedOverlayRegistry{Authorized: state.Registry.Authorized, Addresses: map[PeerID]RegistryNode{
		n.localID:       state.Registry.Addresses[n.localID],
		private.localID: state.Registry.Addresses[private.localID],
		remote.id:       {PublicKey: remote.gateway.PublicKey(), Addresses: remote.addressList(t)},
	}}
	state.Registry = next
	if err := n.SetFastSyncOverlays(state); err != nil {
		t.Fatal(err)
	}
	var paths []*adnlquic.Peer
	for _, node := range []*Node{n, private} {
		peer, err := node.quicGateway.DialDefault(ctx, remote.gateway.PublicKey(), remote.addr)
		if err != nil {
			t.Fatalf("registered IP was not admitted: %v", err)
		}
		paths = append(paths, peer)
	}
	check(true, 12000)
	for _, peer := range paths {
		if err := peer.SendOutboundMessage(ctx, []byte("revoked")); err == nil {
			t.Fatal("revoked QUIC path remained usable")
		}
	}
	check(false, 12001)
	check(true, 12000)
	state.Registry = nil
	if err := n.SetFastSyncOverlays(state); err != nil {
		t.Fatal(err)
	}
	if n.publicPaused.Load() || !n.gateway.NetworkEnabled() || !private.gateway.NetworkEnabled() || !n.dhtGateway.NetworkEnabled() {
		t.Fatal("registry removal left transports isolated")
	}
}

func TestProtectedIsolationExemptsPublicNodes(t *testing.T) {
	n := newTestNode(t)
	n.zeroStateFileHash = make([]byte, PeerIDSize)
	n.gateway.SetAddressList([]address.Address{address.UDP{IP: net.IPv4(192, 0, 2, 1), Port: 10000}})
	local := n.gateway.GetAddressList()
	validator := fastSyncOverlayTestValidator(0x71, n.localID)
	validator.AuthorityUntil = uint32(time.Now().Add(time.Hour).Unix())
	state := FastSyncState{
		Registry: &ProtectedOverlayRegistry{Addresses: map[PeerID]RegistryNode{n.localID: {Addresses: &local}}},
		Roster:   NewFastSyncValidatorRoster(nil, []FastSyncValidator{validator}, nil),
	}
	for _, rebroadcast := range []bool{false, true} {
		n.validatorOrCollator = rebroadcast
		n.publicRebroadcast = rebroadcast
		if err := n.SetFastSyncOverlays(state); err != nil {
			t.Fatal(err)
		}
		if n.publicPaused.Load() || !n.gateway.NetworkEnabled() {
			t.Fatalf("public node isolated: rebroadcast=%v", rebroadcast)
		}
	}
	n.publicRebroadcast = false
	if err := n.SetFastSyncOverlays(state); err != nil {
		t.Fatal(err)
	}
	if !n.publicPaused.Load() || n.gateway.NetworkEnabled() {
		t.Fatal("active validator with matching registry address stayed public")
	}
}

func TestProtectedIsolationRegistryIPs(t *testing.T) {
	registry := &ProtectedOverlayRegistry{Addresses: map[PeerID]RegistryNode{
		testPeerID("no overlay role"): {Addresses: &address.List{Addresses: []address.Address{
			address.UDP{IP: net.IPv4(192, 0, 2, 1), Port: 1234},
			&address.QUIC{IP: net.IPv4(192, 0, 2, 2), Port: 2345},
			address.UDP{IP: net.IPv4(192, 0, 2, 3), Port: 0},
			address.QUIC{IP: net.IPv4zero, Port: 1234},
			address.UDP6{IP: net.IPv6loopback, Port: 1234},
		}}},
	}}
	ips := registry.allowedIPs()
	_, udp := ips[[4]byte{192, 0, 2, 1}]
	_, quic := ips[[4]byte{192, 0, 2, 2}]
	if !udp || !quic || len(ips) != 2 {
		t.Fatalf("unexpected registry IPs: %v", ips)
	}
}

func TestOverlayQUICPeerMTUAndTrustAreIndependent(t *testing.T) {
	n := newTestNode(t)
	n.zeroStateFileHash = make([]byte, PeerIDSize)
	key := [32]byte{1}
	peer := fastsync.ValidatorID[PeerID](key)
	if mtu := n.peerQUICMTU(key); mtu != 2048 {
		t.Fatalf("ordinary peer MTU = %d", mtu)
	}
	if class := n.quicReceiveClass(key); class != adnlquic.ReceiveOrdinary {
		t.Fatal("ordinary peer got trusted budget")
	}
	state := FastSyncState{
		Roster:   NewFastSyncValidatorRoster(nil, []FastSyncValidator{fastSyncOverlayTestValidator(0x39, peer)}, nil),
		Registry: &ProtectedOverlayRegistry{Authorized: map[PeerID]struct{}{n.localID: {}}},
	}
	if err := n.SetFastSyncOverlays(state); err != nil {
		t.Fatal(err)
	}
	if mtu := n.peerQUICMTU(key); mtu != maxOverlayPayloadSize+1024 {
		t.Fatalf("validator MTU = %d", mtu)
	}
	if class := n.quicReceiveClass(key); class != adnlquic.ReceiveReserved {
		t.Fatal("permanent member lacks reserved budget")
	}

	state.Roster = FastSyncValidatorRoster{}
	state.Registry = &ProtectedOverlayRegistry{Authorized: map[PeerID]struct{}{n.localID: {}, peer: {}}}
	if err := n.SetFastSyncOverlays(state); err != nil {
		t.Fatal(err)
	}
	if n.peerQUICMTU(key) != 2048 || n.quicReceiveClass(key) != adnlquic.ReceiveOrdinary {
		t.Fatal("registry access incorrectly granted transport trust")
	}
}

func TestProtectedRegistryPrimaryIdentityWithDedicatedValidatorNetwork(t *testing.T) {
	n, err := New(privateNetworkTestOptions(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.EnterOffline("test complete"); waitForNodeStop(t, n) })
	n.zeroStateFileHash = make([]byte, PeerIDSize)
	state := FastSyncState{Registry: &ProtectedOverlayRegistry{Authorized: map[PeerID]struct{}{n.localID: {}}}}
	if err := n.SetFastSyncOverlays(state); err != nil {
		t.Fatal(err)
	}
	sub, err := n.fastSyncSubscriptionForBlock(testStoredMasterBlockID(42))
	if err != nil || sub == nil || sub.node != n || sub.fastSync.spec.localValidator {
		t.Fatalf("primary registry identity was not selected: sub=%p error=%v", sub, err)
	}
	if len(n.privateNetwork.fastSyncSubscriptions) != 0 {
		t.Fatal("a registry role for the primary identity authorized the dedicated validator key")
	}
}

func TestProtectedPlumtreeUsesLocalCollatorIdentity(t *testing.T) {
	n, err := New(privateNetworkTestOptions(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.EnterOffline("test complete"); waitForNodeStop(t, n) })
	n.zeroStateFileHash = make([]byte, PeerIDSize)
	n.collatorADNLID = n.privateNetwork.localID
	state := FastSyncState{
		Registry: &ProtectedOverlayRegistry{Authorized: map[PeerID]struct{}{
			n.localID: {}, n.collatorADNLID: {},
		}},
	}
	if err = n.SetFastSyncOverlays(state); err != nil {
		t.Fatal(err)
	}
	for _, network := range []*Node{n, n.privateNetwork} {
		sub := network.fastSyncSubscriptions[FastSyncShard{Workchain: -1, Shard: topShard}]
		if sub == nil || sub.fastSync.spec.localValidator {
			t.Fatal("expected a protected overlay for each non-validator identity")
		}
		node, err := sub.fastSync.peers.LocalNode(time.Now())
		if err != nil {
			t.Fatal(err)
		}
		collator := network.localID == n.collatorADNLID
		if (node.Flags&overlayMemberDoNotReceivePlumtreeBroadcasts != 0) != collator ||
			sub.fastSync.declinesPlumtreeBroadcasts() != collator {
			t.Fatalf("collator=%t: announced flags=%d, declines=%t", collator, node.Flags, sub.fastSync.declinesPlumtreeBroadcasts())
		}
	}
}

func TestPausedPublicOverlayDropsItsEagerMTU(t *testing.T) {
	key := [32]byte{2}
	id := fastsync.ValidatorID[PeerID](key)
	n := &Node{}
	engine := &plumtreeEngine{}
	engine.eagerMembership.Store(id, struct{}{})
	n.subscriptions = map[string]*overlaySubscription{"public": {
		node: n, spec: overlaySpec{Kind: overlayKindPublicShard}, plumtree: &plumtreeRuntime{engine: engine},
	}}
	if mtu := n.peerQUICMTU(key); mtu != adnlquic.MaxPlumtreePayloadSize || n.quicReceiveClass(key) != adnlquic.ReceiveOrdinary {
		t.Fatalf("active eager peer MTU = %d, class = %v", mtu, n.quicReceiveClass(key))
	}
	n.publicPaused.Store(true)
	if mtu := n.peerQUICMTU(key); mtu != 2048 {
		t.Fatalf("paused public overlay retained eager MTU = %d", mtu)
	}
}
