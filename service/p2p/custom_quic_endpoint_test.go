package p2p

import (
	"context"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/xssnick/tonutils-go/adnl/address"
)

// newCustomEndpointFixture is a node whose custom overlay has one member that
// neither the registry nor the DHT knows. isolate leaves the public network the
// way a validator with protected-overlay access does.
type customEndpointFixture struct {
	node   *Node
	sub    *overlaySubscription
	member *localSendTestGateway
	dht    *blockingOutboundRouteDHT
}

func newCustomEndpointFixture(t *testing.T) *customEndpointFixture {
	t.Helper()

	member := startLocalSendTestGateway(t)
	node := newTestNode(t)
	dht := &blockingOutboundRouteDHT{started: make(chan struct{}), release: make(chan struct{})}
	node.dht = dht
	node.zeroStateFileHash = make([]byte, PeerIDSize)
	node.validatorOrCollator = true
	if err := node.gateway.StartClient(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.gateway.Close() })
	startQUICOutboundTestGateway(t, node.quicGateway)
	runCtx, cancelRun := context.WithCancel(context.Background())
	node.runCtx = runCtx
	t.Cleanup(func() {
		cancelRun()
		node.wg.Wait()
	})

	node.customQUICEndpoints = map[PeerID]netip.AddrPort{member.id: netip.MustParseAddrPort(member.addr)}
	overlayID := testPeerID("custom-endpoint:" + t.Name())
	sub := testOverlaySubscription(&overlaySubscription{
		node: node,
		spec: overlaySpec{
			Name:         "custom.endpoint",
			Kind:         overlayKindCustomFixed,
			ShortID:      overlayID[:],
			FixedNodes:   []PeerID{node.localID, member.id},
			FixedNodeIDs: map[PeerID]struct{}{node.localID: {}, member.id: {}},
			UseQUIC:      true,
		},
		peers: map[PeerID]*overlayPeer{},
		log:   discardLogger(),
	})
	t.Cleanup(sub.broadcastReceiver.Close)

	return &customEndpointFixture{node: node, sub: sub, member: member, dht: dht}
}

func (fx *customEndpointFixture) isolate(t *testing.T) {
	t.Helper()

	fx.node.gateway.SetAddressList([]address.Address{address.UDP{IP: net.IPv4(192, 0, 2, 1), Port: 10000}})
	local := fx.node.gateway.GetAddressList()
	err := fx.node.SetFastSyncOverlays(FastSyncState{
		MasterchainUnixTime: uint32(time.Now().Unix()),
		Registry: &ProtectedOverlayRegistry{
			Authorized: map[PeerID]struct{}{fx.node.localID: {}},
			Addresses:  map[PeerID]RegistryNode{fx.node.localID: {Addresses: &local}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !fx.node.publicPaused.Load() {
		t.Fatal("node did not leave the public network")
	}
}

func (fx *customEndpointFixture) requireDelivery(t *testing.T, payload string) {
	t.Helper()

	before := fx.member.messages.Load()
	delivered := fx.sub.sendTwoStepRebroadcast(context.Background(), rebroadcastRequest{
		subscription: fx.sub, kind: localSendTestKind, payload: []byte(payload), local: true,
	})
	if !delivered {
		t.Fatalf("%s: broadcast was not sent", payload)
	}
	for deadline := time.Now().Add(5 * time.Second); fx.member.messages.Load() == before; {
		if time.Now().After(deadline) {
			t.Fatalf("%s: member did not receive the broadcast", payload)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (fx *customEndpointFixture) requireNoDHTLookup(t *testing.T) {
	t.Helper()

	select {
	case <-fx.dht.started:
		t.Fatal("configured member was looked up in the DHT")
	default:
	}
}

func TestCustomEndpointConnectsMemberWhileIsolated(t *testing.T) {
	fx := newCustomEndpointFixture(t)
	fx.isolate(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	attached, err := fx.sub.connectFixedNode(ctx, fx.member.id)
	if err != nil || !attached {
		t.Fatalf("connect configured member = %t, %v", attached, err)
	}
	if !fx.sub.peerByID(fx.member.id).pub.Equal(fx.member.gateway.PublicKey()) {
		t.Fatal("attached member has another public key")
	}
	fx.requireDelivery(t, "isolated")
	fx.requireNoDHTLookup(t)
}

func TestCustomEndpointSurvivesIsolation(t *testing.T) {
	fx := newCustomEndpointFixture(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := fx.sub.connectFixedNode(ctx, fx.member.id); err != nil {
		t.Fatal(err)
	}
	fx.requireDelivery(t, "public")
	before, err := fx.node.quicGateway.OutboundPeerDefaultID(fx.member.id[:])
	if err != nil {
		t.Fatal(err)
	}

	fx.isolate(t)
	after, err := fx.node.quicGateway.OutboundPeerDefaultID(fx.member.id[:])
	if err != nil || after != before {
		t.Fatalf("isolation dropped the connection to a configured member: %v", err)
	}
	fx.requireDelivery(t, "isolated")
	fx.requireNoDHTLookup(t)
}

// Without the endpoint the member stays out: the allowlist must not be wider
// than the registry plus the configured addresses.
func TestUnconfiguredCustomMemberIsCutOffWhileIsolated(t *testing.T) {
	fx := newCustomEndpointFixture(t)
	fx.node.customQUICEndpoints = nil
	fx.isolate(t)

	if _, err := fx.sub.connectFixedNode(context.Background(), fx.member.id); err == nil {
		t.Fatal("connected a member with no known address")
	}
	fx.requireNoDHTLookup(t)
}

func TestRegistryAddressPrecedesCustomEndpoint(t *testing.T) {
	id := testPeerID("custom-endpoint-registry")
	node := newTestNode(t)
	node.customQUICEndpoints = map[PeerID]netip.AddrPort{id: netip.MustParseAddrPort("192.0.2.7:4000")}

	registry := func(addresses ...address.Address) *ProtectedOverlayRegistry {
		return &ProtectedOverlayRegistry{Addresses: map[PeerID]RegistryNode{
			id: {Addresses: &address.List{Addresses: addresses}},
		}}
	}
	tests := []struct {
		name     string
		registry *ProtectedOverlayRegistry
		custom   bool
	}{
		{name: "no registry", custom: true},
		{name: "absent", registry: &ProtectedOverlayRegistry{}, custom: true},
		{name: "no usable address", registry: registry(), custom: true},
		{name: "registered", registry: registry(address.UDP{IP: net.IPv4(192, 0, 2, 8), Port: 3000})},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			node.protectedRegistry.Store(test.registry)
			if got := node.usesCustomQUICEndpoint(id); got != test.custom {
				t.Fatalf("uses custom endpoint = %t, want %t", got, test.custom)
			}
		})
	}
}

func TestBuildCustomOverlaySpecQUICEndpoints(t *testing.T) {
	local, member, plain := testPeerID("local"), testPeerID("member"), testPeerID("plain")
	endpoint := netip.MustParseAddrPort("192.0.2.7:4000")
	spec, joined, err := buildCustomOverlaySpec(make([]byte, PeerIDSize), CustomOverlayConfig{
		Name: "endpoints",
		Nodes: []CustomOverlayNodeConfig{
			{ADNLID: local, QUICEndpoint: netip.MustParseAddrPort("192.0.2.1:4000")},
			{ADNLID: member, QUICEndpoint: endpoint},
			{ADNLID: plain},
		},
	}, local)
	if err != nil || !joined {
		t.Fatalf("build spec = %t, %v", joined, err)
	}
	if len(spec.QUICEndpoints) != 1 || spec.QUICEndpoints[member] != endpoint {
		t.Fatalf("endpoints = %v, want only the remote member's", spec.QUICEndpoints)
	}
}
