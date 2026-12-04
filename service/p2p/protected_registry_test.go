package p2p

import (
	"errors"
	"testing"
	"time"

	"github.com/xssnick/gton/service/p2p/internal/fastsync"
	"github.com/xssnick/tonutils-go/adnl/overlay"
	adnlquic "github.com/xssnick/tonutils-go/adnl/quic"
)

func TestProtectedRegistryReconcilesRolesAndValidatorsInPlace(t *testing.T) {
	n := newTestNode(t)
	n.zeroStateFileHash = make([]byte, PeerIDSize)
	n.validatorOrCollator = true
	now := time.Now().Truncate(time.Second)
	client := testPeerID("registry client")
	root := fastSyncOverlayTestValidator(0x31, testPeerID("registry validator"))
	state := FastSyncState{
		Roster:                     NewFastSyncValidatorRoster(nil, []FastSyncValidator{root}, nil),
		MasterchainUnixTime:        uint32(now.Unix()),
		PublicWarmupPeriod:         10 * time.Minute,
		Registry:                   &ProtectedOverlayRegistry{Authorized: map[PeerID]struct{}{n.localID: {}, client: {}}},
		MasterchainPlumtreeEnabled: true,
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
	state.Registry = &ProtectedOverlayRegistry{Authorized: map[PeerID]struct{}{n.localID: {}}}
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
