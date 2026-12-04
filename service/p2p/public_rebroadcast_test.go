package p2p

import (
	"bytes"
	"crypto/ed25519"
	"encoding/binary"
	"errors"
	"github.com/xssnick/gton/service/p2p/internal/fastsync"
	tonnodeapi "github.com/xssnick/tonutils-go/adnl/node"
	"testing"
	"time"

	"github.com/xssnick/tonutils-go/adnl/overlay"
	"github.com/xssnick/tonutils-go/tl"
)

func TestPublicRelayAuthorizesCertificateAndDeduplicatesSources(t *testing.T) {
	node := newTestNode(t)
	node.zeroStateFileHash = make([]byte, 32)
	node.publicRebroadcast = true
	node.publicRebroadcastFanout = 50
	root := blockPublicationTestRoot()
	boc := serializeCompressedBlockRoot(root)
	block := blockPublicationTestID(root, boc)
	pub, err := node.subscriptionForBlock(block)
	if err != nil {
		t.Fatal(err)
	}
	b := node.BlockBroadcasts()

	candidate := BlockCandidatePublication{Block: block, BlockBOC: boc, CatchainSeqno: 15, ValidatorSetHash: 33}
	input := acceptedBroadcast{block: &block, relayCandidate: &candidate, rebroadcast: &rebroadcastRequest{subscription: pub}}
	node.queuePublicBlockRelay(input, "candidate")
	if _, ok := b.queue.TryPop(); ok {
		t.Fatal("a public broadcast was reflected into its source")
	}

	custom := &overlaySubscription{spec: overlaySpec{Kind: overlayKindCustomFixed, Name: "custom"}}
	input.rebroadcast.subscription = custom
	node.queuePublicBlockRelay(input, "candidate")
	input.rebroadcast.subscription = &overlaySubscription{fastSync: &fastSyncOverlayRuntime{}, spec: overlaySpec{Name: "protected"}}
	node.queuePublicBlockRelay(input, "candidate")
	job, ok := b.queue.TryPop()
	if !ok || job.kind != blockPublicRelay {
		t.Fatal("missing protected/custom public relay")
	}
	if _, ok = b.queue.TryPop(); ok {
		t.Fatal("duplicate from second overlay")
	}
	if err := b.publishPublicRelay(job.relay); err == nil {
		t.Fatal("published with unauthorised local ADNL")
	}

	sign := privateOverlayTestSigner{key: ed25519.NewKeyFromSeed(bytes.Repeat([]byte{0x81}, ed25519.SeedSize))}
	issuer, err := peerIDFromED25519PublicKey(sign.PublicKey())
	if err != nil {
		t.Fatal(err)
	}
	node.SetPlumtreePolicy(NewPlumtreePolicy([]PeerID{issuer}))
	lease := b.RegisterPlumtreeSigner(sign)
	cert, err := b.publicRelayCertificate(pub, 16)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := tl.Serialize(cert, true)
	if err != nil {
		t.Fatal(err)
	}
	id, err := NewPeerID(pub.spec.ShortID)
	if err != nil {
		t.Fatal(err)
	}
	if err = node.loadPublicRelayCertificates(map[PeerID][]byte{id: encoded}); err != nil {
		t.Fatal(err)
	}
	if err = lease.Close(); err != nil {
		t.Fatal(err)
	}
	if err = b.publishPublicRelay(job.relay); err != nil {
		t.Fatal(err)
	}
	node.SetPlumtreePolicy(NewPlumtreePolicy(nil))
	if _, err = b.publicRelayCertificate(pub, 16); err == nil {
		t.Fatal("old validator remained authorized after rotation")
	}
	node.SetPlumtreePolicy(NewPlumtreePolicy([]PeerID{node.localID}))
	if cert, err = b.publicRelayCertificate(pub, 16); err != nil {
		t.Fatal(err)
	} else if _, ok = cert.(overlay.CertificateEmpty); !ok {
		t.Fatalf("directly authorized node used %T", cert)
	}
}

func TestPublicPlumtreeFanoutAndEagerMTU(t *testing.T) {
	node := newTestNode(t)
	node.publicRebroadcast = true
	node.publicRebroadcastFanout = 50
	node.zeroStateFileHash = make([]byte, 32)
	root := blockPublicationTestRoot()
	block := blockPublicationTestID(root, serializeCompressedBlockRoot(root))
	sub, err := node.subscriptionForBlock(block)
	if err != nil {
		t.Fatal(err)
	}
	e := sub.plumtree.engine
	e.SetOriginalSender(false)
	if !e.isOriginalSender || e.localEagerLimit != 50 || sub.peerLimit() != 600 {
		t.Fatal("rebroadcaster lost its configured public role")
	}
	active := make([]PeerID, 120)
	for i := range active {
		active[i] = plumtreeEngineTestPeer(byte(i + 1))
	}
	now := time.Now()
	var part plumtreePartState
	part.dataSize = 64
	var actions plumtreeActions
	var verdicts plumtreeReceiveVerdicts
	e.mu.Lock()
	defer e.mu.Unlock()
	e.forwardPayloadToActiveLocked(now, PeerID{}, [32]byte{}, &part, active, &verdicts, &actions)
	if len(part.advertisedTo) != 50 || len(actions.Outbounds) != 50 {
		t.Fatalf("IHAVE fanout %d, sent %d", len(part.advertisedTo), len(actions.Outbounds))
	}
	seen := make(map[PeerID]bool)
	for _, peer := range part.advertisedTo {
		if seen[peer] {
			t.Fatal("duplicate random recipient")
		}
		seen[peer] = true
	}
	slot := &e.slots[plumtreeSimpleTree]
	for _, id := range active[:50] {
		e.promoteEagerLocked(slot, id, false, now)
	}
	if len(slot.eager) != 50 || !e.isEager(active[49]) || e.acceptsEagerMTU(active[49]) {
		t.Fatal("original sender topology/MTU differs from reference")
	}
	if e.retainedPartBytes(nil) < 50*2*PeerIDSize {
		t.Fatal("peer tracking exceeds its byte reservation")
	}
}

func TestPublicExternalRelayFollowsAdmissionAndShard(t *testing.T) {
	for _, accepted := range []bool{false, true} {
		node, pub := newSendExternalMessageTestNode(t)
		node.publicRebroadcast = true
		admission := &testExternalMessageAdmission{}
		if !accepted {
			admission.err = errors.New("not admitted")
		}
		node.externalMessageAdmission = admission
		peer := testRebroadcastQueuePeer("protected")
		protected := testOverlaySubscription(&overlaySubscription{
			node: node, spec: overlaySpec{Kind: overlayKindFastSync, ShortID: testPeerID("protected-shard").Bytes()},
			fastSync: &fastSyncOverlayRuntime{membership: fastsync.NewMembership([]PeerID{peer.id}, nil, overlayMemberDoNotReceivePlumtreeBroadcasts)},
			peers:    map[PeerID]*overlayPeer{peer.id: peer},
		})
		node.fastSyncSubscriptions[FastSyncShard{Workchain: 0, Shard: topShard}] = protected
		message := tonnodeapi.NewExternalMessageBroadcast{Message: tonnodeapi.ExternalMessage{Data: testExternalMessageBOC(t)}}
		wire, err := tl.Serialize(message, true)
		if err != nil {
			t.Fatal(err)
		}
		res, err := pub.classifyBroadcastPayload(nil, message, newKnownBroadcastPayload(wire), DeliverySimple, false, testPeerID("remote"))
		if err != nil || (res.disposition == broadcastDispositionAccept) != accepted {
			t.Fatalf("disposition %v, err %v", res.disposition, err)
		}
		_, ok := peer.localRebroadcastQueue.TryPop()
		want := uint64(0)
		if accepted {
			want = 1
		}
		if ok != accepted || node.publicRelayExternal[0].Load() != want || len(admission.events) != 1 {
			t.Fatalf("queued %v, accepted %v", ok, accepted)
		}
	}
}

func TestPublicOriginalSenderStoresStatsWithoutForwarding(t *testing.T) {
	stats := &plumtreeStats{public: true}
	stats.original.Store(true)
	start := time.Unix(180*3600, 0)
	jitter := plumtreeStatsTestJitter(t, 0)
	sch := stats.Schedule(start, jitter)
	from := testPeerID("from")
	local := testPeerID("local")
	simple := plumtreeStatsEagerPeers{peers: []PeerID{from, testPeerID("second")}}
	for i := 1; i <= 3001; i++ {
		var source PeerID
		binary.BigEndian.PutUint32(source[:4], uint32(i))
		push := plumtreeStatsTestPush(source, int32(sch.epoch), sch.rotatingTree)
		res, err := stats.HandlePush(start.Add(time.Minute), jitter, local, from, &simple, push)
		if err != nil || res.accepted != (i <= 3000) || res.forward.ready {
			t.Fatalf("record %d accepted %v, forwarded %v: %v", i, res.accepted, res.forward.ready, err)
		}
	}
	res := stats.Tick(sch.sendAt, jitter, local, &plumtreeStatsEagerSnapshot{simple: simple})
	if res.forward.ready {
		t.Fatal("original sender forwarded its local stats")
	}
}
