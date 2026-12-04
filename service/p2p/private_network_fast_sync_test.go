package p2p

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"github.com/xssnick/gton/service/storage"
	tonnodeapi "github.com/xssnick/tonutils-go/adnl/node"
	"github.com/xssnick/tonutils-go/adnl/overlay"
	"testing"
	"time"

	"github.com/xssnick/tonutils-go/ton"
)

func TestPrivateNetworkFastSyncUsesConsensusIdentity(t *testing.T) {
	node, err := New(privateNetworkTestOptions(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { node.EnterOffline("test complete"); waitForNodeStop(t, node) })
	node.zeroStateFileHash = make([]byte, PeerIDSize)
	private := node.privateNetwork
	roster := NewFastSyncValidatorRoster(nil, []FastSyncValidator{
		fastSyncOverlayTestValidator(0x11, private.localID),
	}, nil)
	node.SetMonitorMinSplitDepth(0, 1)
	if err = node.SetFastSyncOverlays(FastSyncState{
		Roster:                     roster,
		Shards:                     []FastSyncShard{{Workchain: 0, Shard: 0x4000000000000000}},
		MasterchainPlumtreeEnabled: true, ShardPlumtreeEnabled: true,
	}); err != nil {
		t.Fatal(err)
	}
	block := ton.BlockIDExt{Workchain: -1, Shard: topShard}
	sub, err := node.fastSyncSubscriptionForBlock(block)
	if err != nil {
		t.Fatal(err)
	}
	if sub == nil {
		t.Fatal("validator FastSync disappeared after moving its ADNL key to the dedicated network")
	}
	if sub.node != private || !sub.fastSync.spec.localValidator || sub.plumtree == nil {
		t.Fatal("FastSync must use the dedicated validator identity and transport")
	}
	if len(node.fastSyncSubscriptions) != 0 || len(private.fastSyncSubscriptions) != 2 {
		t.Fatal("FastSync subscriptions belong to the dedicated network")
	}
	if private.fastSyncSubscriptions[FastSyncShard{Workchain: 0, Shard: 0x4000000000000000}] == nil {
		t.Fatal("FastSync did not retain the primary node's monitor depth")
	}
	target, err := node.BlockBroadcasts().fastSyncPublicationTarget(block, true)
	if err != nil || target != sub {
		t.Fatalf("publication target = %p, %v, want %p", target, err, sub)
	}
	// Admission and publication certificates use the chain workflow and the
	// actual sending transport respectively.
	node.broadcastAdmission = testBroadcastAdmission(false)
	disposition := sub.handleOverlayBroadcastPayload(nil, tonnodeapi.BlockBroadcast{}, nil, DeliveryTwoStep, false, testPeerID("remote"))
	if disposition != overlay.BroadcastDispositionRetry {
		t.Fatalf("shared admission = %v", disposition)
	}
	signer := privateOverlayTestSigner{key: ed25519.NewKeyFromSeed(bytes.Repeat([]byte{0xb3}, ed25519.SeedSize))}
	certificate, err := node.BlockBroadcasts().publicationCertificate(sub, signer, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	check, err := certificate.Check(private.localID[:], sub.spec.ShortID, 1, true)
	if err != nil || check != overlay.CertCheckResultTrusted {
		t.Fatalf("dedicated publication certificate: %v, %v", check, err)
	}
}

func TestPrivateNetworkIgnoresLegacyCertificateSnapshot(t *testing.T) {
	opts := privateNetworkTestOptions(t)
	store := &fastSyncCertificateTestStorage{snapshot: []byte{1, 2, 3}, loadErr: errors.New("obsolete snapshot read")}
	opts.FastSyncCertificateStorage = store
	node, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { node.EnterOffline("test complete"); waitForNodeStop(t, node) })
	if store.deletes != 0 || store.saves != 0 || !bytes.Equal(store.snapshot, []byte{1, 2, 3}) {
		t.Fatal("legacy snapshot was modified")
	}
}

func TestPrivateNetworkFastSyncLoopbackRegistryAndBlockServing(t *testing.T) {
	harness := startPrivateNetworkLoopback(t)
	node, remote := harness.node, harness.remote
	private := node.privateNetwork
	issuer := newFastSyncMembershipTestIssuer(t, 0xb2)
	var publicKey FastSyncValidatorPublicKey
	copy(publicKey[:], issuer.public.Key)
	state := FastSyncState{
		Roster:                     NewFastSyncValidatorRoster(nil, []FastSyncValidator{{PublicKey: publicKey, ADNLID: remote.localID}}, nil),
		Registry:                   &ProtectedOverlayRegistry{Authorized: map[PeerID]struct{}{private.localID: {}}},
		MasterchainPlumtreeEnabled: true,
	}
	for _, network := range []*Node{node, remote} {
		if err := network.SetFastSyncOverlays(state); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	block := testStoredMasterBlockID(42)
	localSub, err := node.fastSyncSubscriptionForBlock(block)
	if err != nil || localSub == nil {
		t.Fatalf("dedicated registry subscription: %v", err)
	}
	if localSub.fastSync.spec.localValidator {
		t.Fatal("registered peer was classified as validator")
	}
	if _, err = node.resolvePublicBroadcastReceiver(localSub.spec.ShortID); !errors.Is(err, overlay.ErrBroadcastReceiverNotFound) {
		t.Fatalf("FastSync receiver leaked onto primary identity: %v", err)
	}
	store := node.peerStorage.(*testPeerStore)
	full := &storage.ServedBlockFull{ID: block, Block: serializeCompressedBlockRoot(testPeerBlockRoot(t, block.Workchain, block.SeqNo)), Proof: []byte{5, 6, 7}}
	if err = store.SaveBlockFull(full); err != nil {
		t.Fatal(err)
	}
	remoteSub, err := remote.fastSyncSubscriptionForBlock(block)
	if err != nil || remoteSub == nil {
		t.Fatalf("remote overlay: %v", err)
	}
	connectPrivateNetworkLoopbackPeer(t, &PrivateOverlay{sub: localSub}, remote)
	// Exchange signed descriptors for the registered peers before connecting both directions.
	localSub.exchangeFastSyncRandomPeers(ctx, localSub.peerByID(remote.localID))
	connectPrivateNetworkLoopbackPeer(t, &PrivateOverlay{sub: remoteSub}, private)
	remotePeer := remoteSub.peerByID(private.localID)
	for _, protocol := range []string{"adnl", "rldp", "quic"} {
		t.Run(protocol, func(t *testing.T) {
			var answer DataFullCompressedV2
			query := tonnodeapi.DownloadBlockFull{Block: block}
			var queryErr error
			switch protocol {
			case "adnl":
				queryErr = remotePeer.overlay.Query(ctx, query, &answer)
			case "rldp":
				queryErr = remotePeer.rldpOverlay.DoQuery(ctx, 4096, query, &answer)
			case "quic":
				queryErr = remotePeer.queryTransport.Query(ctx, 4096, query, &answer)
			}
			if queryErr != nil {
				t.Fatal(queryErr)
			}
			_, blockBOC, err := decompressNetworkBlock(answer.BlockCompressed)
			if err != nil || !bytes.Equal(blockBOC, full.Block) || !bytes.Equal(answer.Proof, full.Proof) {
				t.Fatal("dedicated FastSync did not serve the shared chain store")
			}
		})
	}
}
