package p2p

import (
	"context"
	"errors"
	"math"
	"math/big"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xssnick/tonutils-go/adnl"
	"github.com/xssnick/tonutils-go/tl"
	"github.com/xssnick/tonutils-go/tlb"
)

func TestSnapshotQUICProviderReuseAndRotation(t *testing.T) {
	sub, source := newQueryOutcomeSubscription(overlayKindPublicShard, "source")
	sub.spec.UseQUIC = true
	sub.node.stateFilesDir = t.TempDir()
	source.overlay, _ = newTestOverlayWrapper()

	d := persistentStateSnapshotDownloader{
		node: sub.node, sub: sub, providers: &snapshotQUICProviders{},
		block: testBlockID(0, topShard, 5), master: testBlockID(-1, topShard, 9),
	}
	var sourceRequests, replacementRequests atomic.Int32
	source.queryTransport = snapshotTestTransport(&sourceRequests, func(shard int64) tl.Serializable {
		switch shard {
		case 3:
			return PersistentStateSizeNotFound{}
		case 4:
			return PersistentStateSize{Size: math.MaxInt64}
		}
		return PersistentStateSize{Size: 1}
	})

	fetch := func(shard int64, want *overlayPeer) *stagedStateFile {
		t.Helper()
		staged, err := d.downloadStagedValidated(t.Context(), shard, nil)
		if err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(staged.path)
		if err != nil || len(data) != 1 || data[0] != byte(shard) || staged.sourceID != want.id {
			t.Fatalf("shard %d: data=%x source=%v err=%v", shard, data, staged.sourceID, err)
		}
		return staged
	}
	fetch(1, source)
	source.overlay.ADNL.Close()
	delete(sub.peers, source.id)
	other := testReadyQueryPeer("replacement")
	other.fixedMember = true
	other.queryTransport = snapshotTestTransport(&replacementRequests, func(int64) tl.Serializable {
		return PersistentStateSize{Size: 1}
	})
	sub.peers[other.id] = other

	fetch(2, source)
	if replacementRequests.Load() != 0 {
		t.Fatal("queried unrelated roster peers despite a working snapshot source")
	}
	fetch(4, other)
	d.providers = &snapshotQUICProviders{}
	d.providers.remember(source)
	invalid := fetch(3, other)
	if sourceRequests.Load() != 4 || replacementRequests.Load() != 2 {
		t.Fatalf("unexpected number of size queries: original=%d replacement=%d", sourceRequests.Load(), replacementRequests.Load())
	}

	// The importer can discover an invalid root after another download has
	// already started. Its eventual success must not re-admit this identity.
	sub.node.stateArtifacts = newTestPebbleStore(t)
	sub.node.stateSplitPartDecodeSlot = make(chan struct{}, 1)
	err := d.importSplitPart(t.Context(), 0, 1, splitStatePart{effectiveShard: 3}, &downloadedSplitStatePart{staged: invalid})
	if !errors.Is(err, errStateSnapshotInvalid) {
		t.Fatalf("corrupt state file import returned %v", err)
	}
	d.providers.remember(other)
	fetch(5, source)
	if replacementRequests.Load() != 2 {
		t.Fatal("retried a rejected source still present in the roster")
	}

	sub.inactive = true
	_, err = d.downloadStagedValidated(t.Context(), 6, nil)
	if !errors.Is(err, errOverlayInactive) {
		t.Fatalf("inactive overlay returned %v", err)
	}
}

func snapshotTestTransport(count *atomic.Int32, size func(int64) tl.Serializable) peerQueryTransport {
	return scriptedPeerQueryTransport{
		query: func(_ context.Context, req tl.Serializable) (tl.Serializable, error) {
			count.Add(1)
			return size(req.(GetPersistentStateSizeV2).State.EffectiveShard), nil
		},
		raw: func(_ context.Context, req tl.Serializable) ([]byte, error) {
			return []byte{byte(req.(DownloadPersistentStateSliceV2).State.EffectiveShard)}, nil
		},
	}
}

func TestSnapshotTransportWithClosedADNL(t *testing.T) {
	sub, peer := newQueryOutcomeSubscription(overlayKindPublicShard, "closed")
	overlay, base := newTestOverlayWrapper()
	peer.overlay = overlay
	base.Close()
	var requests atomic.Int32
	peer.queryTransport = snapshotTestTransport(&requests, func(int64) tl.Serializable {
		return PersistentStateSizeNotFound{}
	})

	d := persistentStateSnapshotDownloader{node: sub.node, sub: sub}
	_, err := d.preparePersistentStateCandidate(t.Context(), peer, 1)
	if !errors.Is(err, adnl.ErrPeerConnClosed) || requests.Load() != 0 {
		t.Fatalf("RLDP issued %d requests and returned %v", requests.Load(), err)
	}

	sub.spec.UseQUIC = true
	if peers := sub.queryCandidates(0, 0); len(peers) != 1 || peers[0] != peer {
		t.Fatal("closed ADNL hid a QUIC candidate from discovery")
	}
	_, err = d.preparePersistentStateCandidate(t.Context(), peer, 1)
	if !errors.Is(err, ErrStateNotAvailable) || requests.Load() != 1 {
		t.Fatalf("QUIC issued %d requests and returned %v", requests.Load(), err)
	}
	sub.handlePeerQueryFailure(peer, context.DeadlineExceeded)
	if !sub.hasPeer(peer.id) || peer.statsSnapshot().failedQueries != 1 {
		t.Fatal("QUIC timeout with closed ADNL should record a query failure")
	}
}

func TestSnapshotQUICDownloadsSplitStateAfterRosterEviction(t *testing.T) {
	sub, peer := newQueryOutcomeSubscription(overlayKindPublicShard, "header-source")
	sub.spec.UseQUIC = true
	sub.node.stateFilesDir = t.TempDir()
	wrapper, base := newTestOverlayWrapper()
	peer.overlay = wrapper

	block := testBlockID(0, topShard, 5)
	master := testBlockID(-1, topShard, 9)
	const depth = 1
	root := mustTestShardStateCellWithAccountIDs(t, block, big.NewInt(0), new(big.Int).Lsh(big.NewInt(1), 255))
	hash := root.HashKeyAt(0)
	proof, _ := testSplitPersistentStateHeaderProof(t, block, root, depth)
	files := map[int64][]byte{topShard: proof.ToBOC()}
	var state tlb.ShardStateUnsplit
	if err := tlb.LoadFromCell(&state, root.MustBeginParse()); err != nil {
		t.Fatal(err)
	}
	for _, part := range mustSplitStatePartsFromFullState(t, block, &state, depth) {
		files[int64(part.effectiveShard)] = mustSplitStatePartRoot(t, &state, part, depth).ToBOC()
	}

	peer.queryTransport = scriptedPeerQueryTransport{
		query: func(_ context.Context, req tl.Serializable) (tl.Serializable, error) {
			shard := req.(GetPersistentStateSizeV2).State.EffectiveShard
			return PersistentStateSize{Size: int64(len(files[shard]))}, nil
		},
		raw: func(_ context.Context, req tl.Serializable) ([]byte, error) {
			shard := req.(DownloadPersistentStateSliceV2).State.EffectiveShard
			if shard == topShard {
				base.Close()
				sub.removePeerIfCurrent(peer)
			}
			return files[shard], nil
		},
	}
	d := persistentStateSnapshotDownloader{node: sub.node, sub: sub, block: block, master: master, stateRootHash: hash[:]}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	artifact, err := d.download(ctx, depth)
	if err != nil {
		t.Fatal(err)
	}
	defer artifact.Cleanup()
	decoded, err := artifact.Decode(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Cell.HashKeyAt(0) != hash {
		t.Fatal("downloaded split state has an unexpected root")
	}
}

func TestSnapshotQUICProviderBound(t *testing.T) {
	var p snapshotQUICProviders
	for _, name := range []string{"a", "b", "c", "d", "c"} {
		p.remember(testReadyQueryPeer(name))
	}
	got := p.known()
	if len(got) != 3 || got[0].addr != "c" || got[1].addr != "d" || got[2].addr != "b" {
		t.Fatalf("unexpected snapshot sources %v", got)
	}
}

func TestSnapshotQUICUnavailableUntilCanceled(t *testing.T) {
	sub, peer := newQueryOutcomeSubscription(overlayKindPublicShard, "timeout")
	sub.spec.UseQUIC = true
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	peer.queryTransport = scriptedPeerQueryTransport{query: func(ctx context.Context, _ tl.Serializable) (tl.Serializable, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	d := persistentStateSnapshotDownloader{node: sub.node, sub: sub, providers: &snapshotQUICProviders{}}
	_, err := d.downloadStagedValidated(ctx, 1, nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("canceled snapshot lookup returned %v", err)
	}
}
