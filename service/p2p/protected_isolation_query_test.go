package p2p

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xssnick/gton/service/archive"
	"github.com/xssnick/tonutils-go/tl"
	"github.com/xssnick/tonutils-go/ton"
)

// testProtectedQuerySubscription builds a protected overlay on node whose
// roster holds rosterSize validators; the first alive of them are attached and
// alive.
func testProtectedQuerySubscription(tb testing.TB, node *Node, rosterSize, alive int) *overlaySubscription {
	tb.Helper()

	validators := make([]FastSyncValidator, rosterSize)
	peers := make(map[PeerID]*overlayPeer, alive)
	aliveIDs := make([]PeerID, 0, alive)
	for i := range validators {
		label := fmt.Sprintf("protected-query-validator-%d", i)
		id := testPeerID(label)
		validators[i] = fastSyncOverlayTestValidator(byte(i+1), id)
		if i >= alive {
			continue
		}

		peer := testReadyQueryPeer(label)
		peer.fixedMember = true
		peer.lastReceiveAt = time.Now()
		peers[id] = peer
		aliveIDs = append(aliveIDs, id)
	}

	sub := testOverlaySubscription(&overlaySubscription{
		node:  node,
		spec:  overlaySpec{Kind: overlayKindFastSync, UseQUIC: true},
		peers: peers,
		fastSync: &fastSyncOverlayRuntime{
			spec: fastSyncOverlaySpec{
				roster: NewFastSyncValidatorRoster(nil, validators, nil),
			},
			aliveRootIndex: make(map[PeerID]int),
		},
		log: discardLogger(),
	})
	sub.fastSync.seedAliveRoots(aliveIDs)
	if got := len(sub.fastSync.aliveRootsSnapshot()); got != alive {
		tb.Fatalf("alive validators = %d, want %d", got, alive)
	}
	return sub
}

// TestSelectValidatorMinPeersGate pins the reference
// FullNodeProtectedOverlay::get_query_sender(require_min_peers): the
// "too few alive nodes" gate applies only with require_min_peers, and a roster
// with no alive validator fails either way ("no nodes").
func TestSelectValidatorMinPeersGate(t *testing.T) {
	tests := []struct {
		rosterSize int
		alive      int
		required   bool
		relaxed    bool
	}{
		{rosterSize: 100, alive: 0},
		{rosterSize: 100, alive: 1, relaxed: true},
		{rosterSize: 100, alive: 20, relaxed: true},
		{rosterSize: 100, alive: 21, required: true, relaxed: true},
		{rosterSize: 10, alive: 5, relaxed: true},
		{rosterSize: 10, alive: 6, required: true, relaxed: true},
		{rosterSize: 1, alive: 0},
		{rosterSize: 1, alive: 1, required: true, relaxed: true},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("alive=%d/roster=%d", tt.alive, tt.rosterSize), func(t *testing.T) {
			sub := testProtectedQuerySubscription(t, &Node{}, tt.rosterSize, tt.alive)
			runtime := sub.fastSync
			if got := runtime.ready(); got != tt.required {
				t.Fatalf("ready() = %v, want %v", got, tt.required)
			}

			for random := range uint64(4) {
				for _, requireMinPeers := range []bool{true, false} {
					want := tt.relaxed
					if requireMinPeers {
						want = tt.required
					}

					id, err := runtime.selectValidator(random, requireMinPeers)
					if !want {
						if !errors.Is(err, ErrFastSyncNotReady) {
							t.Fatalf("requireMinPeers=%v: error = %v, want not ready", requireMinPeers, err)
						}
						continue
					}
					if err != nil {
						t.Fatalf("requireMinPeers=%v: select validator: %v", requireMinPeers, err)
					}
					if !runtime.validatorAlive(id) {
						t.Fatalf("requireMinPeers=%v: selected a validator that is not alive", requireMinPeers)
					}
				}
			}
		})
	}
}

// TestProtectedDownloadPeerWhilePublicPaused is the port of the reference
// "Allow protected downloads during isolation": a node without public overlays
// must download through a protected overlay below its alive-validator quorum,
// while a node with public overlays keeps the quorum and falls back to them.
func TestProtectedDownloadPeerWhilePublicPaused(t *testing.T) {
	node := newTestNode(t)
	node.zeroStateFileHash = make([]byte, PeerIDSize)
	node.SetMonitorMinSplitDepth(0, 0)

	// 3 of 100 validators answer: far below min(100/2, 20).
	protected := testProtectedQuerySubscription(t, node, 100, 3)
	protected.spec.Workchain = 0
	protected.spec.Shard = topShard
	node.fastSyncSubscriptions[FastSyncShard{Workchain: 0, Shard: topShard}] = protected

	block := ton.BlockIDExt{Workchain: 0, Shard: topShard}
	archiveShard := archive.ShardID{Workchain: 0, Shard: topShard}

	selected, err := node.querySubscriptionForBlock(block)
	if err != nil {
		t.Fatalf("select block overlay with public overlays: %v", err)
	}
	if selected == protected || selected.spec.Kind != overlayKindPublicShard {
		t.Fatalf("block overlay with public overlays = %q, want the public fallback", selected.spec.Name)
	}
	if got := protected.queryCandidates(0, 0); len(got) != 0 {
		t.Fatalf("protected overlay below its quorum offered %d candidates while public overlays run", len(got))
	}

	node.publicPaused.Store(true)

	selected, err = node.querySubscriptionForBlock(block)
	if err != nil || selected != protected {
		t.Fatalf("block overlay while paused = %p, error = %v, want protected", selected, err)
	}
	selected, err = node.querySubscriptionForHistoricalBlock(block)
	if err != nil || selected != protected {
		t.Fatalf("historical overlay while paused = %p, error = %v, want protected", selected, err)
	}
	selected, err = node.querySubscriptionForArchive(archiveShard)
	if err != nil || selected != protected {
		t.Fatalf("archive overlay while paused = %p, error = %v, want protected", selected, err)
	}

	seen := make(map[PeerID]struct{})
	for range 64 {
		candidates := protected.queryCandidates(0, 0)
		if len(candidates) != 1 {
			t.Fatalf("paused node got %d protected candidates, want one alive validator", len(candidates))
		}
		if !protected.fastSync.validatorAlive(candidates[0].id) {
			t.Fatal("paused node selected a validator that is not alive")
		}
		seen[candidates[0].id] = struct{}{}
	}
	if len(seen) < 2 {
		t.Fatalf("paused node always selected the same validator out of 3 alive")
	}

	// No alive validator still means no peer: the reference answers "no nodes".
	for id := range protected.peers {
		protected.fastSync.setValidatorAlive(id, false)
	}
	if got := protected.queryCandidates(0, 0); len(got) != 0 {
		t.Fatalf("paused node got %d candidates with no alive validator", len(got))
	}
}

// A dedicated private network owns its protected subscriptions, but public
// overlays are paused on the chain node only.
func TestProtectedDownloadPeerReadsChainNodePause(t *testing.T) {
	primary := &Node{}
	private := &Node{primaryNetwork: primary}
	protected := testProtectedQuerySubscription(t, private, 100, 3)

	if got := protected.queryCandidates(0, 0); len(got) != 0 {
		t.Fatalf("private network overlay offered %d candidates below its quorum", len(got))
	}

	primary.publicPaused.Store(true)
	if got := protected.queryCandidates(0, 0); len(got) != 1 {
		t.Fatalf("private network overlay offered %d candidates while the chain node is paused, want 1", len(got))
	}

	// The private node never pauses public overlays itself.
	primary.publicPaused.Store(false)
	private.publicPaused.Store(true)
	if got := protected.queryCandidates(0, 0); len(got) != 0 {
		t.Fatalf("private network pause flag relaxed the quorum: %d candidates", len(got))
	}
}

// TestProtectedStatePeerWhilePublicPaused covers the persistent-state path: a
// paused node downloads a snapshot from a thin protected roster and keeps
// reusing the provider it found.
func TestProtectedStatePeerWhilePublicPaused(t *testing.T) {
	node := &Node{
		log:           discardLogger(),
		peerUse:       map[PeerID]peerUse{},
		stateFilesDir: t.TempDir(),
	}
	protected := testProtectedQuerySubscription(t, node, 100, 3)

	var requests atomic.Int32
	for _, peer := range protected.peers {
		peer.queryTransport = snapshotTestTransport(&requests, func(int64) tl.Serializable {
			return PersistentStateSize{Size: 1}
		})
	}
	downloader := persistentStateSnapshotDownloader{
		node: node, sub: protected, providers: &snapshotQUICProviders{},
		block: testBlockID(0, topShard, 5), master: testBlockID(-1, topShard, 9),
	}

	publicCtx, cancelPublic := context.WithTimeout(t.Context(), time.Second)
	defer cancelPublic()
	if _, err := downloader.downloadStagedValidated(publicCtx, 1, nil); !errors.Is(err, ErrStateNotAvailable) {
		t.Fatalf("state download below the quorum with public overlays = %v, want not available", err)
	}
	if got := requests.Load(); got != 0 {
		t.Fatalf("protected overlay below its quorum was sent %d state queries while public overlays run", got)
	}

	node.publicPaused.Store(true)
	first, err := downloader.downloadStagedValidated(t.Context(), 1, nil)
	if err != nil {
		t.Fatalf("paused node state download: %v", err)
	}
	if !protected.fastSync.validatorAlive(first.sourceID) {
		t.Fatal("paused node downloaded state from a validator that is not alive")
	}

	// The provider is known now. Every further file needs one size query to
	// it and no other peer, where a fresh selection would be random.
	for shard := int64(2); shard < 10; shard++ {
		before := requests.Load()
		next, err := downloader.downloadStagedValidated(t.Context(), shard, nil)
		if err != nil {
			t.Fatalf("paused node state download of file %d: %v", shard, err)
		}
		if next.sourceID != first.sourceID || requests.Load()-before != 1 {
			t.Fatalf(
				"state file %d came from %s with %d size queries, want the known provider %s with 1",
				shard, next.sourceID.String(), requests.Load()-before, first.sourceID.String(),
			)
		}
	}

	// With public overlays back the quorum drops the known provider again.
	node.publicPaused.Store(false)
	before := requests.Load()
	resumedCtx, cancelResumed := context.WithTimeout(t.Context(), time.Second)
	defer cancelResumed()
	if _, err = downloader.downloadStagedValidated(resumedCtx, 10, nil); !errors.Is(err, ErrStateNotAvailable) {
		t.Fatalf("state download below the quorum after public overlays resumed = %v, want not available", err)
	}
	if got := requests.Load() - before; got != 0 {
		t.Fatalf("known provider was sent %d state queries below the quorum with public overlays", got)
	}

	// A paused node with no alive validator has no state peer either.
	node.publicPaused.Store(true)
	for id := range protected.peers {
		protected.fastSync.setValidatorAlive(id, false)
	}
	before = requests.Load()
	deadCtx, cancelDead := context.WithTimeout(t.Context(), time.Second)
	defer cancelDead()
	if _, err = downloader.downloadStagedValidated(deadCtx, 11, nil); !errors.Is(err, ErrStateNotAvailable) {
		t.Fatalf("paused state download with no alive validator = %v, want not available", err)
	}
	if got := requests.Load() - before; got != 0 {
		t.Fatalf("paused node sent %d state queries with no alive validator", got)
	}
}

// BenchmarkFastSyncQueryCandidates measures the per-query cost of picking a
// protected-overlay validator: one roster snapshot, one selectValidator and one
// peer lookup. It guards the selector against growing allocations or locks.
func BenchmarkFastSyncQueryCandidates(b *testing.B) {
	for _, paused := range []bool{false, true} {
		b.Run(fmt.Sprintf("public_paused=%t", paused), func(b *testing.B) {
			sub := testProtectedQuerySubscription(b, &Node{}, 100, 100)
			sub.node.publicPaused.Store(paused)

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if len(sub.fastSyncQueryCandidates(0, 0)) != 1 {
					b.Fatal("no protected query candidate")
				}
			}
		})
	}
}
