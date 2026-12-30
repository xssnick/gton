package p2p

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	tonnodeapi "github.com/xssnick/tonutils-go/adnl/node"
	"github.com/xssnick/tonutils-go/adnl/overlay"
	"github.com/xssnick/tonutils-go/tl"
)

// A peer whose answer fails a check made after the query, such as a consensus
// check of the block, must lose its place at the head of the download order.
func TestRejectBlockPeerMovesDownloadsToAnotherPeer(t *testing.T) {
	node := newTestNode(t)
	node.zeroStateFileHash = make([]byte, 32)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// Keeps the subscription from starting its background discovery.
	node.runCtx = ctx

	root := testPeerBlockRoot(t, -1, 101)
	fixture := newBlockWireFixture(t, root, mustBlockFileBOC(root))
	next := fixture.id
	prev := testBlockID(-1, topShard, 100)
	prev.RootHash = bytes.Repeat([]byte{0x03}, 32)
	prev.FileHash = bytes.Repeat([]byte{0x04}, 32)
	sub, err := node.querySubscriptionForBlock(prev)
	if err != nil {
		t.Fatalf("get masterchain subscription: %v", err)
	}

	sub.mx.Lock()
	for _, label := range []string{"first", "second"} {
		peer := testReadyQueryPeer(label)
		peer.announced = &overlay.NodeV2{Version: int32(time.Now().Unix())}
		peer.queryTransport = fastSyncLivenessQueryTransport{query: func(_ context.Context, _ uint64, req, result tl.Serializable) error {
			switch req.(type) {
			case GetNextBlockDescription:
				*result.(*tl.Serializable) = BlockDescription{ID: next}
			case DownloadNextBlockFull, tonnodeapi.DownloadBlockFull:
				*result.(*tl.Serializable) = fixture.dataFull()
			default:
				return fmt.Errorf("unexpected query %T", req)
			}
			return nil
		}}
		sub.peers[peer.id] = peer
	}
	sub.mx.Unlock()

	described, err := node.NextBlockDescription(context.Background(), prev)
	if err != nil {
		t.Fatalf("next block description: %v", err)
	}
	if !described.ID.Equals(&next) || sub.peerByID(described.SourcePeerID) == nil {
		t.Fatalf("description = %+v, want the block and the peer that named it", described)
	}

	rejected := sub.peerByID(described.SourcePeerID)
	sub.noteChainBlockDownloadSuccess(prev, rejected, &DownloadedBlock{ID: next, BlockBOC: fixture.canonical}, time.Millisecond)
	if peers := sub.chainBlockDownloadCandidates(prev); peers[0] != rejected {
		t.Fatal("the successful peer did not become the first candidate")
	}

	// The reason must not matter: a missing described block is the fault of the
	// peer that described it, not an ordinary "not available" answer.
	node.RejectBlockPeer(next, rejected.id, errors.Join(errors.New("described block is unavailable"), ErrBlockNotAvailable))
	if peers := sub.chainBlockDownloadCandidates(prev); len(peers) != 2 || peers[0] == rejected {
		t.Fatal("the rejected peer is still the first candidate")
	}

	exact, err := node.DownloadBlockFull(context.Background(), next)
	if err != nil {
		t.Fatalf("download exact block: %v", err)
	}
	downloaded, err := node.DownloadNextBlockFull(context.Background(), prev)
	if err != nil {
		t.Fatalf("download next block: %v", err)
	}
	if sub.peerByID(exact.SourcePeerID) == nil || sub.peerByID(downloaded.SourcePeerID) == nil {
		t.Fatal("a downloaded block does not name the peer that served it")
	}
}
