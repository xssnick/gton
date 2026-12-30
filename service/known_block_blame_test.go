package service

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/xssnick/gton/service/blockproof"
	"github.com/xssnick/gton/service/p2p"
	"github.com/xssnick/gton/service/storage"

	tonnodeapi "github.com/xssnick/tonutils-go/adnl/node"
	"github.com/xssnick/tonutils-go/adnl/overlay"
	"github.com/xssnick/tonutils-go/tl"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

// knownBlockTestStore has no blocks, only an optional id in the height index.
type knownBlockTestStore struct {
	testStorage
	indexed *ton.BlockIDExt
}

func (s *knownBlockTestStore) LookupBlockBySeqNo(_ context.Context, ref storage.BlockSeqRef) (ton.BlockIDExt, error) {
	if s.indexed == nil || s.indexed.SeqNo != ref.SeqNo {
		return ton.BlockIDExt{}, storage.ErrNotFound
	}
	return *s.indexed, nil
}

func (s *knownBlockTestStore) BlockMeta(_ context.Context, block ton.BlockIDExt) (*storage.BlockMeta, error) {
	return &storage.BlockMeta{ID: block}, nil
}

func (s *knownBlockTestStore) BlockFull(context.Context, ton.BlockIDExt) (*storage.ServedBlockFull, error) {
	return nil, storage.ErrNotFound
}

func (s *knownBlockTestStore) NextBlockFull(context.Context, ton.BlockIDExt) (*storage.ServedBlockFull, error) {
	return nil, storage.ErrNotFound
}

// chainPeerTestTransport is a peer that knows some next-block descriptions and
// at most one block. It reports direct next-block queries.
type chainPeerTestTransport struct {
	described map[uint32]ton.BlockIDExt
	block     *p2p.DownloadedBlock
	direct    chan ton.BlockIDExt
}

func (t *chainPeerTestTransport) Query(ctx context.Context, _ uint64, req tl.Serializable, result tl.Serializable) error {
	var answer tl.Serializable = tonnodeapi.DataFullEmpty{}
	switch query := req.(type) {
	case p2p.GetNextBlockDescription:
		answer = p2p.BlockDescriptionEmpty{}
		if next, ok := t.described[query.PrevBlock.SeqNo]; ok {
			answer = p2p.BlockDescription{ID: next}
		}
	case p2p.DownloadNextBlockFull:
		select {
		case t.direct <- query.PrevBlock:
		default:
		}
		if t.block != nil && t.block.Meta.PrevRefs[0].Equals(&query.PrevBlock) {
			answer = tonnodeapi.DataFull{ID: t.block.ID, Proof: t.block.ProofBOC, Block: t.block.BlockBOC}
		}
	case tonnodeapi.DownloadBlockFull:
		if t.block != nil && t.block.ID.Equals(&query.Block) {
			answer = tonnodeapi.DataFull{ID: t.block.ID, Proof: t.block.ProofBOC, Block: t.block.BlockBOC}
		}
	}

	*result.(*tl.Serializable) = answer
	return nil
}

func (t *chainPeerTestTransport) QueryRaw(context.Context, uint64, tl.Serializable) ([]byte, error) {
	return nil, errors.New("raw query is not supported")
}

// addChainTestPeer puts a ready peer into the masterchain overlay of the node
// and returns it for chainTestPeerPenalty.
func addChainTestPeer(t *testing.T, node *p2p.Node, id p2p.PeerID, transport *chainPeerTestTransport) reflect.Value {
	t.Helper()

	// Selecting the query overlay creates it.
	node.RejectBlockPeer(testMasterBlockID(1), id, errors.New("no such peer yet"))
	subs := testReflectField(t, reflect.ValueOf(node).Elem(), "subscriptions")
	if subs.Len() != 1 {
		t.Fatalf("overlays = %d, want the masterchain one", subs.Len())
	}
	peers := testReflectField(t, subs.MapIndex(subs.MapKeys()[0]).Elem(), "peers")
	peers = reflect.NewAt(peers.Type(), unsafe.Pointer(peers.UnsafeAddr())).Elem()

	peer := reflect.New(peers.Type().Elem().Elem())
	for name, value := range map[string]any{
		"id":             id,
		"addr":           id.String(),
		"announced":      &overlay.NodeV2{Version: int32(time.Now().Unix())},
		"overlay":        &overlay.ADNLOverlayWrapper{},
		"queryTransport": transport,
		"alive":          true,
		"queryResponds":  true,
		"release":        func() {},
	} {
		setUnexportedReflectValue(testReflectField(t, peer.Elem(), name), reflect.ValueOf(value))
	}
	peers.SetMapIndex(reflect.ValueOf(id), peer)
	return peer
}

// chainTestPeerPenalty returns how long the peer stays at the end of the
// download order, zero or less for a peer in good standing.
func chainTestPeerPenalty(t *testing.T, peer reflect.Value) time.Duration {
	t.Helper()

	mx := (*sync.Mutex)(unsafe.Pointer(testReflectField(t, peer.Elem(), "statsMx").UnsafeAddr()))
	mx.Lock()
	defer mx.Unlock()
	return time.Until(*(*time.Time)(unsafe.Pointer(testReflectField(t, peer.Elem(), "downloadSlowUntil").UnsafeAddr())))
}

func newKnownBlockTestService(t *testing.T, store *knownBlockTestStore) *SyncCoordinator {
	t.Helper()

	node := newServiceTestNodeWithStorage(t, store)
	// The canceled run context keeps the overlay from looking for real peers.
	runCtx, cancel := context.WithCancel(context.Background())
	cancel()
	value := reflect.ValueOf(node).Elem()
	setUnexportedReflectValue(testReflectField(t, value, "zeroStateFileHash"), reflect.ValueOf(make([]byte, 32)))
	setUnexportedReflectValue(testReflectField(t, value, "runCtx"), reflect.ValueOf(&runCtx).Elem())

	svc := newMasterchainQueueTestService()
	svc.node = node
	svc.storage = store
	return svc
}

// A peer names an invented block and then a real one as its successor. The real
// block does not follow the invented one, which is not the fault of its server.
func TestRealBlockAfterFalseDescriptionChargesDescribingPeer(t *testing.T) {
	block, _ := newHardforkProofFixture(t)
	start := testMasterBlockID(block.ID.SeqNo - 2)
	invented := testMasterBlockID(block.ID.SeqNo - 1)
	svc := newKnownBlockTestService(t, &knownBlockTestStore{})

	direct := make(chan ton.BlockIDExt, 1)
	liar := addChainTestPeer(t, svc.node, p2p.PeerID{1}, &chainPeerTestTransport{
		described: map[uint32]ton.BlockIDExt{start.SeqNo: invented, invented.SeqNo: block.ID},
		direct:    direct,
	})
	server := addChainTestPeer(t, svc.node, p2p.PeerID{2}, &chainPeerTestTransport{block: block, direct: direct})

	ctx, cancel := context.WithTimeout(t.Context(), describedBlockDownloadBudget)
	defer cancel()
	downloads := svc.downloadShardStateBlocks(ctx, start, block.ID)
	select {
	case prev := <-direct:
		if !prev.Equals(&start) {
			t.Fatalf("direct request after %s, want %s", storage.FormatBlockRef(prev), storage.FormatBlockRef(start))
		}
	case item := <-downloads:
		t.Fatalf("catch-up ended on a false description: %v", item.err)
	case <-ctx.Done():
		t.Fatal("the run did not ask for the next block directly")
	}

	// Not having the real block costs the peer 10 seconds, a false answer 30.
	if penalty := chainTestPeerPenalty(t, liar); penalty < 15*time.Second {
		t.Fatalf("penalty of the peer that gave the false description = %s", penalty)
	}
	if chainTestPeerPenalty(t, server) > 0 {
		t.Fatal("the peer that served the real block is charged")
	}

	cancel()
	for range downloads {
	}
}

// Ids from the local index and the configuration name no peer to blame.
func TestLocallyKnownBlockWithWrongPredecessorChargesNobody(t *testing.T) {
	for _, source := range []SyncBlockSource{SyncBlockSourceIndexed, SyncBlockSourcePeerCatchUp} {
		t.Run(string(source), func(t *testing.T) {
			block, _ := newHardforkProofFixture(t)
			store := &knownBlockTestStore{}
			svc := newKnownBlockTestService(t, store)
			if source == SyncBlockSourceIndexed {
				store.indexed = &block.ID
			} else {
				configureTestHardfork(t, svc.node, block.ID)
			}
			server := addChainTestPeer(t, svc.node, p2p.PeerID{1}, &chainPeerTestTransport{block: block})

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			item := <-svc.downloadShardStateBlocks(ctx, testMasterBlockID(block.ID.SeqNo-1), block.ID)
			if item.source != source || !errors.Is(item.err, errMasterchainPrevMismatch) {
				t.Fatalf("source = %s, error = %v, want a predecessor mismatch", item.source, item.err)
			}
			if errors.Is(item.err, errDownloadedBlockRejected) || chainTestPeerPenalty(t, server) > 0 {
				t.Fatalf("the peer that served the requested block is charged: %v", item.err)
			}
		})
	}
}

// p2p counts a next block that links to its predecessor as a good answer. The
// peer is charged only when the preparation finds the proof unusable.
func TestUnusableNextBlockChargesServingPeer(t *testing.T) {
	block, current := newHardforkProofFixture(t)
	// This proof opens no cell of the block, so the consensus check reads nothing.
	proofBody, err := block.Block.CreateProof(cell.CreateProofSkeleton())
	if err != nil {
		t.Fatal(err)
	}
	signatures := cell.BeginCell().EndCell()
	if _, block.ProofBOC, err = blockproof.ProofFromRoot(block.ID, proofBody, signatures); err != nil {
		t.Fatal(err)
	}

	for _, source := range []SyncBlockSource{SyncBlockSourceNextBlock, SyncBlockSourcePeerProbe} {
		t.Run(string(source), func(t *testing.T) {
			svc := newKnownBlockTestService(t, &knownBlockTestStore{})
			server := addChainTestPeer(t, svc.node, p2p.PeerID{1}, &chainPeerTestTransport{block: block})
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			var err error
			if source == SyncBlockSourceNextBlock {
				err = (<-svc.downloadShardStateBlocks(ctx, current.Block, block.ID)).err
			} else {
				downloaded, downloadErr := svc.node.DownloadNextBlockFull(ctx, current.Block)
				err = svc.prepareNextBlockProbeResult(ctx, current.Block, downloaded, downloadErr).err
			}
			if !errors.Is(err, errDownloadedBlockRejected) {
				t.Fatalf("error = %v, want a rejected block", err)
			}
			if penalty := chainTestPeerPenalty(t, server); penalty < 15*time.Second {
				t.Fatalf("penalty of the peer that served the block = %s", penalty)
			}
		})
	}
}
