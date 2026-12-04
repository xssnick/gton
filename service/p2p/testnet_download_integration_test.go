package p2p

import (
	"bytes"
	"context"
	"encoding/binary"
	"os"
	"testing"
	"time"

	"github.com/pierrec/lz4/v4"
	"github.com/xssnick/gton/service/storage"
	tonnode "github.com/xssnick/tonutils-go/adnl/node"
	"github.com/xssnick/tonutils-go/liteclient"
	"github.com/xssnick/tonutils-go/tl"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

// Query actual overlay peers, bypassing the live block cache. The lite server
// provides independent block IDs for checking each of the three wire replies.
func TestTestnetBlockDownloadV2(t *testing.T) {
	if os.Getenv("RUN_TON_TESTNET_DOWNLOAD") != "1" {
		t.Skip("set RUN_TON_TESTNET_DOWNLOAD=1 to query the public testnet")
	}

	setup, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	cfg, err := liteclient.GetConfigFromUrl(setup, "https://ton-blockchain.github.io/testnet-global.config.json")
	if err != nil {
		t.Fatal(err)
	}
	node, err := New(Options{GlobalConfig: cfg, PeerStorage: newTestPeerStore(), StateFilesDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if err = node.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(node.stop)

	pool := liteclient.NewConnectionPool()
	defer pool.Stop()
	if err = pool.AddConnectionsFromConfig(setup, cfg); err != nil {
		t.Fatal(err)
	}
	api := ton.NewAPIClient(pool, ton.ProofCheckPolicyFast).WithRetryTimeout(3, 4*time.Second)
	head, err := api.GetMasterchainInfo(setup)
	if err != nil {
		t.Fatal(err)
	}
	prev, err := api.LookupBlock(setup, head.Workchain, head.Shard, head.SeqNo-4)
	if err != nil {
		t.Fatal(err)
	}
	want, err := api.LookupBlock(setup, head.Workchain, head.Shard, prev.SeqNo+1)
	if err != nil {
		t.Fatal(err)
	}
	next, err := api.LookupBlock(setup, head.Workchain, head.Shard, want.SeqNo+1)
	if err != nil {
		t.Fatal(err)
	}
	sub, err := node.querySubscriptionForBlock(*want)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("testnet masterchain head %d, requesting %d", head.SeqNo, want.SeqNo)
	chain := []*ton.BlockIDExt{prev, want, next}

	for _, tc := range []struct {
		name  string
		query tl.Serializable
	}{
		{"downloadBlockFull", tonnode.DownloadBlockFull{Block: *want}},
		{"downloadNextBlockFull", DownloadNextBlockFull{PrevBlock: *prev}},
		{"downloadNextBlocksFull", DownloadNextBlocksFull{PrevBlock: *prev, MaxBlocks: 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 70*time.Second)
			defer cancel()
			tried := make(map[PeerID]bool)
			poll := time.NewTicker(250 * time.Millisecond)
			defer poll.Stop()

			for ctx.Err() == nil {
				for _, peer := range sub.blockDownloadCandidates() {
					if tried[peer.id] {
						continue
					}
					tried[peer.id] = true
					answer, err := sub.queryFromPeerWithLimits(ctx, peer, tc.query, 4*time.Second, maxBlockDownloadAnswerSize)
					if err != nil {
						t.Logf("peer %x: %v", peer.id[:6], err)
						continue
					}
					items := []any{answer}
					if _, batch := tc.query.(DownloadNextBlocksFull); batch {
						blocks, ok := answer.(NextBlocksFull)
						if !ok || len(blocks.Blocks) != 2 {
							t.Logf("peer %x: %T, %d blocks", peer.id[:6], answer, len(blocks.Blocks))
							continue
						}
						items = blocks.Blocks
					}
					verifiedV2 := 0
					for index, item := range items {
						switch item.(type) {
						case tonnode.DataFull, DataFullCompressed, DataFullCompressedV2:
						default:
							t.Logf("peer %x: %T", peer.id[:6], item)
							continue
						}
						block, err := node.decodeDownloadedBlock(item)
						if err != nil {
							t.Fatalf("peer %x: %v", peer.id[:6], err)
						}
						parent, expected := chain[index], chain[index+1]
						if !block.VerifiedRootHash || !block.ID.Equals(expected) || len(block.Meta.PrevRefs) != 1 || !block.Meta.PrevRefs[0].Equals(parent) {
							t.Fatalf("block or predecessor differs from lite-server chain at %d", expected.SeqNo)
						}
						v2, ok := item.(DataFullCompressedV2)
						if !ok {
							t.Logf("peer %x returned legacy %s, verified block %d", peer.id[:6], block.Kind, block.ID.SeqNo)
							continue
						}
						if len(v2.BlockCompressed) == 0 || v2.BlockCompressed[0] != byte(cell.CompressionImprovedStructureLZ4) {
							t.Fatalf("peer %x returned V2 without ImprovedStructureLZ4", peer.id[:6])
						}
						verifiedV2++
						if _, direct := tc.query.(tonnode.DownloadBlockFull); direct {
							checkTestnetOutboundBlock(t, node, block, v2)
						}
						t.Logf("peer %x returned %s, block %d, proof %d bytes, compressed body %d bytes", peer.id[:6], block.Kind, block.ID.SeqNo, len(v2.Proof), len(v2.BlockCompressed))
					}
					if verifiedV2 == len(items) {
						return
					}
				}
				select {
				case <-poll.C:
				case <-ctx.Done():
				}
			}
			t.Fatalf("no verified V2 answer from %d testnet peers: %v", len(tried), ctx.Err())
		})
	}
}

func checkTestnetOutboundBlock(t *testing.T, node *Node, block *DownloadedBlock, v2 DataFullCompressedV2) {
	t.Helper()
	reply, err := compressBlockFull(&storage.ServedBlockFull{
		ID: block.ID, Block: block.BlockBOC, Proof: block.ProofBOC, IsLink: block.IsLink,
	})
	if err != nil {
		t.Fatal(err)
	}
	recovered, err := node.decodeDownloadedBlock(reply)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(recovered.BlockBOC, block.BlockBOC) || !bytes.Equal(reply.Proof, v2.Proof) {
		t.Fatal("outbound V2 failed to preserve testnet block and proof")
	}
	t.Logf("outbound V2 matches peer structure before LZ4: %t",
		bytes.Equal(testnetImprovedStructure(t, reply.BlockCompressed), testnetImprovedStructure(t, v2.BlockCompressed)))
}

func testnetImprovedStructure(t *testing.T, data []byte) []byte {
	t.Helper()
	if len(data) < 5 {
		t.Fatal("truncated improved BOC header")
	}
	size := binary.BigEndian.Uint32(data[1:5])
	if size == 0 || size > maxOverlayPayloadSize {
		t.Fatalf("unexpected decompressed size: %d", size)
	}
	result := make([]byte, size)
	n, err := lz4.UncompressBlock(data[5:], result)
	if err != nil || n != len(result) {
		t.Fatalf("decompressed %d/%d bytes: %v", n, size, err)
	}
	return result
}
