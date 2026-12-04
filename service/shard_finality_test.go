package service

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"os"
	"testing"

	"github.com/xssnick/gton/service/blockproof"
	"github.com/xssnick/gton/service/p2p"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

func TestGenerateShardTopFromDownloadedFinalityProof(t *testing.T) {
	raw, err := os.ReadFile("validator/collator/testdata/tvm_replay_fat_block_66519406.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Block struct {
			Seqno     uint32
			Workchain int32
		}
		Data []byte `json:"block_boc_base64"`
	}
	if err = json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	root, err := cell.FromBOC(fixture.Data)
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256(fixture.Data)
	id := ton.BlockIDExt{Workchain: fixture.Block.Workchain, Shard: topShard, SeqNo: fixture.Block.Seqno, RootHash: root.Hash(), FileHash: hash[:]}
	proof, err := blockproof.BroadcastProofRoot(id, root)
	if err != nil {
		t.Fatal(err)
	}
	link, _, err := blockproof.LinkFromRoot(id, proof)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := blockproof.ParseCell(id, link)
	if err != nil {
		t.Fatal(err)
	}
	info := parsed.Block.BlockInfo
	dict := cell.NewDict(16)
	value := cell.BeginCell().MustStoreSlice(make([]byte, 32), 256).MustStoreUInt(5, 4).MustStoreSlice(make([]byte, 64), 512).EndCell()
	if err = dict.Set(cell.BeginCell().MustStoreUInt(0, 16).EndCell(), value); err != nil {
		t.Fatal(err)
	}
	signatures := cell.BeginCell().MustStoreUInt(0x11, 8).MustStoreUInt(uint64(info.GenValidatorListHashShort), 32).
		MustStoreUInt(uint64(info.GenCatchainSeqno), 32).MustStoreUInt(1, 32).MustStoreUInt(1, 64).MustStoreDict(dict).EndCell()
	event := p2p.BroadcastEvent{Block: id, ShardFinalSignatures: signatures, Downloaded: &p2p.DownloadedBlock{ID: id, Block: root, Proof: link}}
	var coordinator SyncCoordinator
	desc, err := coordinator.shardFinalityDescription(context.Background(), event, 1)
	if err != nil {
		t.Fatal(err)
	}
	checked, err := p2p.ParseShardTopBlockDescription(id, int32(info.GenCatchainSeqno), desc)
	if err != nil {
		t.Fatal(err)
	}
	if len(checked.Description.Chain) != 1 || !checked.Description.Chain[0].Block.Equals(&id) || checked.Description.Chain[0].TopBlockProof.HashKey() != proof.HashKey() {
		t.Fatal("top descriptor does not contain the finalized block's proof link")
	}
}
