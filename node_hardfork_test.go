package gton

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/xssnick/gton/service/storage"
	"github.com/xssnick/gton/service/storage/pebblestore"

	"github.com/xssnick/tonutils-go/liteclient"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

type storedMasterFixture struct {
	Block struct {
		SeqNo uint32 `json:"seqno"`
	} `json:"block"`
	RawBOCBase64 string `json:"raw_boc_base64"`
}

// saveStoredMaster stores a real masterchain block and the part of its state
// that the block carries as the current state, and returns the block id.
func saveStoredMaster(t *testing.T, dir string) ton.BlockIDExt {
	t.Helper()

	raw, err := os.ReadFile("service/testdata/masterchain_block_fixture.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture storedMasterFixture
	if err = json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	boc, err := base64.StdEncoding.DecodeString(fixture.RawBOCBase64)
	if err != nil {
		t.Fatal(err)
	}
	root, err := cell.FromBOC(boc)
	if err != nil {
		t.Fatal(err)
	}

	id := ton.BlockIDExt{
		Workchain: -1, Shard: topShard, SeqNo: fixture.Block.SeqNo,
		RootHash: root.Hash(), FileHash: bytes.Repeat([]byte{1}, 32),
	}
	block, err := storage.ParseVerifiedBlockCell(id, root)
	if err != nil {
		t.Fatal(err)
	}
	meta, err := storage.BuildBlockMetaFromParsedBlock(id, block)
	if err != nil {
		t.Fatal(err)
	}
	cells, err := storage.PrepareStateUpdateCells(block.StateUpdate)
	if err != nil {
		t.Fatal(err)
	}
	stateRoot, err := cell.MerkleUpdateNewRoot(block.StateUpdate)
	if err != nil {
		t.Fatal(err)
	}
	state, err := storage.ParseStateProof(&id, stateRoot.Virtualize(0), nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	store, err := pebblestore.Open(pebblestore.Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.SaveStateCheckpointEntries(t.Context(), []storage.StateCheckpointBlock{{
		State:    state,
		Artifact: &storage.ServedBlockFull{ID: id, Block: boc, Proof: []byte{1}, Meta: meta},
	}}, cells, &storage.CurrentState{Masterchain: *state})
	if closeErr := store.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// A node whose stored chain is on a branch abandoned by a configured hardfork
// must stop before it serves or continues that chain.
func TestRunNodeStopsOnAbandonedHardforkBranch(t *testing.T) {
	dir := t.TempDir()
	stored := saveStoredMaster(t, dir)
	zero := testZeroStateBlock(0x11, 0x12)

	opts := DefaultNodeOptions()
	opts.Storage.Dir = dir
	opts.GlobalConfig = &liteclient.GlobalConfig{Validator: liteclient.ValidatorConfig{
		ZeroState: liteclient.ConfigBlock{
			Workchain: zero.Workchain, Shard: zero.Shard, RootHash: zero.RootHash, FileHash: zero.FileHash,
		},
		Hardforks: []liteclient.ConfigBlock{{
			Workchain: stored.Workchain, Shard: stored.Shard, SeqNo: stored.SeqNo,
			RootHash: bytes.Repeat([]byte{0xff}, 32), FileHash: bytes.Repeat([]byte{0xfe}, 32),
		}},
	}}

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	err := RunNode(ctx, opts)
	if err == nil || !strings.Contains(err.Error(), "abandoned by configured hardfork") {
		t.Fatalf("node ended with %v, want the hardfork conflict", err)
	}
}
