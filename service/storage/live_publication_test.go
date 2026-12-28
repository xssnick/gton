package storage

import (
	"bytes"
	"crypto/sha256"
	"runtime"
	"testing"

	"github.com/xssnick/tonutils-go/tvm/cell"
)

func TestLiveBlockPublicationReusesOnlyImmutableFields(t *testing.T) {
	root := cell.BeginCell().MustStoreUInt(123, 32).EndCell()
	data := root.ToBOC()
	sum := sha256.Sum256(data)
	id := testLiveBlockCacheBlockID(99)
	id.RootHash, id.FileHash = root.Hash(), sum[:]
	cache := NewLiveBlockCache(1, DefaultLiveBlockCacheMaxBytes)
	meta := &BlockMeta{ID: id, GenUTime: 10, StateRootHash: bytes.Repeat([]byte{7}, 32)}
	first := LiveBlockCacheArtifacts{
		Block: id, BlockData: data, Meta: meta, VerifiedRoot: root,
		Proofs: []LiveBlockProofArtifact{
			{Kind: ServedProofBlock, Data: []byte{1}},
			{Kind: ServedProofBlockLink, Data: []byte{2}},
		},
	}
	if err := cache.PublishLiveBlockArtifacts(first); err != nil {
		t.Fatal(err)
	}
	old, err := cache.cachedBlock(id)
	if err != nil {
		t.Fatal(err)
	}
	meta.GenUTime = 11
	meta.StateRootHash[0] = 8
	if err := cache.PublishLiveBlockArtifacts(LiveBlockCacheArtifacts{
		Block: id, Meta: meta, Proofs: []LiveBlockProofArtifact{
			{Kind: ServedProofBlockLink, Data: []byte{3}},
			{Kind: ServedProofBlockLink, Data: []byte{4}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if old.meta.GenUTime != 10 || old.meta.StateRootHash[0] != 7 || !bytes.Equal(old.proofs[ServedProofBlockLink], []byte{2}) {
		t.Fatal("prior publication changed")
	}
	next, err := cache.cachedBlock(id)
	if err != nil || next == old || next.meta.GenUTime != 11 || next.meta.StateRootHash[0] != 8 {
		t.Fatal("metadata replacement", err)
	}
	if !bytes.Equal(next.proofs[ServedProofBlock], []byte{1}) || !bytes.Equal(next.proofs[ServedProofBlockLink], []byte{4}) {
		t.Fatal("wrong proof precedence")
	}
	if next.rootHint().Value() != root {
		t.Fatal("root lost with metadata")
	}
	if err := cache.PublishLiveBlockArtifacts(LiveBlockCacheArtifacts{Block: id, BlockData: bytes.Clone(data)}); err != nil {
		t.Fatal(err)
	}
	replaced, err := cache.cachedBlock(id)
	if err != nil {
		t.Fatal(err)
	}
	if replaced.rootHint().Value() != nil {
		t.Fatal("replaced data still bound to root")
	}
	runtime.KeepAlive(root)
}
