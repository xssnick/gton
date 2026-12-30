package p2p

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/pierrec/lz4/v4"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

func testBlockRootWithMsgDescs(t *testing.T, in, out *cell.Cell) *cell.Cell {
	t.Helper()

	var block tlb.Block
	if err := tlb.LoadFromCell(&block, testPeerBlockRoot(t, 0, 7).MustBeginParse()); err != nil {
		t.Fatalf("parse base block: %v", err)
	}
	block.Extra.InMsgDesc = in
	block.Extra.OutMsgDesc = out

	root, err := tlb.ToCell(&block)
	if err != nil {
		t.Fatalf("build block: %v", err)
	}
	return root
}

// compressWithDuplicateCell returns a structural payload of root that lists one
// cell twice. The compressor never does that, so near, which differs from root
// in one bit of one cell, is compressed and that bit is flipped in the stream.
func compressWithDuplicateCell(t *testing.T, root, near *cell.Cell) []byte {
	t.Helper()

	compressed, err := cell.CompressBOC([]*cell.Cell{near}, cell.CompressionImprovedStructureLZ4, nil)
	if err != nil {
		t.Fatalf("compress block: %v", err)
	}
	stream := make([]byte, binary.BigEndian.Uint32(compressed[1:5]))
	if _, err = lz4.UncompressBlock(compressed[5:], stream); err != nil {
		t.Fatalf("decompress stream: %v", err)
	}

	for bit := range len(stream) * 8 {
		stream[bit/8] ^= 0x80 >> (bit % 8)
		payload := append(bytes.Clone(compressed[:5]), testLZ4Block(t, stream)...)
		stream[bit/8] ^= 0x80 >> (bit % 8)

		decoded, blockBOC, err := decompressNetworkBlock(payload)
		if err != nil || decoded.HashKey() != root.HashKey() {
			continue
		}
		if bytes.Equal(blockBOC, mustBlockFileBOC(root)) {
			t.Fatal("the payload does not carry a duplicate cell")
		}
		return payload
	}
	t.Fatal("no bit of the stream turns the near block into the wanted one")
	return nil
}

// bocWithDuplicateCell returns a BOC of root that lists one cell twice, built
// like compressWithDuplicateCell. The flipped bit costs the BOC its checksum, so
// near is serialized without one.
func bocWithDuplicateCell(t *testing.T, root, near *cell.Cell) []byte {
	t.Helper()

	boc := near.ToBOCWithOptions(cell.BOCSerializeOptions{})
	for bit := range len(boc) * 8 {
		boc[bit/8] ^= 0x80 >> (bit % 8)
		decoded, blockBOC, err := cell.ReserializeBlockBOC(boc)
		// A bit of a reference index can give the same root without a duplicate.
		if err == nil && decoded.HashKey() == root.HashKey() && !bytes.Equal(blockBOC, mustBlockFileBOC(root)) {
			return boc
		}
		boc[bit/8] ^= 0x80 >> (bit % 8)
	}
	t.Fatal("no bit of the BOC turns the near block into the wanted one")
	return nil
}

// The reference node deduplicates cells when it recreates the block file, so a
// compressed block listing a cell twice is valid and has the canonical hash.
func TestCompressedBlockWithDuplicateCellsIsAccepted(t *testing.T) {
	desc := cell.BeginCell().MustStoreUInt(0xA5A5A5A4, 32).EndCell()
	nearDesc := cell.BeginCell().MustStoreUInt(0xA5A5A5A5, 32).EndCell()
	root := testBlockRootWithMsgDescs(t, desc, desc)
	near := testBlockRootWithMsgDescs(t, desc, nearDesc)
	payload := compressWithDuplicateCell(t, root, near)
	f := newBlockWireFixture(t, root, mustBlockFileBOC(root))

	full := f.dataFullCompressedV2(t, cell.CompressionImprovedStructureLZ4)
	full.BlockCompressed = payload
	candidate := f.candidateBroadcastCompressedV2(t, cell.CompressionImprovedStructureLZ4)
	candidate.Compressed = payload
	candidateV1 := f.candidateBroadcastCompressed(t)
	candidateV1.Compressed = testLZ4Block(t, bocWithDuplicateCell(t, root, near))
	broadcast := f.blockBroadcastCompressedV2(t, cell.CompressionImprovedStructureLZ4, nil)
	broadcast.DataCompressed = payload

	fromFull, err := decodeCompressedBlockV2(full, false)
	if err != nil {
		t.Fatalf("decode dataFullCompressedV2: %v", err)
	}
	fromCandidate, err := decodeBlockCandidateBroadcast(candidate)
	if err != nil {
		t.Fatalf("decode newBlockCandidateBroadcastCompressedV2: %v", err)
	}
	fromCandidateV1, err := decodeBlockCandidateBroadcast(candidateV1)
	if err != nil {
		t.Fatalf("decode newBlockCandidateBroadcastCompressed: %v", err)
	}
	fromBroadcast, _, err := decodeBlockBroadcastCompressedV2WithProofRoot(broadcast, nil, f.proofCell, nil)
	if err != nil {
		t.Fatalf("decode blockBroadcastCompressedV2: %v", err)
	}

	for _, decoded := range []*DownloadedBlock{fromFull, fromCandidate, fromCandidateV1, fromBroadcast} {
		if !bytes.Equal(decoded.BlockBOC, f.canonical) {
			t.Fatalf("%s: block file is not canonical", decoded.Kind)
		}
	}
}
