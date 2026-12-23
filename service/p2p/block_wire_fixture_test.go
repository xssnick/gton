package p2p

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/pierrec/lz4/v4"
	tonnodeapi "github.com/xssnick/tonutils-go/adnl/node"
	"github.com/xssnick/tonutils-go/tl"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

// blockBOCModeCase is one entry of testdata/block_boc_mode/manifest.json: block
// bytes and file hashes produced by the reference C++ node
// (block::serialize_block and vm::std_boc_serialize with modes 23 and 31).
// "Flipped" is the same block with BlockInfo.flags bit 1 toggled.
type blockBOCModeCase struct {
	Name                          string `json:"name"`
	RootHash                      string `json:"root_hash"`
	SerializeBlockMode            int    `json:"serialize_block_mode"`
	SerializeBlockFileHash        string `json:"serialize_block_file_hash"`
	Mode31FileHash                string `json:"mode31_file_hash"`
	Mode23FileHash                string `json:"mode23_file_hash"`
	FlippedRootHash               string `json:"flipped_root_hash"`
	FlippedSerializeBlockMode     int    `json:"flipped_serialize_block_mode"`
	FlippedSerializeBlockFileHash string `json:"flipped_serialize_block_file_hash"`
	FlippedMode31FileHash         string `json:"flipped_mode31_file_hash"`
	FlippedMode23FileHash         string `json:"flipped_mode23_file_hash"`
	Mode23                        string `json:"mode23"`
	Mode31                        string `json:"mode31"`
}

type blockBOCModeManifest struct {
	Cases []blockBOCModeCase `json:"cases"`
}

const blockBOCModeDir = "testdata/block_boc_mode"

// loadBlockBOCModeCases returns the reference cases that carry block bytes.
func loadBlockBOCModeCases(tb testing.TB) []blockBOCModeCase {
	tb.Helper()

	raw, err := os.ReadFile(filepath.Join(blockBOCModeDir, "manifest.json"))
	if err != nil {
		tb.Fatalf("read block boc mode manifest: %v", err)
	}

	var manifest blockBOCModeManifest
	if err = json.Unmarshal(raw, &manifest); err != nil {
		tb.Fatalf("parse block boc mode manifest: %v", err)
	}

	cases := manifest.Cases[:0]
	for _, c := range manifest.Cases {
		if c.Mode23 != "" && c.Mode31 != "" {
			cases = append(cases, c)
		}
	}
	if len(cases) == 0 {
		tb.Fatal("block boc mode manifest has no cases with bytes")
	}
	return cases
}

func blockBOCModeCaseByName(tb testing.TB, name string) blockBOCModeCase {
	tb.Helper()

	for _, c := range loadBlockBOCModeCases(tb) {
		if c.Name == name {
			return c
		}
	}
	tb.Fatalf("block boc mode case %q is not in the manifest", name)
	return blockBOCModeCase{}
}

// bytes returns the reference serialization of the case in the given mode.
func (c blockBOCModeCase) bytes(tb testing.TB, mode int) []byte {
	tb.Helper()

	name := c.Mode31
	if mode == 23 {
		name = c.Mode23
	}

	data, err := os.ReadFile(filepath.Join(blockBOCModeDir, name))
	if err != nil {
		tb.Fatalf("read reference block bytes: %v", err)
	}
	return data
}

func (c blockBOCModeCase) otherMode() int {
	if c.SerializeBlockMode == 23 {
		return 31
	}
	return 23
}

// blockInfoFlagsByte is the offset of flags:(## 8) in block_info#9bc7a987:
// magic(32) version(32) eight header bits(8), then the flags byte.
const blockInfoFlagsByte = 9

// rebuildTestBlock returns root with its info flags XOR-ed with flipFlags and,
// when update is not nil, its state_update replaced.
func rebuildTestBlock(tb testing.TB, root *cell.Cell, flipFlags byte, update *cell.Cell) *cell.Cell {
	tb.Helper()

	info := root.MustPeekRef(0)
	infoBits := info.BitsSize()
	infoData := info.MustBeginParse().MustLoadSlice(infoBits)
	infoData[blockInfoFlagsByte] ^= flipFlags

	ib := cell.BeginCell().MustStoreSlice(infoData, infoBits)
	for i := 0; i < int(info.RefsNum()); i++ {
		ib.MustStoreRef(info.MustPeekRef(i))
	}

	rootBits := root.BitsSize()
	rb := cell.BeginCell().
		MustStoreSlice(root.MustBeginParse().MustLoadSlice(rootBits), rootBits).
		MustStoreRef(ib.EndCell())
	for i := 1; i < int(root.RefsNum()); i++ {
		if i == 2 && update != nil {
			rb.MustStoreRef(update)
			continue
		}
		rb.MustStoreRef(root.MustPeekRef(i))
	}
	return rb.EndCell()
}

// blockWireFixture is a block together with everything needed to put it on
// the wire in each tonNode format.
type blockWireFixture struct {
	root      *cell.Cell
	canonical []byte
	id        ton.BlockIDExt
	isLink    bool
	proofCell *cell.Cell
	proofBOC  []byte
}

// newBlockWireFixture binds root to the given file bytes. canonical is what
// the block id commits to; it is deliberately not derived here so a test can
// pair a root with bytes of the wrong mode.
func newBlockWireFixture(tb testing.TB, root *cell.Cell, canonical []byte) *blockWireFixture {
	tb.Helper()

	var block tlb.Block
	if err := tlb.LoadFromCell(&block, root.MustBeginParse()); err != nil {
		tb.Fatalf("parse fixture block: %v", err)
	}

	rootHash := root.HashKey()
	fileHash := sha256.Sum256(canonical)
	id := ton.BlockIDExt{
		Workchain: block.BlockInfo.Shard.WorkchainID,
		Shard:     int64(block.BlockInfo.Shard.GetShardID()),
		SeqNo:     block.BlockInfo.SeqNo,
		RootHash:  rootHash[:],
		FileHash:  fileHash[:],
	}

	isLink := broadcastProofIsLink(id)
	var signatures *cell.Cell
	if !isLink {
		signatures = testProofSignatureSet()
	}

	proofCell := cell.BeginCell().
		MustStoreUInt(0xc3, 8).
		MustStoreUInt(0, 2).
		MustStoreUInt(uint64(block.BlockInfo.Shard.PrefixBits), 6).
		MustStoreUInt(uint64(uint32(id.Workchain)), 32).
		MustStoreUInt(block.BlockInfo.Shard.ShardPrefix, 64).
		MustStoreUInt(uint64(id.SeqNo), 32).
		MustStoreSlice(id.RootHash, 256).
		MustStoreSlice(id.FileHash, 256).
		MustStoreRef(cell.BeginCell().EndCell()).
		MustStoreMaybeRef(signatures).
		EndCell()

	return &blockWireFixture{
		root:      root,
		canonical: canonical,
		id:        id,
		isLink:    isLink,
		proofCell: proofCell,
		proofBOC:  proofCell.ToBOCWithOptions(cell.BOCSerializeOptions{WithCRC32C: false}),
	}
}

func testLZ4Block(tb testing.TB, data []byte) []byte {
	tb.Helper()

	compressed := make([]byte, lz4.CompressBlockBound(len(data)))
	n, err := lz4.CompressBlock(data, compressed, nil)
	if err != nil {
		tb.Fatalf("lz4 compress: %v", err)
	}
	return compressed[:n]
}

func (f *blockWireFixture) compressed(tb testing.TB, algo cell.CompressionAlgorithm, state *cell.Cell) []byte {
	tb.Helper()

	data, err := cell.CompressBOC([]*cell.Cell{f.root}, algo, state)
	if err != nil {
		tb.Fatalf("compress block with algorithm %d: %v", algo, err)
	}
	return data
}

func (f *blockWireFixture) dataFull() tonnodeapi.DataFull {
	return tonnodeapi.DataFull{ID: f.id, Proof: f.proofBOC, Block: f.canonical, IsLink: f.isLink}
}

// dataFullCompressed is the reference sender's LZ4 over a two-root mode-2 BoC.
func (f *blockWireFixture) dataFullCompressed(tb testing.TB) DataFullCompressed {
	tb.Helper()

	multiRoot := cell.ToBOCWithOptions([]*cell.Cell{f.proofCell, f.root}, cell.BOCSerializeOptions{WithCRC32C: true})
	return DataFullCompressed{ID: f.id, Compressed: testLZ4Block(tb, multiRoot), IsLink: f.isLink}
}

func (f *blockWireFixture) dataFullCompressedV2(tb testing.TB, algo cell.CompressionAlgorithm) DataFullCompressedV2 {
	tb.Helper()

	return DataFullCompressedV2{ID: f.id, Proof: f.proofBOC, BlockCompressed: f.compressed(tb, algo, nil), IsLink: f.isLink}
}

func (f *blockWireFixture) blockBroadcast() tonnodeapi.BlockBroadcast {
	return tonnodeapi.BlockBroadcast{ID: f.id, Proof: f.proofBOC, Data: f.canonical}
}

func (f *blockWireFixture) blockBroadcastCompressed(tb testing.TB) tonnodeapi.BlockBroadcastCompressed {
	tb.Helper()

	multiRoot := cell.ToBOCWithOptions([]*cell.Cell{f.proofCell, f.root}, cell.BOCSerializeOptions{WithCRC32C: true})
	payload, err := tl.Serialize(tonnodeapi.BlockBroadcastCompressedData{ProofData: multiRoot}, true)
	if err != nil {
		tb.Fatalf("serialize block broadcast payload: %v", err)
	}
	return tonnodeapi.BlockBroadcastCompressed{ID: f.id, Compressed: testLZ4Block(tb, payload)}
}

func (f *blockWireFixture) blockBroadcastCompressedV2(tb testing.TB, algo cell.CompressionAlgorithm, state *cell.Cell) tonnodeapi.BlockBroadcastCompressedV2 {
	tb.Helper()

	return tonnodeapi.BlockBroadcastCompressedV2{
		ID:             f.id,
		SignatureSet:   tonnodeapi.SignatureSetOrdinary{},
		Proof:          f.proofBOC,
		DataCompressed: f.compressed(tb, algo, state),
	}
}

func (f *blockWireFixture) candidateBroadcast() tonnodeapi.NewBlockCandidateBroadcast {
	return tonnodeapi.NewBlockCandidateBroadcast{ID: f.id, Data: f.canonical}
}

// candidateBroadcastCompressed is the reference sender's LZ4 over a mode-2
// re-serialization of the block.
func (f *blockWireFixture) candidateBroadcastCompressed(tb testing.TB) tonnodeapi.NewBlockCandidateBroadcastCompressed {
	tb.Helper()

	boc := f.root.ToBOCWithOptions(cell.BOCSerializeOptions{WithCRC32C: true})
	return tonnodeapi.NewBlockCandidateBroadcastCompressed{ID: f.id, Compressed: testLZ4Block(tb, boc)}
}

func (f *blockWireFixture) candidateBroadcastCompressedV2(tb testing.TB, algo cell.CompressionAlgorithm) tonnodeapi.NewBlockCandidateBroadcastCompressedV2 {
	tb.Helper()

	return tonnodeapi.NewBlockCandidateBroadcastCompressedV2{ID: f.id, Compressed: f.compressed(tb, algo, nil)}
}

func mustDecodeHex(tb testing.TB, s string) []byte {
	tb.Helper()

	data, err := hex.DecodeString(s)
	if err != nil {
		tb.Fatalf("decode hex %q: %v", s, err)
	}
	return data
}

// mustBlockFileBOC returns the canonical file bytes of a block root: the bytes
// its file hash covers, in the mode named by its own BlockInfo flag.
func mustBlockFileBOC(root *cell.Cell) []byte {
	boc, err := cell.ToBlockBOC(root, 0)
	if err != nil {
		panic(err)
	}
	return boc
}
