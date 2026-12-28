package p2p

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	tnstore "github.com/xssnick/gton/service/storage"

	tonnodeapi "github.com/xssnick/tonutils-go/adnl/node"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

type blockWirePath struct {
	name string
	// raw paths carry the file bytes themselves; every other path recreates
	// them from cells.
	raw    bool
	decode func() (*DownloadedBlock, error)
}

// blockWirePaths lists every network decode path of a full block. state is the
// decompression state handed to the state-aware stream; nil leaves that path
// out.
func blockWirePaths(tb testing.TB, f *blockWireFixture, state *cell.Cell) []blockWirePath {
	tb.Helper()

	paths := []blockWirePath{
		{name: "dataFull", raw: true, decode: func() (*DownloadedBlock, error) {
			msg := f.dataFull()
			return decodeRawDownloadedBlock("tonNode.dataFull", msg.ID, msg.Proof, msg.Block, msg.IsLink)
		}},
		{name: "dataFullCompressed", decode: func() (*DownloadedBlock, error) {
			return decodeCompressedBlock(f.dataFullCompressed(tb), false)
		}},
		{name: "blockBroadcast", raw: true, decode: func() (*DownloadedBlock, error) {
			block, _, err := decodeBroadcastBlock(f.blockBroadcast())
			return block, err
		}},
		{name: "blockBroadcastCompressed", decode: func() (*DownloadedBlock, error) {
			block, _, err := decodeBroadcastBlock(f.blockBroadcastCompressed(tb))
			return block, err
		}},
		{name: "newBlockCandidateBroadcast", raw: true, decode: func() (*DownloadedBlock, error) {
			return decodeBlockCandidateBroadcast(f.candidateBroadcast())
		}},
		{name: "newBlockCandidateBroadcastCompressed", decode: func() (*DownloadedBlock, error) {
			return decodeBlockCandidateBroadcast(f.candidateBroadcastCompressed(tb))
		}},
	}

	for _, algo := range []struct {
		name string
		id   cell.CompressionAlgorithm
	}{
		{"baselineLZ4", cell.CompressionBaselineLZ4},
		{"improvedStructureLZ4", cell.CompressionImprovedStructureLZ4},
	} {
		paths = append(paths,
			blockWirePath{name: "dataFullCompressedV2/" + algo.name, decode: func() (*DownloadedBlock, error) {
				return decodeCompressedBlockV2(f.dataFullCompressedV2(tb, algo.id), false)
			}},
			blockWirePath{name: "blockBroadcastCompressedV2/" + algo.name, decode: func() (*DownloadedBlock, error) {
				block, _, err := decodeBlockBroadcastCompressedV2WithProofRoot(f.blockBroadcastCompressedV2(tb, algo.id, nil), nil, f.proofCell, nil)
				return block, err
			}},
			blockWirePath{name: "newBlockCandidateBroadcastCompressedV2/" + algo.name, decode: func() (*DownloadedBlock, error) {
				return decodeBlockCandidateBroadcast(f.candidateBroadcastCompressedV2(tb, algo.id))
			}},
		)
	}

	if state != nil {
		paths = append(paths, blockWirePath{name: "blockBroadcastCompressedV2/improvedStructureLZ4WithState", decode: func() (*DownloadedBlock, error) {
			msg := f.blockBroadcastCompressedV2(tb, cell.CompressionImprovedStructureLZ4WithState, state)
			block, _, err := decodeBlockBroadcastCompressedV2WithProofRoot(msg, state, f.proofCell, nil)
			return block, err
		}})
	}
	return paths
}

// requireBlockWireDecode drives every decode path and requires each to hand
// back exactly the fixture's file bytes.
func requireBlockWireDecode(t *testing.T, f *blockWireFixture, state *cell.Cell) {
	t.Helper()

	for _, path := range blockWirePaths(t, f, state) {
		t.Run(path.name, func(t *testing.T) {
			decoded, err := path.decode()
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			if !bytes.Equal(decoded.BlockBOC, f.canonical) {
				sum := sha256.Sum256(decoded.BlockBOC)
				t.Fatalf("recreated block bytes differ: %d bytes sha256 %x, want %d bytes sha256 %x",
					len(decoded.BlockBOC), sum, len(f.canonical), f.id.FileHash)
			}
			if decoded.Block.HashKey() != f.root.HashKey() {
				t.Fatal("decoded block root differs")
			}
			if !decoded.ID.Equals(&f.id) || !decoded.VerifiedRootHash {
				t.Fatalf("decoded block id = %s verified = %v", tnstore.FormatBlockRef(decoded.ID), decoded.VerifiedRootHash)
			}
		})
	}
}

func parseTestBlockRoot(t *testing.T, data []byte) *cell.Cell {
	t.Helper()

	root, err := cell.FromBOC(data)
	if err != nil {
		t.Fatalf("parse block fixture: %v", err)
	}
	return root
}

// TestBlockWireDecodeReferenceFixtures drives every network decode path with
// blocks serialized by the reference C++ node, in both serialization modes:
// each block in the mode its own BlockInfo flag names, and its flag-toggled
// twin in the other one. The recreated bytes must be the C++ bytes and their
// SHA-256 the C++ file hash.
func TestBlockWireDecodeReferenceFixtures(t *testing.T) {
	driven := map[int]int{}

	for _, c := range loadBlockBOCModeCases(t) {
		t.Run(c.Name, func(t *testing.T) {
			reference := c.bytes(t, c.SerializeBlockMode)
			referenceHash := sha256.Sum256(reference)
			if hex.EncodeToString(referenceHash[:]) != c.SerializeBlockFileHash {
				t.Fatalf("fixture bytes hash %x, manifest %s", referenceHash, c.SerializeBlockFileHash)
			}

			root := parseTestBlockRoot(t, reference)
			if hex.EncodeToString(root.Hash()) != c.RootHash {
				t.Fatalf("fixture root hash %x, manifest %s", root.Hash(), c.RootHash)
			}

			var block tlb.Block
			if err := tlb.LoadFromCell(&block, root.MustBeginParse()); err != nil {
				// the synthetic oracle blocks (C++-built compact updates, filler
				// extra) are not full blocks for the node's metadata parser:
				// drive them through the decompression entry points, which
				// recreate the file bytes before any block parsing
				for _, algo := range []cell.CompressionAlgorithm{cell.CompressionBaselineLZ4, cell.CompressionImprovedStructureLZ4} {
					compressed, compressErr := cell.CompressBOC([]*cell.Cell{root}, algo, nil)
					if compressErr != nil {
						t.Fatalf("compress with algorithm %d: %v", algo, compressErr)
					}

					decoded, recreated, decodeErr := decompressNetworkBlock(compressed)
					if decodeErr != nil {
						t.Fatalf("decompress with algorithm %d: %v", algo, decodeErr)
					}
					if decoded.HashKey() != root.HashKey() || !bytes.Equal(recreated, reference) {
						t.Fatalf("algorithm %d: recreated bytes differ from the reference", algo)
					}
				}
				driven[c.SerializeBlockMode]++
				return
			}

			t.Run("own", func(t *testing.T) {
				requireBlockWireDecode(t, newBlockWireFixture(t, root, reference), nil)
				driven[c.SerializeBlockMode]++
			})

			t.Run("flipped", func(t *testing.T) {
				flipped := rebuildTestBlock(t, root, 2, nil)
				if hex.EncodeToString(flipped.Hash()) != c.FlippedRootHash {
					t.Fatalf("flipped root hash %x, reference %s", flipped.Hash(), c.FlippedRootHash)
				}

				canonical := mustBlockFileBOC(flipped)
				canonicalHash := sha256.Sum256(canonical)
				if hex.EncodeToString(canonicalHash[:]) != c.FlippedSerializeBlockFileHash {
					t.Fatalf("flipped file hash %x, reference %s", canonicalHash, c.FlippedSerializeBlockFileHash)
				}

				requireBlockWireDecode(t, newBlockWireFixture(t, flipped, canonical), nil)
				driven[c.FlippedSerializeBlockMode]++
			})
		})
	}

	if driven[23] == 0 || driven[31] == 0 {
		t.Fatalf("reference blocks driven per mode = %v, want both modes", driven)
	}
}

// TestBlockWireDecodeRejectsWrongModeBytes pins that the serialization mode is
// a function of the block's flag alone: a block id that commits to the other
// mode's bytes can be satisfied by no path, and the other mode's bytes sent raw
// fail the file-hash check of the true id.
func TestBlockWireDecodeRejectsWrongModeBytes(t *testing.T) {
	for _, name := range []string{"block_mainnet_mc_58508098", "block_keyblock_full"} {
		c := blockBOCModeCaseByName(t, name)
		own := c.bytes(t, c.SerializeBlockMode)
		other := c.bytes(t, c.otherMode())
		root := parseTestBlockRoot(t, own)
		flipped := rebuildTestBlock(t, root, 2, nil)

		variants := []struct {
			name  string
			root  *cell.Cell
			own   []byte
			other []byte
		}{
			{name: "flag0_block_as_mode23", root: root, own: own, other: other},
			{
				name:  "flag2_block_as_mode31",
				root:  flipped,
				own:   mustBlockFileBOC(flipped),
				other: flipped.ToBOCWithOptions(cell.BOCSerializeOptions{WithCRC32C: true, WithIndex: true, WithCacheBits: true, WithIntHashes: true}),
			},
		}

		for _, v := range variants {
			t.Run(name+"/"+v.name, func(t *testing.T) {
				if bytes.Equal(v.own, v.other) {
					t.Fatal("fixture modes produce identical bytes")
				}
				if reparsed := parseTestBlockRoot(t, v.other); reparsed.HashKey() != v.root.HashKey() {
					t.Fatal("other-mode bytes hold a different block")
				}

				// the id commits to the wrong mode's bytes
				wrongID := newBlockWireFixture(t, v.root, v.other)
				for _, path := range blockWirePaths(t, wrongID, nil) {
					decoded, err := path.decode()
					if path.raw {
						// raw bytes are taken as sent and match their own hash
						if err != nil {
							t.Fatalf("%s: raw bytes matching the id rejected: %v", path.name, err)
						}
						if !bytes.Equal(decoded.BlockBOC, v.other) {
							t.Fatalf("%s: raw bytes were rewritten", path.name)
						}
						continue
					}
					if err == nil || !strings.Contains(err.Error(), "file hash mismatch") {
						t.Fatalf("%s: err = %v, want file hash mismatch", path.name, err)
					}
				}

				// the true id, wrong-mode bytes on the raw paths
				trueID := newBlockWireFixture(t, v.root, v.own)
				trueID.canonical = v.other
				for _, path := range blockWirePaths(t, trueID, nil) {
					if !path.raw {
						continue
					}
					if _, err := path.decode(); err == nil || !strings.Contains(err.Error(), "file hash mismatch") {
						t.Fatalf("%s: err = %v, want file hash mismatch", path.name, err)
					}
				}
			})
		}
	}
}

func loadCompactUpdateFixture(t *testing.T) (from, to, update *cell.Cell) {
	t.Helper()

	dir := filepath.Join("testdata", "compact_merkle_update", "dict_02_k64_n200_ops30")
	load := func(name string) *cell.Cell {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("read compact update fixture: %v", err)
		}
		return parseTestBlockRoot(t, data)
	}
	return load("from.boc"), load("to.boc"), load("update.boc")
}

// TestBlockWireDecodeCompactStateUpdate carries a block whose state_update is
// a C++-generated CompactMerkleUpdate through every path, both with the mode-23
// flag (a version-19 block) and without it: each path dispatches on the
// update's own format and the block's own flag.
func TestBlockWireDecodeCompactStateUpdate(t *testing.T) {
	from, to, update := loadCompactUpdateFixture(t)
	if update.IsSpecial() {
		t.Fatal("compact update fixture is a special cell")
	}

	header, err := cell.UnpackMerkleUpdateHeader(update)
	if err != nil {
		t.Fatalf("unpack compact update header: %v", err)
	}
	if !header.Compact || header.NewHash != to.HashKey() || header.OldHash != from.HashKey() {
		t.Fatalf("compact update header = %+v", header)
	}

	// any non-nil state satisfies a state-aware stream of a compact block:
	// with no MERKLE_UPDATE cell in the block nothing is restored from it
	unrelatedState := cell.BeginCell().MustStoreUInt(0xC0FFEE, 32).EndCell()

	// file hashes of the grafted blocks as computed by the reference C++
	// block::serialize_block (mu-oracle block-serialize) at 8fc6da30 + 0267a5dd
	referenceFileHash := map[string]string{
		"block_mainnet_mc_58508098/flag2_mode23": "06207aa98968ba5ae059e832638268532abbca5426a4a90807884b2d89decd8e",
		"block_mainnet_mc_58508098/flag0_mode31": "4ff292460265f58c405081f5db0b23ce556b4040479f6be8a7cf8412c3e171d8",
		"block_keyblock_full/flag2_mode23":       "0befee58e36e31319a80ea74d34317837664d9f0af47164770600ad81662c763",
		"block_keyblock_full/flag0_mode31":       "f2264950508e8b5ef5563be2245ad5b95647bd1ef062cf15b89ef77e3e426c53",
	}

	for _, name := range []string{"block_mainnet_mc_58508098", "block_keyblock_full"} {
		c := blockBOCModeCaseByName(t, name)
		base := parseTestBlockRoot(t, c.bytes(t, c.SerializeBlockMode))

		for _, v := range []struct {
			name      string
			flipFlags byte
			intHashes bool
		}{
			{name: "flag2_mode23", flipFlags: 2, intHashes: false},
			{name: "flag0_mode31", flipFlags: 0, intHashes: true},
		} {
			t.Run(name+"/"+v.name, func(t *testing.T) {
				root := rebuildTestBlock(t, base, v.flipFlags, update)
				canonical := mustBlockFileBOC(root)
				if sum := sha256.Sum256(canonical); hex.EncodeToString(sum[:]) != referenceFileHash[name+"/"+v.name] {
					t.Fatalf("file hash %x, reference %s", sum, referenceFileHash[name+"/"+v.name])
				}
				explicit := root.ToBOCWithOptions(cell.BOCSerializeOptions{
					WithCRC32C: true, WithIndex: true, WithCacheBits: true, WithIntHashes: v.intHashes,
				})
				if !bytes.Equal(canonical, explicit) {
					t.Fatal("block file bytes do not follow the block's flag")
				}

				f := newBlockWireFixture(t, root, canonical)
				requireBlockWireDecode(t, f, unrelatedState)

				decoded, err := decodeCompressedBlockV2(f.dataFullCompressedV2(t, cell.CompressionImprovedStructureLZ4), false)
				if err != nil {
					t.Fatalf("decode: %v", err)
				}
				if decoded.StateUpdate.IsSpecial() || decoded.StateUpdate.HashKey() != update.HashKey() {
					t.Fatal("decoded state update is not the compact update")
				}
				if !bytes.Equal(decoded.Meta.StateRootHash, header.NewHash[:]) {
					t.Fatalf("block meta state root hash %x, compact header new hash %x", decoded.Meta.StateRootHash, header.NewHash)
				}
			})
		}
	}
}

// A compact update has no standalone verdict, but its header is still checked
// on the download path, where the classic format gets its full walk.
func TestDownloadRejectsMalformedCompactStateUpdate(t *testing.T) {
	_, _, update := loadCompactUpdateFixture(t)

	// keep the header fields, replace the right MerkleProof with a plain cell
	malformed := cell.BeginCell().
		MustStoreSlice(update.MustBeginParse().MustLoadSlice(update.BitsSize()), update.BitsSize()).
		MustStoreRef(update.MustPeekRef(0)).
		MustStoreRef(cell.BeginCell().MustStoreUInt(1, 8).EndCell()).
		EndCell()
	if _, err := tnstore.ValidateStateUpdateWithoutParent(malformed); !errors.Is(err, cell.ErrMerkleUpdateInvalid) {
		t.Fatalf("malformed compact update err = %v, want %v", err, cell.ErrMerkleUpdateInvalid)
	}
	if _, err := tnstore.ValidateStateUpdateWithoutParent(update); err != nil {
		t.Fatalf("valid compact update rejected: %v", err)
	}

	c := blockBOCModeCaseByName(t, "block_mainnet_mc_58508098")
	root := rebuildTestBlock(t, parseTestBlockRoot(t, c.bytes(t, c.SerializeBlockMode)), 2, malformed)
	f := newBlockWireFixture(t, root, mustBlockFileBOC(root))

	msg := f.dataFull()
	if _, err := decodeRawDownloadedBlock("tonNode.dataFull", msg.ID, msg.Proof, msg.Block, msg.IsLink); err == nil {
		t.Fatal("downloaded block with a malformed compact update accepted")
	}
}

type testRecordingCompressedStateProvider struct {
	state      *cell.Cell
	remembered chan *tnstore.BlockState
}

func (p *testRecordingCompressedStateProvider) StateRootForCompressedBlock(context.Context, ton.BlockIDExt) (*cell.Cell, error) {
	return p.state, nil
}

func (p *testRecordingCompressedStateProvider) RememberCompressedBlockState(state *tnstore.BlockState) bool {
	p.remembered <- state
	return false
}

// The state-aware decode chain materializes the next state by applying the
// decoded update to the state the block was decompressed against; for a
// compact update that is the compact apply.
func TestCompressedStateChainAppliesCompactUpdate(t *testing.T) {
	from, to, update := loadCompactUpdateFixture(t)

	// the shard block fixture has a single predecessor, as the chain requires
	base := testPeerBlockRoot(t, 0, 7)
	root := rebuildTestBlock(t, base, 2, update)
	f := newBlockWireFixture(t, root, mustBlockFileBOC(root))
	proofBOC := testPeerBlockProofEnvelopeBOC(t, f.id, root, nil)
	proofRoot := parseTestBlockRoot(t, proofBOC)

	node := newTestNode(t)
	node.stateArtifacts = newTestPebbleStore(t)
	provider := &testRecordingCompressedStateProvider{state: from, remembered: make(chan *tnstore.BlockState, 1)}
	node.compressedState = provider

	msg := f.blockBroadcastCompressedV2(t, cell.CompressionImprovedStructureLZ4WithState, from)
	msg.Proof = proofBOC
	decoded, _, err := node.decodeBroadcastBlock(context.Background(), msg, proofRoot, nil)
	if err != nil {
		t.Fatalf("decode state-aware compact block: %v", err)
	}
	if !bytes.Equal(decoded.BlockBOC, f.canonical) {
		t.Fatal("recreated block bytes differ")
	}

	select {
	case state := <-provider.remembered:
		if !state.Block.Equals(&f.id) || state.Cell.HashKey() != to.HashKey() {
			t.Fatalf("chained state %x for %s, want %x", state.Cell.Hash(), tnstore.FormatBlockRef(state.Block), to.Hash())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("compact update was not applied to the decompression state")
	}
}

// fullBlockOfSize builds a parseable block whose file bytes are exactly size
// bytes long, by hanging a filler tree off its value flow.
func fullBlockOfSize(t *testing.T, size int) *blockWireFixture {
	t.Helper()

	const leafBytes = 127

	base := testPeerBlockRoot(t, 0, 9)
	build := func(leaves int, tailBytes int) *cell.Cell {
		counter := uint64(0)
		leaf := func(n int) *cell.Cell {
			data := make([]byte, n)
			for i := 0; i+8 <= n; i += 8 {
				counter++
				binary.BigEndian.PutUint64(data[i:], counter*0x9E3779B97F4A7C15)
			}
			return cell.BeginCell().MustStoreSlice(data, uint(n)*8).EndCell()
		}

		level := make([]*cell.Cell, 0, leaves+1)
		for i := 0; i < leaves; i++ {
			level = append(level, leaf(leafBytes))
		}
		level = append(level, leaf(tailBytes))

		for len(level) > 1 {
			next := make([]*cell.Cell, 0, len(level)/4+1)
			for i := 0; i < len(level); i += 4 {
				b := cell.BeginCell()
				for j := i; j < i+4 && j < len(level); j++ {
					b.MustStoreRef(level[j])
				}
				next = append(next, b.EndCell())
			}
			level = next
		}

		valueFlow := level[0]
		rb := cell.BeginCell().
			MustStoreSlice(base.MustBeginParse().MustLoadSlice(base.BitsSize()), base.BitsSize()).
			MustStoreRef(base.MustPeekRef(0)).
			MustStoreRef(valueFlow)
		for i := 2; i < int(base.RefsNum()); i++ {
			rb.MustStoreRef(base.MustPeekRef(i))
		}
		return rb.EndCell()
	}

	// the size is linear in the leaf count up to the serializer's bookkeeping;
	// converge on the leaf count, then trim with the tail leaf's length
	leaves := size / (leafBytes + 8)
	tail := 64
	for attempt := 0; attempt < 16; attempt++ {
		root := build(leaves, tail)
		boc := mustBlockFileBOC(root)
		diff := size - len(boc)
		if diff == 0 {
			return newBlockWireFixture(t, root, boc)
		}

		if newTail := tail + diff; newTail >= 8 && newTail <= leafBytes {
			tail = newTail
			continue
		}
		leaves += diff / (leafBytes + 8)
		tail = 64
	}

	t.Fatalf("could not build a block of exactly %d bytes", size)
	return nil
}

// TestFullBlockSizeCap pins the reference FullNode::max_block_size() bound on
// every path: file bytes of exactly 4 MiB pass, one byte more is rejected, and
// the bound is checked before the file hash.
func TestFullBlockSizeCap(t *testing.T) {
	atCap := fullBlockOfSize(t, maxFullBlockBytes)
	for _, path := range blockWirePaths(t, atCap, nil) {
		decoded, err := path.decode()
		if err != nil {
			t.Fatalf("%s: block of exactly %d bytes rejected: %v", path.name, maxFullBlockBytes, err)
		}
		if len(decoded.BlockBOC) != maxFullBlockBytes {
			t.Fatalf("%s: recreated %d bytes", path.name, len(decoded.BlockBOC))
		}
	}

	overCap := fullBlockOfSize(t, maxFullBlockBytes+1)
	// a wrong file hash must not mask the size verdict
	overCap.id.FileHash = bytes.Repeat([]byte{0xEE}, 32)
	for _, path := range blockWirePaths(t, overCap, nil) {
		if _, err := path.decode(); err == nil || !strings.Contains(err.Error(), "block size too big") {
			t.Fatalf("%s: err = %v, want block size too big", path.name, err)
		}
	}
}

func TestRawBlockFileCheckedBeforeBOC(t *testing.T) {
	n := newTestNode(t)
	bad := []byte{1, 2, 3}
	id := ton.BlockIDExt{RootHash: make([]byte, 32), FileHash: make([]byte, 32)}
	// Both BoCs are invalid. A parse error would mean we already did work
	// on a reply which could have been discarded using its file bytes.
	msg := tonnodeapi.DataFull{ID: id, Proof: bad, Block: bad}
	if _, err := n.decodeDownloadedBlock(msg); !errors.Is(err, errBlockFileHashMismatch) {
		t.Fatalf("dataFull: %v", err)
	}
	if _, err := decodeRawBlockCandidateBroadcast("candidate", id, bad); !errors.Is(err, errBlockFileHashMismatch) {
		t.Fatalf("candidate: %v", err)
	}

	msg.Block = make([]byte, maxFullBlockBytes+1)
	if _, err := n.decodeDownloadedBlock(msg); err == nil || !strings.Contains(err.Error(), "block size too big") {
		t.Fatalf("oversized dataFull: %v", err)
	}

	msg.Block = bad
	sum := sha256.Sum256(bad)
	msg.ID.FileHash = sum[:]
	if _, err := n.decodeDownloadedBlock(msg); err == nil || !strings.Contains(err.Error(), "proof") {
		t.Fatalf("matching hash must still verify the proof: %v", err)
	}
}
