package archive

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

// compactStateUpdateForImport generates a compact update that rewrites one
// branch of a small tree.
func compactStateUpdateForImport(tb testing.TB) (update, next *cell.Cell) {
	tb.Helper()

	leaf := func(v uint64) *cell.Cell {
		return cell.BeginCell().MustStoreUInt(v, 64).MustStoreSlice(bytes.Repeat([]byte{0x5a}, 48), 384).EndCell()
	}
	branch := func(v uint64) *cell.Cell {
		return cell.BeginCell().MustStoreUInt(v, 32).MustStoreRef(leaf(v)).MustStoreRef(leaf(v + 100)).EndCell()
	}
	previous := cell.BeginCell().MustStoreUInt(1, 8).MustStoreRef(branch(1)).MustStoreRef(branch(2)).EndCell()
	next = cell.BeginCell().MustStoreUInt(2, 8).MustStoreRef(branch(1)).MustStoreRef(branch(3)).EndCell()

	read := cell.NewReadSet(previous)
	read.Record(previous)
	read.Record(previous.MustPeekRef(1))
	read.Record(previous.MustPeekRef(1).MustPeekRef(0))
	read.Record(previous.MustPeekRef(1).MustPeekRef(1))

	update, err := read.CreateCompactMerkleUpdate(next)
	if err != nil {
		tb.Fatal(err)
	}
	applied, err := cell.ApplyCompactMerkleUpdate(context.Background(), previous, update)
	if err != nil {
		tb.Fatal(err)
	}
	if applied.HashKey() != next.HashKey() {
		tb.Fatal("generated compact update produces another state")
	}

	return update, next
}

// versionNineteenBlockFixture turns the real masterchain block fixture into
// the shape a global-version-19 block has: BlockInfo.flags bit 1 set and a
// compact state update. No real block of that version exists yet; the header
// and the rest of the block stay the real ones.
func versionNineteenBlockFixture(t *testing.T) (ton.BlockIDExt, *cell.Cell, *cell.Cell) {
	t.Helper()

	id, data := readMasterchainBlockFixture(t)
	root, err := cell.FromBOC(data)
	if err != nil {
		t.Fatal(err)
	}

	info := root.MustPeekRef(0)
	infoBits := info.BitsSize()
	infoData := info.MustBeginParse().MustLoadSlice(infoBits)
	// block_info#9bc7a987 version:uint32 not_master..vert_seqno_incr:8 bits flags:(## 8)
	infoData[9] |= 2
	infoBuilder := cell.BeginCell().MustStoreSlice(infoData, infoBits)
	for i := 0; i < int(info.RefsNum()); i++ {
		infoBuilder.MustStoreRef(info.MustPeekRef(i))
	}

	update, next := compactStateUpdateForImport(t)
	rootBits := root.BitsSize()
	block := cell.BeginCell().
		MustStoreSlice(root.MustBeginParse().MustLoadSlice(rootBits), rootBits).
		MustStoreRef(infoBuilder.EndCell()).
		MustStoreRef(root.MustPeekRef(1)).
		MustStoreRef(update).
		MustStoreRef(root.MustPeekRef(3)).
		EndCell()

	id.RootHash = block.Hash()

	return id, block, next
}

func TestPrepareImportedBlockAcceptsAVersionNineteenBlock(t *testing.T) {
	id, block, next := versionNineteenBlockFixture(t)

	data, err := cell.ToBlockBOC(block, 0)
	if err != nil {
		t.Fatal(err)
	}
	fileHash := sha256.Sum256(data)
	id.FileHash = fileHash[:]

	withHashes := block.ToBOCWithOptions(cell.BOCSerializeOptions{
		WithCRC32C:    true,
		WithIndex:     true,
		WithCacheBits: true,
		WithIntHashes: true,
	})
	if bytes.Equal(data, withHashes) {
		t.Fatal("fixture serializes the same in both modes: the mode is not exercised")
	}

	prepared, err := prepareImportedBlock(id, data)
	if err != nil {
		t.Fatalf("prepare a mode-23 block with a compact update: %v", err)
	}
	nextHash := next.HashKey()
	if !bytes.Equal(prepared.State.StateRootHash, nextHash[:]) || !bytes.Equal(prepared.Meta.StateRootHash, nextHash[:]) {
		t.Fatalf("state root hash: state=%x meta=%x want=%x", prepared.State.StateRootHash, prepared.Meta.StateRootHash, nextHash[:])
	}
	if !prepared.StateUpdateToCells.Has(nextHash) {
		t.Fatal("prepared cells miss the new state root")
	}

	// The file hash names the bytes of the block's own mode. The same root
	// written with per-cell hashes is another file.
	if _, err = prepareImportedBlock(id, withHashes); err == nil || !strings.Contains(err.Error(), "file hash mismatch") {
		t.Fatalf("mode-31 bytes of a flag-2 block: %v", err)
	}
}

func TestPrepareImportedBlockRejectsABrokenCompactHeader(t *testing.T) {
	id, block, _ := versionNineteenBlockFixture(t)

	update := block.MustPeekRef(2)
	body := update.MustBeginParse().MustLoadSlice(552)
	body[1+32] ^= 0xff
	forged := cell.BeginCell().MustStoreSlice(body, 552).
		MustStoreRef(update.MustPeekRef(0)).MustStoreRef(update.MustPeekRef(1)).EndCell()

	rootBits := block.BitsSize()
	broken := cell.BeginCell().
		MustStoreSlice(block.MustBeginParse().MustLoadSlice(rootBits), rootBits).
		MustStoreRef(block.MustPeekRef(0)).
		MustStoreRef(block.MustPeekRef(1)).
		MustStoreRef(forged).
		MustStoreRef(block.MustPeekRef(3)).
		EndCell()

	data, err := cell.ToBlockBOC(broken, 0)
	if err != nil {
		t.Fatal(err)
	}
	fileHash := sha256.Sum256(data)
	id.RootHash = broken.Hash()
	id.FileHash = fileHash[:]

	if _, err = prepareImportedBlock(id, data); err == nil || !strings.Contains(err.Error(), "new hash mismatch") {
		t.Fatalf("compact header naming another state: %v", err)
	}
}

// A reference-node package of version-19 blocks carries a blockhashes_ entry
// next to each block (the per-cell hash side blob that mode 23 leaves out of
// the block bytes). This node computes those hashes when it opens a block and
// stores no such blob: the entries are skipped, and the block next to them is
// imported from its own bytes.
func TestImportBytesIgnoresBlockHashesEntries(t *testing.T) {
	id, block, _ := versionNineteenBlockFixture(t)
	data, err := cell.ToBlockBOC(block, 0)
	if err != nil {
		t.Fatal(err)
	}
	fileHash := sha256.Sum256(data)
	id.FileHash = fileHash[:]

	classicID, classicData := readMasterchainBlockFixture(t)
	classicID.SeqNo++ // only the entry name matters for the ignored blob

	path := writeTestPackage(t, []testEntry{
		{name: testEntryName("block", id), data: data},
		{name: testEntryName("blockhashes", id), data: []byte{0xde, 0xad, 0xbe, 0xef}},
		{name: testEntryName("proof", id), data: []byte{0x10, 0x02}},
		{name: fmt.Sprintf("blockhashes_%d_%016x_%d_%x", classicID.Workchain, uint64(classicID.Shard), classicID.SeqNo, classicID.RootHash), data: classicData},
	})
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	imported, err := newTestArchiveImporter(t).ImportBytes(context.Background(), &Downloaded{
		MasterchainSeqno: 100,
		ArchiveID:        777,
	}, raw)
	if err != nil {
		t.Fatalf("import a package with blockhashes entries: %v", err)
	}

	stats := imported.Stats
	if stats.Entries != 2 || stats.IgnoredEntries != 2 || stats.Blocks != 1 || stats.Proofs != 1 || stats.FullBlocks != 1 {
		t.Fatalf("unexpected stats: %#v", stats)
	}
	if len(imported.FullBlocks) != 1 || !imported.FullBlocks[0].ID.Equals(&id) || !bytes.Equal(imported.FullBlocks[0].Block, data) {
		t.Fatal("the block next to a blockhashes entry was not imported verbatim")
	}
	if len(imported.PreparedBlocks) != 1 {
		t.Fatalf("prepared %d blocks, want 1", len(imported.PreparedBlocks))
	}
}
