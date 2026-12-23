package validator

import (
	"crypto/sha256"
	"strings"
	"testing"

	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"

	"github.com/xssnick/gton/service/validator/groups"
)

// acceptanceFormatBlock is the acceptance fixture block with the given header
// flags and state update, with the id its canonical bytes name.
func acceptanceFormatBlock(t *testing.T, flags uint32, update *cell.Cell) (ton.BlockIDExt, []byte, *cell.Cell) {
	t.Helper()

	shardID := groups.ShardID{Workchain: 0, Shard: -1 << 63}
	root := acceptanceTestBlockRoot(t, shardID, 7, 0x10203040, func(header *tlb.BlockHeader) {
		header.Flags = flags
		if flags&1 != 0 {
			header.GenSoftware = &tlb.GlobalVersion{Version: 19}
		}
	})
	if update != nil {
		refs := make([]*cell.Cell, root.RefsNum())
		for i := range refs {
			refs[i] = root.MustPeekRef(i)
		}
		refs[2] = update
		var err error
		if root, err = root.RebuildWithRefs(refs); err != nil {
			t.Fatal(err)
		}
	}
	// Any bytes that decode to the root do here: acceptance takes the file hash
	// of the bytes it is given and never re-derives the canonical form.
	boc := root.ToBOCWithOptions(cell.BOCSerializeOptions{WithCRC32C: true})
	fileHash := sha256.Sum256(boc)

	return ton.BlockIDExt{
		Workchain: shardID.Workchain, Shard: shardID.Shard, SeqNo: 2,
		RootHash: root.Hash(), FileHash: fileHash[:],
	}, boc, root
}

// An accepted block is read as AcceptBlockQuery reads it: flags <= 3 whatever
// the global version, and a state update in either format by the cell's own
// kind. The binding of both to the version belongs to candidate validation
// alone, so a block in the form of the other version is still a block here.
func TestParseAcceptedBlockAcceptsBothBlockFormats(t *testing.T) {
	fixture := newUpdateFormatFixture(t, 0x81)

	for _, flags := range []uint32{0, 1, 2, 3} {
		for name, update := range map[string]*cell.Cell{"classic": fixture.classic, "compact": fixture.compact} {
			id, boc, _ := acceptanceFormatBlock(t, flags, update)
			_, parsed, err := parseAcceptedBlock(id, boc, nil, false)
			if err != nil {
				t.Fatalf("flags %d with a %s update refused: %v", flags, name, err)
			}
			if err = validateAcceptedBlockHeader(id, parsed); err != nil {
				t.Fatalf("flags %d with a %s update: header refused: %v", flags, name, err)
			}
			if parsed.StateUpdate.HashKeyAt(0) != update.HashKeyAt(0) {
				t.Fatalf("flags %d: parsed another state update", flags)
			}
		}
	}

	for _, flags := range []uint32{4, 6, 0x82} {
		id, boc, _ := acceptanceFormatBlock(t, flags, nil)
		_, parsed, err := parseAcceptedBlock(id, boc, nil, false)
		if err == nil {
			err = validateAcceptedBlockHeader(id, parsed)
		}
		if err == nil || !strings.Contains(err.Error(), "unsupported block header flags") {
			t.Fatalf("header flags %#x = %v, want the flags rejection", flags, err)
		}
	}
}

// What is refused is what unpack_validate_header refuses: an update that is
// neither format, and a compact one whose header is not bound to its own
// right side.
func TestParseAcceptedBlockRejectsMalformedStateUpdate(t *testing.T) {
	fixture := newUpdateFormatFixture(t, 0x82)
	other := newUpdateFormatFixture(t, 0x83)

	compact := fixture.compact.MustBeginParse()
	headerBits := compact.BitsLeft()
	header := compact.MustLoadSlice(headerBits)
	bitmap := compact.MustLoadRef().MustToCell()
	right := compact.MustLoadRef().MustToCell()

	wrongTag := append([]byte(nil), header...)
	wrongTag[0] = 0x05
	for name, update := range map[string]*cell.Cell{
		"ordinary cell":      cell.BeginCell().MustStoreUInt(0x04, 8).EndCell(),
		"wrong tag":          cell.BeginCell().MustStoreSlice(wrongTag, headerBits).MustStoreRef(bitmap).MustStoreRef(right).EndCell(),
		"missing right side": cell.BeginCell().MustStoreSlice(header, headerBits).MustStoreRef(bitmap).EndCell(),
		"right side is not a proof": cell.BeginCell().MustStoreSlice(header, headerBits).
			MustStoreRef(bitmap).MustStoreRef(fixture.successor).EndCell(),
		"right side of another state": cell.BeginCell().MustStoreSlice(header, headerBits).
			MustStoreRef(bitmap).MustStoreRef(other.compact.MustPeekRef(1)).EndCell(),
		"merkle proof instead of an update": right,
	} {
		id, boc, _ := acceptanceFormatBlock(t, 2, update)
		if _, _, err := parseAcceptedBlock(id, boc, nil, false); err == nil ||
			!strings.Contains(err.Error(), "invalid Merkle update in block") {
			t.Fatalf("%s = %v, want the state update refused", name, err)
		}
	}
}
