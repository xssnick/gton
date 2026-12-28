package validator

import (
	"bytes"
	"crypto/sha256"
	"testing"

	"github.com/xssnick/tonutils-go/tvm/cell"

	"github.com/xssnick/gton/service/validator/simplex"
)

// receiveFixtureWithInfoFlags is the mainnet receive fixture with
// BlockInfo.flags replaced, which is all that separates a block serialized
// without per-cell hashes from one serialized with them. The block is rebuilt
// from its own cells, so the root hash changes with the flag and everything
// else about the candidate's shape — cell count, depth, sharing with the
// collated half — stays that of the real block.
func receiveFixtureWithInfoFlags(tb testing.TB, shape receiveFixtureShape, flags byte) receiveFixture {
	tb.Helper()

	fixture := loadReceiveFixture(tb, shape)
	root := fixture.roots[0]
	rootSlice := root.MustBeginParse()
	rootData := rootSlice.MustLoadSlice(rootSlice.BitsLeft())
	info := rootSlice.MustLoadRef()
	infoBits := info.BitsLeft()
	infoData := info.MustLoadSlice(infoBits)
	if infoData[9]&1 != flags&1 {
		tb.Fatal("the fixture block's gen_software presence cannot be changed by rewriting its flags")
	}
	infoData[9] = flags
	rebuiltInfo := cell.BeginCell().MustStoreSlice(infoData, infoBits)
	for info.RefsNum() > 0 {
		rebuiltInfo.MustStoreRef(info.MustLoadRef().MustToCell())
	}
	rebuilt := cell.BeginCell().MustStoreSlice(rootData, uint(len(rootData))*8).MustStoreRef(rebuiltInfo.EndCell())
	for rootSlice.RefsNum() > 0 {
		rebuilt.MustStoreRef(rootSlice.MustLoadRef().MustToCell())
	}

	roots := append([]*cell.Cell{rebuilt.EndCell()}, fixture.roots[1:]...)
	combined, err := cell.ToBOCWithOptionsErr(roots, cell.BOCSerializeOptions{WithCRC32C: true})
	if err != nil {
		tb.Fatal(err)
	}
	// Parsed back for the same reason the base fixture is: the receiver holds
	// the roots of one combined BOC, whose halves share cells.
	if roots, err = cell.FromBOCMultiRoot(combined); err != nil {
		tb.Fatal(err)
	}
	fixture.combined = combined
	fixture.roots = roots
	fixture.rootHash = roots[0].Hash()

	return fixture
}

// A received candidate's block bytes are recreated from the decoded root, and
// its file hash is the digest of exactly those bytes. The reference chooses
// the serialization by BlockInfo.flags bit 1 alone (block::serialize_block in
// consensus/payload.cpp), so a block that sets the bit must come out without
// per-cell hashes on both protocol branches, and one that does not must come
// out as it always has.
func TestCandidateReceiveSerializesByTheBlockFlag(t *testing.T) {
	withHashes := cell.BOCSerializeOptions{WithCRC32C: true, WithIndex: true, WithCacheBits: true, WithIntHashes: true}
	withoutHashes := cell.BOCSerializeOptions{WithCRC32C: true, WithIndex: true, WithCacheBits: true}

	base := loadReceiveFixture(t, fixtureFullCollated)
	baseFlags := base.roots[0].MustBeginParse().MustLoadRef().MustLoadSlice(80)[9]
	for _, test := range []struct {
		name    string
		flags   byte
		options cell.BOCSerializeOptions
		other   cell.BOCSerializeOptions
	}{
		{name: "mode 31", flags: baseFlags &^ 2, options: withHashes, other: withoutHashes},
		{name: "mode 23", flags: baseFlags | 2, options: withoutHashes, other: withHashes},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := receiveFixtureWithInfoFlags(t, fixtureFullCollated, test.flags)
			want, err := fixture.roots[0].ToBOCWithOptionsErr(test.options)
			if err != nil {
				t.Fatal(err)
			}
			other, err := fixture.roots[0].ToBOCWithOptionsErr(test.other)
			if err != nil {
				t.Fatal(err)
			}
			if bytes.Equal(want, other) {
				t.Fatal("the fixture block serializes identically in both modes and tests nothing")
			}
			wantHash, err := cell.ComputeFileHash(fixture.roots[0])
			if err != nil {
				t.Fatal(err)
			}
			if wantHash != sha256.Sum256(want) {
				t.Fatal("the library file hash is not the digest of the mode the flag selects")
			}

			for _, protocolVersion := range []uint8{1, 2} {
				payload := mustFinishPayload(t, receiveFixtureCodec(t, protocolVersion), fixture)
				if !bytes.Equal(payload.blockBOC, want) {
					t.Fatalf("protocol %d block BOC is not the serialization its flags select: %d vs %d bytes",
						protocolVersion, len(payload.blockBOC), len(want))
				}
				if payload.fileHash != wantHash {
					t.Fatalf("protocol %d file hash is not the digest of the canonical block bytes", protocolVersion)
				}
			}
		})
	}

	// flags above 3 are not a BlockInfo at all. The reference fails to unpack
	// the block and has no default mode to fall back to; neither does this.
	fixture := receiveFixtureWithInfoFlags(t, fixtureFullCollated, baseFlags|4)
	for _, protocolVersion := range []uint8{1, 2} {
		_, err := receiveFixtureCodec(t, protocolVersion).finishPayload(
			receiveFixtureBlockSeq,
			fixture.rootHash,
			fixture.roots,
			simplex.PayloadCellHint(fixture.combined, nil),
		)
		if err == nil {
			t.Fatalf("protocol %d serialized a block whose header flags are out of range", protocolVersion)
		}
	}
}

// BenchmarkCandidateFinishPayloadBlockMode is BenchmarkCandidateFinishPayload
// on the same mainnet block in both serializations, so the cost of the flag is
// read off one fixture.
func BenchmarkCandidateFinishPayloadBlockMode(b *testing.B) {
	base := loadReceiveFixture(b, fixtureFullCollated)
	baseFlags := base.roots[0].MustBeginParse().MustLoadRef().MustLoadSlice(80)[9]
	for _, mode := range []struct {
		name  string
		flags byte
	}{{"mode31", baseFlags &^ 2}, {"mode23", baseFlags | 2}} {
		fixture := receiveFixtureWithInfoFlags(b, fixtureFullCollated, mode.flags)
		hint := simplex.PayloadCellHint(fixture.combined, nil)
		for _, protocolVersion := range []uint8{2, 1} {
			codec := receiveFixtureCodec(b, protocolVersion)
			b.Run(mode.name+map[uint8]string{1: "/protocol1", 2: "/protocol2"}[protocolVersion], func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if _, err := codec.finishPayload(
						receiveFixtureBlockSeq,
						fixture.rootHash,
						fixture.roots,
						hint,
					); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
