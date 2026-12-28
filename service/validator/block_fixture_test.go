package validator

import (
	"testing"

	"github.com/xssnick/tonutils-go/tvm/cell"
)

// testBlockRoot wraps body into the smallest tree cell.BlockBOCOptions accepts
// as a block: block#11ef55aa with a well-formed masterchain block_info as its
// first reference and body as its extra. The candidate wire recreates block
// bytes from the decoded root by the block's own flags, as the reference
// block::serialize_block does, so a fixture root has to be a block for the
// file hash to mean anything. flags is BlockInfo.flags: bit 1 selects the
// serialization without per-cell hashes.
func testBlockRoot(flags uint64, body *cell.Cell) *cell.Cell {
	info := cell.BeginCell().
		MustStoreUInt(0x9bc7a987, 32). // block_info
		MustStoreUInt(0, 32).          // version
		MustStoreUInt(0, 8).           // not_master .. vert_seqno_incr
		MustStoreUInt(flags, 8).
		MustStoreUInt(1, 32). // seq_no
		MustStoreUInt(0, 32). // vert_seq_no
		MustStoreSlice(make([]byte, 49), 392)
	if flags&1 != 0 {
		info.MustStoreUInt(0xc4, 8).MustStoreUInt(19, 32).MustStoreUInt(0, 64) // gen_software
	}
	info.MustStoreRef(cell.BeginCell().EndCell()) // prev_ref

	return cell.BeginCell().
		MustStoreUInt(0x11ef55aa, 32).
		MustStoreInt(-239, 32).
		MustStoreRef(info.EndCell()).
		MustStoreRef(cell.BeginCell().MustStoreUInt(1, 8).EndCell()).
		MustStoreRef(cell.BeginCell().MustStoreUInt(2, 8).EndCell()).
		MustStoreRef(body).
		EndCell()
}

// testBlockBOC is the canonical file serialization of a fixture block.
func testBlockBOC(tb testing.TB, root *cell.Cell) []byte {
	tb.Helper()

	boc, err := cell.ToBlockBOC(root, 0)
	if err != nil {
		tb.Fatal(err)
	}

	return boc
}
