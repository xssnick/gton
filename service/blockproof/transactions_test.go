package blockproof

import (
	"bytes"
	"math"
	"testing"

	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

func TestAccountTransactionsMatchesInlineIterator(t *testing.T) {
	tx := cell.BeginCell().MustStoreUInt(7, 4).EndCell()
	extra := cell.BeginCell().MustStoreUInt(11, 4).EndCell()
	tail := cell.BeginCell().MustStoreUInt(12, 4).EndCell()
	for _, lt := range []uint64{0, 1, 1 << 63, math.MaxUint64 - 1, math.MaxUint64} {
		for _, withExtra := range []bool{false, true} {
			// The transaction dictionary is embedded between unrelated fields.
			b := cell.BeginCell().MustStoreUInt(0x5, 4).MustStoreUInt(0b10_1000000, 9).
				MustStoreUInt(lt, 64).MustStoreUInt(1, 4).MustStoreUInt(42, 8).MustStoreBoolBit(withExtra)
			if withExtra {
				b.MustStoreRef(extra)
			}
			root := b.MustStoreRef(tx).MustStoreUInt(9, 4).MustStoreRef(tail).EndCell()
			for _, reverse := range []bool{false, true} {
				for _, inclusive := range []bool{false, true} {
					for _, start := range []*uint64{nil, &lt, new(lt - 1), new(lt + 1)} {
						refProof := NewProofBuilder(root)
						fastProof := NewProofBuilder(root)
						refSrc := refProof.Root().MustBeginParse()
						src := fastProof.Root().MustBeginParse()
						refSrc.MustLoadUInt(4)
						src.MustLoadUInt(4)

						var ref *cell.AugDictIterator
						var err error
						if start == nil {
							ref, err = refSrc.AugDictInlineIterator(64, tlb.AugAccountTransactions{}, skipTransactionRef, reverse, false)
						} else {
							key := cell.BeginCell().MustStoreUInt(*start, 64).EndCell()
							ref, err = refSrc.AugDictInlineIteratorAt(64, tlb.AugAccountTransactions{}, skipTransactionRef, key, reverse, false, inclusive)
						}
						if err != nil {
							t.Fatal(err)
						}
						it, err := AccountTransactions(src, start, reverse, inclusive)
						if err != nil {
							t.Fatal(err)
						}
						if src.BitsLeft() != 4 || src.RefsNum() != 1 || src.MustLoadUInt(4) != 9 {
							t.Fatal("cursor consumed the wrong fields")
						}
						if got, want := it.Next(), ref.Next(); got != want {
							t.Fatalf("LT=%d reverse=%t inclusive=%t: got %t want %t", lt, reverse, inclusive, got, want)
						} else if got {
							cur := ref.View()
							expected, err := cur.Value.LoadRefCell()
							if err != nil {
								t.Fatal(err)
							}
							if it.LT != cur.Key.MustLoadUInt(64) || it.Cell.HashKey() != expected.HashKey() || it.Cell.HashKey() != tx.HashKey() {
								t.Fatal("wrong transaction")
							}
							// Open the returned cell to exercise trace ownership.
							it.Cell.MustBeginParse()
							expected.MustBeginParse()
						}
						if it.Next() || it.Err() != nil || ref.Err() != nil {
							t.Fatalf("invalid end of iteration: %v / %v", it.Err(), ref.Err())
						}
						want, err := refProof.CreateProof()
						if err != nil {
							t.Fatal(err)
						}
						got, err := fastProof.CreateProof()
						if err != nil {
							t.Fatal(err)
						}
						if !bytes.Equal(got.ToBOC(), want.ToBOC()) {
							t.Fatalf("LT=%d reverse=%t inclusive=%t: different proof", lt, reverse, inclusive)
						}
					}
				}
			}
		}
	}
}

func TestAccountTransactionsOtherLabelsAndErrors(t *testing.T) {
	tx := cell.BeginCell().MustStoreUInt(7, 4).EndCell()
	// hml_same and hml_short are valid alternative encodings of the zero key.
	same := cell.BeginCell().MustStoreUInt(0b110_1000000, 10)
	short := cell.BeginCell().MustStoreBoolBit(false).MustStoreUInt(math.MaxUint64, 64).MustStoreBoolBit(false).MustStoreUInt(0, 64)
	for _, b := range []*cell.Builder{same, short} {
		root := b.MustStoreUInt(0, 5).MustStoreRef(tx).EndCell()
		it, err := AccountTransactions(root.MustBeginParse(), nil, false, false)
		if err != nil {
			t.Fatal(err)
		}
		if !it.Next() || it.LT != 0 || it.Cell.HashKey() != tx.HashKey() || it.Next() || it.Err() != nil {
			t.Fatalf("fallback failed: %v", it.Err())
		}
	}
	for _, root := range []*cell.Cell{
		cell.BeginCell().MustStoreUInt(0b10_1000000, 9).EndCell(),
		cell.BeginCell().MustStoreUInt(0b10_1000000, 9).MustStoreUInt(42, 64).EndCell(),
		cell.BeginCell().MustStoreUInt(0b10_1000000, 9).MustStoreUInt(42, 64).MustStoreUInt(0, 5).EndCell(),
		cell.BeginCell().MustStoreUInt(0b10_1000000, 9).MustStoreUInt(42, 64).MustStoreUInt(1, 5).MustStoreRef(tx).EndCell(),
	} {
		if _, err := AccountTransactions(root.MustBeginParse(), nil, false, false); err == nil {
			t.Fatal("accepted a truncated leaf")
		}
	}
}
