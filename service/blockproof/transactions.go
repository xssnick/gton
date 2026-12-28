package blockproof

import (
	"fmt"

	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

// LoadAccountBlockHeader checks the account dictionary binding and leaves the
// borrowed value at the inline transaction dictionary. Comparing slices keeps
// skipped accounts and extended LiteServer replies free of owned key copies.
func LoadAccountBlockHeader(item *cell.AugDictItemView) error {
	// acc_trans#5 account_addr:bits256 transactions:(HashmapAug 64 ...)
	magic, err := item.Value.LoadUInt(4)
	if err != nil {
		return fmt.Errorf("load account block magic: %w", err)
	}
	if magic != 0x5 {
		return fmt.Errorf("invalid account block magic %x", magic)
	}

	var address cell.Slice
	if err = item.Value.FetchSubsliceInto(&address, 256, 0); err != nil {
		return fmt.Errorf("load account block address: %w", err)
	}
	if !address.BitsEqual(&item.Key) {
		return fmt.Errorf("account block address does not match dictionary key")
	}
	return nil
}

// TransactionIterator scans the inline transactions of a single AccountBlock.
// Read LT and Cell after Next returns true. The cell retains its proof trace.
type TransactionIterator struct {
	LT   uint64
	Cell *cell.Cell

	dict   *cell.AugDictIterator
	single cell.Slice
	err    error
}

// AccountTransactions consumes the inline HashmapAug 64 ^Transaction
// CurrencyCollection at src. A nil start selects the first (or last) key.
func AccountTransactions(src *cell.Slice, start *uint64, reverse, inclusive bool) (TransactionIterator, error) {
	// An hml_long label using all 64 key bits proves the root is itself a
	// leaf. No stack, synthetic key cell or second dictionary descent is needed.
	// Leave every other encoding, fork and special cell to the generic reader.
	const fullLabel = 0b10_1000000 // hml_long$10, len:(#<=64) = 64
	value := *src
	if tag, err := value.LoadUInt(9); err == nil && tag == fullLabel && !value.IsSpecial() {
		lt, err := value.LoadUInt(64)
		if err != nil {
			return TransactionIterator{}, err
		}
		if err = (tlb.AugAccountTransactions{}).SkipExtra(&value); err != nil {
			return TransactionIterator{}, err
		}
		*src = value
		if err = src.SkipBitsAndRefs(0, 1); err != nil {
			return TransactionIterator{}, err
		}

		// Do not open the ref if this leaf is outside the cursor. Opening it
		// would change the visited set used to construct a transaction proof.
		if start != nil && (lt == *start && !inclusive || reverse && lt > *start || !reverse && lt < *start) {
			return TransactionIterator{}, nil
		}
		return TransactionIterator{LT: lt, single: value}, nil
	}

	var it *cell.AugDictIterator
	var err error
	if start == nil {
		it, err = src.AugDictInlineIterator(64, tlb.AugAccountTransactions{}, skipTransactionRef, reverse, false)
	} else {
		key := cell.BeginCell().MustStoreUInt(*start, 64).EndCell()
		it, err = src.AugDictInlineIteratorAt(64, tlb.AugAccountTransactions{}, skipTransactionRef, key, reverse, false, inclusive)
	}
	return TransactionIterator{dict: it}, err
}

func skipTransactionRef(s *cell.Slice) error {
	return s.SkipBitsAndRefs(0, 1)
}

func (it *TransactionIterator) Next() bool {
	if it.err != nil {
		return false
	}

	var value cell.Slice
	if it.dict == nil {
		if it.single.RefsNum() == 0 {
			return false
		}
		value = it.single
		it.single = cell.Slice{}
	} else {
		if !it.dict.Next() {
			it.err = it.dict.Err()
			return false
		}
		item := it.dict.View()
		it.LT, it.err = item.Key.LoadUInt(64)
		if it.err != nil {
			it.err = fmt.Errorf("load transaction lt: %w", it.err)
			return false
		}
		value = item.Value
	}

	it.Cell, it.err = value.LoadRefCell()
	if it.err != nil {
		it.err = fmt.Errorf("load transaction cell: %w", it.err)
		return false
	}
	return true
}

func (it *TransactionIterator) Err() error { return it.err }
