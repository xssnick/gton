package collator

import (
	"fmt"

	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm/cell"

	"github.com/xssnick/gton/service/validator/msgpool"
)

// descriptor builds an InMsg/OutMsg descriptor value: a constructor tag of
// tagBits, then its cell references in wire order. The TL-B constructor each tag
// belongs to is named at the call site.
func descriptor(tag uint64, tagBits uint, refs ...*cell.Cell) (*cell.Cell, error) {
	b := cell.BeginCell()
	if err := b.StoreUInt(tag, tagBits); err != nil {
		return nil, err
	}
	for _, ref := range refs {
		if err := b.StoreRef(ref); err != nil {
			return nil, err
		}
	}

	return b.EndCell(), nil
}

// descriptorFee builds an import descriptor with a forward-fee tail:
// in_msg:^MsgEnvelope transaction:^Transaction fwd_fee:Grams.
func descriptorFee(
	tag uint64,
	tagBits uint,
	envelope, transaction *cell.Cell,
	fee tlb.Coins,
) (*cell.Cell, error) {
	b := cell.BeginCell()
	if err := b.StoreUInt(tag, tagBits); err != nil {
		return nil, err
	}
	if err := b.StoreRef(envelope); err != nil {
		return nil, err
	}
	if err := b.StoreRef(transaction); err != nil {
		return nil, err
	}
	if err := b.StoreBigCoins(fee.NanoRef()); err != nil {
		return nil, err
	}

	return b.EndCell(), nil
}

// descriptorDequeueShort builds msg_export_deq_short$1101 msg_env_hash:bits256
// next_workchain:int32 next_addr_pfx:uint64 import_block_lt:uint64. The
// next-hop fields are exactly the head of the out-queue key.
func descriptorDequeueShort(envHash [32]byte, key msgpool.QueueKey, importBlockLT uint64) (*cell.Cell, error) {
	b := cell.BeginCell()
	if err := b.StoreUInt(0b1101, 4); err != nil {
		return nil, err
	}
	if err := b.StoreSlice(envHash[:], 256); err != nil {
		return nil, err
	}
	if err := b.StoreSlice(key[:12], 96); err != nil {
		return nil, err
	}
	if err := b.StoreUInt(importBlockLT, 64); err != nil {
		return nil, err
	}

	return b.EndCell(), nil
}

// Only finalization needs the dictionary. Admission charges pending entries
// until the batch commits and the limiter can account for the actual root.
type descriptorBatch struct {
	pending []descriptorEntry
}

type descriptorEntry struct {
	key   cell.Hash
	value *cell.Cell
}

func (c *collation) flushDescriptors() error {
	if err := c.inDescr.flush(c.inMessages.AugmentedDictionary, c.limits); err != nil {
		return fmt.Errorf("inbound %w", err)
	}
	if err := c.outDescr.flush(c.outMessages.AugmentedDictionary, c.limits); err != nil {
		return fmt.Errorf("outbound %w", err)
	}
	return nil
}

// flush applies the pending writes. Add mode is what rejects a repeated
// message, both against the dictionary and within the batch itself, so the
// duplicate check the one-at-a-time path performed is preserved rather than
// dropped — it just reports on the group instead of on the single insert.
func (b *descriptorBatch) flush(dict *cell.AugmentedDictionary, limits *blockLimitStatus) error {
	if len(b.pending) == 0 {
		return nil
	}
	entries := make([]cell.AugmentedBytesEntry, len(b.pending))
	for i := range b.pending {
		entries[i] = cell.AugmentedBytesEntry{
			Key:   b.pending[i].key[:],
			Value: b.pending[i].value,
			Mode:  cell.DictSetModeAdd,
		}
	}
	if err := dict.SetManyByBytes(entries, collationParallelism); err != nil {
		if hash, found := b.duplicateMessage(dict); found {
			return fmt.Errorf("%w: duplicate message descriptor %x", ErrInvalidInput, hash)
		}
		return fmt.Errorf("%w: message descriptors: %w", ErrInvalidInput, err)
	}
	limits.pendingDescriptors -= uint64(len(b.pending))
	b.pending = nil
	return limits.storage.AddCell(dict.RootCell())
}

// duplicateMessage names the message a rejected batch collided on. A bulk write
// reports that some key was already present without saying which, and the
// message hash is what an operator needs; recovering it costs a scan, which is
// affordable because collation is failing anyway.
func (b *descriptorBatch) duplicateMessage(dict *cell.AugmentedDictionary) ([]byte, bool) {
	seen := make(map[[32]byte]struct{}, len(b.pending))
	for _, entry := range b.pending {
		hash := [32]byte(entry.key)
		if _, repeated := seen[hash]; repeated {
			return hash[:], true
		}
		seen[hash] = struct{}{}
		var value cell.Slice
		if err := dict.LoadValueByBytesKeyInto(hash[:], &value); err == nil {
			return hash[:], true
		}
	}
	return nil, false
}
