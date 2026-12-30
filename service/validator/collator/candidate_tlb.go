package collator

import (
	"context"
	"fmt"
	"math/bits"
	"sync"

	"github.com/xssnick/tonutils-go/tvm/cell"
)

// ValidateQuery checks Block and the unvirtualized new ShardState with one
// budget. Charge typed references, including pruned boundaries, on every
// visit. Only Transaction is deduplicated (by hash). Untyped ^Cell fields,
// notably Block.state_update itself, are opaque.
const candidateTLBLimit = 10_000_000

// Recycle only small, empty transaction sets. No validation result or
// reference to a candidate survives the call.
var candidateTransactionSets = sync.Pool{
	New: func() any { return make(map[cell.Hash]struct{}) },
}

type candidateTLB struct {
	ctx  context.Context
	left int
	weak bool
	// stored accepts a lazy reference without opening it. It stands for a cell
	// this node keeps in its own state, so nothing can be missing behind it.
	stored       bool
	section      string
	transactions map[cell.Hash]struct{}
}

func validateCandidateTLB(ctx context.Context, block, update *cell.Cell) error {
	v := candidateTLB{ctx: ctx, left: candidateTLBLimit}
	blockOK := v.check(block, shapeBlock, 0)
	if v.transactions != nil && len(v.transactions) <= 1024 {
		clear(v.transactions)
		candidateTransactionSets.Put(v.transactions)
	}
	v.transactions = nil
	if !blockOK {
		return v.failure("block")
	}

	raw, err := cell.MerkleUpdateNewRoot(update)
	if err != nil {
		return fmt.Errorf("%w: read candidate state update: %v", ErrInvalidInput, err)
	}
	v.weak = true
	if !v.check(raw, shapeState, 0) {
		return v.failure("raw shard state")
	}
	return nil
}

func (v *candidateTLB) failure(part string) error {
	if err := v.ctx.Err(); err != nil {
		return err
	}
	if v.left < 0 {
		return fmt.Errorf("%w: candidate TL-B limit exceeded in %s", ErrInvalidInput, part)
	}
	if v.section != "" {
		return fmt.Errorf("%w: invalid %s: malformed TL-B", ErrInvalidInput, v.section)
	}
	return fmt.Errorf("%w: invalid candidate %s TL-B", ErrInvalidInput, part)
}

// The cursor validates the wire shape without building a second object tree.
// A failed integer read poisons this cell even when zero is a valid tag.
type candidateCursor struct {
	cell.Slice
	v   *candidateTLB
	bad bool
}

type candidateShape uint8

const (
	shapeBlock candidateShape = iota
	shapeInfo
	shapeExtRef
	shapeMergedRefs
	shapeFlow
	shapeFourCurrencies
	shapeExtra
	shapeMCExtra
	shapeMCExtraAux
	shapeCertificate
	shapeInMsg
	shapeTransaction
	shapeTxMessages
	shapeHashUpdate
	shapeTxDescr
	shapeCompute
	shapeAction
	shapeState
	shapeUnsplit
	shapeQueue
	shapeAccounts
	shapeStats
	shapeAccount
	shapeMCState
	shapeMCStateAux
	shapeShardTree
	shapeTwoCurrencies
	shapeEnvelope
	shapeMessage
	shapeStateInit
	shapeAny
	shapeIncoming
	shapeOutgoing
	shapeAccountBlocks

	// Hashmap / HashmapAug edges carry the remaining key width.
	dictCurrencies
	dictConfig
	dictShards
	dictShardFees
	dictSignatures
	dictIn
	dictOut
	dictBlocks
	dictTx
	dictMessages
	dictQueue
	dictProcessed
	dictDispatch
	dictEnqueued
	dictAccounts
	dictLibraries
	dictPublishers
	dictOldBlocks
	dictCreators
	dictCreatorsAug
)

func (v *candidateTLB) check(root *cell.Cell, kind candidateShape, width uint) bool {
	if kind == shapeTransaction {
		hash := root.HashKey()
		if _, seen := v.transactions[hash]; seen {
			return true
		}
		if v.transactions == nil {
			v.transactions = candidateTransactionSets.Get().(map[cell.Hash]struct{})
		}
		v.transactions[hash] = struct{}{}
	}

	if (candidateTLBLimit-v.left)&255 == 0 && v.ctx.Err() != nil {
		return false
	}
	v.left--
	if v.left < 0 {
		return false
	}
	if root.IsSpecial() {
		if v.stored && root.IsLazy() {
			return true
		}
		return v.weak && root.GetType() == cell.PrunedCellType
	}

	c := candidateCursor{v: v}
	if root.BeginParseIntoWithoutTrace(&c.Slice) != nil {
		return false
	}
	return c.value(kind, width) && !c.bad && c.BitsLeft() == 0 && c.RefsNum() == 0
}

func (c *candidateCursor) read(n uint) uint {
	val, err := c.LoadUInt(n)
	if err != nil {
		c.bad = true
	}
	return uint(val)
}

func (c *candidateCursor) bit() bool {
	value, err := c.LoadBoolBit()
	if err != nil {
		c.bad = true
	}
	return value
}

func (c *candidateCursor) skip(n uint) bool     { return c.SkipBits(n) == nil }
func (c *candidateCursor) optional(n uint) bool { return !c.bit() || c.skip(n) }
func (c *candidateCursor) opaque() bool         { return c.SkipBitsAndRefs(0, 1) == nil }

func (c *candidateCursor) child(kind candidateShape, width uint) bool {
	root, err := c.LoadRefCell()
	return err == nil && !c.bad && c.v.check(root, kind, width)
}

func (c *candidateCursor) ref(kind candidateShape) bool      { return c.child(kind, 0) }
func (c *candidateCursor) maybeRef(kind candidateShape) bool { return !c.bit() || c.ref(kind) }

func (c *candidateCursor) dict(kind candidateShape, width uint) bool {
	return (!c.bit() || c.child(kind, width)) && c.augmentation(kind)
}

// Hashmap and HashmapAug both use HmLabel. The augmentation follows
// the two references at a fork and precedes the value at a leaf.
func (c *candidateCursor) edge(kind candidateShape, width uint) bool {
	var length uint
	var same bool
	if c.bit() {
		same = c.bit()
		if same && !c.skip(1) {
			return false
		}
		length = c.read(uint(bits.Len(width)))
	} else {
		for c.bit() {
			length++
			if length > width {
				return false
			}
		}
	}
	if c.bad || length > width || (!same && !c.skip(length)) {
		return false
	}
	if length == width {
		return c.augmentation(kind) && c.leaf(kind)
	}
	n := width - length - 1
	return c.child(kind, n) && c.child(kind, n) && c.augmentation(kind)
}

func (c *candidateCursor) augmentation(kind candidateShape) bool {
	switch kind {
	case dictShardFees:
		return c.currency() && c.currency()
	case dictIn:
		return c.grams() && c.currency()
	case dictOut, dictBlocks, dictTx:
		return c.currency()
	case dictQueue:
		return c.skip(64)
	case dictDispatch:
		if !c.bit() {
			return c.skip(63)
		}
		return !c.bit() && c.skip(64) && c.currency()
	case dictAccounts:
		return c.read(5) <= 30 && c.currency()
	case dictOldBlocks:
		return c.skip(65)
	case dictCreatorsAug:
		return c.skip(32)
	}
	return true
}

func (c *candidateCursor) leaf(kind candidateShape) bool {
	switch kind {
	case dictCurrencies:
		return c.skip(c.read(5) * 8)
	case dictConfig:
		return c.opaque()
	case dictShards:
		return c.ref(shapeShardTree)
	case dictShardFees:
		return c.currency() && c.currency()
	case dictSignatures:
		return c.skip(256) && c.signature()
	case dictIn:
		return c.inMsg()
	case dictOut:
		return c.outMsg()
	case dictBlocks:
		return c.read(4) == 5 && c.skip(256) && c.edge(dictTx, 64) && c.ref(shapeHashUpdate)
	case dictTx:
		return c.ref(shapeTransaction)
	case dictMessages:
		return c.ref(shapeMessage)
	case dictQueue, dictEnqueued:
		return c.skip(64) && c.ref(shapeEnvelope)
	case dictProcessed:
		return c.skip(320)
	case dictDispatch:
		old := c.bit()
		return (old || c.read(2) == 0) && c.child(dictEnqueued, 64) && c.skip(48) && (old || c.currency())
	case dictAccounts:
		return c.ref(shapeAccount) && c.skip(320)
	case dictLibraries:
		return c.read(2) == 0 && c.opaque() && c.edge(dictPublishers, 256)
	case dictPublishers:
		return true
	case dictOldBlocks:
		return c.skip(609)
	case dictCreators, dictCreatorsAug:
		return c.read(4) == 4 && c.skip(448)
	}
	return false
}
