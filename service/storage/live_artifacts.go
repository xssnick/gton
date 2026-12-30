package storage

import (
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

type LiveBlockProofArtifact struct {
	Kind ServedProofKind
	Data []byte
}

type LiveBlockArtifacts struct {
	Block     ton.BlockIDExt
	Root      *cell.Cell
	BlockData []byte
	Meta      *BlockMeta
	State     *BlockState
	Proofs    []LiveBlockProofArtifact
	// StateUpdate optionally carries the block's state update, already
	// extracted by the publisher, so the non-final publish path does not
	// re-parse the block to obtain it. Every non-final publication is a block
	// whose root hash a verified validator certificate covers, so the update
	// is taken as that block spells it. An accepted publication carries it so
	// that a non-final successor can be read before the block is applied.
	StateUpdate     *cell.Cell
	ArtifactFlushed bool
	StateFlushed    bool
	// AvailabilityOnly makes the block visible without preparing live read fragments.
	AvailabilityOnly bool
}

// LiveBlockNonfinalKind says which verified validator certificate covers a
// block published ahead of its masterchain commit. A block no certificate
// covers is never published, because nothing vouches for the state an
// unsigned block's update names. The reference node builds no state for an
// unsigned candidate either (validator/manager.cpp, add_cached_block_data).
type LiveBlockNonfinalKind uint8

const (
	// LiveBlockNonfinalSigned is a block with a final signature set. Only this
	// kind is listed as a pending signed block, as in the reference
	// got_block_finality (process_nonfinal requires sig_set->is_final()).
	LiveBlockNonfinalSigned LiveBlockNonfinalKind = 1 << iota
	// LiveBlockNonfinalNotarized is a block without a final signature set of
	// its own that a verified certificate still vouches for: it is covered by
	// its own notarization (approve) certificate, or it is hash-chained to a
	// finally signed descendant by the proof links of a signature-verified
	// shard top description. Such a block is typically an ancestor that a later
	// final certificate finalizes without signing it. Its state is published,
	// because the state of every later block is built on it and consensus
	// reads it before the masterchain commit, but it is not listed.
	LiveBlockNonfinalNotarized
)
