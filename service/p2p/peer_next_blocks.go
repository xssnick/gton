package p2p

import (
	"context"
	"errors"
	"fmt"

	tnstore "github.com/xssnick/gton/service/storage"
	"github.com/xssnick/tonutils-go/tl"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

const (
	nextBlocksFullMaxCount          = uint32(10)
	nextBlocksFullMaxAggregateBytes = 1 << 20
)

var errNextBlocksFullSizeLimit = errors.New("next blocks full size limit reached")

type nextBlocksFullBuilder struct {
	blocks    []any
	totalSize int
}

func newNextBlocksFullBuilder(maxBlocks uint32) *nextBlocksFullBuilder {
	return &nextBlocksFullBuilder{
		blocks: make([]any, 0, maxBlocks),
	}
}

func (b *nextBlocksFullBuilder) add(block DataFullCompressedV2) error {
	size := dataFullCompressedV2WireSize(block)
	if len(b.blocks) > 0 &&
		(b.totalSize > nextBlocksFullMaxAggregateBytes ||
			size > nextBlocksFullMaxAggregateBytes-b.totalSize) {
		return errNextBlocksFullSizeLimit
	}

	b.totalSize += size
	b.blocks = append(b.blocks, block)
	return nil
}

func (b *nextBlocksFullBuilder) sizeLimitReached() bool {
	return b.totalSize > nextBlocksFullMaxAggregateBytes
}

func dataFullCompressedV2WireSize(block DataFullCompressedV2) int {
	const fixedSize = 4 + 80 + 4 + 4 // constructor + blockIdExt + flags + Bool

	return fixedSize + tlBytesWireSize(len(block.Proof)) + tlBytesWireSize(len(block.BlockCompressed))
}

func tlBytesWireSize(length int) int {
	switch {
	case length < 0xfe:
		return (1 + length + 3) &^ 3
	case length < 1<<24:
		return (4 + length + 3) &^ 3
	default:
		return (8 + length + 3) &^ 3
	}
}

func (s *overlaySubscription) serveNextBlocksFull(
	ctx context.Context,
	prev ton.BlockIDExt,
	maxBlocks int32,
) (tl.Serializable, error) {
	limit := uint32(maxBlocks)
	if limit > nextBlocksFullMaxCount {
		limit = nextBlocksFullMaxCount
	}

	builder := newNextBlocksFullBuilder(limit)
	if limit == 0 || !isMasterchainBlock(prev) {
		return NextBlocksFull{Blocks: builder.blocks}, nil
	}

	current := prev
	for uint32(len(builder.blocks)) < limit {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		full, err := s.node.chainNode().localNextServedBlockFull(ctx, current)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			break
		}
		if full.IsLink || !isMasterchainBlock(full.ID) {
			break
		}

		block, err := compressBlockFull(full)
		if err != nil {
			break
		}
		if err = builder.add(block); err != nil {
			break
		}

		current = full.ID
		if builder.sizeLimitReached() {
			break
		}
	}

	return NextBlocksFull{Blocks: builder.blocks}, nil
}

func parseBlockForCompression(boc []byte) ([]*cell.Cell, int, error) {
	roots, cells, err := cell.FromBOCMultiRootReader(cell.NewBOCNoCopyReader(boc), cell.BOCParseOptions{NoCopyPayload: true})
	if err != nil {
		return nil, 0, err
	}
	if len(roots) != 1 {
		return nil, 0, fmt.Errorf("block BOC contains %d roots, want one", len(roots))
	}
	return roots, len(cells), nil
}

func compressBlockFull(full *tnstore.ServedBlockFull) (DataFullCompressedV2, error) {
	roots, count, err := parseBlockForCompression(full.Block)
	if err != nil {
		return DataFullCompressedV2{}, fmt.Errorf("parse block data: %w", err)
	}

	compressed, err := cell.CompressBOCWithCellHint(roots, cell.CompressionImprovedStructureLZ4, nil, count)
	if err != nil {
		return DataFullCompressedV2{}, fmt.Errorf("compress block data: %w", err)
	}
	return DataFullCompressedV2{
		ID:              full.ID,
		Proof:           full.Proof,
		BlockCompressed: compressed,
		IsLink:          full.IsLink,
	}, nil
}
