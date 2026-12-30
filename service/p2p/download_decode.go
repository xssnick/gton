package p2p

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"

	"github.com/xssnick/gton/service/blockproof"
	tnstore "github.com/xssnick/gton/service/storage"

	"github.com/pierrec/lz4/v4"
	tonnodeapi "github.com/xssnick/tonutils-go/adnl/node"
	"github.com/xssnick/tonutils-go/tl"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

func (n *Node) decodeDownloadedBlock(resp tl.Serializable) (*DownloadedBlock, error) {
	switch data := resp.(type) {
	case tonnodeapi.DataFull:
		return verifyDownloadedBlock(
			"tonNode.dataFull", data.ID, data.Proof, data.Block, data.IsLink,
			blockDecodeOptions{allowHardfork: n.IsHardfork(data.ID)},
		)
	case DataFullCompressed:
		return decodeCompressedBlock(data, n.IsHardfork(data.ID))
	case DataFullCompressedV2:
		return decodeCompressedBlockV2(data, n.IsHardfork(data.ID))
	case tonnodeapi.DataFullEmpty:
		return nil, ErrBlockNotAvailable
	default:
		return nil, fmt.Errorf("unexpected download response %T", resp)
	}
}

func decodeCompressedBlock(data DataFullCompressed, allowHardfork bool) (*DownloadedBlock, error) {
	decompressed, err := decompressLZ4Block(data.Compressed)
	if err != nil {
		return nil, fmt.Errorf("decompress tonNode.dataFullCompressed: %w", err)
	}
	defer decompressed.release()

	roots, err := cell.FromBOCMultiRoot(decompressed)
	if err != nil {
		return nil, fmt.Errorf("parse decompressed multi-root boc: %w", err)
	}
	if len(roots) != 2 {
		return nil, fmt.Errorf("expected 2 roots in tonNode.dataFullCompressed, got %d", len(roots))
	}

	proof := cell.ToBOCWithOptions([]*cell.Cell{roots[0]}, cell.BOCSerializeOptions{WithCRC32C: false})
	block, err := cell.ToBlockBOC(roots[1], 0)
	if err != nil {
		return nil, fmt.Errorf("serialize tonNode.dataFullCompressed block: %w", err)
	}

	return verifyDownloadedBlock(
		"tonNode.dataFullCompressed", data.ID, proof, block, data.IsLink,
		blockDecodeOptions{proofRoot: roots[0], blockRoot: roots[1], allowHardfork: allowHardfork},
	)
}

func decodeCompressedBlockV2(data DataFullCompressedV2, allowHardfork bool) (*DownloadedBlock, error) {
	const kind = "tonNode.dataFullCompressedV2"
	// The proof has its own BoC. Reject a malformed one before paying for
	// decompression, which is needed to recover the canonical file hash.
	proof, err := parseDownloadedBlockProof(data.Proof)
	if err != nil {
		return nil, fmt.Errorf("parse %s proof: %w", kind, err)
	}
	root, block, err := decompressNetworkBlock(data.BlockCompressed)
	if err != nil {
		return nil, fmt.Errorf("decompress %s: %w", kind, err)
	}

	return verifyRecreatedBlockFile(root, block, func(block []byte) (*DownloadedBlock, error) {
		return verifyDownloadedBlock(kind, data.ID, data.Proof, block, data.IsLink, blockDecodeOptions{proofRoot: proof, blockRoot: root, allowHardfork: allowHardfork})
	})
}

// verifyRecreatedBlockFile verifies block file bytes recreated straight from
// the parser's cell graph. That fast path keeps sender-side duplicate cells
// while the reference node deduplicates on re-serialization, so a file hash
// mismatch is retried with the canonical serializer: a block a C++ node would
// accept must not be dropped here.
func verifyRecreatedBlockFile(root *cell.Cell, blockBOC []byte, verify func([]byte) (*DownloadedBlock, error)) (*DownloadedBlock, error) {
	block, err := verify(blockBOC)
	if !errors.Is(err, errBlockFileHashMismatch) {
		return block, err
	}

	blockBOC, err = cell.ToBlockBOC(root, 0)
	if err != nil {
		return nil, fmt.Errorf("serialize recreated block: %w", err)
	}
	return verify(blockBOC)
}

// decompressNetworkBlock decompresses a block and recreates its file bytes in
// the same pass. The serialization mode comes from the decompressed block's
// own BlockInfo flag (reference block::serialize_block), never from the
// config: the file hash in the block id covers exactly those bytes.
func decompressNetworkBlock(data []byte) (*cell.Cell, []byte, error) {
	if len(data) > 0 && cell.CompressionAlgorithm(data[0]) == cell.CompressionImprovedStructureLZ4WithState {
		return nil, nil, errors.New("state-backed compression is unsupported for network blocks")
	}

	return cell.DecompressBlockBOC(data, maxDecompressedBlockSize, nil)
}

func validateDownloadedNextLink(previous *tnstore.BlockMeta, id ton.BlockIDExt, parents []ton.BlockIDExt) error {
	if !containsBlockID(parents, previous.ID) {
		return errors.New("next block has a different predecessor")
	}
	if len(previous.NextRefs) > 0 && !containsBlockID(previous.NextRefs, id) {
		return errors.New("next block differs from the recorded successor")
	}
	return nil
}

func containsBlockID(ids []ton.BlockIDExt, want ton.BlockIDExt) bool {
	for i := range ids {
		if ids[i].Equals(&want) {
			return true
		}
	}
	return false
}

func compressedBlockPreviousState(block ton.BlockIDExt, proofRoot *cell.Cell) (ton.BlockIDExt, error) {
	prevBlocks, err := prevBlocksFromBlockProof(block, proofRoot)
	if err != nil {
		return ton.BlockIDExt{}, err
	}
	if len(prevBlocks) != 1 {
		return ton.BlockIDExt{}, fmt.Errorf("state-aware decompression with %d previous blocks is not supported", len(prevBlocks))
	}
	return prevBlocks[0], nil
}

func (n *Node) stateForCompressedBlockDecompressionPrev(ctx context.Context, prev ton.BlockIDExt) (*cell.Cell, error) {
	if n.stateArtifacts == nil {
		return nil, fmt.Errorf("state storage is not configured")
	}

	if n.compressedState != nil {
		state, err := n.compressedState.StateRootForCompressedBlock(ctx, prev)
		if err == nil {
			return state, nil
		}
		if !errors.Is(err, tnstore.ErrNotFound) {
			return nil, err
		}
	}

	meta, err := n.peerStorage.BlockMeta(ctx, prev)
	if errors.Is(err, tnstore.ErrNotFound) {
		state, stateErr := n.stateArtifacts.BlockState(ctx, prev)
		if stateErr != nil {
			return nil, stateErr
		}
		meta, err = tnstore.BuildBlockMetaFromState(*state)
		if err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	if len(meta.StateRootHash) != 32 {
		return nil, fmt.Errorf("%w: previous state root hash is not known for %s", tnstore.ErrNotFound, tnstore.FormatBlockRef(prev))
	}

	root, err := n.stateArtifacts.LoadStateCellTree(ctx, prev, meta.StateRootHash)
	if err != nil {
		return nil, err
	}
	return root, nil
}

func prevBlocksFromBlockProof(block ton.BlockIDExt, proofRoot *cell.Cell) ([]ton.BlockIDExt, error) {
	parsed, err := parseBlockProofForBlock(block, proofRoot)
	if err != nil {
		return nil, fmt.Errorf("parse previous blocks from proof: %w", err)
	}
	meta, err := tnstore.BuildBlockMetaFromParsedBlock(block, parsed)
	if err != nil {
		return nil, err
	}
	return meta.PrevRefs, nil
}

func decodeRawDownloadedBlock(kind string, id ton.BlockIDExt, proof []byte, data []byte, isLink bool) (*DownloadedBlock, error) {
	return verifyDownloadedBlock(kind, id, proof, data, isLink, blockDecodeOptions{})
}

func parseDownloadedBlockProof(proof []byte) (*cell.Cell, error) {
	if len(proof) == 0 {
		return nil, fmt.Errorf("proof is empty")
	}

	proofRoot, err := cell.FromBOC(proof)
	if err != nil {
		return nil, fmt.Errorf("proof is not a valid BOC: %w", err)
	}
	return proofRoot, nil
}

func parseDownloadedBlockData(data []byte) (*cell.Cell, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("block is empty")
	}

	blockRoot, err := cell.FromBOC(data)
	if err != nil {
		return nil, fmt.Errorf("block is not a valid BOC: %w", err)
	}
	return blockRoot, nil
}

// Check the canonical file bytes once, before parsing any raw BoC. Compressed
// replies already supply the block root and may also supply a decoded proof.
func checkDownloadedBlockFile(kind string, id ton.BlockIDExt, data []byte) error {
	if len(data) == 0 {
		return fmt.Errorf("%s block is empty", kind)
	}
	if len(data) > maxFullBlockBytes {
		return fmt.Errorf("%s block size too big (%d > %d)", kind, len(data), maxFullBlockBytes)
	}
	sum := sha256.Sum256(data)
	if !bytes.Equal(sum[:], id.FileHash) {
		return fmt.Errorf("%s %w for %s", kind, errBlockFileHashMismatch, tnstore.FormatBlockRef(id))
	}
	return nil
}

type blockDecodeOptions struct {
	proofRoot, blockRoot      *cell.Cell
	allowHardfork             bool
	skipStateUpdateValidation bool
}

// Broadcasts skip the standalone update walk because the block is anchored
// by the root/file hash checks below plus validator signatures. The apply path
// does not re-validate the update: it checks the update's old-root hash and
// depth against the actual previous state and takes the right side.
func verifyDownloadedBlock(kind string, id ton.BlockIDExt, proof []byte, data []byte, isLink bool, opts blockDecodeOptions) (*DownloadedBlock, error) {
	if err := checkDownloadedBlockFile(kind, id, data); err != nil {
		return nil, err
	}

	var err error
	proofRoot, blockRoot := opts.proofRoot, opts.blockRoot
	if proofRoot == nil {
		proofRoot, err = parseDownloadedBlockProof(proof)
		if err != nil {
			return nil, fmt.Errorf("parse %s proof: %w", kind, err)
		}
	}

	// Only configured hardforks may have an unsigned masterchain proof.
	// Reuse the decoded roots and file check for this one exception.
	hardfork := false
	if err = blockproof.CheckProofShape(id, proofRoot, isLink); err != nil {
		if !opts.allowHardfork || blockproof.CheckHardforkProofShape(id, proofRoot, isLink) != nil {
			return nil, fmt.Errorf("%s proof shape: %w", kind, err)
		}
		hardfork = true
	}
	if blockRoot == nil {
		blockRoot, err = parseDownloadedBlockData(data)
		if err != nil {
			return nil, fmt.Errorf("parse %s block: %w", kind, err)
		}
	}

	effectiveRoot, err := effectiveDownloadedBlockRoot(id, isLink, blockRoot)
	if err != nil {
		return nil, fmt.Errorf("%s block root: %w", kind, err)
	}

	rootHash := effectiveRoot.HashKey()
	if !bytes.Equal(rootHash[:], id.RootHash) {
		return nil, fmt.Errorf("%s root hash mismatch for %s", kind, tnstore.FormatBlockRef(id))
	}

	parsed, err := tnstore.ParseVerifiedBlockCell(id, effectiveRoot)
	if err != nil {
		return nil, fmt.Errorf("%s parse verified block %s: %w", kind, tnstore.FormatBlockRef(id), err)
	}
	if hardfork {
		if err = blockproof.ValidateHardforkBlock(id, parsed); err != nil {
			return nil, fmt.Errorf("%s validate hardfork block %s: %w", kind, tnstore.FormatBlockRef(id), err)
		}
	}
	if parsed.StateUpdate == nil {
		return nil, fmt.Errorf("%s block %s has no state update", kind, tnstore.FormatBlockRef(id))
	}
	if !opts.skipStateUpdateValidation {
		// A compact update gets its header checked here and nothing more, and
		// nothing later walks it either: the sync apply is walk-free for both
		// formats (old-root hash and depth against the previous state, then
		// the right subtree is taken, as in the reference build_next_state).
		// What vouches for a compact block's cells is that its root hash is
		// bound to the verified chain before apply — validator signatures or
		// the proof chain for a masterchain block, the shard hashes of an
		// applied masterchain block for a shard block — not a re-apply.
		if _, err = tnstore.ValidateStateUpdateWithoutParent(parsed.StateUpdate); err != nil {
			return nil, fmt.Errorf("%s validate state update %s: %w", kind, tnstore.FormatBlockRef(id), err)
		}
	}
	meta, err := tnstore.BuildBlockMetaFromParsedBlock(id, parsed)
	if err != nil {
		return nil, fmt.Errorf("%s build block meta %s: %w", kind, tnstore.FormatBlockRef(id), err)
	}

	return &DownloadedBlock{
		ID:               id,
		Kind:             kind,
		Block:            effectiveRoot,
		Proof:            proofRoot,
		BlockBOC:         data,
		ProofBOC:         proof,
		Meta:             meta,
		StateUpdate:      parsed.StateUpdate,
		IsLink:           isLink,
		VerifiedRootHash: true,
	}, nil
}

func effectiveDownloadedBlockRoot(id ton.BlockIDExt, isLink bool, root *cell.Cell) (*cell.Cell, error) {
	if root == nil {
		return nil, fmt.Errorf("block %s has no parsed root", tnstore.FormatBlockRef(id))
	}
	if root.Level() != 0 {
		return nil, fmt.Errorf("block %s root has non-zero level", tnstore.FormatBlockRef(id))
	}
	if !isLink || root.GetType() != cell.MerkleProofCellType {
		return root, nil
	}
	unwrapped, err := cell.UnwrapProof(root, id.RootHash)
	if err != nil {
		return nil, fmt.Errorf("unwrap merkle proof link for %s: %w", tnstore.FormatBlockRef(id), err)
	}
	return unwrapped, nil
}

// Keep the initial budget generous: a short destination makes LZ4 decode the
// same prefix twice. Reuse only this common size so larger blocks age out.
const lz4BlockBufferSize = 1 << 20

var lz4BlockBuffers = sync.Pool{New: func() any { return new([lz4BlockBufferSize]byte) }}

// The BOC and TL parsers used on this slice copy what they keep, so nothing a
// decoder returns aliases it. Release the slice only after parsing is done.
type decompressedLZ4Block []byte

func (b decompressedLZ4Block) release() {
	if cap(b) == lz4BlockBufferSize {
		lz4BlockBuffers.Put((*[lz4BlockBufferSize]byte)(b[:lz4BlockBufferSize]))
	}
}

func decompressLZ4Block(data []byte) (decompressedLZ4Block, error) {
	size := min(maxDecompressedBlockSize, max(lz4BlockBufferSize, 4*len(data)))
	for {
		var buf decompressedLZ4Block
		if size == lz4BlockBufferSize {
			buf = lz4BlockBuffers.Get().(*[lz4BlockBufferSize]byte)[:]
		} else {
			buf = make([]byte, size)
		}

		n, err := lz4.UncompressBlock(data, buf)
		if err == nil {
			return buf[:n], nil
		}
		buf.release()

		if !errors.Is(err, lz4.ErrInvalidSourceShortBuffer) {
			return nil, err
		}
		if size == maxDecompressedBlockSize {
			return nil, fmt.Errorf("decompressed data exceeds %d bytes", maxDecompressedBlockSize)
		}

		size = min(maxDecompressedBlockSize, size*4)
	}
}
