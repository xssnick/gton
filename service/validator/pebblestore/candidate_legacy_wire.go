package pebblestore

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/xssnick/gton/service/validator/simplex"
	"github.com/xssnick/tonutils-go/tl"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

// legacyCandidateWire reconstructs the exact content hashed by the V1 pack
// index for a verified candidate presented in V2. This also works when a
// crash has already lost the original pack tail.
func legacyCandidateWire(wire []byte) ([]byte, error) {
	wrapped, err := simplex.ParseCandidateWrappedNoCopy(wire)
	if err != nil {
		return nil, err
	}
	block, ok := wrapped.Data.(simplex.ConsensusBlockData)
	if !ok {
		return nil, errors.New("legacy candidate repair requires a block candidate")
	}
	var payload simplex.ValidatorSessionCompressedCandidateV2
	rest, err := tl.ParseNoCopy(&payload, block.Candidate, true)
	if err != nil {
		return nil, err
	}
	if len(rest) != 0 || len(payload.Data) < 5 || cell.CompressionAlgorithm(payload.Data[0]) != cell.CompressionImprovedStructureLZ4 {
		return nil, errors.New("invalid V2 candidate for legacy index")
	}

	// This recovery operation handles the current canonical encoding. An LZ4
	// block expands to at most 255 bytes per input byte; V1's size is signed.
	maxSize := min(int64(len(payload.Data)-5)*255, int64(math.MaxInt32))
	roots, err := cell.DecompressBOC(payload.Data, int(maxSize), nil)
	if err != nil {
		return nil, err
	}
	baseline, err := cell.CompressBOC(roots, cell.CompressionBaselineLZ4, nil)
	if err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(baseline[1:5])
	if size > math.MaxInt32 {
		return nil, fmt.Errorf("candidate BOC exceeds legacy limit: %d", size)
	}
	block.Candidate, err = tl.Serialize(simplex.ValidatorSessionCompressedCandidate{
		Flags:            payload.Flags,
		Source:           payload.Source,
		Round:            payload.Round,
		RootHash:         payload.RootHash,
		DecompressedSize: int32(size),
		Data:             baseline[5:],
	}, true)
	if err != nil {
		return nil, err
	}
	wrapped.Data = block
	return wrapped.Serialize()
}
