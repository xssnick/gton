package p2p

import (
	"bytes"
	"testing"

	"github.com/pierrec/lz4/v4"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

func lz4CompressBlockForTest(t *testing.T, data []byte) []byte {
	t.Helper()
	dst := make([]byte, lz4.CompressBlockBound(len(data)))
	n, err := lz4.CompressBlock(data, dst, nil)
	if err != nil {
		t.Fatalf("compress: %v", err)
	}
	if n == 0 {
		t.Fatal("incompressible test payload")
	}
	return dst[:n]
}

func TestLegacyBlockSurvivesLZ4BufferReuse(t *testing.T) {
	c := blockBOCModeCaseByName(t, "block_mainnet_mc_58508098")
	canonical := c.bytes(t, c.SerializeBlockMode)
	f := newBlockWireFixture(t, parseTestBlockRoot(t, canonical), canonical)
	overwrite := lz4CompressBlockForTest(t, bytes.Repeat([]byte{0xab}, lz4BlockBufferSize))

	for _, path := range blockWirePaths(t, f, nil) {
		switch path.name {
		case "dataFullCompressed", "blockBroadcastCompressed", "newBlockCandidateBroadcastCompressed":
		default:
			continue
		}

		t.Run(path.name, func(t *testing.T) {
			block, err := path.decode()
			if err != nil {
				t.Fatal(err)
			}

			buf, err := decompressLZ4Block(overwrite)
			if err != nil {
				t.Fatal(err)
			}
			defer buf.release()

			data, err := cell.ToBlockBOC(block.Block, 0)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(data, canonical) || !bytes.Equal(block.BlockBOC, canonical) {
				t.Fatal("block changed after reuse of LZ4 scratch space")
			}
		})
	}
}

func TestDecompressLZ4BlockSizes(t *testing.T) {
	patterned := func(size int) []byte {
		data := make([]byte, size)
		for i := range data {
			data[i] = byte(i / 64)
		}
		return data
	}

	type blockSizeCase struct {
		name string
		size int
	}

	cases := []blockSizeCase{
		{"tiny", 100},
		{"highRatio", 513 << 10},
		{"exactly1MiB", 1 << 20},
		{"over1MiB", 1<<20 + 1},
		{"above4xEstimate", 9 << 20},
		{"nearMax", maxDecompressedBlockSize - 1},
		{"exactlyMax", maxDecompressedBlockSize},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			original := patterned(tc.size)
			compressed := lz4CompressBlockForTest(t, original)

			got, err := decompressLZ4Block(compressed)
			if err != nil {
				t.Fatalf("decompress: %v", err)
			}
			defer got.release()
			if !bytes.Equal(got, original) {
				t.Fatalf("roundtrip mismatch: got %d bytes, want %d", len(got), len(original))
			}
		})
	}

	t.Run("exceedsMax", func(t *testing.T) {
		original := patterned(maxDecompressedBlockSize + 1)
		compressed := lz4CompressBlockForTest(t, original)

		if _, err := decompressLZ4Block(compressed); err == nil {
			t.Fatal("expected error for payload above the size limit")
		}
	})
}
