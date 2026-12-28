package p2p

import (
	"testing"

	"github.com/xssnick/tonutils-go/tvm/cell"
)

type blockDecodeBenchInput struct {
	name    string
	fixture *blockWireFixture
}

// blockDecodeBenchInputs returns real blocks in the serialization named by
// their own flag (mode 31) and their flag-toggled twins (mode 23).
func blockDecodeBenchInputs(b *testing.B) []blockDecodeBenchInput {
	b.Helper()

	var inputs []blockDecodeBenchInput
	add := func(name string, root *cell.Cell) {
		for _, mode := range []int{31, 23} {
			blockRoot := root
			opts := cell.BOCSerializeOptions{WithCRC32C: true, WithIndex: true, WithCacheBits: true, WithIntHashes: true}
			if mode == 23 {
				blockRoot = rebuildTestBlock(b, root, 2, nil)
				opts.WithIntHashes = false
			}

			label := name + "/mode31"
			if mode == 23 {
				label = name + "/mode23"
			}
			inputs = append(inputs, blockDecodeBenchInput{
				name:    label,
				fixture: newBlockWireFixture(b, blockRoot, blockRoot.ToBOCWithOptions(opts)),
			})
		}
	}

	mc, err := cell.FromBOC(blockBOCModeCaseByName(b, "block_mainnet_mc_58508098").bytes(b, 31))
	if err != nil {
		b.Fatalf("parse masterchain fixture: %v", err)
	}
	add("mc10k", mc)

	shard, err := cell.FromBOC(benchRealBlock(b))
	if err != nil {
		b.Fatalf("parse shard fixture: %v", err)
	}
	add("shard600k", shard)

	return inputs
}

func BenchmarkDecodeBlockWire(b *testing.B) {
	for _, in := range blockDecodeBenchInputs(b) {
		f := in.fixture

		run := func(path string, decode func() error) {
			b.Run(in.name+"/"+path, func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(len(f.canonical)))
				for i := 0; i < b.N; i++ {
					if err := decode(); err != nil {
						b.Fatal(err)
					}
				}
			})
		}

		dataFull := f.dataFull()
		run("dataFull", func() error {
			_, err := decodeRawDownloadedBlock("tonNode.dataFull", dataFull.ID, dataFull.Proof, dataFull.Block, dataFull.IsLink)
			return err
		})

		dataFullCompressed := f.dataFullCompressed(b)
		run("dataFullCompressed", func() error {
			_, err := decodeCompressedBlock(dataFullCompressed, false)
			return err
		})

		dataFullV2 := f.dataFullCompressedV2(b, cell.CompressionImprovedStructureLZ4)
		run("dataFullCompressedV2", func() error {
			_, err := decodeCompressedBlockV2(dataFullV2, false)
			return err
		})

		broadcastCompressed := f.blockBroadcastCompressed(b)
		run("blockBroadcastCompressed", func() error {
			_, _, err := decodeBlockBroadcastCompressed(broadcastCompressed)
			return err
		})

		broadcastV2 := f.blockBroadcastCompressedV2(b, cell.CompressionImprovedStructureLZ4, nil)
		run("blockBroadcastCompressedV2", func() error {
			_, _, err := decodeBlockBroadcastCompressedV2WithProofRoot(broadcastV2, nil, f.proofCell, nil)
			return err
		})

		candidate := f.candidateBroadcast()
		run("candidate", func() error {
			_, err := decodeBlockCandidateBroadcast(candidate)
			return err
		})

		candidateCompressed := f.candidateBroadcastCompressed(b)
		run("candidateCompressed", func() error {
			_, err := decodeBlockCandidateBroadcast(candidateCompressed)
			return err
		})

		candidateV2 := f.candidateBroadcastCompressedV2(b, cell.CompressionImprovedStructureLZ4)
		run("candidateCompressedV2", func() error {
			_, err := decodeBlockCandidateBroadcast(candidateV2)
			return err
		})
	}
}
