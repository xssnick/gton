package service

import (
	"encoding/hex"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"

	"github.com/xssnick/gton/service/blockproof"
	"github.com/xssnick/gton/service/storage"
)

// versionBoundaryChainDir holds three consecutive masterchain blocks collated
// by gton's own collator across the switch of the global version from 18 to
// 19, and the state they start from. The collator package regenerates and
// compares these bytes on every run (TestVersionBoundaryMasterChain), so they
// are always what the collator produces today.
const versionBoundaryChainDir = "testdata/version_boundary_chain"

type versionBoundaryChainBlock struct {
	Name      string `json:"name"`
	File      string `json:"file"`
	SeqNo     uint32 `json:"seqno"`
	RootHash  string `json:"root_hash"`
	FileHash  string `json:"file_hash"`
	StateHash string `json:"state_hash"`
	Compact   bool   `json:"compact"`
	Mode23    bool   `json:"mode_23"`
	KeyBlock  bool   `json:"key_block"`
}

type versionBoundaryChain struct {
	ZeroState string                      `json:"zero_state"`
	Blocks    []versionBoundaryChainBlock `json:"blocks"`
}

func mustHex(tb testing.TB, value string) []byte {
	tb.Helper()

	decoded, err := hex.DecodeString(value)
	if err != nil {
		tb.Fatal(err)
	}

	return decoded
}

func loadVersionBoundaryChain(tb testing.TB) (zero *cell.Cell, chain versionBoundaryChain) {
	tb.Helper()

	manifest, err := os.ReadFile(filepath.Join(versionBoundaryChainDir, "manifest.json"))
	if err != nil {
		tb.Fatal(err)
	}
	if err = json.Unmarshal(manifest, &chain); err != nil {
		tb.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(versionBoundaryChainDir, chain.ZeroState))
	if err != nil {
		tb.Fatal(err)
	}
	zero, err = cell.FromBOC(data)
	if err != nil {
		tb.Fatal(err)
	}

	return zero, chain
}

// storedVersionBoundaryBlock is one block of the chain as the block store
// hands it to the applier: its id, its bytes as written and its metadata.
func storedVersionBoundaryBlock(tb testing.TB, block versionBoundaryChainBlock) (ton.BlockIDExt, *storage.ServedBlockFull) {
	tb.Helper()

	data, err := os.ReadFile(filepath.Join(versionBoundaryChainDir, block.File))
	if err != nil {
		tb.Fatal(err)
	}
	id := ton.BlockIDExt{
		Workchain: -1,
		Shard:     math.MinInt64,
		SeqNo:     block.SeqNo,
		RootHash:  mustHex(tb, block.RootHash),
		FileHash:  mustHex(tb, block.FileHash),
	}
	meta, err := storage.BuildBlockMetaFromBlockData(id, data)
	if err != nil {
		tb.Fatalf("metadata of the %s block: %v", block.Name, err)
	}
	if hex.EncodeToString(meta.StateRootHash) != block.StateHash {
		tb.Fatalf("metadata of the %s block names state %x, the collator built %s",
			block.Name, meta.StateRootHash, block.StateHash)
	}

	return id, &storage.ServedBlockFull{ID: id, Block: data, Meta: meta}
}

// The sync family follows a real chain across the version switch: a block
// written the old way (the key block that installs version 19), then two
// version-19 blocks with a compact update and mode-23 bytes, the first of them
// over an old-format predecessor. Nothing on this path knows the global
// version; each block is taken by its own header flag and its own update cell.
// The previous state lives in the cell database and is not read once, and the
// chain ends cell for cell in the state the collator built.
func TestSyncFamilyFollowsTheVersionBoundaryChain(t *testing.T) {
	zero, chain := loadVersionBoundaryChain(t)
	if len(chain.Blocks) != 3 || chain.Blocks[0].Compact || !chain.Blocks[0].KeyBlock ||
		!chain.Blocks[1].Compact || !chain.Blocks[2].Compact {
		t.Fatalf("stored chain has another shape: %+v", chain.Blocks)
	}

	for _, route := range []string{"state cell window", "master apply-ahead window", "no window"} {
		t.Run(route, func(t *testing.T) {
			db := newCountingCellDB(t, zero)
			state := db.lazyState(t, zero)

			var applier stateUpdateApplier
			switch route {
			case "state cell window":
				applier = newTestStateCellWindowCache(db.load)
			case "master apply-ahead window":
				applier = newNextMasterApplyCellWindow(db.load, &lazyCellLoadCounters{})
			}
			db.loads = 0

			for _, block := range chain.Blocks {
				id, full := storedVersionBoundaryBlock(t, block)
				prepared, err := prepareStoredBlockForApply(id, full)
				if err != nil {
					t.Fatalf("prepare the stored %s block: %v", block.Name, err)
				}

				header, err := cell.UnpackMerkleUpdateHeader(prepared.StateUpdate)
				if err != nil {
					t.Fatal(err)
				}
				options, err := cell.BlockBOCOptions(prepared.BlockRoot)
				if err != nil {
					t.Fatal(err)
				}
				if header.Compact != block.Compact || options.WithIntHashes == block.Mode23 {
					t.Fatalf("%s block: compact=%t, per-cell hashes=%t; the collator wrote compact=%t, mode 23=%t",
						block.Name, header.Compact, options.WithIntHashes, block.Compact, block.Mode23)
				}
				fileHash, err := cell.ComputeFileHash(prepared.BlockRoot)
				if err != nil {
					t.Fatal(err)
				}
				if hex.EncodeToString(fileHash[:]) != block.FileHash {
					t.Fatalf("%s block: the root does not reserialize to the stored bytes", block.Name)
				}

				// What consensus checks before a masterchain block is applied:
				// the old state hash, read from the block's header proof.
				proof, err := blockproof.BlockHeaderProof(prepared.BlockRoot, id, 1)
				if err != nil {
					t.Fatalf("%s block: header proof: %v", block.Name, err)
				}
				body, err := cell.UnwrapProof(proof, id.RootHash)
				if err != nil {
					t.Fatal(err)
				}
				var proven tlb.Block
				if err = tlb.LoadFromCellAsProof(&proven, body.MustBeginParse()); err != nil {
					t.Fatal(err)
				}
				from, err := stateUpdateFromHash(id, proven.StateUpdate)
				if err != nil {
					t.Fatalf("%s block: old state hash from the header proof: %v", block.Name, err)
				}
				if string(from[:]) != string(state.StateRootHash) {
					t.Fatalf("%s block: the header proof names previous state %x, the chain is at %x",
						block.Name, from, state.StateRootHash)
				}

				applied, err := applyBlockWithPreviousStates([]*storage.BlockState{state}, prepared, applier)
				if err != nil {
					t.Fatalf("apply the %s block: %v", block.Name, err)
				}
				if hex.EncodeToString(applied.Next.StateRootHash) != block.StateHash {
					t.Fatalf("%s block: applied state %x, the collator built %s",
						block.Name, applied.Next.StateRootHash, block.StateHash)
				}
				if applier != nil && db.loads != 0 {
					t.Fatalf("%s block: the sync apply read %d cells of the previous state", block.Name, db.loads)
				}

				// The collator's state is not stored with the chain; the applied
				// one has to resolve to its last cell on its own.
				if err = storage.WalkReachableStateCells(applied.Next.Cell, func(*cell.Cell, cell.Metadata) error {
					return nil
				}); err != nil {
					t.Fatalf("%s block: the applied state does not resolve: %v", block.Name, err)
				}
				db.loads = 0
				state = applied.Next
			}
		})
	}
}
