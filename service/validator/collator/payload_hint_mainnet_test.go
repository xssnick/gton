package collator

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"github.com/xssnick/gton/service/validator/simplex"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

// These are hashes of the Go candidate block and collated proof before their
// joint Simplex V2 compression. With the previous descriptor policy, both
// repeat=3 arms reproduce their historical bytes. With testnet 0cf60d69
// admission stops 15 internals earlier. TestMainnetHeavyDescriptorAdmissionBoundary
// checks the cutoff against the upstream size formula. The full-collated
// verifier independently replays the resulting heavy candidate. The repeat=1
// arms never fill the block and retain their previous hashes.
type payloadHintArm struct {
	name        string
	repeat      int
	lazy        bool
	blockBytes  int
	blockSum    string
	collatedLen int
	collatedSum string
}

// Store-shaped predecessors use unresolved cells for the OLD side of the
// state update. Their block hashes differ from resident predecessors, while
// both produce identical collated proofs.
func payloadHintArms() []payloadHintArm {
	return []payloadHintArm{
		{
			"resident repeat=1", 1, false,
			424977, "726bd7970581d9916c1405a1a337b5c877e1fc0ba4adbe1dfe874f6e2ae6ea41",
			332325, "200345126757bce36e99953590b6840c8877b78f2d33cff5903b5ceb3d2f290d",
		},
		{
			"store-shaped repeat=1", 1, true,
			446619, "cc094895cee364e387a9c484527ce8383d58cc8e5349622856e871ba36a17d5c",
			332325, "200345126757bce36e99953590b6840c8877b78f2d33cff5903b5ceb3d2f290d",
		},
		{
			"resident repeat=3", 3, false,
			664231, "d4834e263a66c016e232b5849ada0109ad591badd01fdc3e67837999402402f3",
			419708, "ae4809b0a904bfbe3fb78bc8d574badd965879cd46212ae8de559f722c89b22b",
		},
		{
			"store-shaped repeat=3", 3, true,
			685873, "840d80e9a542f157cfde784dd4e1e2dec1af9987a7583b1a573f043749f5e7c0",
			419708, "ae4809b0a904bfbe3fb78bc8d574badd965879cd46212ae8de559f722c89b22b",
		},
	}
}

func payloadHintCandidate(tb testing.TB, arm payloadHintArm) *Candidate {
	tb.Helper()

	// A fresh request per arm. benchMainnetCollatedRequest hands out a copy of
	// the shared workload and sets capFullCollatedData on that copy, so one arm
	// cannot leave the capability — or a materialized predecessor — behind for
	// the next.
	req := benchMainnetCollatedRequest(tb, arm.repeat)
	if arm.lazy {
		req = lazyParentPredecessor(tb, req)
	}

	return lazyParentCandidate(tb, req)
}

// The union argument on the input that matters, and the byte identity that lets
// the hint be changed later without re-proving the wire.
func TestL3HintOnMainnetFixture(t *testing.T) {
	for _, arm := range payloadHintArms() {
		t.Run(arm.name, func(t *testing.T) {
			candidate := payloadHintCandidate(t, arm)

			blockSum := sha256.Sum256(candidate.BlockBOC)
			collatedSum := sha256.Sum256(candidate.CollatedData)
			// Logged before the checks so one -v run regenerates every arm,
			// instead of the first mismatch hiding the three behind it.
			t.Logf("%s: block %d bytes %s, collated %d bytes %s",
				arm.name, len(candidate.BlockBOC), hex.EncodeToString(blockSum[:]),
				len(candidate.CollatedData), hex.EncodeToString(collatedSum[:]))
			if len(candidate.BlockBOC) != arm.blockBytes ||
				hex.EncodeToString(blockSum[:]) != arm.blockSum {
				t.Fatalf("%s: block is %d bytes %s, want the recorded %d bytes %s",
					arm.name, len(candidate.BlockBOC), hex.EncodeToString(blockSum[:]),
					arm.blockBytes, arm.blockSum)
			}
			if len(candidate.CollatedData) != arm.collatedLen ||
				hex.EncodeToString(collatedSum[:]) != arm.collatedSum {
				t.Fatalf("%s: collated data is %d bytes %s, want the recorded %d bytes %s",
					arm.name, len(candidate.CollatedData), hex.EncodeToString(collatedSum[:]),
					arm.collatedLen, arm.collatedSum)
			}

			blockRoot, err := cell.FromBOC(candidate.BlockBOC)
			if err != nil {
				t.Fatal(err)
			}
			collatedRoots, err := cell.FromBOCMultiRoot(candidate.CollatedData)
			if err != nil {
				t.Fatal(err)
			}
			roots := make([]*cell.Cell, 1, len(collatedRoots)+1)
			roots[0] = blockRoot
			roots = append(roots, collatedRoots...)

			hint := simplex.PayloadCellHint(candidate.BlockBOC, candidate.CollatedData)
			combined, err := cell.ToBOCWithOptionsErr(roots, cell.BOCSerializeOptions{WithCRC32C: true})
			if err != nil {
				t.Fatal(err)
			}
			actual := payloadHintDeclaredCells(t, combined)
			t.Logf("%s: combined %d B over %d cells, hint %d (+%.2f%%)",
				arm.name, len(combined), actual, hint,
				100*float64(hint-actual)/float64(actual))

			if hint < actual {
				t.Fatalf("%s: hint %d is below the %d cells the broadcast payload holds",
					arm.name, hint, actual)
			}
			want, err := cell.CompressBOC(roots, cell.CompressionImprovedStructureLZ4, nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, candidateHint := range []int{hint, actual, 10 * hint} {
				got, err := cell.CompressBOCWithCellHint(roots, cell.CompressionImprovedStructureLZ4, nil, candidateHint)
				if err != nil {
					t.Fatalf("compress with hint %d: %v", candidateHint, err)
				}
				if !bytes.Equal(want, got) {
					t.Fatalf("hint %d changed the V2 payload", candidateHint)
				}
			}
			decoded, err := cell.DecompressBOC(want, 16<<20, nil)
			if err != nil {
				t.Fatal(err)
			}
			if len(decoded) != len(roots) {
				t.Fatalf("decoded %d roots, want %d", len(decoded), len(roots))
			}
			for i := range roots {
				if decoded[i].HashKey() != roots[i].HashKey() {
					t.Fatalf("compressed payload changed root %d", i)
				}
			}
		})
	}
}

// payloadHintDeclaredCells reads the cells counter out of a BoC header the same
// way the hint does, so the assertion above compares like with like.
func payloadHintDeclaredCells(tb testing.TB, boc []byte) int {
	tb.Helper()

	if len(boc) < 6 {
		tb.Fatalf("boc is %d bytes", len(boc))
	}
	size := int(boc[4] & 0b111)
	if size < 1 || size > 4 || len(boc) < 6+size {
		tb.Fatalf("boc declares a %d-byte cells counter", size)
	}
	cells := 0
	for _, b := range boc[6 : 6+size] {
		cells = cells<<8 | int(b)
	}

	return cells
}
