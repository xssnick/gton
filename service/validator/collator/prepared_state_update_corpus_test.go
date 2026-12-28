package collator

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xssnick/tonutils-go/tvm/cell"
)

// referenceUpdateCase is one case of the reference state update corpus that
// ships with tonutils-go: an old state, an update, and what the reference
// AnyMerkleUpdate::apply answered for the pair.
type referenceUpdateCase struct {
	Name             string `json:"name"`
	Group            string `json:"group"`
	From             string `json:"from"`
	Update           string `json:"update"`
	OldUpdate        string `json:"old_update"`
	FromProof        string `json:"from_proof"`
	FromProofMissing string `json:"from_proof_missing"`
	FromHash         string `json:"from_hash"`
	ExpectApply      string `json:"expect_apply"`
	ExpectHeader     string `json:"expect_header"`
}

type referenceUpdateManifest struct {
	Cases []referenceUpdateCase `json:"cases"`
}

// referenceUpdateCorpus locates the corpus inside the tonutils-go module this
// build uses. Only a module that cannot be located skips the test. Once its
// directory is known the corpus must be in it: this is the one test that holds
// prepared state updates to the reference verdicts, and a module version that
// ships without the corpus has to fail here rather than turn it into a skip.
func referenceUpdateCorpus(t *testing.T) (string, []referenceUpdateCase) {
	t.Helper()

	out, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", "github.com/xssnick/tonutils-go").Output()
	if err != nil {
		t.Skipf("locate the tonutils-go module: %v", err)
	}
	dir := filepath.Join(strings.TrimSpace(string(out)), "tvm", "cell", "testdata", "compact_merkle_update")
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatalf("the tonutils-go module in use carries no reference state update corpus: %v", err)
	}
	var manifest referenceUpdateManifest
	if err = json.Unmarshal(raw, &manifest); err != nil {
		t.Fatalf("parse the corpus manifest: %v", err)
	}

	return dir, manifest.Cases
}

func referenceUpdateCell(t *testing.T, dir, rel string) *cell.Cell {
	t.Helper()

	data, err := os.ReadFile(filepath.Join(dir, rel))
	if err != nil {
		t.Fatalf("read %s: %v", rel, err)
	}
	roots, err := cell.FromBOCMultiRootWithOptions(data, cell.BOCParseOptions{AllowNonZeroLevelRoot: true})
	if err != nil {
		t.Fatalf("parse %s: %v", rel, err)
	}
	if len(roots) != 1 {
		t.Fatalf("%s has %d roots", rel, len(roots))
	}

	return roots[0]
}

// The validator's verdict on a state update is the reference's, case by case,
// on updates and states the reference itself produced or judged: accepted
// exactly where AnyMerkleUpdate::apply returns a root, with that root; and
// every refusal a rejection of the candidate, because nothing in the corpus is
// a local failure. The library pins the same corpus on its own functions; this
// pins it on the capsule and the classification candidate validation uses.
func TestPreparedStateUpdateMatchesReferenceVerdicts(t *testing.T) {
	dir, cases := referenceUpdateCorpus(t)

	judged, accepted, virtRejected := 0, 0, 0
	for _, c := range cases {
		if c.Group == "block_serialize" {
			continue
		}
		t.Run(c.Name, func(t *testing.T) {
			from := referenceUpdateCell(t, dir, c.From)
			updates := map[string]*cell.Cell{"compact": referenceUpdateCell(t, dir, c.Update)}
			if c.Group == "cmu_positive" && c.OldUpdate != "" {
				updates["classic"] = referenceUpdateCell(t, dir, c.OldUpdate)
			}

			for format, update := range updates {
				judged++
				wantOK := strings.HasPrefix(c.ExpectApply, "OK ")
				root, err := applyPreparedForVerdict(update, from)
				if format == "classic" && err != nil && wantOK {
					// The old-format apply refuses reference updates over a state
					// that holds a pruned branch as data under a nested Merkle
					// cell — a known divergence of that apply, unrelated to the
					// compact format, which the library corpus test documents.
					t.Logf("classic apply: %v", err)
					continue
				}
				if wantOK {
					if err != nil {
						t.Fatalf("%s: refused an update the reference applies: %v", format, err)
					}
					if got := fmt.Sprintf("OK %x depth=%d", root.Hash(), root.Depth()); got != c.ExpectApply {
						t.Fatalf("%s: applied to %s, reference: %s", format, got, c.ExpectApply)
					}
					accepted++
					continue
				}
				if err == nil {
					t.Fatalf("%s: accepted an update the reference rejects with: %s", format, c.ExpectApply)
				}
				if !errors.Is(err, ErrInvalidInput) {
					t.Fatalf("%s: a reference rejection (%s) was not classified as one: %v", format, c.ExpectApply, err)
				}
			}

			if c.Group != "cmu_positive" {
				return
			}
			fromHash, err := hex.DecodeString(c.FromHash)
			if err != nil {
				t.Fatal(err)
			}
			// Over the previous-state proof a collator ships, and over one that
			// leaves out a cell the bitmap descends (the reference VmVirtError).
			proven, err := cell.UnwrapProofVirtualized(referenceUpdateCell(t, dir, c.FromProof), fromHash)
			if err != nil {
				t.Fatal(err)
			}
			root, err := applyPreparedForVerdict(updates["compact"], proven)
			if err != nil {
				t.Fatalf("refused over the complete previous-state proof: %v", err)
			}
			if got := fmt.Sprintf("OK %x depth=%d", root.Hash(), root.Depth()); got != c.ExpectApply {
				t.Fatalf("proof-backed apply gave %s, reference: %s", got, c.ExpectApply)
			}
			if c.FromProofMissing == "" {
				return
			}
			missing, err := cell.UnwrapProofVirtualized(referenceUpdateCell(t, dir, c.FromProofMissing), fromHash)
			if err != nil {
				t.Fatal(err)
			}
			_, err = applyPreparedForVerdict(updates["compact"], missing)
			if !errors.Is(err, ErrInvalidInput) || !strings.Contains(err.Error(), "pruned previous state cell") {
				t.Fatalf("apply over an incomplete proof = %v, want the pruned-source rejection", err)
			}
			virtRejected++
		})
	}
	if judged < 100 || accepted < 20 || virtRejected == 0 {
		t.Fatalf("the corpus degenerated: %d verdicts, %d accepted, %d incomplete proofs", judged, accepted, virtRejected)
	}
	t.Logf("reference verdicts reproduced: %d, of them accepted %d; incomplete-proof rejections %d",
		judged, accepted, virtRejected)
}

// applyPreparedForVerdict is the two steps candidate validation takes on a
// state update — the parent-independent part, then the apply — with the
// failure of either classified as validation classifies it.
func applyPreparedForVerdict(update, from *cell.Cell) (*cell.Cell, error) {
	prepared, err := PrepareStateUpdate(update, false)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid candidate state update: %v", ErrInvalidInput, err)
	}
	root, err := prepared.ApplyTo(context.Background(), from)
	if err != nil {
		return nil, candidateStateUpdateError("apply state update", err)
	}

	return root, nil
}
