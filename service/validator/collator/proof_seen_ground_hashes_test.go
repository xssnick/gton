package collator

import (
	"encoding/binary"
	"math/rand"
	"testing"

	"github.com/xssnick/tonutils-go/tvm/cell"
)

// The estimator's set is keyed by hashes of cells a contract or a sender wrote,
// so its slot positions must not be theirs to pick. Each family below is cheap
// to produce and chained the whole population into one probe run while the slot
// was read from the leading hash bytes: every charge of the block then walked
// that run.
//
//   - shared lead: the four bytes the unkeyed fingerprint read are equal;
//   - window: only the five bits that pick an eighth of the final table are
//     fixed, 32 hashes per cell, and linear probing chains the set anyway;
//   - counter: consecutive words, which an additive key would leave adjacent.
//
// Every key also ends in the same byte, so the whole set lands in one shard.
func TestProofSeenHashSetResistsGroundHashes(t *testing.T) {
	const (
		count = 40000
		// Random keys leave a longest run of a few dozen slots at the half
		// load this table grows at; a ground set left at least count/8.
		maxRun = 1024
	)

	rnd := rand.New(rand.NewSource(2026121905))
	families := map[string]func(hash *cell.Hash, i int){
		"shared lead": func(hash *cell.Hash, i int) {
			rnd.Read(hash[:])
			copy(hash[:4], []byte{0xA0, 0xB1, 0xC2, 0xD3})
		},
		"window": func(hash *cell.Hash, i int) {
			rnd.Read(hash[:])
			fingerprint := binary.LittleEndian.Uint32(hash[:4])
			binary.LittleEndian.PutUint32(hash[:4], fingerprint&^(0x1f<<12))
		},
		"counter": func(hash *cell.Hash, i int) {
			binary.LittleEndian.PutUint64(hash[:8], uint64(i))
		},
	}

	for name, fill := range families {
		var set proofSeenHashSet
		for i := range count {
			var hash cell.Hash
			fill(&hash, i)
			binary.LittleEndian.PutUint32(hash[20:], uint32(i))
			hash[len(hash)-1] = 0x07

			if prior := set.observe(hash, proofSeenLoaded, 0); prior != 0 {
				t.Fatalf("%s: key %d was already in the set with flags %#x", name, i, prior)
			}
			if !set.emitted(hash) {
				t.Fatalf("%s: key %d is not in the set after it was observed", name, i)
			}
		}
		if set.count != count {
			t.Fatalf("%s: set holds %d entries, want %d", name, set.count, count)
		}

		longest, run := 0, 0
		// Twice around, so a run that wraps the end of the table is seen whole.
		for i := 0; i < 2*len(set.slots) && run < len(set.slots); i++ {
			if set.slots[i%len(set.slots)] == 0 {
				run = 0
				continue
			}
			run++
			longest = max(longest, run)
		}
		if longest > maxRun {
			t.Errorf("%s keys chain %d of %d entries into one probe run", name, longest, count)
		}
	}
}
