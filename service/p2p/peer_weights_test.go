package p2p

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

// Compute the weights of one draw from scratch, independently of the
// incremental state. Both minima are over the eligible roster, including zero-weight peers.
func referencePeerWeights(s *overlaySubscription, peers []rankedPeer, major, minor int32) []int {
	low := math.MaxFloat64
	var rtt time.Duration
	for _, p := range peers {
		if !peerEligibleVersion(p.versionMajor, p.versionMinor, major, minor) {
			continue
		}
		low = min(low, p.unreliability)
		if p.roundtrip > 0 && (rtt == 0 || p.roundtrip < rtt) {
			rtt = p.roundtrip
		}
	}
	weights := make([]int, len(peers))
	for i, p := range peers {
		if !peerEligibleVersion(p.versionMajor, p.versionMinor, major, minor) {
			continue
		}
		score := uint32(math.Max(0, p.unreliability-low))
		if p.versionMajor < s.spec.ProtoVersionMajor {
			score += 4
		} else if p.versionMajor == s.spec.ProtoVersionMajor && p.versionMinor < s.spec.ProtoVersionMinor {
			score += 2
		}
		score += peerRoundtripPenalty(p.roundtrip, rtt)
		if score <= peerFailUnreliability {
			weights[i] = 1 << (peerFailUnreliability - score)
		}
	}
	return weights
}

func TestPeerWeightsMatchEveryDraw(t *testing.T) {
	sub := &overlaySubscription{spec: overlaySpec{ProtoVersionMajor: 3, ProtoVersionMinor: 5}}
	rng := rand.New(rand.NewPCG(1234, 5678))
	for trial := range 160 {
		peers := make([]rankedPeer, 1+rng.IntN(300))
		for i := range peers {
			peers[i] = rankedPeer{
				versionMajor: 2 + rng.Int32N(3), versionMinor: rng.Int32N(8),
				roundtrip:     time.Duration(rng.IntN(16)) * 175 * time.Millisecond,
				unreliability: float64(rng.IntN(80)) / 4,
			}
		}
		major, minor := int32(trial%6), int32(trial%7)
		state := sub.peerWeights(peers, major, minor)
		for step := range weightedPeerDrawLimit {
			total := 0
			for i, w := range referencePeerWeights(sub, peers, major, minor) {
				if peers[i].weight != w {
					t.Fatalf("trial %d draw %d peer %d weight=%d want %d", trial, step, i, peers[i].weight, w)
				}
				if w != 0 {
					if peerIndexForTicket(peers, total) != i || peerIndexForTicket(peers, total+w-1) != i {
						t.Fatalf("interval mismatch at %d", i)
					}
				}
				total += w
			}
			if state.total != total {
				t.Fatalf("sum=%d want %d", state.total, total)
			}
			if total == 0 {
				break
			}
			idx := peerIndexForTicket(peers, rng.IntN(total))
			chosen := peers[idx]
			peers[idx] = peers[len(peers)-1]
			peers = peers[:len(peers)-1]
			if state.remove(chosen) {
				state = sub.peerWeights(peers, major, minor)
			}
		}
	}
}

// Next to a perfect peer both unreliable ones are over the failure threshold
// and weigh nothing. Once it is drawn, the minimum moves and they weigh the
// same, so the second position must be random instead of preference-sorted.
func TestPreferredPeersRecomputeWeightsAfterLastMinimum(t *testing.T) {
	sub := &overlaySubscription{}
	best, second, third := testArchiveCandidate("best"), testArchiveCandidate("second"), testArchiveCandidate("third")
	second.unreliability = peerFailUnreliability + 1
	third.unreliability = peerFailUnreliability + 1.5

	seconds := map[*overlayPeer]int{}
	for range 64 {
		got := sub.orderPreferredPeers([]*overlayPeer{third, best, second}, 0, 0)
		if len(got) != 3 || got[0] != best {
			t.Fatal("the only peer with a weight was not drawn first")
		}
		seconds[got[1]]++
	}
	if seconds[second] == 0 || seconds[third] == 0 {
		t.Fatalf("second draw kept the weights of the first one: %d/%d", seconds[second], seconds[third])
	}
}

func TestPreferredPeersKeepSortedTail(t *testing.T) {
	sub := &overlaySubscription{}
	candidates := make([]*overlayPeer, 128)
	for i := range candidates {
		p := testArchiveCandidate(fmt.Sprint(i))
		p.unreliability = float64(i % 3)
		p.roundtrip = time.Duration(i%5) * time.Millisecond
		candidates[i] = p
	}
	original := slices.Clone(candidates)
	got := sub.orderPreferredPeers(candidates, 0, 0)
	if !slices.Equal(candidates, original) || len(got) != len(original) {
		t.Fatal("input modified or candidates lost")
	}
	seen := map[PeerID]bool{}
	for _, p := range got {
		if seen[p.id] {
			t.Fatal("duplicate peer")
		}
		seen[p.id] = true
	}
	tail := got[weightedPeerDrawLimit:]
	ordered := slices.Clone(tail)
	sortPeersByPreference(ordered)
	if !slices.Equal(ordered, tail) {
		t.Fatal("tail is not sorted")
	}
}
