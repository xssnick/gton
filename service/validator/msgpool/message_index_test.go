package msgpool

import (
	"errors"
	"slices"
	"testing"
)

// Give every entry the very same hash, including all fingerprint bits.
// This also forces a probe sequence that wraps past the last slot.
func TestMessageIndexAllFingerprintsCollide(t *testing.T) {
	const hash = -1
	messages := make([]*InternalMessage, 170)
	for i := range messages {
		messages[i] = imsg(uint64(200+i), uint16(i))
	}
	idx := newMessageIndex(messages, true)
	for i, msg := range messages {
		order := orderKey(msg)
		if idx.key(&msg.Key, hash, i+1) != nil || idx.env(&msg.EnvHash, hash, i+1) != nil || idx.order(&order, hash, i+1) != nil {
			t.Fatalf("false duplicate at %d", i)
		}
	}
	for _, msg := range messages {
		order := orderKey(msg)
		if idx.key(&msg.Key, hash, 0) != msg || idx.env(&msg.EnvHash, hash, 0) != msg || idx.order(&order, hash, 0) != msg {
			t.Fatal("wrong message for colliding lookup")
		}
	}
	missing := imsg(9999, 10000)
	order := orderKey(missing)
	if idx.key(&missing.Key, hash, 0) != nil || idx.env(&missing.EnvHash, hash, 0) != nil || idx.order(&order, hash, 0) != nil {
		t.Fatal("returned a hit for an absent message")
	}
}

func TestBranchBaseChecksAllIdentities(t *testing.T) {
	a, b := imsg(42, 1), imsg(43, 2)
	duplicateKey, duplicateEnv, duplicateOrder := *b, *b, *b
	duplicateKey.Key = a.Key
	duplicateEnv.EnvHash = a.EnvHash
	duplicateOrder.EnqueuedLT = a.EnqueuedLT
	copy(duplicateOrder.Key[12:], a.Key[12:])
	for _, other := range []*InternalMessage{&duplicateKey, &duplicateEnv, &duplicateOrder} {
		if _, err := newBranchBase(nil, []*InternalMessage{a, other}); !errors.Is(err, ErrCutStale) {
			t.Fatalf("duplicate accepted: %v", err)
		}
	}
	// The same message hash may occur at a different next hop and different LT.
	other := duplicateOrder
	other.EnqueuedLT = b.EnqueuedLT
	base, err := newBranchBase(nil, []*InternalMessage{a, &other})
	if err != nil {
		t.Fatal(err)
	}
	br := &Branch{}
	for _, m := range []*InternalMessage{a, &other} {
		if br.lookupKey(nil, base, m.Key) != m || br.lookupEnv(nil, base, m.EnvHash) != m || br.lookupOrder(nil, base, orderKey(m)) != m {
			t.Fatal("mixed queue identities")
		}
	}
}

func TestMessageIndexAgainstMaps(t *testing.T) {
	for _, n := range []int{0, 1, 2, 7, 8, 11, 15, 16, 85, 86, 170, 171, 10000} {
		entries := make([]*InternalMessage, n)
		byKey := map[QueueKey]*InternalMessage{}
		byOrder := map[branchOrderKey]*InternalMessage{}
		byEnv := map[[32]byte]*InternalMessage{}
		for i := range entries {
			msg := imsg(uint64(500+i), uint16(i))
			entries[i] = msg
			byKey[msg.Key] = msg
			byOrder[orderKey(msg)] = msg
			byEnv[msg.EnvHash] = msg
		}

		idx, err := validateSorted(entries, testOwner, true)
		if err != nil {
			t.Fatal(err)
		}
		for i := range n + 100 {
			msg := imsg(uint64(500+i), uint16(i))
			key := orderKey(msg)
			if idx.key(&msg.Key, keyHash(&msg.Key), 0) != byKey[msg.Key] ||
				idx.order(&key, orderHash(&key), 0) != byOrder[key] ||
				idx.env(&msg.EnvHash, envHash(&msg.EnvHash), 0) != byEnv[msg.EnvHash] {
				t.Fatalf("size %d: index mismatch at %d", n, i)
			}
		}
	}
}

func TestValidateSortedDuplicateAtIndexThreshold(t *testing.T) {
	for _, n := range []int{8, 9} {
		entries := make([]*InternalMessage, n)
		for i := range entries {
			entries[i] = imsg(uint64(500+i), uint16(i))
		}

		last := entries[n-1]
		key := last.Key
		last.Key = entries[0].Key
		if _, err := validateSorted(entries, testOwner, false); !errors.Is(err, ErrApplyDisorder) {
			t.Fatalf("size %d: accepted a repeated queue key: %v", n, err)
		}

		last.Key = key
		last.EnvHash = entries[0].EnvHash
		if _, err := validateSorted(entries, testOwner, false); !errors.Is(err, ErrApplyDisorder) {
			t.Fatalf("size %d: accepted a repeated envelope: %v", n, err)
		}
	}
}

type branchDeltaCase struct {
	name     string
	added    *InternalMessage
	keys     []QueueKey
	envs     [][32]byte
	rejected bool
}

// An addition may take over an identity only from a message that the same
// delta removes, whichever way the removal names it.
func TestBranchDeltaReplacesOnlyRemovedMessages(t *testing.T) {
	live, bystander := imsg(1_000, 0), imsg(1_001, 1)
	fresh := imsg(1_100, 2)

	requeued := *live
	requeued.EnvHash = fresh.EnvHash
	sameKey := *fresh
	sameKey.Key = live.Key
	sameEnvelope := *fresh
	sameEnvelope.EnvHash = live.EnvHash
	sameOrder := *fresh
	sameOrder.EnqueuedLT = live.EnqueuedLT
	copy(sameOrder.Key[12:], live.Key[12:])

	byKey := []QueueKey{live.Key}
	byEnvelope := [][32]byte{live.EnvHash}
	otherKey := []QueueKey{bystander.Key}
	for _, tt := range []branchDeltaCase{
		{name: "same message after removal by key", added: live, keys: byKey},
		{name: "same message after removal by envelope", added: live, envs: byEnvelope},
		{name: "requeue in a new envelope", added: &requeued, keys: byKey},
		{name: "key of a removed message", added: &sameKey, envs: byEnvelope},
		{name: "envelope of a removed message", added: &sameEnvelope, keys: byKey},
		{name: "order of a removed message", added: &sameOrder, envs: byEnvelope},
		{name: "live key", added: &sameKey, keys: otherKey, rejected: true},
		{name: "live envelope", added: &sameEnvelope, keys: otherKey, rejected: true},
		{name: "live order", added: &sameOrder, keys: otherKey, rejected: true},
		{name: "removal by key and envelope", added: fresh, keys: byKey, envs: byEnvelope, rejected: true},
		{name: "removal by a repeated key", added: fresh, keys: []QueueKey{live.Key, live.Key}, rejected: true},
		{name: "removal by a repeated envelope", added: fresh, envs: [][32]byte{live.EnvHash, live.EnvHash}, rejected: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			pool, branch, base := branchFixture(t, 2)
			defer pool.Close()

			added := *tt.added
			bindTestMessages(testOwner, 11, []*InternalMessage{&added})
			tip := sref(11, 0xc1).RootHash
			err := branch.AddCandidate(CandidateRequest{
				ID:    tip,
				Seqno: 11,
				Base:  []CandidateSource{{Source: baseSource, Visible: base}},
				Delta: &InternalsDelta{Added: []*InternalMessage{&added}, RemovedKeys: tt.keys, RemovedEnvHashes: tt.envs},
			})
			if tt.rejected {
				if !errors.Is(err, ErrCutStale) {
					t.Fatalf("conflicting delta: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}

			cut, err := branch.Cut(CutRequest{
				Sources:      map[ShardIdent]CutSource{baseSource: {Visible: base}},
				CandidateTip: &tip,
			})
			if err != nil {
				t.Fatal(err)
			}
			if len(cut.Messages) != 2 || !slices.Contains(cut.Messages, &added) {
				t.Fatalf("cut has %d messages, want the replacement and the untouched one", len(cut.Messages))
			}
		})
	}
}
