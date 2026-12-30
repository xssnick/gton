package msgpool

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

var allShard = ShardIdent{Workchain: 0, Shard: ShardAll}

func TestAddAndSelect(t *testing.T) {
	env := newPoolEnv(t)
	msg := env.mustAdd(buildExtMsg(t, 0, testAddr(0x01), bodyWithTag(1), msgOpts{}), 0)

	st := env.pool.Stats()
	requireEqual(t, st.Added, uint64(1), "added")
	requireEqual(t, st.Pooled, 1, "pooled")

	got := env.pool.SelectForBlock(allShard, 0)
	requireEqual(t, len(got), 1, "selected")
	requireEqual(t, got[0].Hash, msg.Hash, "message")
	parsed, err := got[0].Parsed()
	if err != nil {
		t.Fatal(err)
	}
	if got[0].Root() == nil || parsed.DstAddr == nil {
		t.Fatal("selected message must carry root and parsed views")
	}
}

func TestAddRejectsGarbage(t *testing.T) {
	env := newPoolEnv(t)
	// A non ext-in cell must be rejected on assembly.
	intMsg := cell.BeginCell().MustStoreUInt(0, 4).EndCell()
	result, err := env.pool.AddExternal(len(intMsg.ToBOC()), intMsg, nil, 0)
	if err == nil {
		t.Fatal("non ext-in root must fail")
	}
	if result.Outcome != ExternalAddInvalid || result.Destination != (AccountDestination{}) {
		t.Fatalf("failed add result = %+v, want invalid zero result", result)
	}
	requireEqual(t, env.pool.Stats().Pooled, 0, "nothing pooled")
}

func TestAddRejectsInvalidSerializedSizeBeforeExistingFastPath(t *testing.T) {
	env := newPoolEnv(t)
	message := buildExtMsg(t, 0, testAddr(0x01), bodyWithTag(1), msgOpts{})
	env.mustAdd(message, 0)

	for _, serializedSize := range []int{0, -1} {
		result, err := env.pool.AddExternal(serializedSize, message.root, nil, 0)
		if !errors.Is(err, ErrInvalidExternalSize) {
			t.Fatalf("serialized size %d error = %v, want ErrInvalidExternalSize", serializedSize, err)
		}
		if result != (ExternalAddResult{}) {
			t.Fatalf("serialized size %d result = %+v, want zero result", serializedSize, result)
		}
	}

	stats := env.pool.Stats()
	if stats.Pooled != 1 || stats.DedupSkipped != 0 {
		t.Fatalf("invalid sizes mutated pool stats: %+v", stats)
	}
}

func TestDedupIdempotent(t *testing.T) {
	env := newPoolEnv(t)
	raw := buildExtMsg(t, 0, testAddr(0x02), bodyWithTag(1), msgOpts{})

	env.mustAdd(raw, 0)
	result, err := env.pool.AddExternal(len(raw.raw), raw.root, nil, 0)
	if err != nil {
		t.Fatalf("duplicate add must be a no-op, got %v", err)
	}
	wantDestination := AccountDestination{Workchain: 0, Account: testAddr(0x02)}
	if result.Outcome != ExternalAddExisting || result.Destination != wantDestination {
		t.Fatalf("existing result = %+v, want existing destination %+v", result, wantDestination)
	}

	st := env.pool.Stats()
	requireEqual(t, st.DedupSkipped, uint64(1), "dedup counter")
	requireEqual(t, st.Pooled, 1, "still one pooled")
}

func TestPriorityBump(t *testing.T) {
	env := newPoolEnv(t)
	raw := buildExtMsg(t, 0, testAddr(0x03), bodyWithTag(1), msgOpts{})

	msg := env.mustAdd(raw, 0)
	result, err := env.pool.AddExternal(len(raw.raw), raw.root, nil, 3)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != ExternalAddExisting {
		t.Fatalf("priority bump outcome = %d, want ExternalAddExisting", result.Outcome)
	}
	requireEqual(t, env.pool.Stats().PriorityBumps, uint64(1), "bump counter")

	// Re-adding at a lower priority afterwards is a plain duplicate.
	if _, err := env.pool.AddExternal(len(raw.raw), raw.root, nil, 1); err != nil {
		t.Fatal(err)
	}
	requireEqual(t, env.pool.Stats().PriorityBumps, uint64(1), "no second bump")

	got := env.pool.SelectForBlock(allShard, 0)
	requireEqual(t, len(got), 1, "one message")
	requireEqual(t, got[0].Hash, msg.Hash, "same message")
	requireEqual(t, env.pool.Stats().Pooled, 1, "no duplicates pooled")
}

func TestPriorityBumpKeepsMessageWhenTargetFull(t *testing.T) {
	env := newPoolEnv(t, func(c *Config) { c.MempoolLimit = 1 })
	rawA := buildExtMsg(t, 0, testAddr(0x04), bodyWithTag(1), msgOpts{})
	rawB := buildExtMsg(t, 0, testAddr(0x05), bodyWithTag(2), msgOpts{})

	env.mustAdd(rawA, 2) // fills level 2
	env.mustAdd(rawB, 0)
	// Bumping B into the full level 2 must keep it pooled at level 0.
	if _, err := env.pool.AddExternal(len(rawB.raw), rawB.root, nil, 2); err != nil {
		t.Fatal(err)
	}
	requireEqual(t, env.pool.Stats().PriorityBumps, uint64(0), "bump refused")
	requireEqual(t, env.pool.Stats().Pooled, 2, "nothing lost")
	requireEqual(t, len(env.pool.SelectForBlock(allShard, 0)), 2, "both served")
}

func TestCaps(t *testing.T) {
	env := newPoolEnv(t, func(c *Config) {
		c.PerAddressLimit = 2
		c.MempoolLimit = 3
	})
	addr := testAddr(0x06)

	env.mustAdd(buildExtMsg(t, 0, addr, bodyWithTag(1), msgOpts{}), 0)
	env.mustAdd(buildExtMsg(t, 0, addr, bodyWithTag(2), msgOpts{}), 0)
	// Third to the same address is refused.
	rejected := buildExtMsg(t, 0, addr, bodyWithTag(3), msgOpts{})
	if _, err := env.pool.AddExternal(len(rejected.raw), rejected.root, nil, 0); !errors.Is(err, ErrExternalCapacity) {
		t.Fatalf("per-address rejection error = %v, want ErrExternalCapacity", err)
	}
	st := env.pool.Stats()
	requireEqual(t, st.OverflowAddress, uint64(1), "per-address overflow")
	requireEqual(t, st.Pooled, 2, "per-address cap held")

	// Global cap.
	env.mustAdd(buildExtMsg(t, 0, testAddr(0x07), bodyWithTag(4), msgOpts{}), 0)
	rejected = buildExtMsg(t, 0, testAddr(0x08), bodyWithTag(5), msgOpts{})
	if _, err := env.pool.AddExternal(len(rejected.raw), rejected.root, nil, 0); !errors.Is(err, ErrExternalCapacity) {
		t.Fatalf("mempool rejection error = %v, want ErrExternalCapacity", err)
	}
	st = env.pool.Stats()
	requireEqual(t, st.OverflowMempool, uint64(1), "mempool overflow")
	requireEqual(t, st.Pooled, 3, "mempool cap held")
}

func TestBytesBudget(t *testing.T) {
	first := buildExtMsg(t, 0, testAddr(0x09), bodyWithTag(1), msgOpts{})
	second := buildExtMsg(t, 0, testAddr(0x0a), bodyWithTag(1), msgOpts{})
	rejected := buildExtMsg(t, 0, testAddr(0x0b), bodyWithTag(1), msgOpts{})
	limit := int64(len(first.raw) + len(second.raw))
	env := newPoolEnv(t, func(c *Config) { c.MempoolBytesLimit = limit })

	env.mustAdd(first, 0)
	env.mustAdd(second, 0)
	stats := env.pool.Stats()
	if stats.PooledBytes != limit || stats.Pooled != 2 {
		t.Fatalf("pool at exact byte boundary = %+v, want bytes=%d pooled=2", stats, limit)
	}
	if _, err := env.pool.AddExternal(len(rejected.raw), rejected.root, nil, 0); !errors.Is(err, ErrExternalCapacity) {
		t.Fatalf("byte overflow error = %v, want ErrExternalCapacity", err)
	}
	stats = env.pool.Stats()
	if stats.PooledBytes != limit || stats.Pooled != 2 || stats.OverflowBytes != 1 {
		t.Fatalf("pool after byte overflow = %+v, want bytes=%d pooled=2 overflow=1", stats, limit)
	}
}

func TestBytesBudgetIsPerPriorityLevel(t *testing.T) {
	broadcast := buildExtMsg(t, 0, testAddr(0x09), bodyWithTag(1), msgOpts{})
	local := buildExtMsg(t, 0, testAddr(0x0a), bodyWithTag(1), msgOpts{})
	other := buildExtMsg(t, 0, testAddr(0x0b), bodyWithTag(1), msgOpts{})
	env := newPoolEnv(t, func(c *Config) { c.MempoolBytesLimit = int64(len(broadcast.raw)) })

	// Broadcasts that fill their level leave the local level its own budget.
	env.mustAdd(broadcast, ExternalPriorityBroadcast)
	pooled := env.mustAdd(local, ExternalPriorityLocal)

	// A priority raise respects the budget of the level it moves to.
	if _, err := env.pool.AddExternal(len(broadcast.raw), broadcast.root, nil, ExternalPriorityLocal); err != nil {
		t.Fatal(err)
	}
	if bumps := env.pool.Stats().PriorityBumps; bumps != 0 {
		t.Fatalf("priority bumps = %d, want the full level to refuse the move", bumps)
	}

	// Removal and moves return the bytes to the level the message leaves.
	env.pool.EraseApplied([][32]byte{pooled.HashNorm})
	if _, err := env.pool.AddExternal(len(broadcast.raw), broadcast.root, nil, ExternalPriorityLocal); err != nil {
		t.Fatal(err)
	}
	if bumps := env.pool.Stats().PriorityBumps; bumps != 1 {
		t.Fatalf("priority bumps = %d, want the emptied level to take the message", bumps)
	}
	env.mustAdd(other, ExternalPriorityBroadcast)
}

func TestFullPoolWarningIsRateLimited(t *testing.T) {
	var output bytes.Buffer
	logger := zerolog.New(&output).Level(zerolog.WarnLevel)
	env := newPoolEnv(t, func(c *Config) {
		c.MempoolLimit = 1
		c.Logger = &logger
	})
	env.mustAdd(buildExtMsg(t, 0, testAddr(1), bodyWithTag(1), msgOpts{}), 0)
	refuse := func(tag byte) {
		t.Helper()
		message := buildExtMsg(t, 0, testAddr(tag), bodyWithTag(uint64(tag)), msgOpts{})
		if _, err := env.pool.AddExternal(len(message.raw), message.root, nil, 0); !errors.Is(err, ErrExternalCapacity) {
			t.Fatalf("add to a full pool = %v, want ErrExternalCapacity", err)
		}
	}

	refuse(2)
	refuse(3)
	requireEqual(t, strings.Count(output.String(), "pool is full"), 1, "warnings of one overload")

	env.clock.advance(fullWarnInterval)
	refuse(4)
	requireEqual(t, strings.Count(output.String(), "pool is full"), 2, "warnings after the interval")
}

func TestSelectShardFilteringAndPriorityOrder(t *testing.T) {
	env := newPoolEnv(t)
	// Basechain, prefix top bit 0 (left shard) at priority 0.
	lo := env.mustAdd(buildExtMsg(t, 0, testAddr(0x11), bodyWithTag(1), msgOpts{}), 0)
	// Basechain, prefix top bit 1 (right shard) at priority 2.
	hi := env.mustAdd(buildExtMsg(t, 0, testAddr(0x91), bodyWithTag(2), msgOpts{}), 2)
	// Masterchain.
	mc := env.mustAdd(buildExtMsg(t, -1, testAddr(0x22), bodyWithTag(3), msgOpts{}), 0)

	all := env.pool.SelectForBlock(allShard, 0)
	requireEqual(t, len(all), 2, "basechain selection size")
	requireEqual(t, all[0].Hash, hi.Hash, "higher priority first")
	requireEqual(t, all[1].Hash, lo.Hash, "lower priority second")

	left := env.pool.SelectForBlock(ShardIdent{Workchain: 0, Shard: 0x4000000000000000}, 0)
	requireEqual(t, len(left), 1, "left shard size")
	requireEqual(t, left[0].Hash, lo.Hash, "left shard message")

	right := env.pool.SelectForBlock(ShardIdent{Workchain: 0, Shard: 0xC000000000000000}, 0)
	requireEqual(t, len(right), 1, "right shard size")
	requireEqual(t, right[0].Hash, hi.Hash, "right shard message")

	mcGot := env.pool.SelectForBlock(ShardIdent{Workchain: -1, Shard: ShardAll}, 0)
	requireEqual(t, len(mcGot), 1, "masterchain size")
	requireEqual(t, mcGot[0].Hash, mc.Hash, "masterchain message")

	// The limit caps the batch and keeps the priority order.
	limited := env.pool.SelectForBlock(allShard, 1)
	requireEqual(t, len(limited), 1, "limit respected")
	requireEqual(t, limited[0].Hash, hi.Hash, "highest priority within limit")
}

func TestSelectDeterministicWithClock(t *testing.T) {
	order := func(seed int64) [][32]byte {
		env := newPoolEnv(t, func(c *Config) { c.Clock = newFakeClockAt(seed) })
		for i := 0; i < 16; i++ {
			env.mustAdd(buildExtMsg(t, 0, testAddr(byte(i+1)), bodyWithTag(uint64(i)), msgOpts{}), 0)
		}
		var out [][32]byte
		for _, m := range env.pool.SelectForBlock(allShard, 0) {
			out = append(out, m.Hash)
		}
		return out
	}
	a1, a2, b := order(7), order(7), order(8)
	requireEqual(t, len(a1), 16, "size")
	for i := range a1 {
		if a1[i] != a2[i] {
			t.Fatal("same seed must give the same order")
		}
	}
	same := true
	for i := range a1 {
		if a1[i] != b[i] {
			same = false
			break
		}
	}
	if same {
		t.Fatal("different seeds should shuffle differently")
	}
}

func TestLimitedSelectionMatchesFullPrefix(t *testing.T) {
	buildPool := func() *Pool {
		env := newPoolEnv(t, func(c *Config) { c.Clock = newFakeClockAt(77) })
		for i := 0; i < 128; i++ {
			env.mustAdd(buildExtMsg(t, 0, testAddr(byte(i+1)), bodyWithTag(uint64(i)), msgOpts{}), 0)
		}
		return env.pool
	}

	full := buildPool().SelectForBlock(allShard, 0)
	limited := buildPool().SelectForBlock(allShard, 17)
	requireEqual(t, len(limited), 17, "limited size")
	for i := range limited {
		if limited[i].Hash != full[i].Hash {
			t.Fatalf("limited selection differs from full prefix at %d", i)
		}
	}
}

func TestCompleteDeletes(t *testing.T) {
	env := newPoolEnv(t)
	addr := testAddr(0x0c)
	msgA := env.mustAdd(buildExtMsg(t, 0, addr, bodyWithTag(1), msgOpts{}), 0)
	msgB := env.mustAdd(buildExtMsg(t, 0, addr, bodyWithTag(2), msgOpts{}), 0)

	selected := env.pool.SelectForBlock(allShard, 0)
	var refB ExternalRef
	for _, msg := range selected {
		if msg.Hash == msgB.Hash {
			refB = msg.Reference()
		}
	}
	if refB == (ExternalRef{}) {
		t.Fatal("message B was not selected")
	}

	// B is ruled out permanently, A stays pooled and selectable.
	if err := env.pool.Complete([]ExternalFeedback{{Ref: refB, Outcome: ExternalInvalid}}); err != nil {
		t.Fatal(err)
	}
	st := env.pool.Stats()
	requireEqual(t, st.InvalidDeleted, uint64(1), "deleted")
	requireEqual(t, st.Pooled, 1, "one message left")
	got := env.pool.SelectForBlock(allShard, 0)
	requireEqual(t, len(got), 1, "survivor selectable")
	requireEqual(t, got[0].Hash, msgA.Hash, "survivor identity")

	// Feedback for an already removed message is an idempotent no-op.
	if err := env.pool.Complete([]ExternalFeedback{{Ref: refB, Outcome: ExternalInvalid}}); err != nil {
		t.Fatal(err)
	}
	requireEqual(t, env.pool.Stats().InvalidDeleted, uint64(1), "idempotent")
}

func TestCompleteRejectsUnknownOutcomeWithoutMutation(t *testing.T) {
	env := newPoolEnv(t)
	env.mustAdd(buildExtMsg(t, 0, testAddr(0x5a), bodyWithTag(1), msgOpts{}), 0)
	selected := env.pool.SelectForBlock(allShard, 1)

	err := env.pool.Complete([]ExternalFeedback{{
		Ref:     selected[0].Reference(),
		Outcome: ExternalOutcome(255),
	}})
	if !errors.Is(err, ErrInvalidExternalOutcome) {
		t.Fatalf("unknown feedback outcome: %v", err)
	}
	requireEqual(t, env.pool.Stats().Pooled, 1, "invalid batch must not mutate the pool")
}

func TestRejectedFeedbackErasesNormalizedVariants(t *testing.T) {
	for _, outcome := range []ExternalOutcome{ExternalInvalid, ExternalNotAccepted} {
		t.Run(fmt.Sprint(outcome), func(t *testing.T) {
			env := newPoolEnv(t)
			addr := testAddr(0x5b)
			body := bodyWithTag(1)
			first := env.mustAdd(buildExtMsg(t, 0, addr, body, msgOpts{importFee: 0}), 0)
			second := env.mustAdd(buildExtMsg(t, 0, addr, body, msgOpts{importFee: 777}), 1)
			other := env.mustAdd(buildExtMsg(t, 0, addr, bodyWithTag(2), msgOpts{}), 0)
			requireEqual(t, first.HashNorm, second.HashNorm, "normalized variants")
			var ref ExternalRef
			for _, snapshot := range env.pool.SelectForBlock(allShard, 3) {
				if snapshot.Hash == first.Hash {
					ref = snapshot.Reference()
				}
			}
			if err := env.pool.Complete([]ExternalFeedback{{Ref: ref, Outcome: outcome}}); err != nil {
				t.Fatal(err)
			}
			ready := env.pool.SelectForBlock(allShard, 3)
			requireEqual(t, len(ready), 1, "only unrelated message remains")
			requireEqual(t, ready[0].Hash, other.Hash, "unrelated normalized hash remains")
			stats := env.pool.Stats()
			if outcome == ExternalInvalid {
				requireEqual(t, stats.InvalidDeleted, uint64(2), "invalid variants deleted")
			} else {
				requireEqual(t, stats.RejectedDeleted, uint64(2), "rejected variants deleted")
			}
			env.clock.advance(DefaultIncludedRetryDelay)
			requireEqual(t, len(env.pool.SelectForBlock(allShard, 3)), 1, "rejected variants never reactivate")
		})
	}
}

func TestIncludedFeedbackQuarantinesBeforeRetry(t *testing.T) {
	const quarantine = 10 * time.Second
	env := newPoolEnv(t, func(c *Config) { c.IncludedRetryDelay = quarantine })
	env.mustAdd(buildExtMsg(t, 0, testAddr(0x5c), bodyWithTag(1), msgOpts{}), 0)

	selected := env.pool.SelectForBlock(allShard, 1)[0]
	if err := env.pool.Complete([]ExternalFeedback{{
		Ref:     selected.Reference(),
		Outcome: ExternalIncluded,
	}}); err != nil {
		t.Fatal(err)
	}
	if next := env.pool.SelectForBlock(allShard, 1); len(next) != 0 {
		t.Fatalf("included message remained selectable: %d", len(next))
	}
	env.clock.advance(quarantine - time.Nanosecond)
	if next := env.pool.SelectForBlock(allShard, 1); len(next) != 0 {
		t.Fatalf("included message retried before quarantine elapsed: %d", len(next))
	}
	env.clock.advance(time.Nanosecond)
	next := env.pool.SelectForBlock(allShard, 1)[0]
	if next.Reference().Generation == selected.Reference().Generation {
		t.Fatal("completed generation must advance")
	}
	if err := env.pool.Complete([]ExternalFeedback{{
		Ref:     next.Reference(),
		Outcome: ExternalSkippedLimit,
	}}); err != nil {
		t.Fatal(err)
	}
	afterSkip := env.pool.SelectForBlock(allShard, 1)[0]
	if afterSkip.Reference().Generation != next.Reference().Generation {
		t.Fatal("limit-skipped feedback must not consume a selection generation")
	}
	stats := env.pool.Stats()
	requireEqual(t, stats.Pooled, 1, "retryable outcomes stay pooled")
	requireEqual(t, stats.IncludedQuarantined, uint64(1), "quarantine counted")
	requireEqual(t, stats.IncludedReleased, uint64(1), "release counted")
}

func TestIncludedFeedbackQuarantinesNormalizedVariants(t *testing.T) {
	const quarantine = 10 * time.Second
	env := newPoolEnv(t, func(c *Config) { c.IncludedRetryDelay = quarantine })
	addr := testAddr(0x5e)
	body := bodyWithTag(1)
	first := env.mustAdd(buildExtMsg(t, 0, addr, body, msgOpts{importFee: 0}), 0)
	second := env.mustAdd(buildExtMsg(t, 0, addr, body, msgOpts{importFee: 777}), 0)
	requireEqual(t, first.HashNorm, second.HashNorm, "normalized variants match")

	selected := env.pool.SelectForBlock(allShard, 1)[0]
	if err := env.pool.Complete([]ExternalFeedback{{
		Ref:     selected.Reference(),
		Outcome: ExternalIncluded,
	}}); err != nil {
		t.Fatal(err)
	}
	if retry := env.pool.SelectForBlock(allShard, 0); len(retry) != 0 {
		t.Fatalf("normalized variants remained selectable: %d", len(retry))
	}

	env.clock.advance(quarantine)
	if retry := env.pool.SelectForBlock(allShard, 0); len(retry) != 2 {
		t.Fatalf("released normalized variants = %d, want two", len(retry))
	}
	stats := env.pool.Stats()
	requireEqual(t, stats.IncludedQuarantined, uint64(2), "both variants quarantined")
	requireEqual(t, stats.IncludedReleased, uint64(2), "both variants released")
}

func TestSkippedFeedbackCannotHideConcurrentExecutionResult(t *testing.T) {
	env := newPoolEnv(t)
	env.mustAdd(buildExtMsg(t, 0, testAddr(0x5d), bodyWithTag(1), msgOpts{}), 0)
	ref := env.pool.SelectForBlock(allShard, 1)[0].Reference()

	if err := env.pool.Complete([]ExternalFeedback{{Ref: ref, Outcome: ExternalSkippedLimit}}); err != nil {
		t.Fatal(err)
	}
	if err := env.pool.Complete([]ExternalFeedback{{Ref: ref, Outcome: ExternalInvalid}}); err != nil {
		t.Fatal(err)
	}
	if stats := env.pool.Stats(); stats.Pooled != 0 || stats.InvalidDeleted != 1 || stats.StaleFeedback != 0 {
		t.Fatalf("execution result after skipped feedback was lost: %+v", stats)
	}
}

func TestStaleRejectionCannotDeleteQuarantinedNormalizedVariants(t *testing.T) {
	env := newPoolEnv(t)
	first := env.mustAdd(buildExtMsg(t, 0, testAddr(0x5f), bodyWithTag(1), msgOpts{}), 0)
	env.mustAdd(buildExtMsg(t, 0, testAddr(0x5f), bodyWithTag(1), msgOpts{importFee: 12}), 1)
	var ref ExternalRef
	for _, snapshot := range env.pool.SelectForBlock(allShard, 2) {
		if snapshot.Hash == first.Hash {
			ref = snapshot.Reference()
		}
	}
	if err := env.pool.Complete([]ExternalFeedback{{Ref: ref, Outcome: ExternalIncluded}}); err != nil {
		t.Fatal(err)
	}
	if err := env.pool.Complete([]ExternalFeedback{{Ref: ref, Outcome: ExternalNotAccepted}}); err != nil {
		t.Fatal(err)
	}
	stats := env.pool.Stats()
	requireEqual(t, stats.Pooled, 2, "stale rejection preserves quarantined variants")
	requireEqual(t, stats.StaleFeedback, uint64(1), "stale generation counted")
	env.clock.advance(DefaultIncludedRetryDelay)
	ready := env.pool.SelectForBlock(allShard, 2)
	requireEqual(t, len(ready), 2, "variants released")
	if err := env.pool.Complete([]ExternalFeedback{{Ref: ready[0].Reference(), Outcome: ExternalNotAccepted}}); err != nil {
		t.Fatal(err)
	}
	requireEqual(t, env.pool.Stats().Pooled, 0, "current rejection removes all variants")
}

func TestConcurrentFeedbackConsumesGenerationOnce(t *testing.T) {
	env := newPoolEnv(t)
	env.mustAdd(buildExtMsg(t, 0, testAddr(0x5e), bodyWithTag(1), msgOpts{}), 0)
	ref := env.pool.SelectForBlock(allShard, 1)[0].Reference()

	const workers = 32
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := env.pool.Complete([]ExternalFeedback{{
				Ref:     ref,
				Outcome: ExternalNotAccepted,
			}}); err != nil {
				t.Errorf("complete: %v", err)
			}
		}()
	}
	wg.Wait()

	st := env.pool.Stats()
	requireEqual(t, st.RejectedDeleted, uint64(1), "concurrent feedback deletes exactly once")
	requireEqual(t, st.Pooled, 0, "message is deleted")
}

func TestEraseAppliedByNormalizedHash(t *testing.T) {
	env := newPoolEnv(t)
	addr := testAddr(0x0d)
	body := bodyWithTag(1)
	// Two raw variants of the same logical message: different import fees.
	msgA := env.mustAdd(buildExtMsg(t, 0, addr, body, msgOpts{importFee: 0}), 0)
	msgB := env.mustAdd(buildExtMsg(t, 0, addr, body, msgOpts{importFee: 777}), 0)
	if msgA.Hash == msgB.Hash {
		t.Fatal("raw hashes must differ")
	}
	requireEqual(t, msgA.HashNorm, msgB.HashNorm, "normalized hashes match")
	requireEqual(t, env.pool.Stats().Pooled, 2, "both pooled")

	env.pool.EraseApplied([][32]byte{msgA.HashNorm})
	st := env.pool.Stats()
	requireEqual(t, st.Pooled, 0, "both variants erased")
	requireEqual(t, st.AppliedRequested, uint64(1), "applied requested")
	requireEqual(t, st.AppliedDeleted, uint64(2), "applied deleted")
	requireEqual(t, len(env.pool.expiry), 0, "expiry records removed")
}

func TestEraseAppliedRemovesQuarantinedMessageImmediately(t *testing.T) {
	env := newPoolEnv(t)
	added := env.mustAdd(buildExtMsg(t, 0, testAddr(0x0e), bodyWithTag(1), msgOpts{}), 0)
	selected := env.pool.SelectForBlock(allShard, 1)[0]
	if err := env.pool.Complete([]ExternalFeedback{{
		Ref:     selected.Reference(),
		Outcome: ExternalIncluded,
	}}); err != nil {
		t.Fatal(err)
	}

	env.pool.EraseApplied([][32]byte{added.HashNorm})
	env.clock.advance(DefaultIncludedRetryDelay)
	if retry := env.pool.SelectForBlock(allShard, 1); len(retry) != 0 {
		t.Fatalf("applied message returned after quarantine: %d", len(retry))
	}
	stats := env.pool.Stats()
	requireEqual(t, stats.Pooled, 0, "applied quarantined message erased")
	requireEqual(t, stats.AppliedDeleted, uint64(1), "applied deletion counted")
	requireEqual(t, stats.IncludedReleased, uint64(0), "erased quarantine not released")
}

func TestEraseAppliedManyNormalizedVariants(t *testing.T) {
	env := newPoolEnv(t)
	addr := testAddr(0x5d)
	body := bodyWithTag(1)

	const variants = 256
	var normalized [32]byte
	for i := 0; i < variants; i++ {
		msg := env.mustAdd(buildExtMsg(t, 0, addr, body, msgOpts{importFee: uint64(i)}), 0)
		if i == 0 {
			normalized = msg.HashNorm
		} else {
			requireEqual(t, msg.HashNorm, normalized, "normalized variant")
		}
	}

	env.pool.EraseApplied([][32]byte{normalized})
	st := env.pool.Stats()
	requireEqual(t, st.Pooled, 0, "all normalized variants removed")
	requireEqual(t, st.AppliedDeleted, uint64(variants), "all variants counted")
	requireEqual(t, len(env.pool.expiry), 0, "no stale expiry records")
}

func TestTTLExpiry(t *testing.T) {
	env := newPoolEnv(t)
	env.mustAdd(buildExtMsg(t, 0, testAddr(0x0e), bodyWithTag(1), msgOpts{}), 0)

	env.clock.advance(599 * time.Second)
	requireEqual(t, len(env.pool.SelectForBlock(allShard, 0)), 1, "alive before TTL")

	env.clock.advance(2 * time.Second)
	requireEqual(t, len(env.pool.SelectForBlock(allShard, 0)), 0, "expired not selected")
	st := env.pool.Stats()
	requireEqual(t, st.Pooled, 0, "selection reclaims expired entry")
	requireEqual(t, st.Expired, uint64(1), "expiry counter")
}

func TestNonPositiveTTLUsesDefault(t *testing.T) {
	for _, ttl := range []time.Duration{0, -time.Second} {
		pool := New(Config{Clock: newFakeClock(), TTL: ttl})
		if pool.cfg.TTL != 10*time.Minute {
			t.Fatalf("TTL %s resolved to %s", ttl, pool.cfg.TTL)
		}
		pool.Close()
	}
}

func TestSystemClockExpiresIdlePoolWithoutStatsPolling(t *testing.T) {
	p := New(Config{TTL: 20 * time.Millisecond})
	t.Cleanup(p.Close)
	message := buildExtMsg(t, 0, testAddr(0x6a), bodyWithTag(1), msgOpts{})
	if _, err := p.AddExternal(len(message.raw), message.root, nil, 0); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(time.Second)
	for {
		p.mu.Lock()
		pooled := p.totalCount
		p.mu.Unlock()
		if pooled == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("idle pool retained an external past its TTL")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestExpiredDuplicateIsFreshAdmission(t *testing.T) {
	env := newPoolEnv(t, func(c *Config) { c.TTL = time.Second })
	raw := buildExtMsg(t, 0, testAddr(0x5e), bodyWithTag(1), msgOpts{})
	env.mustAdd(raw, 0)

	env.clock.advance(2 * time.Second)
	if _, err := env.pool.AddExternal(len(raw.raw), raw.root, nil, 0); err != nil {
		t.Fatal(err)
	}
	st := env.pool.Stats()
	requireEqual(t, st.Added, uint64(2), "expired duplicate admitted anew")
	requireEqual(t, st.DedupSkipped, uint64(0), "expired entry is not a duplicate")
	requireEqual(t, st.Expired, uint64(1), "old generation expired")
	requireEqual(t, st.Pooled, 1, "fresh generation pooled")
	requireEqual(t, len(env.pool.expiry), 1, "one live expiry record")
}

func TestAddReclaimsAllExpiredEntriesBeforeCaps(t *testing.T) {
	env := newPoolEnv(t, func(c *Config) {
		c.TTL = time.Second
		c.MempoolLimit = 4
	})
	for i := 0; i < 4; i++ {
		env.mustAdd(buildExtMsg(t, 0, testAddr(byte(0x70+i)), bodyWithTag(uint64(i)), msgOpts{}), 0)
	}
	env.clock.advance(2 * time.Second)
	env.mustAdd(buildExtMsg(t, 0, testAddr(0x7f), bodyWithTag(5), msgOpts{}), 0)

	st := env.pool.Stats()
	requireEqual(t, st.Expired, uint64(4), "all due entries reclaimed")
	requireEqual(t, st.Pooled, 1, "expired entries do not occupy the cap")
	requireEqual(t, len(env.pool.expiry), 1, "heap contains only the fresh entry")
}

func TestExpiryHeapTracksOnlyLiveEntries(t *testing.T) {
	env := newPoolEnv(t)
	raw := buildExtMsg(t, 0, testAddr(0x5f), bodyWithTag(1), msgOpts{})
	env.mustAdd(raw, 0)
	for priority := 1; priority <= 64; priority++ {
		if _, err := env.pool.AddExternal(len(raw.raw), raw.root, nil, priority); err != nil {
			t.Fatal(err)
		}
	}
	requireEqual(t, len(env.pool.expiry), 1, "priority bumps do not leak expiry records")

	selected := env.pool.SelectForBlock(allShard, 1)[0]
	if err := env.pool.Complete([]ExternalFeedback{{
		Ref:     selected.Reference(),
		Outcome: ExternalInvalid,
	}}); err != nil {
		t.Fatal(err)
	}
	requireEqual(t, len(env.pool.expiry), 0, "explicit removal removes expiry record")
}

func TestSelectReturnsIndependentSnapshots(t *testing.T) {
	env := newPoolEnv(t)
	raw := buildExtMsg(t, 0, testAddr(0x60), bodyWithTag(1), msgOpts{})
	wantBytes := int64(len(raw.raw))
	wantHash := raw.root.HashKey()
	if _, err := env.pool.AddExternal(len(raw.raw), raw.root, nil, 0); err != nil {
		t.Fatal(err)
	}
	// The pool retains no copy of the caller's buffer, so scribbling over it
	// must be invisible: only its length ever crossed the boundary.
	raw.raw[0] ^= 0xff

	first := env.pool.SelectForBlock(allShard, 1)[0]
	ref := first.Reference()
	firstParsed, err := first.Parsed()
	if err != nil {
		t.Fatal(err)
	}
	firstParsed.DstAddr = nil
	first.Hash = [32]byte{}

	second := env.pool.SelectForBlock(allShard, 1)[0]
	secondParsed, err := second.Parsed()
	if err != nil {
		t.Fatal(err)
	}
	if second.Hash != wantHash || second.Root() == nil || secondParsed.DstAddr == nil || second.Workchain() != 0 {
		t.Fatal("mutating one selection changed the pooled record")
	}
	if got := env.pool.Stats().PooledBytes; got != wantBytes {
		t.Fatalf("accounted bytes %d, want the received length %d", got, wantBytes)
	}
	if second.Reference() != ref {
		t.Fatal("read-only selection does not advance the generation")
	}

	if err := env.pool.Complete([]ExternalFeedback{{Ref: ref, Outcome: ExternalInvalid}}); err != nil {
		t.Fatal(err)
	}
	requireEqual(t, env.pool.Stats().Pooled, 0, "immutable reference remains usable")
}

func TestPoolClose(t *testing.T) {
	env := newPoolEnv(t)
	env.mustAdd(buildExtMsg(t, 0, testAddr(0x11), bodyWithTag(1), msgOpts{}), 0)

	env.pool.Close()
	closed := buildExtMsg(t, 0, testAddr(0x12), bodyWithTag(2), msgOpts{})
	if _, err := env.pool.AddExternal(len(closed.raw), closed.root, nil, 0); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed pool must reject adds, got %v", err)
	}
}

func TestConcurrentPoolCloseWaitsForCleanup(t *testing.T) {
	pool := &Pool{
		cleanupStop: make(chan struct{}),
		cleanupDone: make(chan struct{}),
	}
	cleanupStarted := make(chan struct{})
	releaseCleanup := make(chan struct{})
	go func() {
		<-pool.cleanupStop
		close(cleanupStarted)
		<-releaseCleanup
		close(pool.cleanupDone)
	}()

	firstDone := make(chan struct{})
	go func() {
		pool.Close()
		close(firstDone)
	}()
	<-cleanupStarted

	secondDone := make(chan struct{})
	go func() {
		pool.Close()
		close(secondDone)
	}()
	select {
	case <-secondDone:
		t.Fatal("concurrent Close returned before cleanup stopped")
	case <-time.After(20 * time.Millisecond):
	}

	close(releaseCleanup)
	select {
	case <-firstDone:
	case <-time.After(time.Second):
		t.Fatal("first Close did not return after cleanup stopped")
	}
	select {
	case <-secondDone:
	case <-time.After(time.Second):
		t.Fatal("second Close did not return after cleanup stopped")
	}
}

// TestConcurrentAdds exercises the pool under parallel ingress — distinct
// messages, duplicates and priority bumps racing across goroutines while a
// collator keeps selecting. Run with -race.
func TestConcurrentAdds(t *testing.T) {
	env := newPoolEnv(t)

	const n = 64
	msgs := make([]testMsg, n)
	for i := 0; i < n; i++ {
		msgs[i] = buildExtMsg(t, 0, testAddr(byte(i)), bodyWithTag(uint64(i)), msgOpts{})
	}

	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		for copies := 0; copies < 3; copies++ {
			wg.Add(1)
			go func(m testMsg, prio int) {
				defer wg.Done()
				if _, err := env.pool.AddExternal(len(m.raw), m.root, nil, prio); err != nil {
					t.Errorf("add: %v", err)
				}
			}(msgs[i], copies)
		}
	}
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			env.pool.SelectForBlock(allShard, 16)
		}()
	}
	wg.Wait()

	requireEqual(t, env.pool.Stats().Pooled, n, "each message pooled once")
	requireEqual(t, len(env.pool.SelectForBlock(allShard, 0)), n, "selection complete")
}
