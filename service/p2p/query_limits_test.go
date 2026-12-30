package p2p

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/xssnick/gton/service/storage"
	tonnodeapi "github.com/xssnick/tonutils-go/adnl/node"
	"github.com/xssnick/tonutils-go/adnl/overlay"
)

func testQueryLimiter(limit QueryLimit) *queryLimiter {
	limiter := &queryLimiter{}
	limiter.configure(limit)
	return limiter
}

func countAllowed(limiter *queryLimiter, now time.Time, class queryClass, cost uint64, attempts int) int {
	allowed := 0
	for range attempts {
		if limiter.allow(now, class, cost) {
			allowed++
		}
	}
	return allowed
}

// The classes and costs follow make_rate_limiter in validator/full-node.cpp and
// request_cost_for_limiter in validator/rate-limiter.h.
func TestServedQueryCostMatchesReference(t *testing.T) {
	const unit = 2 << 20
	tests := []struct {
		name  string
		req   any
		class queryClass
		cost  uint64
	}{
		{"archive slice of nothing", GetArchiveSlice{}, queryHeavy, 1},
		{"archive slice of one unit", GetArchiveSlice{MaxSize: unit}, queryHeavy, 1},
		{"archive slice over one unit", GetArchiveSlice{MaxSize: unit + 1}, queryHeavy, 2},
		{"largest archive slice", GetArchiveSlice{MaxSize: maxPeerSliceRequestSize}, queryHeavy, 8},
		{"negative archive slice", GetArchiveSlice{MaxSize: -1}, queryHeavy, 1},
		{"state slice", DownloadPersistentStateSliceV2{MaxSize: 3 * unit}, queryHeavy, 3},
		{"negative state slice", DownloadPersistentStateSliceV2{MaxSize: math.MinInt64}, queryHeavy, 1},
		{"absurd state slice", DownloadPersistentStateSliceV2{MaxSize: math.MaxInt64}, queryHeavy, 1 << 42},
		{"zero state", DownloadZeroState{}, queryHeavy, 8},

		{"block", tonnodeapi.DownloadBlock{}, queryMedium, 1},
		{"full block", tonnodeapi.DownloadBlockFull{}, queryMedium, 1},
		{"next full block", DownloadNextBlockFull{}, queryMedium, 1},
		{"next full blocks", DownloadNextBlocksFull{MaxBlocks: 10}, queryMedium, 1},
		{"block proof", DownloadBlockProof{}, queryMedium, 1},
		{"block proof link", DownloadBlockProofLink{}, queryMedium, 1},
		{"key block proof", DownloadKeyBlockProof{}, queryMedium, 1},
		{"key block proof link", DownloadKeyBlockProofLink{}, queryMedium, 1},
		{"prepare key block proof", PrepareKeyBlockProof{}, queryMedium, 1},
		{"queue proof", GetOutMsgQueueProof{}, queryMedium, 1},

		{"next description", GetNextBlockDescription{}, querySmall, 1},
		{"prepare block proof", PrepareBlockProof{}, querySmall, 1},
		{"prepare block", PrepareBlock{}, querySmall, 1},
		{"prepare zero state", PrepareZeroState{}, querySmall, 1},
		{"next key blocks", GetNextKeyBlockIDs{}, querySmall, 1},
		{"archive info", GetArchiveInfo{}, querySmall, 1},
		{"shard archive info", GetShardArchiveInfo{}, querySmall, 1},
		{"prepare state", PreparePersistentState{}, querySmall, 1},
		{"state size", GetPersistentStateSizeV2{}, querySmall, 1},

		{"capabilities", GetCapabilities{}, queryUnlimited, 0},
		{"external message", SendExtMessage{}, queryUnlimited, 0},
		{"random peers", overlay.GetRandomPeers{}, queryUnlimited, 0},
		{"random peers v2", overlay.GetRandomPeersV2{}, queryUnlimited, 0},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			class, cost := servedQueryCost(test.req)
			if class != test.class || cost != test.cost {
				t.Fatalf("class %d cost %d, want class %d cost %d", class, cost, test.class, test.cost)
			}
		})
	}
}

func TestQueryLimiterDefaults(t *testing.T) {
	now := time.Now()
	limit := DefaultQueryLimits().Public

	if got := countAllowed(testQueryLimiter(limit), now, queryHeavy, 1, 500); got != 64 {
		t.Fatalf("heavy queries allowed = %d, want 64", got)
	}
	if got := countAllowed(testQueryLimiter(limit), now, queryMedium, 1, 500); got != 72 {
		t.Fatalf("medium queries allowed = %d, want 72", got)
	}
	if got := countAllowed(testQueryLimiter(limit), now, querySmall, 1, 500); got != 200 {
		t.Fatalf("small queries allowed = %d, want 200", got)
	}
	if got := countAllowed(testQueryLimiter(limit), now, queryHeavy, 8, 500); got != 8 {
		t.Fatalf("largest slices allowed = %d, want 8", got)
	}
	if got := countAllowed(testQueryLimiter(limit), now, queryUnlimited, 0, 500); got != 500 {
		t.Fatalf("unlisted queries allowed = %d, want all", got)
	}
}

func TestQueryLimiterGlobalCoversHeavyAndMediumOnly(t *testing.T) {
	now := time.Now()
	limiter := testQueryLimiter(DefaultQueryLimits().Public)

	if got := countAllowed(limiter, now, queryHeavy, 1, 100); got != 64 {
		t.Fatalf("heavy queries allowed = %d, want 64", got)
	}
	if got := countAllowed(limiter, now, queryMedium, 1, 100); got != 32 {
		t.Fatalf("medium queries allowed after heavy ones = %d, want 32", got)
	}
	if got := countAllowed(limiter, now, querySmall, 1, 300); got != 200 {
		t.Fatalf("small queries allowed = %d, want 200", got)
	}
}

func TestQueryLimiterRefusalSpendsNothing(t *testing.T) {
	now := time.Now()
	limiter := testQueryLimiter(QueryLimit{Window: time.Second, Global: 10, Heavy: 4, Medium: 10, Small: 1})

	if limiter.allow(now, queryHeavy, 5) {
		t.Fatal("a query above the heavy limit was allowed")
	}
	if limiter.allow(now, queryHeavy, math.MaxUint64) {
		t.Fatal("a query of the largest cost was allowed")
	}
	if got := countAllowed(limiter, now, queryMedium, 1, 100); got != 10 {
		t.Fatalf("medium queries allowed = %d, want the whole global limit", got)
	}
	if limiter.allow(now, queryHeavy, 1) {
		t.Fatal("a heavy query was allowed over the global limit")
	}
}

func TestQueryLimiterWindowSlides(t *testing.T) {
	start := time.Now()
	limiter := testQueryLimiter(QueryLimit{Window: time.Second, Global: 3, Heavy: 3, Medium: 3, Small: 3})

	for _, step := range []struct {
		after time.Duration
		cost  uint64
		want  bool
	}{
		{0, 2, true},
		{600 * time.Millisecond, 1, true},
		{600 * time.Millisecond, 1, false},
		// An entry leaves only once it is older than the window.
		{time.Second, 1, false},
		{time.Second + 1, 3, false},
		{time.Second + 1, 2, true},
		{1600*time.Millisecond + 1, 2, false},
		{1600*time.Millisecond + 1, 1, true},
		{time.Minute, 3, true},
	} {
		if got := limiter.allow(start.Add(step.after), queryHeavy, step.cost); got != step.want {
			t.Fatalf("cost %d after %v: allowed = %v, want %v", step.cost, step.after, got, step.want)
		}
	}
}

func TestQueryLimiterZeroSettings(t *testing.T) {
	now := time.Now()

	off := testQueryLimiter(QueryLimit{})
	if got := countAllowed(off, now, queryHeavy, 8, 1000); got != 1000 {
		t.Fatalf("queries allowed without a window = %d, want all", got)
	}

	closed := testQueryLimiter(QueryLimit{Window: time.Second, Global: 96, Medium: 72, Small: 200})
	if closed.allow(now, queryHeavy, 1) {
		t.Fatal("a heavy query was allowed with a zero heavy limit")
	}
	if !closed.allow(now, queryMedium, 1) || !closed.allow(now, querySmall, 1) {
		t.Fatal("a zero heavy limit refused other queries")
	}
}

func TestQueryLimiterForgetsExpiredEntries(t *testing.T) {
	now := time.Now()
	limiter := testQueryLimiter(DefaultQueryLimits().Public)

	for range 10_000 {
		now = now.Add(20 * time.Millisecond)
		if !limiter.allow(now, queryMedium, 1) {
			t.Fatal("a query within the limits was refused")
		}
	}
	if got := len(limiter.medium.entries); got != 51 {
		t.Fatalf("window keeps %d entries, want 51", got)
	}
	if limiter.medium.used != 51 || limiter.global.used != 51 {
		t.Fatalf("used medium %d global %d, want 51", limiter.medium.used, limiter.global.used)
	}
}

func testLimitedNode() *Node {
	node := &Node{
		peerStorage:    newTestPeerStore(),
		liveBlockCache: storage.NewLiveBlockCache(storage.DefaultLiveBlockCacheMaxBlocks, storage.DefaultLiveBlockCacheMaxBytes),
	}
	limit := QueryLimit{Window: time.Hour, Global: 2, Heavy: 1, Medium: 1, Small: 1}
	node.queryLimiters.configure(QueryLimits{Public: limit, Protected: limit, Custom: limit})
	return node
}

func TestServedQueriesShareBudgetByOverlaySort(t *testing.T) {
	node := testLimitedNode()
	dedicated := &Node{primaryNetwork: node}
	query := PrepareBlock{Block: testStoredBlockID(1)}

	sorts := []struct {
		name          string
		first, second *overlaySubscription
	}{
		{
			name:   "public",
			first:  &overlaySubscription{node: node, spec: overlaySpec{Kind: overlayKindPublicShard, Name: "a"}},
			second: &overlaySubscription{node: node, spec: overlaySpec{Kind: overlayKindPublicShard, Name: "b"}},
		},
		{
			name:   "protected",
			first:  &overlaySubscription{node: node, spec: overlaySpec{Kind: overlayKindFastSync}},
			second: &overlaySubscription{node: dedicated, spec: overlaySpec{Kind: overlayKindFastSync}},
		},
		{
			name:   "custom",
			first:  &overlaySubscription{node: node, spec: overlaySpec{Kind: overlayKindCustomFixed, AcceptQueries: true, Name: "a"}},
			second: &overlaySubscription{node: node, spec: overlaySpec{Kind: overlayKindCustomFixed, AcceptQueries: true, Name: "b"}},
		},
	}

	for _, sort := range sorts {
		if _, err := sort.first.dispatchPeerQueryFrom(t.Context(), testPeerID("first"), "", query); err != nil {
			t.Fatalf("%s: first query failed: %v", sort.name, err)
		}
		if _, err := sort.second.dispatchPeerQueryFrom(t.Context(), testPeerID("second"), "", query); !errors.Is(err, errQueryRateLimited) {
			t.Fatalf("%s: second query returned %v, want the rate limit", sort.name, err)
		}
	}
}

func TestRateLimitedQueryDoesNotReachStorage(t *testing.T) {
	node := testLimitedNode()
	store := &sliceCallCountingPeerStore{PeerStorage: newTestPeerStore()}
	node.peerStorage = store
	sub := &overlaySubscription{node: node}

	// The size is checked after the budget, as in the reference, so a query for
	// more than the whole budget is refused without spending it.
	if _, err := sub.dispatchPeerQuery(t.Context(), GetArchiveSlice{MaxSize: math.MaxInt32}); !errors.Is(err, errQueryRateLimited) {
		t.Fatalf("oversized slice returned %v, want the rate limit", err)
	}
	if _, err := sub.dispatchPeerQuery(t.Context(), GetArchiveSlice{MaxSize: 1}); err != nil {
		t.Fatalf("slice within the budget failed: %v", err)
	}
	if _, err := sub.dispatchPeerQuery(t.Context(), GetArchiveSlice{MaxSize: 1}); !errors.Is(err, errQueryRateLimited) {
		t.Fatalf("slice over the budget returned %v, want the rate limit", err)
	}
	if store.archiveSliceCalls != 1 {
		t.Fatalf("storage served %d slices, want 1", store.archiveSliceCalls)
	}
}

func TestExhaustedBudgetKeepsControlQueries(t *testing.T) {
	node := testLimitedNode()
	node.queryLimiters.configure(QueryLimits{Public: QueryLimit{Window: time.Hour}})
	sub := &overlaySubscription{node: node}

	if _, err := sub.dispatchPeerQuery(t.Context(), PrepareBlock{}); !errors.Is(err, errQueryRateLimited) {
		t.Fatalf("query with an empty budget returned %v, want the rate limit", err)
	}
	for _, query := range []any{overlay.Ping{}, GetCapabilities{}} {
		if _, err := sub.dispatchPeerQuery(t.Context(), query); err != nil {
			t.Fatalf("%T failed: %v", query, err)
		}
	}
}

func TestRefusedCustomOverlayQuerySpendsNothing(t *testing.T) {
	node := testLimitedNode()
	closed := &overlaySubscription{node: node, spec: overlaySpec{Kind: overlayKindCustomFixed}}
	open := &overlaySubscription{node: node, spec: overlaySpec{Kind: overlayKindCustomFixed, AcceptQueries: true}}
	query := PrepareBlock{Block: testStoredBlockID(1)}

	if _, err := closed.dispatchPeerQuery(t.Context(), query); err == nil || errors.Is(err, errQueryRateLimited) {
		t.Fatalf("overlay that accepts no queries returned %v", err)
	}
	if _, err := open.dispatchPeerQuery(t.Context(), query); err != nil {
		t.Fatalf("query to the accepting overlay failed: %v", err)
	}
}
