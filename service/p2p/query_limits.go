package p2p

import (
	"errors"
	"sync"
	"time"

	tonnodeapi "github.com/xssnick/tonutils-go/adnl/node"
)

const (
	// heavyQueryCostUnit is how much requested data one unit of the heavy and
	// global limits pays for.
	heavyQueryCostUnit = 2 << 20
	// maxZeroStateAnswerSize prices a zero state download, whose query does
	// not say how much it asks for.
	maxZeroStateAnswerSize = 16 << 20
)

var errQueryRateLimited = errors.New("rate limit exceeded")

// QueryLimits bounds the chain queries this node serves to its overlay peers.
// As in the reference full node, public, protected and custom overlays have a
// budget each, and all overlays of that sort and all their peers share it.
type QueryLimits struct {
	Public    QueryLimit
	Protected QueryLimit
	Custom    QueryLimit
}

// QueryLimit is the budget of one sort of overlays over a sliding window. A
// zero Window turns the budget off, a zero limit refuses every query it covers.
type QueryLimit struct {
	Window time.Duration
	// Global covers heavy and medium queries together, on top of their own
	// limits.
	Global uint64
	// Heavy is counted in units of 2 MiB of requested data: archive slices,
	// persistent state slices and zero states.
	Heavy uint64
	// Medium counts block, proof and queue proof downloads.
	Medium uint64
	// Small counts the queries answered with metadata only.
	Small uint64
}

// DefaultQueryLimits returns the limits of the reference full node.
func DefaultQueryLimits() QueryLimits {
	limit := QueryLimit{
		Window: time.Second,
		Global: 96,
		Heavy:  64,
		Medium: 72,
		Small:  200,
	}

	return QueryLimits{Public: limit, Protected: limit, Custom: limit}
}

type queryClass uint8

const (
	queryUnlimited queryClass = iota
	queryHeavy
	queryMedium
	querySmall
)

// servedQueryCost classifies a query the way the reference full node does.
// Queries it does not list, such as getCapabilities, are not limited.
func servedQueryCost(req any) (queryClass, uint64) {
	switch query := req.(type) {
	case GetArchiveSlice:
		return queryHeavy, heavyQueryCost(int64(query.MaxSize))
	case DownloadPersistentStateSliceV2:
		return queryHeavy, heavyQueryCost(query.MaxSize)
	case DownloadZeroState:
		return queryHeavy, heavyQueryCost(maxZeroStateAnswerSize)
	case tonnodeapi.DownloadBlock,
		tonnodeapi.DownloadBlockFull,
		DownloadNextBlockFull,
		DownloadNextBlocksFull,
		DownloadBlockProof,
		DownloadBlockProofLink,
		DownloadKeyBlockProof,
		DownloadKeyBlockProofLink,
		PrepareKeyBlockProof,
		GetOutMsgQueueProof:
		return queryMedium, 1
	case GetNextBlockDescription,
		PrepareBlockProof,
		PrepareBlock,
		PrepareZeroState,
		GetNextKeyBlockIDs,
		GetArchiveInfo,
		GetShardArchiveInfo,
		PreparePersistentState,
		GetPersistentStateSizeV2:
		return querySmall, 1
	default:
		return queryUnlimited, 0
	}
}

// heavyQueryCost prices a requested size. The size comes from the peer and is
// not validated yet, so it may be negative.
func heavyQueryCost(size int64) uint64 {
	if size <= heavyQueryCostUnit {
		return 1
	}

	return (uint64(size) + heavyQueryCostUnit - 1) / heavyQueryCostUnit
}

type queryLimiters struct {
	public    queryLimiter
	protected queryLimiter
	custom    queryLimiter
}

func (l *queryLimiters) configure(limits QueryLimits) {
	l.public.configure(limits.Public)
	l.protected.configure(limits.Protected)
	l.custom.configure(limits.Custom)
}

type queryLimiter struct {
	window time.Duration

	mu     sync.Mutex
	global queryWindow
	heavy  queryWindow
	medium queryWindow
	small  queryWindow
}

func (l *queryLimiter) configure(limit QueryLimit) {
	l.window = limit.Window
	l.global.limit = limit.Global
	l.heavy.limit = limit.Heavy
	l.medium.limit = limit.Medium
	l.small.limit = limit.Small
}

// allow spends cost from the budget of the class and reports whether the query
// may be served. A refused query spends nothing.
func (l *queryLimiter) allow(now time.Time, class queryClass, cost uint64) bool {
	if class == queryUnlimited || l.window == 0 {
		return true
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	expired := now.Add(-l.window)
	switch class {
	case queryHeavy:
		return l.allowDownload(now, expired, &l.heavy, cost)
	case queryMedium:
		return l.allowDownload(now, expired, &l.medium, cost)
	default:
		if !l.small.fits(expired, cost) {
			return false
		}
		l.small.add(now, cost)
		return true
	}
}

func (l *queryLimiter) allowDownload(now, expired time.Time, class *queryWindow, cost uint64) bool {
	if !l.global.fits(expired, cost) || !class.fits(expired, cost) {
		return false
	}

	l.global.add(now, cost)
	class.add(now, cost)
	return true
}

// queryWindow keeps the accepted queries of the sliding window, oldest first.
// Every one costs at least a unit, so there are never more of them than limit.
type queryWindow struct {
	limit   uint64
	used    uint64
	entries []queryWindowEntry
}

type queryWindowEntry struct {
	at   time.Time
	cost uint64
}

func (w *queryWindow) fits(expired time.Time, cost uint64) bool {
	for len(w.entries) > 0 && w.entries[0].at.Before(expired) {
		w.used -= w.entries[0].cost
		w.entries = w.entries[1:]
	}

	return cost <= w.limit-w.used
}

func (w *queryWindow) add(now time.Time, cost uint64) {
	w.entries = append(w.entries, queryWindowEntry{at: now, cost: cost})
	w.used += cost
}
