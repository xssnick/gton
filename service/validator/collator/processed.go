package collator

import (
	"math"

	"github.com/xssnick/tonutils-go/tlb"
)

const (
	processedInfoKeyBits = 96
)

// ShardEndLTSource resolves the end lt the masterchain block mcSeqno registers
// for the shard holding (workchain, prefix). Zero is a real answer: the shard
// was absent from that registry or was still at its zerostate, so nothing it
// queued was processed by a record naming that block. An error means the block
// itself was not available to the caller.
type ShardEndLTSource func(mcSeqno uint32, workchain int32, prefix uint64) (uint64, error)

// shardEndLTResolver adapts the request's registered-end-lt lookup to the tlb
// coverage callback, which has no way to report failure. A masterchain block
// that was never loaded has no safe answer in either direction: treating the
// message as undelivered leaves queue cleanup incomplete, while treating it as
// delivered re-imports a message a previous block already processed, which
// validation rejects. The lookup error is latched here and returned instead.
//
// The latch is per collation and its calls are sequential, like the rest of the
// replay.
type shardEndLTResolver struct {
	resolve ShardEndLTSource
	err     error
}

func newShardEndLTResolver(resolve ShardEndLTSource) *shardEndLTResolver {
	return &shardEndLTResolver{resolve: resolve}
}

func (r *shardEndLTResolver) lookup(mcSeqno uint32, workchain int32, prefix uint64) uint64 {
	endLT, err := r.resolve(mcSeqno, workchain, prefix)
	if err != nil && r.err == nil {
		r.err = err
	}

	return endLT
}

// alreadyProcessed reports whether a processed frontier covers one queued
// message, failing closed when the masterchain block a record names could not be
// consulted.
func (r *shardEndLTResolver) alreadyProcessed(
	records []tlb.ProcessedUptoRecord,
	workchain int32,
	shard uint64,
	descr *tlb.ProcessedMsgDescr,
) (bool, error) {
	if r.resolve == nil {
		return tlb.AlreadyProcessed(records, workchain, shard, descr, nil)
	}

	r.err = nil
	processed, err := tlb.AlreadyProcessed(records, workchain, shard, descr, r.lookup)
	if err != nil {
		return false, err
	}
	if r.err != nil {
		return false, r.err
	}

	return processed, nil
}

// minRecordedMCSeqno is the oldest masterchain seqno any processed-upto record
// refers to. An empty collection contributes no bound, so it yields the maximum.
func minRecordedMCSeqno(records []tlb.ProcessedUptoRecord) uint32 {
	minimum := uint32(math.MaxUint32)
	for i := range records {
		minimum = min(minimum, records[i].MCSeqno)
	}

	return minimum
}
