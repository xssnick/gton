package service

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xssnick/gton/service/p2p"
	"github.com/xssnick/gton/service/storage"

	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/ton"
)

const (
	shardDescriptionHintTTL   = 3 * time.Minute
	shardDescriptionHintLimit = 4096
)

// shardDescriptionHintSeq numbers hints in the order they enter a table
// (taken under that table's shardDescriptionMu), so a table's newest hint
// always carries its highest sequence number; see
// shardDescriptionHintGeneration.
var shardDescriptionHintSeq atomic.Uint64

type shardDescriptionHint struct {
	Description p2p.ShardBlockDescription
	Overlay     string
	Kind        string
	ReceivedAt  time.Time
	// seq is the hint's position in the remember order; re-remembering a
	// block hands its hint a fresh one.
	seq uint64
}

// shardDescriptionHintGeneration summarises which hints a table holds without
// enumerating them. Every insertion or replacement raises maxSeq above every
// sequence number the table has held so far, and any removal not accompanied
// by one lowers count, so two generations compare equal exactly when the
// table holds the same hints.
type shardDescriptionHintGeneration struct {
	count  int
	maxSeq uint64
}

type shardFinalityGroup struct {
	shard    storage.ShardKey
	catchain uint32
}

type generatedShardTop struct {
	seqno   uint32
	expires time.Time
}

func (s *SyncCoordinator) runShardDescriptionProcessor(parent context.Context) {
	// A slow predecessor download must not serialize descriptions from other shards.
	const workers = 8
	ctx, cancel := context.WithCancel(parent)
	inflight := make(map[storage.BlockRootHash]bool)
	var waiting []*shardFinality
	latest := make(map[shardFinalityGroup]generatedShardTop)
	completed := make(chan *shardFinality, workers)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	install := func(ev p2p.BroadcastEvent) {
		delete(inflight, storage.BlockKey(ev.Block))
		if ev.ShardDescription == nil {
			return
		}
		group := shardFinalityGroup{storage.ShardKeyFromBlock(ev.Block), ev.ShardDescription.CatchainSeqno}
		if ev.Block.SeqNo <= latest[group].seqno || !s.rememberShardDescriptionHint(ev) {
			return
		}
		latest[group] = generatedShardTop{ev.Block.SeqNo, time.Now().Add(shardDescriptionHintTTL)}
		s.observeShardTopBlockDescription(ctx, ev)
	}
	start := func() {
		kept := waiting[:0]
		for _, finality := range waiting {
			if !finality.ready || len(inflight) == workers {
				kept = append(kept, finality)
				continue
			}

			inflight[storage.BlockKey(finality.event.Block)] = true
			wg.Add(1)
			go func() {
				defer wg.Done()
				s.processShardFinality(ctx, finality)
				select {
				case completed <- finality:
				case <-ctx.Done():
				}
			}()
		}
		clear(waiting[len(kept):])
		waiting = kept
	}
	for {
		start()

		select {
		case <-ctx.Done():
			return
		case <-s.broadcastValidatorCache.shardTopViewAdvanced:
			// A missing body does not depend on the view, its download keeps the
			// pace of the ticker.
			for _, finality := range waiting {
				finality.ready = finality.ready || finality.event.Downloaded != nil
			}
		case now := <-ticker.C:
			waiting = slices.DeleteFunc(waiting, func(finality *shardFinality) bool {
				return now.After(finality.expires)
			})
			for _, finality := range waiting {
				finality.ready = true
			}
			for group, top := range latest {
				if now.After(top.expires) {
					delete(latest, group)
				}
			}
		case finality := <-completed:
			if errors.Is(finality.err, p2p.ErrBroadcastSignatureRetryable) {
				// The worker is released: a finality that waits for the masterchain
				// view or for a body must not hold back the others.
				delete(inflight, storage.BlockKey(finality.event.Block))
				finality.ready = false
				waiting = waitShardFinality(waiting, finality)
				continue
			}
			install(finality.event)
		case ev, ok := <-s.blockSync.ShardDescriptions():
			if !ok {
				return
			}
			if s.syncUntilFrozen() {
				continue
			}
			if ev.ShardFinalSignatures == nil {
				if s.rememberShardDescriptionHint(ev) {
					s.observeShardTopBlockDescription(ctx, ev)
				}
				continue
			}
			if s.shardTopObserver == nil && (s.liveState == nil || !s.liveState.NonfinalBlockCacheEnabled()) {
				continue
			}
			finality := s.newShardFinality(ev)
			if inflight[storage.BlockKey(ev.Block)] || ev.Block.SeqNo <= latest[finality.group].seqno ||
				slices.ContainsFunc(waiting, func(other *shardFinality) bool { return other.event.Block.Equals(&ev.Block) }) {
				continue
			}
			waiting = waitShardFinality(waiting, finality)
		}
	}
}

func (s *SyncCoordinator) rememberShardDescriptionHint(ev p2p.BroadcastEvent) bool {
	if s.syncUntilFrozen() {
		return false
	}
	if ev.ShardDescription == nil || ev.ShardDescriptionRoot == nil || ev.Block.Workchain == -1 ||
		!ev.ShardDescription.Block.Equals(&ev.Block) {
		return false
	}

	receivedAt := ev.ReceivedAt
	if receivedAt.IsZero() {
		receivedAt = time.Now()
	}

	description, err := cloneShardBlockDescription(ev.ShardDescription)
	if err != nil {
		s.log.Warn().
			Err(err).
			Str("block", storage.FormatBlockRef(ev.Block)).
			Msg("failed to retain verified shard top block description")
		return false
	}
	hint := shardDescriptionHint{
		Description: description,
		Overlay:     ev.Overlay,
		Kind:        ev.Kind,
		ReceivedAt:  receivedAt,
	}

	s.storeShardDescriptionHint(hint)

	s.log.Debug().
		Str("block", storage.FormatBlockRef(ev.Block)).
		Str("overlay", ev.Overlay).
		Uint32("catchain_seqno", ev.ShardDescription.CatchainSeqno).
		Int("chain_links", len(ev.ShardDescription.Chain)).
		Msg("remembered shard block description broadcast")

	s.rememberShardDescriptionProofs(hint)
	s.signalShardDescriptionWake()
	s.wakeCurrentStateSync()
	return true
}

// storeShardDescriptionHint files hint under its block, replacing an earlier
// description of the same block, and prunes the table.
func (s *SyncCoordinator) storeShardDescriptionHint(hint shardDescriptionHint) {
	key := storage.BlockKey(hint.Description.Block)

	s.shardDescriptionMu.Lock()
	// Numbered under the lock: the sequence must rise with the table's own
	// insertion order for the generation to track its contents.
	hint.seq = shardDescriptionHintSeq.Add(1)
	if _, ok := s.shardDescriptionHints[key]; !ok {
		s.shardDescriptionOrder = append(s.shardDescriptionOrder, key)
	}
	s.shardDescriptionHints[key] = hint
	s.pruneShardDescriptionHintsLocked(time.Now())
	s.shardDescriptionMu.Unlock()
}

func (s *SyncCoordinator) observeShardTopBlockDescription(ctx context.Context, ev p2p.BroadcastEvent) {
	if s.shardTopObserver == nil {
		return
	}

	if err := s.shardTopObserver.ObserveShardTopBlockDescription(
		ctx,
		ev.ShardDescription,
		ev.ShardDescriptionRoot,
	); err != nil {
		s.log.Warn().
			Err(err).
			Str("block", storage.FormatBlockRef(ev.Block)).
			Msg("shard top block description observer failed")
	}
}

func (s *SyncCoordinator) rememberShardDescriptionProofs(hint shardDescriptionHint) {
	desc := hint.Description
	proofs := make([]p2p.ShardDescriptionProof, 0, len(desc.Chain))
	for _, link := range desc.Chain {
		proofs = append(proofs, p2p.ShardDescriptionProof{
			Block:    link.Block,
			Proof:    link.ProofRoot,
			ProofBOC: link.ProofBOC,
		})
	}
	s.node.RememberShardDescriptionProofs(proofs)
}

func cloneShardBlockDescription(desc *p2p.ShardBlockDescription) (p2p.ShardBlockDescription, error) {
	cloned := p2p.ShardBlockDescription{
		Block:            cloneServiceBlockID(desc.Block),
		CatchainSeqno:    desc.CatchainSeqno,
		ValidatorSetHash: desc.ValidatorSetHash,
		Chain:            make([]p2p.ShardDescriptionLink, 0, len(desc.Chain)),
	}
	for _, link := range desc.Chain {
		fees, err := cloneShardDescriptionCurrency(link.FeesCollected)
		if err != nil {
			return p2p.ShardBlockDescription{}, fmt.Errorf("clone collected fees: %w", err)
		}
		created, err := cloneShardDescriptionCurrency(link.FundsCreated)
		if err != nil {
			return p2p.ShardBlockDescription{}, fmt.Errorf("clone created funds: %w", err)
		}

		var masterchainRef *ton.BlockIDExt
		if link.MasterchainRef != nil {
			ref := cloneServiceBlockID(*link.MasterchainRef)
			masterchainRef = &ref
		}
		cloned.Chain = append(cloned.Chain, p2p.ShardDescriptionLink{
			Block:          cloneServiceBlockID(link.Block),
			PrevRefs:       cloneServiceBlockIDs(link.PrevRefs),
			MasterchainRef: masterchainRef,
			TopBlockProof:  link.TopBlockProof,
			ProofRoot:      link.ProofRoot,
			ProofBOC:       link.ProofBOC,
			GenUtime:       link.GenUtime,
			VertSeqno:      link.VertSeqno,
			StartLT:        link.StartLT,
			EndLT:          link.EndLT,
			MinRefMCSeqno:  link.MinRefMCSeqno,
			BeforeSplit:    link.BeforeSplit,
			AfterSplit:     link.AfterSplit,
			AfterMerge:     link.AfterMerge,
			WantSplit:      link.WantSplit,
			WantMerge:      link.WantMerge,
			CreatedBy:      link.CreatedBy,
			FeesCollected:  fees,
			FundsCreated:   created,
		})
	}
	return cloned, nil
}

func cloneShardDescriptionCurrency(value tlb.CurrencyCollection) (tlb.CurrencyCollection, error) {
	return value.Add(tlb.CurrencyCollection{})
}

func cloneServiceBlockIDs(blocks []ton.BlockIDExt) []ton.BlockIDExt {
	if len(blocks) == 0 {
		return nil
	}

	cloned := make([]ton.BlockIDExt, len(blocks))
	for i := range blocks {
		cloned[i] = cloneServiceBlockID(blocks[i])
	}
	return cloned
}

// shardDescriptionHintSnapshot copies the live hints into dst, reusing its
// backing array, and reports the table generation they came from. A caller
// that passes back the slice and generation of its previous snapshot gets
// both returned untouched with changed=false while the table still holds the
// same hints: that snapshot already equals the table.
func (s *SyncCoordinator) shardDescriptionHintSnapshot(now time.Time, dst []shardDescriptionHint, seen shardDescriptionHintGeneration) (hints []shardDescriptionHint, gen shardDescriptionHintGeneration, changed bool) {
	s.shardDescriptionMu.Lock()
	defer s.shardDescriptionMu.Unlock()

	gen = s.pruneShardDescriptionHintsLocked(now)
	if gen == seen {
		return dst, gen, false
	}

	// Hints are cloned privately at remember time and never mutated afterwards,
	// so the snapshot shares them instead of deep-cloning every Chain again.
	hints = slices.Grow(dst[:0], len(s.shardDescriptionOrder))
	for _, key := range s.shardDescriptionOrder {
		hint, ok := s.shardDescriptionHints[key]
		if !ok {
			continue
		}
		hints = append(hints, hint)
	}
	// Whatever an earlier snapshot left past the new length would pin hints
	// the table has since evicted.
	clear(hints[len(hints):cap(hints)])
	return hints, gen, true
}

func (s *SyncCoordinator) dropShardDescriptionHint(block ton.BlockIDExt) {
	key := storage.BlockKey(block)

	s.shardDescriptionMu.Lock()
	delete(s.shardDescriptionHints, key)
	s.shardDescriptionMu.Unlock()
}

// pruneShardDescriptionHintsLocked drops expired hints and the oldest ones
// beyond the table limit, and returns the generation of what remains.
func (s *SyncCoordinator) pruneShardDescriptionHintsLocked(now time.Time) shardDescriptionHintGeneration {
	if len(s.shardDescriptionHints) == 0 {
		s.shardDescriptionOrder = nil
		return shardDescriptionHintGeneration{}
	}

	cutoff := now.Add(-shardDescriptionHintTTL)
	write := 0
	var maxSeq uint64
	maxAt := -1
	for _, key := range s.shardDescriptionOrder {
		hint, ok := s.shardDescriptionHints[key]
		if !ok {
			continue
		}
		if hint.ReceivedAt.Before(cutoff) {
			delete(s.shardDescriptionHints, key)
			continue
		}
		if maxAt < 0 || hint.seq > maxSeq {
			maxSeq, maxAt = hint.seq, write
		}
		s.shardDescriptionOrder[write] = key
		write++
	}
	s.shardDescriptionOrder = s.shardDescriptionOrder[:write]

	if overflow := len(s.shardDescriptionOrder) - shardDescriptionHintLimit; overflow > 0 {
		for _, key := range s.shardDescriptionOrder[:overflow] {
			delete(s.shardDescriptionHints, key)
		}
		copy(s.shardDescriptionOrder, s.shardDescriptionOrder[overflow:])
		for i := len(s.shardDescriptionOrder) - overflow; i < len(s.shardDescriptionOrder); i++ {
			s.shardDescriptionOrder[i] = storage.BlockRootHash{}
		}
		s.shardDescriptionOrder = s.shardDescriptionOrder[:len(s.shardDescriptionOrder)-overflow]
		if maxAt < overflow {
			// The newest hint re-described one of the evicted blocks; the
			// survivors' newest is whichever of them remains.
			maxSeq = 0
			for _, key := range s.shardDescriptionOrder {
				maxSeq = max(maxSeq, s.shardDescriptionHints[key].seq)
			}
		}
	}
	return shardDescriptionHintGeneration{count: len(s.shardDescriptionOrder), maxSeq: maxSeq}
}

func (s *SyncCoordinator) signalShardDescriptionWake() {
	select {
	case s.shardDescriptionWake <- struct{}{}:
	default:
	}
}
