package service

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/xssnick/gton/service/p2p"
	"github.com/xssnick/gton/service/storage"

	"github.com/xssnick/tonutils-go/ton"
)

func (s *SyncCoordinator) downloadShardStateBlocks(ctx context.Context, start ton.BlockIDExt, target ton.BlockIDExt) <-chan shardStateDownload {
	downloads := make(chan shardStateDownload, shardStateDownloadBuffer)

	go func() {
		defer close(downloads)

		// A configured immediate hardfork pins the exact successor. Neither a
		// local height index nor a peer's next-block answer may substitute a
		// different branch. The regular prepare/apply stages still check the
		// proof, previous block and state update before committing it.
		immediateTarget := target.SeqNo > start.SeqNo && target.SeqNo-start.SeqNo == 1
		if immediateTarget && s.node.IsHardfork(target) {
			s.log.Info().
				Str("current", storage.FormatBlockRef(start)).
				Str("hardfork", storage.FormatBlockRef(target)).
				Msg("downloading configured hardfork after current masterchain block")
			s.downloadKnownChainBlocks(ctx, downloads, []shardStateDownloadJob{{prev: start, block: target}}, SyncBlockSourcePeerCatchUp)
			return
		}

		prev := start
		skipDescriptions := false

		for !prev.Equals(&target) {
			if prev.SeqNo >= target.SeqNo {
				s.sendShardStateDownload(ctx, downloads, shardStateDownload{
					err: fmt.Errorf("%w: downloaded chain block %s does not match target %s", errShardCatchUpNeedsSnapshot, storage.FormatBlockRef(prev), storage.FormatBlockRef(target)),
				})
				return
			}

			cached, err := s.takeCachedMasterchainBlockForApply(ctx, prev, target)
			if err == nil {
				if !s.sendShardStateDownload(ctx, downloads, shardStateDownload{prev: prev, block: cached.block, source: cached.source, prepareElapsed: cached.prepareElapsed}) {
					return
				}
				prev = cached.block.ID
				continue
			}
			if !errors.Is(err, storage.ErrNotFound) {
				s.sendShardStateDownload(ctx, downloads, shardStateDownload{err: err})
				return
			}

			indexed, err := s.lookupIndexedChainBlocks(ctx, prev, target, shardStateDownloadBuffer)
			if err != nil {
				s.sendShardStateDownload(ctx, downloads, shardStateDownload{err: err, source: SyncBlockSourceIndexed})
				return
			}
			if len(indexed) > 0 {
				prev, err = s.downloadKnownChainBlocks(ctx, downloads, indexed, SyncBlockSourceIndexed)
				if err != nil {
					return
				}
				continue
			}

			if !skipDescriptions {
				described, err := s.lookupNextChainBlockDescriptions(ctx, prev, target, nextBlockDescriptionLookahead)
				if err != nil {
					s.sendShardStateDownload(ctx, downloads, shardStateDownload{err: err, source: SyncBlockSourceNextDescription})
					return
				}
				if len(described) > 0 {
					prev, err = s.downloadKnownChainBlocks(ctx, downloads, described, SyncBlockSourceNextDescription)
					if ctx.Err() != nil {
						return
					}
					if err != nil {
						// A description proves nothing, so its failure says
						// nothing about the chain. The next step asks for the
						// block after prev itself, whose answer carries a proof,
						// and reports a local failure if there is one.
						s.log.Debug().
							Err(err).
							Str("current", storage.FormatBlockRef(prev)).
							Str("target", storage.FormatBlockRef(target)).
							Msg("dropped described chain blocks")
						skipDescriptions = true
					}
					continue
				}
			}
			skipDescriptions = false

			// Taken before the attempt so a block published while it runs is
			// not waited out by the retry below.
			stateWake := s.currentStateWakeChan()
			downloadStarted := time.Now()
			downloaded, err := s.downloadNextChainBlock(ctx, prev)
			downloadElapsed := time.Since(downloadStarted)
			if err != nil {
				if errors.Is(err, context.Canceled) {
					return
				}
				if isExpectedRetryError(err) {
					s.log.Debug().
						Err(err).
						Str("current", storage.FormatBlockRef(prev)).
						Str("target", storage.FormatBlockRef(target)).
						Dur("retry_in", shardStateCatchUpRetryDelay).
						Msg("retry chain block download")
					if err = s.waitShardStateCatchUpRetry(ctx, stateWake, shardStateCatchUpRetryDelay); err != nil {
						return
					}
					continue
				}

				s.sendShardStateDownload(ctx, downloads, shardStateDownload{
					err:             err,
					source:          SyncBlockSourceNextBlock,
					downloadElapsed: downloadElapsed,
				})
				return
			}
			if downloaded.ID.Workchain != target.Workchain || downloaded.ID.Shard != target.Shard || downloaded.ID.SeqNo > target.SeqNo || downloaded.ID.SeqNo <= prev.SeqNo {
				s.sendShardStateDownload(ctx, downloads, shardStateDownload{
					err:             fmt.Errorf("%w: next chain block after %s returned %s for target %s", errShardCatchUpNeedsSnapshot, storage.FormatBlockRef(prev), downloaded.BlockRef(), storage.FormatBlockRef(target)),
					source:          syncBlockSourceForKind(SyncBlockSourceNextBlock, downloaded.Kind),
					downloadElapsed: downloadElapsed,
				})
				return
			}

			prepareStarted := time.Now()
			prepared, err := s.prepareDownloadedMasterchainBlock(prev, downloaded)
			if err != nil {
				err = s.rejectDownloadedBlock(downloaded.ID, syncBlockOriginForKind(downloaded.Kind), downloaded.SourcePeerID, err)
				s.sendShardStateDownload(ctx, downloads, shardStateDownload{
					err:             err,
					source:          syncBlockSourceForKind(SyncBlockSourceNextBlock, downloaded.Kind),
					downloadElapsed: downloadElapsed,
					prepareElapsed:  time.Since(prepareStarted),
				})
				return
			}
			prepared.PrepareElapsed = time.Since(prepareStarted)

			item := shardStateDownload{
				prev:            prev,
				block:           prepared,
				source:          syncBlockSourceForKind(SyncBlockSourceNextBlock, downloaded.Kind),
				downloadElapsed: downloadElapsed,
				prepareElapsed:  prepared.PrepareElapsed,
			}
			if !s.sendShardStateDownload(ctx, downloads, item) {
				return
			}

			prev = prepared.ID
		}
	}()

	return downloads
}

func (s *SyncCoordinator) prepareDownloadedMasterchainBlock(prev ton.BlockIDExt, downloaded p2p.DownloadedBlock) (PreparedBlock, error) {
	verified, err := s.verifyDownloadedBlock(downloaded)
	if err != nil {
		return PreparedBlock{}, err
	}
	prepared, err := prepareVerifiedMasterchainBlockForNextSync(prev, verified)
	if err != nil {
		return PreparedBlock{}, err
	}

	// Downloads are prepared off the serial apply goroutine: pay for the
	// signature batch here so apply keeps only the hash checks.
	s.preverifyMasterchainConsensusSignatures(prepared.consensus)
	return prepared, nil
}

func (s *SyncCoordinator) lookupIndexedChainBlocks(ctx context.Context, prev ton.BlockIDExt, target ton.BlockIDExt, limit int) ([]shardStateDownloadJob, error) {
	jobs := make([]shardStateDownloadJob, 0, limit)
	for seqno := prev.SeqNo + 1; seqno <= target.SeqNo && len(jobs) < limit; seqno++ {
		ref := storage.BlockSeqRef{Workchain: prev.Workchain, Shard: prev.Shard, SeqNo: seqno}
		block, err := s.storage.LookupBlockBySeqNo(ctx, ref)
		if errors.Is(err, storage.ErrNotFound) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("lookup indexed block wc=%d shard=%016x seqno=%d: %w", ref.Workchain, uint64(ref.Shard), seqno, err)
		}
		if block.Workchain != target.Workchain || block.Shard != target.Shard || block.SeqNo != seqno {
			return nil, fmt.Errorf("%w: indexed block for wc=%d shard=%016x seqno=%d returned %s", errShardCatchUpNeedsSnapshot, ref.Workchain, uint64(ref.Shard), seqno, storage.FormatBlockRef(block))
		}

		jobs = append(jobs, shardStateDownloadJob{prev: prev, block: block})
		if block.Equals(&target) {
			break
		}
		prev = block
	}
	return jobs, nil
}

func (s *SyncCoordinator) lookupNextChainBlockDescriptions(ctx context.Context, prev ton.BlockIDExt, target ton.BlockIDExt, limit int) ([]shardStateDownloadJob, error) {
	if limit <= 0 {
		return nil, nil
	}

	jobs := make([]shardStateDownloadJob, 0, limit)
	for len(jobs) < limit && prev.SeqNo < target.SeqNo {
		described, err := s.node.NextBlockDescription(ctx, prev)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return nil, err
			}
			if len(jobs) > 0 && isExpectedRetryError(err) {
				s.log.Debug().
					Err(err).
					Str("current", storage.FormatBlockRef(prev)).
					Str("target", storage.FormatBlockRef(target)).
					Int("blocks", len(jobs)).
					Msg("stopped next block description lookahead")
				return jobs, nil
			}
			if isExpectedRetryError(err) {
				return nil, nil
			}
			return nil, fmt.Errorf("lookup next block description after %s: %w", storage.FormatBlockRef(prev), err)
		}

		block := described.ID
		if block.Workchain != target.Workchain || block.Shard != target.Shard || block.SeqNo != prev.SeqNo+1 || block.SeqNo == target.SeqNo && !block.Equals(&target) {
			// One wrong answer must not end the run: keep what was described
			// before it and let the caller go on from there.
			err = fmt.Errorf("next block description after %s returned %s for target %s", storage.FormatBlockRef(prev), storage.FormatBlockRef(block), storage.FormatBlockRef(target))
			s.log.Debug().Err(err).Msg("rejected next block description")
			s.node.RejectBlockPeer(prev, described.SourcePeerID, err)
			return jobs, nil
		}

		jobs = append(jobs, shardStateDownloadJob{prev: prev, block: block, describedBy: described.SourcePeerID})
		prev = block
	}
	return jobs, nil
}

// downloadKnownChainBlocks downloads a chain of blocks in parallel and forwards
// them in order. It returns the last forwarded block, or the block before the
// chain when none was. A failure is forwarded as well, except for described
// blocks: they are only hints, and the caller continues without them.
func (s *SyncCoordinator) downloadKnownChainBlocks(ctx context.Context, downloads chan<- shardStateDownload, chain []shardStateDownloadJob, source SyncBlockSource) (ton.BlockIDExt, error) {
	last := chain[0].prev
	workers := min(shardStateDownloadWorkers, len(chain))

	s.log.Debug().
		Str("from", storage.FormatBlockRef(last)).
		Str("to", storage.FormatBlockRef(chain[len(chain)-1].block)).
		Int("blocks", len(chain)).
		Int("workers", workers).
		Str("source", string(source)).
		Msg("downloading chain blocks in parallel")

	jobs := make(chan shardStateDownloadJob)
	results := make(chan shardStateDownload, len(chain))
	downloadCtx, cancelDownload := context.WithCancel(ctx)
	defer cancelDownload()

	var wg sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range jobs {
				downloadStarted := time.Now()
				var downloaded p2p.DownloadedBlock
				var err error
				if source == SyncBlockSourceNextDescription {
					downloaded, err = s.downloadDescribedChainBlock(downloadCtx, job)
				} else {
					downloaded, err = s.downloadExactChainBlockWithRetry(downloadCtx, job.block)
				}
				downloadElapsed := time.Since(downloadStarted)
				var prepared PreparedBlock
				var prepareElapsed time.Duration
				if err == nil {
					prepareStarted := time.Now()
					prepared, err = s.prepareDownloadedMasterchainBlock(job.prev, downloaded)
					prepareElapsed = time.Since(prepareStarted)
					if err != nil {
						err = s.rejectKnownChainBlock(job, downloaded, err)
					}
				}
				if err == nil {
					prepared.PrepareElapsed = prepareElapsed
				}
				item := shardStateDownload{
					prev:            job.prev,
					block:           prepared,
					err:             err,
					downloadElapsed: downloadElapsed,
					prepareElapsed:  prepareElapsed,
				}
				if err == nil {
					item.source = syncBlockSourceForKind(source, downloaded.Kind)
				} else {
					item.source = source
				}
				select {
				case results <- item:
				case <-downloadCtx.Done():
					return
				}
			}
		}()
	}

	go func() {
		defer close(jobs)
		for _, job := range chain {
			select {
			case jobs <- job:
			case <-downloadCtx.Done():
				return
			}
		}
	}()

	pending := make(map[uint32]shardStateDownload, len(chain))
	nextSeqno := chain[0].block.SeqNo
	received := 0
	for received < len(chain) {
		select {
		case <-ctx.Done():
			cancelDownload()
			wg.Wait()
			return last, ctx.Err()
		case item := <-results:
			received++
			if item.err != nil {
				cancelDownload()
				wg.Wait()
				if source != SyncBlockSourceNextDescription {
					s.sendShardStateDownload(ctx, downloads, item)
				}
				return last, item.err
			}

			pending[item.block.ID.SeqNo] = item
			for {
				item, ok := pending[nextSeqno]
				if !ok {
					break
				}
				delete(pending, nextSeqno)
				if !s.sendShardStateDownload(ctx, downloads, item) {
					cancelDownload()
					wg.Wait()
					return last, ctx.Err()
				}
				last = item.block.ID
				nextSeqno++
			}
		}
	}

	wg.Wait()
	return last, nil
}

func (s *SyncCoordinator) downloadExactChainBlockWithRetry(ctx context.Context, block ton.BlockIDExt) (p2p.DownloadedBlock, error) {
	state := exactBlockDownloadProbeState{
		started: time.Now(),
	}
	for {
		// Taken before the attempt so a block published while it runs is not
		// waited out by the retry below.
		stateWake := s.currentStateWakeChan()
		attemptStarted := time.Now()
		downloaded, source, err := s.downloadExactChainBlockProbe(ctx, block, state)
		attemptElapsed := time.Since(attemptStarted)
		if err == nil {
			s.observeSyncBlock(SyncBlockObservation{
				Pipeline:         "exact_block_download",
				Chain:            syncChainLabel(block),
				Shard:            syncShardLabel(block),
				Source:           source,
				Origin:           syncBlockOriginForSource(source),
				Result:           "success",
				CatchUp:          true,
				DownloadDuration: attemptElapsed,
			})
			return downloaded, nil
		}
		s.observeSyncBlock(SyncBlockObservation{
			Pipeline:         "exact_block_download",
			Chain:            syncChainLabel(block),
			Shard:            syncShardLabel(block),
			Source:           SyncBlockSourcePeerProbe,
			Origin:           SyncBlockOriginDownload,
			Result:           syncBlockResultForError(err),
			CatchUp:          true,
			DownloadDuration: attemptElapsed,
		})
		if errors.Is(err, context.Canceled) {
			return p2p.DownloadedBlock{}, err
		}
		if !isExpectedRetryError(err) {
			return p2p.DownloadedBlock{}, err
		}
		state.consecutiveMisses++
		decision := s.exactBlockDownloadProbeDecision(state)

		s.log.Debug().
			Err(err).
			Str("block", storage.FormatBlockRef(block)).
			Int("consecutive_misses", state.consecutiveMisses).
			Int("next_probe_peers", decision.peerLimit).
			Int("next_staged_probe_peers", decision.stagedPeerLimit).
			Dur("waited", time.Since(state.started)).
			Dur("retry_in", shardStateCatchUpRetryDelay).
			Msg("retry indexed block download")
		if err = s.waitShardStateCatchUpRetry(ctx, stateWake, shardStateCatchUpRetryDelay); err != nil {
			return p2p.DownloadedBlock{}, err
		}
	}
}

// waitShardStateCatchUpRetry parks before the next download attempt. The caller
// passes the wake it took before the attempt that missed, so state published
// while that attempt ran is not waited out here.
func (s *SyncCoordinator) waitShardStateCatchUpRetry(ctx context.Context, wake <-chan struct{}, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-wake:
		return nil
	case <-timer.C:
		return nil
	}
}

func (s *SyncCoordinator) sendShardStateDownload(ctx context.Context, downloads chan<- shardStateDownload, item shardStateDownload) bool {
	select {
	case downloads <- item:
		return true
	case <-ctx.Done():
		return false
	}
}
