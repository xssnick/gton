package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/xssnick/gton/service/p2p"
	"github.com/xssnick/gton/service/storage"

	"github.com/xssnick/tonutils-go/ton"
)

// describedBlockDownloadBudget covers one regular and one urgent exact probe
// with the pause between them.
const describedBlockDownloadBudget = nextBlockBootstrapProbeTimeout + shardStateCatchUpRetryDelay + nextBlockBootstrapLiveProbeTimeout

type exactBlockDownloadProbeState struct {
	started           time.Time
	consecutiveMisses int
}

type exactBlockDownloadProbeDecision struct {
	peerLimit         int
	stagedPeerLimit   int
	consecutiveMisses int
	waited            time.Duration
	wideFanout        bool
	urgentFanout      bool
}

func (s *SyncCoordinator) exactBlockDownloadProbeDecision(state exactBlockDownloadProbeState) exactBlockDownloadProbeDecision {
	decision := exactBlockDownloadProbeDecision{
		peerLimit:         exactBlockDownloadProbePeers,
		stagedPeerLimit:   exactBlockDownloadProbePeers,
		consecutiveMisses: state.consecutiveMisses,
	}
	if !state.started.IsZero() {
		decision.waited = time.Since(state.started)
	}

	if decision.shouldUseWideFanout() {
		decision.peerLimit = nextBlockBootstrapWidePeers
		decision.stagedPeerLimit = nextBlockBootstrapWidePeers
		decision.wideFanout = true
		return decision
	}
	if decision.shouldUseUrgentFanout() {
		decision.peerLimit = nextBlockBootstrapUrgentPeers
		decision.stagedPeerLimit = nextBlockBootstrapWidePeers
		decision.urgentFanout = true
	}
	return decision
}

func (d exactBlockDownloadProbeDecision) shouldUseUrgentFanout() bool {
	if d.consecutiveMisses >= nextBlockBootstrapUrgentMisses {
		return true
	}
	return d.waited >= time.Duration(nextBlockBootstrapUrgentLagSeconds)*time.Second
}

func (d exactBlockDownloadProbeDecision) shouldUseWideFanout() bool {
	if d.consecutiveMisses >= nextBlockBootstrapWideMisses {
		return true
	}
	return d.waited >= time.Duration(nextBlockBootstrapWideLagSeconds)*time.Second
}

func (d exactBlockDownloadProbeDecision) probeTimeout() time.Duration {
	if !d.urgentFanout && !d.wideFanout {
		return nextBlockBootstrapProbeTimeout
	}
	return nextBlockBootstrapLiveProbeTimeout
}

// downloadDescribedChainBlock downloads a block known only from a peer's
// description. Nothing proves that such a block exists, so unlike a trusted id
// it is tried for a bounded time.
func (s *SyncCoordinator) downloadDescribedChainBlock(ctx context.Context, job shardStateDownloadJob) (p2p.DownloadedBlock, error) {
	budgetCtx, cancel := context.WithTimeout(ctx, describedBlockDownloadBudget)
	defer cancel()

	downloaded, err := s.downloadExactChainBlockWithRetry(budgetCtx, job.block)
	if err == nil {
		return downloaded, nil
	}
	if ctx.Err() != nil {
		return p2p.DownloadedBlock{}, ctx.Err()
	}

	err = fmt.Errorf("%w: %w", errDescribedBlockUnavailable, err)
	s.node.RejectBlockPeer(job.block, job.describedBy, err)
	return p2p.DownloadedBlock{}, err
}

// rejectDownloadedBlock charges the peer that served a block which failed
// verification after p2p had counted the download as a success. A broadcast or
// a stored block has no such peer, and its error is returned as it is.
func (s *SyncCoordinator) rejectDownloadedBlock(block ton.BlockIDExt, origin SyncBlockOrigin, peerID p2p.PeerID, reason error) error {
	if origin != SyncBlockOriginDownload {
		return reason
	}

	s.node.RejectBlockPeer(block, peerID, reason)
	return fmt.Errorf("%w: %w", errDownloadedBlockRejected, reason)
}

// rejectKnownChainBlock handles a block that was downloaded by its id and failed
// preparation. The id fixes the content of the block, so a wrong predecessor is
// the fault of whoever named the id and never of the peer that served it. An id
// from local data names no peer, and its error keeps the ordinary retry delay.
func (s *SyncCoordinator) rejectKnownChainBlock(job shardStateDownloadJob, downloaded p2p.DownloadedBlock, reason error) error {
	if errors.Is(reason, errMasterchainPrevMismatch) {
		if !job.describedBy.IsZero() {
			s.node.RejectBlockPeer(job.block, job.describedBy, reason)
		}
		return reason
	}
	return s.rejectDownloadedBlock(downloaded.ID, syncBlockOriginForKind(downloaded.Kind), downloaded.SourcePeerID, reason)
}

func (s *SyncCoordinator) downloadExactChainBlockProbe(ctx context.Context, block ton.BlockIDExt, state exactBlockDownloadProbeState) (p2p.DownloadedBlock, SyncBlockSource, error) {
	decision := s.exactBlockDownloadProbeDecision(state)
	queryCtx, cancel := context.WithTimeout(ctx, decision.probeTimeout())
	defer cancel()

	if decision.urgentFanout || decision.wideFanout {
		s.log.Debug().
			Str("block", storage.FormatBlockRef(block)).
			Int("probe_peers", decision.peerLimit).
			Int("staged_probe_peers", decision.stagedPeerLimit).
			Int("consecutive_misses", decision.consecutiveMisses).
			Dur("waited", decision.waited).
			Bool("wide_fanout", decision.wideFanout).
			Msg("probing exact chain block with urgent fanout")
	}

	downloaded, err := s.node.ProbeBlockFull(queryCtx, block, p2p.ProbeBlockFullOptions{
		PeerLimit:       decision.peerLimit,
		StagedPeerLimit: decision.stagedPeerLimit,
		StageDelay:      nextBlockBootstrapLiveStageDelay,
	})
	if err != nil {
		return p2p.DownloadedBlock{}, "", fmt.Errorf("probe block %s: %w", storage.FormatBlockRef(block), err)
	}
	return *downloaded, syncBlockSourceForKind(SyncBlockSourcePeerProbe, downloaded.Kind), nil
}
