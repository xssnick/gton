package service

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/xssnick/gton/service/blockproof"
	"github.com/xssnick/gton/service/p2p"
	"github.com/xssnick/gton/service/storage"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

const shardFinalityTimeout = 300 * time.Second

// shardFinality is a finality broadcast whose shard top description is still to
// be built. The dispatcher owns it between attempts, one worker during an attempt.
type shardFinality struct {
	event         p2p.BroadcastEvent
	group         shardFinalityGroup
	expires       time.Time
	publishSigned bool
	ready         bool
	err           error
}

func (s *SyncCoordinator) newShardFinality(event p2p.BroadcastEvent) *shardFinality {
	return &shardFinality{
		event:   event,
		group:   shardFinalityGroup{storage.ShardKeyFromBlock(event.Block), event.ShardCatchainSeqno},
		expires: time.Now().Add(shardFinalityTimeout),
		// The ingress path already published the signed body when it assembled the
		// candidate and finality together. An independent certificate may still
		// promote an earlier notarized or downloaded copy.
		publishSigned: event.Downloaded == nil && s.liveState != nil && s.liveState.NonfinalBlockCacheEnabled(),
		ready:         true,
	}
}

// waitShardFinality adds a finality to the waiting ones of its group. A shard
// block is at most maxShardTopDescriptionChain blocks above the shard top in the
// masterchain block it refers to. The view that can anchor the newest block thus
// already contains the blocks further below it, and they need no description.
func waitShardFinality(waiting []*shardFinality, finality *shardFinality) []*shardFinality {
	waiting = append(waiting, finality)

	newest := finality.event.Block.SeqNo
	for _, other := range waiting {
		if other.group == finality.group {
			newest = max(newest, other.event.Block.SeqNo)
		}
	}

	return slices.DeleteFunc(waiting, func(other *shardFinality) bool {
		return other.group == finality.group && newest-other.event.Block.SeqNo >= maxShardTopDescriptionChain
	})
}

// processShardFinality makes one attempt. Finality can precede the body, or
// upgrade a notarization for a block already held locally. In both cases use the
// existing full-block acquisition path.
func (s *SyncCoordinator) processShardFinality(parent context.Context, finality *shardFinality) {
	ctx, cancel := context.WithDeadline(parent, finality.expires)
	defer cancel()

	finality.err = s.generateShardFinality(ctx, &finality.event, &finality.publishSigned)
	if finality.err != nil && !errors.Is(finality.err, p2p.ErrBroadcastSignatureRetryable) {
		s.log.Debug().Err(finality.err).Str("block", finality.event.BlockRef()).Msg("discarded shard finality description")
	}
}

func (s *SyncCoordinator) generateShardFinality(ctx context.Context, event *p2p.BroadcastEvent, publishSigned *bool) error {
	view, err := s.currentShardTopValidationView(ctx)
	if err != nil {
		return err
	}
	if int64(view.masterchain.Parsed.GenUTime) <= time.Now().Unix()-60 {
		return nil
	}
	anchors, anchorsErr := view.validatorContext.ShardTopAnchors(event.Block)
	if anchorsErr != nil && !errors.Is(anchorsErr, blockproof.ErrShardTopValidatorContextNotReady) {
		return anchorsErr
	}
	base := max(anchors.Left.Seqno, anchors.Right.Seqno)
	if event.Block.SeqNo <= base {
		return nil
	}
	if event.Downloaded == nil {
		block, err := s.node.DownloadBlockFull(ctx, event.Block)
		if err != nil {
			return fmt.Errorf("%w: acquire shard block: %v", p2p.ErrBroadcastSignatureRetryable, err)
		}
		event.Downloaded = block
	}
	if anchorsErr != nil {
		return retryUntilReferencedMasterchain(view, event.Downloaded, anchorsErr)
	}
	if *publishSigned {
		block := event.Downloaded
		err := s.liveState.PublishNonfinalBlockArtifacts(storage.LiveBlockArtifacts{
			Block: block.ID, Root: block.Block, BlockData: block.BlockBOC, Meta: block.Meta, StateUpdate: block.StateUpdate,
		}, storage.LiveBlockNonfinalSigned)
		if err != nil {
			s.log.Debug().Err(err).Str("block", event.BlockRef()).Msg("could not publish signed nonfinal block")
		}
		*publishSigned = false
	}
	if s.shardTopObserver == nil {
		return nil
	}

	count := event.Block.SeqNo - base
	if count > maxShardTopDescriptionChain {
		return retryUntilReferencedMasterchain(view, event.Downloaded, fmt.Errorf(
			"shard description needs %d proof links, limit is %d",
			count,
			maxShardTopDescriptionChain,
		))
	}
	root, err := s.shardFinalityDescription(ctx, *event, count)
	if err != nil {
		return retryUntilReferencedMasterchain(view, event.Downloaded, err)
	}
	description, err := s.ValidateShardDescriptionBroadcast(ctx, p2p.ShardDescriptionSignatureCheck{
		Block: event.Block, CatchainSeqno: int32(event.ShardCatchainSeqno), Root: root,
	})
	if err != nil {
		return retryUntilReferencedMasterchain(view, event.Downloaded, err)
	}
	event.ShardDescription = description
	event.ShardDescriptionRoot = root
	return nil
}

// retryUntilReferencedMasterchain makes a failure retryable while the view is
// older than the masterchain block the shard block refers to. Such a registry
// may lag the shard topology and session or sit too many blocks behind, so the
// failure says nothing about the block. Once the view has caught up the cause is
// returned as it is.
func retryUntilReferencedMasterchain(view *shardTopValidationView, block *p2p.DownloadedBlock, cause error) error {
	proof, err := blockproof.ParseCell(block.ID, block.Proof)
	if err != nil {
		return err
	}

	reference := proof.Block.BlockInfo.MasterRef
	if reference == nil {
		return fmt.Errorf("shard block %s has no masterchain reference", block.BlockRef())
	}
	if reference.SeqNo <= view.masterchain.Block.SeqNo {
		return cause
	}

	return fmt.Errorf(
		"%w: masterchain reference %d is ahead of view %d: %w",
		p2p.ErrBroadcastSignatureRetryable,
		reference.SeqNo,
		view.masterchain.Block.SeqNo,
		cause,
	)
}

func (s *SyncCoordinator) shardFinalityDescription(ctx context.Context, event p2p.BroadcastEvent, count uint32) (*cell.Cell, error) {
	links := make([]*cell.Cell, 0, count)
	block := event.Downloaded
	for {
		proof, err := blockproof.ParseCell(block.ID, block.Proof)
		if err != nil {
			return nil, err
		}
		links = append(links, proof.Proof.Root)
		if len(links) == int(count) {
			return p2p.BuildShardTopBlockDescription(event.Block, event.ShardFinalSignatures, links)
		}
		if len(proof.Meta.PrevRefs) != 1 {
			return nil, fmt.Errorf("shard description crosses a topology change before its anchor")
		}
		prev := proof.Meta.PrevRefs[0]
		if prev.Workchain != block.ID.Workchain || prev.Shard != block.ID.Shard || prev.SeqNo+1 != block.ID.SeqNo {
			return nil, fmt.Errorf("shard description has an invalid intermediate predecessor")
		}
		block, err = s.node.DownloadBlockFull(ctx, prev)
		if err != nil {
			return nil, fmt.Errorf("%w: acquire predecessor: %v", p2p.ErrBroadcastSignatureRetryable, err)
		}
	}
}
