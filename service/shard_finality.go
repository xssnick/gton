package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/xssnick/gton/service/blockproof"
	"github.com/xssnick/gton/service/p2p"
	"github.com/xssnick/gton/service/storage"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

// Finality can precede the body, or upgrade a notarization for a block already
// held locally. In both cases use the existing full-block acquisition path.
func (s *SyncCoordinator) processShardFinality(parent context.Context, event *p2p.BroadcastEvent) {
	ctx, cancel := context.WithTimeout(parent, 300*time.Second)
	defer cancel()

	// The ingress path already published the signed body when it assembled the
	// candidate and finality together. An independent certificate may still
	// promote an earlier notarized or downloaded copy.
	publishSigned := event.Downloaded == nil && s.liveState != nil && s.liveState.NonfinalBlockCacheEnabled()
	for ctx.Err() == nil {
		err := s.generateShardFinality(ctx, event, &publishSigned)
		if err == nil {
			return
		}
		if !errors.Is(err, p2p.ErrBroadcastSignatureRetryable) {
			s.log.Debug().Err(err).Str("block", event.BlockRef()).Msg("discarded shard finality description")
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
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
	anchors, err := view.validatorContext.ShardTopAnchors(event.Block)
	if err != nil {
		return err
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
	count := event.Block.SeqNo - base
	if s.shardTopObserver == nil || count > maxShardTopDescriptionChain {
		return nil
	}
	root, err := s.shardFinalityDescription(ctx, *event, count)
	if err != nil {
		return err
	}
	description, err := s.ValidateShardDescriptionBroadcast(ctx, p2p.ShardDescriptionSignatureCheck{
		Block: event.Block, CatchainSeqno: int32(event.ShardCatchainSeqno), Root: root,
	})
	if err != nil {
		return err
	}
	event.ShardDescription = description
	event.ShardDescriptionRoot = root
	return nil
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
