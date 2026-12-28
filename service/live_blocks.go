package service

import (
	"github.com/xssnick/gton/service/storage"

	"github.com/xssnick/tonutils-go/ton"
)

type liveBlockPublishOptions struct {
	availabilityOnly bool
}

func (s *SyncCoordinator) publishLiveBlockArtifacts(downloaded PreparedBlock, state *storage.BlockState, options liveBlockPublishOptions) {
	blockData := downloaded.BlockBOC

	var proofs []storage.LiveBlockProofArtifact
	if len(downloaded.ProofBOC) > 0 {
		for _, kind := range storage.StoredProofKindsForServedBlock(downloaded.ID, downloaded.IsLink, downloaded.Meta.Has(storage.BlockMetaIsKeyBlock)) {
			proofs = append(proofs, storage.LiveBlockProofArtifact{
				Kind: kind,
				Data: downloaded.ProofBOC,
			})
		}
	}

	artifacts := storage.LiveBlockArtifacts{
		Block:            downloaded.ID,
		Root:             downloaded.BlockRoot,
		BlockData:        blockData,
		Meta:             liveBlockArtifactMeta(downloaded.ID, downloaded.Meta, blockData, proofs),
		State:            state,
		Proofs:           proofs,
		AvailabilityOnly: options.availabilityOnly,
	}

	liveArtifacts := artifacts
	if s.liveBlockCache != nil {
		if err := s.liveBlockCache.PublishLiveBlockArtifacts(storage.LiveBlockCacheArtifacts{
			VerifiedRoot: downloaded.BlockRoot,
			Block:        artifacts.Block,
			BlockData:    artifacts.BlockData,
			Meta:         artifacts.Meta,
			Proofs:       artifacts.Proofs,
		}); err != nil {
			s.log.Debug().
				Err(err).
				Str("block", storage.FormatBlockRef(downloaded.ID)).
				Msg("skip live block cache update")
		}
	}
	if s.liveStateUsesBlockCache {
		liveArtifacts.BlockData = nil
		liveArtifacts.Proofs = nil
	}

	if s.liveState == nil {
		return
	}
	if err := s.liveState.PublishLiveBlockArtifacts(liveArtifacts); err != nil {
		s.log.Debug().
			Err(err).
			Str("block", storage.FormatBlockRef(downloaded.ID)).
			Msg("skip live block cache update")
	}
}

// publishInternalNonfinalShardBlock gives locally accepted shard blocks the
// same live-state visibility as signed blocks received from P2P. The live
// store consumes the already extracted state update: it verifies that the
// update applies to the resident predecessor and retains only the destination
// cells, instead of walking or serializing the complete resulting state.
//
// The local ingress is trusted and block acceptance submits a block only with
// a verified certificate, so every block here has a kind. One accepted on its
// notarization alone is an ancestor that a later final certificate finalized:
// consensus reads its state back before the masterchain commit
// (stateResolver.loadFinalizedChainState) and the state of the finally signed
// block is built on it, so it is published as well, unlisted.
func (s *SyncCoordinator) publishInternalNonfinalShardBlock(block VerifiedBlock, finalized bool) {
	// Recovery can accept a shard block without retaining its full state. Its
	// proof must still be readable by the next shard-top description, otherwise
	// registration waits for a proof that ordinary apply only publishes AFTER
	// registration. These artifacts are bounded independently of a future flush.
	if s.liveBlockCache != nil {
		var proofs []storage.LiveBlockProofArtifact
		if len(block.ProofBOC) > 0 {
			for _, kind := range storage.StoredProofKindsForServedBlock(block.ID, block.IsLink, block.Meta.Has(storage.BlockMetaIsKeyBlock)) {
				proofs = append(proofs, storage.LiveBlockProofArtifact{Kind: kind, Data: block.ProofBOC})
			}
		}
		if err := s.liveBlockCache.PublishLiveBlockArtifacts(storage.LiveBlockCacheArtifacts{
			Block:     block.ID,
			BlockData: block.BlockBOC,
			Meta:      liveBlockArtifactMeta(block.ID, block.Meta, block.BlockBOC, proofs),
			Proofs:    proofs,
			Transient: true,
		}); err != nil {
			s.log.Debug().Err(err).
				Str("block", storage.FormatBlockRef(block.ID)).
				Msg("skip internal shard block artifacts")
		}
	}

	if s.liveState == nil || !s.liveState.NonfinalBlockCacheEnabled() {
		return
	}

	kind := storage.LiveBlockNonfinalNotarized
	if finalized {
		kind = storage.LiveBlockNonfinalSigned
	}
	err := s.liveState.PublishNonfinalBlockArtifacts(storage.LiveBlockArtifacts{
		Block:       block.ID,
		Root:        block.BlockRoot,
		BlockData:   block.BlockBOC,
		Meta:        block.Meta,
		StateUpdate: block.StateUpdate,
	}, kind)
	if err != nil {
		s.log.Debug().
			Err(err).
			Str("block", storage.FormatBlockRef(block.ID)).
			Msg("skip internal non-final live block cache update")
	}
}

func (s *SyncCoordinator) publishLiveCurrentBlockMarkers(current *storage.CurrentState) {
	if s.liveState == nil {
		return
	}

	publish := func(state storage.BlockState) {
		meta, err := storage.BuildBlockMetaFromState(state)
		if err != nil {
			s.log.Debug().
				Err(err).
				Str("block", storage.FormatBlockRef(state.Block)).
				Msg("skip live current block marker")
			return
		}

		err = s.liveState.PublishLiveBlockArtifacts(storage.LiveBlockArtifacts{
			Block:           state.Block,
			Meta:            meta,
			State:           &state,
			ArtifactFlushed: true,
			StateFlushed:    true,
		})
		if err != nil {
			s.log.Debug().
				Err(err).
				Str("block", storage.FormatBlockRef(state.Block)).
				Msg("skip live current block marker")
		}
	}

	publish(current.Masterchain)
	for _, key := range storage.SortedShardKeys(current.Shards) {
		publish(current.Shards[key])
	}
}

func liveBlockArtifactMeta(block ton.BlockIDExt, meta *storage.BlockMeta, blockData []byte, proofs []storage.LiveBlockProofArtifact) *storage.BlockMeta {
	cloned := meta.Clone()
	cloned.ID = block
	if len(blockData) > 0 {
		cloned.Mark(storage.BlockMetaHasBlockData)
	}
	for _, proof := range proofs {
		cloned.Mark(storage.BlockMetaFlagForProof(proof.Kind))
	}
	return cloned
}
