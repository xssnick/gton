package state

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	storage2 "github.com/xssnick/gton/service/storage"

	"github.com/rs/zerolog"
	"github.com/xssnick/tonutils-go/ton"
)

const (
	stateSnapshotRetryDelay        = time.Second
	stateSnapshotRetryWarnAttempts = 60

	// Choosing a snapshot verifies the whole key block chain again, so an expired
	// snapshot that is still the best choice is kept at least this long.
	stateSnapshotReselectInterval = time.Hour
)

const shardStateDownloadParallelism = 4

var errStateSnapshotExpired = errors.New("persistent state snapshot has expired")

type Syncer struct {
	source     Source
	storage    storage2.StateStorage
	importer   *stateImportCoordinator
	log        zerolog.Logger
	syncBefore time.Duration
	syncUntil  uint32
}

type blockStateSnapshot struct {
	state    *storage2.BlockState
	artifact *storage2.ServedBlockFull
}

type SyncerOptions struct {
	SyncBefore time.Duration
	SyncUntil  uint32
}

func NewSyncer(source Source, storage storage2.StateStorage, opts SyncerOptions, logger ...*zerolog.Logger) *Syncer {
	log := zerolog.Nop()
	if len(logger) > 0 && logger[0] != nil {
		log = logger[0].With().Str("component", "state").Logger()
	}
	syncBefore := opts.SyncBefore
	if syncBefore <= 0 {
		syncBefore = DefaultSyncBefore
	}

	return &Syncer{
		source:     source,
		storage:    storage,
		importer:   newStateImportCoordinator(log),
		log:        log,
		syncBefore: syncBefore,
		syncUntil:  opts.SyncUntil,
	}
}

func (s *Syncer) SyncCurrent(ctx context.Context) (*storage2.CurrentState, error) {
	for {
		current, err := s.syncSelectedSnapshot(ctx)
		if !errors.Is(err, errStateSnapshotExpired) {
			return current, err
		}

		s.log.Warn().
			Err(err).
			Msg("selected state snapshot expired before all shard states were downloaded, choosing again")

		// This only forgets the choice. Downloaded states stay in the storage and
		// are used again when the next choice refers to the same blocks.
		if err = s.storage.ClearStateSyncProgress(ctx); err != nil {
			return nil, fmt.Errorf("clear expired state sync progress: %w", err)
		}
	}
}

func (s *Syncer) syncSelectedSnapshot(ctx context.Context) (*storage2.CurrentState, error) {
	progress, err := s.storage.StateSyncProgress(ctx)
	switch {
	case err == nil:
		master := progress.Masterchain.Block
		s.log.Info().
			Str("masterchain", storage2.FormatBlockRef(master)).
			Int("completed_shards", len(progress.Shards)).
			Msg("resuming pending state snapshot sync")

		masterState, err := s.storage.BlockState(ctx, master)
		if err != nil {
			return nil, fmt.Errorf("load pending masterchain state %s: %w", storage2.FormatBlockRef(master), err)
		}
		return s.shardStatesStage(ctx, blockStateSnapshot{state: masterState}, progress)
	case errors.Is(err, storage2.ErrNotFound):
	default:
		return nil, fmt.Errorf("load pending state snapshot sync progress: %w", err)
	}

	masterState, err := s.masterchainStateStage(ctx)
	if err != nil {
		return nil, err
	}
	return s.shardStatesStage(ctx, masterState, nil)
}

func (s *Syncer) masterchainStateStage(ctx context.Context) (blockStateSnapshot, error) {
	master, err := s.persistentMasterchainBlock(ctx)
	if err != nil {
		return blockStateSnapshot{}, fmt.Errorf("choose persistent masterchain state: %w", err)
	}

	s.log.Info().
		Str("masterchain", storage2.FormatBlockRef(master)).
		Msg("downloading selected masterchain state snapshot")
	if state, err := s.storage.BlockState(ctx, master); err == nil {
		s.log.Info().
			Str("masterchain", storage2.FormatBlockRef(master)).
			Msg("using stored masterchain state snapshot")
		return blockStateSnapshot{state: state}, nil
	} else if !errors.Is(err, storage2.ErrNotFound) {
		return blockStateSnapshot{}, fmt.Errorf("load stored masterchain state %s: %w", storage2.FormatBlockRef(master), err)
	}

	for attempt := 1; ; attempt++ {
		masterState, err := s.downloadBlockState(ctx, master, master, 0)
		if err == nil {
			s.log.Info().
				Str("masterchain", storage2.FormatBlockRef(masterState.state.Block)).
				Msg("masterchain state snapshot stage completed")
			return masterState, nil
		}
		if errors.Is(err, context.Canceled) {
			return blockStateSnapshot{}, err
		}
		if !errors.Is(err, ErrStateNotAvailable) {
			return blockStateSnapshot{}, err
		}

		s.logRetryStateSnapshot(err, master, master, attempt)

		if err = waitStateSnapshotRetry(ctx); err != nil {
			return blockStateSnapshot{}, err
		}
	}
}

func (s *Syncer) shardStatesStage(ctx context.Context, masterSnapshot blockStateSnapshot, progress *storage2.CurrentState) (*storage2.CurrentState, error) {
	masterState := masterSnapshot.state
	master := masterState.Block
	if progress != nil && !progress.Masterchain.Block.Equals(&master) {
		return nil, fmt.Errorf(
			"pending state sync masterchain mismatch: progress=%s selected=%s",
			storage2.FormatBlockRef(progress.Masterchain.Block),
			storage2.FormatBlockRef(master),
		)
	}

	next := &storage2.CurrentState{
		SyncedAt:         time.Now(),
		ShardClientSeqno: master.SeqNo,
		Masterchain:      storage2.BlockStateWithoutCells(masterState),
		Shards:           map[storage2.ShardKey]storage2.BlockState{},
	}
	if progress != nil {
		next.SyncedAt = progress.SyncedAt
	}
	if err := s.storage.SaveStateSyncProgress(ctx, next); err != nil {
		return nil, fmt.Errorf("persist pending state sync progress for %s: %w", storage2.FormatBlockRef(master), err)
	}

	artifacts := map[storage2.BlockRootHash]*storage2.ServedBlockFull{}
	if masterSnapshot.artifact != nil {
		artifacts[storage2.BlockKey(masterSnapshot.artifact.ID)] = masterSnapshot.artifact.Clone()
	}

	s.log.Info().
		Str("masterchain", storage2.FormatBlockRef(master)).
		Msg("loading shard list from masterchain state")
	shardBlocks, err := ShardBlocksFromMasterState(masterState)
	if err != nil {
		return nil, fmt.Errorf("load shard blocks for %s: %w", storage2.FormatBlockRef(master), err)
	}

	type shardPlan struct {
		block      ton.BlockIDExt
		key        storage2.ShardKey
		splitDepth uint32
	}
	splitDepths, err := PersistentStateSplitDepths(masterState, shardBlocks)
	if err != nil {
		return nil, fmt.Errorf("load persistent state split depths for %s: %w", storage2.FormatBlockRef(master), err)
	}

	plans := make([]shardPlan, 0, len(shardBlocks))
	planByKey := make(map[storage2.ShardKey]shardPlan, len(shardBlocks))
	for _, shardBlock := range shardBlocks {
		plan := shardPlan{
			block:      shardBlock,
			key:        storage2.ShardKeyFromBlock(shardBlock),
			splitDepth: splitDepths[shardBlock.Workchain],
		}
		plans = append(plans, plan)
		planByKey[plan.key] = plan
	}

	if progress != nil {
		for _, key := range storage2.SortedShardKeys(progress.Shards) {
			shard := progress.Shards[key]
			plan, ok := planByKey[key]
			if !ok || !shard.Block.Equals(&plan.block) {
				continue
			}

			stored, err := s.storage.BlockState(ctx, shard.Block)
			if err != nil {
				return nil, fmt.Errorf("load pending shard state %s: %w", storage2.FormatBlockRef(shard.Block), err)
			}
			storedShard := storage2.BlockStateWithoutCells(stored)
			setShardMasterchainRef(&storedShard, master)
			next.Shards[key] = storedShard
		}
	}

	// Both a fresh sync and a resumed checkpoint can need registry peers
	// for the very first shard. The source may only borrow the state here.
	if peers, ok := s.source.(RegistryAddressSource); ok {
		peers.InitRegistryAddresses(masterState)
	}

	reselectAt := stateSnapshotReselectTime(masterState.Parsed.GenUTime, next.SyncedAt)
	masterState.Cell = nil
	masterState.Parsed = nil

	pendingPlans := make([]shardPlan, 0, len(plans))
	for _, plan := range plans {
		if state, ok := next.Shards[plan.key]; ok && state.Block.Equals(&plan.block) {
			s.log.Info().
				Str("block", storage2.FormatBlockRef(plan.block)).
				Str("masterchain", storage2.FormatBlockRef(master)).
				Msg("shard state already completed in pending sync")
			continue
		}
		pendingPlans = append(pendingPlans, plan)
	}
	if err := s.storage.SaveStateSyncProgress(ctx, next); err != nil {
		return nil, fmt.Errorf("persist pending state sync progress for %s: %w", storage2.FormatBlockRef(master), err)
	}

	workers := shardStateDownloadParallelism
	if len(pendingPlans) < workers {
		workers = len(pendingPlans)
	}
	if workers < 1 {
		workers = 1
	}

	s.log.Info().
		Str("masterchain", storage2.FormatBlockRef(master)).
		Int("shards", len(plans)).
		Int("pending_shards", len(pendingPlans)).
		Int("workers", workers).
		Msg("syncing shard states")

	type shardStateResult struct {
		snapshot blockStateSnapshot
		err      error
	}

	workerCtx, cancelWorkers := context.WithCancel(ctx)
	defer cancelWorkers()

	results := make(chan shardStateResult, len(pendingPlans))
	sem := make(chan struct{}, workers)
	var wg sync.WaitGroup

	for _, plan := range pendingPlans {
		plan := plan
		wg.Add(1)
		go func() {
			defer wg.Done()

			select {
			case sem <- struct{}{}:
			case <-workerCtx.Done():
				results <- shardStateResult{err: workerCtx.Err()}
				return
			}
			defer func() { <-sem }()

			s.log.Info().
				Str("block", storage2.FormatBlockRef(plan.block)).
				Str("masterchain", storage2.FormatBlockRef(master)).
				Uint32("split_depth", plan.splitDepth).
				Msg("syncing shard state")

			shardState, err := s.storage.BlockState(workerCtx, plan.block)
			if err == nil {
				s.log.Info().
					Str("block", storage2.FormatBlockRef(plan.block)).
					Str("masterchain", storage2.FormatBlockRef(master)).
					Msg("using stored shard state")
				results <- shardStateResult{snapshot: blockStateSnapshot{state: shardState}}
				return
			}
			if !errors.Is(err, storage2.ErrNotFound) {
				err = fmt.Errorf("load stored shard state %s: %w", storage2.FormatBlockRef(plan.block), err)
			} else {
				snapshot, err := s.downloadShardState(workerCtx, plan.block, master, plan.splitDepth, reselectAt)

				// Expiry does not stop the downloads already running: the next choice
				// may refer to the same blocks.
				if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, errStateSnapshotExpired) {
					cancelWorkers()
				}
				results <- shardStateResult{snapshot: snapshot, err: err}
				return
			}
			if err != nil && !errors.Is(err, context.Canceled) {
				cancelWorkers()
			}
			results <- shardStateResult{err: err}
		}()
	}

	go func() {
		wg.Wait()
		close(results)
	}()

	var firstErr error
	for res := range results {
		switch {
		case res.err == nil:
			shard := storage2.BlockStateWithoutCells(res.snapshot.state)
			setShardMasterchainRef(&shard, master)
			next.Shards[storage2.ShardKeyFromBlock(res.snapshot.state.Block)] = shard
			if res.snapshot.artifact != nil {
				artifacts[storage2.BlockKey(res.snapshot.artifact.ID)] = res.snapshot.artifact.Clone()
			}
			res.snapshot.state.Cell = nil
			res.snapshot.state.Parsed = nil
			if firstErr == nil {
				if err = s.storage.SaveStateSyncProgress(ctx, next); err != nil {
					firstErr = fmt.Errorf("persist pending state sync progress for %s: %w", storage2.FormatBlockRef(master), err)
					cancelWorkers()
				}
			}
		case res.err != nil:
			firstErr = firstShardStateError(ctx, firstErr, res.err)
		}
	}
	if firstErr != nil {
		return nil, firstErr
	}

	next.SyncedAt = time.Now()
	entries := make([]storage2.StateCheckpointBlock, 0, 1+len(next.Shards))
	if err = s.appendSnapshotCheckpointEntry(ctx, &entries, &next.Masterchain, artifacts); err != nil {
		return nil, fmt.Errorf("prepare current masterchain checkpoint artifact: %w", err)
	}
	for _, key := range storage2.SortedShardKeys(next.Shards) {
		shard := next.Shards[key]
		if err = s.appendSnapshotCheckpointEntry(ctx, &entries, &shard, artifacts); err != nil {
			return nil, fmt.Errorf("prepare current shard checkpoint artifact %s: %w", storage2.FormatBlockRef(shard.Block), err)
		}
	}
	if _, err = s.storage.SaveStateCheckpointEntries(ctx, entries, storage2.StateCellRecords{}, next); err != nil {
		return nil, fmt.Errorf("persist current state: %w", err)
	}
	if err = s.storage.ClearStateSyncProgress(ctx); err != nil {
		return nil, fmt.Errorf("clear pending state sync progress: %w", err)
	}

	return next, nil
}

func firstShardStateError(parentCtx context.Context, current, candidate error) error {
	if current != nil {
		return current
	}
	if errors.Is(candidate, context.Canceled) {
		return parentCtx.Err()
	}
	return candidate
}

func (s *Syncer) appendSnapshotCheckpointEntry(ctx context.Context, entries *[]storage2.StateCheckpointBlock, state *storage2.BlockState, artifacts map[storage2.BlockRootHash]*storage2.ServedBlockFull) error {
	if state.Block.SeqNo == 0 {
		*entries = append(*entries, storage2.StateCheckpointBlock{State: state})
		return nil
	}

	artifact := artifacts[storage2.BlockKey(state.Block)]
	if artifact == nil {
		var err error
		artifact, err = s.source.BlockFull(ctx, state.Block)
		if err != nil {
			return err
		}
	}

	*entries = append(*entries, storage2.StateCheckpointBlock{
		State:    state,
		Artifact: artifact,
	})
	return nil
}

// stateSnapshotReselectTime returns when missing shard states stop being worth
// waiting for: peers delete a persistent state once its TTL has passed.
func stateSnapshotReselectTime(masterUTime uint32, selectedAt time.Time) time.Time {
	expiresAt := time.Unix(int64(PersistentStateTTL(masterUTime)), 0)
	keepUntil := selectedAt.Add(stateSnapshotReselectInterval)
	if keepUntil.After(expiresAt) {
		return keepUntil
	}
	return expiresAt
}

func (s *Syncer) downloadShardState(ctx context.Context, shardBlock ton.BlockIDExt, master ton.BlockIDExt, splitDepth uint32, reselectAt time.Time) (blockStateSnapshot, error) {
	for attempt := 1; ; attempt++ {
		// Zero states have no TTL.
		if shardBlock.SeqNo != 0 && !time.Now().Before(reselectAt) {
			return blockStateSnapshot{}, fmt.Errorf("%w: block=%s masterchain=%s", errStateSnapshotExpired, storage2.FormatBlockRef(shardBlock), storage2.FormatBlockRef(master))
		}

		shardState, err := s.downloadBlockState(ctx, shardBlock, master, splitDepth)
		if err == nil {
			return shardState, nil
		}
		if errors.Is(err, context.Canceled) {
			return blockStateSnapshot{}, err
		}
		if !errors.Is(err, ErrStateNotAvailable) {
			return blockStateSnapshot{}, err
		}

		s.logRetryStateSnapshot(err, shardBlock, master, attempt)

		if err = waitStateSnapshotRetry(ctx); err != nil {
			return blockStateSnapshot{}, err
		}
	}
}

func (s *Syncer) logRetryStateSnapshot(err error, block ton.BlockIDExt, master ton.BlockIDExt, attempt int) {
	evt := s.log.Debug()
	if attempt%stateSnapshotRetryWarnAttempts == 0 {
		evt = s.log.Warn()
	}
	evt.
		Err(err).
		Str("block", storage2.FormatBlockRef(block)).
		Str("masterchain", storage2.FormatBlockRef(master)).
		Int("attempt", attempt).
		Dur("retry_in", stateSnapshotRetryDelay).
		Msg("state snapshot is not available, retrying the same state")
}

func waitStateSnapshotRetry(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(stateSnapshotRetryDelay):
		return nil
	}
}

func (s *Syncer) downloadBlockState(ctx context.Context, block ton.BlockIDExt, master ton.BlockIDExt, splitDepth uint32) (blockStateSnapshot, error) {
	if block.SeqNo == 0 {
		state, err := s.ImportZeroState(ctx, block, master)
		if err != nil {
			return blockStateSnapshot{}, err
		}

		return blockStateSnapshot{state: state}, nil
	}

	state, err := s.storage.BlockState(ctx, block)
	if err == nil {
		s.log.Info().
			Str("block", storage2.FormatBlockRef(block)).
			Msg("using stored block state")
		return blockStateSnapshot{state: state}, nil
	}
	if !errors.Is(err, storage2.ErrNotFound) {
		return blockStateSnapshot{}, fmt.Errorf("load block state %s: %w", storage2.FormatBlockRef(block), err)
	}

	downloaded, err := s.source.DownloadState(ctx, block, master, splitDepth)
	if err != nil {
		return blockStateSnapshot{}, err
	}
	artifact := downloaded.BlockArtifact()
	defer func() {
		if cleanupErr := downloaded.Cleanup(); cleanupErr != nil {
			s.log.Warn().
				Err(cleanupErr).
				Str("block", storage2.FormatBlockRef(block)).
				Msg("failed to cleanup temporary state snapshot")
		}
	}()

	s.log.Info().
		Str("block", storage2.FormatBlockRef(block)).
		Msg("importing downloaded state snapshot")
	state, err = s.importer.ImportCells(ctx, downloaded, s.storage, master)
	if err != nil {
		return blockStateSnapshot{}, fmt.Errorf("import block state %s: %w", storage2.FormatBlockRef(block), err)
	}
	if err = s.publishDownloadedBlockState(ctx, state, artifact); err != nil {
		return blockStateSnapshot{}, fmt.Errorf("publish block state %s: %w", storage2.FormatBlockRef(block), err)
	}
	s.log.Info().
		Str("block", storage2.FormatBlockRef(block)).
		Msg("block state published")
	return blockStateSnapshot{
		state:    state,
		artifact: artifact,
	}, nil
}

func (s *Syncer) publishDownloadedBlockState(ctx context.Context, state *storage2.BlockState, artifact *storage2.ServedBlockFull) error {
	if state.Block.SeqNo == 0 {
		return s.storage.SaveZeroStateCheckpoint(ctx, []*storage2.BlockState{state}, nil)
	}
	if artifact == nil {
		return fmt.Errorf("downloaded state source did not include full block artifact")
	}
	_, err := s.storage.SaveStateCheckpointEntries(ctx, []storage2.StateCheckpointBlock{{
		State:    state,
		Artifact: artifact,
	}}, storage2.StateCellRecords{}, nil)
	return err
}

func setShardMasterchainRef(state *storage2.BlockState, master ton.BlockIDExt) {
	if state.Block.Workchain == -1 {
		return
	}

	// Match cppnode: this is the including master, not the shard header MasterRef.
	ref := master
	state.MasterchainRef = &ref
}
