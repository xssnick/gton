package liveview

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"

	"github.com/xssnick/gton/service/blockproof"
	sharddomain "github.com/xssnick/gton/service/shard"
	"github.com/xssnick/gton/service/storage"

	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

const nonfinalMaxCurrentMasterUTimeLead = 30

var errInvalidNonfinalKind = errors.New("invalid non-final block kind")

type liveNonfinalPending struct {
	block ton.BlockIDExt
	kind  storage.LiveBlockNonfinalKind
	cells storage.StateCellRecords
}

// Allocate one array per pending block. All entries for the block are
// unlinked together. Their shared position is updated on middle deletes
// under Store.mu, so lookups never need a second map search per hit.
type liveNonfinalCellIndexEntry struct {
	position *int
	record   *storage.EncodedCellRecord
	next     *liveNonfinalCellIndexEntry
}

func nonfinalCellBucket(hash cell.Hash) uint64 {
	// Only the bucket address uses the prefix. Always compare all 32 bytes.
	return binary.LittleEndian.Uint64(hash[:8])
}

type liveNonfinalWaiting struct {
	artifacts storage.LiveBlockArtifacts
	kind      storage.LiveBlockNonfinalKind
}

type liveNonfinalWaitingSnapshot struct {
	artifacts storage.LiveBlockArtifacts
	kind      storage.LiveBlockNonfinalKind
}

// PublishNonfinalBlockArtifacts publishes the state of a shard block ahead of
// its masterchain commit. The caller has verified what kind names: a
// certificate of this very block, or a certificate of a descendant the block is
// hash-chained to. A candidate covered by neither has no kind and is never
// published.
func (s *Store) PublishNonfinalBlockArtifacts(artifacts storage.LiveBlockArtifacts, kind storage.LiveBlockNonfinalKind) error {
	published, err := s.publishNonfinalBlockArtifacts(artifacts, kind, true)
	if err != nil {
		return err
	}
	if published {
		s.promoteNonfinalWaiting()
	}
	return nil
}

func (s *Store) NonfinalBlockCacheEnabled() bool {
	return s.nonFinalEnabled
}

func (s *Store) publishNonfinalBlockArtifacts(artifacts storage.LiveBlockArtifacts, kind storage.LiveBlockNonfinalKind, keepWaiting bool) (bool, error) {
	if !s.nonFinalEnabled {
		return false, nil
	}
	if !validNonfinalKind(kind) {
		return false, errInvalidNonfinalKind
	}

	block := artifacts.Block
	if block.Workchain == masterchainID && block.Shard == masterchainShard {
		return false, nil
	}
	if !blockproof.IsFullBlockID(block) {
		return false, storage.ErrNotFound
	}

	original := artifacts
	s.mu.RLock()
	stale := s.coveredByCurrentStateLocked(block)
	s.mu.RUnlock()
	if stale {
		s.deleteNonfinalWaiting(block)
		return false, nil
	}
	if s.nonfinalTooFarAheadOfCurrentMaster(artifacts.Meta) {
		s.deleteNonfinalWaiting(block)
		return false, nil
	}

	key := storage.BlockKey(block)
	s.mu.Lock()
	if pending, ok := s.nonFinalPending[key]; ok {
		// The pending map is keyed by the block root hash, so an existing entry
		// already holds identical content (typically a notarized block whose final
		// signatures arrive now). Merge the kind bit directly instead of
		// re-running the whole parse/apply/index pipeline; a bare map write keeps
		// the order and cell indexes untouched.
		if pending.kind&kind != kind {
			pending.kind |= kind
			s.nonFinalPending[key] = pending
		}
		s.deleteNonfinalWaitingLocked(key)
		s.mu.Unlock()
		return false, nil
	}
	if s.publishedStateLocked(key, block) {
		// THE BLOCK IS ALREADY PUBLISHED with its state, by this node's own
		// acceptance or by the apply pipeline. Rebuilding that state here
		// from cell records would produce a second materialization of one block
		// — the exact cost the accepted publication exists to avoid, since
		// chain_state.go compares tip states by pointer — and it would pay for a
		// decode, an apply, a cell-record encode, a view build and a prewarm to
		// arrive at a tree already resident. So nothing is rebuilt and nothing is
		// republished.
		//
		// The kind bit IS recorded, because it is the only thing this path would
		// have contributed that the other publication does not: the liteserver's
		// pending-shard-blocks listing reads it. The cell index stays empty: the
		// cells the apply pipeline has not flushed yet are served by the base cell
		// loader, and those of an accepted block are indexed when a non-final
		// successor needs them, see recordAcceptedPredecessorCells.
		pending := s.nonFinalPending[key]
		pending.block = cloneBlockID(block)
		pending.kind |= kind
		s.putNonfinalPendingLocked(key, pending)
		s.deleteNonfinalWaitingLocked(key)
		s.mu.Unlock()

		return false, nil
	}
	s.mu.Unlock()

	// Parsed metadata is enough to decide whether this block can be prepared.
	// Do not validate a potentially large state update until its predecessors exist.
	if artifacts.Meta != nil {
		s.mu.Lock()
		ready := s.nonfinalReadyToPrepareLocked(key, block, artifacts.Meta, original, kind, keepWaiting)
		s.mu.Unlock()
		if !ready {
			return false, nil
		}
	}

	loader := s.nonfinalBlockCellLoader(block)
	var state *storage.BlockState
	var meta *storage.BlockMeta
	var cells storage.StateCellRecords
	var update *cell.Cell
	var err error
	if artifacts.State != nil {
		if artifacts.Meta == nil {
			s.mu.Lock()
			ready := s.nonfinalReadyToPrepareLocked(key, block, artifacts.Meta, original, kind, keepWaiting)
			s.mu.Unlock()
			if !ready {
				return false, nil
			}
		}

		state, meta, cells, err = nonfinalStateFromSnapshot(artifacts, loader)
	} else {
		parsed, parseErr := nonfinalParseStateUpdate(artifacts)
		if parseErr != nil {
			if keepWaiting {
				s.deleteNonfinalWaiting(block)
			}
			return false, parseErr
		}
		artifacts.Root = parsed.root
		meta = parsed.meta
		update = parsed.update
		artifacts.Meta = storage.MergeBlockMeta(meta, artifacts.Meta)
		// Waiting entries are remembered from `original`; carry the parse results
		// over so promotion retries skip re-deriving them from the raw block.
		original.Root = parsed.root
		original.StateUpdate = parsed.update
		original.Meta = artifacts.Meta
		if s.nonfinalTooFarAheadOfCurrentMaster(artifacts.Meta) {
			s.deleteNonfinalWaiting(block)
			return false, nil
		}

		s.mu.Lock()
		ready, readyErr := s.nonfinalStateUpdateReadyLocked(key, block, artifacts.Meta, update, original, kind, keepWaiting)
		s.mu.Unlock()
		if readyErr != nil {
			return false, readyErr
		}
		if !ready {
			return false, nil
		}

		state, cells, err = nonfinalStateFromParsedUpdate(artifacts, parsed, loader)
	}
	if err != nil {
		if keepWaiting {
			s.deleteNonfinalWaiting(block)
		}
		return false, err
	}
	if state == nil {
		if keepWaiting {
			s.deleteNonfinalWaiting(block)
		}
		return false, storage.ErrNotFound
	}
	artifacts.State = state
	artifacts.Meta = storage.MergeBlockMeta(meta, artifacts.Meta)
	if s.nonfinalTooFarAheadOfCurrentMaster(artifacts.Meta) {
		s.deleteNonfinalWaiting(block)
		return false, nil
	}
	artifacts.BlockData = nil
	artifacts.Proofs = nil
	artifacts.Meta = nonfinalStateOnlyMeta(artifacts.Meta)

	s.mu.Lock()
	ready := s.nonfinalReadyToPrepareLocked(key, block, artifacts.Meta, original, kind, keepWaiting)
	s.mu.Unlock()
	if !ready {
		return false, nil
	}

	if err = s.recordAcceptedPredecessorCells(artifacts.Meta.PrevRefs); err != nil {
		if keepWaiting {
			s.deleteNonfinalWaiting(block)
		}
		return false, err
	}

	prepared, err := prepareLiveBlockArtifacts(artifacts)
	if err == nil {
		// Kept inline (and its error kept fatal): this state was reconstructed
		// from a merkle update, and the view build is the last structural check
		// before it becomes queryable and becomes the base of later non-final
		// blocks. It also does not run on the block apply path, so the prewarm
		// stays here too rather than being deferred like the finalized path.
		if err = prepared.buildFragments(); err == nil && prepared.fragments != nil {
			err = prewarmFragments(prepared.fragments)
		}
	}
	if err != nil {
		if keepWaiting {
			s.deleteNonfinalWaiting(block)
		}
		return false, err
	}

	s.mu.Lock()
	ready, err = s.nonfinalStateUpdateReadyLocked(key, block, prepared.meta, update, original, kind, keepWaiting)
	if !ready || err != nil {
		s.mu.Unlock()
		return false, err
	}

	s.deleteNonfinalWaitingLocked(key)
	pending := s.nonFinalPending[key]
	pending.block = block
	pending.kind |= kind
	pending.cells = cells
	s.putNonfinalPendingLocked(key, pending)

	prepared.nonfinal = true
	published, masterReady := s.publishLiveBlockArtifactsPreparedLocked(prepared)
	s.trimNonfinalPendingLocked()
	s.signalBlockArtifactsLocked()
	if published || masterReady {
		close(s.notify)
		s.notify = make(chan struct{})
	}
	s.mu.Unlock()
	return true, nil
}

type acceptedPredecessor struct {
	block  ton.BlockIDExt
	update *cell.Cell
}

// recordAcceptedPredecessorCells indexes the cells created by the accepted,
// not yet applied blocks a non-final block is built on. The state of the
// non-final block is a lazy tree over its own update, the cell index and the
// base loader, and until the pipeline applies an accepted block its new cells
// are in neither of the last two: they exist only in its resident state.
//
// It runs for the successor and not for the accepted block itself, because a
// successor accepted here as well brings a resident state and needs no records.
func (s *Store) recordAcceptedPredecessorCells(prevRefs []ton.BlockIDExt) error {
	var missing []acceptedPredecessor
	s.mu.RLock()
	queue := append([]ton.BlockIDExt(nil), prevRefs...)
	for len(queue) > 0 {
		block := queue[0]
		queue = queue[1:]
		key := storage.BlockKey(block)
		cached := s.blocks[key]
		// Behind an applied block the base loader has every cell, and behind a
		// non-final one its own publication has already recorded them.
		if cached == nil || !cached.acceptedOwner || s.coveredByCurrentStateLocked(block) {
			continue
		}
		if s.nonFinalPending[key].cells.Empty() {
			missing = append(missing, acceptedPredecessor{block: block, update: cached.stateUpdate})
		}
		queue = append(queue, cached.meta.PrevRefs...)
	}
	s.mu.RUnlock()

	// Oldest first, which is the order the pending bound evicts in.
	for i := len(missing) - 1; i >= 0; i-- {
		accepted := missing[i]
		if accepted.update == nil {
			return fmt.Errorf("accepted predecessor %s has no state update", storage.FormatBlockRef(accepted.block))
		}
		cells, err := storage.PrepareStateUpdateCells(accepted.update)
		if err != nil {
			return fmt.Errorf("prepare state cells of accepted predecessor %s: %w", storage.FormatBlockRef(accepted.block), err)
		}

		key := storage.BlockKey(accepted.block)
		s.mu.Lock()
		// The kind stays as the ingest of the block recorded it. Without one the
		// entry only backs its successors and is not listed.
		pending := s.nonFinalPending[key]
		pending.block = accepted.block
		pending.cells = cells
		s.putNonfinalPendingLocked(key, pending)
		s.mu.Unlock()
	}

	return nil
}

func (s *Store) nonfinalReadyToPrepareLocked(key storage.BlockRootHash, block ton.BlockIDExt, meta *storage.BlockMeta, original storage.LiveBlockArtifacts, kind storage.LiveBlockNonfinalKind, keepWaiting bool) bool {
	if s.coveredByCurrentStateLocked(block) {
		s.deleteNonfinalWaitingLocked(key)
		return false
	}
	if !s.nonfinalPrevRefsReadyLocked(meta) {
		if keepWaiting {
			s.rememberNonfinalWaitingLocked(original, kind)
			s.trimNonfinalWaitingLocked()
		}
		return false
	}
	return true
}

// nonfinalStateUpdateReadyLocked is called before record preparation and again
// under the publish lock, because current and pending states may change between them.
func (s *Store) nonfinalStateUpdateReadyLocked(key storage.BlockRootHash, block ton.BlockIDExt, meta *storage.BlockMeta, update *cell.Cell, original storage.LiveBlockArtifacts, kind storage.LiveBlockNonfinalKind, keepWaiting bool) (bool, error) {
	if !s.nonfinalReadyToPrepareLocked(key, block, meta, original, kind, keepWaiting) {
		return false, nil
	}
	if update == nil {
		return true, nil
	}

	previous, err := s.nonfinalPreviousStatesLocked(meta)
	if errors.Is(err, storage.ErrNotFound) {
		if keepWaiting {
			s.rememberNonfinalWaitingLocked(original, kind)
			s.trimNonfinalWaitingLocked()
		}
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := nonfinalStateUpdateApplies(previous, update); err != nil {
		if keepWaiting {
			s.deleteNonfinalWaitingLocked(key)
		}
		return false, err
	}
	return true, nil
}

// NonfinalPendingShardBlocks lists the pending blocks that carry a final
// signature set. The second result is the candidates vector of
// liteServer.nonfinal.pendingShardBlocks. Unsigned candidates are not
// published, so it is always empty, as in the reference
// get_pending_shard_blocks_for_litequery.
func (s *Store) NonfinalPendingShardBlocks(filter *storage.ShardKey) ([]ton.BlockIDExt, []ton.BlockIDExt) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	signed := make([]ton.BlockIDExt, 0)
	for _, pending := range s.nonFinalPending {
		if filter != nil && (filter.Workchain != pending.block.Workchain || !sharddomain.Intersects(filter.Shard, pending.block.Shard)) {
			continue
		}
		if pending.kind&storage.LiveBlockNonfinalSigned != 0 {
			signed = append(signed, cloneBlockID(pending.block))
		}
	}
	sortBlockIDs(signed)

	return signed, nil
}

func validNonfinalKind(kind storage.LiveBlockNonfinalKind) bool {
	const allowed = storage.LiveBlockNonfinalSigned | storage.LiveBlockNonfinalNotarized
	return kind != 0 && kind&^allowed == 0
}

func nonfinalStateOnlyMeta(meta *storage.BlockMeta) *storage.BlockMeta {
	cloned := meta.Clone()
	if cloned == nil {
		return nil
	}

	const servedArtifactFlags = storage.BlockMetaHasServedFull |
		storage.BlockMetaServedFullIsLink |
		storage.BlockMetaHasBlockData |
		storage.BlockMetaHasProofBlock |
		storage.BlockMetaHasProofBlockLink |
		storage.BlockMetaHasProofKeyBlock |
		storage.BlockMetaHasProofKeyBlockLink

	cloned.Flags &^= servedArtifactFlags
	return cloned
}

func (s *Store) nonfinalTooFarAheadOfCurrentMaster(meta *storage.BlockMeta) bool {
	if meta == nil || meta.GenUTime == 0 {
		return false
	}

	s.mu.RLock()
	currentUTime := s.currentMasterUTimeLocked()
	s.mu.RUnlock()
	if currentUTime == 0 || meta.GenUTime < currentUTime {
		return false
	}
	return meta.GenUTime-currentUTime >= nonfinalMaxCurrentMasterUTimeLead
}

func (s *Store) currentMasterUTimeLocked() uint32 {
	if s.current == nil {
		return 0
	}
	if s.current.Masterchain.Parsed != nil {
		return s.current.Masterchain.Parsed.GenUTime
	}
	meta := s.metas[storage.BlockKey(s.current.Masterchain.Block)]
	if meta == nil {
		return 0
	}
	return meta.GenUTime
}

func (s *Store) nonfinalBlockCellLoader(block ton.BlockIDExt) cell.LazyCellLoader {
	var loader cell.LazyCellLoader
	loader = func(hash cell.Hash) (*cell.Cell, error) {
		return s.loadNonfinalCell(block, hash, loader)
	}
	return loader
}

func (s *Store) loadNonfinalCell(block ton.BlockIDExt, hash cell.Hash, loader cell.LazyCellLoader) (*cell.Cell, error) {
	s.mu.RLock()
	cached, err := s.nonfinalCellDataLocked(block, hash)
	base := s.nonFinalCellLoader
	s.mu.RUnlock()
	if err == nil {
		return nonfinalLazyCellRecord(hash, cached, loader)
	}
	if !errors.Is(err, storage.ErrNotFound) {
		return nil, err
	}
	if base == nil {
		return nil, cell.ErrLazyRefNotFound
	}
	return base(hash)
}

func (s *Store) nonfinalCellDataLocked(block ton.BlockIDExt, hash cell.Hash) ([]byte, error) {
	// A miss falls through to the regular state loader. Probe the cell
	// first so it need not also pay for a block-key lookup.
	if s.nonFinalSingle.Indexed() {
		if data := s.nonFinalSingle.Data(hash); len(data) > 0 {
			if _, ok := s.nonFinalOrderIndex[storage.BlockKey(block)]; ok {
				return data, nil
			}
		}
		return nil, storage.ErrNotFound
	}

	head := s.nonFinalCellIndex[nonfinalCellBucket(hash)]
	if head == nil {
		return nil, storage.ErrNotFound
	}
	idx, err := s.nonfinalOrderIndexLocked(storage.BlockKey(block))
	if err != nil {
		return nil, err
	}
	bestIdx := -1
	var data []byte
	for entry := head; entry != nil; entry = entry.next {
		pos := *entry.position
		if entry.record.Hash != hash || pos > idx || pos <= bestIdx {
			continue
		}
		bestIdx = pos
		data = entry.record.Data
		if pos == idx {
			break
		}
	}
	if data == nil {
		return nil, storage.ErrNotFound
	}
	return data, nil
}

func (s *Store) putNonfinalPendingLocked(key storage.BlockRootHash, pending liveNonfinalPending) {
	current, ok := s.nonFinalPending[key]
	if ok {
		s.removeNonfinalCellIndexLocked(key, current.cells)
	} else {
		if s.nonFinalSingle.Indexed() {
			s.addNonfinalCellIndexLocked(s.nonFinalOrder[0], s.nonFinalSingle)
			s.nonFinalSingle = storage.StateCellRecords{}
		}
		pos := len(s.nonFinalOrder)
		s.nonFinalOrderIndex[key] = &pos
		s.nonFinalOrder = append(s.nonFinalOrder, key)
	}
	s.nonFinalPending[key] = pending
	// The first pending update already has an immutable index. Share it
	// until another block actually requires cross-block resolution.
	if len(s.nonFinalOrder) == 1 && pending.cells.Indexed() {
		s.nonFinalSingle = pending.cells
	} else {
		s.addNonfinalCellIndexLocked(key, pending.cells)
	}
}

// addNonfinalCellIndexLocked indexes the records of one pending block without a
// dedupe: both producers of those records, PrepareStateUpdateCells and
// nonfinalSnapshotStateRecords, already emit each cell hash once.
func (s *Store) addNonfinalCellIndexLocked(key storage.BlockRootHash, records storage.StateCellRecords) {
	n := records.Len()
	if n == 0 {
		return
	}

	if s.nonFinalCellIndex == nil {
		s.nonFinalCellIndex = make(map[uint64]*liveNonfinalCellIndexEntry, n)
	}
	position := s.nonFinalOrderIndex[key]
	entries := make([]liveNonfinalCellIndexEntry, n)
	var chunks [1][]storage.EncodedCellRecord
	for _, chunk := range records.AppendChunks(chunks[:0]) {
		for i := range chunk {
			r := &chunk[i]
			if len(r.Data) == 0 {
				continue
			}
			bucket := nonfinalCellBucket(r.Hash)
			entries[0] = liveNonfinalCellIndexEntry{position: position, record: r, next: s.nonFinalCellIndex[bucket]}
			s.nonFinalCellIndex[bucket] = &entries[0]
			entries = entries[1:]
		}
	}
	if n > 8192 || len(s.nonFinalCellIndex) > 8192 {
		s.nonFinalIndexLarge = true
	}
}

func (s *Store) removeNonfinalCellIndexLocked(key storage.BlockRootHash, records storage.StateCellRecords) {
	if len(s.nonFinalPending) == 1 {
		s.nonFinalSingle = storage.StateCellRecords{}
		if s.nonFinalIndexLarge {
			s.nonFinalCellIndex = nil
			s.nonFinalIndexLarge = false
		} else {
			// Reuse a small table across adjacent blocks.
			clear(s.nonFinalCellIndex)
		}
		return
	}
	if records.Empty() || len(s.nonFinalCellIndex) == 0 {
		return
	}

	position := s.nonFinalOrderIndex[key]
	var chunks [1][]storage.EncodedCellRecord
	for _, chunk := range records.AppendChunks(chunks[:0]) {
		for i := range chunk {
			r := &chunk[i]
			if len(r.Data) == 0 {
				continue
			}
			bucket := nonfinalCellBucket(r.Hash)
			var prev *liveNonfinalCellIndexEntry
			for entry := s.nonFinalCellIndex[bucket]; entry != nil; entry = entry.next {
				if entry.position == position && entry.record == r {
					switch {
					case prev != nil:
						prev.next = entry.next
					case entry.next != nil:
						s.nonFinalCellIndex[bucket] = entry.next
					default:
						delete(s.nonFinalCellIndex, bucket)
					}
					break
				}
				prev = entry
			}
		}
	}
}

func (s *Store) nonfinalOrderIndexLocked(key storage.BlockRootHash) (int, error) {
	idx, ok := s.nonFinalOrderIndex[key]
	if !ok {
		return 0, storage.ErrNotFound
	}
	return *idx, nil
}

func (s *Store) nonfinalPrevRefsReadyLocked(meta *storage.BlockMeta) bool {
	if meta == nil || len(meta.PrevRefs) == 0 {
		return false
	}

	for _, prev := range meta.PrevRefs {
		if !s.nonfinalBlockStateReadyLocked(prev) {
			return false
		}
	}
	return true
}

func (s *Store) nonfinalBlockStateReadyLocked(block ton.BlockIDExt) bool {
	key, ok := liveBlockLookupKeyFromBlock(block)
	if ok {
		if state, exists := s.states[key]; exists && blockIDEqual(state.Block, block) && state.Cell != nil {
			return true
		}
	}
	return currentBlockStateReady(s.pendingCurrent, block) || currentBlockStateReady(s.current, block)
}

func currentBlockStateReady(current *storage.CurrentState, block ton.BlockIDExt) bool {
	if current == nil {
		return false
	}
	if blockIDEqual(current.Masterchain.Block, block) {
		return current.Masterchain.Cell != nil
	}
	shard, ok := current.Shards[storage.ShardKeyFromBlock(block)]
	return ok && blockIDEqual(shard.Block, block) && shard.Cell != nil
}

func (s *Store) nonfinalPreviousStatesLocked(meta *storage.BlockMeta) ([]*storage.BlockState, error) {
	if meta == nil || len(meta.PrevRefs) == 0 {
		return nil, storage.ErrNotFound
	}

	previous := make([]*storage.BlockState, 0, len(meta.PrevRefs))
	for _, prev := range meta.PrevRefs {
		state, err := s.nonfinalBlockStateLocked(prev)
		if err != nil {
			return nil, err
		}
		if state.Cell == nil {
			return nil, storage.ErrNotFound
		}
		previous = append(previous, state)
	}
	return previous, nil
}

func (s *Store) nonfinalBlockStateLocked(block ton.BlockIDExt) (*storage.BlockState, error) {
	key, ok := liveBlockLookupKeyFromBlock(block)
	if ok {
		if state, exists := s.states[key]; exists && blockIDEqual(state.Block, block) {
			return storage.CloneBlockState(&state), nil
		}
	}
	if state := blockStateFromCurrent(s.pendingCurrent, block); state != nil {
		return state, nil
	}
	if state := blockStateFromCurrent(s.current, block); state != nil {
		return state, nil
	}
	return nil, storage.ErrNotFound
}

func (s *Store) rememberNonfinalWaitingLocked(artifacts storage.LiveBlockArtifacts, kind storage.LiveBlockNonfinalKind) {
	key := storage.BlockKey(artifacts.Block)
	waiting := s.nonFinalWaiting[key]
	waiting.artifacts = cloneLiveBlockArtifacts(artifacts)
	waiting.kind |= kind
	s.nonFinalWaiting[key] = waiting
}

func (s *Store) deleteNonfinalWaiting(block ton.BlockIDExt) {
	key := storage.BlockKey(block)

	s.mu.Lock()
	s.deleteNonfinalWaitingLocked(key)
	s.mu.Unlock()
}

func (s *Store) deleteNonfinalWaitingLocked(key storage.BlockRootHash) {
	delete(s.nonFinalWaiting, key)
}

func (s *Store) trimNonfinalWaitingLocked() {
	if s.nonFinalCache < 0 || len(s.nonFinalWaiting) <= s.nonFinalCache {
		return
	}

	for len(s.nonFinalWaiting) > s.nonFinalCache {
		var evictKey storage.BlockRootHash
		var evictBlock ton.BlockIDExt
		first := true
		for key, waiting := range s.nonFinalWaiting {
			block := waiting.artifacts.Block
			if first || nonfinalEvictLess(block, evictBlock) {
				evictKey = key
				evictBlock = block
				first = false
			}
		}
		if first {
			return
		}
		delete(s.nonFinalWaiting, evictKey)
	}
}

func (s *Store) nonfinalWaitingSnapshot() []liveNonfinalWaitingSnapshot {
	s.mu.RLock()
	out := make([]liveNonfinalWaitingSnapshot, 0, len(s.nonFinalWaiting))
	for _, waiting := range s.nonFinalWaiting {
		out = append(out, liveNonfinalWaitingSnapshot(waiting))
	}
	s.mu.RUnlock()

	sort.Slice(out, func(i, j int) bool {
		return nonfinalEvictLess(out[i].artifacts.Block, out[j].artifacts.Block)
	})
	return out
}

func (s *Store) nonfinalWaitingLen() int {
	s.mu.RLock()
	n := len(s.nonFinalWaiting)
	s.mu.RUnlock()
	return n
}

func (s *Store) promoteNonfinalWaiting() {
	for {
		waiting := s.nonfinalWaitingSnapshot()
		if len(waiting) == 0 {
			return
		}

		progress := false
		for _, item := range waiting {
			published, err := s.publishNonfinalBlockArtifacts(item.artifacts, item.kind, false)
			if err != nil {
				s.deleteNonfinalWaiting(item.artifacts.Block)
				continue
			}
			if published {
				progress = true
			}
		}
		if !progress && s.nonfinalWaitingLen() >= len(waiting) {
			return
		}
	}
}

func (s *Store) cleanupNonfinalPendingLocked() {
	if s.current == nil {
		return
	}

	for key, pending := range s.nonFinalPending {
		if !s.coveredByCurrentStateLocked(pending.block) {
			continue
		}
		s.deleteNonfinalBlockLocked(key, pending.block)
	}
	for key, waiting := range s.nonFinalWaiting {
		if !s.coveredByCurrentStateLocked(waiting.artifacts.Block) {
			continue
		}
		delete(s.nonFinalWaiting, key)
	}
	s.dropNonfinalGapsLocked()
}

func (s *Store) trimNonfinalPendingLocked() {
	if s.nonFinalCache < 0 || len(s.nonFinalPending) <= s.nonFinalCache {
		return
	}

	for len(s.nonFinalPending) > s.nonFinalCache && len(s.nonFinalOrder) > 0 {
		key := s.nonFinalOrder[0]
		pending := s.nonFinalPending[key]
		s.deleteNonfinalBlockLocked(key, pending.block)
	}
	s.dropNonfinalGapsLocked()
}

func (s *Store) deleteNonfinalBlockLocked(key storage.BlockRootHash, block ton.BlockIDExt) {
	s.deleteNonfinalPendingLocked(key)
	if s.currentRefersToBlockLocked(block) {
		return
	}
	liveKey := storage.BlockKey(block)
	cached := s.blocks[liveKey]
	if cached == nil {
		return
	}
	// The same ownership rule dropAcceptedStateLocked applies: the release takes
	// the live block only while the non-final publication still owns it. The sync
	// pipeline publishes its own copy of every block it applies, unflushed until
	// the checkpoint, before one masterchain block moves the applied current state
	// past the block without naming it; deleting that copy here left the store
	// unable to answer for the block until the flush. The non-final path can also
	// hold a listing entry for a block it never published — see the already
	// published branch of publishNonfinalBlockArtifacts — and releasing that entry must
	// release only the entry.
	if !cached.nonfinalOwner {
		return
	}
	s.deleteLiveBlockLocked(liveKey, cached, liveBlockKind(cached.id))
}

// publishedStateLocked reports that a producer other than the non-final path has
// already published this exact block with its state cells, so the store holds a
// materialization a non-final rebuild could only duplicate.
func (s *Store) publishedStateLocked(key storage.BlockRootHash, block ton.BlockIDExt) bool {
	cached := s.blocks[key]
	if cached == nil || cached.nonfinalOwner {
		return false
	}
	stateKey, ok := liveBlockLookupKeyFromBlock(block)
	if !ok {
		return false
	}
	state, ok := s.states[stateKey]

	return ok && state.Cell != nil && blockIDEqual(state.Block, block)
}

func (s *Store) deleteNonfinalPendingLocked(key storage.BlockRootHash) {
	pending, ok := s.nonFinalPending[key]
	if !ok {
		return
	}
	s.removeNonfinalCellIndexLocked(key, pending.cells)
	delete(s.nonFinalPending, key)

	idx := *s.nonFinalOrderIndex[key]
	delete(s.nonFinalOrderIndex, key)

	copy(s.nonFinalOrder[idx:], s.nonFinalOrder[idx+1:])
	s.nonFinalOrder[len(s.nonFinalOrder)-1] = storage.BlockRootHash{}
	s.nonFinalOrder = s.nonFinalOrder[:len(s.nonFinalOrder)-1]
	for i := idx; i < len(s.nonFinalOrder); i++ {
		*s.nonFinalOrderIndex[s.nonFinalOrder[i]] = i
	}
}

func (s *Store) dropNonfinalGapsLocked() {
	for {
		dropped := false
		for key, pending := range s.nonFinalPending {
			meta := s.metas[storage.BlockKey(pending.block)]
			if s.nonfinalPrevRefsReadyLocked(meta) {
				continue
			}
			s.deleteNonfinalBlockLocked(key, pending.block)
			dropped = true
		}
		if !dropped {
			return
		}
	}
}

// coveredByCurrentStateLocked reports whether the applied current state has
// reached or passed this block, which is the release condition for every
// speculative publication: the non-final cache and the accepted-state cache
// both use it, because both exist only until the ordinary pipeline gets there.
func (s *Store) coveredByCurrentStateLocked(block ton.BlockIDExt) bool {
	if s.current == nil {
		return false
	}
	if block.Workchain == masterchainID && block.Shard == masterchainShard {
		return s.current.Masterchain.Block.SeqNo >= block.SeqNo
	}

	key := storage.ShardKeyFromBlock(block)
	for _, shard := range s.current.Shards {
		shardKey := storage.ShardKeyFromBlock(shard.Block)
		if key.Workchain != shardKey.Workchain || !sharddomain.Intersects(key.Shard, shardKey.Shard) {
			continue
		}
		if shard.Block.SeqNo >= block.SeqNo {
			return true
		}
	}
	return false
}

func sortBlockIDs(blocks []ton.BlockIDExt) {
	sort.Slice(blocks, func(i, j int) bool {
		return blockIDLess(blocks[i], blocks[j])
	})
}

func nonfinalEvictLess(left, right ton.BlockIDExt) bool {
	if left.SeqNo != right.SeqNo {
		return left.SeqNo < right.SeqNo
	}
	return blockIDLess(left, right)
}

func blockIDLess(left, right ton.BlockIDExt) bool {
	if left.Workchain != right.Workchain {
		return left.Workchain < right.Workchain
	}
	if left.Shard != right.Shard {
		return left.Shard < right.Shard
	}
	if left.SeqNo != right.SeqNo {
		return left.SeqNo < right.SeqNo
	}
	if cmp := bytes.Compare(left.RootHash, right.RootHash); cmp != 0 {
		return cmp < 0
	}
	return bytes.Compare(left.FileHash, right.FileHash) < 0
}
