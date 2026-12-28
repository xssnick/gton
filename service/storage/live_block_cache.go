package storage

import (
	"bytes"
	"container/heap"
	"context"
	"sync"
	"sync/atomic"
	"weak"

	"github.com/xssnick/gton/service/shard"

	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

const (
	DefaultLiveBlockCacheMaxBlocks = 8192
	DefaultLiveBlockCacheMaxBytes  = 512 << 20
)

// LiveBlockCache keeps recently published block artifacts in memory. Reads are
// lock-free: publications are immutable once stored, publishers replace them
// wholesale under publishMu, and eviction runs in publish order (blocks age out
// naturally, so FIFO matches the access pattern without touching on reads).
// The eviction heaps contain only removable entries: pinned checkpoint blocks
// never get scanned when the cache temporarily grows beyond its soft limit.
// All removable entries are bounded by count. Flushed entries are also bounded
// by the bytes of their block data and proofs: blocks re-read from packages
// stay cached until pushed out, and a count bound alone lets large blocks hold
// gigabytes. Transient entries are not byte bounded: their proofs are not
// stored until registration, so byte pressure from history reads must not push
// them out. Pinned bytes are not counted, a checkpoint flush releases them.
type LiveBlockCache struct {
	max      int
	maxBytes int64

	blocks     sync.Map // BlockRootHash -> *LiveBlockCacheBlock
	nextBlocks sync.Map // BlockRootHash of prev -> liveBlockCacheNext

	publishMu    sync.Mutex
	nextOrder    uint64
	entries      map[BlockRootHash]*liveBlockCacheEvictionEntry
	evictable    liveBlockCacheEvictionHeap // transient and empty entries
	flushed      liveBlockCacheEvictionHeap // entries whose artifacts are stored
	flushedBytes int64
	prevKeys     map[BlockRootHash][]BlockRootHash // BlockRootHash of next -> prev keys pointing at it
}

type liveBlockCacheEvictionEntry struct {
	key       BlockRootHash
	order     uint64
	bytes     int64                       // block data and proof bytes of the stored block
	heap      *liveBlockCacheEvictionHeap // nil while the block is pinned
	heapIndex int
}

type liveBlockCacheEvictionHeap []*liveBlockCacheEvictionEntry

func (h liveBlockCacheEvictionHeap) Len() int {
	return len(h)
}

func (h liveBlockCacheEvictionHeap) Less(i, j int) bool {
	return h[i].order < h[j].order
}

func (h liveBlockCacheEvictionHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].heapIndex = i
	h[j].heapIndex = j
}

func (h *liveBlockCacheEvictionHeap) Push(value any) {
	entry := value.(*liveBlockCacheEvictionEntry)
	entry.heapIndex = len(*h)
	*h = append(*h, entry)
}

func (h *liveBlockCacheEvictionHeap) Pop() any {
	old := *h
	last := len(old) - 1
	entry := old[last]
	old[last] = nil
	entry.heapIndex = -1
	*h = old[:last]
	return entry
}

type LiveBlockCacheBlock struct {
	liveBlockPublication
	activity atomic.Pointer[liveBlockActivityMemo]
}

// Most archive entries are evicted before anybody asks for status. Keep
// their publication small. Only verified roots and queries need this memo.
type liveBlockActivityMemo struct {
	root  weak.Pointer[cell.Cell]
	once  sync.Once
	value LiveBlockActivity
}

func (b *LiveBlockCacheBlock) rootHint() weak.Pointer[cell.Cell] {
	if m := b.activity.Load(); m != nil {
		return m.root
	}
	return weak.Pointer[cell.Cell]{}
}

// Only the immutable publication is copied by writers. Each replacement
// gets a fresh calculation, including metadata-only and proof-only changes.
type liveBlockPublication struct {
	id              ton.BlockIDExt
	data            []byte
	meta            *BlockMeta
	proofs          map[ServedProofKind][]byte
	artifactFlushed bool
	transient       bool
}

type liveBlockCacheNext struct {
	prev ton.BlockIDExt
	next ton.BlockIDExt
}

type LiveBlockCacheArtifacts struct {
	// VerifiedRoot is the optional, already checked root of BlockData.
	// Status may reuse it while another owner keeps it alive.
	VerifiedRoot    *cell.Cell
	Block           ton.BlockIDExt
	BlockData       []byte
	Meta            *BlockMeta
	Proofs          []LiveBlockProofArtifact
	ArtifactFlushed bool
	// Transient artifacts may be evicted before a flush. Use this for accepted
	// shard blocks awaiting masterchain registration: they may never be applied.
	Transient bool
}

type CachedBlockData struct {
	Data            []byte
	ArtifactFlushed bool
}

func NewLiveBlockCache(max int, maxBytes int64) *LiveBlockCache {
	return &LiveBlockCache{
		max:      max,
		maxBytes: maxBytes,
		entries:  map[BlockRootHash]*liveBlockCacheEvictionEntry{},
		prevKeys: map[BlockRootHash][]BlockRootHash{},
	}
}

func (c *LiveBlockCache) PublishLiveBlockArtifacts(artifacts LiveBlockCacheArtifacts) error {
	if err := ValidateBlockIDHashes(artifacts.Block); err != nil {
		return err
	}

	key := BlockKey(artifacts.Block)
	incomingMeta := artifacts.Meta.Clone()
	if incomingMeta != nil {
		incomingMeta.ID = artifacts.Block
	}
	incomingProofs := liveBlockCacheProofs(artifacts.Proofs)

	root := artifacts.VerifiedRoot
	var hint weak.Pointer[cell.Cell]
	if len(artifacts.BlockData) > 0 && root != nil && !root.IsLazy() && !root.IsVirtualized() && root.Trace() == nil {
		hint = weak.Make(root)
	}

	c.publishMu.Lock()
	defer c.publishMu.Unlock()

	block := &LiveBlockCacheBlock{liveBlockPublication: liveBlockPublication{
		id:        artifacts.Block,
		transient: artifacts.Transient,
	}}
	entry := c.entries[key]
	if entry != nil {
		loaded, _ := c.blocks.Load(key)
		old := loaded.(*LiveBlockCacheBlock)
		block.liveBlockPublication = old.liveBlockPublication
		if len(artifacts.BlockData) == 0 {
			hint = old.rootHint()
		}
		block.transient = block.transient && artifacts.Transient
	}
	block.artifactFlushed = block.artifactFlushed || artifacts.ArtifactFlushed
	if len(artifacts.BlockData) > 0 {
		block.data = artifacts.BlockData
	}

	if hint != (weak.Pointer[cell.Cell]{}) {
		block.activity.Store(&liveBlockActivityMemo{root: hint})
	}

	if incomingMeta != nil {
		// The incoming copy already belongs to this publication.
		if block.meta == nil {
			block.meta = incomingMeta
		} else {
			block.meta = MergeBlockMeta(block.meta, incomingMeta)
			block.meta.ID = artifacts.Block
		}
	}
	if len(incomingProofs) > 0 {
		for kind, data := range block.proofs {
			if _, replaced := incomingProofs[kind]; !replaced {
				incomingProofs[kind] = data
			}
		}
		block.proofs = incomingProofs
	}

	c.blocks.Store(key, block)
	if entry == nil {
		entry = &liveBlockCacheEvictionEntry{
			key:       key,
			order:     c.nextOrder,
			heapIndex: -1,
		}
		c.nextOrder++
		c.entries[key] = entry
	}
	target := c.evictionHeap(block)
	if entry.heap == &c.flushed {
		c.flushedBytes -= entry.bytes
	}
	if entry.heap != target {
		if entry.heap != nil {
			heap.Remove(entry.heap, entry.heapIndex)
		}
		entry.heap = target
		if target != nil {
			heap.Push(target, entry)
		}
	}
	entry.bytes = liveBlockCacheBlockBytes(block)
	if target == &c.flushed {
		c.flushedBytes += entry.bytes
	}
	if block.meta != nil {
		for _, prev := range block.meta.PrevRefs {
			c.setNextBlockLocked(prev, artifacts.Block)
		}
	}

	c.evictLocked()
	return nil
}

func liveBlockCacheProofs(proofs []LiveBlockProofArtifact) map[ServedProofKind][]byte {
	if len(proofs) == 0 {
		return nil
	}

	copied := make(map[ServedProofKind][]byte, len(proofs))
	for _, proof := range proofs {
		if len(proof.Data) == 0 {
			continue
		}
		copied[proof.Kind] = proof.Data
	}
	if len(copied) == 0 {
		return nil
	}
	return copied
}

func (c *LiveBlockCache) BlockFull(_ context.Context, block ton.BlockIDExt) (*ServedBlockFull, error) {
	cached, kind, err := c.cachedBlockFull(block)
	if err != nil {
		return nil, err
	}
	return &ServedBlockFull{
		ID:     cached.id,
		Block:  cached.data,
		Proof:  cached.proofs[kind],
		Meta:   cached.meta.Clone(),
		IsLink: kind == ServedProofBlockLink || kind == ServedProofKeyBlockLink,
	}, nil
}

func (c *LiveBlockCache) NextBlockFull(ctx context.Context, prev ton.BlockIDExt) (*ServedBlockFull, error) {
	next, err := c.nextBlock(prev)
	if err != nil {
		return nil, err
	}
	return c.BlockFull(ctx, next)
}

func (c *LiveBlockCache) BlockMeta(_ context.Context, block ton.BlockIDExt) (*BlockMeta, error) {
	cached, blockErr := c.cachedBlock(block)
	next, nextErr := c.nextBlock(block)
	if blockErr != nil && nextErr != nil {
		return nil, ErrNotFound
	}

	meta := &BlockMeta{ID: block}
	if cached != nil {
		meta.ID = cached.id
		meta = MergeBlockMeta(meta, cached.meta)

		if len(cached.data) > 0 {
			meta.Mark(BlockMetaHasBlockData)
		}
		for kind, proof := range cached.proofs {
			if len(proof) > 0 {
				meta.Mark(BlockMetaFlagForProof(kind))
			}
		}

		if len(cached.data) > 0 {
			if kind, err := liveBlockCacheProofKind(cached); err == nil {
				meta.Mark(BlockMetaHasServedFull)
				if kind == ServedProofBlockLink || kind == ServedProofKeyBlockLink {
					meta.Mark(BlockMetaServedFullIsLink)
				}
			}
		}
	}
	if nextErr == nil {
		meta.NextRefs = []ton.BlockIDExt{next}
	}

	return meta, nil
}

// LiveBlockActivity is the best-effort data needed for node status.
// A zero count is meaningful only if HasTransactions is set.
type LiveBlockActivity struct {
	GenUTime        uint32
	Transactions    uint32
	HasTransactions bool
}

// BlockActivity computes time and count from one immutable publication.
// Readers of the same block share the result, never a parsed BOC or an error
// referring to it. No publication lock is held during decoding.
func (c *LiveBlockCache) BlockActivity(id ton.BlockIDExt) (LiveBlockActivity, error) {
	entry, err := c.cachedBlock(id)
	if err != nil || len(entry.data) == 0 {
		return LiveBlockActivity{}, ErrNotFound
	}

	memo := entry.activity.Load()
	if memo == nil {
		memo = &liveBlockActivityMemo{}
		if !entry.activity.CompareAndSwap(nil, memo) {
			memo = entry.activity.Load()
		}
	}

	memo.once.Do(func() { memo.value = entry.readActivity(memo.root.Value()) })
	return memo.value, nil
}

func (b *LiveBlockCacheBlock) readActivity(root *cell.Cell) LiveBlockActivity {
	// Cached metadata is authoritative only for a complete block with a
	// proof, and stays useful even when counting fails. For data-only
	// entries derive both values from the same parse.
	var a LiveBlockActivity
	_, proofErr := liveBlockCacheProofKind(b)
	full := proofErr == nil && b.meta != nil
	if full {
		a.GenUTime = b.meta.GenUTime
	}

	// A weak root may already have been reclaimed. Decode the immutable
	// bytes once for this publication in that case.
	if root == nil || root.HashKey() != cell.Hash(b.id.RootHash) {
		var err error
		root, err = cell.FromBOCWithOptions(b.data, cell.BOCParseOptions{NoCopyPayload: true})
		if err != nil {
			return a
		}
	}

	parsed, err := ParseVerifiedBlockCell(b.id, root)
	if err != nil {
		return a
	}
	if !full {
		meta, err := BuildBlockMetaFromParsedBlock(b.id, parsed)
		if err != nil {
			return a
		}
		a.GenUTime = meta.GenUTime
	}
	if n, err := BlockTransactionCountFromParsed(b.id, parsed); err == nil {
		a.Transactions = n
		a.HasTransactions = true
	}
	return a
}

func (c *LiveBlockCache) BlockData(ctx context.Context, block ton.BlockIDExt) ([]byte, error) {
	cached, err := c.CachedBlockData(ctx, block)
	if err != nil {
		return nil, err
	}
	return cached.Data, nil
}

func (c *LiveBlockCache) CachedBlockData(_ context.Context, block ton.BlockIDExt) (CachedBlockData, error) {
	cached, err := c.cachedBlock(block)
	if err != nil || len(cached.data) == 0 {
		return CachedBlockData{}, ErrNotFound
	}
	return CachedBlockData{
		Data:            cached.data,
		ArtifactFlushed: cached.artifactFlushed,
	}, nil
}

func (c *LiveBlockCache) HasBlockData(block ton.BlockIDExt) bool {
	cached, err := c.cachedBlock(block)
	return err == nil && len(cached.data) > 0
}

func (c *LiveBlockCache) BlockProof(_ context.Context, kind ServedProofKind, block ton.BlockIDExt) ([]byte, error) {
	cached, err := c.cachedBlock(block)
	if err != nil {
		return nil, err
	}
	proof := cached.proofs[kind]
	if len(proof) == 0 {
		return nil, ErrNotFound
	}
	return proof, nil
}

func (c *LiveBlockCache) MarkBlockFlushed(block ton.BlockIDExt) {
	if !BlockIDHashesKnown(block) {
		return
	}

	key := BlockKey(block)
	c.publishMu.Lock()
	c.deleteBlockLocked(key)
	c.publishMu.Unlock()
}

func (c *LiveBlockCache) cachedBlock(block ton.BlockIDExt) (*LiveBlockCacheBlock, error) {
	loaded, ok := c.blocks.Load(BlockKey(block))
	if !ok {
		return nil, ErrNotFound
	}
	cached := loaded.(*LiveBlockCacheBlock)
	if !blockIDMatchesRootKey(cached.id, block) {
		return nil, ErrNotFound
	}
	return cached, nil
}

func (c *LiveBlockCache) cachedBlockFull(block ton.BlockIDExt) (*LiveBlockCacheBlock, ServedProofKind, error) {
	cached, err := c.cachedBlock(block)
	if err != nil || len(cached.data) == 0 {
		return nil, "", ErrNotFound
	}

	kind, err := liveBlockCacheProofKind(cached)
	if err != nil {
		return nil, "", err
	}
	return cached, kind, nil
}

func liveBlockCacheProofKind(block *LiveBlockCacheBlock) (ServedProofKind, error) {
	for _, kind := range ProofCandidates(block.meta) {
		if len(block.proofs[kind]) > 0 {
			return kind, nil
		}
	}

	for _, kind := range []ServedProofKind{
		ServedProofBlock,
		ServedProofKeyBlock,
		ServedProofBlockLink,
		ServedProofKeyBlockLink,
	} {
		if len(block.proofs[kind]) > 0 {
			return kind, nil
		}
	}
	return "", ErrNotFound
}

func (c *LiveBlockCache) nextBlock(prev ton.BlockIDExt) (ton.BlockIDExt, error) {
	loaded, ok := c.nextBlocks.Load(BlockKey(prev))
	if !ok {
		return ton.BlockIDExt{}, ErrNotFound
	}
	cached := loaded.(liveBlockCacheNext)
	if !blockIDMatchesRootKey(cached.prev, prev) {
		return ton.BlockIDExt{}, ErrNotFound
	}
	return cached.next, nil
}

func (c *LiveBlockCache) setNextBlockLocked(prev ton.BlockIDExt, next ton.BlockIDExt) {
	key := BlockKey(prev)
	selected := next
	if loaded, ok := c.nextBlocks.Load(key); ok {
		cached := loaded.(liveBlockCacheNext)
		if !blockIDMatchesRootKey(cached.prev, prev) {
			return
		}
		current := cached.next
		if current.Equals(&next) {
			return
		}

		chosen, ok := selectLiveBlockCacheSplitNext(prev, current, next)
		if !ok || chosen.Equals(&current) {
			return
		}
		selected = chosen
	}

	c.nextBlocks.Store(key, liveBlockCacheNext{prev: prev, next: selected})
	nextKey := BlockKey(selected)
	c.prevKeys[nextKey] = append(c.prevKeys[nextKey], key)
}

func blockIDMatchesRootKey(cached, requested ton.BlockIDExt) bool {
	return cached.Workchain == requested.Workchain &&
		cached.Shard == requested.Shard &&
		cached.SeqNo == requested.SeqNo &&
		len(cached.RootHash) == 32 && len(requested.RootHash) == 32 &&
		bytes.Equal(cached.FileHash, requested.FileHash)
}

func selectLiveBlockCacheSplitNext(prev ton.BlockIDExt, current ton.BlockIDExt, next ton.BlockIDExt) (ton.BlockIDExt, bool) {
	if prev.Workchain == -1 || current.Workchain != prev.Workchain || next.Workchain != prev.Workchain {
		return ton.BlockIDExt{}, false
	}
	if prev.SeqNo == ^uint32(0) || current.SeqNo != prev.SeqNo+1 || next.SeqNo != prev.SeqNo+1 {
		return ton.BlockIDExt{}, false
	}
	if current.Shard == next.Shard {
		return ton.BlockIDExt{}, false
	}

	left, err := shard.Child(prev.Shard, true)
	if err != nil {
		return ton.BlockIDExt{}, false
	}
	if current.Shard == left {
		return current, true
	}
	if next.Shard == left {
		return next, true
	}
	return ton.BlockIDExt{}, false
}

func (c *LiveBlockCache) evictLocked() {
	for c.flushedBytes > c.maxBytes {
		c.deleteBlockLocked(c.flushed[0].key)
	}

	for len(c.entries) > c.max && len(c.evictable)+len(c.flushed) > 0 {
		oldest := c.evictable
		if len(oldest) == 0 || len(c.flushed) > 0 && c.flushed[0].order < oldest[0].order {
			oldest = c.flushed
		}
		c.deleteBlockLocked(oldest[0].key)
	}
}

// evictionHeap returns the heap block may be evicted from, nil while it is
// pinned until a checkpoint flush.
func (c *LiveBlockCache) evictionHeap(block *LiveBlockCacheBlock) *liveBlockCacheEvictionHeap {
	if block.artifactFlushed {
		return &c.flushed
	}
	if block.transient || len(block.data) == 0 && len(block.proofs) == 0 {
		return &c.evictable
	}
	return nil
}

func liveBlockCacheBlockBytes(block *LiveBlockCacheBlock) int64 {
	size := int64(len(block.data))
	for _, proof := range block.proofs {
		size += int64(len(proof))
	}
	return size
}

func (c *LiveBlockCache) deleteBlockLocked(key BlockRootHash) {
	if entry := c.entries[key]; entry != nil {
		if entry.heap == &c.flushed {
			c.flushedBytes -= entry.bytes
		}
		if entry.heap != nil {
			heap.Remove(entry.heap, entry.heapIndex)
		}
		delete(c.entries, key)
	}
	c.blocks.Delete(key)

	for _, prev := range c.prevKeys[key] {
		if loaded, ok := c.nextBlocks.Load(prev); ok && BlockKey(loaded.(liveBlockCacheNext).next) == key {
			c.nextBlocks.Delete(prev)
		}
	}
	delete(c.prevKeys, key)
}
