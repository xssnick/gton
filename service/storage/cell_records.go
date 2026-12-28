package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/bits"
	"math/rand/v2"
	"sync"

	"github.com/xssnick/tonutils-go/tvm/cell"
)

type CellRecord struct {
	Hash []byte
	D1   byte
	D2   byte
	Data []byte
	Refs []CellRefRecord
}

type EncodedCellRecord struct {
	Hash cell.Hash
	Data []byte
}

// StateCellRecords published by a builder are immutable. Index entries
// refer to the hashes in Records so callers must preserve their order.
type StateCellRecords struct {
	Records []EncodedCellRecord
	chunks  [][]EncodedCellRecord
	index   stateRecordIndex
	bytes   uint64
}

// StateCheckpointBlock is the metadata side of the checkpoint boundary. Writers
// flush checkpoint cells first, then commit state metadata/current; cells left
// orphaned by a crash before metadata commit are harmless and expected.
type StateCheckpointBlock struct {
	State    *BlockState
	Artifact *ServedBlockFull
	Links    []ServedBlockLink
}

type CellRefRecord struct {
	LevelMask byte
	Hashes    []byte
	Depths    []byte
}

const (
	encodedCellRecordCompactRefsFlag = 0x10
	encodedCellRecordHashSize        = 32
	encodedCellRecordDepthSize       = 2

	stateCellRecordArenaInitialSize  = 4 << 10
	stateCellRecordArenaMaxChunkSize = 64 << 10

	// Staged layers probe this index on each lookup. Keep probes short
	// since every collision requires reading a separate record.
	stateRecordSlotsPerEntry = 4
)

// The record array already owns every 32-byte key. An append-only table
// needs only the position plus one (zero means an empty slot). After build
// both arrays are immutable. Never accept a probe without a full hash match.
type stateRecordIndex []int

// Multiply-shift over a cell hash prefix with a per-process odd multiplier.
// Do not use a fixed, input-selectable set of low bits for the probe order.
var recordMultiplier = rand.Uint64() | 1

func recordBucket(hash *cell.Hash, mask int) int {
	v := binary.LittleEndian.Uint64(hash[:8])
	return int((v * recordMultiplier) >> bits.LeadingZeros64(uint64(mask)))
}

func (x stateRecordIndex) slot(records []EncodedCellRecord, hash *cell.Hash) int {
	mask := len(x) - 1
	i := recordBucket(hash, mask)
	for x[i] != 0 && records[x[i]-1].Hash != *hash {
		i = (i + 1) & mask
	}
	return i
}

type stateCellRecordBuilder struct {
	records       []EncodedCellRecord
	index         stateRecordIndex
	bytes         uint64
	arena         []byte
	nextArenaSize int
}

type encodedCellRecordRefLayout struct {
	slowRefs    byte
	compactRefs bool
}

// CellRecordEncoder caches the released cell-record wire layout for one cell
// so callers can reuse it across sizing and encoding without recomputing refs.
type CellRecordEncoder struct {
	d1     byte
	d2     byte
	size   int
	layout encodedCellRecordRefLayout
}

type stateCellRecordRef struct {
	cell    stateCellRecordView
	logical stateCellRecordView
}

type stateCellRecordRefs struct {
	items [4]stateCellRecordRef
	count int
}

func NewStateCellRecords(records []EncodedCellRecord) StateCellRecords {
	result := StateCellRecords{
		Records: records,
	}
	for _, record := range records {
		result.bytes += uint64(len(record.Data))
	}
	return result
}

func NewStateCellRecordChunks(chunks [][]EncodedCellRecord, bytes uint64) StateCellRecords {
	return StateCellRecords{
		chunks: chunks,
		bytes:  bytes,
	}
}

func (r StateCellRecords) Len() int {
	total := len(r.Records)
	for _, chunk := range r.chunks {
		total += len(chunk)
	}
	return total
}

func (r StateCellRecords) Empty() bool {
	return r.Len() == 0
}

func (r StateCellRecords) ByteSize() uint64 {
	if r.bytes != 0 {
		return r.bytes
	}

	var total uint64
	for _, record := range r.Records {
		total += uint64(len(record.Data))
	}
	for _, chunk := range r.chunks {
		for _, record := range chunk {
			total += uint64(len(record.Data))
		}
	}
	return total
}

func (r StateCellRecords) Data(hash cell.Hash) []byte {
	if r.index != nil {
		p := r.index[r.index.slot(r.Records, &hash)]
		if p == 0 {
			return nil
		}
		return r.Records[p-1].Data
	}

	for _, record := range r.Records {
		if record.Hash == hash {
			return record.Data
		}
	}
	for _, chunk := range r.chunks {
		for _, record := range chunk {
			if record.Hash == hash {
				return record.Data
			}
		}
	}
	return nil
}

func (r StateCellRecords) Has(hash cell.Hash) bool {
	return len(r.Data(hash)) > 0
}

// Indexed reports whether lookups resolve through the builder's prebuilt hash
// index rather than a linear scan, so overlays can reuse this set as an O(1)
// lookup layer without rebuilding an index of their own.
func (r StateCellRecords) Indexed() bool {
	return r.index != nil
}

// IndexOf returns the position of a hash in Records through that same index.
// It reports false for sets built without one, which have no stable positions
// to hand out.
func (r StateCellRecords) IndexOf(hash cell.Hash) (int, bool) {
	if r.index == nil {
		return 0, false
	}

	p := r.index[r.index.slot(r.Records, &hash)]
	if p == 0 {
		return 0, false
	}
	return p - 1, true
}

func (r StateCellRecords) AppendTo(records []EncodedCellRecord) []EncodedCellRecord {
	records = append(records, r.Records...)
	for _, chunk := range r.chunks {
		records = append(records, chunk...)
	}
	return records
}

// AppendChunks exposes the existing record slices for batch writers that can
// consume immutable records without flattening them into another large slice.
func (r StateCellRecords) AppendChunks(chunks [][]EncodedCellRecord) [][]EncodedCellRecord {
	if len(r.Records) > 0 {
		chunks = append(chunks, r.Records)
	}
	chunks = append(chunks, r.chunks...)
	return chunks
}

func (r StateCellRecords) ForEach(fn func(EncodedCellRecord) error) error {
	for _, record := range r.Records {
		if err := fn(record); err != nil {
			return err
		}
	}
	for _, chunk := range r.chunks {
		for _, record := range chunk {
			if err := fn(record); err != nil {
				return err
			}
		}
	}
	return nil
}

// Grow the power-of-two index and reserve record storage together so the
// pointer-bearing prefix is copied only when the capacity doubles.
func (b *stateCellRecordBuilder) grow() {
	n := max(16, 2*len(b.records))
	if n > cap(b.records) {
		records := make([]EncodedCellRecord, len(b.records), n)
		copy(records, b.records)
		b.records = records
	}

	b.index = make(stateRecordIndex, n*stateRecordSlotsPerEntry)
	mask := len(b.index) - 1
	for i := range b.records {
		// Existing records have distinct hashes. Rehashing only needs to
		// locate the first empty slot.
		slot := recordBucket(&b.records[i].Hash, mask)
		for b.index[slot] != 0 {
			slot = (slot + 1) & mask
		}
		b.index[slot] = i + 1
	}
}

func (b *stateCellRecordBuilder) position(hash *cell.Hash) int {
	if len(b.records) >= len(b.index)/stateRecordSlotsPerEntry {
		b.grow()
	}
	return b.index.slot(b.records, hash)
}

// add is for the full-state walker, which has already deduplicated keys.
// The update walker instead reuses the slot from its own duplicate check.
func (b *stateCellRecordBuilder) add(record EncodedCellRecord) {
	if len(record.Data) == 0 {
		return
	}
	b.addAt(b.position(&record.Hash), record)
}

func (b *stateCellRecordBuilder) addAt(slot int, record EncodedCellRecord) {
	b.index[slot] = len(b.records) + 1
	b.records = append(b.records, record)
	b.bytes += uint64(len(record.Data))
}

func (b *stateCellRecordBuilder) alloc(size int) []byte {
	if size <= 0 {
		return nil
	}

	if cap(b.arena)-len(b.arena) < size {
		chunkSize := b.nextArenaSize
		if chunkSize == 0 {
			chunkSize = stateCellRecordArenaInitialSize
		}
		if chunkSize < size {
			chunkSize = size
		}
		// Independent chunks keep existing record data stable without copying
		// the entire encoded prefix every time the arena grows.
		b.arena = make([]byte, 0, chunkSize)

		nextArenaSize := chunkSize * 2
		if nextArenaSize > stateCellRecordArenaMaxChunkSize {
			nextArenaSize = stateCellRecordArenaMaxChunkSize
		}
		b.nextArenaSize = nextArenaSize
	}

	start := len(b.arena)
	end := start + size
	b.arena = b.arena[:end]
	return b.arena[start:end:end]
}

func (b *stateCellRecordBuilder) build() StateCellRecords {
	return StateCellRecords{
		Records: b.records,
		index:   b.index,
		bytes:   b.bytes,
	}
}

func (r *CellRecord) Clone() *CellRecord {
	if r == nil {
		return nil
	}
	cloned := &CellRecord{
		Hash: bytes.Clone(r.Hash),
		D1:   r.D1,
		D2:   r.D2,
		Data: bytes.Clone(r.Data),
		Refs: make([]CellRefRecord, len(r.Refs)),
	}
	for i := range r.Refs {
		cloned.Refs[i] = CellRefRecord{
			LevelMask: r.Refs[i].LevelMask,
			Hashes:    bytes.Clone(r.Refs[i].Hashes),
			Depths:    bytes.Clone(r.Refs[i].Depths),
		}
	}
	return cloned
}

func CellRecordFromCell(cl *cell.Cell) (*CellRecord, error) {
	if cl.IsLazy() {
		loader, err := cl.BeginParse()
		if err != nil {
			return nil, err
		}
		cl = loader.BaseCell()
	}

	cellBits := cl.BitsSize()
	refsCount := int(cl.RefsNum())
	d1, d2 := cellRecordDescriptorsForLevelMask(cl, cl.LevelMask(), refsCount, cellBits)
	data := cellRecordBody(cl, cellBits, int((cellBits+7)/8))
	hash := cl.HashKey()

	refs := make([]CellRefRecord, 0, refsCount)
	for i := 0; i < refsCount; i++ {
		ref, err := cl.PeekRef(i)
		if err != nil {
			return nil, err
		}
		refs = append(refs, cellRefRecordFromCell(ref))
	}

	return &CellRecord{
		Hash: bytes.Clone(hash[:]),
		D1:   d1,
		D2:   d2,
		Data: data,
		Refs: refs,
	}, nil
}

func CellRecordFromCellMetadata(cl *cell.Cell, meta cell.Metadata) (*CellRecord, error) {
	if cl.IsLazy() {
		loader, err := cl.BeginParse()
		if err != nil {
			return nil, err
		}
		cl = loader.BaseCell()
		meta = cl.GetMetadata()
	}

	cellBits := cl.BitsSize()

	d1, d2 := cellRecordDescriptorsForLevelMask(cl, meta.LevelMask, len(meta.Refs), cellBits)
	data := cellRecordBody(cl, cellBits, int((cellBits+7)/8))

	refs := make([]CellRefRecord, len(meta.Refs))
	for i, ref := range meta.Refs {
		record, err := cellRefRecordFromMetadata(ref)
		if err != nil {
			return nil, fmt.Errorf("ref %d: %w", i, err)
		}
		refs[i] = record
	}

	return &CellRecord{
		Hash: bytes.Clone(meta.Hash[:]),
		D1:   d1,
		D2:   d2,
		Data: data,
		Refs: refs,
	}, nil
}

func EncodeCellRecord(record *CellRecord) []byte {
	encoder := prepareCellRecordEncoder(record)
	encoded := make([]byte, encoder.EncodedLen())
	encoder.encodeRecordTo(encoded, record)
	return encoded
}

// PrepareCellRecordEncoder validates ordinary cell metadata and prepares a
// reusable encoder for the released persisted cell-record format.
func PrepareCellRecordEncoder(cl *cell.Cell, refs []cell.RefMetadata) (CellRecordEncoder, error) {
	return prepareCellRecordEncoderForLevelMask(cl, cl.LevelMask(), refs)
}

func prepareCellRecordEncoderForLevelMask(
	cl *cell.Cell,
	levelMask cell.LevelMask,
	refs []cell.RefMetadata,
) (CellRecordEncoder, error) {
	cellBits := cl.BitsSize()
	if cellBits > 1023 {
		return CellRecordEncoder{}, fmt.Errorf("cell bits length is too large: %d", cellBits)
	}
	if len(refs) > 4 {
		return CellRecordEncoder{}, fmt.Errorf("cell refs count is too large: %d", len(refs))
	}

	d1, d2 := cellRecordDescriptorsForLevelMask(cl, levelMask, len(refs), cellBits)
	layout, err := encodedCellRecordCompactMetadataRefLayout(refs)
	if err != nil {
		return CellRecordEncoder{}, err
	}
	return CellRecordEncoder{
		d1:     d1,
		d2:     d2,
		size:   encodedCellRecordLenFromMetadata(d2, refs, layout),
		layout: layout,
	}, nil
}

// PrepareBOCCellRecordEncoder validates a BOC view cell and prepares a
// reusable encoder for the released persisted cell-record format.
func PrepareBOCCellRecordEncoder(cl cell.BOCCellView, refs []cell.BOCCellMeta) (CellRecordEncoder, error) {
	if len(refs) > 4 {
		return CellRecordEncoder{}, fmt.Errorf("cell refs count is too large: %d", len(refs))
	}
	if int(cl.D1&7) != len(refs) {
		return CellRecordEncoder{}, fmt.Errorf("cell refs count mismatch: descriptor=%d refs=%d", cl.D1&7, len(refs))
	}
	dataLen := int(cl.D2/2 + cl.D2%2)
	if len(cl.Body) != dataLen {
		return CellRecordEncoder{}, fmt.Errorf("cell body size mismatch: got=%d want=%d", len(cl.Body), dataLen)
	}

	layout, err := encodedCellRecordCompactBOCRefLayout(refs)
	if err != nil {
		return CellRecordEncoder{}, err
	}
	return CellRecordEncoder{
		d1:     cl.D1,
		d2:     cl.D2,
		size:   encodedCellRecordLenFromBOC(cl.Body, refs, layout),
		layout: layout,
	}, nil
}

// EncodedLen reports the exact persisted byte length for this prepared cell
// record.
func (e CellRecordEncoder) EncodedLen() int {
	return e.size
}

// EncodeCellTo writes the released persisted cell-record bytes for a regular
// cell using the validated metadata passed to PrepareCellRecordEncoder.
func (e CellRecordEncoder) EncodeCellTo(buf []byte, cl *cell.Cell, refs []cell.RefMetadata) {
	e.encodeCellMetadataTo(buf, cl, refs)
}

// EncodeBOCViewTo writes the released persisted cell-record bytes for a BOC
// view cell using the validated refs passed to PrepareBOCCellRecordEncoder.
func (e CellRecordEncoder) EncodeBOCViewTo(buf []byte, cl cell.BOCCellView, refs []cell.BOCCellMeta) {
	e.encodeBOCViewTo(buf, cl, refs)
}

func DecodeCellRecord(hash []byte, data []byte) (*CellRecord, error) {
	if len(data) < 2 {
		return nil, fmt.Errorf("cell record payload too small")
	}
	return decodeCellRecord(hash, data, true)
}

// DecodeCellRecordRefHashes extracts the hashes used to load the direct
// references of an encoded cell record into refs and returns their count. It
// validates the released record framing but does not materialize CellRecord or
// *cell.Cell values, so storage prefetch walks can stay allocation-free per
// visited cell. Entries at and above the returned count are left unchanged.
func DecodeCellRecordRefHashes(data []byte, refs *[4]cell.Hash) (int, error) {
	if len(data) < 2 {
		return 0, fmt.Errorf("cell record payload too small")
	}

	storedD1 := data[0]
	compactRefs := storedD1&encodedCellRecordCompactRefsFlag != 0
	refsCount := int(storedD1 & 7)
	if refsCount > len(refs) {
		return 0, fmt.Errorf("invalid cell refs count %d", refsCount)
	}

	pos := 2
	dataLen := int(data[1]/2 + data[1]%2)
	if len(data)-pos < dataLen {
		return 0, fmt.Errorf("cell record payload truncated")
	}
	pos += dataLen

	var slowRefs byte
	if compactRefs && refsCount > 0 {
		if pos >= len(data) {
			return 0, fmt.Errorf("cell record compact ref layout truncated")
		}
		slowRefs = data[pos]
		pos++
		if slowRefs&^byte((1<<uint(refsCount))-1) != 0 {
			return 0, fmt.Errorf("cell record compact ref layout has invalid slow refs mask %d", slowRefs)
		}
	}

	for i := 0; i < refsCount; i++ {
		if compactRefs && slowRefs&(1<<uint(i)) == 0 {
			if len(data)-pos < encodedCellRecordHashSize+encodedCellRecordDepthSize {
				return 0, fmt.Errorf("cell record compact ref metadata truncated")
			}
			copy(refs[i][:], data[pos:pos+encodedCellRecordHashSize])
			pos += encodedCellRecordHashSize + encodedCellRecordDepthSize
			continue
		}

		if pos >= len(data) {
			return 0, fmt.Errorf("cell record ref metadata truncated")
		}
		levelMask := data[pos]
		pos++

		hashesCount := CellRefHashesCount(levelMask)
		hashesLen := hashesCount * encodedCellRecordHashSize
		depthsLen := hashesCount * encodedCellRecordDepthSize
		if len(data)-pos < hashesLen+depthsLen {
			return 0, fmt.Errorf("cell record ref metadata truncated")
		}
		copy(refs[i][:], data[pos+hashesLen-encodedCellRecordHashSize:pos+hashesLen])
		pos += hashesLen + depthsLen
	}

	if pos != len(data) {
		return 0, fmt.Errorf("cell record payload has %d trailing bytes", len(data)-pos)
	}
	return refsCount, nil
}

func PrepareEncodedCellRecordFromCellMetadata(cl *cell.Cell, meta cell.Metadata) (EncodedCellRecord, error) {
	return prepareEncodedCellRecordFromCellMetadata(cl, meta, func(size int) []byte {
		return make([]byte, size)
	})
}

func prepareEncodedCellRecordFromCellMetadata(
	cl *cell.Cell,
	meta cell.Metadata,
	alloc func(int) []byte,
) (EncodedCellRecord, error) {
	if cl.IsLazy() {
		loader, err := cl.BeginParse()
		if err != nil {
			return EncodedCellRecord{}, err
		}
		cl = loader.BaseCell()
		meta = cl.GetMetadata()
	}
	encoder, err := prepareCellRecordEncoderForLevelMask(cl, meta.LevelMask, meta.Refs)
	if err != nil {
		return EncodedCellRecord{}, err
	}
	encoded := alloc(encoder.EncodedLen())
	encoder.encodeCellMetadataTo(encoded, cl, meta.Refs)
	return EncodedCellRecord{Hash: meta.Hash, Data: encoded}, nil
}

// ValidateStateUpdateWithoutParent is everything a block state update can be
// checked for with no previous state at hand, dispatched on the update's own
// format, never on a version.
//
// A MERKLE_UPDATE carries a proof of the old state, so its verdict is a pure
// function of the cell: both sides are walked and every boundary of the new
// side is shown to belong to the state its header names. A compact update has
// no such proof; beyond its header it is checked only by applying it to the
// previous state (reference CompactMerkleUpdate::apply), so only the header is
// validated here, as the reference build_next_state does. Callers that persist
// or publish the result must say what vouches for a compact block instead.
func ValidateStateUpdateWithoutParent(update *cell.Cell) (cell.MerkleUpdateHeader, error) {
	header, err := cell.UnpackMerkleUpdateHeader(update)
	if err != nil {
		return cell.MerkleUpdateHeader{}, err
	}
	if header.Compact {
		return header, nil
	}
	if err = cell.ValidateMerkleUpdate(update); err != nil {
		return cell.MerkleUpdateHeader{}, err
	}

	return header, nil
}

// PrepareStateUpdateCells encodes the new-state cells a block state update
// carries, for either update format. It reads nothing of the previous state:
// a boundary (a level merkle_depth+1 pruned branch) stays a hash/depth
// reference in its parent's record and is resolved by whoever loads the record.
//
// A boundary of a MERKLE_UPDATE always names a previous-state cell. A compact
// update may also name a cell its own right side defines at another Merkle
// depth (possible only when the state holds Merkle cells). That cell is
// recorded here under the same hash, since a record is keyed by the cell's
// hash in the state and not by where the update spells it out, so the
// reference resolves inside the returned batch. The same holds for a cell the
// right side spells out twice, first expanded and then with pruned children:
// the walk follows the order apply resolves boundaries in, so the expanded
// spelling is the recorded one. Loaders must therefore consult
// the batch before the previous state, and nothing may take a boundary as
// evidence that the previous state holds the hash.
func PrepareStateUpdateCells(update *cell.Cell) (StateCellRecords, error) {
	updateTo, err := cell.MerkleUpdateNewRoot(update)
	if err != nil {
		return StateCellRecords{}, err
	}
	return prepareReachableStateUpdateCells(updateTo)
}

// Reuse a temporary prefix for routine updates. Detach the exact output
// before returning the cleared buffer. Larger updates keep their own array
// so a large graph cannot permanently raise the pool's working set.
const recordScratchLimit = 2048

var recordScratchPool = sync.Pool{New: func() any { return new([]EncodedCellRecord) }}

func prepareReachableStateUpdateCells(root *cell.Cell) (StateCellRecords, error) {
	tmp := recordScratchPool.Get().(*[]EncodedCellRecord)
	builder := stateCellRecordBuilder{records: *tmp}
	defer func() {
		if cap(builder.records) <= recordScratchLimit {
			clear(builder.records)
			*tmp = builder.records[:0]
		} else {
			// Growth detached the original scratch array after filling it.
			clear((*tmp)[:cap(*tmp)])
		}
		recordScratchPool.Put(tmp)
	}()

	rootView := stateCellRecordView{cell: root}
	stack := []stateCellRecordView{rootView.virtualize(0)}
	for len(stack) > 0 {
		current := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if current.cell.IsLazy() {
			loader, err := current.cell.BeginParse()
			if err != nil {
				return StateCellRecords{}, fmt.Errorf("load reachable state update cell %x: %w", current.hash(), err)
			}
			current = stateCellRecordView{cell: loader.BaseCell()}
		}

		kind := current.cell.GetType()
		if kind == cell.PrunedCellType && current.cell.ActualLevel() == current.effectiveLevel()+1 {
			continue
		}

		hash := current.hash()
		slot := builder.position(&hash)
		if builder.index[slot] != 0 {
			continue
		}

		var refs stateCellRecordRefs
		if kind != cell.PrunedCellType {
			refs.count = int(current.cell.RefsNum())
		}
		if refs.count > 0 {
			childLevel := current.childLevel(kind)
			for i := range refs.count {
				ref, err := current.ref(i, childLevel)
				if err != nil {
					return StateCellRecords{}, fmt.Errorf(
						"load reachable state update ref %d from %x: %w",
						i,
						hash,
						err,
					)
				}
				if ref.cell.IsLazy() {
					return StateCellRecords{}, fmt.Errorf(
						"reachable state update ref %d from %x is lazy",
						i,
						hash,
					)
				}
				refs.items[i] = stateCellRecordRef{
					cell:    ref,
					logical: current.logicalRef(ref, childLevel),
				}
			}
		}

		// GetMetadata builds hash, depth and ref slices for every cell. The
		// state-update path only needs the encoded form, so write it directly.
		if err := builder.encodeView(slot, hash, current, kind, &refs); err != nil {
			return StateCellRecords{}, fmt.Errorf("build reachable state update cell record %x: %w", hash, err)
		}

		// Children are popped first to last, so the walk is the forward pre-order
		// the update is applied in. A right-side boundary may only name a cell
		// completed earlier in that order. Recording a later, pruned spelling of
		// a cell first would skip its boundary and then drop the expanded
		// spelling as a duplicate, losing the cells below it.
		for i := refs.count - 1; i >= 0; i-- {
			stack = append(stack, refs.items[i].cell)
		}
	}

	result := builder.build()
	if cap(builder.records) <= recordScratchLimit {
		result.Records = append([]EncodedCellRecord(nil), builder.records...)
	}
	return result, nil
}

func (b *stateCellRecordBuilder) encodeView(slot int, hash cell.Hash, view stateCellRecordView, kind cell.Type, refs *stateCellRecordRefs) error {
	body := view.cell
	if kind == cell.PrunedCellType {
		var err error
		body, err = materializePrunedStateCell(view.materialize())
		if err != nil {
			return err
		}
	}

	d1, d2 := cellRecordDescriptorsForLevelMask(body, view.levelMask(), refs.count, body.BitsSize())
	layout, refsSize := encodedStateCellRefLayout(refs)
	encoded := b.alloc(2 + int(d2/2+d2%2) + refsSize)
	encodeStateCellRecordTo(encoded, body, refs, d1, d2, layout)
	b.addAt(slot, EncodedCellRecord{Hash: hash, Data: encoded})
	return nil
}

func encodeStateCellRecordTo(
	buf []byte,
	body *cell.Cell,
	refs *stateCellRecordRefs,
	d1 byte,
	d2 byte,
	layout encodedCellRecordRefLayout,
) {
	pos := 0
	if layout.compactRefs {
		d1 |= encodedCellRecordCompactRefsFlag
	}
	buf[pos] = d1
	buf[pos+1] = d2
	pos += 2

	pos += body.SerializeBOCBodyTo(buf[pos:])
	if layout.compactRefs {
		buf[pos] = layout.slowRefs
		pos++
	}
	for i := range refs.count {
		logicalRef := refs.items[i].logical
		if layout.compactRefs && layout.slowRefs&(1<<uint(i)) == 0 {
			hash := logicalRef.cell.HashKeyAt(0)
			copy(buf[pos:pos+encodedCellRecordHashSize], hash[:])
			pos += encodedCellRecordHashSize
			binary.BigEndian.PutUint16(
				buf[pos:pos+encodedCellRecordDepthSize],
				logicalRef.cell.Depth(0),
			)
			pos += encodedCellRecordDepthSize
			continue
		}

		levelMask := logicalRef.levelMask()
		buf[pos] = levelMask.Mask
		pos++
		for level := 0; level <= levelMask.GetLevel(); level++ {
			if !levelMask.IsSignificant(level) {
				continue
			}
			hash := logicalRef.hashAt(level)
			copy(buf[pos:pos+encodedCellRecordHashSize], hash[:])
			pos += encodedCellRecordHashSize
		}
		for level := 0; level <= levelMask.GetLevel(); level++ {
			if !levelMask.IsSignificant(level) {
				continue
			}
			binary.BigEndian.PutUint16(
				buf[pos:pos+encodedCellRecordDepthSize],
				logicalRef.depth(level),
			)
			pos += encodedCellRecordDepthSize
		}
	}
}

func encodedStateCellRefLayout(refs *stateCellRecordRefs) (encodedCellRecordRefLayout, int) {
	if refs.count == 0 {
		return encodedCellRecordRefLayout{}, 0
	}

	refsSize := 0
	compactRefsSize := 1
	hasCommonRef := false
	var layout encodedCellRecordRefLayout
	for i := range refs.count {
		logicalRef := refs.items[i].logical
		levelMask := logicalRef.levelMask()
		hashesCount := CellRefHashesCount(levelMask.Mask)
		refSize := 1 + hashesCount*(encodedCellRecordHashSize+encodedCellRecordDepthSize)
		refsSize += refSize
		if levelMask.Mask == 0 {
			hasCommonRef = true
			compactRefsSize += encodedCellRecordHashSize + encodedCellRecordDepthSize
			continue
		}
		layout.slowRefs |= 1 << uint(i)
		compactRefsSize += refSize
	}
	layout.compactRefs = hasCommonRef && compactRefsSize <= refsSize
	if layout.compactRefs {
		return layout, compactRefsSize
	}
	return layout, refsSize
}

func materializePrunedStateCell(cl *cell.Cell) (*cell.Cell, error) {
	if !cl.IsVirtualized() {
		return cl, nil
	}

	loader, err := cl.BeginParse()
	if err != nil {
		return nil, err
	}
	bits, data, err := loader.RestBits()
	if err != nil {
		return nil, err
	}

	builder := cell.BeginCell()
	if err = builder.StoreSlice(data, bits); err != nil {
		return nil, err
	}
	raw, err := builder.EndCellSpecial(true)
	if err != nil {
		return nil, err
	}
	return raw, nil
}

func PrepareReachableStateCells(root *cell.Cell) (StateCellRecords, error) {
	if root == nil {
		return StateCellRecords{}, nil
	}

	var builder stateCellRecordBuilder
	err := WalkReachableStateCells(root, func(current *cell.Cell, meta cell.Metadata) error {
		record, err := prepareEncodedCellRecordFromCellMetadata(current, meta, builder.alloc)
		if err != nil {
			return fmt.Errorf("build reachable state cell record %x: %w", meta.Hash[:], err)
		}
		if record.Hash != meta.Hash {
			return fmt.Errorf("reachable state cell hash mismatch: got=%x want=%x", record.Hash[:], meta.Hash[:])
		}
		builder.add(record)
		return nil
	})
	if err != nil {
		return StateCellRecords{}, err
	}
	return builder.build(), nil
}

func WalkReachableStateCells(root *cell.Cell, visit func(*cell.Cell, cell.Metadata) error) error {
	stack := []*cell.Cell{root}
	seen := map[cell.Hash]struct{}{}
	for len(stack) > 0 {
		current := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if current == nil {
			continue
		}
		if current.IsLazy() {
			continue
		}

		meta, refCells, err := reachableStateCellMetadata(current)
		if err != nil {
			return err
		}
		hash := meta.Hash
		if _, ok := seen[hash]; ok {
			continue
		}
		seen[hash] = struct{}{}

		if err := visit(current, meta); err != nil {
			return err
		}

		for i, ref := range meta.Refs {
			if ref.Lazy {
				continue
			}
			refCell := refCells[i]
			if refCell == nil || refCell.IsLazy() {
				return fmt.Errorf("reachable state ref %d from %x has no body", i, hash)
			}
			stack = append(stack, refCell)
		}
	}
	return nil
}

func reachableStateCellMetadata(cl *cell.Cell) (cell.Metadata, [4]*cell.Cell, error) {
	meta := cl.GetMetadata()
	if len(meta.Refs) > 4 {
		return cell.Metadata{}, [4]*cell.Cell{}, fmt.Errorf("cell refs count is too large: %d", len(meta.Refs))
	}

	refs := make([]cell.RefMetadata, len(meta.Refs))
	var refCells [4]*cell.Cell
	for i, metaRef := range meta.Refs {
		if metaRef.Lazy {
			refs[i] = metaRef
			continue
		}

		refCell, err := cl.PeekRef(i)
		if err != nil {
			return cell.Metadata{}, [4]*cell.Cell{}, fmt.Errorf("load reachable state ref %d from %x: %w", i, meta.Hash[:], err)
		}
		refMeta := refCell.GetMetadata()
		refs[i] = cell.RefMetadata{
			Hash:      refMeta.Hash,
			LevelMask: refMeta.LevelMask,
			Hashes:    refMeta.Hashes,
			Depths:    refMeta.Depths,
			Lazy:      refCell.IsLazy(),
		}
		refCells[i] = refCell
	}
	meta.Refs = refs
	return meta, refCells, nil
}

func decodeCellRecord(hash []byte, data []byte, clone bool) (*CellRecord, error) {
	if len(hash) != encodedCellRecordHashSize {
		return nil, fmt.Errorf("cell hash size mismatch: %d", len(hash))
	}

	pos := 0
	if len(data)-pos < 2 {
		return nil, fmt.Errorf("cell record payload too small")
	}

	storedD1 := data[pos]
	compactRefs := storedD1&encodedCellRecordCompactRefsFlag != 0
	record := &CellRecord{
		Hash: hash,
		D1:   storedD1 &^ encodedCellRecordCompactRefsFlag,
		D2:   data[pos+1],
	}
	if clone {
		record.Hash = bytes.Clone(hash)
	}
	pos += 2

	refsCount := int(record.D1 & 7)
	if refsCount > 4 {
		return nil, fmt.Errorf("invalid cell refs count %d", refsCount)
	}
	dataLen := int(record.D2/2 + record.D2%2)
	if len(data)-pos < dataLen {
		return nil, fmt.Errorf("cell record payload truncated")
	}
	record.Data = data[pos : pos+dataLen]
	if clone {
		record.Data = bytes.Clone(record.Data)
	}
	pos += dataLen

	record.Refs = make([]CellRefRecord, 0, refsCount)
	var slowRefs byte
	if compactRefs && refsCount > 0 {
		if pos >= len(data) {
			return nil, fmt.Errorf("cell record compact ref layout truncated")
		}
		slowRefs = data[pos]
		pos++
		if slowRefs&^byte((1<<uint(refsCount))-1) != 0 {
			return nil, fmt.Errorf("cell record compact ref layout has invalid slow refs mask %d", slowRefs)
		}
	}
	for i := 0; i < refsCount; i++ {
		if compactRefs && slowRefs&(1<<uint(i)) == 0 {
			if len(data)-pos < encodedCellRecordHashSize+encodedCellRecordDepthSize {
				return nil, fmt.Errorf("cell record compact ref metadata truncated")
			}
			hashes := data[pos : pos+encodedCellRecordHashSize]
			pos += encodedCellRecordHashSize
			depths := data[pos : pos+encodedCellRecordDepthSize]
			pos += encodedCellRecordDepthSize
			if clone {
				hashes = bytes.Clone(hashes)
				depths = bytes.Clone(depths)
			}
			record.Refs = append(record.Refs, CellRefRecord{
				LevelMask: 0,
				Hashes:    hashes,
				Depths:    depths,
			})
			continue
		}

		if pos >= len(data) {
			return nil, fmt.Errorf("cell record ref metadata truncated")
		}
		levelMask := data[pos]
		pos++
		hashesCount := CellRefHashesCount(levelMask)
		hashesLen := hashesCount * encodedCellRecordHashSize
		depthsLen := hashesCount * encodedCellRecordDepthSize
		if len(data)-pos < hashesLen+depthsLen {
			return nil, fmt.Errorf("cell record ref metadata truncated")
		}
		hashes := data[pos : pos+hashesLen]
		pos += hashesLen
		depths := data[pos : pos+depthsLen]
		pos += depthsLen
		if clone {
			hashes = bytes.Clone(hashes)
			depths = bytes.Clone(depths)
		}
		record.Refs = append(record.Refs, CellRefRecord{
			LevelMask: levelMask,
			Hashes:    hashes,
			Depths:    depths,
		})
	}

	if pos != len(data) {
		return nil, fmt.Errorf("cell record payload has %d trailing bytes", len(data)-pos)
	}
	return record, nil
}

func DecodeCellRecordTrusted(hash []byte, data []byte) *CellRecord {
	record := &CellRecord{
		Refs: make([]CellRefRecord, int(data[0]&7)),
	}
	decodeCellRecordTrustedInto(hash, data, record, record.Refs)
	return record
}

func decodeCellRecordTrustedInto(hash []byte, data []byte, record *CellRecord, refs []CellRefRecord) {
	pos := 0
	storedD1 := data[pos]
	compactRefs := storedD1&encodedCellRecordCompactRefsFlag != 0
	refsCount := int(storedD1 & 7)
	*record = CellRecord{
		Hash: hash,
		D1:   storedD1 &^ encodedCellRecordCompactRefsFlag,
		D2:   data[pos+1],
		Refs: refs[:refsCount],
	}
	pos += 2

	dataLen := int(record.D2/2 + record.D2%2)
	record.Data = data[pos : pos+dataLen]
	pos += dataLen

	var slowRefs byte
	if compactRefs && refsCount > 0 {
		slowRefs = data[pos]
		pos++
	}
	for i := 0; i < refsCount; i++ {
		if compactRefs && slowRefs&(1<<uint(i)) == 0 {
			hashes := data[pos : pos+encodedCellRecordHashSize]
			pos += encodedCellRecordHashSize
			depths := data[pos : pos+encodedCellRecordDepthSize]
			pos += encodedCellRecordDepthSize

			record.Refs[i] = CellRefRecord{
				LevelMask: 0,
				Hashes:    hashes,
				Depths:    depths,
			}
			continue
		}

		levelMask := data[pos]
		pos++

		hashesCount := CellRefHashesCount(levelMask)
		hashesLen := hashesCount * encodedCellRecordHashSize
		depthsLen := hashesCount * encodedCellRecordDepthSize
		hashes := data[pos : pos+hashesLen]
		pos += hashesLen
		depths := data[pos : pos+depthsLen]
		pos += depthsLen

		record.Refs[i] = CellRefRecord{
			LevelMask: levelMask,
			Hashes:    hashes,
			Depths:    depths,
		}
	}
}

func prepareCellRecordEncoder(record *CellRecord) CellRecordEncoder {
	layout := cellRecordCompactRefLayout(record.Refs)
	return CellRecordEncoder{
		d1:     record.D1,
		d2:     record.D2,
		size:   encodedCellRecordLenFromRefs(record.D2, record.Refs, layout),
		layout: layout,
	}
}

func (e CellRecordEncoder) encodeRecordTo(buf []byte, record *CellRecord) {
	pos := e.writeHeader(buf)

	copy(buf[pos:], record.Data)
	pos += len(record.Data)
	if e.layout.compactRefs {
		buf[pos] = e.layout.slowRefs
		pos++
	}

	for i, ref := range record.Refs {
		if e.layout.compactRefs && e.layout.slowRefs&(1<<uint(i)) == 0 {
			copy(buf[pos:pos+encodedCellRecordHashSize], ref.Hashes)
			pos += encodedCellRecordHashSize
			copy(buf[pos:pos+encodedCellRecordDepthSize], ref.Depths)
			pos += encodedCellRecordDepthSize
			continue
		}

		buf[pos] = ref.LevelMask
		pos++
		copy(buf[pos:], ref.Hashes)
		pos += len(ref.Hashes)
		copy(buf[pos:], ref.Depths)
		pos += len(ref.Depths)
	}
}

func (e CellRecordEncoder) encodeCellMetadataTo(buf []byte, cl *cell.Cell, refs []cell.RefMetadata) {
	pos := e.writeHeader(buf)
	pos += cl.SerializeBOCBodyTo(buf[pos:])
	if e.layout.compactRefs {
		buf[pos] = e.layout.slowRefs
		pos++
	}

	for i, ref := range refs {
		if e.layout.compactRefs && e.layout.slowRefs&(1<<uint(i)) == 0 {
			copy(buf[pos:pos+encodedCellRecordHashSize], ref.Hashes[0][:])
			pos += encodedCellRecordHashSize
			binary.BigEndian.PutUint16(buf[pos:pos+encodedCellRecordDepthSize], ref.Depths[0])
			pos += encodedCellRecordDepthSize
			continue
		}

		buf[pos] = ref.LevelMask.Mask
		pos++
		for _, hash := range ref.Hashes {
			copy(buf[pos:pos+encodedCellRecordHashSize], hash[:])
			pos += encodedCellRecordHashSize
		}
		for _, depth := range ref.Depths {
			binary.BigEndian.PutUint16(buf[pos:pos+encodedCellRecordDepthSize], depth)
			pos += encodedCellRecordDepthSize
		}
	}
}

func (e CellRecordEncoder) encodeBOCViewTo(buf []byte, cl cell.BOCCellView, refs []cell.BOCCellMeta) {
	pos := e.writeHeader(buf)
	copy(buf[pos:], cl.Body)
	pos += len(cl.Body)
	if e.layout.compactRefs {
		buf[pos] = e.layout.slowRefs
		pos++
	}

	for i, ref := range refs {
		if e.layout.compactRefs && e.layout.slowRefs&(1<<uint(i)) == 0 {
			copy(buf[pos:pos+encodedCellRecordHashSize], ref.Hashes[0][:])
			pos += encodedCellRecordHashSize
			binary.BigEndian.PutUint16(buf[pos:pos+encodedCellRecordDepthSize], ref.Depths[0])
			pos += encodedCellRecordDepthSize
			continue
		}

		buf[pos] = ref.LevelMask.Mask
		pos++

		hashesCount := CellRefHashesCount(ref.LevelMask.Mask)
		for j := 0; j < hashesCount; j++ {
			copy(buf[pos:pos+encodedCellRecordHashSize], ref.Hashes[j][:])
			pos += encodedCellRecordHashSize
		}
		for j := 0; j < hashesCount; j++ {
			binary.BigEndian.PutUint16(buf[pos:pos+encodedCellRecordDepthSize], ref.Depths[j])
			pos += encodedCellRecordDepthSize
		}
	}
}

func (e CellRecordEncoder) writeHeader(buf []byte) int {
	d1 := e.d1
	if e.layout.compactRefs {
		d1 |= encodedCellRecordCompactRefsFlag
	}
	buf[0] = d1
	buf[1] = e.d2
	return 2
}

func cellRecordCompactRefLayout(refs []CellRefRecord) encodedCellRecordRefLayout {
	if len(refs) == 0 {
		return encodedCellRecordRefLayout{}
	}

	refsSize := 0
	compactRefsSize := 1
	hasCommonRef := false
	var layout encodedCellRecordRefLayout
	for i, ref := range refs {
		refSize := 1 + len(ref.Hashes) + len(ref.Depths)
		refsSize += refSize
		if cellRecordRefCommon(ref) {
			hasCommonRef = true
			compactRefsSize += encodedCellRecordHashSize + encodedCellRecordDepthSize
			continue
		}
		layout.slowRefs |= 1 << uint(i)
		compactRefsSize += refSize
	}
	layout.compactRefs = hasCommonRef && compactRefsSize <= refsSize
	return layout
}

func cellRecordRefCommon(ref CellRefRecord) bool {
	return ref.LevelMask == 0 &&
		len(ref.Hashes) == encodedCellRecordHashSize &&
		len(ref.Depths) == encodedCellRecordDepthSize
}

func cellRecordDescriptorsForLevelMask(
	cl *cell.Cell,
	levelMask cell.LevelMask,
	refsCount int,
	bitLen uint,
) (byte, byte) {
	refs := byte(refsCount)
	if cl.IsSpecial() {
		refs += 8
	}
	d1 := refs + levelMask.Mask*32

	d2 := byte((bitLen / 8) * 2)
	if bitLen%8 != 0 {
		d2++
	}
	return d1, d2
}

func cellRecordBody(cl *cell.Cell, cellBits uint, bodyLen int) []byte {
	if bodyLen == 0 {
		return nil
	}
	data := cl.MustBeginParse().MustLoadSlice(cellBits)
	body := make([]byte, bodyLen)
	copy(body, data)
	if tailBits := cellBits % 8; tailBits != 0 {
		body[bodyLen-1] &= 0xff << (8 - tailBits)
		body[bodyLen-1] |= 1 << (7 - tailBits)
	}
	return body
}

func encodedCellRecordLenFromRefs(d2 byte, refs []CellRefRecord, layout encodedCellRecordRefLayout) int {
	size := 2 + int(d2/2+d2%2)
	if layout.compactRefs {
		size++
	}
	for i, ref := range refs {
		if layout.compactRefs && layout.slowRefs&(1<<uint(i)) == 0 {
			size += encodedCellRecordHashSize + encodedCellRecordDepthSize
			continue
		}
		size += 1 + len(ref.Hashes) + len(ref.Depths)
	}
	return size
}

func encodedCellRecordLenFromMetadata(d2 byte, refs []cell.RefMetadata, layout encodedCellRecordRefLayout) int {
	size := 2 + int(d2/2+d2%2)
	if layout.compactRefs {
		size++
	}
	for i, ref := range refs {
		hashesCount := CellRefHashesCount(ref.LevelMask.Mask)
		if layout.compactRefs && layout.slowRefs&(1<<uint(i)) == 0 {
			size += encodedCellRecordHashSize + encodedCellRecordDepthSize
			continue
		}
		size += 1 + hashesCount*(encodedCellRecordHashSize+encodedCellRecordDepthSize)
	}
	return size
}

func encodedCellRecordCompactMetadataRefLayout(refs []cell.RefMetadata) (encodedCellRecordRefLayout, error) {
	if len(refs) == 0 {
		return encodedCellRecordRefLayout{}, nil
	}

	refsSize := 0
	compactRefsSize := 1
	hasCommonRef := false
	var layout encodedCellRecordRefLayout
	for i := range refs {
		ref := &refs[i]
		hashesCount := CellRefHashesCount(ref.LevelMask.Mask)
		if len(ref.Hashes) != hashesCount || len(ref.Depths) != hashesCount {
			return encodedCellRecordRefLayout{}, fmt.Errorf(
				"invalid ref metadata for %x: hashes=%d depths=%d want=%d",
				ref.Hash,
				len(ref.Hashes),
				len(ref.Depths),
				hashesCount,
			)
		}
		if hashesCount > 0 && ref.Hashes[hashesCount-1] != ref.Hash {
			return encodedCellRecordRefLayout{}, fmt.Errorf(
				"top hash mismatch: got=%x want=%x",
				ref.Hashes[hashesCount-1],
				ref.Hash,
			)
		}

		refSize := 1 + hashesCount*(encodedCellRecordHashSize+encodedCellRecordDepthSize)
		refsSize += refSize
		if ref.LevelMask.Mask == 0 && len(ref.Hashes) == 1 && len(ref.Depths) == 1 {
			hasCommonRef = true
			compactRefsSize += encodedCellRecordHashSize + encodedCellRecordDepthSize
			continue
		}
		layout.slowRefs |= 1 << uint(i)
		compactRefsSize += refSize
	}
	layout.compactRefs = hasCommonRef && compactRefsSize <= refsSize
	return layout, nil
}

func encodedCellRecordLenFromBOC(body []byte, refs []cell.BOCCellMeta, layout encodedCellRecordRefLayout) int {
	size := 2 + len(body)
	if layout.compactRefs {
		size++
	}
	for i, ref := range refs {
		hashesCount := CellRefHashesCount(ref.LevelMask.Mask)
		if layout.compactRefs && layout.slowRefs&(1<<uint(i)) == 0 {
			size += encodedCellRecordHashSize + encodedCellRecordDepthSize
			continue
		}
		size += 1 + hashesCount*(encodedCellRecordHashSize+encodedCellRecordDepthSize)
	}
	return size
}

func encodedCellRecordCompactBOCRefLayout(refs []cell.BOCCellMeta) (encodedCellRecordRefLayout, error) {
	if len(refs) == 0 {
		return encodedCellRecordRefLayout{}, nil
	}

	refsSize := 0
	compactRefsSize := 1
	hasCommonRef := false
	var layout encodedCellRecordRefLayout
	for i, ref := range refs {
		hashesCount := CellRefHashesCount(ref.LevelMask.Mask)
		if int(ref.Count) < hashesCount {
			return encodedCellRecordRefLayout{}, fmt.Errorf(
				"invalid boc ref metadata for %x: hashes=%d want=%d",
				ref.Hash,
				ref.Count,
				hashesCount,
			)
		}
		refSize := 1 + hashesCount*(encodedCellRecordHashSize+encodedCellRecordDepthSize)
		refsSize += refSize
		if ref.LevelMask.Mask == 0 && ref.Count >= 1 {
			hasCommonRef = true
			compactRefsSize += encodedCellRecordHashSize + encodedCellRecordDepthSize
			continue
		}
		layout.slowRefs |= 1 << uint(i)
		compactRefsSize += refSize
	}
	layout.compactRefs = hasCommonRef && compactRefsSize <= refsSize
	return layout, nil
}

func cellRefRecordFromCell(ref *cell.Cell) CellRefRecord {
	levelMask := ref.LevelMask()
	mask := levelMask.Mask
	hashesCount := CellRefHashesCount(mask)
	hashes := make([]byte, hashesCount*32)
	depths := make([]byte, hashesCount*2)

	posHash := 0
	posDepth := 0
	for level := 0; level <= levelMask.GetLevel(); level++ {
		if !levelMask.IsSignificant(level) {
			continue
		}
		hash := ref.HashKeyAt(level)
		copy(hashes[posHash:posHash+32], hash[:])
		posHash += 32
		binary.BigEndian.PutUint16(depths[posDepth:posDepth+2], ref.Depth(level))
		posDepth += 2
	}
	return CellRefRecord{
		LevelMask: mask,
		Hashes:    hashes,
		Depths:    depths,
	}
}

func cellRefRecordFromMetadata(ref cell.RefMetadata) (CellRefRecord, error) {
	count := CellRefHashesCount(ref.LevelMask.Mask)
	if len(ref.Hashes) != count {
		return CellRefRecord{}, fmt.Errorf("invalid hashes count: got=%d want=%d", len(ref.Hashes), count)
	}
	if len(ref.Depths) != count {
		return CellRefRecord{}, fmt.Errorf("invalid depths count: got=%d want=%d", len(ref.Depths), count)
	}
	if count > 0 && ref.Hashes[count-1] != ref.Hash {
		return CellRefRecord{}, fmt.Errorf("top hash mismatch: got=%x want=%x", ref.Hashes[count-1][:], ref.Hash[:])
	}

	hashes := make([]byte, count*32)
	depths := make([]byte, count*2)
	for i := 0; i < count; i++ {
		copy(hashes[i*32:(i+1)*32], ref.Hashes[i][:])
		binary.BigEndian.PutUint16(depths[i*2:(i+1)*2], ref.Depths[i])
	}
	return CellRefRecord{
		LevelMask: ref.LevelMask.Mask,
		Hashes:    hashes,
		Depths:    depths,
	}, nil
}

func CellRefHashesCount(levelMask byte) int {
	return bits.OnesCount8(levelMask) + 1
}

func CellRefHash(ref CellRefRecord) ([]byte, error) {
	count := CellRefHashesCount(ref.LevelMask)
	if len(ref.Hashes) != count*32 {
		return nil, fmt.Errorf("invalid ref hashes size: got=%d want=%d", len(ref.Hashes), count*32)
	}
	if len(ref.Depths) != count*2 {
		return nil, fmt.Errorf("invalid ref depths size: got=%d want=%d", len(ref.Depths), count*2)
	}
	return ref.Hashes[len(ref.Hashes)-32:], nil
}

func cellRecordBits(record *CellRecord) (uint, error) {
	bodyLen := int(record.D2/2 + record.D2%2)
	if len(record.Data) != bodyLen {
		return 0, fmt.Errorf("cell body size mismatch: got=%d want=%d", len(record.Data), bodyLen)
	}
	if record.D2%2 == 0 {
		return uint(bodyLen * 8), nil
	}
	last := record.Data[bodyLen-1]
	terminatorBit := -1
	for i := 0; i < 7; i++ {
		if (last>>i)&1 == 1 {
			terminatorBit = i
			break
		}
	}
	if terminatorBit < 0 {
		return 0, fmt.Errorf("overlong cell bits encoding")
	}
	return uint((bodyLen-1)*8 + 7 - terminatorBit), nil
}
