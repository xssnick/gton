package service

import (
	"encoding/binary"
	"math/bits"
	"math/rand/v2"
	"sync/atomic"

	"github.com/xssnick/gton/service/storage"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

const (
	stateCellMinPageSize = 512
	stateCellTableBits   = 6
)

type stateCellPage struct {
	records []storage.EncodedCellRecord
	decoded []atomic.Pointer[cell.Cell]
}

// Pages keep decoded atomics stable, and the independent tables grow one
// at a time instead of reindexing all records under the fold lock.
type stateCellCacheIndex struct {
	pages    []stateCellPage
	pageBits uint
	pageMask int
	count    int
	hint     int
	tables   [1 << stateCellTableBits]stateCellTable
}

type stateCellTable struct {
	used  int
	slots []uint64
}

// Only allocate on the first fold. Use one backing array for the initial
// tables and size it for the known staged work. Cap the estimate: stacked
// copies of a block can contain the same keys.
func (x *stateCellCacheIndex) reserve(layers []*stateCellRecordLayer) {
	staged := 0
	for _, layer := range layers {
		staged += len(layer.flat)
		if staged >= 4*stateCellWindowFoldSliceRecords {
			staged = 4 * stateCellWindowFoldSliceRecords
			break
		}
	}

	n := max(staged, x.hint)
	// Reserve four slots per expected record. A miss in a large window
	// should rarely need to probe a second cache line.
	width := max(16, 1<<bits.Len(uint((4*n-1)/len(x.tables))))
	slots := make([]uint64, len(x.tables)*width)
	for i := range x.tables {
		x.tables[i].slots = slots[:width:width]
		slots = slots[width:]
	}

	// Size a page for everything staged at the first fold. The cap above
	// limits it to 16K records, so a larger window spans several pages.
	x.pageBits = uint(bits.Len(uint(max(stateCellMinPageSize, staged) - 1)))
	x.pageMask = 1<<x.pageBits - 1
	x.pages = make([]stateCellPage, 0, (n+x.pageMask)>>x.pageBits)
}

// The high six bits choose a table, the next byte is a negative filter,
// and bits from 16 up select an initial slot. A random odd multiplier
// keeps the selected bits independent of a fixed hash prefix layout.
var stateCellWindowMultiplier = rand.Uint64() | 1

func stateCellBucket(hash *cell.Hash) uint64 {
	return binary.LittleEndian.Uint64(hash[:8]) * stateCellWindowMultiplier
}

func (x *stateCellCacheIndex) record(pos int) *storage.EncodedCellRecord {
	return &x.pages[pos>>x.pageBits].records[pos&x.pageMask]
}

func (x *stateCellCacheIndex) memo(pos int) *atomic.Pointer[cell.Cell] {
	return &x.pages[pos>>x.pageBits].decoded[pos&x.pageMask]
}

// A slot is a 1-based position with a byte tag to reject misses before
// dereferencing random records. 56 bits address 4 EiB of 64-byte records.
// Every positive lookup still compares all 32 bytes.
func (x *stateCellCacheIndex) lookup(hash cell.Hash, h uint64) (int, int) {
	slots := x.tables[h>>(64-stateCellTableBits)].slots
	if len(slots) == 0 {
		return -1, -1
	}

	mask := len(slots) - 1
	i := int(h>>16) & mask
	for {
		slot := slots[i]
		if slot == 0 {
			return -1, i
		}
		if byte(slot) == byte(h>>(56-stateCellTableBits)) {
			pos := int(slot>>8) - 1
			if x.record(pos).Hash == hash {
				return pos, i
			}
		}
		i = (i + 1) & mask
	}
}

// Linear probing always has an empty slot. Grow the affected table
// before inserting past roughly one-third occupancy.
func (x *stateCellCacheIndex) grow(t *stateCellTable, h uint64) int {
	slots := make([]uint64, max(64, len(t.slots)*2))
	mask := len(slots) - 1
	for _, slot := range t.slots {
		if slot == 0 {
			continue
		}

		prev := x.record(int(slot>>8) - 1)
		i := int(stateCellBucket(&prev.Hash)>>16) & mask
		for slots[i] != 0 {
			i = (i + 1) & mask
		}
		slots[i] = slot
	}
	t.slots = slots

	i := int(h>>16) & mask
	for slots[i] != 0 {
		i = (i + 1) & mask
	}
	return i
}

func (x *stateCellCacheIndex) append(record storage.EncodedCellRecord, h uint64, slot int) int {
	pos := x.count
	if pos&x.pageMask == 0 {
		x.pages = append(x.pages, stateCellPage{
			records: make([]storage.EncodedCellRecord, x.pageMask+1),
			decoded: make([]atomic.Pointer[cell.Cell], x.pageMask+1),
		})
	}

	t := &x.tables[h>>(64-stateCellTableBits)]
	if 3*t.used >= len(t.slots) {
		slot = x.grow(t, h)
	}
	t.slots[slot] = uint64(pos+1)<<8 | uint64(byte(h>>(56-stateCellTableBits)))
	t.used++

	*x.record(pos) = record
	x.count++
	return pos
}

func (x *stateCellCacheIndex) appendChunks(dst [][]storage.EncodedCellRecord) [][]storage.EncodedCellRecord {
	remaining := x.count
	for _, page := range x.pages {
		n := min(remaining, len(page.records))
		dst = append(dst, page.records[:n:n])
		remaining -= n
	}
	return dst
}
