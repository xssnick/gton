package registry

import (
	"testing"

	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

func registryMasterInfo(t *testing.T, flags uint64, afterKey bool, stats *cell.Cell) *cell.Cell {
	t.Helper()
	prevBlocks := cell.BeginCell().MustStoreBoolBit(false).MustStoreBoolBit(false).MustStoreUInt(0, 64)
	lastKey := registryTestCell(t, &tlb.ExtBlkRef{SeqNo: 41, RootHash: make([]byte, 32), FileHash: make([]byte, 32)})
	return cell.BeginCell().MustStoreUInt(flags, 16).
		MustStoreUInt(0, 32).MustStoreUInt(0, 32).MustStoreBoolBit(false).
		MustStoreBuilder(prevBlocks).MustStoreBoolBit(afterKey).
		MustStoreBoolBit(true).MustStoreBuilder(lastKey.ToBuilder()).
		MustStoreBuilder(stats.ToBuilder()).EndCell()
}

func TestLastKeyBlockWithCreatorStats(t *testing.T) {
	stats := cell.BeginCell().MustStoreUInt(0x17, 8).MustStoreBoolBit(false).EndCell()
	extended := cell.BeginCell().MustStoreUInt(0x34, 8).MustStoreBoolBit(false).MustStoreUInt(0, 32).EndCell()

	for _, tail := range []*cell.Cell{stats, extended} {
		state := State{masterInfo: registryMasterInfo(t, 1, false, tail)}
		if got, err := state.lastKeyBlock(42); err != nil || got != 41 {
			t.Errorf("previous key block with %s: got %d, err %v", tail.Dump(), got, err)
		}

		state.masterInfo = registryMasterInfo(t, 1, true, tail)
		if got, err := state.lastKeyBlock(42); err != nil || got != 42 {
			t.Errorf("current key block with %s: got %d, err %v", tail.Dump(), got, err)
		}
	}
}

func TestLastKeyBlockRejectsMalformedCreatorStats(t *testing.T) {
	stats := cell.BeginCell().MustStoreUInt(0x17, 8).MustStoreBoolBit(false).EndCell()
	for name, info := range map[string]*cell.Cell{
		"unknown flags":        registryMasterInfo(t, 2, false, cell.BeginCell().EndCell()),
		"unexpected stats":     registryMasterInfo(t, 0, false, stats),
		"missing stats":        registryMasterInfo(t, 1, false, cell.BeginCell().EndCell()),
		"unknown tag":          registryMasterInfo(t, 1, false, cell.BeginCell().MustStoreUInt(0xFF, 8).MustStoreBoolBit(false).EndCell()),
		"missing root":         registryMasterInfo(t, 1, false, cell.BeginCell().MustStoreUInt(0x17, 8).MustStoreBoolBit(true).EndCell()),
		"missing augmentation": registryMasterInfo(t, 1, false, cell.BeginCell().MustStoreUInt(0x34, 8).MustStoreBoolBit(false).EndCell()),
		"trailing bit":         registryMasterInfo(t, 1, false, stats.ToBuilder().MustStoreBoolBit(true).EndCell()),
		"trailing reference":   registryMasterInfo(t, 1, false, stats.ToBuilder().MustStoreRef(stats).EndCell()),
	} {
		state := State{masterInfo: info}
		if _, err := state.lastKeyBlock(42); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
}
