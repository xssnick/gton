package externalmsg

import (
	"errors"
	"math"
	"os"
	"strings"
	"testing"

	"github.com/xssnick/tonutils-go/address"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

func TestExternalCheckUsesNextAlignedBlockLT(t *testing.T) {
	for stateLT, want := range map[uint64]uint64{
		0: 1_000_000, 999_999: 1_000_000, 1_000_000: 2_000_000,
		math.MaxInt64: 9_223_372_036_855_000_000,
	} {
		got, err := nextCheckBlockLT(stateLT)
		if err != nil || got != want {
			t.Fatalf("state LT %d: next block LT %d, want %d, err %v", stateLT, got, want, err)
		}
	}
	if _, err := nextCheckBlockLT(math.MaxUint64); err == nil {
		t.Fatal("accepted a block LT that cannot advance")
	}
}

func TestExternalCheckValidatesImportBeforeSerializedSize(t *testing.T) {
	raw, err := os.ReadFile("../testdata/blockchain_config_mainnet.boc")
	if err != nil {
		t.Fatal(err)
	}
	configRoot, err := cell.FromBOC(raw)
	if err != nil {
		t.Fatal(err)
	}
	config, err := tvm.PrepareBlockchainConfig(configRoot)
	if err != nil {
		t.Fatal(err)
	}
	accountID := [32]byte{0xc4}
	block, err := config.NewBlockContext(tvm.BlockOptions{Now: 1_750_000_000, BlockLTUint64: 1_000_000, ConfigAddress: &accountID})
	if err != nil {
		t.Fatal(err)
	}
	addr := address.NewAddress(0, 0xff, accountID[:])
	body, root, msg := testExternalMessageBOC(t, addr)
	size := len(body) + 4096
	state := &tlb.AccountState{}
	shard := &tlb.ShardAccount{Account: cell.BeginCell().MustStoreBoolBit(false).EndCell(), LastTransHash: make([]byte, 32)}
	checker := &Checker{tvm: tvm.NewTVM()}
	accepted, err := checker.checkAccepted(block, shard, state, root, msg, size, 1_000_000)
	var sizeErr *tvm.ExternalMessageTooLargeError
	if accepted || !errors.As(err, &sizeErr) {
		t.Fatalf("admission of oversized encoding = %t, %v", accepted, err)
	}
	if sizeErr.Size != uint64(size) || sizeErr.Limit < uint64(len(body)) || sizeErr.Limit >= sizeErr.Size {
		t.Fatalf("unexpected size error: %v", sizeErr)
	}

	other := address.NewAddress(0, 0, accountID[:])
	_, otherRoot, otherMsg := testExternalMessageBOC(t, other)
	accepted, err = checker.checkAccepted(block, shard, state, otherRoot, otherMsg, size, 1_000_000)
	if accepted || err == nil || errors.As(err, &sizeErr) || !strings.Contains(err.Error(), "import fee") {
		t.Fatalf("expected admission to fail first at the import fee: %t, %v", accepted, err)
	}
}
