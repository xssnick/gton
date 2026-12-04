package collator

import (
	"context"
	"testing"
)

// The historical C++ bench-collate run on mainnet-heavy admitted 741 internals
// (753 transactions, 557695 gas). Replaying the previous descriptor policy
// reproduces all three values. Testnet 0cf60d69 instead charges each pending
// descriptor 160 bytes and materializes the dictionaries after admission.
//
// The new thresholds below come from running the upstream estimate_block_size
// and fits methods on every Go admission sample for this fixture. After 725
// imports there are 1450 pending descriptors and the estimate is 1048341
// bytes. After 726 it is 1049846. Gas, LT and collated data fit on both rows.
// These are C++ formula results on Go accounting inputs. The transaction and
// gas totals below are the Go block produced by that cutoff.
func TestMainnetHeavyDescriptorAdmissionBoundary(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("heavy mainnet collation is slow")
	}

	// The C++ terms in wire-accounting order: base, bits, cells, internal
	// refs, external refs, transactions, extra out messages, unflushed
	// descriptors and the predecessor-account paths. Library diff is zero.
	const bytesAfter725 = 2000 + (2_215_447 >> 3) + 7_642*12 + 11_876*3 +
		2_233*40 + 725*200 + 100*300 + 1_450*160 + 145_759
	for _, tc := range []struct {
		name      string
		byteLimit uint64
		imported  uint32
	}{
		{"mainnet limit", 1 << 20, 726},
		{"at estimate", bytesAfter725, 725},
		{"one byte above estimate", bytesAfter725 + 1, 726},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := benchMainnetCollatedRequest(t, benchMainnetHeavyRepeat)
			limit := &req.Masterchain.Config.basechain.limits.bytes[LoadNormal]
			if *limit != 1<<20 {
				t.Fatalf("fixture normal byte limit is %d, want %d", *limit, 1<<20)
			}
			*limit = tc.byteLimit

			candidate, err := testBuilder().BuildShard(context.Background(), req)
			if err != nil {
				t.Fatal(err)
			}
			stats := candidate.Stats
			if stats.OverloadReason != OverloadBlockLimit || stats.EnqueuedMessages == 0 {
				t.Fatalf("expected a full block, got overload reason %v and %d enqueued messages",
					stats.OverloadReason, stats.EnqueuedMessages)
			}
			if stats.InternalsImported != tc.imported {
				t.Fatalf("limit %d admitted %d internals, want %d", tc.byteLimit, stats.InternalsImported, tc.imported)
			}
			if tc.byteLimit == 1<<20 && (stats.Transactions != 738 || stats.GasUsed != 553387) {
				t.Fatalf("produced %d transactions and used %d gas, want 738 and 553387", stats.Transactions, stats.GasUsed)
			}
		})
	}
}
