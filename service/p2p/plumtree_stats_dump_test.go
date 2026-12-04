package p2p

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	tonnodeapi "github.com/xssnick/tonutils-go/adnl/node"
	"github.com/xssnick/tonutils-go/tl"
)

func TestPlumtreeStatsExchangeBareRecordsAndParseLimits(t *testing.T) {
	if plan := planFastSyncRebroadcast(plumtreeStatsExchangeKind, 100); plan.mode != rebroadcastModeFEC || plan.flags != 0 {
		t.Fatalf("protected stats exchange send plan = %+v", plan)
	}

	src := PeerID{0x22}
	record := PlumtreeStatsRecord{Source: src[:], Epoch: 123, TreeIndex: 13, EagerSimple: []int64{math.MinInt64}}
	msg := PlumtreeStatsExchange{Overlay: src[:], OverlayType: "protected", Shard: tonnodeapi.ShardID{Workchain: -1, Shard: topShard}, Records: []PlumtreeStatsRecord{record}}
	body, err := tl.Serialize(msg, true)
	if err != nil {
		t.Fatal(err)
	}
	const countOffset = 4 + 32 + 12 + 12
	if !bytes.Equal(body[countOffset+4:countOffset+36], src[:]) {
		t.Fatal("the C++ vector elements are bare stats records")
	}
	var result PlumtreeStatsExchange
	if rest, err := tl.Parse(&result, body, true); err != nil || len(rest) != 0 || !result.valid() {
		t.Fatalf("parse stats exchange: %v, trailing %d", err, len(rest))
	}
	if result.Records[0].EagerSimple[0] != math.MinInt64 || result.Shard != msg.Shard {
		t.Fatal("stats exchange corrupted IDs or counters")
	}
	binary.LittleEndian.PutUint32(body[countOffset:], plumtreeStatsExchangeLimit+1)
	if _, err := tl.Parse(&result, body, true); err == nil {
		t.Fatal("accepted oversized stats vector")
	}
}

func TestPlumtreeStatsFileJSONLAppendAndRotation(t *testing.T) {
	overlay := PeerID{0x31}
	src := PeerID{0x32}
	dump := plumtreeStatsDump{exchange: PlumtreeStatsExchange{
		Overlay: overlay[:], OverlayType: "public", Shard: tonnodeapi.ShardID{Workchain: 0, Shard: topShard},
		Records: []PlumtreeStatsRecord{{Source: src[:], Epoch: 9, TreeIndex: 3, EagerSimple: []int64{math.MinInt64}}},
	}, from: src, at: time.Unix(10, 500_000_000)}
	path := filepath.Join(t.TempDir(), "stats.jsonl")
	if err := appendPlumtreeStats(path, dump, 1<<20); err != nil {
		t.Fatal(err)
	}
	if err := appendPlumtreeStats(path, dump, 1); err != nil {
		t.Fatal(err)
	}
	buf, err := os.ReadFile(path + ".1")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(buf)), "\n")
	if len(lines) != 2 {
		t.Fatalf("rotation lost earlier lines: %d", len(lines))
	}
	for _, line := range lines {
		var d map[string]any
		if err := json.Unmarshal([]byte(line), &d); err != nil {
			t.Fatal(err)
		}
		if d["@type"] != "overlay.plumtreeStatsDump" || d["received_at"] != 10.5 || d["received_from"] != base64.StdEncoding.EncodeToString(src[:]) {
			t.Fatalf("incorrect TL JSON envelope: %s", line)
		}
		if shard := d["shard"].(map[string]any); shard["shard"] != "-9223372036854775808" {
			t.Fatalf("incorrect 64-bit shard: %v", shard)
		}
		rec := d["records"].([]any)[0].(map[string]any)
		if rec["eager_0"].([]any)[0] != "-9223372036854775808" || len(rec["eager_index"].([]any)) != 0 {
			t.Fatalf("incorrect JSON TL vectors: %v", rec)
		}
	}
	if err := appendPlumtreeStats(path, dump, 1<<20); err != nil {
		t.Fatal(err)
	}
	if stat, err := os.Stat(path); err != nil || stat.Size() < 1 {
		t.Fatalf("new file was not opened after rotation: %v", err)
	}
}

func TestProtectedStatsCollectorRequiresTrustedMasterchainBroadcast(t *testing.T) {
	n := newTestNode(t)
	n.plumtreeStatsDumps = make(chan plumtreeStatsDump, 1)
	sub := testOverlaySubscription(&overlaySubscription{node: n, spec: overlaySpec{Kind: overlayKindFastSync, Workchain: -1}, fastSync: &fastSyncOverlayRuntime{}, log: discardLogger()})
	peer := testPeerID("validator")
	msg := PlumtreeStatsExchange{Overlay: peer[:], OverlayType: "protected", Records: []PlumtreeStatsRecord{{Source: peer[:], Epoch: 7, TreeIndex: 4}}}
	receive := func(trusted bool) {
		_, err := sub.classifyBroadcastPayload(nil, msg, &broadcastPayload{msg: msg}, DeliveryFEC, trusted, peer)
		if err != nil {
			t.Fatal(err)
		}
	}
	receive(false)
	if len(n.plumtreeStatsDumps) != 0 {
		t.Fatal("accepted stats from a non-validator")
	}
	receive(true)
	receive(true)
	if len(n.plumtreeStatsDumps) != 1 {
		t.Fatal("expected one bounded dump from the validator")
	}
	if dump := <-n.plumtreeStatsDumps; dump.from != peer {
		t.Fatal("dump lost its authenticated sender")
	}
}
