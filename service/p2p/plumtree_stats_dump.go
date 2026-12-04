package p2p

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"time"

	tonnodeapi "github.com/xssnick/tonutils-go/adnl/node"
	"github.com/xssnick/tonutils-go/tl"
	"github.com/xssnick/tonutils-go/ton"
)

const (
	plumtreeStatsExchangeKind  = "overlay.plumtreeStatsExchange"
	plumtreeStatsDumpFileLimit = 128 << 20
	plumtreeStatsExchangeLimit = 128
)

func init() {
	tl.Register(PlumtreeStatsExchange{}, "overlay.plumtreeStatsExchange overlay:int256 overlay_type:string shard:tonNode.shardId records:(vector overlay.plumtreeStatsRecord) = overlay.PlumtreeStatsExchange")
}

type PlumtreeStatsExchange struct {
	Overlay     []byte                `tl:"int256"`
	OverlayType string                `tl:"string"`
	Shard       tonnodeapi.ShardID    `tl:"struct"`
	Records     []PlumtreeStatsRecord `tl:"vector struct"`
}

// The TL schema uses bare records. Bound both vector levels while parsing.
func (m *PlumtreeStatsExchange) Parse(data []byte) ([]byte, error) {
	cursor := plumtreeWireCursor{buf: data, copyPayload: true}
	overlay, err := cursor.readInt256()
	if err != nil {
		return nil, err
	}
	if len(cursor.buf) == 0 || cursor.buf[0] == 0 || cursor.buf[0] >= 25 {
		return nil, errors.New("invalid Plumtree stats overlay type")
	}
	kind, err := cursor.readBytes()
	if err != nil {
		return nil, err
	}
	if len(cursor.buf) < 16 {
		return nil, errPlumtreeWireShort
	}
	shard := tonnodeapi.ShardID{Workchain: int32(binary.LittleEndian.Uint32(cursor.buf)), Shard: int64(binary.LittleEndian.Uint64(cursor.buf[4:]))}
	count := binary.LittleEndian.Uint32(cursor.buf[12:])
	cursor.buf = cursor.buf[16:]
	if count > plumtreeStatsExchangeLimit || uint64(count)*68 > uint64(len(cursor.buf)) {
		return nil, errors.New("invalid Plumtree stats record count")
	}
	records := make([]PlumtreeStatsRecord, count)
	for i := range records {
		if records[i], err = cursor.readStatsRecord(); err != nil {
			return nil, err
		}
	}
	*m = PlumtreeStatsExchange{Overlay: overlay, OverlayType: string(kind), Shard: shard, Records: records}
	return cursor.buf, nil
}

func (m *PlumtreeStatsExchange) valid() bool {
	if len(m.Overlay) != 32 || len(m.OverlayType) == 0 || len(m.OverlayType) >= 25 || len(m.Records) == 0 || len(m.Records) > plumtreeStatsExchangeLimit {
		return false
	}
	for _, record := range m.Records {
		src, err := NewPeerID(record.Source)
		if err != nil || src.IsZero() || record.Epoch < 0 || record.TreeIndex <= 0 || record.TreeIndex >= plumtreeTreeSlots ||
			len(record.EagerSimple) > plumtreeRegularEagerLimit || len(record.EagerRotating) > plumtreeRegularEagerLimit ||
			record.DeliveredBroadcast < 0 || record.PartsInP99 < 0 || record.PartsInP99 > plumtreeFECTotalParts ||
			record.UsefulAverageMS < 0 || record.UsefulMaximumMS < 0 || record.UsefulP99MS < 0 {
			return false
		}
	}
	return true
}

type plumtreeStatsDump struct {
	exchange PlumtreeStatsExchange
	from     PeerID
	at       time.Time
}

func (n *Node) enqueuePlumtreeStatsDump(exchange PlumtreeStatsExchange, from PeerID) {
	if n.plumtreeStatsDumps == nil || len(exchange.Records) == 0 {
		return
	}
	select {
	case n.plumtreeStatsDumps <- plumtreeStatsDump{exchange, from, time.Now()}:
	default:
		n.log.Debug().Msg("Plumtree stats file queue is full")
	}
}

func (n *Node) runPlumtreeStatsExchange(ctx context.Context) {
	now := time.Now()
	epoch := now.Truncate(plumtreeStatsEpochDuration)
	for {
		// C++ selects one instant between minute 15 and minute 30 of each UTC hour.
		window := plumtreeStatsEpochDuration / 4
		at := epoch.Add(window + time.Duration(rand.Int64N(int64(window)+1)))
		timer := time.NewTimer(time.Until(at))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
			n.collectPlumtreeStats()
		}
		epoch = time.Now().Truncate(plumtreeStatsEpochDuration).Add(plumtreeStatsEpochDuration)
	}
}

func (n *Node) collectPlumtreeStats() {
	if n.plumtreeStatsDumps != nil {
		for _, sub := range n.subscriptionsSnapshot() {
			if sub.plumtree == nil || !sub.spec.isPublicShard() || !sub.isActive() {
				continue
			}
			n.enqueuePlumtreeStatsDump(sub.plumtreeStatsExchange("public"), sub.node.localID)
		}
	}

	collector, err := n.fastSyncSubscriptionForBlock(ton.BlockIDExt{Workchain: -1, Shard: topShard})
	if err != nil || collector == nil || !collector.fastSync.spec.localValidator || !collector.isActive() {
		return
	}
	const maxOverlays = 4
	selected := 0
	for _, sub := range collector.node.subscriptionsSnapshot() {
		if sub.fastSync == nil || sub.plumtree == nil || !sub.isActive() {
			continue
		}
		exchange := sub.plumtreeStatsExchange("protected")
		if len(exchange.Records) == 0 {
			continue
		}
		n.enqueuePlumtreeStatsDump(exchange, collector.node.localID)
		if len(exchange.Records) > plumtreeStatsExchangeLimit {
			exchange.Records = exchange.Records[:plumtreeStatsExchangeLimit]
		}
		wire, err := tl.Serialize(exchange, true)
		if err != nil {
			n.log.Debug().Err(err).Msg("could not encode protected Plumtree stats")
			continue
		}
		enqueueLocalBlockFEC(collector, plumtreeStatsExchangeKind, wire)
		selected++
		if selected == maxOverlays {
			return
		}
	}
}

func (s *overlaySubscription) plumtreeStatsExchange(kind string) PlumtreeStatsExchange {
	return PlumtreeStatsExchange{
		Overlay: s.spec.ShortID, OverlayType: kind,
		Shard:   tonnodeapi.ShardID{Workchain: s.spec.Workchain, Shard: s.spec.Shard},
		Records: s.plumtree.stats.Records(),
	}
}

type plumtreeStatsJSONRecord struct {
	Type               string   `json:"@type"`
	Source             []byte   `json:"src"`
	Epoch              int32    `json:"epoch"`
	TreeIndex          int32    `json:"tree_index"`
	EagerSimple        []string `json:"eager_0"`
	EagerRotating      []string `json:"eager_index"`
	DeliveredBroadcast int32    `json:"delivered_bcsts"`
	PartsInP99         int32    `json:"parts_in_p99_bcsts"`
	UsefulAverageMS    int32    `json:"useful_avg_ms"`
	UsefulMaximumMS    int32    `json:"useful_max_ms"`
	UsefulP99MS        int32    `json:"useful_p99_ms"`
}

type plumtreeStatsJSONShard struct {
	Type      string `json:"@type"`
	Workchain int32  `json:"workchain"`
	Shard     int64  `json:"shard,string"`
}

type plumtreeStatsJSONDump struct {
	Type         string                    `json:"@type"`
	Overlay      []byte                    `json:"overlay"`
	OverlayType  string                    `json:"overlay_type"`
	Shard        plumtreeStatsJSONShard    `json:"shard"`
	ReceivedFrom []byte                    `json:"received_from"`
	ReceivedAt   float64                   `json:"received_at"`
	Records      []plumtreeStatsJSONRecord `json:"records"`
}

func plumtreeLongStrings(values []int64) []string {
	items := make([]string, len(values))
	for i, value := range values {
		items[i] = strconv.FormatInt(value, 10)
	}
	return items
}

func (d plumtreeStatsDump) jsonRecord() plumtreeStatsJSONDump {
	e := d.exchange
	records := make([]plumtreeStatsJSONRecord, len(e.Records))
	for i, r := range e.Records {
		records[i] = plumtreeStatsJSONRecord{
			"overlay.plumtreeStatsRecord", r.Source, r.Epoch, r.TreeIndex,
			plumtreeLongStrings(r.EagerSimple), plumtreeLongStrings(r.EagerRotating), r.DeliveredBroadcast,
			r.PartsInP99, r.UsefulAverageMS, r.UsefulMaximumMS, r.UsefulP99MS,
		}
	}
	return plumtreeStatsJSONDump{
		"overlay.plumtreeStatsDump", e.Overlay, e.OverlayType,
		plumtreeStatsJSONShard{"tonNode.shardId", e.Shard.Workchain, e.Shard.Shard},
		d.from[:], float64(d.at.UnixNano()) / 1e9, records,
	}
}

func (n *Node) runPlumtreeStatsWriter(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case dump := <-n.plumtreeStatsDumps:
			if err := appendPlumtreeStats(n.plumtreeStatsFile, dump, plumtreeStatsDumpFileLimit); err != nil {
				n.log.Warn().Err(err).Str("path", n.plumtreeStatsFile).Msg("could not write Plumtree stats")
			}
		}
	}
}

// Only the file worker writes or rotates this file. The next append creates a
// fresh file after a successful rename, including when the node restarts.
func appendPlumtreeStats(path string, dump plumtreeStatsDump, limit int64) error {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0600)
	if err != nil {
		return err
	}
	if err = json.NewEncoder(f).Encode(dump.jsonRecord()); err != nil {
		_ = f.Close()
		return err
	}
	stat, err := f.Stat()
	closeErr := f.Close()
	if err != nil || closeErr != nil {
		return errors.Join(err, closeErr)
	}
	if stat.Size() > limit {
		if err = os.Rename(path, path+".1"); err != nil {
			return fmt.Errorf("rotate Plumtree stats: %w", err)
		}
	}
	return nil
}
