package p2p

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/xssnick/gton/service/blockproof"
	sharddomain "github.com/xssnick/gton/service/shard"
	tnstore "github.com/xssnick/gton/service/storage"
	"github.com/xssnick/tonutils-go/adnl"
	"github.com/xssnick/tonutils-go/adnl/keys"
	tonnodeapi "github.com/xssnick/tonutils-go/adnl/node"
	"github.com/xssnick/tonutils-go/adnl/overlay"
	"github.com/xssnick/tonutils-go/adnl/rldp"
	"github.com/xssnick/tonutils-go/tl"
	"github.com/xssnick/tonutils-go/ton"
)

const maxPeerSliceRequestSize = 1 << 24

func init() {
	tl.Register(PreparedProofEmpty{}, "tonNode.preparedProofEmpty = tonNode.PreparedProof")
	tl.Register(PreparedProof{}, "tonNode.preparedProof = tonNode.PreparedProof")
	tl.Register(PreparedProofLink{}, "tonNode.preparedProofLink = tonNode.PreparedProof")
	tl.Register(Prepared{}, "tonNode.prepared = tonNode.Prepared")
	tl.Register(NotFound{}, "tonNode.notFound = tonNode.Prepared")
	tl.Register(Capabilities{}, "tonNode.capabilities#f5bf60c0 version_major:int version_minor:int flags:# = tonNode.Capabilities")
	tl.Register(ArchiveNotFound{}, "tonNode.archiveNotFound = tonNode.ArchiveInfo")
	tl.Register(ArchiveInfo{}, "tonNode.archiveInfo id:long = tonNode.ArchiveInfo")
	forgetPeerConstructorID = tl.Register(ForgetPeer{}, "tonNode.forgetPeer = tonNode.ForgetPeer")
	tl.Register(GetCapabilities{}, "tonNode.getCapabilities = tonNode.Capabilities")
	tl.Register(GetArchiveInfo{}, "tonNode.getArchiveInfo masterchain_seqno:int = tonNode.ArchiveInfo")
	tl.Register(GetShardArchiveInfo{}, "tonNode.getShardArchiveInfo masterchain_seqno:int shard_prefix:tonNode.shardId = tonNode.ArchiveInfo")
	tl.Register(GetArchiveSlice{}, "tonNode.getArchiveSlice archive_id:long offset:long max_size:int = tonNode.Data")
	tl.Register(PrepareBlock{}, "tonNode.prepareBlock block:tonNode.blockIdExt = tonNode.Prepared")
	tl.Register(PrepareBlockProof{}, "tonNode.prepareBlockProof block:tonNode.blockIdExt allow_partial:Bool = tonNode.PreparedProof")
	tl.Register(PrepareKeyBlockProof{}, "tonNode.prepareKeyBlockProof block:tonNode.blockIdExt allow_partial:Bool = tonNode.PreparedProof")
	tl.Register(DownloadBlockProof{}, "tonNode.downloadBlockProof block:tonNode.blockIdExt = tonNode.Data")
	tl.Register(DownloadKeyBlockProof{}, "tonNode.downloadKeyBlockProof block:tonNode.blockIdExt = tonNode.Data")
	tl.Register(DownloadBlockProofLink{}, "tonNode.downloadBlockProofLink block:tonNode.blockIdExt = tonNode.Data")
	tl.Register(DownloadKeyBlockProofLink{}, "tonNode.downloadKeyBlockProofLink block:tonNode.blockIdExt = tonNode.Data")
	tl.Register(IhrMessage{}, "tonNode.ihrMessage data:bytes = tonNode.IhrMessage")
	tl.Register(IhrMessageBroadcast{}, "tonNode.ihrMessageBroadcast message:tonNode.ihrMessage = tonNode.Broadcast")
}

type PreparedProofEmpty struct{}
type PreparedProof struct{}
type PreparedProofLink struct{}
type Prepared struct{}
type NotFound struct{}
type ArchiveNotFound struct{}
type ForgetPeer struct{}
type GetCapabilities struct{}

type Capabilities struct {
	VersionMajor int32  `tl:"int"`
	VersionMinor int32  `tl:"int"`
	Flags        uint32 `tl:"flags"`
}

type ArchiveInfo struct {
	ID int64 `tl:"long"`
}

type GetArchiveInfo struct {
	MasterchainSeqno int32 `tl:"int"`
}

type GetShardArchiveInfo struct {
	MasterchainSeqno int32              `tl:"int"`
	ShardPrefix      tonnodeapi.ShardID `tl:"struct"`
}

type GetArchiveSlice struct {
	ArchiveID int64 `tl:"long"`
	Offset    int64 `tl:"long"`
	MaxSize   int32 `tl:"int"`
}

type PrepareBlock struct {
	Block ton.BlockIDExt `tl:"struct"`
}

type PrepareBlockProof struct {
	Block        ton.BlockIDExt `tl:"struct"`
	AllowPartial bool           `tl:"bool"`
}

type PrepareKeyBlockProof struct {
	Block        ton.BlockIDExt `tl:"struct"`
	AllowPartial bool           `tl:"bool"`
}

type DownloadBlockProof struct {
	Block ton.BlockIDExt `tl:"struct"`
}

type DownloadKeyBlockProof struct {
	Block ton.BlockIDExt `tl:"struct"`
}

type DownloadBlockProofLink struct {
	Block ton.BlockIDExt `tl:"struct"`
}

type DownloadKeyBlockProofLink struct {
	Block ton.BlockIDExt `tl:"struct"`
}

type IhrMessage struct {
	Data []byte `tl:"bytes"`
}

type IhrMessageBroadcast struct {
	Message IhrMessage `tl:"struct"`
}

var errOverlayInactive = errors.New("overlay is inactive")
var forgetPeerConstructorID uint32

var (
	overlayPingQueryID          = tl.CRC("overlay.ping = overlay.Pong")
	overlayRandomPeersQueryID   = tl.CRC("overlay.getRandomPeers peers:overlay.nodes = overlay.Nodes")
	overlayRandomPeersV2QueryID = tl.CRC("overlay.getRandomPeersV2 peers:overlay.nodesV2 = overlay.NodesV2")
)

// inboundQuery is one served query, independent of whether the sender is
// attached to this overlay. A detached sender carries no wrappers, so the
// liveness row and the answer transport are supplied separately.
type inboundQuery struct {
	source PeerID
	addr   string
	row    *overlayPeer              // liveness row; nil when unknown
	forget func(ctx context.Context) // told the overlay is inactive
	answer func(ctx context.Context, resp tl.Serializable) error
}

// serveInboundQuery is the shared body of every inbound query path: admission,
// liveness, dispatch and the answer. Keeping detached senders on exactly this
// path is what makes it safe to stop attaching every peer — an unattached peer
// must still be served, or it marks us unreliable and drops us.
func (s *overlaySubscription) serveInboundQuery(query inboundQuery, data any) error {
	// An attached ADNL/RLDP handler can still be running while a registry
	// update retires its transport attachment.
	if s.fastSync != nil && !s.fastSync.contains(query.source) {
		return errDetachedUnknownOverlay
	}
	if !s.node.beginInbound() {
		return nil
	}
	defer s.node.finishInbound()

	if query.row != nil && query.row.noteReceive() {
		s.peerPromoted(query.row)
	}

	ctx, cancel := context.WithTimeout(s.node.runCtx, peerQueryTimeout)
	defer cancel()

	resp, err := s.handlePeerQueryFrom(ctx, query.source, query.addr, data)
	if errors.Is(err, errOverlayInactive) && query.forget != nil {
		query.forget(ctx)
	}
	if errors.Is(err, context.Canceled) {
		return nil
	}
	if err != nil {
		return err
	}
	if err = query.answer(ctx, resp); errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

// serveDetachedADNLQuery answers a query from a peer that holds no attachment to
// this overlay. Without it, a peer we are not attached to is silently ignored:
// tonutils drops the query with "got query for unregistered overlay", the peer
// never gets its blocks, proofs or Pong, marks us unreliable and evicts us.
func (s *overlaySubscription) serveDetachedADNLQuery(pooled *pooledPeer, msg *adnl.MessageQuery, unwrapped tl.Serializable) error {
	s.noteDirectoryActivity(pooled.id, pooled.adnl.RemoteAddr())
	return s.serveInboundQuery(inboundQuery{
		source: pooled.id,
		addr:   pooled.adnl.RemoteAddr(),
		row:    s.rosterRow(pooled.id),
		forget: func(ctx context.Context) { s.sendDetachedForgetPeer(ctx, pooled) },
		answer: func(ctx context.Context, resp tl.Serializable) error {
			return pooled.adnl.Answer(ctx, msg.ID, resp)
		},
	}, unwrapped)
}

func (s *overlaySubscription) serveDetachedRLDPQuery(pooled *pooledPeer, transferID []byte, query *rldp.Query, unwrapped tl.Serializable) error {
	s.noteDirectoryActivity(pooled.id, pooled.adnl.RemoteAddr())
	return s.serveInboundQuery(inboundQuery{
		source: pooled.id,
		addr:   pooled.adnl.RemoteAddr(),
		row:    s.rosterRow(pooled.id),
		forget: func(ctx context.Context) { s.sendDetachedForgetPeer(ctx, pooled) },
		answer: func(ctx context.Context, resp tl.Serializable) error {
			return pooled.rldp.SendAnswer(
				ctx,
				query.MaxAnswerSize,
				query.Timeout,
				query.ID,
				transferID,
				resp,
			)
		},
	}, unwrapped)
}

// sendDetachedForgetPeer tells an unattached peer to drop us, over its pooled
// transport: the attached path goes through the overlay broadcast peer, which a
// detached sender does not have.
func (s *overlaySubscription) sendDetachedForgetPeer(ctx context.Context, pooled *pooledPeer) {
	_ = pooled.adnl.SendCustomMessage(ctx, overlay.WrapMessage(s.spec.ShortID, ForgetPeer{}))
}

func (s *overlaySubscription) rosterRow(id PeerID) *overlayPeer {
	s.mx.Lock()
	defer s.mx.Unlock()

	return s.peers[id]
}

func (s *overlaySubscription) answerADNLQuery(peer *overlayPeer, wire *overlay.ADNLOverlayWrapper, msg *adnl.MessageQuery) error {
	return s.serveInboundQuery(inboundQuery{
		source: peer.id,
		addr:   peer.addr,
		row:    peer,
		forget: func(ctx context.Context) { s.sendForgetPeer(ctx, peer) },
		answer: func(ctx context.Context, resp tl.Serializable) error {
			return wire.Answer(ctx, msg.ID, resp)
		},
	}, msg.Data)
}

func (s *overlaySubscription) answerRLDPQuery(peer *overlayPeer, wire *overlay.RLDPOverlayWrapper, transferID []byte, query *rldp.Query) error {
	return s.serveInboundQuery(inboundQuery{
		source: peer.id,
		addr:   peer.addr,
		row:    peer,
		forget: func(ctx context.Context) { s.sendForgetPeer(ctx, peer) },
		answer: func(ctx context.Context, resp tl.Serializable) error {
			return wire.SendAnswer(
				ctx,
				query.MaxAnswerSize,
				query.Timeout,
				query.ID,
				transferID,
				resp,
			)
		},
	}, query.Data)
}

func (s *overlaySubscription) handlePeerQuery(
	ctx context.Context,
	peerAddr string,
	req any,
) (tl.Serializable, error) {
	return s.handlePeerQueryFrom(ctx, PeerID{}, peerAddr, req)
}

func (s *overlaySubscription) handlePeerQueryFrom(
	ctx context.Context,
	source PeerID,
	peerAddr string,
	req any,
) (tl.Serializable, error) {
	startedAt := time.Now()
	// Event.Type only evaluates the %T reflection when the event is enabled,
	// keeping the disabled trace/debug paths free of per-query fmt.Sprintf.
	queryLog := s.log.Trace().
		Type("kind", req).
		Str("peer", peerAddr)
	queryLog.Msg("received overlay query")

	if !s.isActive() {
		return nil, errOverlayInactive
	}

	resp, err := s.dispatchPeerQueryFrom(ctx, source, peerAddr, req)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			logEvt := s.log.Debug().
				Err(err).
				Type("kind", req).
				Str("peer", peerAddr)
			logEvt.Msg("failed to answer overlay query")
		}
		return nil, err
	}
	answerLog := s.log.Trace().
		Type("kind", req).
		Type("response", resp).
		Dur("elapsed", time.Since(startedAt)).
		Str("peer", peerAddr)
	answerLog.Msg("answering overlay query")
	return resp, nil
}

func (s *overlaySubscription) sendForgetPeer(ctx context.Context, peer *overlayPeer) {
	_ = peer.broadcastPeer.SendCustomMessage(ctx, ForgetPeer{})
	s.removePeerIfCurrent(peer)
}

func (s *overlaySubscription) dispatchPeerQuery(ctx context.Context, req any) (tl.Serializable, error) {
	return s.dispatchPeerQueryFrom(ctx, PeerID{}, "", req)
}

func (s *overlaySubscription) dispatchPeerQueryFrom(
	ctx context.Context,
	source PeerID,
	peerAddr string,
	req any,
) (tl.Serializable, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}

	// Private transports leave application queries raw. Overlay control
	// queries still belong to the overlay, before its application callback,
	// just as in OverlayImpl::receive_query.
	if raw, ok := req.(tl.Raw); ok && len(raw) >= 4 {
		switch binary.LittleEndian.Uint32(raw) {
		case overlayPingQueryID, overlayRandomPeersQueryID, overlayRandomPeersV2QueryID, repairPlumtreePartConstructorID:
			var parsed tl.Serializable
			rest, err := tl.Parse(&parsed, raw, true)
			if err != nil {
				return nil, err
			}
			if len(rest) != 0 {
				return nil, errors.New("trailing overlay query data")
			}
			req = parsed
		}
	}

	switch query := req.(type) {
	case overlay.Ping:
		return overlay.Pong{}, nil
	case RepairPlumtreePart:
		if s.plumtree == nil {
			return nil, errPlumtreeDisabled
		}
		answer, err := s.plumtree.HandleRepairQuery(ctx, source, query)
		if err != nil {
			return nil, err
		}
		return tl.Raw(answer), nil
	}

	if s.spec.privatePeerRoster() {
		switch req.(type) {
		case overlay.GetRandomPeers, overlay.GetRandomPeersV2:
			return nil, errors.New("overlay is private")
		}
	}
	if s.private != nil {
		if !s.private.begin() {
			return nil, ErrPrivateOverlayClosed
		}
		defer s.private.done()

		if s.private.callbacks.Query == nil {
			return nil, ErrPrivateOverlayHandlerUnavailable
		}
		return s.private.callbacks.Query(ctx, source, req)
	}
	if s.spec.enforcesAcceptQueries() && !s.spec.AcceptQueries {
		return nil, errors.New("this node does not accept queries")
	}

	class, cost := servedQueryCost(req)
	if !s.spec.servedQueryLimiter(&s.node.chainNode().queryLimiters).allow(time.Now(), class, cost) {
		return nil, errQueryRateLimited
	}

	switch query := req.(type) {
	case overlay.GetRandomPeers:
		if s.fastSync != nil {
			return s.handleFastSyncRandomPeersV1(query)
		}
		return s.handleGetRandomPeers(ctx, source, peerAddr, query), nil
	case overlay.GetRandomPeersV2:
		return s.handleGetRandomPeersV2(source, peerAddr, query)
	case GetCapabilities:
		return Capabilities{
			VersionMajor: s.spec.ProtoVersionMajor,
			VersionMinor: s.spec.ProtoVersionMinor,
			Flags:        0,
		}, nil
	case tonnodeapi.DownloadBlockFull:
		return s.serveBlockFull(ctx, query.Block)
	case GetNextBlockDescription:
		return s.serveNextBlockDescription(ctx, query.PrevBlock)
	case DownloadNextBlockFull:
		return s.serveNextBlockFull(ctx, query.PrevBlock)
	case DownloadNextBlocksFull:
		return s.serveNextBlocksFull(ctx, query.PrevBlock, query.MaxBlocks)
	case tonnodeapi.DownloadBlock:
		return s.serveBlockData(ctx, query.Block)
	case PrepareBlock:
		return s.servePrepareBlock(ctx, query.Block)
	case PrepareBlockProof:
		return s.servePrepareBlockProof(ctx, query.Block, query.AllowPartial)
	case PrepareKeyBlockProof:
		return s.servePrepareKeyBlockProof(ctx, query.Block, query.AllowPartial)
	case DownloadBlockProof:
		return s.serveProofData(ctx, tnstore.ServedProofBlock, query.Block)
	case DownloadKeyBlockProof:
		return s.serveProofData(ctx, tnstore.ServedProofKeyBlock, query.Block)
	case DownloadBlockProofLink:
		return s.serveProofData(ctx, tnstore.ServedProofBlockLink, query.Block)
	case DownloadKeyBlockProofLink:
		return s.serveKeyBlockProofLink(ctx, query.Block)
	case PrepareZeroState:
		return s.servePrepareZeroState(ctx, query.Block)
	case DownloadZeroState:
		return s.serveZeroStateData(ctx, query.Block)
	case GetNextKeyBlockIDs:
		return s.serveNextKeyBlockIDs(ctx, query.Block, query.MaxSize)
	case SendExtMessage:
		return nil, errors.New("query not from full-node master")
	case GetOutMsgQueueProof:
		return nil, errors.New("not supported yet")
	case PreparePersistentState:
		return s.servePreparePersistentState(ctx, query.Block, query.MasterchainBlock)
	case DownloadPersistentStateSliceV2:
		return s.servePersistentStateSlice(ctx, query.State, query.Offset, query.MaxSize)
	case GetPersistentStateSizeV2:
		return s.servePersistentStateSize(ctx, query.State)
	case GetArchiveInfo:
		return s.serveArchiveInfo(ctx, query.MasterchainSeqno, -1, topShard)
	case GetShardArchiveInfo:
		return s.serveArchiveInfo(ctx, query.MasterchainSeqno, query.ShardPrefix.Workchain, query.ShardPrefix.Shard)
	case GetArchiveSlice:
		return s.serveArchiveSlice(ctx, query.ArchiveID, query.Offset, query.MaxSize)
	default:
		return nil, fmt.Errorf("unsupported peer query %T", req)
	}
}

func (s *overlaySubscription) serveBlockFull(ctx context.Context, block ton.BlockIDExt) (tl.Serializable, error) {
	full, err := s.node.chainNode().localServedBlockFull(ctx, block)
	if errors.Is(err, tnstore.ErrNotFound) {
		return tonnodeapi.DataFullEmpty{}, nil
	}
	if err != nil {
		return nil, err
	}

	return compressBlockFull(full)
}

func (s *overlaySubscription) serveNextBlockDescription(ctx context.Context, prev ton.BlockIDExt) (tl.Serializable, error) {
	if !isMasterchainBlock(prev) {
		return nil, errors.New("next block allowed only for masterchain")
	}

	meta, err := s.localNextBlockMeta(ctx, prev)
	if errors.Is(err, tnstore.ErrNotFound) {
		return BlockDescriptionEmpty{}, nil
	}
	if err != nil {
		return nil, err
	}

	return BlockDescription{ID: meta.ID}, nil
}

func (s *overlaySubscription) serveNextBlockFull(ctx context.Context, prev ton.BlockIDExt) (tl.Serializable, error) {
	full, err := s.node.chainNode().localNextServedBlockFull(ctx, prev)
	if errors.Is(err, tnstore.ErrNotFound) {
		return tonnodeapi.DataFullEmpty{}, nil
	}
	if err != nil {
		return nil, err
	}

	return compressBlockFull(full)
}

func (s *overlaySubscription) serveBlockData(ctx context.Context, block ton.BlockIDExt) (tl.Serializable, error) {
	data, err := s.node.chainNode().localBlockData(ctx, block)
	if errors.Is(err, tnstore.ErrNotFound) {
		return nil, errors.New("unknown block")
	}
	if err != nil {
		return nil, err
	}
	return tl.Raw(data), nil
}

func (s *overlaySubscription) servePrepareBlock(ctx context.Context, block ton.BlockIDExt) (tl.Serializable, error) {
	meta, err := s.localBlockMeta(ctx, block, tnstore.BlockMetaHasBlockData)
	if err != nil {
		if errors.Is(err, tnstore.ErrNotFound) {
			return NotFound{}, nil
		}
		return nil, err
	}
	if !meta.Has(tnstore.BlockMetaHasBlockData) {
		return NotFound{}, nil
	}

	return Prepared{}, nil
}

func (s *overlaySubscription) servePrepareBlockProof(ctx context.Context, block ton.BlockIDExt, allowPartial bool) (tl.Serializable, error) {
	if block.SeqNo == 0 {
		return nil, errors.New("cannot download proof for zero state")
	}

	meta, err := s.localBlockMeta(ctx, block, tnstore.BlockMetaHasProofBlock)
	if errors.Is(err, tnstore.ErrNotFound) {
		return PreparedProofEmpty{}, nil
	}
	if err != nil {
		return nil, err
	}

	if meta.Has(tnstore.BlockMetaHasProofBlock) {
		if isMasterchainBlock(block) {
			return PreparedProof{}, nil
		}
		return PreparedProofLink{}, nil
	}

	if !allowPartial {
		return PreparedProofEmpty{}, nil
	}
	if !meta.Has(tnstore.BlockMetaHasProofBlockLink) {
		return PreparedProofEmpty{}, nil
	}

	return PreparedProofLink{}, nil
}

func (s *overlaySubscription) servePrepareKeyBlockProof(ctx context.Context, block ton.BlockIDExt, allowPartial bool) (tl.Serializable, error) {
	if block.SeqNo == 0 {
		return nil, errors.New("cannot download proof for zero state")
	}

	// Archive pruning drops the block metadata of old key blocks but keeps their
	// proofs, so only the proof itself tells whether it can be served.
	if allowPartial {
		_, err := s.node.chainNode().localBlockProof(ctx, tnstore.ServedProofKeyBlockLink, block)
		if err == nil {
			return PreparedProofLink{}, nil
		}
		if !errors.Is(err, tnstore.ErrNotFound) {
			return nil, err
		}
	}

	_, err := s.node.chainNode().localBlockProof(ctx, tnstore.ServedProofKeyBlock, block)
	if errors.Is(err, tnstore.ErrNotFound) {
		return PreparedProofEmpty{}, nil
	}
	if err != nil {
		return nil, err
	}

	if allowPartial {
		return PreparedProofLink{}, nil
	}
	return PreparedProof{}, nil
}

func (s *overlaySubscription) serveKeyBlockProofLink(ctx context.Context, block ton.BlockIDExt) (tl.Serializable, error) {
	if block.SeqNo == 0 {
		return nil, errors.New("cannot download proof for zero state")
	}

	link, err := s.node.chainNode().localBlockProof(ctx, tnstore.ServedProofKeyBlockLink, block)
	if err == nil {
		return tl.Raw(link), nil
	}
	if !errors.Is(err, tnstore.ErrNotFound) {
		return nil, err
	}

	proof, err := s.node.chainNode().localBlockProof(ctx, tnstore.ServedProofKeyBlock, block)
	if errors.Is(err, tnstore.ErrNotFound) {
		return nil, errors.New("unknown block proof")
	}
	if err != nil {
		return nil, err
	}

	link, err = blockproof.LinkBOC(block, proof)
	if err != nil {
		return nil, err
	}
	return tl.Raw(link), nil
}

func (s *overlaySubscription) serveProofData(ctx context.Context, kind tnstore.ServedProofKind, block ton.BlockIDExt) (tl.Serializable, error) {
	if block.SeqNo == 0 && isKeyBlockProofKind(kind) {
		return nil, errors.New("cannot download proof for zero state")
	}

	proof, err := s.node.chainNode().localBlockProof(ctx, kind, block)
	if errors.Is(err, tnstore.ErrNotFound) {
		return nil, errors.New("unknown block proof")
	}
	if err != nil {
		return nil, err
	}
	return tl.Raw(proof), nil
}

func (s *overlaySubscription) servePrepareZeroState(ctx context.Context, block ton.BlockIDExt) (tl.Serializable, error) {
	_, err := s.node.chainNode().peerStorage.ZeroStateSize(ctx, block)
	if errors.Is(err, tnstore.ErrNotFound) {
		return NotFoundState{}, nil
	}
	if err != nil {
		return nil, err
	}

	return PreparedState{}, nil
}

func (s *overlaySubscription) serveZeroStateData(ctx context.Context, block ton.BlockIDExt) (tl.Serializable, error) {
	data, err := s.node.chainNode().peerStorage.ZeroState(ctx, block)
	if err != nil {
		if errors.Is(err, tnstore.ErrNotFound) {
			return nil, errors.New("failed to get state from db")
		}
		return nil, err
	}
	if len(data) == 0 {
		return nil, errors.New("failed to get state from db")
	}
	return tl.Raw(data), nil
}

func (s *overlaySubscription) servePreparePersistentState(ctx context.Context, block ton.BlockIDExt, master ton.BlockIDExt) (tl.Serializable, error) {
	_, err := s.node.chainNode().peerStorage.PersistentStateSize(ctx, block, master, 0)
	if err == nil {
		return PreparedState{}, nil
	}
	if errors.Is(err, tnstore.ErrNotFound) {
		return NotFoundState{}, nil
	}
	return nil, err
}

func (s *overlaySubscription) servePersistentStateSize(ctx context.Context, state PersistentStateIDV2) (tl.Serializable, error) {
	effectiveShard := persistentStateEffectiveShardForQuery(state.Block, state.EffectiveShard)
	size, err := s.node.chainNode().peerStorage.PersistentStateSize(ctx, state.Block, state.MasterchainBlock, effectiveShard)
	if errors.Is(err, tnstore.ErrNotFound) {
		return PersistentStateSizeNotFound{}, nil
	}
	if err != nil {
		return nil, err
	}
	return PersistentStateSize{Size: size}, nil
}

func (s *overlaySubscription) servePersistentStateSlice(ctx context.Context, state PersistentStateIDV2, offset int64, maxSize int64) (tl.Serializable, error) {
	if maxSize < 0 || maxSize > maxPeerSliceRequestSize {
		return nil, fmt.Errorf("invalid max_size %d", maxSize)
	}
	effectiveShard := persistentStateEffectiveShardForQuery(state.Block, state.EffectiveShard)
	data, err := s.node.chainNode().peerStorage.PersistentStateSlice(ctx, state.Block, state.MasterchainBlock, effectiveShard, offset, maxSize)
	if errors.Is(err, tnstore.ErrNotFound) {
		return nil, errors.New("failed to get state from db")
	}
	if err != nil {
		return nil, err
	}
	return tl.Raw(data), nil
}

func persistentStateEffectiveShardForQuery(block ton.BlockIDExt, effectiveShard int64) int64 {
	if effectiveShard == 0 || !sharddomain.Contains(block.Shard, effectiveShard) {
		return 0
	}
	return effectiveShard
}

func (s *overlaySubscription) serveNextKeyBlockIDs(ctx context.Context, block ton.BlockIDExt, maxSize int32) (tl.Serializable, error) {
	if block.Workchain != -1 || block.Shard != topShard {
		return KeyBlocks{Error: true}, nil
	}

	limit := int(maxSize)
	if maxSize < 0 || limit > 8 {
		limit = 8
	}
	if limit == 0 {
		return KeyBlocks{}, nil
	}

	info, master, err := s.node.chainNode().appliedMasterStateInfo(ctx)
	if err != nil {
		return KeyBlocks{Error: true}, nil
	}

	if block.SeqNo == 0 {
		blocks, err := info.KeyBlockIDsFrom(master, 1, limit)
		if err != nil {
			return KeyBlocks{Error: true}, nil
		}
		return KeyBlocks{Blocks: blocks, Incomplete: len(blocks) < limit}, nil
	}

	// Listing from the requested block itself also verifies it: the first entry
	// is that very block, unless it is not a key block of this chain. The list is
	// empty when the applied state has no key block that recent.
	blocks, err := info.KeyBlockIDsFrom(master, block.SeqNo, limit+1)
	if err != nil {
		return KeyBlocks{Error: true}, nil
	}
	if len(blocks) == 0 {
		return KeyBlocks{Incomplete: true}, nil
	}
	if !blocks[0].Equals(&block) {
		return KeyBlocks{Error: true}, nil
	}

	blocks = blocks[1:]
	return KeyBlocks{Blocks: blocks, Incomplete: len(blocks) < limit}, nil
}

// appliedMasterStateInfo reads the block history of the applied masterchain
// state. Unlike the local block index it is complete whatever the node has
// pruned or never downloaded.
func (n *Node) appliedMasterStateInfo(ctx context.Context) (blockproof.MasterStateInfo, ton.BlockIDExt, error) {
	if n.masterState == nil {
		return blockproof.MasterStateInfo{}, ton.BlockIDExt{}, tnstore.ErrNotFound
	}

	current, err := n.masterState.CurrentState(ctx)
	if err != nil {
		return blockproof.MasterStateInfo{}, ton.BlockIDExt{}, err
	}
	master := current.Masterchain
	root, err := n.masterState.LoadStateCellTree(ctx, master.Block, master.StateRootHash)
	if err != nil {
		return blockproof.MasterStateInfo{}, ton.BlockIDExt{}, err
	}

	prefix, err := blockproof.LoadMcStateExtraPrefix(root, false)
	if err != nil {
		return blockproof.MasterStateInfo{}, ton.BlockIDExt{}, err
	}
	info, err := blockproof.LoadMasterStateInfo(prefix.Info)
	if err != nil {
		return blockproof.MasterStateInfo{}, ton.BlockIDExt{}, err
	}
	return info, master.Block, nil
}

func (s *overlaySubscription) serveArchiveInfo(ctx context.Context, masterchainSeqno int32, workchain int32, shard int64) (tl.Serializable, error) {
	id, err := s.node.chainNode().peerStorage.ArchiveInfo(ctx, masterchainSeqno, workchain, shard)
	if errors.Is(err, tnstore.ErrNotFound) {
		return ArchiveNotFound{}, nil
	}
	if err != nil {
		return nil, err
	}
	return ArchiveInfo{ID: id}, nil
}

func (s *overlaySubscription) serveArchiveSlice(ctx context.Context, archiveID, offset int64, maxSize int32) (tl.Serializable, error) {
	if maxSize < 0 || maxSize > maxPeerSliceRequestSize {
		return nil, fmt.Errorf("invalid archive slice max_size %d", maxSize)
	}
	data, err := s.node.chainNode().peerStorage.ArchiveSlice(ctx, archiveID, offset, maxSize)
	if errors.Is(err, tnstore.ErrNotFound) {
		return nil, errors.New("unknown archive")
	}
	if err != nil {
		return nil, err
	}
	return tl.Raw(data), nil
}

func (s *overlaySubscription) handleGetRandomPeers(
	_ context.Context,
	source PeerID,
	peerAddr string,
	query overlay.GetRandomPeers,
) overlay.NodesList {
	s.learnRandomPeerRequest(source, peerAddr, overlayNodesFromV1(query.List.List))

	reply, err := s.randomPeerAdvertisement()
	if err != nil {
		s.log.Debug().Err(err).Msg("failed to create getRandomPeers response")
		return overlay.NodesList{}
	}
	return reply
}

func (s *overlaySubscription) learnRandomPeerRequest(source PeerID, peerAddr string, nodes []overlay.NodeV2) {
	advertised := boundedAdvertisedNodes(nodes)
	s.learnQuerySource(source, peerAddr, advertised)

	if len(advertised) > 0 && s.advertisedPeerLearning.CompareAndSwap(false, true) {
		// The query's slices may alias a transport buffer the caller reuses once
		// this answer is written, so the async job gets copies. Records that
		// cannot be a node of this overlay are dropped before the copy: rejecting
		// them costs no signature check and no goroutine.
		peers := make([]overlay.NodeV2, 0, len(advertised))
		for i := range advertised {
			if !advertisedNodeHasShape(&advertised[i], s.spec.ShortID) {
				continue
			}
			node := advertised[i]
			if s.spec.isPublicShard() {
				node.Certificate = overlay.EmptyMemberCertificate{}
			}
			peers = append(peers, *cloneOverlayNode(&node))
		}
		if len(peers) == 0 {
			s.advertisedPeerLearning.Store(false)
		} else {
			s.node.runAsync(func() {
				defer s.advertisedPeerLearning.Store(false)
				s.learnAdvertisedNodes(s.node.runCtx, peers)
			})
		}
	}
}

// learnQuerySource files the sender's own announcement together with the address
// its query arrived from.
//
// C++ puts that record first in every getRandomPeers it sends or answers
// (send_random_peers_cont, gated by announce_self_), and the transport already
// proved the sender holds the matching key. It is therefore the one address in
// the exchange we know is real, and the only one that costs no DHT lookup -
// overlay.node carries no address, so a row learned from gossip alone can never
// be dialled. Without this a peer that talks to us every few minutes stays an
// address-less, unverified row: never a gossip target, never a promotion
// candidate, and first in line for eviction.
func (s *overlaySubscription) learnQuerySource(source PeerID, peerAddr string, nodes []overlay.NodeV2) {
	if source.IsZero() || !s.spec.hasDirectoryTier() {
		return
	}

	for i := range nodes {
		key, ok := nodes[i].ID.(keys.PublicKeyED25519)
		if !ok || !advertisedNodeHasShape(&nodes[i], s.spec.ShortID) {
			continue
		}
		// The id derives from the key, so matching the sender first keeps the
		// signature check to exactly one per query however long the list is.
		id, err := peerIDFromPublicKey(key.Key)
		if err != nil || id != source {
			continue
		}

		// overlayNodeIdentity owns the signature, freshness and overlay-id
		// checks. A record that fails them ends the scan rather than sending us
		// looking for another one claiming the same id.
		node := nodes[i]
		if s.spec.isPublicShard() {
			node.Certificate = overlay.EmptyMemberCertificate{}
		}
		identity, err := s.overlayNodeIdentity(node)
		if err != nil || identity.self {
			return
		}

		s.mx.Lock()
		if peer := s.peers[source]; peer != nil {
			peer.mergeAnnouncement(&node)
		}
		s.rememberDirectoryPeerLocked(source, identity.pub, peerAddr, "", &node, time.Now(), directoryContacted)
		s.mx.Unlock()
		return
	}
}

// boundedAdvertisedNodes caps what one exchange may teach us. Honest peers send
// four records; the cap is what keeps a hostile peer from buying hundreds of
// signature checks and directory writes with a single query.
func boundedAdvertisedNodes(nodes []overlay.NodeV2) []overlay.NodeV2 {
	if len(nodes) > maxAdvertisedPeersPerQuery {
		return nodes[:maxAdvertisedPeersPerQuery]
	}
	return nodes
}

// advertisedNodeHasShape is the free half of validating an advertised record:
// it can only be a node of this overlay if the fields are the right kind and
// size. The signature check that follows costs real work, so nothing that fails
// here should reach it.
func advertisedNodeHasShape(node *overlay.NodeV2, overlayID []byte) bool {
	key, ok := node.ID.(keys.PublicKeyED25519)
	return ok &&
		len(key.Key) == ed25519.PublicKeySize &&
		len(node.Signature) == ed25519.SignatureSize &&
		bytes.Equal(node.Overlay, overlayID)
}

func (s *overlaySubscription) localBlockMeta(
	ctx context.Context,
	block ton.BlockIDExt,
	required tnstore.BlockMetaFlags,
) (*tnstore.BlockMeta, error) {
	live, liveErr := s.node.chainNode().liveBlockCache.BlockMeta(ctx, block)
	// A zero mask requests the predecessor timestamp and successor links.
	// Either can still be absent from a partial live-cache entry.
	if liveErr == nil && ((required != 0 && live.Flags&required == required) ||
		(required == 0 && live.GenUTime != 0 && len(live.NextRefs) != 0)) {
		return live, nil
	}
	if liveErr != nil && !errors.Is(liveErr, tnstore.ErrNotFound) {
		return nil, liveErr
	}

	stored, err := s.node.chainNode().peerStorage.BlockMeta(ctx, block)
	if err == nil {
		return tnstore.MergeBlockMeta(stored, live), nil
	}
	if !errors.Is(err, tnstore.ErrNotFound) {
		return nil, err
	}
	if liveErr == nil {
		return live, nil
	}

	return nil, tnstore.ErrNotFound
}

func (s *overlaySubscription) localNextBlockMeta(
	ctx context.Context,
	prev ton.BlockIDExt,
) (*tnstore.BlockMeta, error) {
	livePrev, err := s.node.chainNode().liveBlockCache.BlockMeta(ctx, prev)
	if err == nil && len(livePrev.NextRefs) > 0 {
		liveNext, nextErr := s.node.chainNode().liveBlockCache.BlockMeta(ctx, livePrev.NextRefs[0])
		if nextErr == nil &&
			liveNext.Has(tnstore.BlockMetaHasBlockData) &&
			liveNext.Has(tnstore.BlockMetaHasProofBlock) {
			return liveNext, nil
		}
		if nextErr != nil && !errors.Is(nextErr, tnstore.ErrNotFound) {
			return nil, nextErr
		}
	}
	if err != nil && !errors.Is(err, tnstore.ErrNotFound) {
		return nil, err
	}

	storedPrev, err := s.node.chainNode().peerStorage.BlockMeta(ctx, prev)
	if err != nil {
		return nil, err
	}
	if len(storedPrev.NextRefs) == 0 {
		return nil, tnstore.ErrNotFound
	}

	storedNext, err := s.node.chainNode().peerStorage.BlockMeta(ctx, storedPrev.NextRefs[0])
	if err != nil {
		return nil, err
	}
	if !storedNext.Has(tnstore.BlockMetaHasBlockData) ||
		!storedNext.Has(tnstore.BlockMetaHasProofBlock) {
		return nil, tnstore.ErrNotFound
	}

	return storedNext, nil
}

func isMasterchainBlock(block ton.BlockIDExt) bool {
	return block.Workchain == -1 && block.Shard == topShard
}

func isKeyBlockProofKind(kind tnstore.ServedProofKind) bool {
	return kind == tnstore.ServedProofKeyBlock || kind == tnstore.ServedProofKeyBlockLink
}
