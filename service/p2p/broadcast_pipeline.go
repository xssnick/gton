package p2p

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/maphash"
	"sync"
	"time"

	"github.com/xssnick/gton/service/storage"

	tonnodeapi "github.com/xssnick/tonutils-go/adnl/node"
	"github.com/xssnick/tonutils-go/adnl/overlay"
	"github.com/xssnick/tonutils-go/tl"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

// externalMessageFingerprintSeed keys the external message dedup hash for the
// life of the process. The seed is secret, so a peer cannot build a message
// whose key collides with an honest one and occupy its dedup entry; a CRC is
// linear and let it do that.
var externalMessageFingerprintSeed = maphash.MakeSeed()

type customBroadcastRole uint8

const (
	customBroadcastRoleMessage customBroadcastRole = iota
	customBroadcastRoleBlock
)

type acceptedBroadcast struct {
	fingerprint         string
	deduped             bool
	delivery            Delivery
	block               *ton.BlockIDExt
	event               *BroadcastEvent
	extraEvents         []BroadcastEvent
	masterchainWake     *ton.BlockIDExt
	rebroadcast         *rebroadcastRequest
	skipAcceptedMetric  bool
	processedDecodeKind string
	relayCandidate      *BlockCandidatePublication
	notarizedOnly       bool
}

type broadcastDisposition uint8

const (
	broadcastDispositionIgnore broadcastDisposition = iota
	broadcastDispositionAccept
)

type broadcastResult struct {
	disposition broadcastDisposition
	accepted    acceptedBroadcast
}

func ignoredBroadcastResult() broadcastResult {
	return broadcastResult{disposition: broadcastDispositionIgnore}
}

func acceptedBroadcastResult(accepted acceptedBroadcast) broadcastResult {
	return broadcastResult{
		disposition: broadcastDispositionAccept,
		accepted:    accepted,
	}
}

type rebroadcastRequest struct {
	subscription           *overlaySubscription
	kind                   string
	payload                []byte
	payloadSize            int
	payloadSource          *broadcastPayload
	simple                 *overlay.Broadcast
	fec                    *overlay.BroadcastFECSender
	sourcePeerID           PeerID
	local                  bool
	forceLegacyFEC         bool
	certificate            any
	skipOverlayRebroadcast bool
	queuedAt               time.Time
}

type broadcastPayload struct {
	mu sync.Mutex

	msg        any
	payload    []byte
	identity   []byte
	serialized bool
	err        error
}

func newKnownIdentifiedBroadcastPayload(payload, identity []byte) *broadcastPayload {
	return &broadcastPayload{
		payload:    payload,
		identity:   identity,
		serialized: true,
	}
}

func (p *broadcastPayload) bytes() ([]byte, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.serialized {
		return p.payload, p.err
	}

	p.payload, p.err = tl.Serialize(p.msg, true)
	p.msg = nil
	p.serialized = true
	return p.payload, p.err
}

func (p *broadcastPayload) fingerprint(overlayID []byte) (string, error) {
	identity := p.identity
	if len(identity) == 0 {
		payload, err := p.bytes()
		if err != nil {
			return "", err
		}
		identity = payload
	}
	if len(identity) == 0 {
		return "", nil
	}
	return broadcastFingerprint(overlayID, identity), nil
}

func broadcastEventBytes(event BroadcastEvent) int64 {
	bytes := int64(256)
	if event.Downloaded != nil {
		bytes += int64(len(event.Downloaded.BlockBOC) + len(event.Downloaded.ProofBOC))
	}
	if event.ShardDescription != nil {
		bytes += int64(256)
		for _, link := range event.ShardDescription.Chain {
			bytes += int64(256 + len(link.PrevRefs)*128 + len(link.ProofBOC))
		}
	}
	return bytes
}

func rebroadcastRequestBytes(req rebroadcastRequest) int64 {
	return int64(req.payloadLen()) + 256
}

func (req rebroadcastRequest) payloadLen() int {
	if len(req.payload) > 0 {
		return len(req.payload)
	}
	if req.payloadSize > 0 {
		return req.payloadSize
	}
	return 0
}

func (req *rebroadcastRequest) materializePayload() error {
	if len(req.payload) > 0 || req.payloadSource == nil {
		return nil
	}

	payload, err := req.payloadSource.bytes()
	if err != nil {
		return err
	}
	req.payload = payload
	req.payloadSize = len(payload)
	req.payloadSource = nil
	return nil
}

func (s *overlaySubscription) handleOverlayBroadcastPayload(peer *overlayPeer, msg any, payload *broadcastPayload, delivery Delivery, trusted bool, sourcePeerID PeerID) overlay.BroadcastDisposition {
	kind := broadcastKindLabel(msg)
	if peer != nil && peer.noteReceive() {
		s.peerPromoted(peer)
	}
	if !s.node.chainNode().canAcceptBroadcast(kind, false) {
		s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "broadcast_admission_closed")
		return overlay.BroadcastDispositionRetry
	}

	classifyStarted := s.node.chainNode().startBroadcastPipelineStage()
	result, err := s.classifyBroadcastPayload(peer, msg, payload, delivery, trusted, sourcePeerID)
	if err != nil {
		s.node.chainNode().observeBroadcastPipelineStageSince(classifyStarted, broadcastPipelineStageClassify, kind, delivery, broadcastPipelineResultError)
		s.log.Debug().Err(err).Msg("failed to classify inbound broadcast payload")
		return overlay.BroadcastDispositionRetry
	}
	classifyResult := broadcastPipelineResultDrop
	if result.disposition == broadcastDispositionAccept {
		classifyResult = broadcastPipelineResultSuccess
	}
	s.node.chainNode().observeBroadcastPipelineStageSince(classifyStarted, broadcastPipelineStageClassify, kind, delivery, classifyResult)
	if result.disposition == broadcastDispositionIgnore {
		return overlay.BroadcastDispositionIgnore
	}

	s.node.chainNode().acceptBroadcast(result.accepted)
	return overlay.BroadcastDispositionAcceptAndRelay
}

func (s *overlaySubscription) classifyBroadcastPayload(peer *overlayPeer, msg any, payload *broadcastPayload, delivery Delivery, trusted bool, sourcePeerID PeerID) (broadcastResult, error) {
	if s.spec.restrictsBroadcastKinds() {
		if delivery == DeliveryPlumtree &&
			s.fastSync != nil && s.fastSync.declinesPlumtreeBroadcasts() {
			s.node.chainNode().noteBroadcastDrop(s.spec.Name, broadcastKindLabel(msg), "fast_sync_plumtree_declined")
			return ignoredBroadcastResult(), nil
		}
		// Non-validator broadcast sources require application admission. The
		// reference FastSync check_broadcast accepts only external messages;
		// a valid member certificate alone does not authorize block traffic.
		if _, external := msg.(tonnodeapi.NewExternalMessageBroadcast); !trusted && !external {
			s.node.chainNode().noteBroadcastDrop(s.spec.Name, broadcastKindLabel(msg), "unauthorized_fast_sync_broadcast")
			return ignoredBroadcastResult(), nil
		}
		if !fastSyncBroadcastSupported(msg) {
			s.node.chainNode().noteBroadcastDrop(
				s.spec.Name,
				broadcastKindLabel(msg),
				"unsupported_fast_sync_broadcast",
			)
			return ignoredBroadcastResult(), nil
		}
	}

	// An unauthorized source may send only external messages here: the reference
	// check_broadcast parses nothing else. Plumtree has its own source policy.
	if s.spec.servesPublicIngress() && !trusted && (delivery == DeliverySimple || delivery == DeliveryFEC) {
		if _, external := msg.(tonnodeapi.NewExternalMessageBroadcast); !external {
			s.node.chainNode().noteBroadcastDrop(s.spec.Name, broadcastKindLabel(msg), "unauthorized_public_broadcast")
			return ignoredBroadcastResult(), nil
		}
	}

	if sourcePeerID.IsZero() && peer != nil {
		sourcePeerID = peer.id
	}
	if s.spec.dropsSelfSourcedBroadcasts() && sourcePeerID == s.node.localID {
		s.node.chainNode().noteBroadcastDrop(s.spec.Name, broadcastKindLabel(msg), "self")
		return ignoredBroadcastResult(), nil
	}

	switch data := msg.(type) {
	case PlumtreeStatsExchange:
		if s.fastSync != nil && trusted && s.spec.Workchain == -1 && data.valid() {
			s.node.chainNode().enqueuePlumtreeStatsDump(data, sourcePeerID)
			return acceptedBroadcastResult(acceptedBroadcast{}), nil
		}
		return ignoredBroadcastResult(), nil
	case tonnodeapi.BlockBroadcast:
		return s.classifyFullBlockBroadcast(
			"tonNode.blockBroadcast",
			data.ID,
			validBlockBroadcast(data.ID, data.Proof, data.Data),
			peer, msg, payload, delivery, trusted, sourcePeerID,
		)
	case tonnodeapi.BlockBroadcastCompressed:
		return s.classifyFullBlockBroadcast(
			"tonNode.blockBroadcastCompressed",
			data.ID,
			validCompressedBroadcast(data.ID, data.Compressed),
			peer, msg, payload, delivery, trusted, sourcePeerID,
		)
	case tonnodeapi.BlockBroadcastCompressedV2:
		return s.classifyFullBlockBroadcast(
			"tonNode.blockBroadcastCompressedV2",
			data.ID,
			validCompressedBroadcast(data.ID, data.DataCompressed) && len(data.Proof) > 0,
			peer, msg, payload, delivery, trusted, sourcePeerID,
		)
	case tonnodeapi.NewShardBlockBroadcast:
		kind := "tonNode.newShardBlockBroadcast"
		if !s.allowCustomBroadcastSource(kind, sourcePeerID, customBroadcastRoleBlock) {
			return ignoredBroadcastResult(), nil
		}
		if !validCompressedBroadcast(data.Block.ID, data.Block.Data) {
			s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "invalid_payload")
			return ignoredBroadcastResult(), nil
		}
		fingerprint, err := payload.fingerprint(s.spec.ShortID)
		if err != nil {
			return broadcastResult{}, err
		}
		if !s.node.chainNode().deduper.Mark(fingerprint, time.Now()) {
			s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "seen")
			return ignoredBroadcastResult(), nil
		}

		validateStarted := s.node.chainNode().startBroadcastPipelineStage()
		validated, err := s.node.chainNode().validateShardDescriptionBroadcast(data.Block.ID, data.Block.CCSeqno, data.Block.Data)
		validateResult := broadcastPipelineResultSuccess
		if err != nil {
			validateResult = broadcastPipelineResultError
		}
		s.node.chainNode().observeBroadcastPipelineStageSince(validateStarted, broadcastPipelineStageShardDescValidate, kind, delivery, validateResult)
		if err != nil {
			return s.dropUnverifiedBroadcast(fingerprint, kind, data.Block.ID, sourcePeerID, err)
		}
		rebroadcast, err := s.inboundRebroadcastPayload(kind, payload, peer, delivery)
		if err != nil {
			s.node.chainNode().deduper.Forget(fingerprint)
			return broadcastResult{}, err
		}
		accepted := s.acceptedShardBlockBroadcast(
			fingerprint,
			delivery,
			trusted,
			data.Block.ID,
			sourcePeerID,
			validated.description,
			validated.root,
		)
		accepted.deduped = true
		accepted.rebroadcast = rebroadcast
		return acceptedBroadcastResult(accepted), nil
	case tonnodeapi.NewExternalMessageBroadcast:
		kind := "tonNode.externalMessageBroadcast"
		if !s.allowCustomBroadcastSource(kind, sourcePeerID, customBroadcastRoleMessage) {
			return ignoredBroadcastResult(), nil
		}
		priority := 0
		if s.spec.authorizesBroadcastSenders() {
			priority = s.spec.MsgSenders[sourcePeerID]
		}
		if len(data.Message.Data) == 0 {
			s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "invalid_payload")
			return ignoredBroadcastResult(), nil
		}
		if len(data.Message.Data) > maxOverlayPayloadSize {
			s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "oversize_payload")
			return ignoredBroadcastResult(), nil
		}

		hash := externalMessageFingerprint(s.spec.ShortID, data.Message.Data)
		now := time.Now()
		if !s.node.chainNode().processedExternalMessages.Mark(hash, now) {
			s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "seen")
			return ignoredBroadcastResult(), nil
		}
		if s.node.chainNode().myExternalMessages.Seen(hash, now) {
			if s.spec.relaysOwnExternalMessages() {
				// The first reflected copy remains eligible for native relay;
				// local origination already admitted it to the pool.
				return acceptedBroadcastResult(acceptedBroadcast{}), nil
			}
			s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "seen")
			return ignoredBroadcastResult(), nil
		}
		parsed, err := parseExternalMessageData(data.Message.Data)
		if err != nil {
			s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "invalid_payload")
			return ignoredBroadcastResult(), nil
		}
		addrKey := parsed.address
		checked, err := s.node.chainNode().checkExternalMessage(s.node.chainNode().runCtx, ExternalMessageEvent{
			Priority: priority,
			Body:     data.Message.Data,
			Root:     parsed.root,
			Message:  parsed.message,
		})
		if err != nil {
			s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "external_message_rejected")
			return ignoredBroadcastResult(), nil
		}

		// Only a message that passed its check may use up the address limit.
		// Otherwise invalid messages in check at the same moment would crowd out
		// a valid one to the same address. The slot is dated after the check,
		// which can take a while.
		now = time.Now()
		if err = s.node.chainNode().addExternalMessageAddressLimit(addrKey, now); err != nil {
			s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "address_rate_limited")
			return ignoredBroadcastResult(), nil
		}
		if err = s.node.chainNode().acceptCheckedExternalMessage(s.node.chainNode().runCtx, checked); err != nil {
			s.node.chainNode().externalMessageLimiter.Remove(addrKey, now)
			s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "external_message_rejected")
			return ignoredBroadcastResult(), nil
		}

		if s.spec.servesPublicIngress() && s.node.chainNode().publicRebroadcast {
			s.node.chainNode().relayPublicExternal(addrKey, data.Message.Data, payload, now)
		}

		rebroadcast, err := s.inboundRebroadcastPayload(kind, payload, peer, delivery)
		if err != nil {
			s.node.chainNode().externalMessageLimiter.Remove(addrKey, now)
			return broadcastResult{}, err
		}

		// The fingerprint key was already marked in processedExternalMessages above;
		// reuse it (deduped) instead of hashing the payload again and filling
		// the shared block deduper with high-rate externals.
		return acceptedBroadcastResult(acceptedBroadcast{
			fingerprint: hash,
			deduped:     true,
			delivery:    delivery,
			rebroadcast: rebroadcast,
		}), nil
	case tonnodeapi.NewBlockCandidateBroadcast:
		return s.classifyBlockCandidateBroadcast(
			"tonNode.newBlockCandidateBroadcast",
			BlockCandidatePublication{Block: data.ID, CatchainSeqno: uint32(data.CatchainSeqno), ValidatorSetHash: uint32(data.ValidatorSetHash)},
			validBlockCandidateBroadcast(data.ID, data.Data),
			peer, msg, payload, delivery, trusted, sourcePeerID,
		)
	case tonnodeapi.NewBlockCandidateBroadcastCompressed:
		return s.classifyBlockCandidateBroadcast(
			"tonNode.newBlockCandidateBroadcastCompressed",
			BlockCandidatePublication{Block: data.ID, CatchainSeqno: uint32(data.CatchainSeqno), ValidatorSetHash: uint32(data.ValidatorSetHash)},
			validCompressedBroadcast(data.ID, data.Compressed),
			peer, msg, payload, delivery, trusted, sourcePeerID,
		)
	case tonnodeapi.NewBlockCandidateBroadcastCompressedV2:
		return s.classifyBlockCandidateBroadcast(
			"tonNode.newBlockCandidateBroadcastCompressedV2",
			BlockCandidatePublication{Block: data.ID, CatchainSeqno: uint32(data.CatchainSeqno), ValidatorSetHash: uint32(data.ValidatorSetHash)},
			validCompressedBroadcast(data.ID, data.Compressed),
			peer, msg, payload, delivery, trusted, sourcePeerID,
		)
	case BlockFinalityBroadcast:
		return s.classifyBlockFinalityBroadcast(
			blockFinalityBroadcastKind,
			data.ID,
			data.SignatureSet,
			peer, payload, delivery, trusted, sourcePeerID,
		)
	case OutMsgQueueProofBroadcast:
		// cppnode currently leaves application processing disabled, while the
		// overlay still relays an admitted broadcast.
		return acceptedBroadcastResult(acceptedBroadcast{}), nil
	case IhrMessageBroadcast:
		kind := "tonNode.ihrMessageBroadcast"
		if s.spec.dropsIHRBroadcasts() {
			s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "unsupported_custom_broadcast")
			return ignoredBroadcastResult(), nil
		}
		if len(data.Message.Data) == 0 {
			s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "invalid_payload")
			return ignoredBroadcastResult(), nil
		}
		fingerprint, err := payload.fingerprint(s.spec.ShortID)
		if err != nil {
			return broadcastResult{}, err
		}
		rebroadcast, err := s.inboundRebroadcastPayload(kind, payload, peer, delivery)
		if err != nil {
			return broadcastResult{}, err
		}
		return acceptedBroadcastResult(acceptedBroadcast{
			fingerprint: fingerprint,
			delivery:    delivery,
			rebroadcast: rebroadcast,
		}), nil
	default:
		return ignoredBroadcastResult(), nil
	}
}

func (s *overlaySubscription) classifyFullBlockBroadcast(
	kind string,
	block ton.BlockIDExt,
	valid bool,
	peer *overlayPeer,
	msg any,
	payload *broadcastPayload,
	delivery Delivery,
	trusted bool,
	sourcePeerID PeerID,
) (broadcastResult, error) {
	if !s.allowCustomBroadcastSource(kind, sourcePeerID, customBroadcastRoleBlock) {
		return ignoredBroadcastResult(), nil
	}
	if !valid {
		s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "invalid_payload")
		return ignoredBroadcastResult(), nil
	}
	if s.node.chainNode().alreadyAppliedBroadcast(block) {
		s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "already_applied")
		return ignoredBroadcastResult(), nil
	}

	fingerprint, err := payload.fingerprint(s.spec.ShortID)
	if err != nil {
		return broadcastResult{}, err
	}
	if s.node.chainNode().alreadyHeldBlockBroadcast(block) {
		return s.acceptedHeldBlockBroadcast(fingerprint, delivery, kind, payload, peer)
	}
	return s.acceptedFullBlockBroadcast(fingerprint, delivery, trusted, kind, block, sourcePeerID, msg, payload, peer)
}

// acceptedHeldBlockBroadcast is the outcome for a full block broadcast whose
// block this node already holds (see alreadyHeldBlockBroadcast): the header
// alone decides it, so neither the validator-signature pass nor the payload
// decode runs, and the skipped local processing is accounted as an
// already_applied drop. The payload is still deduplicated and relayed by the
// overlay, which is what the reference node does as well: it distributes FEC
// parts independently of the validator's verdict on the block.
func (s *overlaySubscription) acceptedHeldBlockBroadcast(fingerprint string, delivery Delivery, kind string, payload *broadcastPayload, peer *overlayPeer) (broadcastResult, error) {
	if !s.node.chainNode().deduper.Mark(fingerprint, time.Now()) {
		s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "seen")
		return ignoredBroadcastResult(), nil
	}
	s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "already_applied")

	result, err := s.acceptedProcessedBlockBroadcast(fingerprint, delivery, kind, payload, peer)
	if err != nil {
		return broadcastResult{}, err
	}
	// the drop above is the only bookkeeping for this delivery
	result.accepted.skipAcceptedMetric = true
	return result, nil
}

func (s *overlaySubscription) feedsPublicBlockRelay() bool {
	return s.node.chainNode().publicRebroadcast && (s.fastSync != nil || s.spec.originatesLocalBroadcasts())
}

func (s *overlaySubscription) classifyBlockCandidateBroadcast(
	kind string,
	candidate BlockCandidatePublication,
	valid bool,
	peer *overlayPeer,
	msg any,
	payload *broadcastPayload,
	delivery Delivery,
	trusted bool,
	sourcePeerID PeerID,
) (broadcastResult, error) {
	if !s.allowCustomBroadcastSource(kind, sourcePeerID, customBroadcastRoleBlock) {
		return ignoredBroadcastResult(), nil
	}
	if !valid {
		s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "invalid_payload")
		return ignoredBroadcastResult(), nil
	}
	applied := s.node.chainNode().alreadyAppliedBroadcast(candidate.Block)
	if applied && !s.feedsPublicBlockRelay() && len(s.customBlockRelayTargets(candidate.Block)) == 0 {
		s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "already_applied")
		return ignoredBroadcastResult(), nil
	}

	fingerprint, err := payload.fingerprint(s.spec.ShortID)
	if err != nil {
		return broadcastResult{}, err
	}
	return s.acceptedBlockCandidateBroadcast(fingerprint, delivery, trusted, kind, candidate, applied, msg, payload, peer, sourcePeerID)
}

func (s *overlaySubscription) classifyBlockFinalityBroadcast(
	kind string,
	block ton.BlockIDExt,
	signatureSet any,
	peer *overlayPeer,
	payload *broadcastPayload,
	delivery Delivery,
	trusted bool,
	sourcePeerID PeerID,
) (broadcastResult, error) {
	if !s.allowCustomBroadcastSource(kind, sourcePeerID, customBroadcastRoleBlock) {
		return ignoredBroadcastResult(), nil
	}
	if !storage.BlockIDHashesKnown(block) {
		s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "invalid_payload")
		return ignoredBroadcastResult(), nil
	}
	applied := s.node.chainNode().alreadyAppliedBroadcast(block)
	if applied && !s.feedsPublicBlockRelay() && len(s.customBlockRelayTargets(block)) == 0 {
		s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "already_applied")
		return ignoredBroadcastResult(), nil
	}

	fingerprint, err := payload.fingerprint(s.spec.ShortID)
	if err != nil {
		return broadcastResult{}, err
	}
	if !s.node.chainNode().deduper.Mark(fingerprint, time.Now()) {
		s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "seen")
		return ignoredBroadcastResult(), nil
	}

	signatures, err := broadcastSignatureSetFromTL(signatureSet)
	if err != nil {
		s.log.Debug().
			Err(err).
			Str("block", storage.FormatBlockRef(block)).
			Str("kind", kind).
			Msg("dropping block finality broadcast because validator signatures cannot be parsed")
		s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "signature_parse_failed")
		return ignoredBroadcastResult(), nil
	}
	if !signatures.IsSimplex() {
		s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "signature_parse_failed")
		return ignoredBroadcastResult(), nil
	}
	if isMasterchainBlock(block) && !signatures.Final() {
		s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "signature_parse_failed")
		return ignoredBroadcastResult(), nil
	}

	checkStarted := s.node.chainNode().startBroadcastPipelineStage()
	signatureCheck, err := s.node.chainNode().checkBlockFinalitySignatures(kind, block, signatures)
	checkResult := broadcastPipelineResultSuccess
	if err != nil {
		checkResult = broadcastPipelineResultError
	}
	s.node.chainNode().observeBroadcastPipelineStageSince(checkStarted, broadcastPipelineStageFinalitySigCheck, kind, delivery, checkResult)
	if err != nil {
		return s.dropUnverifiedBroadcast(fingerprint, kind, block, sourcePeerID, err)
	}

	rebroadcast, err := s.inboundRebroadcastPayload(kind, payload, peer, delivery)
	if err != nil {
		s.node.chainNode().deduper.Forget(fingerprint)
		return broadcastResult{}, err
	}
	if err = rebroadcast.materializePayload(); err != nil {
		s.node.chainNode().deduper.Forget(fingerprint)
		return broadcastResult{}, err
	}

	accepted := s.acceptedBlockBroadcast(fingerprint, delivery, trusted, kind, block, sourcePeerID)
	accepted.deduped = true
	accepted.rebroadcast = rebroadcast
	accepted.notarizedOnly = !signatures.Final()
	if applied {
		accepted.event = nil
		return acceptedBroadcastResult(accepted), nil
	}

	payloadLen := rebroadcast.payloadLen()
	assembleStarted := s.node.chainNode().startBroadcastPipelineStage()
	assembled, assembleErr := s.node.chainNode().rememberBlockFinality(checkedBlockFinality{
		block:                 block,
		notarizedOnly:         !signatures.Final(),
		signaturesCell:        signatureCheck.SignaturesCell,
		signaturesVerifiedKey: signatureCheck.SignaturesVerifiedKey,
		sourcePeerID:          sourcePeerID,
		payloadBytes:          payloadLen,
	})
	assembleResult := broadcastPipelineResultMiss
	if assembleErr != nil {
		assembleResult = broadcastPipelineResultError
	} else if len(assembled) > 0 {
		assembleResult = broadcastPipelineResultSuccess
	}
	s.node.chainNode().observeBroadcastPipelineStageSince(assembleStarted, broadcastPipelineStageFinalityAssemble, kind, delivery, assembleResult)

	if !isMasterchainBlock(block) && signatures.Final() {
		accepted.event.ShardFinalSignatures = signatureCheck.SignaturesCell
		accepted.event.ShardCatchainSeqno = signatures.CatchainSeqno()
		if len(assembled) == 0 {
			// A notarized copy may already have crossed ingress. Upgrade that
			// exact body and notify signed-block subscribers on this delivery.
			cached, cacheErr := s.node.chainNode().shardBroadcastCache.Block(block)
			if cacheErr == nil && cached.NotarizedOnly && cached.ID.Equals(&block) {
				cached.NotarizedOnly = false
				cached.SourcePeerID = sourcePeerID
				cached.SignaturesVerifiedKey = signatureCheck.SignaturesVerifiedKey
				accepted.event.Downloaded = cached
			}
		}
	}
	if len(assembled) > 0 {
		accepted.event.Downloaded = &assembled[0]
	}
	return acceptedBroadcastResult(accepted), nil
}

func (s *overlaySubscription) allowCustomBroadcastSource(kind string, sourcePeerID PeerID, role customBroadcastRole) bool {
	if !s.spec.authorizesBroadcastSenders() {
		return true
	}
	if sourcePeerID.IsZero() {
		s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "missing_source")
		return false
	}

	switch role {
	case customBroadcastRoleMessage:
		if _, ok := s.spec.MsgSenders[sourcePeerID]; ok {
			return true
		}
	case customBroadcastRoleBlock:
		if _, ok := s.spec.BlockSenders[sourcePeerID]; ok {
			return true
		}
	}
	s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "unauthorized_sender")
	return false
}

func (s *overlaySubscription) inboundRebroadcast(kind string, payload []byte, peer *overlayPeer, delivery Delivery) *rebroadcastRequest {
	var sourcePeerID PeerID
	if peer != nil {
		sourcePeerID = peer.id
	}

	return &rebroadcastRequest{
		subscription: s,
		kind:         kind,
		payload:      payload,
		sourcePeerID: sourcePeerID,
		skipOverlayRebroadcast: delivery == DeliveryTwoStep ||
			delivery == DeliveryPlumtree ||
			(delivery == DeliverySimple && s.spec.relaysSimpleBroadcasts()) ||
			(delivery == DeliveryFEC && s.spec.relaysFECBroadcasts()),
	}
}

func (s *overlaySubscription) inboundRebroadcastPayload(kind string, payload *broadcastPayload, peer *overlayPeer, delivery Delivery) (*rebroadcastRequest, error) {
	payload.mu.Lock()
	if payload.serialized {
		data, err := payload.payload, payload.err
		payload.mu.Unlock()
		if err != nil {
			return nil, err
		}
		return s.inboundRebroadcast(kind, data, peer, delivery), nil
	}
	payload.mu.Unlock()

	rebroadcast := s.inboundRebroadcast(kind, nil, peer, delivery)
	rebroadcast.payloadSource = payload
	return rebroadcast, nil
}

func (s *overlaySubscription) acceptedBlockBroadcast(fingerprint string, delivery Delivery, trusted bool, kind string, block ton.BlockIDExt, sourcePeerID PeerID) acceptedBroadcast {
	return acceptedBroadcast{
		fingerprint: fingerprint,
		delivery:    delivery,
		block:       block.Copy(),
		event: &BroadcastEvent{
			Overlay:      s.spec.Name,
			Kind:         kind,
			Delivery:     delivery,
			Trusted:      trusted,
			Block:        block,
			SourcePeerID: sourcePeerID,
			ReceivedAt:   time.Now(),
		},
	}
}

// acceptedProcessedBlockBroadcast relays a block broadcast whose payload is not
// decoded, because the block is already held or another copy of it was already
// processed. These bytes stay unverified, so the result carries no block: the
// custom and FastSync fanout belongs to the copy that decoded, as the reference
// node sends only a deserialized broadcast to custom overlays.
func (s *overlaySubscription) acceptedProcessedBlockBroadcast(
	fingerprint string,
	delivery Delivery,
	kind string,
	payload *broadcastPayload,
	peer *overlayPeer,
) (broadcastResult, error) {
	rebroadcast, err := s.inboundRebroadcastPayload(kind, payload, peer, delivery)
	if err != nil {
		s.node.chainNode().deduper.Forget(fingerprint)
		return broadcastResult{}, err
	}

	return acceptedBroadcastResult(acceptedBroadcast{
		fingerprint: fingerprint,
		deduped:     true,
		delivery:    delivery,
		rebroadcast: rebroadcast,
	}), nil
}

func (s *overlaySubscription) acceptedShardBlockBroadcast(
	fingerprint string,
	delivery Delivery,
	trusted bool,
	block ton.BlockIDExt,
	sourcePeerID PeerID,
	desc *ShardBlockDescription,
	root *cell.Cell,
) acceptedBroadcast {
	accepted := s.acceptedBlockBroadcast(fingerprint, delivery, trusted, "tonNode.newShardBlockBroadcast", block, sourcePeerID)
	accepted.event.ShardDescription = desc
	accepted.event.ShardDescriptionRoot = root
	return accepted
}

func (s *overlaySubscription) blockFinalityBroadcastEvents(delivery Delivery, trusted bool, blocks []DownloadedBlock) []BroadcastEvent {
	if len(blocks) == 0 {
		return nil
	}

	events := make([]BroadcastEvent, 0, len(blocks))
	for i := range blocks {
		downloaded := blocks[i]
		events = append(events, BroadcastEvent{
			Overlay:      s.spec.Name,
			Kind:         blockFinalityBroadcastKind,
			Delivery:     delivery,
			Trusted:      trusted,
			Block:        downloaded.ID,
			Downloaded:   &downloaded,
			SourcePeerID: downloaded.SourcePeerID,
			ReceivedAt:   time.Now(),
		})
	}
	return events
}

func (s *overlaySubscription) acceptedFullBlockBroadcast(fingerprint string, delivery Delivery, trusted bool, kind string, block ton.BlockIDExt, sourcePeerID PeerID, msg any, payload *broadcastPayload, peer *overlayPeer) (broadcastResult, error) {
	if !s.node.chainNode().deduper.Mark(fingerprint, time.Now()) {
		s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "seen")
		return ignoredBroadcastResult(), nil
	}

	predecodedSignatureCheck, err := predecodeBlockBroadcastSignatureCheck(block, msg)
	signaturesChecked := false
	switch {
	case errors.Is(err, errBlockBroadcastSignatureCheckNotApplicable):
		err = nil
	case err != nil:
		s.log.Debug().
			Err(err).
			Str("block", storage.FormatBlockRef(block)).
			Str("kind", kind).
			Msg("dropping block broadcast because validator signatures cannot be prepared before decode")
		s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "signature_parse_failed")
		return ignoredBroadcastResult(), nil
	default:
		signaturesChecked = true
	}
	proofRoot := predecodedSignatureCheck.proofRoot
	preSigSet := predecodedSignatureCheck.signatureSet

	// Nothing expensive may run on an unverified payload: the signature pass
	// needs only the proof root and the signature set parsed above, so it goes
	// first and the decode below is reached by verified broadcasts alone. This
	// is the reference ordering — process_broadcast(blockBroadcastCompressedV2)
	// gates obtain_state_for_decompression on validate_block_broadcast_signatures
	// — and it is what keeps a replayed payload from buying a decode worker.
	if signaturesChecked {
		checkStarted := s.node.chainNode().startBroadcastPipelineStage()
		sigErr := s.node.chainNode().checkBlockBroadcastSignatures(kind, block, proofRoot, preSigSet)
		checkResult := broadcastPipelineResultSuccess
		if sigErr != nil {
			checkResult = broadcastPipelineResultError
		}
		s.node.chainNode().observeBroadcastPipelineStageSince(checkStarted, broadcastPipelineStageBlockSigCheck, kind, delivery, checkResult)
		if sigErr != nil {
			return s.dropUnverifiedBroadcast(fingerprint, kind, block, sourcePeerID, sigErr)
		}
	}

	// the same block arrives once per delivery path (public FEC + custom
	// two-step) under different broadcast fingerprints; the decode result is
	// pinned by the block id, so reuse it instead of decoding again
	downloaded, sigSet, cacheErr := s.node.chainNode().decodedBroadcasts.get(kind, block)
	if errors.Is(cacheErr, errDecodedBroadcastProcessed) {
		s.node.chainNode().noteBroadcast("decode_reused", s.spec.Name, kind, delivery)
		return s.acceptedProcessedBlockBroadcast(fingerprint, delivery, kind, payload, peer)
	}
	cached := cacheErr == nil
	if cached && !signaturesChecked {
		// v1 tonNode.blockBroadcastCompressed carries its validator
		// signatures inside the payload, so preSigSet is nil and a cached
		// sigSet (the first copy's, possibly unverified) would gate every
		// later copy: a peer could pair valid block bytes with invalid
		// signatures to suppress honest copies for the cache TTL. Re-decode
		// and verify this payload's own signatures instead.
		downloaded, sigSet, cached = nil, nil, false
	}
	if cached {
		s.node.chainNode().noteBroadcast("decode_reused", s.spec.Name, kind, delivery)
		if preSigSet != nil {
			sigSet = preSigSet
		}
	}

	// kinds whose signatures are verified above can leave the expensive decode
	// to the bounded pool and return right away, so the overlay relays the
	// hash-verified, signature-verified payload without waiting out the decode
	var rebroadcast *rebroadcastRequest
	if !cached && signaturesChecked {
		var rbErr error
		rebroadcast, rbErr = s.inboundRebroadcastPayload(kind, payload, peer, delivery)
		if rbErr != nil {
			s.node.chainNode().deduper.Forget(fingerprint)
			return broadcastResult{}, rbErr
		}
		if s.node.chainNode().enqueueBroadcastDecode(offloadedBroadcastDecode{
			fingerprint:  fingerprint,
			overlay:      s.spec.Name,
			delivery:     delivery,
			trusted:      trusted,
			kind:         kind,
			block:        block,
			sourcePeerID: sourcePeerID,
			receivedAt:   time.Now(),
			msg:          msg,
			proofRoot:    proofRoot,
			preSigSet:    preSigSet,
			rebroadcast:  rebroadcast,
		}) {
			// the ack counts as "accepted" for relay purposes even though the
			// decode may still fail on the pool (mirrors the reference node,
			// which relays after signature validation, not after decode);
			// block stays unset, so the custom and FastSync fanout waits for
			// the worker's decode: the signatures do not cover data_compressed,
			// and the reference node sends only a deserialized broadcast to
			// custom overlays
			accepted := acceptedBroadcast{
				fingerprint: fingerprint,
				deduped:     true,
				delivery:    delivery,
				rebroadcast: rebroadcast,
			}
			if block.Workchain == -1 && block.Shard == topShard {
				wake := block
				accepted.masterchainWake = &wake
			}
			return acceptedBroadcastResult(accepted), nil
		}
		// pool refused: the decode below runs inline on this thread
	}

	if !cached {
		// Reached either because the payload kind cannot be offloaded (v1
		// carries its signatures inside the payload) or because the decode pool
		// refused it. The latter means this multi-MB decode now runs on a
		// transport receive goroutine, so it is measured separately from the
		// pool's decode_async stage.
		decodeStarted := s.node.chainNode().startBroadcastPipelineStage()
		downloaded, sigSet, err = s.node.chainNode().decodeBroadcastBlock(s.node.chainNode().runCtx, msg, proofRoot, preSigSet)
		decodeResult := broadcastPipelineResultSuccess
		if err != nil {
			decodeResult = broadcastPipelineResultError
			if isBroadcastDecompressionStateNotReady(err) {
				decodeResult = broadcastPipelineResultMiss
			}
		}
		s.node.chainNode().observeBroadcastPipelineStageSince(decodeStarted, broadcastPipelineStageDecodeInline, kind, delivery, decodeResult)
		// v1 payloads carry unverified signatures at this point, and their
		// deliveries never read the cache anyway — cache only verified kinds
		if err == nil && signaturesChecked {
			s.node.chainNode().decodedBroadcasts.put(kind, block, downloaded, sigSet)
		}
	}
	if err != nil {
		stateNotReady := isBroadcastDecompressionStateNotReady(err)
		if stateNotReady {
			pendingState, ok := broadcastDecompressionStateNotReady(err)
			if !ok {
				s.log.Debug().
					Err(err).
					Str("block", storage.FormatBlockRef(block)).
					Str("kind", kind).
					Msg("dropping pending block broadcast because state-ready artifact is missing")
				s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "state_artifact_missing")
				return ignoredBroadcastResult(), nil
			}

			_, isV2 := msg.(tonnodeapi.BlockBroadcastCompressedV2)
			if !isV2 {
				s.log.Debug().
					Err(err).
					Str("block", storage.FormatBlockRef(block)).
					Str("kind", kind).
					Msg("dropping pending block broadcast because payload type is not compressed-v2")
				s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "invalid_payload")
				return ignoredBroadcastResult(), nil
			}
			if rebroadcast == nil {
				var payloadErr error
				rebroadcast, payloadErr = s.inboundRebroadcastPayload(kind, payload, peer, delivery)
				if payloadErr != nil {
					s.node.chainNode().deduper.Forget(fingerprint)
					return broadcastResult{}, payloadErr
				}
			}

			var verifiedSignaturesKey []byte
			if preSigSet != nil {
				verifiedSignaturesKey = preSigSet.ContentKey(block)
			}
			s.node.chainNode().schedulePendingBlockBroadcastDecode(pendingBlockBroadcastDecode{
				fingerprint:           fingerprint,
				overlay:               s.spec.Name,
				delivery:              delivery,
				trusted:               trusted,
				kind:                  kind,
				block:                 block,
				sourcePeerID:          sourcePeerID,
				receivedAt:            time.Now(),
				msg:                   msg,
				prev:                  pendingState.prev,
				proofRoot:             pendingState.proofRoot,
				rebroadcast:           rebroadcast,
				verifiedSignaturesKey: verifiedSignaturesKey,
			})
			s.log.Debug().
				Err(err).
				Str("block", storage.FormatBlockRef(block)).
				Str("kind", kind).
				Msg("queued block broadcast until previous state is available")
		} else {
			s.log.Debug().
				Err(err).
				Str("block", storage.FormatBlockRef(block)).
				Str("kind", kind).
				Msg("dropping block broadcast because payload decode failed")
			s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "decode_failed")
		}

		if !stateNotReady {
			return ignoredBroadcastResult(), nil
		}
		accepted := acceptedBroadcast{
			fingerprint: fingerprint,
			deduped:     true,
			delivery:    delivery,
			rebroadcast: rebroadcast,
		}
		if block.Workchain == -1 && block.Shard == topShard {
			wake := block
			accepted.masterchainWake = &wake
		}
		return acceptedBroadcastResult(accepted), nil
	}

	if !signaturesChecked && sigSet == nil {
		s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "signature_parse_failed")
		return ignoredBroadcastResult(), nil
	}
	if !signaturesChecked {
		// v1 compressed payloads carry their signatures inside the payload, so
		// this kind alone pays the decode before it can be verified
		checkStarted := s.node.chainNode().startBroadcastPipelineStage()
		err = s.node.chainNode().checkBlockBroadcastSignatures(kind, block, downloaded.Proof, sigSet)
		checkResult := broadcastPipelineResultSuccess
		if err != nil {
			checkResult = broadcastPipelineResultError
		}
		s.node.chainNode().observeBroadcastPipelineStageSince(checkStarted, broadcastPipelineStageBlockSigCheck, kind, delivery, checkResult)
	}
	if err != nil {
		return s.dropUnverifiedBroadcast(fingerprint, kind, block, sourcePeerID, err)
	}

	if rebroadcast == nil {
		rebroadcast, err = s.inboundRebroadcastPayload(kind, payload, peer, delivery)
		if err != nil {
			s.node.chainNode().deduper.Forget(fingerprint)
			return broadcastResult{}, err
		}
	}

	accepted := s.acceptedBlockBroadcast(fingerprint, delivery, trusted, kind, block, sourcePeerID)
	accepted.deduped = true
	downloaded.SourcePeerID = sourcePeerID
	// Both branches above end with sigSet verified for this block; remember
	// the proven content so the apply path can skip an equal proof-signature
	// re-check.
	if sigSet != nil {
		downloaded.NotarizedOnly = !sigSet.Final()
		downloaded.SignaturesVerifiedKey = sigSet.ContentKey(block)
	}
	accepted.event.Downloaded = downloaded
	accepted.rebroadcast = rebroadcast
	if signaturesChecked {
		accepted.processedDecodeKind = kind
	}
	return acceptedBroadcastResult(accepted), nil
}

// dropUnverifiedBroadcast is the single policy point for signature-check
// failures: retryable ones are forgotten so a later delivery re-runs
// admission (and propagate err so the receiver retries), permanent ones stay
// deduplicated and are ignored.
func (s *overlaySubscription) dropUnverifiedBroadcast(fingerprint, kind string, block ton.BlockIDExt, sourcePeerID PeerID, err error) (broadcastResult, error) {
	s.node.chainNode().forgetBroadcastFingerprintIfRetryable(fingerprint, err)
	s.log.Debug().
		Err(err).
		Str("block", storage.FormatBlockRef(block)).
		Str("kind", kind).
		Str("source_peer_id", sourcePeerID.String()).
		Msg("dropping broadcast because validator signatures are not verified")
	s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "signature_check_failed")

	if errors.Is(err, ErrBroadcastSignatureRetryable) {
		return broadcastResult{}, err
	}
	return ignoredBroadcastResult(), nil
}

func (n *Node) forgetBroadcastFingerprintIfRetryable(fingerprint string, err error) {
	if fingerprint == "" || !errors.Is(err, ErrBroadcastSignatureRetryable) {
		return
	}

	n.deduper.Forget(fingerprint)
}

func (s *overlaySubscription) acceptedBlockCandidateBroadcast(fingerprint string, delivery Delivery, trusted bool, kind string, candidate BlockCandidatePublication, applied bool, msg any, payload *broadcastPayload, peer *overlayPeer, sourcePeerID PeerID) (broadcastResult, error) {
	if !s.node.chainNode().deduper.Mark(fingerprint, time.Now()) {
		s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "seen")
		return ignoredBroadcastResult(), nil
	}

	block := candidate.Block
	downloaded, _, cacheErr := s.node.chainNode().decodedBroadcasts.get(kind, block)
	processed := errors.Is(cacheErr, errDecodedBroadcastProcessed)
	relaySource := s.feedsPublicBlockRelay() || len(s.customBlockRelayTargets(block)) != 0
	if processed && !relaySource {
		s.node.chainNode().noteBroadcast("decode_reused", s.spec.Name, kind, delivery)
		return s.acceptedProcessedBlockBroadcast(fingerprint, delivery, kind, payload, peer)
	}
	// An overlay relay originates new authenticated traffic. Decode the bytes of
	// this delivery even if a different overlay already supplied the block ID.
	if cacheErr == nil && !relaySource {
		s.node.chainNode().noteBroadcast("decode_reused", s.spec.Name, kind, delivery)
	} else {
		decodeStarted := s.node.chainNode().startBroadcastPipelineStage()
		var err error
		if raw, ok := msg.(tonnodeapi.NewBlockCandidateBroadcast); ok {
			// validBlockCandidateBroadcast has already bound these exact bytes
			// to the advertised file hash, including the size limit.
			downloaded, err = decodeCheckedCandidateFile(kind, raw.ID, raw.Data)
		} else {
			downloaded, err = decodeBlockCandidateBroadcast(msg)
		}
		decodeResult := broadcastPipelineResultSuccess
		if err != nil {
			decodeResult = broadcastPipelineResultError
		}
		s.node.chainNode().observeBroadcastPipelineStageSince(decodeStarted, broadcastPipelineStageCandidateDecode, kind, delivery, decodeResult)
		if err != nil {
			s.log.Debug().
				Err(err).
				Str("block", storage.FormatBlockRef(block)).
				Str("kind", kind).
				Msg("dropping block candidate broadcast because payload decode failed")
			s.node.chainNode().noteBroadcastDrop(s.spec.Name, kind, "decode_failed")
			return ignoredBroadcastResult(), nil
		}
		if !processed && !applied {
			s.node.chainNode().decodedBroadcasts.put(kind, block, downloaded, nil)
		}
	}

	rebroadcast, err := s.inboundRebroadcastPayload(kind, payload, peer, delivery)
	if err != nil {
		s.node.chainNode().deduper.Forget(fingerprint)
		return broadcastResult{}, err
	}

	accepted := acceptedBroadcast{
		fingerprint: fingerprint, deduped: true, delivery: delivery,
		block: block.Copy(), rebroadcast: rebroadcast,
	}
	if relaySource {
		candidate.BlockBOC = downloaded.BlockBOC
		accepted.relayCandidate = &candidate
	}
	if processed || applied {
		return acceptedBroadcastResult(accepted), nil
	}
	downloaded.SourcePeerID = sourcePeerID
	assembleStarted := s.node.chainNode().startBroadcastPipelineStage()
	assembled, assembleErr := s.node.chainNode().rememberBlockFinalityCandidate(downloaded)
	assembleResult := broadcastPipelineResultMiss
	if assembleErr != nil {
		assembleResult = broadcastPipelineResultError
	} else if len(assembled) > 0 {
		assembleResult = broadcastPipelineResultSuccess
	}
	s.node.chainNode().observeBroadcastPipelineStageSince(assembleStarted, broadcastPipelineStageFinalityAssemble, kind, delivery, assembleResult)
	// An unsigned candidate is cached and not published to the non-final view on
	// its own: nothing vouches for the state its update names (reference
	// add_cached_block_data). It gets there through acceptBroadcastEvent, once a
	// verified certificate is assembled for it, or through
	// rememberShardBlockCandidate, once a verified shard top description covers
	// it.
	s.node.chainNode().rememberShardBlockCandidate(downloaded)
	if !isMasterchainBlock(downloaded.ID) {
		s.node.chainNode().observeBlockReceived(s.node.chainNode().runCtx, downloaded, false)
	}

	accepted.processedDecodeKind = kind
	accepted.extraEvents = s.blockFinalityBroadcastEvents(delivery, trusted, assembled)

	return acceptedBroadcastResult(accepted), nil
}

func (n *Node) acceptBroadcast(accepted acceptedBroadcast) {
	if accepted.fingerprint == "" {
		return
	}
	if !accepted.deduped && !n.deduper.Mark(accepted.fingerprint, time.Now()) {
		n.noteSeenAcceptedBroadcastDrop(accepted)
		return
	}

	if accepted.masterchainWake != nil {
		n.trackRawMasterchainBroadcast(*accepted.masterchainWake)
	}

	acceptedNoted := false
	if accepted.event != nil {
		acceptedNoted = n.acceptBroadcastEvent(*accepted.event, accepted.skipAcceptedMetric)
	}
	for _, event := range accepted.extraEvents {
		n.acceptBroadcastEvent(event, true)
	}

	if accepted.rebroadcast != nil {
		if !acceptedNoted && !accepted.skipAcceptedMetric {
			n.noteBroadcast(
				"accepted",
				accepted.rebroadcast.subscription.spec.Name,
				accepted.rebroadcast.kind,
				accepted.delivery,
			)
		}
		if !accepted.rebroadcast.skipOverlayRebroadcast {
			accepted.rebroadcast.subscription.enqueueRebroadcast(*accepted.rebroadcast)
		}
	}

	n.enqueueBlockOverlayFanout(accepted)
	// A rejected application event remains retryable through another delivery, so
	// only a successfully queued event may release the reusable decoded payload.
	// An event-free accept (the candidate path, which carries only extraEvents)
	// releases unconditionally: its payload is already pinned by the candidate
	// and finality caches, which outlive this entry and are consulted before any
	// network fetch.
	if accepted.processedDecodeKind != "" && (accepted.event == nil || acceptedNoted) {
		n.decodedBroadcasts.markProcessed(accepted.processedDecodeKind, *accepted.block)
	}
}

func (n *Node) acceptBroadcastEvent(event BroadcastEvent, skipAcceptedMetric bool) bool {
	n.trackUnverifiedBroadcastBlock(event)
	if event.Downloaded != nil && event.Downloaded.ID.Equals(&event.Block) {
		cacheStarted := n.startBroadcastPipelineStage()
		cacheResult := broadcastPipelineResultMiss
		if isMasterchainBlock(event.Downloaded.ID) {
			if n.rememberMasterchainNextBroadcastBlock(event.Downloaded) {
				cacheResult = broadcastPipelineResultSuccess
			}
		} else if n.rememberShardBroadcastBlock(event.Downloaded) {
			cacheResult = broadcastPipelineResultSuccess
		}
		n.observeBroadcastPipelineStageSince(cacheStarted, broadcastPipelineStageHotCacheNotify, event.Kind, event.Delivery, cacheResult)
		// Every block reaching this point carries a signature set this node has
		// verified. A notarized block is published too, unlisted: the state of
		// the next finally signed block is built on its state, and an unsigned
		// candidate never supplies one.
		//
		// The publication runs before the event is pushed, although it delays
		// the push and the relay by the state build. The event of a finally
		// signed shard block becomes a shard top description, and masterchain
		// collation reads the state of a new shard top from the non-final view
		// without waiting: a top whose state is still being built there is left
		// out of the block being collated.
		nonfinalKind := storage.LiveBlockNonfinalSigned
		if event.Downloaded.NotarizedOnly {
			nonfinalKind = storage.LiveBlockNonfinalNotarized
		}
		n.publishNonfinalDownloadedBlock(event.Downloaded, nonfinalKind)
		n.observeBroadcastBlockReceived(n.runCtx, event.Downloaded, !event.Downloaded.NotarizedOnly)
	}
	if !n.eventQueue.Push(event) {
		return false
	}
	if event.Delivery == DeliveryPlumtree {
		n.plumtreeBroadcastLogOnce.Do(func() {
			n.log.Debug().
				Str("overlay", event.Overlay).
				Str("kind", event.Kind).
				Str("block", storage.FormatBlockRef(event.Block)).
				Str("source_peer_id", event.SourcePeerID.String()).
				Msg("accepted first Plumtree broadcast")
		})
	}
	if !skipAcceptedMetric {
		n.noteBroadcast("accepted", event.Overlay, event.Kind, event.Delivery)
		n.noteBroadcastSourcePeer(event.Overlay, event.SourcePeerID)
	}
	return true
}

func (s *overlaySubscription) customBlockRelayTargets(block ton.BlockIDExt) []*overlaySubscription {
	// A protected overlay supplies custom overlays. A custom overlay can
	// supply others only when this node receives as a non-sender there.
	if s.fastSync == nil {
		if !s.spec.originatesLocalBroadcasts() {
			return nil
		}
		if _, sender := s.spec.BlockSenders[s.node.localID]; sender {
			return nil
		}
	}
	return s.node.chainNode().BlockBroadcasts().customTargets(block)
}

func (n *Node) enqueueBlockOverlayFanout(accepted acceptedBroadcast) {
	if accepted.rebroadcast == nil || accepted.block == nil {
		return
	}
	class, ok := blockOverlayFanoutClass(accepted.rebroadcast.kind)
	if !ok {
		return
	}

	if n.publicRebroadcast {
		n.queuePublicBlockRelay(accepted, class)
	}

	block := *accepted.block
	targets := accepted.rebroadcast.subscription.customBlockRelayTargets(block)
	if len(targets) == 0 {
		return
	}

	source := *accepted.rebroadcast
	now := time.Now()
	switch class {
	case "candidate":
		if accepted.relayCandidate == nil ||
			n.overlayFanoutDeduper.Seen(blockPublicationRouteFanoutKey(blockOverlayFanoutRouteCustom, class, block, false), now) ||
			n.overlayFanoutDeduper.Seen(blockPublicationRouteFanoutKey(blockOverlayFanoutRouteCustom, class, block, true), now) {
			return
		}
		var err error
		source.payload, err = serializeBlockCandidateBroadcast(*accepted.relayCandidate)
		if err != nil {
			n.log.Debug().Err(err).Msg("failed to serialize candidate for custom overlays")
			return
		}
		source.kind = blockCandidateBroadcastCompressedV2Kind
		if !n.overlayFanoutDeduper.Mark(blockPublicationRouteFanoutKey(blockOverlayFanoutRouteCustom, class, block, true), now) {
			return
		}
	case "finality":
		dedupeClass := class
		if accepted.notarizedOnly {
			dedupeClass = "notarization"
		}
		if err := source.materializePayload(); err != nil {
			n.log.Debug().Err(err).Msg("failed to serialize finality for custom overlays")
			return
		}
		if !n.overlayFanoutDeduper.Mark(blockPublicationRouteFanoutKey(blockOverlayFanoutRouteCustom, dedupeClass, block, true), now) {
			return
		}
	}

	for _, sub := range targets {
		enqueueLocalBlockFEC(sub, source.kind, source.payload)
	}
}

func finalityPlumtreeBroadcastID(
	block ton.BlockIDExt,
) ([sha256.Size]byte, error) {
	hash, err := tl.Hash(FinalityBroadcastID{ID: block})
	if err != nil {
		return [sha256.Size]byte{}, err
	}

	var id [sha256.Size]byte
	copy(id[:], hash)
	return id, nil
}

func blockOverlayFanoutClass(kind string) (string, bool) {
	switch kind {
	case "tonNode.newBlockCandidateBroadcast",
		"tonNode.newBlockCandidateBroadcastCompressed",
		"tonNode.newBlockCandidateBroadcastCompressedV2":
		return "candidate", true
	case blockFinalityBroadcastKind:
		return "finality", true
	default:
		return "", false
	}
}

const (
	blockOverlayFanoutRouteCustom   = "custom"
	blockOverlayFanoutRoutePublic   = "public"
	blockOverlayFanoutRouteFastSync = "fast-sync"
)

func fastSyncBroadcastSupported(msg any) bool {
	switch msg.(type) {
	case PlumtreeStatsExchange, tonnodeapi.BlockBroadcast,
		tonnodeapi.BlockBroadcastCompressed,
		tonnodeapi.BlockBroadcastCompressedV2,
		tonnodeapi.NewShardBlockBroadcast,
		tonnodeapi.NewExternalMessageBroadcast,
		tonnodeapi.NewBlockCandidateBroadcast,
		tonnodeapi.NewBlockCandidateBroadcastCompressed,
		tonnodeapi.NewBlockCandidateBroadcastCompressedV2,
		BlockFinalityBroadcast,
		OutMsgQueueProofBroadcast:
		return true
	default:
		return false
	}
}

func broadcastKindLabel(msg any) string {
	switch msg.(type) {
	case PlumtreeStatsExchange:
		return plumtreeStatsExchangeKind
	case tonnodeapi.BlockBroadcast:
		return "tonNode.blockBroadcast"
	case tonnodeapi.BlockBroadcastCompressed:
		return "tonNode.blockBroadcastCompressed"
	case tonnodeapi.BlockBroadcastCompressedV2:
		return "tonNode.blockBroadcastCompressedV2"
	case tonnodeapi.NewShardBlockBroadcast:
		return "tonNode.newShardBlockBroadcast"
	case tonnodeapi.NewExternalMessageBroadcast:
		return "tonNode.externalMessageBroadcast"
	case tonnodeapi.NewBlockCandidateBroadcast:
		return "tonNode.newBlockCandidateBroadcast"
	case tonnodeapi.NewBlockCandidateBroadcastCompressed:
		return "tonNode.newBlockCandidateBroadcastCompressed"
	case tonnodeapi.NewBlockCandidateBroadcastCompressedV2:
		return "tonNode.newBlockCandidateBroadcastCompressedV2"
	case BlockFinalityBroadcast:
		return blockFinalityBroadcastKind
	case OutMsgQueueProofBroadcast:
		return "tonNode.outMsgQueueProofBroadcast"
	case IhrMessageBroadcast:
		return "tonNode.ihrMessageBroadcast"
	default:
		return "unknown"
	}
}

func (n *Node) noteSeenAcceptedBroadcastDrop(accepted acceptedBroadcast) {
	if accepted.event != nil {
		n.noteBroadcastDrop(accepted.event.Overlay, accepted.event.Kind, "seen")
		return
	}
	if accepted.rebroadcast != nil {
		n.noteBroadcastDrop(accepted.rebroadcast.subscription.spec.Name, accepted.rebroadcast.kind, "seen")
	}
}

// broadcastFingerprint returns the raw sha256 bytes as a string key; dedupe
// maps never surface the key to humans, so it is not hex-encoded.
func broadcastFingerprint(overlayID []byte, payload []byte) string {
	hasher := sha256.New()
	hasher.Write(overlayID)
	hasher.Write(payload)
	var sum [sha256.Size]byte
	return string(hasher.Sum(sum[:0]))
}

func externalMessageFingerprint(overlayID []byte, data []byte) string {
	var hash maphash.Hash
	hash.SetSeed(externalMessageFingerprintSeed)
	hash.Write(overlayID)
	hash.Write(data)

	var key [8]byte
	binary.BigEndian.PutUint64(key[:], hash.Sum64())
	return string(key[:])
}

func validBlockBroadcast(block ton.BlockIDExt, proof []byte, data []byte) bool {
	return storage.BlockIDHashesKnown(block) && len(proof) > 0 && len(data) > 0
}

func validCompressedBroadcast(block ton.BlockIDExt, data []byte) bool {
	return storage.BlockIDHashesKnown(block) && len(data) > 0
}

func validBlockCandidateBroadcast(block ton.BlockIDExt, data []byte) bool {
	if !storage.BlockIDHashesKnown(block) || len(data) == 0 || len(data) > maxFullBlockBytes {
		return false
	}
	return bytes.Equal(hashSimpleBroadcastPayload(data), block.FileHash)
}
