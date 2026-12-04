package p2p

import (
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/xssnick/gton/internal/extmsg"
	"github.com/xssnick/tonutils-go/adnl/keys"
	"github.com/xssnick/tonutils-go/adnl/overlay"
	"github.com/xssnick/tonutils-go/tl"
	"github.com/xssnick/tonutils-go/ton"
)

type publicRelayCounters struct {
	arrivals [2]atomic.Uint64
	sent     [2]atomic.Uint64
	last     atomic.Int64
}

type PublicRelayStatus struct {
	Chain         string
	Kind          string
	Arrivals      [2]uint64 // protected, custom
	Sent          [2]uint64
	LastTimestamp int64
}

func publicRelayIndices(block ton.BlockIDExt, class string) (chain, kind int) {
	if block.Workchain != -1 {
		chain = 1
	}
	if class == "finality" {
		kind = 1
	}
	return
}

func (n *Node) publicRelayStats() []PublicRelayStatus {
	if !n.publicRebroadcast {
		return nil
	}
	rows := make([]PublicRelayStatus, 0, 4)
	for chain, chainName := range [...]string{"master", "shard"} {
		for kind, kindName := range [...]string{"candidate", "finality"} {
			counters := &n.publicRelayCounts[chain][kind]
			rows = append(rows, PublicRelayStatus{Chain: chainName, Kind: kindName, Arrivals: [2]uint64{counters.arrivals[0].Load(), counters.arrivals[1].Load()}, Sent: [2]uint64{counters.sent[0].Load(), counters.sent[1].Load()}, LastTimestamp: counters.last.Load()})
		}
	}
	return rows
}

type publicBlockRelay struct {
	block       ton.BlockIDExt
	class       string
	source      string
	sourceIndex int
	key         string
	payload     []byte
	candidate   BlockCandidatePublication
}

func (n *Node) loadPublicRelayCertificates(config map[PeerID][]byte) error {
	if len(config) == 0 {
		return nil
	}
	certs := make(map[PeerID]overlay.CheckableCert, len(config))
	for id, data := range config {
		if len(data) > 512 {
			return fmt.Errorf("public relay certificate for %x is too large", id[:])
		}
		var boxed any
		rest, err := tl.Parse(&boxed, data, true)
		if err != nil {
			return fmt.Errorf("decode public relay certificate for %x: %w", id[:], err)
		}
		cert, ok := boxed.(overlay.CheckableCert)
		if !ok || len(rest) != 0 {
			return fmt.Errorf("invalid public relay certificate for %x", id[:])
		}
		verdict, err := cert.Check(n.localID[:], id[:], maxOverlayPayloadSize, true)
		if err != nil || verdict != overlay.CertCheckResultTrusted {
			return fmt.Errorf("public relay certificate for %x must authorize the node's ADNL key", id[:])
		}
		certs[id] = cert
	}
	n.publicRebroadcastCertificates = certs
	return nil
}

func (n *Node) queuePublicBlockRelay(accepted acceptedBroadcast, class string) {
	sub := accepted.rebroadcast.subscription
	sourceIndex := 1
	if sub.fastSync != nil {
		sourceIndex = 0
	} else if !sub.spec.originatesLocalBroadcasts() {
		return
	}
	if class != "candidate" && class != "finality" {
		return
	}

	req := publicBlockRelay{block: *accepted.block, class: class, source: sub.spec.Name, sourceIndex: sourceIndex}
	chain, kind := publicRelayIndices(req.block, class)
	n.publicRelayCounts[chain][kind].arrivals[sourceIndex].Add(1)
	req.key = blockPublicationRouteFanoutKey(blockOverlayFanoutRoutePublic, class, req.block, true)
	if class == "candidate" {
		if accepted.relayCandidate == nil {
			return
		}
		req.candidate = *accepted.relayCandidate
	} else {
		if err := accepted.rebroadcast.materializePayload(); err != nil {
			return
		}
		req.payload = accepted.rebroadcast.payload
	}
	if !n.overlayFanoutDeduper.Mark(req.key, time.Now()) {
		return
	}
	if !n.blockBroadcasts.queue.Push(blockPublicationRequest{kind: blockPublicRelay, relay: req}) {
		n.overlayFanoutDeduper.Forget(req.key)
		n.noteBroadcastDrop(req.source, class, "public_relay_queue_full")
	}
}

func (b *BlockBroadcasts) runPublicRelay(req publicBlockRelay) {
	if err := b.publishPublicRelay(req); err != nil {
		b.node.overlayFanoutDeduper.Forget(req.key)
		b.node.noteBroadcastDrop(req.source, req.class, "public_relay_failed")
		b.logDrop(req.block, req.class+".public_relay", err)
		return
	}
	chain, kind := publicRelayIndices(req.block, req.class)
	counter := &b.node.publicRelayCounts[chain][kind]
	counter.sent[req.sourceIndex].Add(1)
	counter.last.Store(time.Now().Unix())
}

func (b *BlockBroadcasts) publishPublicRelay(req publicBlockRelay) error {
	sub, err := b.node.subscriptionForBlock(req.block)
	if err != nil {
		return err
	}
	if sub.plumtree == nil || !sub.isActive() {
		return errOverlayInactive
	}
	payload := req.payload
	if req.class == "candidate" {
		payload, err = serializeBlockCandidateBroadcast(req.candidate)
		if err != nil {
			return err
		}
	}
	certificate, err := b.publicRelayCertificate(sub, uint32(len(payload)))
	if err != nil {
		return err
	}
	if req.class == "candidate" {
		return sub.plumtree.originateFECWithCertificate(certificate, overlay.BroadcastFlagAnySender, payload)
	}
	id, err := finalityPlumtreeBroadcastID(req.block)
	if err != nil {
		return err
	}
	return sub.plumtree.originateSimpleWithCertificate(certificate, overlay.BroadcastFlagAnySender, id, payload)
}

func (b *BlockBroadcasts) publicRelayCertificate(sub *overlaySubscription, size uint32) (any, error) {
	policy := sub.plumtree.policySource.current()
	if policy == nil {
		return nil, errPlumtreeSourceNotAllowed
	}
	if policy.authorizes(sub.node.localID, size) {
		return overlay.CertificateEmpty{}, nil
	}
	id, err := NewPeerID(sub.spec.ShortID)
	if err != nil {
		return nil, err
	}
	if cert, ok := b.node.publicRebroadcastCertificates[id]; ok {
		var issuer any
		switch value := cert.(type) {
		case overlay.Certificate:
			issuer = value.IssuedBy
		case overlay.CertificateV2:
			issuer = value.IssuedBy
		}
		key, ok := issuer.(keys.PublicKeyED25519)
		if ok {
			issuerID, err := peerIDFromED25519PublicKey(key.Key)
			if err == nil && policy.authorizes(issuerID, size) {
				result, err := cert.Check(sub.node.localID[:], id[:], size, true)
				if err == nil && result == overlay.CertCheckResultTrusted {
					return cert, nil
				}
			}
		}
	}
	b.producersMu.Lock()
	var signer overlay.BroadcastSigner
	for lease, key := range b.signers {
		if policy.authorizes(key, size) {
			signer = lease.signer
			break
		}
	}
	b.producersMu.Unlock()
	if signer == nil {
		return nil, errors.New("public relay requires an authorized validator key or shard overlay certificate")
	}
	return b.publicationCertificate(sub, signer, time.Now())
}

func (n *Node) relayPublicExternal(address extmsg.AddressKey, body []byte, broadcast *broadcastPayload, now time.Time) {
	if n.disablePublicExternalMessages || n.externalMessageAdmission == nil {
		return
	}
	sub, err := n.fastSyncSubscriptionForBlock(ton.BlockIDExt{Workchain: address.Workchain, Shard: externalMessageLeafShard(address)})
	if err != nil || sub == nil || !sub.isActive() {
		n.publicRelayExternal[1].Add(1)
		return
	}
	payload, err := broadcast.bytes()
	if err != nil {
		return
	}
	target := externalMessageTarget{sub: sub, hash: externalMessageFingerprint(sub.spec.ShortID, body)}
	if err = n.enqueueExternalMessageTargets([]externalMessageTarget{target}, payload, now); err == nil {
		n.publicRelayExternal[0].Add(1)
	} else {
		n.publicRelayExternal[2].Add(1)
	}
}
