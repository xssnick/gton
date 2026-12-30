package p2p

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/xssnick/gton/internal/extmsg"
	sharddomain "github.com/xssnick/gton/service/shard"
	"github.com/xssnick/tonutils-go/address"
	tonnodeapi "github.com/xssnick/tonutils-go/adnl/node"
	"github.com/xssnick/tonutils-go/tl"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

func (n *Node) SendExternalMessage(ctx context.Context, data []byte, dst *address.Address) error {
	if n.IsOffline() {
		return ErrOffline
	}
	addrKey, err := checkedExternalMessageAddressKey(dst)
	if err != nil {
		return err
	}
	return n.sendExternalMessage(ctx, data, addrKey, nil, nil, false, true)
}

func (n *Node) SendCheckedExternalMessage(ctx context.Context, data []byte, dst *address.Address, root *cell.Cell, msg *tlb.ExternalMessage) error {
	if n.IsOffline() {
		return ErrOffline
	}
	addrKey, err := checkedExternalMessageAddressKey(dst)
	if err != nil {
		return err
	}
	return n.sendExternalMessage(ctx, data, addrKey, root, msg, true, true)
}

func (n *Node) sendExternalMessage(ctx context.Context, data []byte, addrKey extmsg.AddressKey, root *cell.Cell, msg *tlb.ExternalMessage, checked bool, isLocal bool) error {
	if n.IsOffline() {
		return ErrOffline
	}
	if len(data) == 0 {
		return errors.New("external message is empty")
	}
	if len(data) > maxOverlayPayloadSize {
		return fmt.Errorf("external message is too large: %d", len(data))
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	payload, err := tl.Serialize(tonnodeapi.NewExternalMessageBroadcast{
		Message: tonnodeapi.ExternalMessage{Data: data},
	}, true)
	if err != nil {
		return fmt.Errorf("serialize external message broadcast: %w", err)
	}
	if len(payload) > maxOverlayPayloadSize {
		return fmt.Errorf("external message broadcast payload is too large: %d", len(payload))
	}

	now := time.Now()
	targets, err := n.externalMessageTargets(addrKey, data)
	if err != nil {
		return err
	}

	ev := ExternalMessageEvent{
		IsLocal:  isLocal,
		Priority: 0,
		Body:     data,
		Root:     root,
		Message:  msg,
	}

	pending := make([]externalMessageTarget, 0, len(targets))
	for _, target := range targets {
		if !n.allowDuplicateExternals && n.externalMessageSeen(target.hash, now) {
			continue
		}
		pending = append(pending, target)
	}
	if len(pending) == 0 {
		// A configured validator/collator may be between FastSync memberships.
		// Public isolation must not prevent local pool admission in that gap.
		// Neither may broadcast deduplication: the copy seen on every target can
		// be one this node rejected, for example before the account state caught up.
		if checked {
			return n.acceptCheckedExternalMessage(ctx, ev)
		}
		return n.acceptExternalMessage(ctx, ev)
	}

	// The address limit and the broadcast capacity are taken before admission:
	// admission may put the message into this node's pool, and a refusal after
	// that tells the client the message failed while it can still be included.
	if err = n.addExternalMessageAddressLimit(addrKey, now); err != nil {
		return err
	}

	costBytes := externalBroadcastCostBytes(pending, len(payload))
	sendAt, err := n.externalBroadcastPacer.Reserve(costBytes)
	if err != nil {
		n.externalMessageLimiter.Remove(addrKey, now)
		return err
	}

	if err = n.admitAndEnqueueExternalMessage(ctx, ev, checked, sendAt, pending, payload); err != nil {
		n.externalBroadcastPacer.Cancel(sendAt, costBytes)
		n.externalMessageLimiter.Remove(addrKey, now)
		return err
	}
	return nil
}

func (n *Node) admitAndEnqueueExternalMessage(ctx context.Context, ev ExternalMessageEvent, checked bool, sendAt time.Time, targets []externalMessageTarget, payload []byte) error {
	var err error
	if checked {
		err = n.acceptCheckedExternalMessage(ctx, ev)
	} else {
		err = n.acceptExternalMessage(ctx, ev)
	}
	if err != nil {
		return err
	}

	if err = n.externalBroadcastPacer.Wait(ctx, sendAt); err != nil {
		return err
	}
	return n.enqueueExternalMessageTargets(targets, payload, time.Now())
}

func (n *Node) acceptExternalMessage(ctx context.Context, event ExternalMessageEvent) error {
	if n.externalMessageAdmission == nil {
		return nil
	}
	return n.externalMessageAdmission.AcceptExternalMessage(ctx, event)
}

func (n *Node) checkExternalMessage(ctx context.Context, event ExternalMessageEvent) (ExternalMessageEvent, error) {
	if n.externalMessageAdmission == nil {
		return event, nil
	}
	return n.externalMessageAdmission.CheckExternalMessage(ctx, event)
}

func (n *Node) externalMessageSeen(hash string, now time.Time) bool {
	return n.processedExternalMessages.Seen(hash, now) || n.myExternalMessages.Seen(hash, now)
}

func (n *Node) acceptCheckedExternalMessage(ctx context.Context, event ExternalMessageEvent) error {
	if n.externalMessageAdmission == nil {
		return nil
	}
	return n.externalMessageAdmission.AcceptCheckedExternalMessage(ctx, event)
}

type externalMessageTarget struct {
	sub  *overlaySubscription
	hash string
}

func (n *Node) enqueueExternalMessageTargets(targets []externalMessageTarget, payload []byte, now time.Time) error {
	available := len(targets)
	queued := 0
	for _, target := range targets {
		// Isolation may have started while admission or the pacer was waiting.
		// Losing the last public route still leaves the local admission valid.
		if target.sub.publicOverlayPaused() {
			available--
			continue
		}
		req := rebroadcastRequest{
			subscription: target.sub,
			kind:         "tonNode.externalMessageBroadcast",
			payload:      payload,
			local:        true,
		}
		if !target.sub.enqueueRebroadcast(req) {
			continue
		}
		n.myExternalMessages.Mark(target.hash, now)
		queued++
	}
	if queued == 0 && available != 0 {
		return errors.New("local external message rebroadcast queues are full")
	}
	return nil
}

func externalBroadcastCostBytes(targets []externalMessageTarget, payloadLen int) int64 {
	var cost int64
	for _, target := range targets {
		req := rebroadcastRequest{
			subscription: target.sub,
			kind:         "tonNode.externalMessageBroadcast",
			payloadSize:  payloadLen,
			local:        true,
		}
		fanout := target.sub.rebroadcastFanoutForRequest(req)
		if tree := target.sub.plumtree; tree != nil && !target.sub.spec.floodsWholeRoster() {
			tree.engine.simpleEager.Range(func(key, value any) bool { fanout++; return true })
		}
		cost += int64(payloadLen) * int64(fanout)
	}
	return cost
}

func (n *Node) externalMessageTargets(addrKey extmsg.AddressKey, data []byte) ([]externalMessageTarget, error) {
	customTargets, skipPublic := n.customExternalMessageTargets(addrKey, data)
	fastSync, err := n.fastSyncSubscriptionForBlock(ton.BlockIDExt{
		Workchain: addrKey.Workchain,
		Shard:     externalMessageLeafShard(addrKey),
	})
	if err != nil {
		return nil, err
	}
	hasFastSync := fastSync != nil && fastSync.isActive()
	capacity := len(customTargets) + 1
	if hasFastSync {
		capacity++
	}
	targets := make([]externalMessageTarget, 0, capacity)
	targets = append(targets, customTargets...)
	if hasFastSync {
		targets = append(targets, externalMessageTarget{
			sub:  fastSync,
			hash: externalMessageFingerprint(fastSync.spec.ShortID, data),
		})
	}

	if !skipPublic && !n.disablePublicExternalMessages {
		sub, err := n.publicExternalMessageSubscription(addrKey)
		if errors.Is(err, errOverlayInactive) {
			return targets, nil
		}
		if err != nil {
			return nil, err
		}
		targets = append(targets, externalMessageTarget{
			sub:  sub,
			hash: externalMessageFingerprint(sub.spec.ShortID, data),
		})
	}
	return targets, nil
}

// publicExternalMessageSubscription selects the overlay of the destination shard
// at the monitored depth. While the workchain is split less than that depth, no
// node monitoring it joins such an overlay, so the message goes to the closest
// joined parent, as in FullNodeImpl::get_shard_overlay_actor.
func (n *Node) publicExternalMessageSubscription(addrKey extmsg.AddressKey) (*overlaySubscription, error) {
	block, err := n.overlayBlockForDownload(ton.BlockIDExt{
		Workchain: addrKey.Workchain,
		Shard:     externalMessageLeafShard(addrKey),
	})
	if err != nil {
		return nil, err
	}

	for block.Shard != topShard {
		joined, err := n.shardOverlayJoined(block.Workchain, block.Shard)
		if err != nil {
			return nil, err
		}
		if joined {
			break
		}

		block.Shard, err = sharddomain.Parent(block.Shard)
		if err != nil {
			return nil, fmt.Errorf("parent of external message shard: %w", err)
		}
	}
	return n.subscriptionForOverlayBlock(block)
}

func (n *Node) shardOverlayJoined(workchain int32, shard int64) (bool, error) {
	spec, err := buildOverlaySpec(n.zeroStateFileHash, workchain, shard, overlayName(workchain, shard))
	if err != nil {
		return false, fmt.Errorf("build external message overlay: %w", err)
	}

	n.subscriptionsMx.RLock()
	sub := n.subscriptions[overlaySpecKey(spec)]
	n.subscriptionsMx.RUnlock()

	return sub != nil && sub.isActive(), nil
}

func (n *Node) customExternalMessageTargets(addrKey extmsg.AddressKey, data []byte) ([]externalMessageTarget, bool) {
	leafShard := externalMessageLeafShard(addrKey)
	targets := make([]externalMessageTarget, 0)
	skipPublic := false
	for _, sub := range n.subscriptionsSnapshot() {
		if sub == nil || !sub.spec.originatesLocalBroadcasts() || !sub.isActive() {
			continue
		}
		if _, ok := sub.spec.MsgSenders[n.localID]; !ok {
			continue
		}
		if !sub.spec.sendsShard(addrKey.Workchain, leafShard) {
			continue
		}
		targets = append(targets, externalMessageTarget{
			sub:  sub,
			hash: externalMessageFingerprint(sub.spec.ShortID, data),
		})
		if sub.spec.SkipPublicMsgSend {
			skipPublic = true
		}
	}
	return targets, skipPublic
}

func externalMessageLeafShard(key extmsg.AddressKey) int64 {
	return int64(binary.BigEndian.Uint64(key.Account[:8]) | 1)
}

type parsedExternalMessage struct {
	root    *cell.Cell
	message *tlb.ExternalMessage
	address extmsg.AddressKey
}

func parseExternalMessageData(data []byte) (parsedExternalMessage, error) {
	root, message, err := extmsg.ParseMessage(data)
	if err != nil {
		return parsedExternalMessage{}, err
	}
	return parsedExternalMessage{
		root:    root,
		message: message,
		address: extmsg.AddressKeyFor(message.DstAddr),
	}, nil
}

func checkedExternalMessageAddressKey(addr *address.Address) (extmsg.AddressKey, error) {
	if addr == nil {
		return extmsg.AddressKey{}, errors.New("external message destination address is nil")
	}
	if addr.Type() != address.StdAddress || addr.BitsLen() != 256 {
		return extmsg.AddressKey{}, errors.New("external message destination address is not a std 256-bit address")
	}
	return extmsg.AddressKeyFor(addr), nil
}

func (n *Node) addExternalMessageAddressLimit(key extmsg.AddressKey, now time.Time) error {
	err := n.externalMessageLimiter.Add(key, now)
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w %d:%x", err, key.Workchain, key.Account[:])
}
