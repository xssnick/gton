package p2p

import (
	"github.com/xssnick/gton/service/p2p/internal/fastsync"
	adnlquic "github.com/xssnick/tonutils-go/adnl/quic"
)

// The library defaults size QUIC for a general-purpose node and mirror the C++
// reference, where an accepted connection costs little. Here each one costs ~4
// goroutines and its buffers, and the working set is tens of peers: plumtree
// needs at most plumtreeActiveNeighbourLimit per overlay, and the node caps its
// own dialing at maxOutboundQUICPaths. So the defaults are narrowed for this
// node rather than for every tonutils user.
const (
	// nodeMaxQUICConnections bounds ordinary inbound connections; permanent
	// members are not counted. Over it the busiest address loses its least active
	// connection.
	nodeMaxQUICConnections = 1024
	// nodeMaxQUICConnectionsPerIP: a legitimate peer opens one path to us. Tens
	// allow for several nodes behind one address; a thousand only ever means a
	// flood from a single host.
	nodeMaxQUICConnectionsPerIP = 32
	// nodeMaxQUICPeerPaths bounds the shared path table. Permanent members and
	// our own dialing take room from the part open to ordinary inbound peers, so
	// it must hold them on top of nodeMaxQUICConnections. Otherwise ordinary
	// newcomers are refused by the table before anything is evicted.
	nodeMaxQUICPeerPaths = 3072
	// nodeQUICOutboundPathReserve keeps room for our own dialing no matter how
	// much inbound pressure there is. It must exceed maxOutboundQUICPaths, or
	// the sweep would free slots straight into a flood.
	nodeQUICOutboundPathReserve = 512
)

func nodeQUICLimits() adnlquic.Limits {
	limits := adnlquic.DefaultLimits()
	limits.MaxConnections = nodeMaxQUICConnections
	limits.MaxConnectionsPerIP = nodeMaxQUICConnectionsPerIP
	limits.MaxPeerPaths = nodeMaxQUICPeerPaths
	limits.OutboundPathReserve = nodeQUICOutboundPathReserve
	limits.ReservedIncomingBytes = limits.MaxBufferedIncomingBytes / 2
	limits.MessageUniStreams = true
	// The node coalesces DHT lookup and handshake in its per-peer route.
	limits.ExternalDialBackoff = true
	return limits
}

// QUIC classifies by the authenticated transport key. A registry role grants
// overlay access, while transport trust belongs only to permanent members.
func (n *Node) trustedOverlayPeerLocked(id PeerID) bool {
	for _, sub := range n.subscriptions {
		if sub.fastSync != nil && sub.fastSync.permanent(id) {
			return true
		}
		if sub.spec.membersArePermanent() && sub.spec.usesTwoStepDelivery() {
			if _, ok := sub.spec.FixedNodeIDs[id]; ok {
				return true
			}
		}
	}
	return false
}

func (n *Node) quicReceiveClass(key [32]byte) adnlquic.ReceiveClass {
	id := fastsync.ValidatorID[PeerID](key)
	n.subscriptionsMx.RLock()
	trusted := n.trustedOverlayPeerLocked(id)
	n.subscriptionsMx.RUnlock()
	if trusted {
		return adnlquic.ReceiveReserved
	}
	return adnlquic.ReceiveOrdinary
}

func (n *Node) peerQUICMTU(key [32]byte) int64 {
	id := fastsync.ValidatorID[PeerID](key)
	n.subscriptionsMx.RLock()
	defer n.subscriptionsMx.RUnlock()
	mtu := int64(2048)
	for _, sub := range n.subscriptions {
		if sub.fastSync != nil && sub.fastSync.permanent(id) {
			mtu = max(mtu, maxOverlayPayloadSize+1024)
		} else if sub.spec.membersArePermanent() && sub.spec.usesTwoStepDelivery() {
			if _, ok := sub.spec.FixedNodeIDs[id]; ok {
				mtu = max(mtu, sub.permanentQUICMTU)
			}
		}
		if sub.plumtree != nil && !sub.chainBroadcastsPaused() &&
			(sub.fastSync == nil || !sub.fastSync.declinesPlumtreeBroadcasts()) && sub.plumtree.engine.acceptsEagerMTU(id) {
			return adnlquic.MaxPlumtreePayloadSize
		}
	}
	return mtu
}
