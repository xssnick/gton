package p2p

import (
	"crypto/ed25519"
	"slices"
	"time"

	"github.com/xssnick/gton/service/p2p/internal/fastsync"
	"github.com/xssnick/tonutils-go/adnl/address"
)

// RegistryNode contains the peer's authenticated identity and address list.
type RegistryNode struct {
	PublicKey ed25519.PublicKey
	Addresses *address.List
}

// ProtectedOverlayRegistry is the immutable transport view of one registry
// state. A node may advertise an address independently of its overlay role.
type ProtectedOverlayRegistry struct {
	Authorized map[PeerID]struct{}
	Addresses  map[PeerID]RegistryNode
}

// A registry address change updates already attached transports. Unknown peers
// are resolved lazily when their overlay or archive first needs a connection.
func (n *Node) replaceProtectedRegistry(next *ProtectedOverlayRegistry) {
	if previous := n.protectedRegistry.Swap(next); next == previous || next == nil {
		return
	}
	for id, record := range next.Addresses {
		pooled := n.pool.retainByID(id)
		if pooled == nil {
			continue
		}
		endpoint, err := peerEndpointFromAddresses(record.Addresses.Addresses)
		if err == nil {
			if endpoint.quicAddr != "" && endpoint.quicAddr != pooled.route.QUICAddress() {
				pooled.route.RefreshQUICAddress(endpoint.quicAddr)
			}
			if endpoint.adnlAddr != "" && endpoint.adnlAddr != pooled.adnl.RemoteAddr() {
				_, err = n.pool.gateway.RegisterClient(endpoint.adnlAddr, record.PublicKey)
			}
		}
		if err != nil {
			n.log.Debug().Err(err).Str("peer", id.String()).Msg("could not update a registry peer endpoint")
		}
		n.pool.releaseRetained(pooled)
	}
}

func (r *ProtectedOverlayRegistry) authorizes(id PeerID) bool {
	if r == nil {
		return false
	}
	_, ok := r.Authorized[id]
	return ok
}

func (r *ProtectedOverlayRegistry) protectedIDs() []fastsync.ID {
	if r == nil {
		return nil
	}
	ids := make([]fastsync.ID, 0, len(r.Authorized))
	for id := range r.Authorized {
		ids = append(ids, fastsync.ID(id))
	}
	return ids
}

func (r *fastSyncOverlayRuntime) current() *PlumtreePolicy {
	return r.plumtreePolicy.Load()
}

func (r *fastSyncOverlayRuntime) currentRoster() FastSyncValidatorRoster {
	r.rootsMu.Lock()
	defer r.rootsMu.Unlock()
	return r.spec.roster
}

func (r *fastSyncOverlayRuntime) registryCount() int {
	r.rootsMu.Lock()
	defer r.rootsMu.Unlock()
	if r.spec.registry == nil {
		return 0
	}
	return len(r.spec.registry.Authorized)
}

func (s *overlaySubscription) fixedNodeIDs() []PeerID {
	if s.fastSync != nil {
		return s.fastSync.currentRoster().adnlIDsRef()
	}
	return s.spec.FixedNodes
}

func fastSyncIDs(ids []PeerID) []fastsync.ID {
	result := make([]fastsync.ID, len(ids))
	for i, id := range ids {
		result[i] = fastsync.ID(id)
	}
	return result
}

func (s *overlaySubscription) updateProtectedMembers(spec overlaySpec) bool {
	r := s.fastSync
	next := spec.FastSync
	r.rootsMu.Lock()
	rosterChanged := r.spec.rosterFingerprint != next.rosterFingerprint
	registryChanged := r.spec.registry != next.registry
	if rosterChanged || registryChanged {
		r.peers.UpdateMembership(fastSyncIDs(next.roster.adnlIDsRef()), next.registry.protectedIDs(), next.permanentFlags)
		r.spec.registry = next.registry
	}
	if rosterChanged {
		r.spec.roster = next.roster
		r.spec.rosterFingerprint = next.rosterFingerprint
		r.aliveRoots = slices.DeleteFunc(r.aliveRoots, func(id PeerID) bool {
			return !next.roster.ContainsADNL(id)
		})
		clear(r.aliveRootIndex)
		for i, id := range r.aliveRoots {
			r.aliveRootIndex[id] = i
		}
		s.broadcastReceiver.SetAuthorizedKeys(spec.AuthorizedKeys)
		policy := NewPlumtreePolicy(next.roster.adnlIDsRef())
		r.plumtreePolicy.Store(&policy)
	}
	r.rootsMu.Unlock()

	return registryChanged || rosterChanged
}

func (s *overlaySubscription) pruneProtectedMembers() {
	r := s.fastSync
	r.peers.Prune(time.Now())
	for _, peer := range s.peersSnapshot() {
		if !r.contains(peer.id) || r.permanent(peer.id) != peer.fixedMember {
			s.removePeerIfCurrent(peer)
		}
	}
}

// Manual public rebroadcast and ordinary full nodes stay on public overlays.
// Validator/collator processes leave them until the protected authority's
// election-aware warmup window. Shard lifecycle owns the subscriptions so
// reactivation preserves the latest monitored shard set.
func (s *overlaySubscription) publicOverlayPaused() bool {
	return s.spec.isPublicShard() && s.node.publicPaused.Load()
}

func (n *Node) refreshPublicOverlayMode(now time.Time) {
	n.subscriptionsMx.Lock()
	defer n.subscriptionsMx.Unlock()
	until := n.protectedUntil.Load()
	if n.privateNetwork != nil {
		until = max(until, n.privateNetwork.protectedUntil.Load())
	}
	n.publicDisabledUntil.Store(until)
	paused := until > now.UnixNano()
	if n.publicPaused.Swap(paused) == paused {
		return
	}
	for _, sub := range n.subscriptions {
		if !sub.spec.isPublicShard() {
			continue
		}
		sub.mx.Lock()
		sub.broadcastReceiver.SetActive(!sub.removed && !sub.inactive && !sub.chainBroadcastsPaused())
		sub.broadcastTargetsGen.Add(1)
		sub.notifyPeersChangedLocked()
		sub.mx.Unlock()
	}
	n.log.Info().Bool("public_overlays_enabled", !paused).Msg("updated public overlays from protected membership")
}
