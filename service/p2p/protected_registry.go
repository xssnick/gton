package p2p

import (
	"crypto/ed25519"
	"slices"
	"time"

	"github.com/xssnick/gton/service/p2p/internal/fastsync"
	"github.com/xssnick/tonutils-go/adnl/address"
	adnlquic "github.com/xssnick/tonutils-go/adnl/quic"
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

// InitRegistryAddresses seeds both transports for snapshot downloads. A
// checkpoint must never replace a registry already installed by live sync.
func (n *Node) InitRegistryAddresses(addresses map[PeerID]RegistryNode) {
	if len(addresses) == 0 {
		return
	}
	n.fastSyncStateMx.Lock()
	defer n.fastSyncStateMx.Unlock()
	if n.protectedRegistry.Load() != nil {
		return
	}

	view := &ProtectedOverlayRegistry{Addresses: addresses}
	n.replaceProtectedRegistry(view)
	if n.privateNetwork != nil {
		n.privateNetwork.replaceProtectedRegistry(view)
	}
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

// hasQUICEndpoint reports whether the registry gives an address the peer can be
// dialed at while the IPv4 allowlist is in force.
func (r *ProtectedOverlayRegistry) hasQUICEndpoint(id PeerID) bool {
	if r == nil {
		return false
	}
	node, ok := r.Addresses[id]
	if !ok {
		return false
	}
	endpoint, err := adnlquic.PeerEndpoint(node.Addresses.Addresses)
	return err == nil && endpoint.Addr().Is4() && !endpoint.Addr().IsUnspecified() && endpoint.Port() != 0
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

func (n *Node) isolationDeadline(state FastSyncState) int64 {
	if state.Registry == nil {
		return 0
	}

	var until int64
	for network := n; network != nil; network = network.privateNetwork {
		id := network.localID
		authorized := state.Registry.authorizes(id)
		if !authorized && !state.Roster.ContainsADNL(id) && id != n.collatorADNLID {
			continue
		}

		// Leaving public overlays with a missing or stale local advertisement
		// cuts the node off from its protected peers.
		record, ok := state.Registry.Addresses[id]
		if !ok {
			return 0
		}
		registered, err := adnlquic.PeerEndpoint(record.Addresses.Addresses)
		if err != nil || !registered.Addr().Is4() || registered.Addr().IsUnspecified() || registered.Port() == 0 {
			return 0
		}
		configured, err := adnlquic.PeerEndpoint(network.gateway.GetAddressList().Addresses)
		if err != nil || configured != registered {
			return 0
		}

		until = max(until, int64(state.Roster.authorityUntil[id]))
		if authorized {
			until = max(until, int64(state.MasterchainUnixTime)+12*60*60)
		}
	}
	if until == 0 {
		return 0
	}
	return time.Unix(until, 0).Add(-state.PublicWarmupPeriod).UnixNano()
}

// Every valid address in the registry participates in transport admission.
// Membership and permission to originate broadcasts remain separate checks.
func (r *ProtectedOverlayRegistry) allowedIPs() map[[4]byte]struct{} {
	if r == nil {
		return nil
	}
	ips := make(map[[4]byte]struct{}, len(r.Addresses))
	for _, node := range r.Addresses {
		for _, addr := range node.Addresses.Addresses {
			switch addr.(type) {
			case address.UDP, *address.UDP, address.QUIC, *address.QUIC:
				ip := address.IPValue(addr).To4()
				if ip != nil && !ip.IsUnspecified() && uint16(address.PortValue(addr)) != 0 {
					ips[[4]byte(ip)] = struct{}{}
				}
			}
		}
	}
	return ips
}

// Called under fastSyncStateMx by registry reconciliation and the warmup timer.
func (n *Node) refreshPublicOverlayMode(now time.Time) {
	paused := n.publicDisabledUntil.Load() > now.UnixNano()
	var registry *ProtectedOverlayRegistry
	if paused {
		registry = n.protectedRegistry.Load()
	}
	if registry == n.isolatedRegistry {
		return
	}
	wasPaused := n.isolatedRegistry != nil
	n.isolatedRegistry = registry
	if paused && !wasPaused {
		n.setADNLNetworkEnabled(false)
	}

	// Closing revoked QUIC paths may call back into the subscriptions.
	// Never hold subscriptionsMx while applying the new transport policy.
	for network := n; network != nil; network = network.privateNetwork {
		ips := registry.allowedIPs()
		if paused {
			for _, endpoint := range network.customQUICEndpoints {
				ips[endpoint.Addr().As4()] = struct{}{}
			}
		}
		network.quicGateway.SetIPv4Allowlist(ips)
	}
	if paused == wasPaused {
		return
	}

	var public []*overlaySubscription
	n.subscriptionsMx.Lock()
	n.publicPaused.Store(paused)
	for _, sub := range n.subscriptions {
		if !sub.spec.isPublicShard() {
			continue
		}
		public = append(public, sub)
		sub.mx.Lock()
		sub.broadcastReceiver.SetActive(!sub.removed && !sub.inactive && !sub.chainBroadcastsPaused())
		sub.broadcastTargetsGen.Add(1)
		sub.notifyPeersChangedLocked()
		sub.mx.Unlock()
	}
	n.subscriptionsMx.Unlock()

	if !paused {
		n.setADNLNetworkEnabled(true)
		for _, sub := range public {
			sub.warmupPendingPeers()
		}
	}
	if paused {
		n.warnUnreachableCustomMembers(registry)
	}
	n.log.Info().Bool("public_overlays_enabled", !paused).Msg("updated public overlays from protected membership")
}

// Without discovery a custom overlay member is reachable only through the
// registry or a configured endpoint. The rest stay cut off until the node
// returns to the public overlays, which the operator can fix in the config.
func (n *Node) warnUnreachableCustomMembers(registry *ProtectedOverlayRegistry) {
	for _, sub := range n.subscriptionsSnapshot() {
		if !sub.spec.membersMayLackRegistryAddress() {
			continue
		}

		var unreachable []string
		for _, id := range sub.spec.FixedNodes {
			_, configured := n.customQUICEndpoints[id]
			if !configured && !registry.hasQUICEndpoint(id) && id != n.localID {
				unreachable = append(unreachable, id.String())
			}
		}
		if len(unreachable) > 0 {
			n.log.Warn().
				Str("overlay", sub.spec.Name).
				Strs("peer_ids", unreachable).
				Msg("custom overlay members are unreachable while public networking is off: set their quic_ip and quic_port")
		}
	}
}

func (n *Node) setADNLNetworkEnabled(enabled bool) {
	// Restore DHT before waking overdue address and overlay announcements.
	if n.dhtGateway != nil {
		n.dhtGateway.SetNetworkEnabled(enabled)
	}
	for network := n; network != nil; network = network.privateNetwork {
		network.gateway.SetNetworkEnabled(enabled)
	}
}
