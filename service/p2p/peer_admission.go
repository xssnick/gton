package p2p

import (
	"net/netip"
	"time"
)

const maxPublicPeersPerIPv4 = 10

func peerIPv4(endpoint string) netip.Addr {
	addr, err := netip.ParseAddrPort(endpoint)
	if err != nil {
		return netip.Addr{}
	}
	ip := addr.Addr().Unmap()
	if !ip.Is4() {
		return netip.Addr{}
	}
	return ip
}

// A known route can save an unnecessary dial. It cannot reserve a slot:
// the advertised address may differ from the endpoint that answers.
func (s *overlaySubscription) publicIPFullLocked(id PeerID, endpoint string) bool {
	if len(s.admittedPerIPv4) == 0 || endpoint == "" {
		return false
	}
	ip := peerIPv4(endpoint)
	if s.admittedPerIPv4[ip] < maxPublicPeersPerIPv4 {
		return false
	}
	entry := s.directory[id]
	return entry == nil || entry.admissionIPv4 != ip
}

// admitPublicPeer runs after a successful capabilities probe, before
// publishing the version that lets traffic promote a pending peer. A probe
// from a previous attachment, or a directory-only probe (attached == nil)
// overtaken by an attachment, cannot change the current peer's admission.
func (s *overlaySubscription) admitPublicPeer(id PeerID, attached *overlayPeer) bool {
	if !s.spec.isPublicShard() {
		return true
	}
	var ip netip.Addr
	if s.spec.UseQUIC {
		path, err := s.node.quicGateway.OutboundPeerDefaultID(id[:])
		if err != nil {
			return false
		}
		ip = peerIPv4(path.RemoteAddr())
		if !ip.IsValid() {
			return false
		}
	}

	s.mx.Lock()
	defer s.mx.Unlock()
	if s.removed || s.peers[id] != attached {
		return false
	}
	entry := s.directory[id]
	if entry == nil {
		// Only QUIC admission requires a directory row to own the slot.
		return !s.spec.UseQUIC
	}
	if attached == nil && !announcedNodeIsFresh(entry.announced, time.Now()) {
		s.releaseAdmissionLocked(entry)
		return false
	}

	// Both tiers advertise compatible peers. Charge each identity once,
	// including a directory peer becoming live on the same address.
	if ip != entry.admissionIPv4 {
		s.releaseAdmissionLocked(entry)
		if s.admittedPerIPv4[ip] >= maxPublicPeersPerIPv4 {
			return false
		}
		if s.admittedPerIPv4 == nil {
			s.admittedPerIPv4 = make(map[netip.Addr]uint8)
		}
		s.admittedPerIPv4[ip]++
		entry.admissionIPv4 = ip
	}
	entry.quicCompatible = true
	return true
}

func (s *overlaySubscription) releaseAdmissionLocked(entry *directoryEntry) {
	entry.quicCompatible = false
	ip := entry.admissionIPv4
	if !ip.IsValid() {
		return
	}
	if s.admittedPerIPv4[ip] == 1 {
		delete(s.admittedPerIPv4, ip)
	} else {
		s.admittedPerIPv4[ip]--
	}
	entry.admissionIPv4 = netip.Addr{}
}
