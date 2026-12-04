package p2p

// PlumtreePolicy is an immutable snapshot of the validator keys authorized to
// originate public overlay Plumtree broadcasts.
type PlumtreePolicy struct {
	authorizedKeys map[PeerID]uint32
}

type plumtreePolicySource interface {
	current() *PlumtreePolicy
}

type nodePlumtreePolicySource struct {
	node *Node
}

var _ plumtreePolicySource = nodePlumtreePolicySource{}

func (s nodePlumtreePolicySource) current() *PlumtreePolicy {
	return s.node.plumtreePolicy.Load()
}

func NewPlumtreePolicy(authorizedKeys []PeerID) PlumtreePolicy {
	keys := make(map[PeerID]uint32, len(authorizedKeys))
	for _, id := range authorizedKeys {
		keys[id] = uint32(plumtreeMaxPayloadSize)
	}
	return PlumtreePolicy{
		authorizedKeys: keys,
	}
}

func (n *Node) SetPlumtreePolicy(policy PlumtreePolicy) {
	n.plumtreePolicy.Store(&policy)

	if len(policy.authorizedKeys) > 0 {
		n.plumtreePolicyLogOnce.Do(func() {
			n.log.Info().
				Int("authorized_keys", len(policy.authorizedKeys)).
				Msg("loaded Plumtree broadcast policy")
		})
	}
}

func (p PlumtreePolicy) authorizes(id PeerID, size uint32) bool {
	maxSize, ok := p.authorizedKeys[id]
	return ok && size <= maxSize
}
