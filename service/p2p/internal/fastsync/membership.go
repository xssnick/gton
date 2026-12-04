package fastsync

import "sync"

// Membership combines the validator roster with the masterchain registry. Only
// validators are permanent peers and qualify for reserved transport resources.
type Membership struct {
	mu      sync.RWMutex
	members map[ID]member
}

type member struct {
	flags       uint32
	signedFlags bool
	permanent   bool
}

func NewMembership[SourceID ID32](validators []SourceID, registered []ID, permanentFlags uint32) *Membership {
	members := make(map[ID]member, len(registered)+len(validators))
	for _, id := range registered {
		members[id] = member{}
	}
	for _, id := range validators {
		members[ID(id)] = member{flags: permanentFlags, permanent: true}
	}
	return &Membership{members: members}
}

func (m *Membership) replace(validators, registered []ID, permanentFlags uint32) {
	m.mu.Lock()
	defer m.mu.Unlock()

	next := make(map[ID]member, len(validators)+len(registered))
	for _, id := range registered {
		old := m.members[id]
		if !old.signedFlags {
			old.flags = 0
		}
		old.permanent = false
		next[id] = old
	}
	for _, id := range validators {
		old := m.members[id]
		if !old.signedFlags {
			old.flags = permanentFlags
		}
		old.permanent = true
		next[id] = old
	}
	m.members = next
}

func (m *Membership) setFlags(node ID, flags uint32) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	member, ok := m.members[node]
	if !ok {
		return ErrNotFound
	}

	member.flags = flags
	member.signedFlags = true
	m.members[node] = member
	return nil
}

func (m *Membership) PeerFlags(node ID) (uint32, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	member, ok := m.members[node]
	if !ok {
		return 0, ErrNotFound
	}
	return member.flags, nil
}

func (m *Membership) Contains(node ID) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, ok := m.members[node]
	return ok
}

func (m *Membership) IsPermanent(node ID) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.members[node].permanent
}
