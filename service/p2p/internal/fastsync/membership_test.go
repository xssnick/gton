package fastsync

import (
	"errors"
	"testing"
)

type testRoster struct{ roots, permanent []ID }
type testMembership struct{ *Membership }

func newTestMembership(roster testRoster, flags uint32) *testMembership {
	return &testMembership{NewMembership(roster.permanent, nil, flags)}
}

func TestMembershipUsesRosterAndRegistry(t *testing.T) {
	validator, client, stranger := ID{1}, ID{2}, ID{3}
	m := NewMembership([]ID{validator}, []ID{client}, 1)
	if !m.Contains(validator) || !m.IsPermanent(validator) || !m.Contains(client) || m.IsPermanent(client) || m.Contains(stranger) {
		t.Fatal("initial roles")
	}
	if err := m.setFlags(stranger, 12); !errors.Is(err, ErrNotFound) {
		t.Fatalf("stranger set flags: %v", err)
	}
	if err := m.setFlags(client, 32); err != nil {
		t.Fatal(err)
	}
	m.replace([]ID{client}, []ID{validator}, 1)
	flags, err := m.PeerFlags(client)
	if err != nil || flags != 32 || !m.IsPermanent(client) || m.IsPermanent(validator) {
		t.Errorf("role transition flags=%d err=%v", flags, err)
	}
	m.replace(nil, nil, 1)
	if m.Contains(client) || m.Contains(validator) {
		t.Fatal("revoked peers retained access")
	}
}

func BenchmarkFastSyncMembershipContains(b *testing.B) {
	validator, client := ID{1}, ID{2}
	m := NewMembership([]ID{validator}, []ID{client}, 1)
	b.ReportAllocs()
	for b.Loop() {
		if !m.Contains(client) {
			b.Fatal("missing registered member")
		}
	}
}
