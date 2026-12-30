package p2p

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xssnick/tonutils-go/adnl"
	adnladdr "github.com/xssnick/tonutils-go/adnl/address"
	"github.com/xssnick/tonutils-go/adnl/dht"
)

type countingPeerAddressDHT struct {
	dhtBackend

	list  *adnladdr.List
	pub   ed25519.PublicKey
	err   error
	calls atomic.Int32
}

func (d *countingPeerAddressDHT) FindAddresses(
	context.Context,
	[]byte,
) (*adnladdr.List, ed25519.PublicKey, error) {
	d.calls.Add(1)
	return d.list, d.pub, d.err
}

func TestPeerAddressResolverCachesRecentResult(t *testing.T) {
	id := testPeerID("cached-peer-address")
	pub := ed25519.PublicKey(make([]byte, ed25519.PublicKeySize))
	list := &adnladdr.List{
		Addresses: []adnladdr.Address{
			adnladdr.UDP{
				IP:   net.IPv4(127, 0, 0, 1),
				Port: 30303,
			},
		},
		ExpireAt: int32(time.Now().Add(time.Hour).Unix()),
	}
	backend := &countingPeerAddressDHT{
		list: list,
		pub:  pub,
	}
	node := &Node{dht: backend}

	for range 2 {
		gotList, gotPub, err := node.resolvePeerAddresses(context.Background(), id)
		if err != nil {
			t.Fatalf("resolve peer addresses: %v", err)
		}
		if gotList != list {
			t.Fatal("cached lookup returned a different immutable address list")
		}
		if !bytes.Equal(gotPub, pub) {
			t.Fatal("cached lookup returned a different public key")
		}
	}
	if got := backend.calls.Load(); got != 1 {
		t.Fatalf("DHT address lookups = %d, want 1", got)
	}
}

func TestPeerAddressResolverCollapsesConcurrentLookup(t *testing.T) {
	id := testPeerID("in-flight-peer-address")
	pub := ed25519.PublicKey(make([]byte, ed25519.PublicKeySize))
	backend := &blockingOutboundRouteDHT{
		addresses: &adnladdr.List{
			ExpireAt: int32(time.Now().Add(time.Hour).Unix()),
		},
		pub:     pub,
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	node := &Node{dht: backend}
	results := make(chan error, 2)

	go func() {
		_, _, err := node.resolvePeerAddresses(context.Background(), id)
		results <- err
	}()
	select {
	case <-backend.started:
	case <-time.After(time.Second):
		t.Fatal("first DHT address lookup did not start")
	}

	go func() {
		_, _, err := node.resolvePeerAddresses(context.Background(), id)
		results <- err
	}()
	time.Sleep(10 * time.Millisecond)
	if got := backend.calls.Load(); got != 1 {
		t.Fatalf("concurrent DHT address lookups = %d, want 1", got)
	}

	close(backend.release)
	for range 2 {
		if err := <-results; err != nil {
			t.Fatalf("resolve shared peer address: %v", err)
		}
	}
}

func TestPeerAddressResolverRechecksIsolationAfterLookup(t *testing.T) {
	id := testPeerID("isolation-during-lookup")
	for _, mode := range []string{"isolated", "registered"} {
		t.Run(mode, func(t *testing.T) {
			backend := &blockingOutboundRouteDHT{
				addresses: &adnladdr.List{},
				started:   make(chan struct{}),
				release:   make(chan struct{}),
			}
			parent := &Node{}
			node := &Node{primaryNetwork: parent, dht: backend}
			registered := &adnladdr.List{Version: 2}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			go func() {
				select {
				case <-ctx.Done():
					return
				case <-backend.started:
				}
				if mode == "registered" {
					parent.protectedRegistry.Store(&ProtectedOverlayRegistry{Addresses: map[PeerID]RegistryNode{
						id: {Addresses: registered},
					}})
				}
				parent.publicPaused.Store(true)
				close(backend.release)
			}()

			got, _, err := node.resolvePeerAddresses(ctx, id)
			if mode == "registered" {
				if err != nil || got != registered {
					t.Fatalf("in-flight lookup ignored the registry: %v, %v", got, err)
				}
			} else if got != nil || !errors.Is(err, adnl.ErrNetworkDisabled) {
				t.Fatalf("accepted a public lookup after isolation: %v, %v", got, err)
			}
		})
	}
}

func TestPeerAddressResolverUsesRegistryRecordAsSeed(t *testing.T) {
	id := testPeerID("registry-seed")
	usable := []adnladdr.Address{adnladdr.UDP{IP: net.IPv4(192, 0, 2, 1), Port: 30303}}
	tests := []struct {
		name       string
		registered adnladdr.List
		dhtVersion int32
		paused     bool
		wantDHT    bool
		wantCalls  int32
	}{
		{name: "usable record", registered: adnladdr.List{Version: 5, Addresses: usable}, dhtVersion: 6},
		{name: "newer DHT list", registered: adnladdr.List{Version: 5}, dhtVersion: 6, wantDHT: true, wantCalls: 1},
		{name: "unspecified UDP address", registered: adnladdr.List{Version: 5, Addresses: []adnladdr.Address{
			adnladdr.UDP{IP: net.IPv4zero, Port: 30303},
		}}, dhtVersion: 6, wantDHT: true, wantCalls: 1},
		{name: "QUIC port zero", registered: adnladdr.List{Version: 5, Addresses: []adnladdr.Address{
			adnladdr.QUIC{IP: net.IPv4(192, 0, 2, 9)},
		}}, dhtVersion: 6, wantDHT: true, wantCalls: 1},
		{name: "older DHT list", registered: adnladdr.List{Version: 5}, dhtVersion: 5, wantCalls: 1},
		{name: "isolated", registered: adnladdr.List{Version: 5}, dhtVersion: 6, paused: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			backend := &countingPeerAddressDHT{list: &adnladdr.List{
				Version: tt.dhtVersion, Addresses: usable, ExpireAt: int32(time.Now().Add(time.Hour).Unix()),
			}}
			node := &Node{dht: backend}
			node.publicPaused.Store(tt.paused)
			node.protectedRegistry.Store(&ProtectedOverlayRegistry{Addresses: map[PeerID]RegistryNode{
				id: {Addresses: &tt.registered},
			}})

			got, _, err := node.resolvePeerAddresses(t.Context(), id)
			want := &tt.registered
			if tt.wantDHT {
				want = backend.list
			}
			if err != nil || got != want {
				t.Fatalf("addresses = %+v, %v, want %+v", got, err, want)
			}
			if calls := backend.calls.Load(); calls != tt.wantCalls {
				t.Fatalf("DHT lookups = %d, want %d", calls, tt.wantCalls)
			}
		})
	}
}

func TestPeerAddressResolverCachesRecentFailure(t *testing.T) {
	id := testPeerID("cached-peer-address-failure")
	lookupErr := errors.New("peer address is not published")
	backend := &countingPeerAddressDHT{err: lookupErr}
	node := &Node{dht: backend}

	for range 2 {
		_, _, err := node.resolvePeerAddresses(context.Background(), id)
		if !errors.Is(err, lookupErr) {
			t.Fatalf("resolve peer address error = %v, want %v", err, lookupErr)
		}
	}
	if got := backend.calls.Load(); got != 1 {
		t.Fatalf("failed DHT address lookups = %d, want 1", got)
	}
}

func TestPeerAddressResolverDoesNotCacheMissingDHTValue(t *testing.T) {
	id := testPeerID("missing-peer-address")
	backend := &countingPeerAddressDHT{err: dht.ErrDHTValueIsNotFound}
	node := &Node{dht: backend}

	for range 2 {
		_, _, err := node.resolvePeerAddresses(context.Background(), id)
		if !errors.Is(err, dht.ErrDHTValueIsNotFound) {
			t.Fatalf("resolve missing peer address error = %v", err)
		}
	}
	if got := backend.calls.Load(); got != 2 {
		t.Fatalf("missing DHT address lookups = %d, want 2", got)
	}
}

func TestPeerAddressResolverRefreshesExpiredEntry(t *testing.T) {
	id := testPeerID("expired-peer-address")
	backend := &countingPeerAddressDHT{
		list: &adnladdr.List{
			ExpireAt: int32(time.Now().Add(time.Hour).Unix()),
		},
	}
	node := &Node{dht: backend}

	if _, _, err := node.resolvePeerAddresses(context.Background(), id); err != nil {
		t.Fatalf("resolve initial peer address: %v", err)
	}
	node.peerAddresses.mx.Lock()
	entry := node.peerAddresses.cache[id]
	entry.expiresAt = time.Now().Add(-time.Second)
	node.peerAddresses.cache[id] = entry
	node.peerAddresses.mx.Unlock()

	if _, _, err := node.resolvePeerAddresses(context.Background(), id); err != nil {
		t.Fatalf("refresh expired peer address: %v", err)
	}
	if got := backend.calls.Load(); got != 2 {
		t.Fatalf("DHT address lookups after expiry = %d, want 2", got)
	}
}

func TestPeerAddressResolverDoesNotCacheCanceledLookup(t *testing.T) {
	id := testPeerID("canceled-peer-address")
	backend := &countingPeerAddressDHT{err: context.Canceled}
	node := &Node{dht: backend}

	for range 2 {
		_, _, err := node.resolvePeerAddresses(context.Background(), id)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("resolve canceled peer address error = %v", err)
		}
	}
	if got := backend.calls.Load(); got != 2 {
		t.Fatalf("canceled DHT address lookups = %d, want 2", got)
	}
}
