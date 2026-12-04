package peerroute

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// RetryPolicy controls the delay between failed QUIC dial attempts.
type RetryPolicy struct {
	MinDelay time.Duration
	MaxDelay time.Duration
}

func (p RetryPolicy) delay(failures uint32) time.Duration {
	delay := p.MinDelay
	for failure := uint32(1); failure < failures && delay < p.MaxDelay; failure++ {
		delay *= 2
	}
	if delay > p.MaxDelay {
		return p.MaxDelay
	}

	return delay
}

// Route owns the learned QUIC endpoint and all per-peer dial coordination.
// A Route must not be copied after first use.
type Route struct {
	quicAddress      atomic.Pointer[string]
	quicAddressStale atomic.Bool
	retryState       atomic.Int64
	retryMu          sync.Mutex
	dialFailures     uint32
	// One unsolicited recovery probe per outbound failure streak. Every verified
	// inbound handshake still clears the protocol backoff for demand-driven sends.
	recoveryUsed        bool
	handshakeDuringDial bool
	attempt             *dialAttempt
	lastError           error
	backgroundDial      atomic.Bool
	lastUsedUnixNano    atomic.Int64
	retryPolicy         RetryPolicy
}

type dialAttempt struct {
	done chan struct{}
	err  error
}

func NewRoute(quicAddress string, retryPolicy RetryPolicy) *Route {
	route := &Route{retryPolicy: retryPolicy}
	route.SetQUICAddress(quicAddress)

	return route
}

func (r *Route) SetQUICAddress(address string) {
	if address == "" {
		return
	}

	if r.quicAddress.CompareAndSwap(nil, &address) {
		r.quicAddressStale.Store(false)
	}
}

func (r *Route) RefreshQUICAddress(address string) {
	r.quicAddress.Store(&address)
	r.quicAddressStale.Store(false)
}

func (r *Route) QUICAddress() string {
	address := r.quicAddress.Load()
	if address == nil {
		return ""
	}

	return *address
}

func (r *Route) MarkQUICAddressStale() {
	r.quicAddressStale.Store(true)
}

func (r *Route) QUICAddressStale() bool {
	return r.quicAddressStale.Load()
}

// QUICReady reports whether the retry gate permits a dial attempt. Callers
// must check it explicitly before dialing because an existing live path may
// bypass the address resolver that claims the retry gate.
func (r *Route) QUICReady(now time.Time) bool {
	retryState := r.retryState.Load()

	return retryState <= 0 || now.UnixNano() >= retryState
}

// QUICDialPermitted checks the retry gate without claiming it. It prevents a
// background dial goroutine from being spawned while a dial is already in
// flight or the route is inside its retry window.
func (r *Route) QUICDialPermitted(now time.Time) bool {
	retryState := r.retryState.Load()

	return retryState >= 0 && retryState <= now.UnixNano()
}

func (r *Route) BeginQUICDial(now time.Time) bool {
	r.retryMu.Lock()
	defer r.retryMu.Unlock()

	nowUnixNano := now.UnixNano()
	retryState := r.retryState.Load()
	if retryState < 0 || retryState > nowUnixNano {
		return false
	}
	if retryState > 0 && now.Sub(time.Unix(0, retryState)) >= r.retryPolicy.MaxDelay {
		r.dialFailures = 0
		r.lastError = nil
		r.recoveryUsed = false
	}
	if !r.retryState.CompareAndSwap(retryState, -1) {
		return false
	}
	r.attempt = &dialAttempt{done: make(chan struct{})}

	return true
}

// QUICDialFailing reports an outbound handshake failure since the last
// successful handshake in either direction.
func (r *Route) QUICDialFailing() bool {
	r.retryMu.Lock()
	defer r.retryMu.Unlock()
	return r.dialFailures != 0
}

func (r *Route) QUICDialInFlight() bool {
	return r.retryState.Load() < 0
}

// InboundQUICHandshake clears this peer's dial backoff. It preserves the
// signed endpoint's stale flag and ownership of an outgoing dial in progress.
// The return value authorizes one proactive recovery dial before the next
// outbound success; later inbound handshakes still permit demand-driven dials.
func (r *Route) InboundQUICHandshake() bool {
	r.retryMu.Lock()
	defer r.retryMu.Unlock()

	wasFailing := r.dialFailures != 0
	r.dialFailures = 0
	r.lastError = nil
	if r.retryState.Load() < 0 {
		if !r.recoveryUsed {
			r.handshakeDuringDial = true
			r.recoveryUsed = true
		}
		return false
	}

	r.retryState.Store(0)
	if !wasFailing || r.recoveryUsed {
		return false
	}
	r.recoveryUsed = true
	return true
}

// LastHandshakeError preserves the original transport cause across a retry window.
func (r *Route) LastHandshakeError() error {
	r.retryMu.Lock()
	defer r.retryMu.Unlock()
	return r.lastError
}

// WaitQUICDial waits for the current route owner, if any. Completion is
// signalled independently of the transport library's non-context dial mutex,
// so a latency-bounded caller can stop waiting on its own deadline.
func (r *Route) WaitQUICDial(ctx context.Context) error {
	r.retryMu.Lock()
	if r.retryState.Load() >= 0 {
		r.retryMu.Unlock()
		return nil
	}
	attempt := r.attempt
	r.retryMu.Unlock()

	select {
	case <-attempt.done:
		return attempt.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// FinishQUICDial releases a claimed dial that ended without a reachability
// verdict - its owner gave up waiting for a dial slot or was cancelled. The
// gate reopens and the failure history stays: an abandoned attempt says
// nothing about the peer, so it must neither shorten the next backoff nor
// clear QUICDialFailing for a peer that is still unreachable.
func (r *Route) FinishQUICDial(err error) {
	r.retryMu.Lock()
	if r.retryState.CompareAndSwap(-1, 0) {
		r.finishQUICDialLocked(err)
	}
	r.retryMu.Unlock()
}

func (r *Route) SucceedQUICDial(claimed bool) {
	r.retryMu.Lock()
	defer r.retryMu.Unlock()

	if claimed {
		if !r.retryState.CompareAndSwap(-1, 0) {
			return
		}
		r.finishQUICDialLocked(nil)
	} else {
		for {
			retryState := r.retryState.Load()
			if retryState < 0 {
				return
			}
			if r.retryState.CompareAndSwap(retryState, 0) {
				break
			}
		}
	}

	r.dialFailures = 0
	r.lastError = nil
	r.recoveryUsed = false
	r.quicAddressStale.Store(false)
}

func (r *Route) FailQUICDial(now time.Time, err error) {
	r.retryMu.Lock()
	defer r.retryMu.Unlock()

	if r.handshakeDuringDial && r.retryState.Load() < 0 {
		// Fresh evidence arrived while this probe targeted the previously
		// learned address. Release one immediate retry to use a refreshed route.
		r.retryState.Store(0)
		r.finishQUICDialLocked(nil)
		return
	}

	failures := r.dialFailures + 1
	retryAt := now.Add(r.retryPolicy.delay(failures)).UnixNano()
	for current := r.retryState.Load(); current < retryAt; {
		if r.retryState.CompareAndSwap(current, retryAt) {
			r.dialFailures = failures
			r.lastError = err
			if current < 0 {
				r.finishQUICDialLocked(err)
			}
			return
		}
		current = r.retryState.Load()
	}
}

func (r *Route) finishQUICDialLocked(err error) {
	r.handshakeDuringDial = false
	r.attempt.err = err
	close(r.attempt.done)
	r.attempt = nil
}

func (r *Route) DeferQUICDial(now time.Time) {
	r.retryMu.Lock()
	defer r.retryMu.Unlock()

	nowUnixNano := now.UnixNano()
	for {
		current := r.retryState.Load()
		if current < 0 || current > nowUnixNano {
			return
		}

		failures := r.dialFailures + 1
		retryAt := now.Add(r.retryPolicy.delay(failures)).UnixNano()
		if r.retryState.CompareAndSwap(current, retryAt) {
			r.dialFailures = failures
			return
		}
	}
}

// ClaimBackgroundQUICDial bounds background dials to one goroutine per route.
func (r *Route) ClaimBackgroundQUICDial() bool {
	return r.backgroundDial.CompareAndSwap(false, true)
}

func (r *Route) ReleaseBackgroundQUICDial() {
	r.backgroundDial.Store(false)
}

func (r *Route) touch(now time.Time) {
	r.lastUsedUnixNano.Store(now.UnixNano())
}

func (r *Route) lastUsed() int64 {
	return r.lastUsedUnixNano.Load()
}
