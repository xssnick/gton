package peerroute

import (
	"context"
	"errors"
	"testing"
	"time"
)

var errTestHandshake = errors.New("wire handshake failed")

func TestRetryDeadlineOnlyExtends(t *testing.T) {
	policy := testRetryPolicy()
	route := NewRoute("", policy)
	now := time.Unix(1_000_000, 0)

	route.DeferQUICDial(now)
	want := now.Add(policy.delay(1)).UnixNano()
	route.DeferQUICDial(now.Add(-time.Second))

	if got := route.retryState.Load(); got != want {
		t.Fatalf("retry deadline = %d, want %d", got, want)
	}
}

func TestRetryBacksOffAndResets(t *testing.T) {
	policy := testRetryPolicy()
	route := NewRoute("", policy)
	now := time.Unix(1_000_000, 0)

	for failure, wantDelay := range []time.Duration{
		policy.MinDelay,
		2 * policy.MinDelay,
		policy.MaxDelay,
		policy.MaxDelay,
		policy.MaxDelay,
	} {
		if !route.BeginQUICDial(now) {
			t.Fatalf("failure %d: route rejected dial", failure+1)
		}
		route.FailQUICDial(now, errTestHandshake)
		want := now.Add(wantDelay).UnixNano()
		if got := route.retryState.Load(); got != want {
			t.Fatalf("failure %d: retry deadline = %d, want %d", failure+1, got, want)
		}
		now = time.Unix(0, want)
	}

	if !route.BeginQUICDial(now) {
		t.Fatal("route rejected successful retry")
	}
	route.SucceedQUICDial(true)
	if route.dialFailures != 0 {
		t.Fatalf("failures after successful dial = %d, want 0", route.dialFailures)
	}

	if !route.BeginQUICDial(now) {
		t.Fatal("route rejected dial after success")
	}
	route.FailQUICDial(now, errTestHandshake)
	want := now.Add(policy.MinDelay).UnixNano()
	if got := route.retryState.Load(); got != want {
		t.Fatalf("retry deadline after reset = %d, want %d", got, want)
	}
}

func TestExistingQUICPathClearsCooldown(t *testing.T) {
	route := NewRoute("127.0.0.1:30303", testRetryPolicy())
	route.retryState.Store(time.Now().Add(time.Minute).UnixNano())
	route.retryMu.Lock()
	route.dialFailures = 3
	route.retryMu.Unlock()
	route.MarkQUICAddressStale()

	route.SucceedQUICDial(false)

	if got := route.retryState.Load(); got != 0 {
		t.Fatalf("retry state after existing path success = %d, want 0", got)
	}
	route.retryMu.Lock()
	failures := route.dialFailures
	route.retryMu.Unlock()
	if failures != 0 {
		t.Fatalf("failures after existing path success = %d, want 0", failures)
	}
	if route.QUICAddressStale() {
		t.Fatal("existing successful path left QUIC route stale")
	}
}

func TestSerializesQUICDialAttempts(t *testing.T) {
	route := NewRoute("", testRetryPolicy())
	now := time.Unix(1_000_000, 0)

	if !route.BeginQUICDial(now) {
		t.Fatal("idle route rejected the first quic dial")
	}
	if route.BeginQUICDial(now) {
		t.Fatal("route admitted a second concurrent quic dial")
	}
	if !route.QUICReady(now) {
		t.Fatal("in-flight dial hid a peer from fanout")
	}

	route.FinishQUICDial(nil)
	if !route.BeginQUICDial(now) {
		t.Fatal("successful quic dial did not release the route")
	}
	route.FailQUICDial(now, errTestHandshake)
	route.FinishQUICDial(nil)
	if route.QUICReady(now) {
		t.Fatal("successful cleanup erased a concurrent failure deadline")
	}
}

func TestWaitQUICDialHonorsContext(t *testing.T) {
	route := NewRoute("", testRetryPolicy())
	if !route.BeginQUICDial(time.Now()) {
		t.Fatal("idle route rejected dial ownership")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := route.WaitQUICDial(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wait error = %v, want context deadline", err)
	}
	if !route.QUICDialInFlight() {
		t.Fatal("waiter deadline released the owner's dial claim")
	}

	route.FinishQUICDial(nil)
}

func TestWaitQUICDialWakesOnCompletion(t *testing.T) {
	route := NewRoute("", testRetryPolicy())
	if !route.BeginQUICDial(time.Now()) {
		t.Fatal("idle route rejected dial ownership")
	}

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- route.WaitQUICDial(context.Background())
	}()
	route.FinishQUICDial(nil)

	select {
	case err := <-waitDone:
		if err != nil {
			t.Fatalf("wait for completed dial: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("dial completion did not wake waiter")
	}
	if route.QUICDialInFlight() {
		t.Fatal("completed dial remains in flight")
	}
}

func TestNonOwnerFailureDoesNotOverrideDial(t *testing.T) {
	route := NewRoute("", testRetryPolicy())
	now := time.Unix(1_000_000, 0)

	if !route.BeginQUICDial(now) {
		t.Fatal("route rejected replacement quic dial")
	}
	route.DeferQUICDial(now)
	route.FinishQUICDial(nil)

	if !route.QUICReady(now) {
		t.Fatal("non-owner failure suppressed a successful quic dial")
	}
}

func TestRouteQUICDialFailing(t *testing.T) {
	policy := testRetryPolicy()
	route := NewRoute("", policy)
	now := time.Unix(1_000_000, 0)

	if route.QUICDialFailing() {
		t.Fatal("new route reports a failing dial")
	}

	if !route.BeginQUICDial(now) {
		t.Fatal("route rejected the first dial")
	}
	if route.QUICDialFailing() {
		t.Fatal("dial in flight on a fresh route reports failing")
	}
	route.FailQUICDial(now, errTestHandshake)
	if !route.QUICDialFailing() {
		t.Fatal("failed dial is not reported as failing")
	}

	// The retry gate expired and a new dial is in flight: the route keeps
	// reporting the last finished outcome until that dial finishes.
	now = now.Add(policy.MaxDelay)
	if !route.BeginQUICDial(now) {
		t.Fatal("route rejected a dial after the retry gate expired")
	}
	if !route.QUICDialFailing() {
		t.Fatal("dial in flight cleared the failing state before it finished")
	}
	route.SucceedQUICDial(true)
	if route.QUICDialFailing() {
		t.Fatal("successful claimed dial left the route failing")
	}

	if !route.BeginQUICDial(now) {
		t.Fatal("route rejected a dial after success")
	}
	route.FailQUICDial(now, errTestHandshake)
	if !route.QUICDialFailing() {
		t.Fatal("second failure is not reported as failing")
	}

	// An abandoned dial (its owner gave up waiting for a dial slot or was
	// cancelled) reopens the gate but says nothing about the peer: the route
	// keeps failing, and the next failure keeps backing off from the history.
	now = now.Add(policy.MaxDelay)
	if !route.BeginQUICDial(now) {
		t.Fatal("route rejected a dial after the second retry gate expired")
	}
	route.FinishQUICDial(nil)
	if !route.QUICDialFailing() {
		t.Fatal("abandoned dial cleared the failing state")
	}
	if !route.QUICDialPermitted(now) {
		t.Fatal("abandoned dial did not reopen the retry gate")
	}
	if !route.BeginQUICDial(now) {
		t.Fatal("route rejected a dial after an abandoned one")
	}
	route.FailQUICDial(now, errTestHandshake)
	if got, want := route.retryState.Load(), now.Add(policy.delay(2)).UnixNano(); got != want {
		t.Fatalf("retry deadline after abandoned dial = %d, want the second backoff step %d", got, want)
	}

	// An abandoned dial on a route that never failed leaves it healthy.
	fresh := NewRoute("", policy)
	if !fresh.BeginQUICDial(now) {
		t.Fatal("fresh route rejected a dial")
	}
	fresh.FinishQUICDial(nil)
	if fresh.QUICDialFailing() {
		t.Fatal("abandoned dial marked a fresh route failing")
	}
}

func TestInboundQUICHandshakeResetsEachCooldownAndRetainsEndpointState(t *testing.T) {
	policy := RetryPolicy{MinDelay: time.Second, MaxDelay: time.Minute}
	route := NewRoute("127.0.0.1:30303", policy)
	now := time.Unix(1_000_000, 0)
	for _, seconds := range []int{1, 2, 4, 8, 16, 32, 60, 60} {
		failRouteDial(t, route, now)
		next := now.Add(time.Duration(seconds) * time.Second)
		if route.QUICDialPermitted(next.Add(-1)) || !route.QUICDialPermitted(next) {
			t.Fatalf("unexpected backoff at step %d", seconds)
		}
		now = next
	}
	route.MarkQUICAddressStale()
	if !errors.Is(route.LastHandshakeError(), errTestHandshake) {
		t.Fatal("cooldown lost the original handshake error")
	}
	if !route.InboundQUICHandshake() || route.LastHandshakeError() != nil || !route.QUICAddressStale() || route.QUICDialFailing() {
		t.Fatal("inbound handshake failed to recover once while retaining stale address")
	}
	failRouteDial(t, route, now)
	if !route.QUICDialPermitted(now.Add(time.Second)) {
		t.Fatal("handshake did not reset history to one second")
	}
	if route.InboundQUICHandshake() || !route.QUICDialPermitted(now) || route.QUICDialFailing() {
		t.Fatal("repeated handshake must reset the gate without another proactive probe")
	}
}

func TestInboundQUICHandshakeDuringDialAllowsOneImmediateRecovery(t *testing.T) {
	policy := testRetryPolicy()
	route := NewRoute("", policy)
	now := time.Unix(1_000_000, 0)
	failRouteDial(t, route, now)
	now = now.Add(policy.MinDelay)
	if !route.BeginQUICDial(now) {
		t.Fatal("dial claim was refused")
	}
	if route.InboundQUICHandshake() || !route.QUICDialInFlight() || route.QUICDialFailing() {
		t.Fatal("the handshake must clear history and preserve ownership")
	}
	route.FailQUICDial(now, errTestHandshake)
	if !route.BeginQUICDial(now) {
		t.Fatal("fresh proof did not permit the immediate retry")
	}
	route.InboundQUICHandshake()
	route.FailQUICDial(now, errTestHandshake)
	if route.QUICDialPermitted(now) || !route.QUICDialPermitted(now.Add(policy.MinDelay)) {
		t.Fatal("an immediate retry cannot invalidate another in-flight attempt")
	}
}

func TestQUICDialBackoffForgetsLongIdleFailures(t *testing.T) {
	policy := testRetryPolicy()
	route := NewRoute("", policy)
	now := time.Unix(1_000_000, 0)
	failRouteDial(t, route, now)
	now = now.Add(policy.MinDelay)
	failRouteDial(t, route, now)
	now = now.Add(2*policy.MinDelay + policy.MaxDelay)
	failRouteDial(t, route, now)
	if !route.QUICDialPermitted(now.Add(policy.MinDelay)) {
		t.Fatal("a long-idle peer retained its previous backoff")
	}
}

// failRouteDial claims a dial at now and records its failure.
func failRouteDial(t *testing.T, route *Route, now time.Time) {
	t.Helper()

	if !route.BeginQUICDial(now) {
		t.Fatal("route rejected the dial that is about to fail")
	}
	route.FailQUICDial(now, errTestHandshake)
}
