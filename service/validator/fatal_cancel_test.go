package validator

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
)

type fatalDuringStartupNetwork struct {
	*runtimeTestNetwork
	beforeCancel func()
}

func (n *fatalDuringStartupNetwork) Start(ctx context.Context, receiver SessionReceiver) error {
	if err := n.runtimeTestNetwork.Start(ctx, receiver); err != nil {
		return err
	}

	n.beforeCancel()
	return ctx.Err()
}

// Queue a fatal error before cancellation without depending on which
// goroutine the scheduler picks first.
func TestSessionRuntimeQueuedFatalBeforeCancellation(t *testing.T) {
	for _, name := range []string{"clean", "fatal", "backend_canceled"} {
		t.Run(name, func(t *testing.T) {
			network := newRuntimeTestNetwork()
			r, _ := prepareRuntimeTest(t, 0x33, newRuntimeTestStorage(), network, newRuntimeTestBackend())
			defer r.Close()

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			var want error
			switch name {
			case "fatal":
				want = errors.New("queued session failure")
			case "backend_canceled":
				want = context.Canceled
			}

			r.network = &fatalDuringStartupNetwork{network, func() {
				if want != nil {
					r.OnFatal(want)
				}
				cancel()
			}}

			startup := make(chan error, 1)
			if err := r.runWithStartup(ctx, runtimeTestStart(), startup); !errors.Is(err, want) {
				t.Fatalf("run error = %v, want %v", err, want)
			}

			if want == nil {
				if err := <-startup; !errors.Is(err, context.Canceled) {
					t.Fatalf("canceled startup = %v", err)
				}
				return
			}

			if err := <-startup; !errors.Is(err, want) {
				t.Fatalf("startup = %v", err)
			}
			if err := r.Update(t.Context(), runtimeTestState()); !errors.Is(err, want) {
				t.Fatalf("terminal error = %v", err)
			}
		})
	}
}

// The last select of a running session can see the fatal error, the
// cancellation and both component exits at once, and it picks one at random.
// Hold the run on its readiness report until all of them are queued.
func TestSessionRuntimeQueuedFatalAfterStartup(t *testing.T) {
	want := errors.New("running session failure")
	for range 32 {
		synctest.Test(t, func(t *testing.T) {
			r, _ := prepareRuntimeTest(t, 0x33, newRuntimeTestStorage(), newRuntimeTestNetwork(), newRuntimeTestBackend())
			defer r.Close()

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			startup := make(chan error)
			done := make(chan error, 1)
			go func() { done <- r.runWithStartup(ctx, runtimeTestStart(), startup) }()
			synctest.Wait()

			r.OnFatal(want)
			cancel()
			synctest.Wait()

			if err := <-startup; err != nil {
				t.Fatal(err)
			}
			if err := <-done; !errors.Is(err, want) {
				t.Fatalf("run error = %v, want %v", err, want)
			}
			if err := r.Update(t.Context(), runtimeTestState()); !errors.Is(err, want) {
				t.Fatalf("terminal error = %v", err)
			}
		})
	}
}
