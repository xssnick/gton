package p2p

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/xssnick/tonutils-go/adnl/keys"
	"github.com/xssnick/tonutils-go/adnl/overlay"
	"github.com/xssnick/tonutils-go/tl"
)

// twoStepRefusalLogBuffer collects the JSON log lines of a node.
type twoStepRefusalLogBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *twoStepRefusalLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buffer.Write(p)
}

// twoStepRefusalLogLine is the part of a log line the refusal log is checked
// by.
type twoStepRefusalLogLine struct {
	Level         string `json:"level"`
	Message       string `json:"message"`
	Overlay       string `json:"overlay"`
	PeerID        string `json:"peer_id"`
	SignOverlayID *bool  `json:"sign_overlay_id"`
	Error         string `json:"error"`
}

func (b *twoStepRefusalLogBuffer) warnings(t *testing.T) []twoStepRefusalLogLine {
	t.Helper()

	b.mu.Lock()
	defer b.mu.Unlock()

	var warnings []twoStepRefusalLogLine
	for _, raw := range strings.Split(strings.TrimSpace(b.buffer.String()), "\n") {
		if raw == "" {
			continue
		}
		var line twoStepRefusalLogLine
		if err := json.Unmarshal([]byte(raw), &line); err != nil {
			t.Fatalf("decode log line %q: %v", raw, err)
		}
		if line.Level == zerolog.LevelWarnValue {
			warnings = append(warnings, line)
		}
	}

	return warnings
}

// twoStepRefusalFixture is a private overlay that verifies two-step signatures
// over the overlay id, and one authorized source that can sign either form.
type twoStepRefusalFixture struct {
	node      *Node
	handle    *PrivateOverlay
	logs      *twoStepRefusalLogBuffer
	sourceKey ed25519.PrivateKey
	immediate PeerID
	delivered chan PrivateOverlayBroadcast
	// precheck answers the precheck of the overlay owner; nil accepts.
	precheck func() error
}

func newTwoStepRefusalFixture(
	t *testing.T,
	disposition PrivateOverlayBroadcastDisposition,
) *twoStepRefusalFixture {
	t.Helper()

	fixture := &twoStepRefusalFixture{
		node:      newPrivateOverlayTestNode(t),
		logs:      &twoStepRefusalLogBuffer{},
		sourceKey: ed25519.NewKeyFromSeed(bytes.Repeat([]byte{0x63}, ed25519.SeedSize)),
		immediate: testPeerID("two-step refusal immediate peer"),
		delivered: make(chan PrivateOverlayBroadcast, 4),
	}
	// The subscription derives its loggers from the node's when it is opened.
	fixture.node.log = zerolog.New(fixture.logs).Level(zerolog.DebugLevel)
	sourceID, err := peerIDFromED25519PublicKey(fixture.sourceKey.Public().(ed25519.PublicKey))
	if err != nil {
		t.Fatalf("derive broadcast source id: %v", err)
	}

	fixture.handle, err = fixture.node.PrivateOverlays().Open(PrivateOverlayConfig{
		FullID:                     []byte("two-step refusal log"),
		Members:                    []PeerID{fixture.node.localID, fixture.immediate},
		AuthorizedBroadcastSources: map[PeerID]uint32{sourceID: 1024},
		UseQUIC:                    true,
		EnableTwoStep:              true,
		TwoStepSignOverlayID:       true,
		TwoStepIntermediateMembers: []PeerID{fixture.immediate},
	}, PrivateOverlayCallbacks{
		BroadcastPrecheck: func(context.Context, PrivateOverlayBroadcastPrecheck) error {
			if fixture.precheck == nil {
				return nil
			}

			return fixture.precheck()
		},
		Broadcast: func(_ context.Context, broadcast PrivateOverlayBroadcast) PrivateOverlayBroadcastDisposition {
			fixture.delivered <- broadcast

			return disposition
		},
	})
	if err != nil {
		t.Fatalf("open private overlay: %v", err)
	}
	t.Cleanup(func() { fixture.handle.Close() })

	return fixture
}

// receive feeds one two-step simple broadcast into the QUIC ingress, signed
// over the overlay id or in the original form, and returns what the ingress
// reported.
func (f *twoStepRefusalFixture) receive(t *testing.T, data byte, signOverlayID bool) error {
	t.Helper()

	payload, err := tl.Serialize(overlay.Pong{}, true)
	if err != nil {
		t.Fatalf("serialize broadcast payload: %v", err)
	}
	message := overlay.BroadcastTwoStepSimple{
		Date:        uint32(time.Now().Unix()),
		Source:      keys.PublicKeyED25519{Key: f.sourceKey.Public().(ed25519.PublicKey)},
		SourceADNL:  f.immediate[:],
		Certificate: overlay.CertificateEmpty{},
		Data:        payload,
		// The extra is part of the broadcast id, so every call is a broadcast
		// of its own.
		Extra: []byte{0xfe, 0xca, 0xde, data},
	}
	broadcastID, err := message.CalcID()
	if err != nil {
		t.Fatalf("calc broadcast id: %v", err)
	}

	var toSign tl.Serializable = overlay.BroadcastTwoStepSimpleToSign{ID: broadcastID, Data: payload}
	if signOverlayID {
		overlayID := f.handle.ID()
		toSign = overlay.BroadcastTwoStepSimpleToSignV2{Overlay: overlayID[:], ID: broadcastID, Data: payload}
	}
	toSignBytes, err := tl.Serialize(toSign, true)
	if err != nil {
		t.Fatalf("serialize to-sign object: %v", err)
	}
	message.Signature = ed25519.Sign(f.sourceKey, toSignBytes)

	boxed, err := tl.Serialize(message, true)
	if err != nil {
		t.Fatalf("serialize two-step broadcast: %v", err)
	}
	wire, err := f.handle.sub.quicEnvelope.Message(tl.Raw(boxed))
	if err != nil {
		t.Fatalf("wrap two-step broadcast: %v", err)
	}

	return f.node.handleQUICMessage(context.Background(), &authenticatedQUICPeer{id: f.immediate}, wire)
}

// A member that signs the original form sends candidates an overlay bound to
// its id refuses, every one of them. That is how a network whose nodes
// disagree on the signed form stalls, so the refusal is logged at Warn with
// the form this node verifies, once per sampling period and overlay however
// many broadcasts are refused, and the ingress still reports the error.
func TestRefusedTwoStepPrivateBroadcastIsLoggedAtWarn(t *testing.T) {
	fixture := newTwoStepRefusalFixture(t, PrivateOverlayBroadcastAcceptAndRelay)

	for i := range 3 {
		err := fixture.receive(t, byte(i), false)
		if err == nil || !strings.Contains(err.Error(), "invalid broadcast signature") {
			t.Fatalf("ingress error = %v, want invalid broadcast signature", err)
		}
	}
	select {
	case broadcast := <-fixture.delivered:
		t.Fatalf("delivered a broadcast signed in the other form: %+v", broadcast)
	default:
	}

	warnings := fixture.logs.warnings(t)
	if len(warnings) != 1 {
		t.Fatalf("warn lines = %+v, want exactly one within a sampling period", warnings)
	}
	warning := warnings[0]
	if warning.SignOverlayID == nil || !*warning.SignOverlayID {
		t.Fatalf("warn line does not say the overlay verifies the overlay-bound form: %+v", warning)
	}
	if warning.PeerID != fixture.immediate.String() {
		t.Fatalf("warn line names peer %q, want %s", warning.PeerID, fixture.immediate)
	}
	if !strings.Contains(warning.Error, "invalid broadcast signature") {
		t.Fatalf("warn line error = %q, want the receiver's reason", warning.Error)
	}
	if warning.Overlay != fixture.handle.sub.spec.Name {
		t.Fatalf("warn line names overlay %q, want %q", warning.Overlay, fixture.handle.sub.spec.Name)
	}
}

// Only a refusal is a warning. A broadcast the overlay accepts is silent, and
// so is one the application defers after delivery: the receiver reports that
// as overlay.ErrBroadcastRejected, which is an answer and not a fault.
func TestDeliveredTwoStepPrivateBroadcastIsNotLoggedAtWarn(t *testing.T) {
	for _, tc := range []struct {
		name        string
		disposition PrivateOverlayBroadcastDisposition
		want        error
	}{
		{"accepted", PrivateOverlayBroadcastAcceptAndRelay, nil},
		{"deferred by the application", PrivateOverlayBroadcastRetry, overlay.ErrBroadcastRejected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newTwoStepRefusalFixture(t, tc.disposition)

			if err := fixture.receive(t, 0x01, true); !errors.Is(err, tc.want) {
				t.Fatalf("ingress error = %v, want %v", err, tc.want)
			}
			select {
			case <-fixture.delivered:
			case <-time.After(time.Second):
				t.Fatal("the broadcast was not delivered to the application")
			}
			if warnings := fixture.logs.warnings(t); len(warnings) != 0 {
				t.Fatalf("a delivered broadcast was logged at warn: %+v", warnings)
			}
		})
	}
}

// The owner of the overlay turns broadcasts down as its session starts, stops
// or falls behind. The ingress reports that like any other error, but it is no
// warning, and it does not use up the sample: a broadcast signed in the other
// form right after it is logged.
func TestTwoStepPrivateBroadcastRefusedByOwnerIsNotLoggedAtWarn(t *testing.T) {
	requireOnlyMismatchWarning := func(t *testing.T, fixture *twoStepRefusalFixture) {
		t.Helper()

		if warnings := fixture.logs.warnings(t); len(warnings) != 0 {
			t.Fatalf("a refusal by the overlay owner was logged at warn: %+v", warnings)
		}
		fixture.precheck = nil
		if err := fixture.receive(t, 0x02, false); err == nil {
			t.Fatal("accepted a broadcast signed in the other form")
		}
		warnings := fixture.logs.warnings(t)
		if len(warnings) != 1 || !strings.Contains(warnings[0].Error, "invalid broadcast signature") {
			t.Fatalf("warn lines = %+v, want only the signature mismatch", warnings)
		}
	}

	for _, refusal := range []error{
		context.Canceled,
		errors.New("session is inactive"),
	} {
		t.Run(refusal.Error(), func(t *testing.T) {
			fixture := newTwoStepRefusalFixture(t, PrivateOverlayBroadcastAcceptAndRelay)
			fixture.precheck = func() error { return refusal }

			if err := fixture.receive(t, 0x01, true); !errors.Is(err, refusal) {
				t.Fatalf("ingress error = %v, want %v", err, refusal)
			}
			requireOnlyMismatchWarning(t, fixture)
		})
	}

	// The receiver asks again once the signature is checked, and by then the
	// overlay may be closing.
	t.Run("overlay is closing", func(t *testing.T) {
		fixture := newTwoStepRefusalFixture(t, PrivateOverlayBroadcastAcceptAndRelay)
		closed := make(chan error, 1)
		fixture.precheck = func() error {
			go func() { closed <- fixture.handle.Close() }()
			for fixture.handle.sub.isActive() {
				time.Sleep(time.Millisecond)
			}

			return nil
		}

		if err := fixture.receive(t, 0x01, true); !errors.Is(err, ErrPrivateOverlayClosed) {
			t.Fatalf("ingress error = %v, want %v", err, ErrPrivateOverlayClosed)
		}
		if err := <-closed; err != nil {
			t.Fatalf("close private overlay: %v", err)
		}
		if warnings := fixture.logs.warnings(t); len(warnings) != 0 {
			t.Fatalf("a closing overlay was logged at warn: %+v", warnings)
		}
	})
}
