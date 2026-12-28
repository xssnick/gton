package p2p

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"strings"
	"testing"
	"time"

	"github.com/xssnick/tonutils-go/adnl/keys"
	"github.com/xssnick/tonutils-go/adnl/overlay"
	"github.com/xssnick/tonutils-go/tl"
)

type twoStepSignRecordingSigner struct {
	key    ed25519.PrivateKey
	signed [][]byte
}

func (s *twoStepSignRecordingSigner) PublicKey() ed25519.PublicKey {
	return s.key.Public().(ed25519.PublicKey)
}

func (s *twoStepSignRecordingSigner) Sign(payload []byte) ([]byte, error) {
	s.signed = append(s.signed, append([]byte(nil), payload...))
	return ed25519.Sign(s.key, payload), nil
}

// The candidate a private overlay originates is signed over the object its
// members verify: overlay.broadcastTwostepSimple.toSignV2 with the overlay
// short id when TwoStepSignOverlayID is set, the original toSign otherwise.
func TestPrivateOverlayTwoStepSendSignsConfiguredObject(t *testing.T) {
	for _, signOverlayID := range []bool{false, true} {
		node := newPrivateOverlayTestNode(t)
		handle, err := node.PrivateOverlays().Open(PrivateOverlayConfig{
			FullID:                     []byte("two-step signed object"),
			Members:                    []PeerID{node.localID},
			EnableTwoStep:              true,
			TwoStepSignOverlayID:       signOverlayID,
			TwoStepIntermediateMembers: []PeerID{node.localID},
		}, PrivateOverlayCallbacks{})
		if err != nil {
			t.Fatalf("open private overlay: %v", err)
		}
		defer handle.Close()

		signer := &twoStepSignRecordingSigner{
			key: ed25519.NewKeyFromSeed(bytes.Repeat([]byte{0x61}, ed25519.SeedSize)),
		}
		payload := []byte("candidate wire")
		outcome, err := handle.BroadcastTwoStep(context.Background(), signer, payload, tl.Raw{1, 2, 3, 4}, 0)
		if err != nil {
			t.Fatalf("broadcast two-step: %v", err)
		}
		if len(signer.signed) != 1 {
			t.Fatalf("signer was asked for %d signatures, want 1", len(signer.signed))
		}

		overlayID := handle.ID()
		var want tl.Serializable = overlay.BroadcastTwoStepSimpleToSign{ID: outcome.BroadcastID, Data: payload}
		if signOverlayID {
			want = overlay.BroadcastTwoStepSimpleToSignV2{Overlay: overlayID[:], ID: outcome.BroadcastID, Data: payload}
		}
		wantBytes, err := tl.Serialize(want, true)
		if err != nil {
			t.Fatalf("serialize expected to-sign object: %v", err)
		}
		if !bytes.Equal(signer.signed[0], wantBytes) {
			t.Fatalf("sign overlay id = %t: signed %x, want %T %x", signOverlayID, signer.signed[0], want, wantBytes)
		}
	}
}

// A private overlay accepts a two-step broadcast only under the signature form
// it is configured for, and a signature bound to another overlay never.
func TestPrivateOverlayTwoStepIngressVerifiesConfiguredObject(t *testing.T) {
	sourceKey := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{0x62}, ed25519.SeedSize))
	sourcePublic := sourceKey.Public().(ed25519.PublicKey)
	sourceID, err := peerIDFromED25519PublicKey(sourcePublic)
	if err != nil {
		t.Fatalf("derive broadcast source id: %v", err)
	}
	immediate := testPeerID("two-step sign immediate peer")
	foreignOverlay := testPeerID("two-step sign foreign overlay")

	payload, err := tl.Serialize(overlay.Pong{}, true)
	if err != nil {
		t.Fatalf("serialize broadcast payload: %v", err)
	}

	type signedForm uint8
	const (
		formOriginal signedForm = iota
		formOverlay
		formForeignOverlay
	)

	for _, tc := range []struct {
		name          string
		signOverlayID bool
		form          signedForm
		wantDelivered bool
	}{
		{"original accepted without the option", false, formOriginal, true},
		{"overlay-bound rejected without the option", false, formOverlay, false},
		{"overlay-bound accepted with the option", true, formOverlay, true},
		{"original rejected with the option", true, formOriginal, false},
		{"bound to another overlay rejected", true, formForeignOverlay, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := newPrivateOverlayTestNode(t)
			delivered := make(chan PrivateOverlayBroadcast, 1)
			handle, err := node.PrivateOverlays().Open(PrivateOverlayConfig{
				FullID:                     []byte("two-step signed ingress"),
				Members:                    []PeerID{node.localID, immediate},
				AuthorizedBroadcastSources: map[PeerID]uint32{sourceID: 1024},
				UseQUIC:                    true,
				EnableTwoStep:              true,
				TwoStepSignOverlayID:       tc.signOverlayID,
				TwoStepIntermediateMembers: []PeerID{immediate},
			}, PrivateOverlayCallbacks{
				Broadcast: func(_ context.Context, broadcast PrivateOverlayBroadcast) PrivateOverlayBroadcastDisposition {
					delivered <- broadcast
					return PrivateOverlayBroadcastAcceptAndRelay
				},
			})
			if err != nil {
				t.Fatalf("open private overlay: %v", err)
			}
			defer handle.Close()

			message := overlay.BroadcastTwoStepSimple{
				Date:        uint32(time.Now().Unix()),
				Source:      keys.PublicKeyED25519{Key: sourcePublic},
				SourceADNL:  immediate[:],
				Certificate: overlay.CertificateEmpty{},
				Data:        payload,
				Extra:       []byte{0xfe, 0xca, 0xde, 0x01},
			}
			broadcastID, err := message.CalcID()
			if err != nil {
				t.Fatalf("calc broadcast id: %v", err)
			}

			overlayID := handle.ID()
			var toSign tl.Serializable
			switch tc.form {
			case formOriginal:
				toSign = overlay.BroadcastTwoStepSimpleToSign{ID: broadcastID, Data: payload}
			case formOverlay:
				toSign = overlay.BroadcastTwoStepSimpleToSignV2{Overlay: overlayID[:], ID: broadcastID, Data: payload}
			case formForeignOverlay:
				toSign = overlay.BroadcastTwoStepSimpleToSignV2{Overlay: foreignOverlay[:], ID: broadcastID, Data: payload}
			}
			toSignBytes, err := tl.Serialize(toSign, true)
			if err != nil {
				t.Fatalf("serialize to-sign object: %v", err)
			}
			message.Signature = ed25519.Sign(sourceKey, toSignBytes)

			boxed, err := tl.Serialize(message, true)
			if err != nil {
				t.Fatalf("serialize two-step broadcast: %v", err)
			}
			wire, err := handle.sub.quicEnvelope.Message(tl.Raw(boxed))
			if err != nil {
				t.Fatalf("wrap two-step broadcast: %v", err)
			}
			err = node.handleQUICMessage(context.Background(), &authenticatedQUICPeer{id: immediate}, wire)

			if !tc.wantDelivered {
				if err == nil || !strings.Contains(err.Error(), "invalid broadcast signature") {
					t.Fatalf("ingress error = %v, want invalid broadcast signature", err)
				}
				select {
				case broadcast := <-delivered:
					t.Fatalf("delivered a broadcast under a foreign signature: %+v", broadcast)
				default:
				}
				return
			}

			if err != nil {
				t.Fatalf("handle two-step private broadcast: %v", err)
			}
			select {
			case broadcast := <-delivered:
				if broadcast.Source != sourceID || !bytes.Equal(broadcast.Payload, payload) {
					t.Fatalf("delivered broadcast = %+v", broadcast)
				}
			case <-time.After(time.Second):
				t.Fatal("private two-step broadcast was not delivered")
			}
		})
	}
}
