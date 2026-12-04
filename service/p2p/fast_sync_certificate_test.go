package p2p

import (
	"bytes"
	"encoding/binary"
	"testing"
	"time"

	"github.com/xssnick/tonutils-go/adnl/overlay"
	"github.com/xssnick/tonutils-go/tl"
)

type ProtectedCertificateTestFields struct {
	Current any `tl:"struct boxed [tonNode.newProtectedOverlayMemberCertificate]"`
	Legacy  any `tl:"struct boxed [tonNode.newFastSyncMemberCertificate]"`
}

func init() {
	tl.Register(ProtectedCertificateTestFields{}, "")
}

func TestNewFastSyncMemberCertificateWireRoundTrip(t *testing.T) {
	t.Parallel()

	issuer := newFastSyncMembershipTestIssuer(t, 0xc1)
	node := testPeerID("legacy certificate")
	certificate := fastSyncMembershipTestCertificate(
		t,
		issuer,
		node,
		1,
		int32(time.Now().Add(time.Hour).Unix()),
	)

	push := NewFastSyncMemberCertificate{
		ADNLID:      node[:],
		Certificate: certificate,
	}
	encoded, err := tl.Serialize(push, true)
	if err != nil {
		t.Fatalf("serialize certificate push: %v", err)
	}
	if binary.LittleEndian.Uint32(encoded) != 0x739ff5af {
		t.Fatalf("protected certificate constructor = %x", encoded[:4])
	}
	both, err := tl.Serialize(ProtectedCertificateTestFields{Current: push, Legacy: push}, false)
	if err != nil || !bytes.Equal(both, bytes.Repeat(encoded, 2)) {
		t.Fatalf("protected certificate TL names differ on the wire: %v", err)
	}
	var fields ProtectedCertificateTestFields
	if rest, err := tl.Parse(&fields, both, false); err != nil || len(rest) != 0 {
		t.Fatalf("decode protected certificate TL names: %v, remaining %d", err, len(rest))
	}

	var parsed NewFastSyncMemberCertificate
	rest, err := tl.Parse(&parsed, encoded, true)
	if err != nil {
		t.Fatalf("parse certificate push: %v", err)
	}
	if len(rest) != 0 {
		t.Fatalf("certificate push left %d trailing bytes", len(rest))
	}
	if got, want := PeerID(parsed.ADNLID), node; got != want {
		t.Fatalf("adnl id = %v, want %v", got, want)
	}
	value, isMember := parsed.Certificate.(overlay.MemberCertificate)
	if !isMember {
		t.Fatalf("certificate type = %T, want member certificate", parsed.Certificate)
	}
	if value.ExpireAt != certificate.ExpireAt || value.Slot != certificate.Slot {
		t.Fatalf("certificate = %+v, want %+v", value, certificate)
	}

	// Validators send the empty variant too; it must decode rather than error.
	encoded, err = tl.Serialize(NewFastSyncMemberCertificate{
		ADNLID:      node[:],
		Certificate: overlay.EmptyMemberCertificate{},
	}, true)
	if err != nil {
		t.Fatalf("serialize empty certificate push: %v", err)
	}
	if _, err = tl.Parse(&parsed, encoded, true); err != nil {
		t.Fatalf("parse empty certificate push: %v", err)
	}
	if _, isEmpty := parsed.Certificate.(overlay.EmptyMemberCertificate); !isEmpty {
		t.Fatalf("empty certificate type = %T", parsed.Certificate)
	}
}
