package p2p

import "github.com/xssnick/tonutils-go/tl"

// NewFastSyncMemberCertificate is the legacy ADNL wire type. Membership is determined by the masterchain.
type NewFastSyncMemberCertificate struct {
	ADNLID      []byte `tl:"int256"`
	Certificate any    `tl:"struct boxed [overlay.emptyMemberCertificate,overlay.memberCertificate]"`
}

func init() {
	// Older boxed field schemas refer to the original constructor name.
	tl.Register(
		NewFastSyncMemberCertificate{},
		"tonNode.newFastSyncMemberCertificate#739ff5af adnl_id:int256 certificate:overlay.MemberCertificate = tonNode.NewFastSyncMemberCertificate",
	)
	tl.RegisterAllowedGroup("tonNode.newProtectedOverlayMemberCertificate", "tonNode.newFastSyncMemberCertificate")
}
