package network

import (
	"io"

	"github.com/xssnick/gton/service/p2p"
	"github.com/xssnick/gton/service/validator"
	"github.com/xssnick/gton/service/validator/collator"
	"github.com/xssnick/tonutils-go/adnl/overlay"
)

type blockBroadcastPublisher interface {
	TryPublishAccepted(p2p.AcceptedBlockPublication) bool
	TryRelayCandidate(p2p.BlockCandidatePublication) bool
	TryCacheCandidate(p2p.TrustedBlockCandidate) bool
	RegisterPlumtreeSigner(overlay.BroadcastSigner) io.Closer
}

// PublishAcceptedBlock transfers an immutable accepted block to the node-owned
// bounded publication worker. Queue pressure is best-effort by contract.
func (m *Manager) PublishAcceptedBlock(publication validator.AcceptedBlockPublication) {
	session, err := m.session(publication.SessionID)
	if err != nil {
		m.log.Warn().
			Err(err).
			Hex("session_id", publication.SessionID[:]).
			Str("publication", "accepted").
			Msg("dropping block publication without an active validator session")
		return
	}
	spec := session.currentSpec()
	if spec.role == collator.OverlayRoleObserver || (spec.kind == sessionKindObserver && spec.role != collator.OverlayRoleCollator) {
		return
	}
	mode := p2p.BlockBroadcastModeCustom
	if spec.kind == sessionKindValidator && spec.signer != nil {
		mode |= p2p.BlockBroadcastModeFastSync
	}

	if m.broadcasts.TryPublishAccepted(p2p.AcceptedBlockPublication{
		Block:             publication.Block,
		Signatures:        publication.Signatures,
		FinalityMode:      mode,
		Plumtree:          true,
		CertificateSigner: spec.signer,
	}) {
		return
	}

	m.log.Warn().Str("publication", "accepted").Msg("dropping block publication because the queue is unavailable")
}

func (e *sessionEndpoint) RelayCertifiedCandidate(artifact validator.CandidateArtifact) {
	if !e.active() || artifact.Candidate.Empty {
		return
	}
	spec := e.hub.currentSpec()
	m := e.hub.manager
	mode := p2p.BlockBroadcastModeCustom
	if spec.kind == sessionKindValidator && spec.signer != nil {
		mode |= p2p.BlockBroadcastModeFastSync
	}
	if m.broadcasts.TryRelayCandidate(p2p.BlockCandidatePublication{
		Block:             artifact.Candidate.Block,
		BlockBOC:          artifact.BlockBOC,
		CatchainSeqno:     spec.catchainSeqno,
		ValidatorSetHash:  spec.validatorSetHash,
		Mode:              mode,
		Plumtree:          true,
		CertificateSigner: spec.signer,
	}) {
		return
	}

	m.log.Warn().
		Hex("session_id", spec.id[:]).
		Str("publication", "candidate").
		Msg("dropping candidate relay because the queue is unavailable")
}

func (m *Manager) cacheCandidate(spec sessionSpec, artifact validator.CandidateArtifact) {
	if artifact.Candidate.Empty {
		return
	}
	prepared := artifact.PreparedBlockCandidate()
	var trusted p2p.TrustedBlockCandidate
	var err error
	if prepared != nil {
		trusted, err = p2p.NewTrustedBlockCandidate(prepared)
	} else {
		// Candidates without a prepared block still receive full validation in the cache worker.
		trusted, err = p2p.NewTrustedRawBlockCandidate(
			artifact.Candidate.Block,
			artifact.BlockBOC,
		)
	}
	if err != nil {
		m.log.Warn().
			Err(err).
			Hex("session_id", spec.id[:]).
			Str("publication", "candidate_cache").
			Msg("dropping invalid trusted candidate")
		return
	}
	if m.broadcasts.TryCacheCandidate(trusted) {
		return
	}

	m.log.Warn().
		Hex("session_id", spec.id[:]).
		Str("publication", "candidate_cache").
		Msg("dropping trusted candidate because the cache queue is unavailable")
}
