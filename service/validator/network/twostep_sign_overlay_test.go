package network

import (
	"crypto/ed25519"
	"testing"

	"github.com/xssnick/gton/service/validator"
	"github.com/xssnick/gton/service/validator/groups"
	"github.com/xssnick/gton/service/validator/simplex"
)

// The C++ node sets OverlayOptions::twostep_sign_overlay_id_ on the consensus
// private overlay exactly when NewConsensusConfig::twostep_sign_overlay_id()
// holds, which is protocol_version >= 3 (ton/ton-types.h,
// validator/consensus/private-overlay.cpp). A node that picks the other form at
// either side of that boundary can neither deliver its candidates nor accept
// anyone else's, so both sides of it are pinned for every session kind.
func TestConsensusOverlaySignsTwoStepOverlayIDFromProtocolThree(t *testing.T) {
	localKey, localKeyID := testValidatorKey(t, 0xd1)
	remoteKey, remoteKeyID := testValidatorKey(t, 0xd2)
	localADNL := [32]byte{0x31}
	remoteADNL := [32]byte{0x32}
	collatorADNL := [32]byte{0x33}
	validatorManager := &Manager{localADNLID: localADNL}
	observerManager := &Manager{localADNLID: observerFixtureLocalADNL}

	for version := uint8(0); version <= simplex.MaxProtocolVersion; version++ {
		want := version >= 3

		spec, err := validatorManager.validatorSessionSpec(validator.SessionConfig{
			SessionID:        [32]byte{0x30},
			CatchainSeqno:    2,
			ValidatorSetHash: 3,
			Validators: []groups.Validator{
				{PublicKey: localKey, PublicKeyHash: localKeyID, ADNL: localADNL, Weight: 1},
				{PublicKey: remoteKey, PublicKeyHash: remoteKeyID, ADNL: remoteADNL, Weight: 1},
			},
			OverlayMembers:       [][32]byte{localADNL, remoteADNL, collatorADNL},
			AllCurrentValidators: [][32]byte{localADNL, remoteADNL},
			CollatorsByValidator: []groups.CollatorRegistryEntry{{
				ValidatorKeyID: localKeyID, CollatorADNLIDs: [][32]byte{collatorADNL},
			}},
			AllCollators: [][32]byte{collatorADNL},
			Protocol: validator.SessionProtocol{
				Version: 2, ProtocolVersion: version, UseQUIC: true, SlotsPerLeaderWindow: 2,
			},
			CandidateLimits: validator.CandidateLimits{
				MaxBlockBytes: 100, MaxCollatedDataBytes: 200,
			},
			Identity: validator.SessionIdentity{
				ADNLID: localADNL,
				Validator: &validator.ValidatorIdentity{
					Index: 0, KeyID: localKeyID,
					Signer: testOverlaySigner{key: ed25519.NewKeyFromSeed(bytesOf(0xd1, ed25519.SeedSize))},
				},
			},
		})
		if err != nil {
			t.Fatalf("validator session spec for protocol %d: %v", version, err)
		}
		if spec.protocolVersion != version {
			t.Fatalf("validator session spec carries protocol %d, want %d", spec.protocolVersion, version)
		}
		if got := spec.consensusOverlayConfig().TwoStepSignOverlayID; got != want {
			t.Fatalf("validator consensus overlay at protocol %d signs the overlay id = %t, want %t", version, got, want)
		}
		if spec.blockSyncOverlayConfig().TwoStepSignOverlayID {
			t.Fatalf("block-sync overlay at protocol %d signs the overlay id", version)
		}

		// Protocol 0 has no standalone overlay role.
		if version == 0 {
			continue
		}
		observerSpec, err := observerManager.observerSessionSpec(observerSessionFixture(version))
		if err != nil {
			t.Fatalf("observer session spec for protocol %d: %v", version, err)
		}
		if got := observerSpec.consensusOverlayConfig().TwoStepSignOverlayID; got != want {
			t.Fatalf("observer consensus overlay at protocol %d signs the overlay id = %t, want %t", version, got, want)
		}
		if observerSpec.blockSyncOverlayConfig().TwoStepSignOverlayID {
			t.Fatalf("observer block-sync overlay at protocol %d signs the overlay id", version)
		}
	}
}
