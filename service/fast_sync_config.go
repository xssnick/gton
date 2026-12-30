package service

import (
	"time"

	"github.com/xssnick/gton/service/blockproof"
	"github.com/xssnick/gton/service/p2p"
	"github.com/xssnick/tonutils-go/tlb"
)

type fastSyncBlockchainConfig struct {
	roster             p2p.FastSyncValidatorRoster
	publicWarmupPeriod time.Duration
}

// fastSyncConfigFromConfig loads config-controlled FastSync state.
//
// Nothing here can fail. The validator sets pick an overlay to join and take no
// part in validating a block, so a set this build cannot interpret must be
// skipped rather than stop the chain. That is also what the reference node does:
// FullNodeProtectedOverlays skips a validator set it cannot read
// (`if (val_set.is_null()) continue`).
//
// Receive-broadcast policy also depends on local validator and shard-monitoring
// state, so it is intentionally absent from the snapshot.
func fastSyncConfigFromConfig(cfg *tlb.BlockchainConfig) fastSyncBlockchainConfig {
	previous := fastSyncValidators(cfg.GetPrevValidators())
	currentSet, currentErr := cfg.GetCurrentValidators()
	current := fastSyncValidators(currentSet, currentErr)
	nextSet, nextErr := cfg.GetNextValidators()
	next := fastSyncValidators(nextSet, nextErr)
	currentUntil, nextUntil := validatorSetEnd(currentSet), validatorSetEnd(nextSet)
	for i := range previous {
		previous[i].AuthorityUntil = currentUntil
	}
	for i := range current {
		current[i].AuthorityUntil = max(currentUntil, nextUntil)
	}
	for i := range next {
		next[i].AuthorityUntil = nextUntil
	}
	warmup := 10 * time.Minute
	// Older configs without election timings use the reference's maximum.
	if timings, err := cfg.GetValidatorElectionTimings(); err == nil {
		warmup = min(warmup, time.Duration(timings.ElectionsEndBefore)*time.Second*4/5)
	}
	return fastSyncBlockchainConfig{
		publicWarmupPeriod: warmup,
		roster: p2p.NewFastSyncValidatorRoster(
			previous, current, next,
		),
	}
}

func validatorSetEnd(set *tlb.ValidatorSetAny) uint32 {
	if set == nil {
		return 0
	}
	switch validators := set.Validators.(type) {
	case tlb.ValidatorSet:
		return validators.UTimeUntil
	case tlb.ValidatorSetExt:
		return validators.UTimeUntil
	}
	return 0
}

// plumtreePolicy fails closed rather than failing: with no roster there are no
// authorized keys, and PlumtreePolicy.authorizes then rejects every source.
func (c fastSyncBlockchainConfig) plumtreePolicy() p2p.PlumtreePolicy {
	return p2p.NewPlumtreePolicy(c.roster.RootPublicKeyIDs())
}

// fastSyncValidators adapts one validator-set getter. A set that is absent or
// unreadable contributes nothing, matching the reference node's skip. Both
// fields are `bits 256` on the wire, so they always fill their arrays exactly.
func fastSyncValidators(
	set *tlb.ValidatorSetAny,
	err error,
) []p2p.FastSyncValidator {
	if err != nil {
		return nil
	}
	validators, err := blockproof.TotalValidators(*set)
	if err != nil {
		return nil
	}

	result := make([]p2p.FastSyncValidator, len(validators))
	for i, validator := range validators {
		copy(result[i].PublicKey[:], validator.PublicKey.Key)
		copy(result[i].ADNLID[:], validator.ADNLAddr)
	}
	return result
}
