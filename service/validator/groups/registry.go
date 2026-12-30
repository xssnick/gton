package groups

import (
	"bytes"
	"fmt"
	"sort"

	"github.com/xssnick/gton/service/registry"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

// CollatorRegistryEntry associates a validator signing-key short ID with the
// ADNL identities delegated to collate on its behalf. Snapshot projections are
// sorted by ValidatorKeyID; CollatorADNLIDs are sorted and immutable.
type CollatorRegistryEntry struct {
	ValidatorKeyID  [32]byte
	CollatorADNLIDs [][32]byte
}

// Collators is the rotation-pinned authorization set. The legacy contract also
// identifies the validator who registered each delegated collator.
type Collators struct {
	ByValidator []CollatorRegistryEntry
	IDs         [][32]byte
}

// ResolveCollators returns the previous-rotation bootstrap authorization set.
func ResolveCollators(input StateInput) (Collators, error) {
	state, err := ParseState(input)
	if err != nil {
		return Collators{}, fmt.Errorf("parse masterchain state: %w", err)
	}
	config, err := ParseConfig(state.ConfigRoot)
	if err != nil {
		return Collators{}, fmt.Errorf("parse validator config: %w", err)
	}

	// Bootstrap recovers the previous rotation's optional registry. The live
	// rotation supplies the advisory reason when the contract is unavailable.
	entries, _ := resolveCollators(state, config)
	return entries, nil
}

// ResolveCollatorsByValidator returns delegation entries for callers of the
// released legacy registry API. A role registry authorizes collators globally.
func ResolveCollatorsByValidator(input StateInput) ([]CollatorRegistryEntry, error) {
	collators, err := ResolveCollators(input)
	return collators.ByValidator, err
}

func normalizeCollatorRegistry(entries []CollatorRegistryEntry) ([]CollatorRegistryEntry, error) {
	if len(entries) == 0 {
		return nil, nil
	}

	result := make([]CollatorRegistryEntry, len(entries))
	for i := range entries {
		if len(entries[i].CollatorADNLIDs) == 0 {
			return nil, fmt.Errorf("entry %d has no collator ADNL IDs", i)
		}

		result[i].ValidatorKeyID = entries[i].ValidatorKeyID
		result[i].CollatorADNLIDs = append([][32]byte(nil), entries[i].CollatorADNLIDs...)
		sort.Slice(result[i].CollatorADNLIDs, func(left, right int) bool {
			return bytes.Compare(result[i].CollatorADNLIDs[left][:], result[i].CollatorADNLIDs[right][:]) < 0
		})
		if result[i].CollatorADNLIDs[0] == ([32]byte{}) {
			return nil, fmt.Errorf("entry %d has a zero collator ADNL ID", i)
		}
		for index := 1; index < len(result[i].CollatorADNLIDs); index++ {
			if result[i].CollatorADNLIDs[index] == result[i].CollatorADNLIDs[index-1] {
				return nil, fmt.Errorf("entry %d has duplicate collator ADNL ID %x", i, result[i].CollatorADNLIDs[index])
			}
		}
	}

	sort.Slice(result, func(left, right int) bool {
		return bytes.Compare(result[left].ValidatorKeyID[:], result[right].ValidatorKeyID[:]) < 0
	})
	for i := 1; i < len(result); i++ {
		if result[i].ValidatorKeyID == result[i-1].ValidatorKeyID {
			return nil, fmt.Errorf("duplicate validator key ID %x", result[i].ValidatorKeyID)
		}
	}

	return result, nil
}

func (t *Tracker) projectCollatorRegistry(
	previous *Snapshot,
	state *State,
	config *Config,
) (Collators, Collators, error) {
	current := t.initialCollators
	if previous != nil {
		current = previous.pinnedCollators
	}
	if !state.RotatedAllShards {
		return current, current, nil
	}

	next, issue := resolveCollators(state, config)
	if state.IsKeyState {
		return next, next, issue
	}

	return current, next, issue
}

// resolveCollators returns advisory registry errors for the rotation log. A malformed
// contract disables that rotation, while an unreadable entry is skipped individually.
func resolveCollators(state *State, config *Config) (Collators, error) {
	contract, err := registry.ReadAccount(tlb.BlockchainConfig{Root: state.ConfigRoot}, state.accounts)
	if err != nil {
		return Collators{}, err
	}

	validatorCount := 0
	for i := range config.persistentValidatorSets {
		validatorCount += len(config.persistentValidatorSets[i].Validators)
	}
	// A zero ID cannot identify an overlay peer. Ignore it like an occupied
	// validator ID so one malformed entry cannot prevent the group from starting.
	excluded := make(map[[32]byte]struct{}, validatorCount*2+1)
	excluded[[32]byte{}] = struct{}{}
	for i := range config.persistentValidatorSets {
		for j := range config.persistentValidatorSets[i].Validators {
			validator := config.persistentValidatorSets[i].Validators[j]
			excluded[validator.PublicKeyHash] = struct{}{}
			excluded[ValidatorADNL(validator)] = struct{}{}
		}
	}

	if contract.Legacy == nil {
		var ids [][32]byte
		err = contract.ForEachNode(func(id [32]byte, node tlb.ValidatorRegistryNode) error {
			if _, skip := excluded[id]; !skip && node.Roles&registry.RoleCollator != 0 {
				ids = append(ids, id)
			}
			return nil
		})
		if err != nil {
			return Collators{}, err
		}
		return Collators{IDs: ids}, nil
	}

	visited := make(map[[32]byte]struct{}, validatorCount)
	result := make([]CollatorRegistryEntry, 0, validatorCount)
	for i := range config.persistentValidatorSets {
		validatorSet := &config.persistentValidatorSets[i]
		for j := range validatorSet.Validators {
			validator := &validatorSet.Validators[j]
			if _, exists := visited[validator.PublicKeyHash]; exists {
				continue
			}
			visited[validator.PublicKeyHash] = struct{}{}

			registered, err := contract.LegacyValidator(validator.PublicKey[:])
			if err != nil || registered.Entry == nil {
				continue
			}
			collators, err := parseValidatorRegistryEntry(registered.Entry, contract.Config.MaxLegacyCollators)
			if err != nil {
				continue
			}

			filtered := collators[:0]
			for _, id := range collators {
				if _, skip := excluded[id]; !skip {
					filtered = append(filtered, id)
				}
			}
			if len(filtered) == 0 {
				continue
			}

			result = append(result, CollatorRegistryEntry{
				ValidatorKeyID:  validator.PublicKeyHash,
				CollatorADNLIDs: filtered,
			})
		}
	}

	sort.Slice(result, func(left, right int) bool {
		return bytes.Compare(result[left].ValidatorKeyID[:], result[right].ValidatorKeyID[:]) < 0
	})

	return Collators{ByValidator: result, IDs: AllCollatorADNLIDs(result)}, nil
}

func parseValidatorRegistryEntry(entry *cell.Cell, limit uint32) ([][32]byte, error) {
	var loader cell.Slice
	if err := entry.BeginParseInto(&loader); err != nil {
		return nil, err
	}
	var record tlb.ValidatorRegistryEntry
	if err := tlb.LoadFromCell(&record, &loader); err != nil {
		return nil, err
	}
	if err := requireEmpty(&loader); err != nil {
		return nil, err
	}

	// max_collators_per_validator is an on-chain uint32 and must not be used as
	// an allocation size before the dictionary proves that many entries exist.
	result := make([][32]byte, 0)
	_, err := record.Collators.CheckForEach(func(_ *cell.Slice, key *cell.Cell) (bool, error) {
		if uint32(len(result)) >= limit {
			return false, nil
		}

		var keyLoader cell.Slice
		if err := key.BeginParseInto(&keyLoader); err != nil {
			return false, err
		}
		id, err := loadBytes32(&keyLoader, "collator ADNL ID")
		if err != nil {
			return false, err
		}
		if err = requireEmpty(&keyLoader); err != nil {
			return false, err
		}
		result = append(result, id)

		return true, nil
	}, false, false)
	if err != nil {
		return nil, err
	}

	return result, nil
}

// ValidatorADNL is the ADNL id a validator is reached at: its declared address
// when it has one, and otherwise its public key hash.
func ValidatorADNL(validator Validator) [32]byte {
	if validator.ADNL != ([32]byte{}) {
		return validator.ADNL
	}

	return validator.PublicKeyHash
}

// AllCollatorADNLIDs flattens the current validator registry into the complete
// sorted set of collator identities. Session-specific delegation authorization
// remains in CollatorRegistryEntry; this wider set is transport membership.
func AllCollatorADNLIDs(registry []CollatorRegistryEntry) [][32]byte {
	count := 0
	for i := range registry {
		count += len(registry[i].CollatorADNLIDs)
	}
	collators := make([][32]byte, 0, count)
	for i := range registry {
		collators = append(collators, registry[i].CollatorADNLIDs...)
	}
	sort.Slice(collators, func(left, right int) bool {
		return bytes.Compare(collators[left][:], collators[right][:]) < 0
	})
	unique := collators[:0]
	for _, id := range collators {
		if len(unique) == 0 || id != unique[len(unique)-1] {
			unique = append(unique, id)
		}
	}

	return unique
}

func persistentOverlayWithCollators(
	validators []PersistentOverlayMember,
	unique [][32]byte,
) []PersistentOverlayMember {
	if len(unique) == 0 {
		return validators
	}

	result := make([]PersistentOverlayMember, 0, len(validators)+len(unique))
	validatorIndex := 0
	collatorIndex := 0
	for validatorIndex < len(validators) && collatorIndex < len(unique) {
		switch bytes.Compare(validators[validatorIndex].ADNL[:], unique[collatorIndex][:]) {
		case -1:
			result = append(result, validators[validatorIndex])
			validatorIndex++
		case 0:
			result = append(result, validators[validatorIndex])
			validatorIndex++
			collatorIndex++
		case 1:
			result = append(result, PersistentOverlayMember{ADNL: unique[collatorIndex]})
			collatorIndex++
		}
	}
	result = append(result, validators[validatorIndex:]...)
	for ; collatorIndex < len(unique); collatorIndex++ {
		result = append(result, PersistentOverlayMember{ADNL: unique[collatorIndex]})
	}

	return result
}
