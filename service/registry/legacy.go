package registry

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

func (s *State) LegacyValidator(publicKey []byte) (tlb.ValidatorRegistryValidator, error) {
	value, err := s.Legacy.LoadValueByBytesKey(publicKey)
	if errors.Is(err, cell.ErrNoSuchKeyInDict) {
		return tlb.ValidatorRegistryValidator{}, ErrNotFound
	}
	if err != nil {
		return tlb.ValidatorRegistryValidator{}, err
	}
	var validator tlb.ValidatorRegistryValidator
	err = decodeSlice(value, &validator)
	return validator, err
}

func legacyEntry(ids [][32]byte, limit uint32) (*cell.Cell, error) {
	// The reference drops the lowest sorted ADNL IDs if the registry limit shrinks.
	if uint64(len(ids)) > uint64(limit) {
		ids = ids[len(ids)-int(limit):]
	}
	if len(ids) == 0 {
		return nil, nil
	}
	collators := cell.NewDict(256)
	// ValRegistryShardSet with depth zero and its single bit set includes all shards.
	all := tlb.ValidatorRegistryShardSet{Mask: []byte{0x80}}
	value, err := tlb.ToCell(&tlb.ValidatorRegistryCollator{MonitoringShards: all})
	if err != nil {
		return nil, err
	}
	for _, id := range ids {
		if err := collators.Set(cell.BeginCell().MustStoreSlice(id[:], 256).EndCell(), value); err != nil {
			return nil, err
		}
	}
	return tlb.ToCell(&tlb.ValidatorRegistryEntry{Collators: collators, MonitoringShards: all})
}

func (w *Watcher) updateLegacyEntries(ctx context.Context, state *State, seqno uint32, ids [][32]byte, now time.Time) error {
	lastKey, err := state.lastKeyBlock(seqno)
	if err != nil {
		return err
	}
	entry, err := legacyEntry(w.legacyCollators, state.Config.MaxLegacyCollators)
	if err != nil {
		return err
	}

	remaining := make(map[[32]byte]struct{}, len(ids))
	for _, id := range ids {
		remaining[id] = struct{}{}
	}
	var errs []error
	for _, param := range []uint32{34, 36, 32} {
		if len(remaining) == 0 {
			break
		}
		members := w.currentValidators
		if param != 34 {
			root, err := state.masterConfig.GetParam(param)
			if errors.Is(err, tlb.ErrBlockchainConfigParamAbsent) {
				continue
			}
			if err != nil {
				return err
			}
			members, err = indexValidators(root)
			if err != nil {
				return err
			}
		}
		for id := range remaining {
			idx, ok := members[id]
			if !ok {
				continue
			}
			delete(remaining, id)
			if err := w.publishLegacyEntry(ctx, state, entry, id, idx, param, lastKey, now); err != nil {
				errs = append(errs, fmt.Errorf("legacy validator %x: %w", id, err))
			}
		}
	}
	return errors.Join(errs...)
}

func (w *Watcher) publishLegacyEntry(ctx context.Context, state *State, entry *cell.Cell, id [32]byte, idx uint16, param, lastKey uint32, now time.Time) error {
	publicKey, err := w.keys.PublicKeyFor(id)
	if err != nil {
		return err
	}
	registered, err := state.LegacyValidator(publicKey)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	if int64(registered.AllowUpdateAt) > now.Unix() || (entry == nil && registered.Entry == nil) ||
		(entry != nil && registered.Entry != nil && entry.HashKey() == registered.Entry.HashKey()) {
		return nil
	}
	request := tlb.ValidatorRegistryLegacyUpdate{
		LastKeyBlockSeqno: lastKey, ValidatorSet: uint8(param), ValidatorIndex: idx,
		ValidUntil: uint32(now.Unix() + 60), NewEntry: entry,
	}
	root, err := tlb.ToCell(&request)
	if err != nil {
		return err
	}
	signature, err := w.keys.Sign(id, root.Hash())
	if err != nil {
		return err
	}
	if len(signature) != 64 {
		return errors.New("legacy registry request requires a 64-byte signature")
	}
	// The old contract expects the request inline after the signature.
	return w.send(ctx, state.Config.Address, &tlb.ValidatorRegistryLegacySignedRequest{Signature: signature, Request: request})
}
