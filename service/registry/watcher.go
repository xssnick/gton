package registry

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
	"github.com/xssnick/gton/service/blockproof"
	"github.com/xssnick/tonutils-go/address"
	"github.com/xssnick/tonutils-go/adnl"
	adnladdr "github.com/xssnick/tonutils-go/adnl/address"
	"github.com/xssnick/tonutils-go/adnl/keys"
	"github.com/xssnick/tonutils-go/tl"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

type ValidatorKeys interface {
	KeyIDs() [][32]byte
	PublicKeyFor(id [32]byte) (ed25519.PublicKey, error)
	Sign(id [32]byte, payload []byte) ([]byte, error)
}

type Identity struct {
	Info adnl.NodeInfo
	Sign func(hash []byte) []byte
}

type Network interface {
	LocalRegistryIdentities() []Identity
	SendExternalMessage(context.Context, []byte, *address.Address) error
}

type voteAttempt struct {
	node, validator [32]byte
	add, remove     uint32
	created         uint64
}

type watcherUpdate struct {
	master   *tlb.ShardStateUnsplit
	registry *State
}

type WatcherOptions struct {
	Keys   ValidatorKeys
	Voting *VotingPolicyStore
	// A nil list leaves released legacy registrations under external control.
	// An explicitly empty list requests removal.
	RegisterCollators [][32]byte
}

// Watcher serializes registry duties away from block apply. A newer applied
// state supersedes queued work. Vote and address update retries use chain state
// as the acknowledgment, including when a submission timed out.
type Watcher struct {
	legacyCollators [][32]byte
	nextLegacy      time.Time
	network         Network
	keys            ValidatorKeys
	policy          *VotingPolicyStore
	log             zerolog.Logger

	pending atomic.Pointer[watcherUpdate]
	wake    chan struct{}
	start   sync.Once
	group   sync.WaitGroup

	active, legacy                           bool
	address                                  [32]byte
	nextVote, nextAddresses, nextGC, nextSet time.Time
	votesHash, nodesHash, validatorsHash     cell.Hash
	currentPolicy                            *votingPolicy
	currentValidators                        map[[32]byte]uint16
	addressRetry                             map[[32]byte]time.Time
	voteRetry                                map[voteAttempt]time.Time
}

func NewWatcher(network Network, options WatcherOptions, log zerolog.Logger) *Watcher {
	ids := slices.Clone(options.RegisterCollators)
	slices.SortFunc(ids, func(a, b [32]byte) int { return bytes.Compare(a[:], b[:]) })
	return &Watcher{
		network: network, keys: options.Keys, policy: options.Voting, log: log,
		legacyCollators: slices.Compact(ids), wake: make(chan struct{}, 1),
	}
}

func (w *Watcher) Start(ctx context.Context) {
	w.start.Do(func() {
		w.group.Go(func() {
			for {
				select {
				case <-ctx.Done():
					return
				case <-w.wake:
					update := w.pending.Swap(nil)
					if update != nil {
						w.update(ctx, update, time.Now())
					}
				}
			}
		})
	})
}

func (w *Watcher) Wait() { w.group.Wait() }

func (w *Watcher) Observe(master *tlb.ShardStateUnsplit, state *State) {
	w.pending.Store(&watcherUpdate{master: master, registry: state})
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func registryDictHash(d *cell.Dictionary) cell.Hash {
	if d.IsEmpty() {
		return cell.Hash{}
	}
	return d.AsCell().HashKey()
}

func (w *Watcher) update(ctx context.Context, update *watcherUpdate, now time.Time) {
	state := update.registry
	if state == nil {
		w.active = false
		return
	}

	legacy := state.Legacy != nil
	changed := !w.active || state.Config.Address != w.address || legacy != w.legacy
	if changed {
		w.addressRetry = make(map[[32]byte]time.Time)
		w.voteRetry = nil
		w.nextLegacy, w.nextGC, w.nextSet = time.Time{}, time.Time{}, time.Time{}
	}
	w.active, w.legacy, w.address = true, legacy, state.Config.Address

	// Dictionary changes trigger an early scan. The scan must keep any
	// earlier per-node or per-vote deadline when scheduling the next check.
	nodesHash := registryDictHash(state.Nodes)
	if state.Nodes != nil && (changed || nodesHash != w.nodesHash || !now.Before(w.nextAddresses)) {
		w.nodesHash = nodesHash
		w.nextAddresses = now.Add(20 * time.Second)
		if err := w.updateAddresses(ctx, state, now); err != nil {
			w.log.Debug().Err(err).Msg("registry address update failed")
		}
	}

	if w.keys == nil {
		return
	}
	keyIDs := w.keys.KeyIDs()
	if len(keyIDs) == 0 {
		return
	}
	var policy *votingPolicy
	if w.policy != nil {
		policy = w.policy.current.Load()
	}
	votesHash := registryDictHash(state.Votings)
	if changed || policy != w.currentPolicy || votesHash != w.votesHash || !now.Before(w.nextVote) {
		w.currentPolicy, w.votesHash = policy, votesHash
		w.nextVote = now.Add(20 * time.Second)
		if policy != nil && len(policy.rules) != 0 && !state.Votings.IsEmpty() {
			if err := w.vote(ctx, state, policy, keyIDs, now); err != nil {
				w.log.Warn().Err(err).Msg("registry vote processing failed")
			}
		}
	}

	if state.Legacy != nil && int64(update.master.GenUTime) < now.Unix()-60 {
		return
	}
	if now.Before(w.nextGC) && now.Before(w.nextSet) && (state.Legacy == nil || now.Before(w.nextLegacy)) {
		return
	}
	if err := w.maintain(ctx, state, update.master, keyIDs, now); err != nil {
		w.log.Debug().Err(err).Msg("registry maintenance failed")
	}
}

// Registry membership compares ordered UDP and QUIC endpoints independently of timestamps.
type endpoints struct {
	adnl, quic []adnladdr.Address
	reverse    bool
}

func addressEndpoints(addresses []adnladdr.Address) endpoints {
	var result endpoints
	for _, address := range addresses {
		switch address.(type) {
		case adnladdr.QUIC, *adnladdr.QUIC:
			result.quic = append(result.quic, address)
		case adnladdr.UDP, *adnladdr.UDP, adnladdr.UDP6, *adnladdr.UDP6:
			result.adnl = append(result.adnl, address)
		case adnladdr.Reverse, *adnladdr.Reverse:
			result.reverse = true
		}
	}
	return result
}

func equalEndpoint(a, b adnladdr.Address) bool {
	return adnladdr.IPValue(a).Equal(adnladdr.IPValue(b)) && adnladdr.PortValue(a) == adnladdr.PortValue(b)
}

func sameEndpoints(a, b *adnladdr.List) bool {
	x, y := addressEndpoints(a.Addresses), addressEndpoints(b.Addresses)
	return x.reverse == y.reverse &&
		slices.EqualFunc(x.quic, y.quic, equalEndpoint) &&
		slices.EqualFunc(x.adnl, y.adnl, equalEndpoint)
}

func (w *Watcher) updateAddresses(ctx context.Context, state *State, now time.Time) error {
	var errs []error
	for _, identity := range w.network.LocalRegistryIdentities() {
		pub := identity.Info.ID.(keys.PublicKeyED25519)
		id, err := tl.Hash(pub)
		if err != nil {
			return err
		}
		if until := w.addressRetry[[32]byte(id)]; now.Before(until) {
			if until.Before(w.nextAddresses) {
				w.nextAddresses = until
			}
			continue
		}
		value, err := state.Nodes.LoadValueByBytesKey(id)
		if errors.Is(err, cell.ErrNoSuchKeyInDict) {
			continue
		}
		if err != nil {
			return err
		}
		var node tlb.ValidatorRegistryNode
		if err = decodeSlice(value, &node); err != nil {
			continue
		}
		if int64(node.AllowUpdateADNLNodeAt) > now.Unix() {
			if allowed := time.Unix(int64(node.AllowUpdateADNLNodeAt), 0); allowed.Before(w.nextAddresses) {
				w.nextAddresses = allowed
			}
			continue
		}
		if node.ADNLNode != nil {
			stored, err := DecodeADNLNode([32]byte(id), node.ADNLNode)
			if err == nil && sameEndpoints(stored.AddrList, identity.Info.AddrList) {
				continue
			}
		}
		data, err := tl.Serialize(identity.Info, true)
		if err != nil {
			return err
		}
		if len(data) > 127 {
			errs = append(errs, fmt.Errorf("ADNL node %x exceeds 127 bytes", id))
			continue
		}
		nodeCell := cell.BeginCell().MustStoreSlice(data, uint(len(data)*8)).EndCell()
		request, err := tlb.ToCell(&tlb.ValidatorRegistryUpdateADNLNode{
			ADNLIDFull: pub.Key, ValidUntil: uint32(now.Unix()) + min(60, state.Config.NodeUpdatePeriod/2), NewADNLNode: nodeCell,
		})
		if err != nil {
			return err
		}
		if w.addressRetry == nil {
			w.addressRetry = make(map[[32]byte]time.Time)
		}
		w.addressRetry[[32]byte(id)] = now.Add(20 * time.Second)
		sig := identity.Sign(request.Hash())
		if err = w.sendSigned(ctx, state.Config.Address, request, sig); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func indexValidators(root *cell.Cell) (map[[32]byte]uint16, error) {
	var set tlb.ValidatorSetAny
	if err := decodeCell(root, &set); err != nil {
		return nil, err
	}
	entries, err := blockproof.TotalValidators(set)
	if err != nil {
		return nil, err
	}
	idx := make(map[[32]byte]uint16, len(entries))
	for i, v := range entries {
		hash, err := tl.Hash(keys.PublicKeyED25519{Key: v.PublicKey.Key})
		if err != nil {
			return nil, err
		}
		idx[[32]byte(hash)] = uint16(i)
	}
	return idx, nil
}

func (w *Watcher) vote(ctx context.Context, state *State, policy *votingPolicy, keyIDs [][32]byte, now time.Time) error {
	sets := make(map[cell.Hash]map[[32]byte]uint16)
	nextRetry := make(map[voteAttempt]time.Time)
	var errs []error
	for id, allowed := range policy.rules {
		prefix := cell.BeginCell().MustStoreSlice(id[:], 256).EndCell()
		root, err := state.Votings.ExtractPrefixSubdictRoot(prefix, true)
		if err != nil {
			return err
		}
		if root == nil {
			continue
		}
		err = root.AsDict(64).ForEachBorrowed(false, false, func(item cell.DictItemView) error {
			add, err := item.Key.LoadUInt(32)
			if err != nil {
				return err
			}
			remove, err := item.Key.LoadUInt(32)
			if err != nil {
				return err
			}
			if uint32(add)&^allowed.add != 0 || uint32(remove)&^allowed.remove != 0 {
				return nil
			}
			var ballot tlb.ValidatorRegistryVoting
			if err = decodeSlice(&item.Value, &ballot); err != nil {
				return nil
			}
			if int64(ballot.EndsAt) <= now.Unix() {
				return nil
			}
			hash := ballot.ValidatorSet.HashKey()
			members, ok := sets[hash]
			if !ok {
				members, err = indexValidators(ballot.ValidatorSet)
				if err != nil {
					return err
				}
				sets[hash] = members
			}
			bits, err := ballot.Votes.BeginParse()
			if err != nil {
				return err
			}
			for _, key := range keyIDs {
				idx, ok := members[key]
				if !ok {
					continue
				}
				if bits.BitsLeft() <= uint(idx) {
					continue
				}
				voted, err := bits.BitAt(uint(idx))
				if err != nil {
					return err
				}
				if voted != 0 {
					continue
				}
				attempt := voteAttempt{node: id, validator: key, add: uint32(add), remove: uint32(remove), created: ballot.CreatedLT}
				if until := w.voteRetry[attempt]; now.Before(until) {
					nextRetry[attempt] = until
					if until.Before(w.nextVote) {
						w.nextVote = until
					}
					continue
				}
				// A late configuration change revokes any signatures still pending for this pass.
				if w.policy.current.Load() != policy {
					return nil
				}
				req, err := tlb.ToCell(&tlb.ValidatorRegistryVote{
					ADNLID: id[:], RolesAdd: uint32(add), RolesRemove: uint32(remove),
					ValidatorIndex: idx, CreatedLT: ballot.CreatedLT, ValidUntil: uint32(now.Unix() + 60),
				})
				if err != nil {
					return err
				}
				nextRetry[attempt] = now.Add(20 * time.Second)
				sig, err := w.keys.Sign(key, req.Hash())
				if err == nil {
					err = w.sendSigned(ctx, state.Config.Address, req, sig)
				}
				if err != nil {
					errs = append(errs, err)
				}
			}
			return nil
		})
		if err != nil {
			errs = append(errs, err)
		}
	}
	w.voteRetry = nextRetry
	return errors.Join(errs...)
}

func (w *Watcher) maintain(ctx context.Context, state *State, mc *tlb.ShardStateUnsplit, ids [][32]byte, now time.Time) error {
	root, err := state.masterConfig.GetParam(tlb.ConfigParamCurrentValidators)
	if err != nil {
		return err
	}
	hash := root.HashKey()
	if hash != w.validatorsHash {
		members, err := indexValidators(root)
		if err != nil {
			return err
		}
		w.currentValidators, w.validatorsHash = members, hash
	}
	if state.Legacy != nil && w.legacyCollators != nil && !now.Before(w.nextLegacy) {
		w.nextLegacy = now.Add(time.Minute)
		if err := w.updateLegacyEntries(ctx, state, mc.Seqno, ids, now); err != nil {
			w.log.Warn().Err(err).Msg("legacy registry delegation update failed")
		}
	}

	active := false
	for _, id := range ids {
		if _, ok := w.currentValidators[id]; ok {
			active = true
			break
		}
	}
	// Each eligible validator takes one share of periodic maintenance traffic.
	if !active || rand.IntN(len(w.currentValidators)) != 0 {
		return nil
	}

	if state.Legacy != nil {
		last, err := state.lastKeyBlock(mc.Seqno)
		if err != nil {
			return err
		}
		if state.LastCleanup < last && !now.Before(w.nextGC) {
			w.nextGC = now.Add(time.Minute)
			return w.send(ctx, state.Config.Address, &tlb.ValidatorRegistryLegacyCleanup{})
		}
		return nil
	}

	if !now.Before(w.nextGC) && !state.VotingsGC.IsEmpty() {
		first, _, err := state.VotingsGC.LoadMinMax(false, false)
		if err != nil {
			return err
		}
		s, err := first.BeginParse()
		if err != nil {
			return err
		}
		ends, err := s.LoadUInt(32)
		if err != nil {
			return err
		}
		if int64(ends) < now.Unix() {
			w.nextGC = now.Add(time.Minute)
			body := &tlb.ValidatorRegistryGCVotings{Nonce: rand.Uint64()}
			if err = w.send(ctx, state.Config.Address, body); err != nil {
				return err
			}
		}
	}
	if !now.Before(w.nextSet) {
		seqno, err := state.lastKeyBlock(mc.Seqno)
		if err != nil {
			return err
		}
		if seqno != state.LastValidatorSetUpdate {
			w.nextSet = now.Add(time.Minute)
			body := &tlb.ValidatorRegistryUpdateValidatorSet{Nonce: rand.Uint64()}
			return w.send(ctx, state.Config.Address, body)
		}
	}
	return nil
}

func (w *Watcher) sendSigned(ctx context.Context, dest [32]byte, request *cell.Cell, signature []byte) error {
	if len(signature) != 64 {
		return errors.New("validator registry request requires a 64-byte signature")
	}
	body := &tlb.ValidatorRegistrySignedRequest{Signature: signature, Request: request}
	return w.send(ctx, dest, body)
}

func (w *Watcher) send(ctx context.Context, id [32]byte, request any) error {
	body, err := tlb.ToCell(request)
	if err != nil {
		return err
	}
	dest := address.NewAddress(0, 255, id[:])
	root, err := tlb.ToCell(&tlb.ExternalMessage{DstAddr: dest, Body: body})
	if err != nil {
		return err
	}
	return w.network.SendExternalMessage(ctx, root.ToBOC(), dest)
}
