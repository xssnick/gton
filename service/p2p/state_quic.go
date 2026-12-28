package p2p

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"
)

// Providers belong to one snapshot. The staging goroutine discovers providers
// while the import workers can reject a file whose root fails validation.
type snapshotQUICProviders struct {
	mu       sync.Mutex
	peers    []*overlayPeer
	rejected map[PeerID]bool
}

func (p *snapshotQUICProviders) remember(peer *overlayPeer) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.rejected[peer.id] {
		return
	}

	p.peers = slices.DeleteFunc(p.peers, func(old *overlayPeer) bool { return old.id == peer.id })
	p.peers = slices.Insert(p.peers, 0, peer)
	if len(p.peers) > persistentStatePeerProbeCandidates {
		p.peers = slices.Delete(p.peers, persistentStatePeerProbeCandidates, len(p.peers))
	}
}

func (p *snapshotQUICProviders) reject(id PeerID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.rejected == nil {
		p.rejected = make(map[PeerID]bool)
	}
	p.rejected[id] = true
	p.peers = slices.DeleteFunc(p.peers, func(peer *overlayPeer) bool { return peer.id == id })
}

func (p *snapshotQUICProviders) known() []*overlayPeer {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.peers)
}

func (p *snapshotQUICProviders) untried(peers []*overlayPeer, tried []*overlayPeer) []*overlayPeer {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.DeleteFunc(peers, func(peer *overlayPeer) bool {
		return p.rejected[peer.id] || slices.ContainsFunc(tried, func(old *overlayPeer) bool {
			return old.id == peer.id
		})
	})
}

func (d persistentStateSnapshotDownloader) downloadQUICStateFile(ctx context.Context, effectiveShard int64, chunkLimiter chan struct{}) (*stagedStateFile, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !d.sub.isActive() {
		return nil, errOverlayInactive
	}

	known := d.providers.known()
	// A validator roster may rotate during a transfer. A configured
	// acceptor must still satisfy its overlay's query cooldown.
	if d.sub.fastSync != nil {
		// The protected overlay keeps its alive-validator quorum only while a
		// public overlay can serve the snapshot instead, as selectValidator does.
		if d.sub.protectedQueriesRequireMinPeers() && !d.sub.fastSync.ready() {
			known = nil
		} else {
			known = slices.DeleteFunc(known, func(peer *overlayPeer) bool { return !d.sub.fastSync.validatorAlive(peer.id) })
		}
	} else if d.sub.spec.privatePeerRoster() {
		for i, peer := range known {
			if current := d.sub.peerByID(peer.id); current != nil {
				known[i] = current
			}
		}
		now := time.Now()
		known = slices.DeleteFunc(known, func(peer *overlayPeer) bool {
			return !slices.Contains(d.sub.spec.QueryAcceptors, peer.id) || !peer.queryReady(now, 0, 0)
		})
	}

	var knownErr error
	if len(known) > 0 {
		// Start with the last successful transfer. A healthy source needs only one size query.
		staged, err := d.tryQUICStatePeers(ctx, effectiveShard, chunkLimiter, known, 1)
		if err == nil || ctx.Err() != nil {
			return staged, err
		}
		knownErr = err
	}

	// A provider that served the header or a previous part may lack this
	// shard. Discover replacements only after the known sources were tried.
	peers := d.sub.queryCandidates(0, 0)
	if len(peers) == 0 {
		if knownErr != nil {
			// Let later parts use the same providers while discovery replenishes the roster.
			d.sub.startPeerDiscovery(ctx)
			return nil, knownErr
		}
		if err := d.sub.ensurePeers(ctx); err != nil {
			return nil, fmt.Errorf("bootstrap overlay peers: %w", err)
		}
		peers = d.sub.queryCandidates(0, 0)
	}
	peers = d.node.prioritizeStateSnapshotPeers(d.providers.untried(peers, known))
	staged, err := d.tryQUICStatePeers(ctx, effectiveShard, chunkLimiter, peers, persistentStatePeerProbeCandidates)
	if err != nil {
		if ctx.Err() != nil || errors.Is(err, errPersistentStateDownloadDiskBudget) {
			return nil, err
		}
		if errors.Is(knownErr, errPersistentStateDownloadDiskBudget) {
			return nil, knownErr
		}
		return nil, errors.Join(knownErr, err)
	}
	return staged, nil
}

func (d persistentStateSnapshotDownloader) tryQUICStatePeers(ctx context.Context, effectiveShard int64, chunkLimiter chan struct{}, peers []*overlayPeer, groupSize int) (*stagedStateFile, error) {
	var errs []error
	var diskErr error
	for group := range slices.Chunk(peers, groupSize) {
		results, failures := runPeerRequests(ctx, group, peerRequestOptions{
			parallelism:         len(group),
			collectAfterSuccess: persistentStatePeerProbeGrace,
		}, func(ctx context.Context, peer *overlayPeer) (*persistentStateCandidate, error) {
			return d.preparePersistentStateCandidate(ctx, peer, effectiveShard)
		})
		errs = append(errs, failures...)
		if len(results) == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			continue
		}

		candidates := make([]persistentStateCandidate, len(results))
		for i, res := range results {
			candidates[i] = *res.value
		}
		staged, err := d.downloadStagedFromCandidates(ctx, candidates, chunkLimiter)
		if err == nil {
			return staged, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if errors.Is(err, errPersistentStateDownloadDiskBudget) {
			diskErr = err
			continue
		}
		errs = append(errs, err)
	}
	if diskErr != nil {
		return nil, diskErr
	}
	return nil, errors.Join(append(errs, ErrStateNotAvailable)...)
}
