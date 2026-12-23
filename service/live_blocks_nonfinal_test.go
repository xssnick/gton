package service

import (
	"context"
	"testing"

	"github.com/xssnick/gton/service/blocksync"
	"github.com/xssnick/gton/service/storage"

	"github.com/rs/zerolog"
)

// A block accepted on its notarization alone is an ancestor a later final
// certificate finalized. Its state must reach the live view, because consensus
// reads it back before the masterchain commit and the state of the finally
// signed block is built on it, but only under the notarized kind, which the
// pending listing does not carry.
func TestProcessInternalNotarizedShardBlockPublishesUnlistedNonfinalState(t *testing.T) {
	downloaded := testBroadcastShardBlock(t, 403)
	downloaded.NotarizedOnly = true
	publisher := &internalNonfinalPublisher{}
	coordinator := &SyncCoordinator{
		log:               zerolog.Nop(),
		liveState:         publisher,
		shardPrepareQueue: make(chan shardPrepareRequest, 1),
	}

	err := coordinator.processSyncedBlock(context.Background(), blocksync.SyncedBlock{
		Downloaded: *downloaded,
		Internal:   true,
	})
	if err != nil {
		t.Fatalf("process internal notarized shard block: %v", err)
	}
	if len(publisher.artifacts) != 1 {
		t.Fatalf("non-final publications = %d, want 1", len(publisher.artifacts))
	}
	got := publisher.artifacts[0]
	if !got.Block.Equals(&downloaded.ID) || got.Root != downloaded.Block || got.StateUpdate != downloaded.StateUpdate {
		t.Fatalf("published non-final artifact does not preserve the verified block: %+v", got)
	}
	if len(publisher.kinds) != 1 || publisher.kinds[0] != storage.LiveBlockNonfinalNotarized {
		t.Fatalf("non-final publication kinds = %v, want notarized", publisher.kinds)
	}
}

// A shard block from the network is published by the p2p ingress, which is
// where its certificate was verified. The sync coordinator publishes only what
// local acceptance handed it.
func TestProcessBroadcastShardBlockLeavesNonfinalPublicationToIngress(t *testing.T) {
	downloaded := testBroadcastShardBlock(t, 404)
	publisher := &internalNonfinalPublisher{}
	coordinator := &SyncCoordinator{
		log:               zerolog.Nop(),
		liveState:         publisher,
		shardPrepareQueue: make(chan shardPrepareRequest, 1),
	}

	err := coordinator.processSyncedBlock(context.Background(), blocksync.SyncedBlock{
		Downloaded: *downloaded,
	})
	if err != nil {
		t.Fatalf("process broadcast shard block: %v", err)
	}
	if len(publisher.kinds) != 0 {
		t.Fatalf("non-final publication kinds = %v, want none", publisher.kinds)
	}
}
