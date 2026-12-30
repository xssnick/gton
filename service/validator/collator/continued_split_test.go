package collator

import (
	"bytes"
	"context"
	"testing"

	"github.com/xssnick/tonutils-go/address"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"

	"github.com/xssnick/gton/service/validator/groups"
	"github.com/xssnick/gton/service/validator/msgpool"
)

// TestContinuedSplitReadsPredecessorQueue opens a window on the first child
// block after a split while the masterchain still registers the parent. Our own
// half of the queue has to come from the child block: the parent misses what the
// child enqueued and repeats what the child inherited. The parent still supplies
// the messages the sibling half holds for us.
func TestContinuedSplitReadsPredecessorQueue(t *testing.T) {
	tests := []struct {
		name           string
		siblingMessage bool
		wantMessages   int
	}{
		{name: "own half only", wantMessages: 2},
		{name: "with a sibling message", siblingMessage: true, wantMessages: 3},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			childRequest, childCandidate := continuedSplitFixture(t, test.siblingMessage)
			target := targetShardIdent(childRequest.Shard)
			parentSource := blockShardIdent(childRequest.Previous.ID)
			child := previousFromCandidate(t, childCandidate)

			pool := msgpool.New(msgpool.Config{})
			t.Cleanup(pool.Close)
			if err := pool.Internals().ReconcileDestinations([]msgpool.ShardIdent{target}); err != nil {
				t.Fatal(err)
			}
			acquisition := &LocalAcquisition{messages: pool}
			parentView, err := localViewFromPrevious(childRequest.Previous, true, true)
			if err != nil {
				t.Fatal(err)
			}
			registered := map[msgpool.ShardIdent]*localNeighborView{parentSource: parentView}
			if err = prepareShardNeighborQueues(target, childRequest.Neighbors[:1], registered, false); err != nil {
				t.Fatal(err)
			}
			views := effectiveShardMessageViews(target, []PreviousBlock{child}, registered)
			branch := openLocalTestBranch(t, pool, target)

			// The first slot of the window has no candidate lineage of its own.
			cut, err := acquisition.cutCommittedViews(branch, target, views, nil, nil, true, &prewarmHints{})
			if err != nil {
				t.Fatal(err)
			}
			if len(cut.Messages) != test.wantMessages || cut.More {
				t.Fatalf("first slot cut = %d messages (more=%v), want all %d",
					len(cut.Messages), cut.More, test.wantMessages)
			}

			next := childRequest
			next.Previous = child
			next.Internals = cut
			next.StorageStats = childCandidate.StorageStats
			next.Header.GenUtime++
			next.Header.GenUtimeMS = uint64(next.Header.GenUtime) * 1000
			next.Externals = nil
			next.FullCollatedProofs = &localFullProofProvider{proofViews: registered, messageViews: views}
			nextCandidate, err := testBuilder().BuildShard(context.Background(), next)
			if err != nil {
				t.Fatalf("build on the child block: %v", err)
			}
			if nextCandidate.Stats.InternalsImported != uint32(test.wantMessages) {
				t.Fatalf("imported %d messages, want %d", nextCandidate.Stats.InternalsImported, test.wantMessages)
			}
			verifySerializedFullCollatedCandidate(t, next, nextCandidate)

			// The second slot stands on a candidate rooted at the child block.
			tip := [32]byte{0x77}
			if err = branch.AddCandidate(msgpool.CandidateRequest{
				ID:    tip,
				Seqno: child.ID.SeqNo + 1,
				Base:  candidateSources([]PreviousBlock{child}),
				Delta: &msgpool.InternalsDelta{},
			}); err != nil {
				t.Fatal(err)
			}
			cut, err = acquisition.cutCommittedViews(
				branch, target, views, []PreviousBlock{child}, &tip, true, &prewarmHints{},
			)
			if err != nil {
				t.Fatal(err)
			}
			if len(cut.Messages) != test.wantMessages {
				t.Fatalf("second slot cut = %d messages, want %d", len(cut.Messages), test.wantMessages)
			}
			if err = validateInternalInputs(cut.Messages); err != nil {
				t.Fatalf("second slot input: %v", err)
			}
		})
	}
}

// continuedSplitFixture builds a before-split parent with one undelivered
// message inside the left half, optionally one more from the right half to the
// left, and the left child block, which enqueues a further message to its own
// shard. It returns the request the child was built from and the child.
func continuedSplitFixture(t *testing.T, siblingMessage bool) (ShardRequest, *Candidate) {
	t.Helper()

	request := emptyCandidateRequest(t)
	parentSource := blockShardIdent(request.Previous.ID)
	fee := tlb.FromNanoTONU(100_000)
	account := func(fill byte) *address.Address {
		return address.NewAddress(0, 0, bytes.Repeat([]byte{fill}, 32))
	}
	queued := uint64(0)
	enqueue := func(from, to byte, lt uint64) {
		message, value := queuedInternal(t, account(from), account(to), lt,
			request.Header.GenUtime-1, fee, fee, 0, parentSource)
		request.Previous.State = stateWithQueueMessage(t, request.Previous.State, message.Key, value)
		queued++
	}
	enqueue(0x21, 0x31, requestStartLT(t, request)-20)
	if siblingMessage {
		enqueue(0xa1, 0x32, requestStartLT(t, request)-10)
	}
	request.Previous.OutQueueSize = &queued

	sender := account(0x41)
	outbound, err := tlb.ToCell(&tlb.InternalMessage{
		IHRDisabled: true,
		SrcAddr:     address.NewAddressNone(),
		DstAddr:     account(0x51),
		Amount:      tlb.FromNanoTONU(1_000_000_000),
		Body:        cell.BeginCell().EndCell(),
	})
	if err != nil {
		t.Fatal(err)
	}
	request.Previous.State = stateWithAccounts(t, request.Previous.State,
		activeContracts(t, request.Header.GenUtime, activeContract{
			address: sender,
			code:    externalSendCode(t, outbound),
			balance: 100_000_000_000,
		}))
	external, err := tlb.ToCell(&tlb.ExternalMessage{DstAddr: sender, Body: cell.BeginCell().EndCell()})
	if err != nil {
		t.Fatal(err)
	}

	// An incomplete inbound window keeps every queued message where it is.
	request.Internals = &msgpool.Cut{More: true}
	session := &request.Masterchain.Groups.Active[0]
	session.Registered[0].FSM = groups.ShardFSM{
		Kind:     groups.ShardFSMSplit,
		UTime:    request.Header.GenUtime,
		Interval: 10,
	}
	request.BeforeSplit = true
	parentCandidate, err := testBuilder().BuildShard(context.Background(), request)
	if err != nil {
		t.Fatalf("build before-split parent: %v", err)
	}
	parent := previousFromCandidate(t, parentCandidate)

	childRequest := request
	childRequest.Shard = groups.ShardID{
		Workchain: request.Shard.Workchain,
		Shard:     mustPredecessorChild(t, request.Shard.Shard, true),
	}
	childRequest.Previous = parent
	childRequest.BeforeSplit = false
	childRequest.Externals = []ExternalInput{externalInput(t, external)}
	childRequest.StorageStats = parentCandidate.StorageStats
	childRequest.Header.GenUtime++
	childRequest.Header.GenUtimeMS = uint64(childRequest.Header.GenUtime) * 1000
	childRequest.Masterchain.Config.capabilities |= capFullCollatedData
	childRequest.Masterchain.Groups.Active = []groups.Session{{
		Shard:            childRequest.Shard,
		CatchainSeqno:    session.CatchainSeqno,
		ValidatorSetHash: session.ValidatorSetHash,
		Genesis:          []ton.BlockIDExt{*parent.ID.Copy()},
		Registered: []groups.ShardDescription{{
			Shard:       request.Shard,
			Block:       *parent.ID.Copy(),
			BeforeSplit: true,
		}},
	}}
	attachFullCollatedTestNeighbors(t, &childRequest)

	childCandidate, err := testBuilder().BuildShard(context.Background(), childRequest)
	if err != nil {
		t.Fatalf("build first child block: %v", err)
	}
	verifySerializedFullCollatedCandidate(t, childRequest, childCandidate)

	return childRequest, childCandidate
}
