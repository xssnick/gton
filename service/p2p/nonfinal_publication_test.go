package p2p

import (
	"bytes"
	"testing"
	"time"

	"github.com/xssnick/gton/service/storage"

	tonnodeapi "github.com/xssnick/tonutils-go/adnl/node"
	"github.com/xssnick/tonutils-go/tl"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

// nonfinalPublicationRecorder is the non-final view as the p2p node sees it:
// every publication with the certificate kind it was made under.
type nonfinalPublicationRecorder struct {
	blocks []ton.BlockIDExt
	kinds  []storage.LiveBlockNonfinalKind
}

func (r *nonfinalPublicationRecorder) NonfinalBlockCacheEnabled() bool {
	return true
}

func (r *nonfinalPublicationRecorder) PublishNonfinalBlockArtifacts(artifacts storage.LiveBlockArtifacts, kind storage.LiveBlockNonfinalKind) error {
	r.blocks = append(r.blocks, artifacts.Block)
	r.kinds = append(r.kinds, kind)
	return nil
}

func (r *nonfinalPublicationRecorder) requireOnly(t *testing.T, block ton.BlockIDExt, kinds ...storage.LiveBlockNonfinalKind) {
	t.Helper()

	if len(r.kinds) != len(kinds) {
		t.Fatalf("non-final publications = %v of %d blocks, want kinds %v", r.kinds, len(r.blocks), kinds)
	}
	for i := range kinds {
		if !r.blocks[i].Equals(&block) || r.kinds[i] != kinds[i] {
			t.Fatalf("non-final publication %d = kind %d of %s, want kind %d of %s",
				i, r.kinds[i], storage.FormatBlockRef(r.blocks[i]), kinds[i], storage.FormatBlockRef(block))
		}
	}
}

func nonfinalPublicationTestNode(t *testing.T) (*Node, *nonfinalPublicationRecorder, *overlaySubscription, PeerID) {
	t.Helper()

	node := newTestNode(t)
	recorder := &nonfinalPublicationRecorder{}
	node.SetBlockCacheObserver(recorder)

	source := testPeerID("nonfinal-source")
	sub := testOverlaySubscription(&overlaySubscription{
		node: node,
		spec: overlaySpec{
			Name:         "custom.nonfinal",
			Kind:         overlayKindCustomFixed,
			ShortID:      []byte{0x01, 0x02, 0x03},
			BlockSenders: map[PeerID]struct{}{source: {}},
		},
		log: discardLogger(),
	})

	return node, recorder, sub, source
}

func nonfinalPublicationTestCandidate(t *testing.T, node *Node, sub *overlaySubscription, source PeerID, candidate DownloadedBlock) {
	t.Helper()

	msg := tonnodeapi.NewBlockCandidateBroadcast{ID: candidate.ID, Data: candidate.BlockBOC}
	payload, err := tl.Serialize(msg, true)
	if err != nil {
		t.Fatalf("serialize candidate broadcast: %v", err)
	}
	result, err := sub.classifyBroadcastPayload(
		nil,
		msg,
		newKnownIdentifiedBroadcastPayload(payload, bytes.Repeat([]byte{0x31}, 32)),
		DeliveryTwoStep,
		true,
		source,
	)
	if err != nil {
		t.Fatalf("classify candidate broadcast: %v", err)
	}
	if result.disposition != broadcastDispositionAccept {
		t.Fatal("candidate broadcast was not accepted")
	}
	node.acceptBroadcast(result.accepted)
}

func nonfinalPublicationTestFinality(block ton.BlockIDExt, final bool) BlockFinalityBroadcast {
	return BlockFinalityBroadcast{
		ID: block,
		SignatureSet: tonnodeapi.SignatureSetSimplex{
			Final:            final,
			CatchainSeqno:    7,
			ValidatorSetHash: 8,
			SessionID:        bytes.Repeat([]byte{0x44}, 32),
			Slot:             3,
			Candidate: ton.ConsensusCandidateHashDataOrdinary{
				Block:            block,
				CollatedFileHash: bytes.Repeat([]byte{0x45}, 32),
				Parent:           ton.ConsensusCandidateWithoutParents{},
			},
		},
	}
}

// An unsigned candidate is cached for the certificate that may follow and is
// never published to the non-final view: nothing vouches for the state its
// update names (reference add_cached_block_data).
func TestUnsignedCandidateBroadcastIsNotPublishedToNonfinalView(t *testing.T) {
	node, recorder, sub, source := nonfinalPublicationTestNode(t)
	candidate := testBlockFinalityCandidate(t, 501)

	nonfinalPublicationTestCandidate(t, node, sub, source, candidate)

	if len(recorder.kinds) != 0 {
		t.Fatalf("unsigned candidate was published to the non-final view under kinds %v", recorder.kinds)
	}

	key := newBlockIDFullKey(candidate.ID)
	node.blockFinalityCache.mu.Lock()
	_, cachedForFinality := node.blockFinalityCache.candidates[key]
	node.blockFinalityCache.mu.Unlock()
	if !cachedForFinality {
		t.Fatal("candidate is not cached for its certificate")
	}
	node.shardCandidateCache.mu.Lock()
	_, cachedForDescription := node.shardCandidateCache.candidates[key]
	node.shardCandidateCache.mu.Unlock()
	if !cachedForDescription {
		t.Fatal("candidate is not cached for its shard description")
	}
}

// The consensus overlay's own candidates are unsigned as well: the trusted
// source says who sent the bytes, not that anyone validated them.
func TestTrustedConsensusCandidateIsNotPublishedToNonfinalView(t *testing.T) {
	node, recorder, _, _ := nonfinalPublicationTestNode(t)
	candidate := testBlockFinalityCandidate(t, 502)

	node.BlockBroadcasts().cacheTrustedCandidate(preparedTrustedCandidate(t, candidate))

	if len(recorder.kinds) != 0 {
		t.Fatalf("unsigned consensus candidate was published to the non-final view under kinds %v", recorder.kinds)
	}
}

// The candidate reaches the view when a verified certificate is assembled for
// it, under the kind of that certificate: final signatures list the block, a
// notarization publishes its state unlisted.
func TestCandidateIsPublishedToNonfinalViewWithItsCertificate(t *testing.T) {
	for _, test := range []struct {
		name  string
		final bool
		kind  storage.LiveBlockNonfinalKind
	}{
		{"final signatures", true, storage.LiveBlockNonfinalSigned},
		{"notarization", false, storage.LiveBlockNonfinalNotarized},
	} {
		t.Run(test.name+" after the candidate", func(t *testing.T) {
			node, recorder, sub, source := nonfinalPublicationTestNode(t)
			candidate := testBlockFinalityCandidate(t, 503)

			nonfinalPublicationTestCandidate(t, node, sub, source, candidate)
			if len(recorder.kinds) != 0 {
				t.Fatalf("candidate was published before its certificate under kinds %v", recorder.kinds)
			}

			if err := sub.handleOverlayBroadcast(nil, nonfinalPublicationTestFinality(candidate.ID, test.final), DeliverySimple, true, source); err != nil {
				t.Fatalf("handle block finality broadcast: %v", err)
			}
			recorder.requireOnly(t, candidate.ID, test.kind)
		})

		t.Run(test.name+" before the trusted candidate", func(t *testing.T) {
			node, recorder, _, _ := nonfinalPublicationTestNode(t)
			candidate := testBlockFinalityCandidate(t, 504)
			finality := testShardBlockFinality(candidate.ID)
			finality.notarizedOnly = !test.final
			if blocks, err := node.blockFinalityCache.StoreFinality(finality, time.Now()); err != nil || len(blocks) != 0 {
				t.Fatalf("prime finality cache: blocks=%d err=%v", len(blocks), err)
			}

			node.BlockBroadcasts().cacheTrustedCandidate(preparedTrustedCandidate(t, candidate))
			recorder.requireOnly(t, candidate.ID, test.kind)
		})
	}
}

// Final signatures arriving for a block already published on its notarization
// publish it again as signed, so the view can list it.
func TestNotarizedBlockIsPublishedAsSignedOnceFinalSignaturesArrive(t *testing.T) {
	node, recorder, sub, source := nonfinalPublicationTestNode(t)
	candidate := testBlockFinalityCandidate(t, 505)

	nonfinalPublicationTestCandidate(t, node, sub, source, candidate)
	if err := sub.handleOverlayBroadcast(nil, nonfinalPublicationTestFinality(candidate.ID, false), DeliverySimple, true, source); err != nil {
		t.Fatalf("handle notarization broadcast: %v", err)
	}
	recorder.requireOnly(t, candidate.ID, storage.LiveBlockNonfinalNotarized)

	if err := sub.handleOverlayBroadcast(nil, nonfinalPublicationTestFinality(candidate.ID, true), DeliverySimple, true, source); err != nil {
		t.Fatalf("handle final signatures broadcast: %v", err)
	}
	recorder.requireOnly(t, candidate.ID, storage.LiveBlockNonfinalNotarized, storage.LiveBlockNonfinalSigned)
}

// An ancestor that a later final certificate finalizes without signing it may
// be known only as an unsigned candidate, its own approve signatures lost on
// the way. The proof link of a signature-verified shard top description binds
// that candidate to a finally signed descendant, so the pair is published
// unlisted, in either arrival order: the state of the descendant is built on
// it. Neither half alone vouches for a state.
func TestDescriptionCoveredCandidateIsPublishedToNonfinalViewAsNotarized(t *testing.T) {
	fixture := func(t *testing.T, seqno uint32) (DownloadedBlock, []ShardDescriptionProof) {
		t.Helper()

		ancestor := testBlockFinalityCandidate(t, seqno)
		proof := testBlockProofCell(t, ancestor.ID, nil)

		return ancestor, []ShardDescriptionProof{{
			Block:    ancestor.ID,
			Proof:    proof,
			ProofBOC: proof.ToBOCWithOptions(cell.BOCSerializeOptions{WithCRC32C: false}),
		}}
	}
	requireAssembled := func(t *testing.T, node *Node, ancestor DownloadedBlock) {
		t.Helper()

		if !node.shardBroadcastCache.HasBlock(ancestor.ID) {
			t.Fatal("the candidate and its proof link were not assembled into the hot shard cache")
		}
	}

	t.Run("the candidate, then its proof link", func(t *testing.T) {
		node, recorder, sub, source := nonfinalPublicationTestNode(t)
		ancestor, proofs := fixture(t, 506)

		nonfinalPublicationTestCandidate(t, node, sub, source, ancestor)
		if len(recorder.kinds) != 0 {
			t.Fatalf("candidate was published before its proof link under kinds %v", recorder.kinds)
		}

		node.RememberShardDescriptionProofs(proofs)
		requireAssembled(t, node, ancestor)
		recorder.requireOnly(t, ancestor.ID, storage.LiveBlockNonfinalNotarized)
	})

	t.Run("the proof link, then its candidate", func(t *testing.T) {
		node, recorder, sub, source := nonfinalPublicationTestNode(t)
		ancestor, proofs := fixture(t, 507)

		node.RememberShardDescriptionProofs(proofs)
		if len(recorder.kinds) != 0 {
			t.Fatalf("proof link was published before its candidate under kinds %v", recorder.kinds)
		}

		nonfinalPublicationTestCandidate(t, node, sub, source, ancestor)
		requireAssembled(t, node, ancestor)
		recorder.requireOnly(t, ancestor.ID, storage.LiveBlockNonfinalNotarized)
	})

	t.Run("the candidate alone", func(t *testing.T) {
		node, recorder, sub, source := nonfinalPublicationTestNode(t)
		ancestor, _ := fixture(t, 508)
		_, otherProofs := fixture(t, 509)

		nonfinalPublicationTestCandidate(t, node, sub, source, ancestor)
		// A proof link of another block does not cover this candidate.
		node.RememberShardDescriptionProofs(otherProofs)
		if len(recorder.kinds) != 0 {
			t.Fatalf("candidate without its proof link was published under kinds %v", recorder.kinds)
		}
	})

	t.Run("the proof link alone", func(t *testing.T) {
		node, recorder, _, _ := nonfinalPublicationTestNode(t)
		_, proofs := fixture(t, 510)

		node.RememberShardDescriptionProofs(proofs)
		if len(recorder.kinds) != 0 {
			t.Fatalf("proof link without its candidate was published under kinds %v", recorder.kinds)
		}
	})
}
