package collator

import (
	"bytes"
	"errors"
	"testing"

	"github.com/xssnick/tonutils-go/address"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm/cell"

	"github.com/xssnick/gton/service/validator/msgpool"
)

type prunedQueuedEnvelopeCase struct {
	name   string
	pruned *cell.Cell
	reject bool
}

type prunedDispatchCase struct {
	name     string
	dequeued *cell.Cell
	added    *cell.Cell
	reject   bool
}

// The reference opens the StateInit and the body of every message that enters or
// leaves the queue, on the cells of the proven state itself.
func TestSemanticOutQueueRejectsPrunedQueuedMessageCells(t *testing.T) {
	stateInit := &tlb.StateInit{
		Code: cell.BeginCell().MustStoreUInt(1, 256).EndCell(),
		Data: cell.BeginCell().MustStoreUInt(2, 256).EndCell(),
	}
	stateInitRoot, err := tlb.ToCell(stateInit)
	if err != nil {
		t.Fatal(err)
	}
	bodyChild := cell.BeginCell().MustStoreUInt(3, 256).EndCell()
	body := cell.BeginCell().MustStoreUInt(4, 256).MustStoreRef(bodyChild).EndCell()
	builder := cell.BeginCell()
	if err = tlb.StoreMessageWithLayout(builder, &tlb.Message{MsgType: tlb.MsgTypeInternal, Msg: &tlb.InternalMessage{
		IHRDisabled: true,
		SrcAddr:     address.NewAddress(0, 0, bytes.Repeat([]byte{0x11}, 32)),
		DstAddr:     address.NewAddress(0, 0, bytes.Repeat([]byte{0x22}, 32)),
		Amount:      tlb.FromNanoTONU(1_000_000),
		FwdFee:      tlb.FromNanoTONU(1_000),
		CreatedLT:   4_000,
		CreatedAt:   1_900_000_000,
		StateInit:   stateInit,
		Body:        body,
	}}, tlb.MessageLayout{StateInitInRef: true, BodyInRef: true}); err != nil {
		t.Fatal(err)
	}
	envelope := outQueueDeltaEnvelope(t, tlb.MsgEnvelope{
		CurAddr:         tlb.IntermediateAddress{Type: tlb.IntermediateAddressRegular, UseDestBits: 96},
		NextAddr:        tlb.IntermediateAddress{Type: tlb.IntermediateAddressRegular, UseDestBits: 96},
		FwdFeeRemaining: tlb.FromNanoTONU(1_000),
		Msg:             builder.EndCell(),
	})
	key := msgpool.MakeQueueKey(envelope.next, envelope.message.HashKey())

	for _, test := range []prunedQueuedEnvelopeCase{
		{name: "complete"},
		// Cells below the body root and the StateInit fields stay opaque.
		{name: "body child", pruned: bodyChild},
		{name: "state init code", pruned: stateInit.Code},
		{name: "state init", pruned: stateInitRoot, reject: true},
		{name: "body", pruned: body, reject: true},
	} {
		for _, tag := range []uint8{semanticOutDequeueShort, semanticOutDequeue} {
			t.Run(test.name, func(t *testing.T) {
				capabilities := uint64(0)
				if tag == semanticOutDequeueShort {
					capabilities = capShortDequeue
				}
				validation := newOutQueueDeltaValidation(t, semanticOutQueueDeltaCase{
					capabilities: capabilities,
					old:          map[msgpool.QueueKey]*cell.Cell{key: outQueueDeltaValue(t, envelope, 4_000)},
					out:          []semanticOutDescriptorEntry{outQueueDeltaDescriptor(tag, envelope)},
				})
				validation.old.OutQueue.AugmentedDictionary = withoutProvenCell(
					t, validation.old.OutQueue.AugmentedDictionary, test.pruned, 352, tlb.AugOutMsgQueue{},
				)
				// A full dequeue descriptor leaves the block's complete copy in the cache.
				if tag == semanticOutDequeue {
					if _, err := validation.replay.envelopes.parse(envelope.root); err != nil {
						t.Fatal(err)
					}
				}

				assertPrunedVerdict(t, verifyOutQueueDelta(validation), test.reject)
			})
		}
	}
}

func TestSemanticDispatchRejectsPrunedQueuedMessageCells(t *testing.T) {
	accountID := [32]byte{0x11}
	old := makeDispatchQueue(t, dispatchFixtureAccount{accountID: accountID, bodyInRef: true, lts: []uint64{10, 20}})
	next := makeDispatchQueue(t, dispatchFixtureAccount{accountID: accountID, bodyInRef: true, lts: []uint64{20, 30}})
	outQueue, err := tlb.NewOutMsgQueueAugDict()
	if err != nil {
		t.Fatal(err)
	}

	removed := queuedDispatchEnvelope(t, old, accountID, 10)
	added := queuedDispatchEnvelope(t, next, accountID, 30)
	emitted, emittedLT := removed.value, uint64(10_010)
	emitted.EmittedLT = &emittedLT
	delivered := outQueueDeltaEnvelope(t, emitted)

	for _, test := range []prunedDispatchCase{
		{name: "complete"},
		{name: "dequeued envelope", dequeued: removed.root, reject: true},
		{name: "dequeued message", dequeued: removed.message, reject: true},
		{name: "dequeued body", dequeued: queuedMessageBody(t, removed), reject: true},
		{name: "added body", added: queuedMessageBody(t, added), reject: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := &semanticDispatchBatchFixture{
				old: &tlb.DispatchQueueAugDict{AugmentedDictionary: withoutProvenCell(
					t, old.AugmentedDictionary, test.dequeued, 256, tlb.AugDispatchQueue{})},
				candidate: &tlb.DispatchQueueAugDict{AugmentedDictionary: withoutProvenCell(
					t, next.AugmentedDictionary, test.added, 256, tlb.AugDispatchQueue{})},
				outQueue: outQueue,
				in: []semanticInDescriptorEntry{{hash: delivered.message.HashKey(), descriptor: &semanticInDescriptor{
					tag: semanticInDeferredFinal, message: delivered.message, envelope: delivered,
				}}},
				out: []semanticOutDescriptorEntry{{hash: added.message.HashKey(), descriptor: &semanticOutDescriptor{
					tag: semanticOutNewDeferred, message: added.message, envelope: added,
				}}},
			}

			assertPrunedVerdict(t, fixture.validation().applyDispatchChanges(), test.reject)
		})
	}
}

func assertPrunedVerdict(t *testing.T, err error, reject bool) {
	t.Helper()

	if !reject && err != nil {
		t.Fatalf("proof with every required cell = %v", err)
	}
	if reject && !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("pruned queued message = %v, want ErrInvalidInput", err)
	}
}

// withoutProvenCell reopens the dictionary from a proof that prunes only the
// given cell.
func withoutProvenCell(
	t *testing.T,
	dict *cell.AugmentedDictionary,
	pruned *cell.Cell,
	keyBits uint,
	augmentation cell.Augmentation,
) *cell.AugmentedDictionary {
	t.Helper()

	root := dict.RootCell()
	proof, err := root.CreateHashUsageProof(func(hash cell.Hash) bool {
		return pruned == nil || hash != pruned.HashKey()
	})
	if err != nil {
		t.Fatal(err)
	}
	proven, err := cell.UnwrapProofVirtualized(proof, root.Hash())
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := proven.MustBeginParse().ToAugDictWithAugmentation(keyBits, augmentation)
	if err != nil {
		t.Fatal(err)
	}
	return reopened
}

func queuedDispatchEnvelope(t *testing.T, queue *tlb.DispatchQueueAugDict, accountID [32]byte, lt uint64) *semanticEnvelope {
	t.Helper()

	account, err := loadAccountDispatchQueue(queue, accountID)
	if err != nil {
		t.Fatal(err)
	}
	value, err := account.Messages.LoadValueByUintKey(lt)
	if err != nil {
		t.Fatal(err)
	}
	var enqueued tlb.EnqueuedMsg
	if err = loadExactSlice(&enqueued, value); err != nil {
		t.Fatal(err)
	}
	envelope, err := parseSemanticEnvelope(enqueued.Msg)
	if err != nil {
		t.Fatal(err)
	}
	return envelope
}

func queuedMessageBody(t *testing.T, envelope *semanticEnvelope) *cell.Cell {
	t.Helper()

	body, err := envelope.message.MustBeginParse().PreloadRefCell()
	if err != nil {
		t.Fatal(err)
	}
	return body
}
