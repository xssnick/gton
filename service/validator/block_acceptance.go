package validator

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"

	"github.com/rs/zerolog"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"

	"github.com/xssnick/gton/service/blockproof"
	"github.com/xssnick/gton/service/p2p"
	"github.com/xssnick/gton/service/storage"
	"github.com/xssnick/gton/service/validator/collator"
	"github.com/xssnick/gton/service/validator/groups"
	"github.com/xssnick/gton/service/validator/simplex"
)

const acceptedBlockKind = "tonNode.blockFinalityBroadcast"

// BlockAccepter turns a Simplex certificate into the proof representation
// consumed by the node's ordinary block pipeline.
type BlockAccepter struct {
	shard            groups.ShardID
	sessionID        [32]byte
	catchainSeqno    uint32
	validatorSetHash uint32
	validatorIDs     [][32]byte
	validators       *blockproof.PreparedValidatorSet
	// binding is the (session id, validator roster) pair this accepter will
	// honour a certificate seal for. It is the only non-vacuous cross-check
	// between the consensus engine's roster and this accepter's: the
	// validatorSetHash comparison in blockproof.CheckPreparedSignatureWeight
	// compares the accepter's roster against itself, because
	// signatureSet stamps a.validatorSetHash onto the set it builds.
	binding        simplex.CertificateBinding
	localValidator *ValidatorIdentity
	node           LocalSessionNode
	publisher      BlockPublisher
	shardTops      *collator.ShardTopInbox
	log            zerolog.Logger
}

type BlockAccepterOptions struct {
	Config    SessionConfig
	Node      LocalSessionNode
	Publisher BlockPublisher
	ShardTops *collator.ShardTopInbox
	Logger    zerolog.Logger
}

type preparedBlockAcceptance struct {
	accepter       *BlockAccepter
	resolveView    BlockAcceptanceViewResolver
	block          p2p.DownloadedBlock
	link           acceptedProofLink
	signatures     *blockproof.ValidatorSignatureSet
	signaturesCell *cell.Cell
	state          *ChainState
	final          bool
	public         bool
	published      bool
}

type acceptedValidatorSetLoader struct {
	name string
	load func() (*tlb.ValidatorSetAny, error)
}

// NewBlockAccepter prepares the fixed validator roster used to authenticate
// every acceptance certificate in one session.
func NewBlockAccepter(options BlockAccepterOptions) (*BlockAccepter, error) {
	if options.Node == nil {
		return nil, errors.New("validator block acceptance: node is required")
	}
	config := options.Config
	// The address mapping is shared with groups.ValidatorSetHash: the hash
	// comparison below is only meaningful while both sides build the roster the
	// same way. The short ids are derived rather than taken from
	// Validator.PublicKeyHash because they become ton.Signature.NodeIDShort, and
	// hand-built rosters may leave that field zero.
	validatorAddrs := groups.ValidatorAddrs(config.Validators)
	validatorIDs := make([][32]byte, len(config.Validators))
	for i := range config.Validators {
		validator := &config.Validators[i]

		validatorID, err := groups.PublicKeyHash(validator.PublicKey)
		if err != nil {
			return nil, fmt.Errorf("validator block acceptance: hash validator %d public key: %w", i, err)
		}
		validatorIDs[i] = validatorID
	}

	validators, err := blockproof.PrepareValidatorSet(config.CatchainSeqno, validatorAddrs)
	if err != nil {
		return nil, fmt.Errorf("validator block acceptance: prepare validator set: %w", err)
	}
	if validators.Hash() != config.ValidatorSetHash {
		return nil, fmt.Errorf(
			"validator block acceptance: validator set hash mismatch: configured=%08x calculated=%08x",
			config.ValidatorSetHash,
			validators.Hash(),
		)
	}
	binding, err := simplex.NewCertificateBinding(config.SessionID, runtimeValidators(config.Validators))
	if err != nil {
		return nil, fmt.Errorf("validator block acceptance: derive certificate binding: %w", err)
	}

	return &BlockAccepter{
		shard:            config.Shard,
		sessionID:        config.SessionID,
		catchainSeqno:    config.CatchainSeqno,
		validatorSetHash: config.ValidatorSetHash,
		validatorIDs:     validatorIDs,
		validators:       validators,
		binding:          binding,
		localValidator:   config.Identity.Validator,
		node:             options.Node,
		publisher:        options.Publisher,
		shardTops:        options.ShardTops,
		log:              options.Logger,
	}, nil
}

// Submit hands the prepared block to local ingress and the live view before
// publishing it. The node submission is asynchronous, so a retry repeats local
// ingress but never the network publication.
func (p *preparedBlockAcceptance) Submit(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	a := p.accepter
	a.node.SubmitBlockLocally(p.block)
	a.publishAcceptedState(p)
	if !p.published && a.publisher != nil {
		a.publisher.PublishAcceptedBlock(AcceptedBlockPublication{
			SessionID:  a.sessionID,
			Block:      p.block,
			Signatures: p.signatures,
			Public:     p.public,
		})
	}
	p.published = true

	return nil
}

// Describe runs after the handoff succeeds. It retains only the proof link,
// header, metadata and final signatures while waiting on the node, so a pending
// shard description does not pin the candidate payload or its full state.
func (p *preparedBlockAcceptance) Describe(ctx context.Context) error {
	p.block = p2p.DownloadedBlock{}
	p.state = nil
	p.signatures = nil

	if err := ctx.Err(); err != nil {
		return err
	}
	if p.accepter.shard.IsMasterchain() || !p.final {
		return nil
	}

	return p.accepter.buildShardTopDescription(ctx, p.resolveView, p)
}

// publishAcceptedState hands the accepted block and the state this session
// computed for it to the live view, so a reader that needs either does not wait
// for a database commit it has no reason to wait for.
//
// WHAT IS PUBLISHED, and why each part is needed by a reader that is polling for
// it today:
//   - the state tree, BY REFERENCE — the tip of the ChainState the resolver
//     already holds. loadChainTip and the collator's readPrevious both need it,
//     and passing the very cell keeps the one materialization chain_state.go
//     compares parents by.
//   - the block root and BOC — loadChainTip needs the BOC (ChainTip.BlockBOC)
//     and the collator needs the root. WaitBlockArtifacts does not even check the
//     BOC, so publishing the state alone would report "ready" to a reader that
//     then fails.
//   - the proof link — loadAcceptedProofLink reads it for the NEXT block's shard
//     top description, and that read is the other half of the acceptance retry
//     loop. The bytes are the ones just submitted, so what the store will hold
//     later is byte-identical.
//   - the state update — the live view indexes the cells it created when a block
//     built on this one is published without a resident state of its own.
//
// The publication is also what advances the validator's internal-message pool
// (liveview.Store.ObserveAcceptedBlockStates, Service.onAcceptedBlockState): the
// pool mirrors this shard's out-queue for its neighbours, and until this it moved
// only on the node's applied-block hook, about a second after acceptance under
// load. The observer runs on this goroutine after the state is installed, so the
// pool never names a source position whose state the live view cannot serve, and
// the later apply of the same block leaves the out-queue mirror as it is. Its
// cost is the applied hook's own bookkeeping (~0.4 ms for a 250-message block on
// the delta path).
//
// This full-state publication excludes masterchain blocks and replayed blocks
// without a retained state. Local shard ingress separately publishes bounded,
// transient block/proof artifacts even without a state, so the next shard-top
// description can resolve its proof chain before masterchain registration.
//
// A failure here — and equally a restart that loses the publication — is logged
// and swallowed, because the publication is a latency improvement over a path that
// still exists: a reader that does not find the block in the live view waits for
// the ordinary apply exactly as it did before.
//
// WHAT MAKES THAT SAFE is the quorum certificate, not local durability. At this
// instant the block is NOT durable here: the candidate wire went to the store
// through storeAsync, this call runs before PublishAcceptedBlock below, and
// finalizeInner's awaitStorageWrite(MarkFinalized) is later still. What is already
// true is that 2/3 of weight voted to notarize this candidate, and each of those
// votes was gated on that validator having durably stored it (simplex/voter.go
// maybeVoteNotar on slot.stored), so the block is held by at least 2/3 of the
// network and is recoverable from it. The local submission and the acceptance
// broadcast are how it gets applied and re-fetched; the store write is how THIS
// node serves it, and neither has to have completed for losing this publication to
// be merely slow. Nothing here may be used to justify a change that does depend on
// local durability having happened by this point, because it has not.
func (a *BlockAccepter) publishAcceptedState(prepared *preparedBlockAcceptance) {
	if a.shard.IsMasterchain() || prepared.state == nil {
		return
	}

	block := prepared.block.ID
	state, err := prepared.state.acceptedTipState(block)
	if err != nil {
		a.log.Debug().
			Err(err).
			Str("block", storage.FormatBlockRef(block)).
			Msg("skip publishing the accepted block state")

		return
	}

	var proofs []storage.LiveBlockProofArtifact
	if len(prepared.block.ProofBOC) > 0 {
		isKeyBlock := prepared.block.Meta.Has(storage.BlockMetaIsKeyBlock)
		for _, kind := range storage.StoredProofKindsForServedBlock(block, prepared.block.IsLink, isKeyBlock) {
			proofs = append(proofs, storage.LiveBlockProofArtifact{Kind: kind, Data: prepared.block.ProofBOC})
		}
	}

	if err = a.node.PublishAcceptedBlockState(storage.LiveBlockArtifacts{
		Block:       block,
		Root:        prepared.block.Block,
		BlockData:   prepared.block.BlockBOC,
		Meta:        prepared.block.Meta,
		State:       state,
		StateUpdate: prepared.block.StateUpdate,
		Proofs:      proofs,
	}); err != nil {
		a.log.Debug().
			Err(err).
			Str("block", storage.FormatBlockRef(block)).
			Msg("skip publishing the accepted block state")
	}
}

// Prepare validates the certificate binding and block, constructs the proof
// once, and captures the inputs needed by Submit and Describe. resolveView is
// consulted only by Describe, after local submission and publication.
func (a *BlockAccepter) Prepare(
	ctx context.Context,
	acceptance BlockAcceptance,
	resolveView BlockAcceptanceViewResolver,
) (*preparedBlockAcceptance, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if err := a.validate(acceptance); err != nil {
		return nil, err
	}

	blockID := acceptance.Candidate.Candidate.Block
	blockBOC := acceptance.Candidate.BlockBOC
	var residentRoot *cell.Cell
	if state := acceptance.state; state != nil && len(state.tips) == 1 {
		tip := &state.tips[0]
		// The tip's immutable root was decoded or built from these exact bytes.
		// Matching both the full ID and the BOC keeps an unrelated resident state
		// from bypassing wire validation. The equality check is O(1) when the
		// candidate and its successor share the same backing buffer, as usual.
		if sameBlockID(tip.ID, blockID) && bytes.Equal(tip.BlockBOC, blockBOC) {
			residentRoot = tip.Block
		}
	}
	blockRoot, parsed, err := parseAcceptedBlock(blockID, blockBOC, residentRoot, acceptance.Candidate.digested)
	if err != nil {
		return nil, err
	}
	if err = validateAcceptedBlockHeader(blockID, parsed); err != nil {
		return nil, err
	}

	signatures, err := a.signatureSet(acceptance)
	if err != nil {
		return nil, err
	}
	if _, err = blockproof.PrepareValidatorSignatureSet(blockID, parsed, signatures); err != nil {
		return nil, fmt.Errorf("validator block acceptance: prepare validator signatures: %w", err)
	}

	meta, err := storage.BuildBlockMetaFromParsedBlock(blockID, parsed)
	if err != nil {
		return nil, fmt.Errorf("validator block acceptance: build block metadata: %w", err)
	}
	// Everything CheckPreparedSignatures does except the Ed25519 pass: roster
	// identity, per-signature length, unknown-validator and duplicate
	// rejection, and the 2/3+1 weighted threshold in blockproof's own weight
	// model — the model whose numbers land on the wire.
	//
	// The Ed25519 pass is dropped here, and only here. acceptance.Certificate is
	// a simplex.VerifiedCertificate: the consensus engine already verified this
	// quorum over a byte-identical payload (validate() checked a.binding, which
	// is what makes "this quorum, this session, this roster" a checked fact
	// rather than an assembly-order assumption), and every source that reaches
	// this accepter went through that verification — live engine hooks,
	// simplex.ValidateBootstrap on journal recovery, CertificateVerifier.Verify
	// on a certificate fetched from a peer.
	//
	// This is a deliberate departure from the C++ reference, whose
	// AcceptBlockQuery step 7 (validator/impl/accept-block.cpp) re-verifies the
	// whole set sequentially with a fresh Encryptor per signature. The reference
	// pays it for the same redundancy: run_accept_block_query is reached only
	// from consensus (validator/consensus/bridge.cpp), and its one-second retry
	// loop re-pays it on every iteration, as ours would.
	//
	// Our trust boundary with the network is elsewhere and is untouched:
	// SyncCoordinator.CheckBlockBroadcastSignatures and
	// CheckBlockFinalitySignatures still verify in full, and the second of those
	// is the receiving side of exactly what this function publishes.
	if _, err = blockproof.CheckPreparedSignatureWeight(blockID, signatures, a.validators); err != nil {
		return nil, fmt.Errorf("validator block acceptance: %w", err)
	}

	proofRoot, err := blockproof.BroadcastProofRoot(blockID, blockRoot)
	if err != nil {
		return nil, fmt.Errorf("validator block acceptance: build broadcast proof: %w", err)
	}

	proof, proofBOC, isLink, verifiedKey, err := a.buildProof(blockID, proofRoot, signatures)
	if err != nil {
		return nil, err
	}

	prepared := &preparedBlockAcceptance{
		accepter:    a,
		resolveView: resolveView,
		state:       acceptance.state,
		published:   acceptance.Replay,
		public: a.localValidator != nil &&
			acceptance.Candidate.Candidate.Leader == a.localValidator.Index,
		block: p2p.DownloadedBlock{
			ID:                    blockID,
			Kind:                  acceptedBlockKind,
			Block:                 blockRoot,
			Proof:                 proof,
			BlockBOC:              acceptance.Candidate.BlockBOC,
			ProofBOC:              proofBOC,
			Meta:                  meta,
			StateUpdate:           parsed.StateUpdate,
			IsLink:                isLink,
			NotarizedOnly:         !signatures.Final(),
			VerifiedRootHash:      true,
			SignaturesVerifiedKey: verifiedKey,
		},
		link: acceptedProofLink{
			block:     blockID,
			proofRoot: proofRoot,
			header:    parsed.BlockInfo,
			meta:      meta,
		},
		signatures: signatures,
		final:      acceptance.Certificate.Vote().Kind == simplex.VoteFinalize,
	}
	if !a.shard.IsMasterchain() && prepared.final {
		prepared.signaturesCell, err = signatures.FinalitySignaturesCell(a.validators)
		if err != nil {
			return nil, fmt.Errorf("validator block acceptance: serialize shard final signatures: %w", err)
		}
	}

	return prepared, nil
}

func (a *BlockAccepter) validate(acceptance BlockAcceptance) error {
	// First, before anything reads the certificate. A seal proves a quorum only
	// relative to the session id and validator roster it was verified under, and
	// the signed payload this accepter reconstructs is built from *its own*
	// a.sessionID. Without this check a certificate verified for another session
	// would be stamped SignaturesVerifiedKey over a payload nobody ever
	// verified. It also rejects the zero seal, which no verification produced.
	if err := a.binding.Check(acceptance.Certificate); err != nil {
		return fmt.Errorf("validator block acceptance: %w", err)
	}
	if acceptance.Candidate == nil {
		return errors.New("validator block acceptance: candidate is absent")
	}
	if acceptance.CertifiedCandidate == nil {
		return errors.New("validator block acceptance: certified candidate is absent")
	}

	candidate := &acceptance.Candidate.Candidate
	certified := &acceptance.CertifiedCandidate.Candidate
	certificate := acceptance.Certificate.Certificate()
	if candidate.Empty {
		return errors.New("validator block acceptance: accepted candidate is empty")
	}
	if err := candidate.ValidateShape(); err != nil {
		return fmt.Errorf("validator block acceptance: invalid candidate: %w", err)
	}
	if err := certified.ValidateShape(); err != nil {
		return fmt.Errorf("validator block acceptance: invalid certified candidate: %w", err)
	}
	if candidate.Block.Workchain != a.shard.Workchain || candidate.Block.Shard != a.shard.Shard {
		return fmt.Errorf(
			"validator block acceptance: block shard mismatch: block=(%d,%016x) session=(%d,%016x)",
			candidate.Block.Workchain,
			uint64(candidate.Block.Shard),
			a.shard.Workchain,
			uint64(a.shard.Shard),
		)
	}
	if candidate.ID != candidate.ComputeID(candidate.ID.Slot) {
		return errors.New("validator block acceptance: candidate id does not match candidate data")
	}
	if certified.ID != certified.ComputeID(certified.ID.Slot) {
		return errors.New("validator block acceptance: certified candidate id does not match candidate data")
	}
	if certificate.Vote.ID != certified.ID {
		return errors.New("validator block acceptance: certificate vote does not match certified candidate")
	}
	if !candidate.Block.Equals(&certified.Block) {
		return errors.New("validator block acceptance: certified candidate references another block")
	}

	switch certificate.Vote.Kind {
	case simplex.VoteNotarize:
		if a.shard.IsMasterchain() {
			return errors.New("validator block acceptance: masterchain block requires final certificate")
		}
		if certified.Empty || certified.ID != candidate.ID {
			return errors.New("validator block acceptance: notarization does not certify accepted candidate")
		}
	case simplex.VoteFinalize:
	default:
		return fmt.Errorf("validator block acceptance: unsupported certificate vote kind %d", certificate.Vote.Kind)
	}

	return nil
}

func (a *BlockAccepter) signatureSet(acceptance BlockAcceptance) (*blockproof.ValidatorSignatureSet, error) {
	certificate := acceptance.Certificate.Certificate()
	signatures := make([]ton.Signature, len(certificate.Signatures))
	for i, signature := range certificate.Signatures {
		if int(signature.ValidatorIndex) >= len(a.validatorIDs) {
			return nil, fmt.Errorf(
				"validator block acceptance: signature %d has validator index %d outside set of %d",
				i,
				signature.ValidatorIndex,
				len(a.validatorIDs),
			)
		}

		signatures[i] = ton.Signature{
			NodeIDShort: a.validatorIDs[signature.ValidatorIndex][:],
			Signature:   signature.Signature,
		}
	}

	return blockproof.NewSimplexValidatorSignatureSet(
		a.catchainSeqno,
		a.validatorSetHash,
		signatures,
		certificate.Vote.Kind == simplex.VoteFinalize,
		a.sessionID[:],
		int32(certificate.Vote.ID.Slot),
		acceptance.CertifiedCandidate.Candidate.HashDataBytes(),
	), nil
}

func (a *BlockAccepter) buildProof(
	blockID ton.BlockIDExt,
	proofRoot *cell.Cell,
	signatures *blockproof.ValidatorSignatureSet,
) (*cell.Cell, []byte, bool, []byte, error) {
	if !a.shard.IsMasterchain() {
		proof, proofBOC, err := blockproof.LinkFromRoot(blockID, proofRoot)
		if err != nil {
			return nil, nil, false, nil, fmt.Errorf("validator block acceptance: build shard proof link: %w", err)
		}

		return proof, proofBOC, true, signatures.ContentKey(blockID), nil
	}

	signaturesCell, err := signatures.FinalitySignaturesCell(a.validators)
	if err != nil {
		return nil, nil, false, nil, fmt.Errorf("validator block acceptance: serialize final signatures: %w", err)
	}
	proof, proofBOC, err := blockproof.ProofFromRoot(blockID, proofRoot, signaturesCell)
	if err != nil {
		return nil, nil, false, nil, fmt.Errorf("validator block acceptance: build masterchain proof: %w", err)
	}
	blockSignatures, err := blockproof.ParseBlockSignatureSetCell(signaturesCell)
	if err != nil {
		return nil, nil, false, nil, fmt.Errorf("validator block acceptance: parse serialized final signatures: %w", err)
	}

	return proof, proofBOC, false, blockSignatures.ContentKey(blockID), nil
}

func parseAcceptedBlock(
	id ton.BlockIDExt,
	blockBOC []byte,
	root *cell.Cell,
	digested bool,
) (*cell.Cell, *tlb.Block, error) {
	if len(blockBOC) == 0 {
		return nil, nil, errors.New("validator block acceptance: block boc is empty")
	}

	// Replay and acceptance without a matching resident tip still decode the
	// original wire. A supplied root is only a decode reuse: all identity, TL-B
	// and header checks below remain mandatory on either path.
	//
	// The file hash is the one check a supplied root may drop, and only for a
	// candidate carrying the digest seal. Its ID's file hash is where the sha256
	// of these very bytes went when the codec decoded them or the producer
	// serialized them, and the tip matched both that ID and these bytes, so a
	// second pass over the same megabyte could only fail on local memory
	// corruption. The reference precheck hashes only fake and fork blocks
	// (accept-block.cpp:119). Without a resident tip — a replay after a restart,
	// a block no state was rebuilt for — the wire is decoded here anyway and the
	// digest stays.
	rehash := root == nil || !digested
	var err error
	if root == nil {
		root, err = cell.FromBOC(blockBOC)
		if err != nil {
			return nil, nil, fmt.Errorf("validator block acceptance: parse block boc: %w", err)
		}
	}
	if !cellHashEquals(root, id.RootHash) {
		return nil, nil, fmt.Errorf("validator block acceptance: root hash mismatch for %s", storage.FormatBlockRef(id))
	}
	if rehash {
		fileHash := sha256.Sum256(blockBOC)
		if !bytes.Equal(fileHash[:], id.FileHash) {
			return nil, nil, fmt.Errorf("validator block acceptance: file hash mismatch for %s", storage.FormatBlockRef(id))
		}
	}

	var rootView cell.Slice
	if err := root.BeginParseInto(&rootView); err != nil {
		return nil, nil, fmt.Errorf("validator block acceptance: begin block root: %w", err)
	}
	infoCell, err := rootView.PeekRefCellAt(0)
	if err != nil {
		return nil, nil, fmt.Errorf("validator block acceptance: load block info cell: %w", err)
	}
	extraCell, err := rootView.PeekRefCellAt(3)
	if err != nil {
		return nil, nil, fmt.Errorf("validator block acceptance: load block extra cell: %w", err)
	}

	var loader cell.Slice
	if err = root.BeginParseInto(&loader); err != nil {
		return nil, nil, fmt.Errorf("validator block acceptance: begin block: %w", err)
	}
	var parsed tlb.Block
	if err = tlb.LoadFromCell(&parsed, &loader); err != nil {
		return nil, nil, fmt.Errorf("validator block acceptance: parse block: %w", err)
	}
	if err = requireAcceptedCellEmpty(&loader, "block root"); err != nil {
		return nil, nil, err
	}
	if err = storage.VerifyBlockIdentity(id, &parsed); err != nil {
		return nil, nil, fmt.Errorf("validator block acceptance: verify block identity: %w", err)
	}
	if err = validateAcceptedInfoCell(infoCell, &parsed.BlockInfo); err != nil {
		return nil, nil, err
	}
	if err = validateAcceptedExtraCell(extraCell); err != nil {
		return nil, nil, err
	}
	if parsed.StateUpdate == nil {
		return nil, nil, fmt.Errorf("validator block acceptance: block %s has no state update", storage.FormatBlockRef(id))
	}
	// Either format, by the cell's own kind and never by the global version, as
	// AcceptBlockQuery::create_new_proof reads it through
	// AnyMerkleUpdate::unpack_validate_header. For a compact update this loads
	// the right Merkle proof child and binds the header's new hash to it.
	if _, err = cell.UnpackMerkleUpdateHeader(parsed.StateUpdate); err != nil {
		return nil, nil, fmt.Errorf(
			"validator block acceptance: invalid Merkle update in block %s: %w",
			storage.FormatBlockRef(id),
			err,
		)
	}
	var valueFlow cell.Slice
	if err = parsed.ValueFlow.BeginParseInto(&valueFlow); err != nil {
		return nil, nil, fmt.Errorf(
			"validator block acceptance: load value flow for %s: %w",
			storage.FormatBlockRef(id),
			err,
		)
	}
	var flow tlb.ValueFlow
	// AcceptBlock force-validates the TL-B shape here; the balance equation is
	// part of candidate validation and must not change the acceptance set.
	if err = flow.LoadFromCell(&valueFlow); err != nil {
		return nil, nil, fmt.Errorf(
			"validator block acceptance: decode value flow for %s: %w",
			storage.FormatBlockRef(id),
			err,
		)
	}
	if err = requireAcceptedCellEmpty(&valueFlow, "value flow"); err != nil {
		return nil, nil, err
	}

	return root, &parsed, nil
}

func validateAcceptedInfoCell(root *cell.Cell, header *tlb.BlockHeader) error {
	if root == nil || root.IsSpecial() {
		return errors.New("validator block acceptance: block info cell is nil or special")
	}
	var loader cell.Slice
	if err := root.BeginParseInto(&loader); err != nil {
		return fmt.Errorf("validator block acceptance: begin block info: %w", err)
	}
	var exact tlb.BlockHeader
	if err := tlb.LoadFromCell(&exact, &loader); err != nil {
		return fmt.Errorf("validator block acceptance: parse block info: %w", err)
	}
	if err := requireAcceptedCellEmpty(&loader, "block info"); err != nil {
		return err
	}

	refIndex := 0
	if header.NotMaster {
		masterRef, err := root.PeekRef(refIndex)
		if err != nil {
			return fmt.Errorf("validator block acceptance: load masterchain reference cell: %w", err)
		}
		if err = validateAcceptedExtBlockRefCell(masterRef, "masterchain reference"); err != nil {
			return err
		}
		refIndex++
	}
	previous, err := root.PeekRef(refIndex)
	if err != nil {
		return fmt.Errorf("validator block acceptance: load predecessor reference cell: %w", err)
	}
	if err = validateAcceptedPrevRefCell(previous, header.AfterMerge, "predecessor reference"); err != nil {
		return err
	}
	refIndex++
	if header.VertSeqnoIncr {
		previousVertical, err := root.PeekRef(refIndex)
		if err != nil {
			return fmt.Errorf("validator block acceptance: load vertical predecessor cell: %w", err)
		}
		if err = validateAcceptedPrevRefCell(previousVertical, false, "vertical predecessor"); err != nil {
			return err
		}
	}

	return nil
}

func validateAcceptedPrevRefCell(root *cell.Cell, afterMerge bool, label string) error {
	if root == nil || root.IsSpecial() {
		return fmt.Errorf("validator block acceptance: %s cell is nil or special", label)
	}
	if !afterMerge {
		return validateAcceptedExtBlockRefCell(root, label)
	}
	var loader cell.Slice
	if err := root.BeginParseInto(&loader); err != nil {
		return fmt.Errorf("validator block acceptance: begin %s: %w", label, err)
	}
	if loader.BitsLeft() != 0 || loader.RefsNum() != 2 {
		return fmt.Errorf("validator block acceptance: merged %s has trailing data", label)
	}
	for i := 0; i < 2; i++ {
		ref, err := root.PeekRef(i)
		if err != nil {
			return fmt.Errorf("validator block acceptance: load merged %s %d: %w", label, i, err)
		}
		if err = validateAcceptedExtBlockRefCell(ref, label); err != nil {
			return err
		}
	}

	return nil
}

func validateAcceptedExtBlockRefCell(root *cell.Cell, label string) error {
	if root == nil || root.IsSpecial() {
		return fmt.Errorf("validator block acceptance: %s cell is nil or special", label)
	}
	var loader cell.Slice
	if err := root.BeginParseInto(&loader); err != nil {
		return fmt.Errorf("validator block acceptance: begin %s: %w", label, err)
	}
	var reference tlb.ExtBlkRef
	if err := tlb.LoadFromCell(&reference, &loader); err != nil {
		return fmt.Errorf("validator block acceptance: parse %s: %w", label, err)
	}

	return requireAcceptedCellEmpty(&loader, label)
}

func validateAcceptedExtraCell(root *cell.Cell) error {
	if root == nil || root.IsSpecial() {
		return errors.New("validator block acceptance: block extra cell is nil or special")
	}
	var loader cell.Slice
	if err := root.BeginParseInto(&loader); err != nil {
		return fmt.Errorf("validator block acceptance: begin block extra: %w", err)
	}
	var extra tlb.BlockExtra
	if err := tlb.LoadFromCell(&extra, &loader); err != nil {
		return fmt.Errorf("validator block acceptance: parse block extra: %w", err)
	}

	return requireAcceptedCellEmpty(&loader, "block extra")
}

func requireAcceptedCellEmpty(loader *cell.Slice, name string) error {
	if loader.BitsLeft() != 0 || loader.RefsNum() != 0 {
		return fmt.Errorf(
			"validator block acceptance: %s has %d trailing bits and %d refs",
			name,
			loader.BitsLeft(),
			loader.RefsNum(),
		)
	}

	return nil
}

func validateAcceptedBlockHeader(id ton.BlockIDExt, block *tlb.Block) error {
	header := &block.BlockInfo
	if header.Version != 0 {
		return fmt.Errorf("validator block acceptance: unsupported block header version %d", header.Version)
	}
	if header.VertSeqnoIncr {
		return errors.New("validator block acceptance: ordinary block has vert_seqno_incr set")
	}
	if header.PrevVertRef != nil {
		return errors.New("validator block acceptance: ordinary block has a vertical predecessor")
	}
	// block.tlb: flags:(## 8) { flags <= 3 }. Bit 1 selects the block file
	// serialization without per-cell hashes. Whether it matches the global
	// version is a candidate validation rule (ValidateQuery) and is deliberately
	// not repeated for an accepted block, as in AcceptBlockQuery.
	if header.Flags > 3 {
		return fmt.Errorf("validator block acceptance: unsupported block header flags %02x", header.Flags)
	}
	if (header.Flags&1 != 0) != (header.GenSoftware != nil) {
		return errors.New("validator block acceptance: gen_software presence differs from header flags")
	}
	if err := validateAcceptedShardIdent(header.Shard); err != nil {
		return fmt.Errorf("validator block acceptance: invalid shard identifier: %w", err)
	}
	if header.PrevRef.Pruned {
		return errors.New("validator block acceptance: predecessor references are pruned")
	}

	isMasterchain := (groups.ShardID{Workchain: id.Workchain, Shard: id.Shard}).IsMasterchain()
	if header.NotMaster == isMasterchain {
		return fmt.Errorf(
			"validator block acceptance: invalid not_master flag for %s",
			storage.FormatBlockRef(id),
		)
	}
	if header.NotMaster != (header.MasterRef != nil) {
		return errors.New("validator block acceptance: masterchain reference presence differs from not_master flag")
	}

	predecessors := 1
	if header.PrevRef.Prev2 != nil {
		predecessors = 2
	}
	expectedPredecessors := 1
	if header.AfterMerge {
		expectedPredecessors = 2
	}
	if predecessors != expectedPredecessors {
		return fmt.Errorf(
			"validator block acceptance: after_merge announces %d predecessors, header contains %d",
			expectedPredecessors,
			predecessors,
		)
	}

	if isMasterchain {
		if header.AfterMerge || header.AfterSplit || header.BeforeSplit {
			return errors.New("validator block acceptance: masterchain block announces a split or merge")
		}
		if block.Extra.Custom == nil {
			return errors.New("validator block acceptance: masterchain block has no McBlockExtra")
		}
		if block.Extra.Custom.KeyBlock != header.KeyBlock {
			return errors.New("validator block acceptance: key_block flag differs between BlockInfo and McBlockExtra")
		}
		if header.KeyBlock {
			if err := validateAcceptedKeyBlockConfig(block); err != nil {
				return err
			}
		}
	} else if header.KeyBlock {
		return errors.New("validator block acceptance: non-masterchain block is marked as a key block")
	}

	return nil
}

func validateAcceptedKeyBlockConfig(block *tlb.Block) error {
	config, err := blockproof.ConfigFromKeyBlock(block)
	if err != nil {
		return fmt.Errorf("validator block acceptance: decode key block config: %w", err)
	}

	current, err := config.GetCurrentValidators()
	if err != nil {
		return fmt.Errorf("validator block acceptance: decode current validator set: %w", err)
	}
	if err = validateAcceptedValidatorSet("current", current); err != nil {
		return err
	}
	optional := []acceptedValidatorSetLoader{
		{name: "previous", load: config.GetPrevValidators},
		{name: "previous temporary", load: config.GetPrevTempValidators},
		{name: "current temporary", load: config.GetCurrentTempValidators},
		{name: "next", load: config.GetNextValidators},
		{name: "next temporary", load: config.GetNextTempValidators},
	}
	for _, item := range optional {
		set, loadErr := item.load()
		if errors.Is(loadErr, tlb.ErrBlockchainConfigParamAbsent) {
			continue
		}
		if loadErr != nil {
			return fmt.Errorf("validator block acceptance: decode %s validator set: %w", item.name, loadErr)
		}
		if err = validateAcceptedValidatorSet(item.name, set); err != nil {
			return err
		}
	}

	// Config parameter 28 deliberately defaults when absent or invalid.
	// BroadcastProofRoot still visits it, but acceptance must not reject a key
	// block solely because that optional value is malformed.
	return nil
}

func validateAcceptedValidatorSet(name string, set *tlb.ValidatorSetAny) error {
	if _, err := blockproof.TotalValidators(*set); err != nil {
		return fmt.Errorf("validator block acceptance: validate %s validator set: %w", name, err)
	}

	return nil
}

func validateAcceptedShardIdent(shard tlb.ShardIdent) error {
	prefixBits := int(shard.PrefixBits)
	if prefixBits < 0 || prefixBits > 60 {
		return fmt.Errorf("prefix length %d is outside 0..60", prefixBits)
	}
	if shard.WorkchainID == math.MinInt32 {
		return errors.New("workchain is invalid")
	}

	lowerBits := 64 - prefixBits
	lowMask := ^uint64(0)
	if lowerBits < 64 {
		lowMask = uint64(1)<<lowerBits - 1
	}
	if shard.ShardPrefix&lowMask != 0 {
		return errors.New("shard prefix has non-zero bits outside its declared length")
	}

	return nil
}
