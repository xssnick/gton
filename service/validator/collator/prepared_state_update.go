package collator

import (
	"context"
	"errors"
	"fmt"

	"github.com/xssnick/tonutils-go/tvm/cell"
)

// compactStateUpdateVersion is the first global version whose blocks carry a
// CompactMerkleUpdate and are serialized without per-cell hashes (BlockInfo
// flags bit 1). The reference derives both from the same comparison:
// compact_merkle_update_ and serialize_mode_23_ are global_version_ >= 19 in
// ValidateQuery::try_unpack_mc_state.
//
// Only candidate validation compares a block against it. Every other consumer
// of a block dispatches on the update cell's own format and on the block's own
// flag, because the version that decided them belongs to the block's reference
// masterchain state, which those consumers do not hold.
const compactStateUpdateVersion = 19

// blockInfoFlagNoIntHashes is BlockInfo.flags bit 1: the block file is
// serialized without per-cell hashes (reference mode 23).
const blockInfoFlagNoIntHashes = 2

// PreparedStateUpdate is a block's state update with everything that does not
// depend on the parent already decided, in either format.
//
// How much that is differs between the two formats, and the type exists to
// keep the difference in one place:
//
//   - A MERKLE_UPDATE carries a proof of the old state, so its verdict is a
//     pure function of the cell. Prepare decides it once
//     (cell.PrepareMerkleUpdate, the reference MerkleUpdate::validate) and
//     ApplyTo only materializes the result over one parent.
//   - A CompactMerkleUpdate carries a bitmap over the old state instead of a
//     proof of it. Nothing but its header can be judged without the parent: the
//     reference has no validate for it at all, CompactMerkleUpdate::apply is
//     the one place the format is checked. Prepare therefore decides the header
//     and nothing else, and ApplyTo IS the verdict — against that parent only.
//
// So a prepared compact update is not a validated one. Whoever holds it has
// been told what the update claims, and has to apply it to the parent in
// question to learn whether the claim holds there.
type PreparedStateUpdate struct {
	update *cell.Cell
	header cell.MerkleUpdateHeader
	// classic is the decided MERKLE_UPDATE. Nil exactly when header.Compact.
	classic *cell.PreparedMerkleUpdate
}

// PrepareStateUpdate decides the parent-independent part of update. planned
// additionally records the update-side walks of a MERKLE_UPDATE as replayable
// plans, which pays off only for a caller that applies more than once; a
// compact update has no such walks and ignores it.
//
// An error means the update is malformed: the block carrying it is invalid.
func PrepareStateUpdate(update *cell.Cell, planned bool) (*PreparedStateUpdate, error) {
	header, err := cell.UnpackMerkleUpdateHeader(update)
	if err != nil {
		return nil, err
	}

	return prepareStateUpdate(update, header, planned)
}

func prepareStateUpdate(
	update *cell.Cell,
	header cell.MerkleUpdateHeader,
	planned bool,
) (*PreparedStateUpdate, error) {
	prepared := &PreparedStateUpdate{update: update, header: header}
	if header.Compact {
		return prepared, nil
	}

	var err error
	if planned {
		prepared.classic, err = cell.PrepareMerkleUpdatePlanned(update)
	} else {
		prepared.classic, err = cell.PrepareMerkleUpdate(update)
	}
	if err != nil {
		return nil, err
	}

	return prepared, nil
}

// Cell is the update cell as the block carries it.
func (u *PreparedStateUpdate) Cell() *cell.Cell { return u.update }

// Header is what the update commits to about the two states.
func (u *PreparedStateUpdate) Header() cell.MerkleUpdateHeader { return u.header }

// ApplyTo applies the update to from and returns the successor root. Subtrees
// the update does not touch are from's own cells.
//
// A compact update is applied with every hash of the result recomputed from
// content (cell.ApplyCompactMerkleUpdate), never with the hinted variant: the
// update reaches this type from candidate codecs and stored blocks alike, and
// nothing here can prove its cell hashes were derived rather than read.
//
// ctx interrupts the apply of a compact update while it walks from under the
// bitmap, which is where the reference passes its cancellation token
// (ValidateQuery::compute_next_state into CompactMerkleUpdate::apply). A
// MERKLE_UPDATE is applied to the end whatever ctx says: the reference gives
// MerkleUpdate::apply no token, and that walk is bounded by the proof the
// update carries.
//
// The error classes are the library's. For a compact update:
// cell.ErrMerkleUpdateInvalid and cell.ErrMerkleUpdateSourcePruned say the
// update does not hold over this parent, cell.ErrMerkleUpdateRootMismatch that
// from is not the root the header names, cell.ErrMerkleUpdateSourceLoad that a
// cell of from could not be read — a local failure that says nothing about the
// update — and cell.ErrMerkleUpdateCanceled, which also wraps ctx.Err(), that
// ctx ended before the apply reached a verdict. A MERKLE_UPDATE keeps its
// untyped errors.
func (u *PreparedStateUpdate) ApplyTo(ctx context.Context, from *cell.Cell) (*cell.Cell, error) {
	if u.classic != nil {
		return u.classic.ApplyTo(from)
	}

	return cell.ApplyCompactMerkleUpdate(ctx, from, u.update)
}

// candidateStateUpdateError classifies a failed apply of a candidate's state
// update for the validation verdict.
//
// A previous-state cell that could not be loaded is this node's failure. It is
// returned outside ErrInvalidInput so the session abstains instead of voting
// against a candidate it never judged. This departs from the reference on
// purpose: there a celldb read error inside CompactMerkleUpdate::apply becomes
// "cannot apply CompactMerkleUpdate from block" and rejects the block.
//
// An apply interrupted through its context reached no verdict at all, and is
// returned outside ErrInvalidInput with the context error still in its chain.
// The reference draws the same line in compute_next_state: a cancelled apply
// is a fatal_error carrying the cancellation, never a reject_query.
//
// Every other failure — a malformed or inconsistent update, a root it does not
// name, a bit descending into a cell the candidate's own proof pruned (the
// reference VmVirtError) — is the candidate's fault and rejects it.
func candidateStateUpdateError(what string, err error) error {
	if errors.Is(err, cell.ErrMerkleUpdateSourceLoad) || errors.Is(err, cell.ErrMerkleUpdateCanceled) {
		return fmt.Errorf("%s: %w", what, err)
	}

	return fmt.Errorf("%w: %s: %v", ErrInvalidInput, what, err)
}
