package pebblestore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/pierrec/lz4/v4"
	"github.com/xssnick/gton/service/validator"
	"github.com/xssnick/gton/service/validator/simplex"
	"github.com/xssnick/tonutils-go/tl"
	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

func TestLegacyCandidatePackMigration(t *testing.T) {
	root := cell.BeginCell().MustStoreUInt(5, 3).EndCell()
	roots := []*cell.Cell{root, cell.BeginCell().MustStoreRef(root).EndCell()}
	combined := cell.ToBOCWithOptions(roots, cell.BOCSerializeOptions{WithCRC32C: true})
	raw := make([]byte, lz4.CompressBlockBound(len(combined)))
	n, err := lz4.CompressBlock(combined, raw, nil)
	if err != nil {
		t.Fatal(err)
	}
	improved, err := cell.CompressBOC(roots, cell.CompressionImprovedStructureLZ4, nil)
	if err != nil {
		t.Fatal(err)
	}
	wire := func(payload any, signature byte) []byte {
		t.Helper()
		inner, err := tl.Serialize(payload, true)
		if err != nil {
			t.Fatal(err)
		}
		encoded, err := (&simplex.ConsensusCandidateWrapped{
			Delegation: &simplex.Delegation{CollatorKey: bytes.Repeat([]byte{3}, 32), Signature: bytes.Repeat([]byte{5}, 64)},
			Data: simplex.ConsensusBlockData{
				Slot: 9, Parent: ton.ConsensusCandidateWithoutParents{},
				Candidate: inner, Signature: bytes.Repeat([]byte{signature}, 64),
			},
		}).Serialize()
		if err != nil {
			t.Fatal(err)
		}
		return encoded
	}
	legacy := wire(simplex.ValidatorSessionCompressedCandidate{
		Source: make([]byte, 32), Round: 4, RootHash: root.Hash(),
		DecompressedSize: int32(len(combined)), Data: raw[:n],
	}, 2)
	v2 := simplex.ValidatorSessionCompressedCandidateV2{
		Source: make([]byte, 32), Round: 4, RootHash: root.Hash(), Data: improved,
	}
	current, conflicting := wire(v2, 2), wire(v2, 8)
	session := testSession(3)
	ns, err := namespaceForSession(session)
	if err != nil {
		t.Fatal(err)
	}
	id := testCandidateID(9, 3)
	for _, mode := range []string{"restart", "lost old tail", "repair with released wire"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			s := openTestStore(t, dir)
			awaitTestSave(t, func(done func(error)) {
				s.Validator().SaveCandidate(session, validator.CandidateRecord{ID: id, Wire: legacy}, done)
			})
			pointer := candidatePointer(t, s, ns, id)
			index := encodeCandidatePackPointer(pointer)
			index[0] = candidatePackPointerV1
			if err := s.db.Set(candidateIndexKey(ns, id), index, pebble.Sync); err != nil {
				t.Fatal(err)
			}
			oldPath := s.validator.candidatePacks.packPath(ns, pointer.segment)
			closeTestStore(t, s)
			if mode != "restart" {
				if err := os.Truncate(oldPath, int64(pointer.offset)); err != nil {
					t.Fatal(err)
				}
			}

			s = openTestStore(t, dir)
			defer closeTestStore(t, s)
			if mode == "restart" {
				got, err := s.Validator().Candidate(context.Background(), session, id)
				if err != nil || !got.LegacyWire || !bytes.Equal(legacy, got.Wire) {
					t.Fatalf("load old candidate: legacy=%v err=%v", got.LegacyWire, err)
				}
			}

			save := func(wire []byte) error {
				return awaitTestSaveError(t, func(done func(error)) {
					s.Validator().SaveCandidate(session, validator.CandidateRecord{ID: id, Wire: wire}, done)
				})
			}
			if mode != "lost old tail" {
				if err := save(legacy); err != nil {
					t.Fatalf("repeat original V1 save: %v", err)
				}
				if !candidatePointer(t, s, ns, id).legacyWire {
					t.Fatal("replaying the old wire cleared its migration marker")
				}
			}
			if err := save(conflicting); !errors.Is(err, validator.ErrCandidateConflict) {
				t.Fatalf("changed signature: %v", err)
			}
			if err := save(current); err != nil {
				t.Fatalf("replace legacy pack pointer: %v", err)
			}
			if err := save(current); err != nil {
				t.Fatalf("repeated migration: %v", err)
			}
			got, err := s.Validator().Candidate(context.Background(), session, id)
			if err != nil || got.LegacyWire || !bytes.Equal(got.Wire, current) || got.ContentHash != sha256.Sum256(current) {
				t.Fatalf("unexpected current record: legacy=%v err=%v", got.LegacyWire, err)
			}
		})
	}
}

func TestLegacyEmptyCandidateReusesPackRecord(t *testing.T) {
	store := openTestStore(t, t.TempDir())
	defer closeTestStore(t, store)
	session := testSession(3)
	namespace, err := namespaceForSession(session)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := tl.Serialize(simplex.ConsensusEmptyData{
		Slot:      9,
		Parent:    ton.ConsensusCandidateID{Slot: 8, Hash: make([]byte, 32)},
		Block:     testCollatorBlock(0, -1<<63, 7, 4),
		Signature: make([]byte, 64),
	}, true)
	if err != nil {
		t.Fatal(err)
	}
	record := validator.CandidateRecord{ID: testCandidateID(9, 2), Wire: wire}
	save := func(done func(error)) { store.Validator().SaveCandidate(session, record, done) }
	awaitTestSave(t, save)
	original := candidatePointer(t, store, namespace, record.ID)
	released := encodeCandidatePackPointer(original)
	released[0] = candidatePackPointerV1
	if err := store.db.Set(candidateIndexKey(namespace, record.ID), released, pebble.Sync); err != nil {
		t.Fatal(err)
	}

	awaitTestSave(t, save)
	if migrated := candidatePointer(t, store, namespace, record.ID); migrated != original {
		t.Fatalf("empty candidate pack pointer changed: got %+v, want %+v", migrated, original)
	}
}
