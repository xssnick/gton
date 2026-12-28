package simplex

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"strings"
	"testing"

	"github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

// The receiver of a candidate recreates the block bytes from the decoded root
// with the mode BlockInfo.flags bit 1 selects and derives the file hash from
// them, so the sender admits exactly that serialization and no other: the two
// modes are not interchangeable in either direction, and a root that is not a
// block has no canonical bytes at all.
func TestSerializeCandidateForBroadcastFollowsTheBlockSerializationFlag(t *testing.T) {
	collatedData, err := cell.ToBOCWithOptionsErr(
		[]*cell.Cell{cell.BeginCell().MustStoreUInt(0x5678, 16).EndCell()},
		cell.BOCSerializeOptions{WithCRC32C: true},
	)
	if err != nil {
		t.Fatal(err)
	}
	// Deep enough that some cell outweighs the serializer's hash threshold:
	// only there do the two modes differ in a single byte.
	body := cell.BeginCell().MustStoreUInt(0, 32).EndCell()
	for i := range 200 {
		body = cell.BeginCell().MustStoreUInt(uint64(i), 32).MustStoreRef(body).MustStoreRef(body).EndCell()
	}

	withHashes := cell.BOCSerializeOptions{WithCRC32C: true, WithIndex: true, WithCacheBits: true, WithIntHashes: true}
	withoutHashes := cell.BOCSerializeOptions{WithCRC32C: true, WithIndex: true, WithCacheBits: true}
	candidateOf := func(root *cell.Cell, blockBOC []byte) Candidate {
		fileHash := sha256.Sum256(blockBOC)
		candidate := Candidate{
			Parent: Parent(CandidateID{Slot: 4, Hash: [32]byte{0x44}}),
			Leader: 2,
			Block: ton.BlockIDExt{
				Workchain: -1,
				Shard:     -1 << 63,
				SeqNo:     1,
				RootHash:  bytes.Clone(root.Hash()),
				FileHash:  fileHash[:],
			},
			CollatedFileHash: sha256.Sum256(collatedData),
			Signature:        bytes.Repeat([]byte{0x55}, ed25519.SignatureSize),
		}
		candidate.ID = candidate.ComputeID(8)

		return candidate
	}

	for _, test := range []struct {
		name         string
		flags        uint64
		canonical    cell.BOCSerializeOptions
		interchanged cell.BOCSerializeOptions
	}{
		{name: "mode 31", flags: 0, canonical: withHashes, interchanged: withoutHashes},
		{name: "mode 31 with gen_software", flags: 1, canonical: withHashes, interchanged: withoutHashes},
		{name: "mode 23", flags: 2, canonical: withoutHashes, interchanged: withHashes},
		{name: "mode 23 with gen_software", flags: 3, canonical: withoutHashes, interchanged: withHashes},
	} {
		t.Run(test.name, func(t *testing.T) {
			root := testBlockRoot(test.flags, body)
			canonical, err := root.ToBOCWithOptionsErr(test.canonical)
			if err != nil {
				t.Fatal(err)
			}
			interchanged, err := root.ToBOCWithOptionsErr(test.interchanged)
			if err != nil {
				t.Fatal(err)
			}
			if bytes.Equal(canonical, interchanged) {
				t.Fatal("the fixture block serializes identically in both modes and tests nothing")
			}
			if !bytes.Equal(canonical, testBlockBOC(t, root)) {
				t.Fatal("the library's block serialization is not the mode the flag selects")
			}
			fileHash, err := cell.ComputeFileHash(root)
			if err != nil {
				t.Fatal(err)
			}
			if fileHash != sha256.Sum256(canonical) {
				t.Fatal("the library's file hash is not the digest of the mode the flag selects")
			}

			if _, err = SerializeCandidateForBroadcast(candidateOf(root, canonical), canonical, collatedData); err != nil {
				t.Fatalf("canonical block bytes were refused: %v", err)
			}
			_, err = SerializeCandidateForBroadcast(candidateOf(root, interchanged), interchanged, collatedData)
			if err == nil || !strings.Contains(err.Error(), "not the canonical serialization of its block") {
				t.Fatalf("block bytes in the other mode = %v, want the canonical-form refusal", err)
			}
		})
	}

	// flags above 3 never parse as BlockInfo, and a bag that is no block at all
	// has no mode to derive. Neither falls back to a default.
	for name, root := range map[string]*cell.Cell{
		"unknown flag bit": testBlockRoot(4, body),
		"not a block":      body,
	} {
		blockBOC, err := root.ToBOCWithOptionsErr(withHashes)
		if err != nil {
			t.Fatal(err)
		}
		_, err = SerializeCandidateForBroadcast(candidateOf(root, blockBOC), blockBOC, collatedData)
		if !errors.Is(err, cell.ErrNotBlock) {
			t.Fatalf("%s = %v, want cell.ErrNotBlock", name, err)
		}
	}
}
