package archive

import (
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/xssnick/gton/service/storage"
	"github.com/xssnick/tonutils-go/ton"
)

// Reference grammar for entry names. Malformed names are ignored, well-formed
// names with out-of-range numbers are fatal.
var entryNameRE = regexp.MustCompile(`^(block|proof|prooflink)_\((-?\d+),([0-9a-fA-F]{16}),(\d+)\):([0-9a-fA-F]{64}):([0-9a-fA-F]{64})$`)

func parseEntryNameReference(name string) (entryRef, error) {
	matches := entryNameRE.FindStringSubmatch(name)
	if matches == nil {
		return entryRef{}, storage.ErrNotFound
	}

	workchain, err := strconv.ParseInt(matches[2], 10, 32)
	if err != nil {
		return entryRef{}, fmt.Errorf("parse archive workchain from %q: %w", name, err)
	}
	shard, err := strconv.ParseUint(matches[3], 16, 64)
	if err != nil {
		return entryRef{}, fmt.Errorf("parse archive shard from %q: %w", name, err)
	}
	seqno, err := strconv.ParseUint(matches[4], 10, 32)
	if err != nil {
		return entryRef{}, fmt.Errorf("parse archive seqno from %q: %w", name, err)
	}
	rootHash, err := hex.DecodeString(matches[5])
	if err != nil {
		return entryRef{}, fmt.Errorf("parse archive root hash from %q: %w", name, err)
	}
	fileHash, err := hex.DecodeString(matches[6])
	if err != nil {
		return entryRef{}, fmt.Errorf("parse archive file hash from %q: %w", name, err)
	}

	return entryRef{
		kind: matches[1],
		id: ton.BlockIDExt{
			Workchain: int32(workchain),
			Shard:     int64(shard),
			SeqNo:     uint32(seqno),
			RootHash:  rootHash,
			FileHash:  fileHash,
		},
	}, nil
}

func TestEntryNameMatchesReference(t *testing.T) {
	check := func(s string) {
		t.Helper()
		got, err := parseEntryName(s)
		want, ref := parseEntryNameReference(s)
		if ref != nil {
			if err == nil || err.Error() != ref.Error() || errors.Is(err, storage.ErrNotFound) != errors.Is(ref, storage.ErrNotFound) {
				t.Fatalf("name %q: got %v want %v", s, err, ref)
			}
			return
		}
		if err != nil || got.kind != want.kind || !got.id.Equals(&want.id) {
			t.Fatalf("name %q: got %v err %v want %v", s, got, err, want)
		}
		if cap(got.id.RootHash) != 32 || cap(got.id.FileHash) != 32 {
			t.Fatal("unbounded hash capacity")
		}
	}
	seed := testEntryName("prooflink", testBlockID(-1, topShard, 114102020))
	for i := range seed {
		check(seed[:i])
		check(seed[i:])
		for _, c := range []byte("0+-,)(:XfAF_\x00\n") {
			check(seed[:i] + string(c) + seed[i+1:])
		}
	}
	for _, w := range []string{"-2147483648", "2147483647", "-2147483649", "2147483648", "0", "-00", "+1", "-", ""} {
		for _, seq := range []string{"000001", "4294967295", "4294967296", "+1", "-1", strings.Repeat("9", 90), "00x", ""} {
			for _, h := range []string{strings.Repeat("0aF3", 16), strings.Repeat("0", 63) + "x"} {
				check("block_(" + w + ",f123456789abCDEF," + seq + "):" + h + ":" + h)
			}
		}
	}
}
