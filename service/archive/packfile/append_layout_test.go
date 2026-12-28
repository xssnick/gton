package packfile

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/xssnick/tonutils-go/ton"
)

func TestEntryNameLayout(t *testing.T) {
	for _, kind := range []string{KindBlock, KindProof, KindProofLink, KindZeroState, strings.Repeat("x", 257)} {
		for _, id := range []ton.BlockIDExt{
			{},
			{Workchain: -1 << 31, Shard: -1 << 63, SeqNo: ^uint32(0), RootHash: bytes.Repeat([]byte{0xfa}, 32), FileHash: bytes.Repeat([]byte{4}, 32)},
			{Workchain: 1, Shard: 13, SeqNo: 9, RootHash: []byte{0, 1, 2}, FileHash: bytes.Repeat([]byte{0x71}, 80)},
		} {
			want := fmt.Sprintf("%s_(%d,%016x,%d):%x:%x", kind, id.Workchain, uint64(id.Shard), id.SeqNo, id.RootHash, id.FileHash)
			if got := EntryName(kind, id); got != want {
				t.Fatalf("got %q want %q", got, want)
			}
		}
	}
}

func TestAppendLayoutAcrossInlineBoundary(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "package")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	a, err := NewAppender(file)
	if err != nil {
		t.Fatal(err)
	}
	var entries []Entry
	for _, nameLen := range []int{0, 172, 1016, 1017, MaxNameSize} {
		for _, n := range []int{0, 1, 843, 844, 845, 8192} {
			e := Entry{Name: strings.Repeat("b", nameLen), Data: bytes.Repeat([]byte{byte(n)}, n)}
			before := a.Size()
			ptr, err := a.Append(e.Name, e.Data)
			if err != nil {
				t.Fatal(err)
			}
			want := before + EntryHeaderSize + int64(nameLen)
			if ptr.Offset != want || ptr.Size != int64(n) || a.Size() != want+int64(n) {
				t.Fatalf("offset mismatch: %+v", ptr)
			}
			entries = append(entries, e)
		}
	}
	if _, err = a.Append(strings.Repeat("x", MaxNameSize+1), nil); err == nil {
		t.Fatal("oversized name")
	}
	data, err := io.ReadAll(io.NewSectionReader(file, 0, a.Size()+1))
	if err != nil || !bytes.Equal(data, buildPack(entries)) {
		t.Fatalf("unexpected archive contents: %v", err)
	}
	ro, err := os.Open(file.Name())
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	denied, err := NewAppender(ro)
	if err != nil {
		t.Fatal(err)
	}
	before := denied.Size()
	if _, err = denied.Append("read-only", []byte{1}); err == nil || denied.Size() != before {
		t.Fatalf("offset advanced on failure: %v", err)
	}
}
