package httpapi

import (
	"bytes"
	"encoding/base64"
	"testing"

	"github.com/xssnick/tonutils-go/tvm/cell"
)

func TestTransactionEncodingMatchesStandardBase64(t *testing.T) {
	for _, n := range []int{0, 1, 31, 32, 33, 34, 120} {
		input := bytes.Repeat([]byte{0xfb}, n)
		if got, want := tonHash(input), base64.StdEncoding.EncodeToString(input); got != want {
			t.Fatalf("length %d: %s vs %s", n, got, want)
		}
	}
	if messageBodyHash(nil) != base64.StdEncoding.EncodeToString(make([]byte, 32)) {
		t.Fatal("absent body hash")
	}
	root := cell.BeginCell().MustStoreUInt(7, 8).EndCell()
	if messageBodyHash(root) != base64.StdEncoding.EncodeToString(root.Hash()) {
		t.Fatal("body hash")
	}
}
