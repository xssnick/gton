package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

func TestMakeAndDumpRegistryState(t *testing.T) {
	dir := t.TempDir()
	input, output := filepath.Join(dir, "nodes.json"), filepath.Join(dir, "registry.boc")
	low := base64.StdEncoding.EncodeToString(make([]byte, 32))
	high := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{255}, 32))
	json := fmt.Sprintf(`{"@type":"registryState.state","nodes":[{"@type":"registryState.node","adnl_id":%q,"roles":"3"},{"adnl_id":%q,"roles":-2147483648}]}`, low, high)
	if err := os.WriteFile(input, []byte(json), 0o644); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	if err := run(context.Background(), []string{"make-registry-state", "--input-json", input, "--output-boc", output}, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	// Reference Fift dictionary builders and mode-0 BOC for roles 3 and 1<<31
	// at the minimum and maximum ADNL key, following utils/make-registry-state.cpp.
	const golden = "b5ee9c7201010a0100620002119bc722a99ffffffff0010202012003040209c0c74297c005060023dff59078f7c00000006000000000000000080023fff59078f7d000000000000000000000000802012007080009ca4882d5100201ce09090009f00000000600090000000060"
	if hex.EncodeToString(raw) != golden {
		t.Fatalf("registry BOC differs from native Fift: %x", raw)
	}
	if err := run(context.Background(), []string{"dump-validator-registry", "-i", output}, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	for _, fragment := range []string{"Last validator set update seqno: 4294967295", "roles=3 (collator, protected-overlay)", "roles=2147483648", "Votings:"} {
		if !strings.Contains(stdout.String(), fragment) {
			t.Fatalf("missing %q in dump %s", fragment, stdout.String())
		}
	}
	for _, invalid := range []string{
		fmt.Sprintf(`{"nodes":[{"adnl_id":%q},{"adnl_id":%q}]}`, low, low),
		fmt.Sprintf(`{"nodes":[{"adnl_id":%q,"roles":2147483648}]}`, low),
		`{"nodes":[{"adnl_id":[],"roles":0}]}`, `{"nodes":[{"adnl_id":"AA=="}]}`, `null`,
	} {
		if err := os.WriteFile(input, []byte(invalid), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := run(context.Background(), []string{"make-registry-state", "-i", input, "-o", output}, &stdout, &stderr); err == nil {
			t.Fatalf("invalid input accepted: %s", invalid)
		}
		raw, err := os.ReadFile(output)
		if err != nil || hex.EncodeToString(raw) != golden {
			t.Fatalf("failed input changed existing BOC: %v", err)
		}
	}
}

func TestDumpRegistryVoteAndConfig(t *testing.T) {
	dir := t.TempDir()
	makeCell := func(value any) *cell.Cell {
		t.Helper()
		c, err := tlb.ToCell(value)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	config := filepath.Join(dir, "config.boc")
	// Testnet parameter 46 at masterchain seqno 99801159.
	wire, err := base64.StdEncoding.DecodeString("te6cckEBBAEAWAABYzYBFj8YEzEgAgRVH3awVXgStK6ii0X+AlE8bDZpXVFTReI9V0AAA4QUCVAvkAAAAAliAQIB0gIDABk4Z8tKRoLGgsAAABkgABk4Z8tKQ0FDQUAAABkg2BCDFw==")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(config, wire, 0o644); err != nil {
		t.Fatal(err)
	}
	votings := cell.NewDict(320)
	key := cell.BeginCell().MustStoreUInt(1, 256).MustStoreUInt(1, 32).MustStoreUInt(2, 32).EndCell()
	ballot := makeCell(&tlb.ValidatorRegistryVoting{
		EndsAt: 1000, VotedWeight: 3, RequiredWeight: 7, IsReverse: true,
		Votes: cell.BeginCell().EndCell(), ValidatorSet: makeCell(&tlb.ValidatorSetExt{TotalWeight: 10}),
	})
	if err = votings.Set(key, ballot); err != nil {
		t.Fatal(err)
	}
	state := makeCell(&tlb.ValidatorRegistryStorageV2{Votings: votings, Extra: cell.BeginCell().EndCell()})
	input := filepath.Join(dir, "data.boc")
	if err = os.WriteFile(input, state.ToBOC(), 0o644); err != nil {
		t.Fatal(err)
	}
	var stdout bytes.Buffer
	if err = run(context.Background(), []string{"dump-validator-registry", "--input-boc", input, "--config-boc", config}, &stdout, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	for _, fragment := range []string{"-1:181331200204551f76b0557812b4aea28b45fe02513c6c36695d515345e23d57", "threshold_add=6667", "threshold_remove=3333", "roles_add=1 (collator)", "roles_remove=2 (protected-overlay)", "reverse=true", "voted_weight=3 required_weight=7 total_weight=10"} {
		if !strings.Contains(stdout.String(), fragment) {
			t.Fatalf("missing %q in dump %s", fragment, stdout.String())
		}
	}
}
