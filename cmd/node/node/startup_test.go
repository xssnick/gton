package node

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"net"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/xssnick/gton"
	nodeconfig "github.com/xssnick/gton/cmd/node/config"
	"github.com/xssnick/gton/service/hooks"
	"github.com/xssnick/gton/service/p2p"
	"github.com/xssnick/gton/service/validator"
	"github.com/xssnick/gton/service/validator/groups"
	"github.com/xssnick/gton/service/validator/msgpool"

	"github.com/rs/zerolog"
	"github.com/xssnick/tonutils-go/adnl/dht"
	"github.com/xssnick/tonutils-go/adnl/keys"
	"github.com/xssnick/tonutils-go/liteclient"
	"github.com/xssnick/tonutils-go/tl"
)

func TestLiteServerSendQueueSize(t *testing.T) {
	if liteserverSendQueueSize != 2048 {
		t.Fatalf("liteserver send queue size = %d, want %d", liteserverSendQueueSize, 2048)
	}
}

func TestComposeExtensionsExcludesBuiltInAPIs(t *testing.T) {
	var initialized []string
	factory := func(name string) hooks.ExtensionFactory {
		return func(hooks.Node) (hooks.Extension, error) {
			initialized = append(initialized, name)
			return startupTestExtension{}, nil
		}
	}

	runOpts := gton.NodeOptions{
		Extension: factory("configured"),
		HTTPAPI:   &gton.HTTPAPIOptions{ListenAddr: "127.0.0.1:8081"},
		Liteserver: &gton.LiteserverOptions{
			ListenAddr: "127.0.0.1:7445",
		},
	}
	composeExtensions(&runOpts, []hooks.ExtensionFactory{factory("argument")})

	if runOpts.Extension == nil {
		t.Fatal("expected composed external extension factory")
	}
	if _, err := runOpts.Extension(hooks.Node{}); err != nil {
		t.Fatalf("initialize composed extensions: %v", err)
	}
	if len(initialized) != 2 || initialized[0] != "argument" || initialized[1] != "configured" {
		t.Fatalf("initialized factories = %v, want [argument configured]", initialized)
	}
}

type startupTestExtension struct{}

func (startupTestExtension) Start(context.Context) error { return nil }
func (startupTestExtension) Close(context.Context) error { return nil }
func (startupTestExtension) OnBlockApplied(context.Context, hooks.BlockAppliedEvent) error {
	return nil
}
func (startupTestExtension) OnExternalMessage(context.Context, hooks.ExternalMessageEvent) error {
	return nil
}
func (startupTestExtension) OnBlockReceived(context.Context, hooks.BlockReceivedEvent) error {
	return nil
}

func TestParseNodeFlagsRejectsNegativeArchivePrefetchWindows(t *testing.T) {
	_, _, err := parseNodeFlags([]string{"--archive-prefetch-windows=-1"}, &bytes.Buffer{})
	if err == nil {
		t.Fatal("expected negative archive prefetch windows error")
	}
	if err.Error() != "archive prefetch windows cannot be negative: -1" {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestParseNodeFlagsMempoolLimits(t *testing.T) {
	options, _, err := parseNodeFlags(nil, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	if options.Messages.MempoolLimit != msgpool.DefaultMempoolLimit ||
		options.Messages.MempoolBytesLimit != msgpool.DefaultMempoolBytesLimit {
		t.Fatalf("default mempool limits = %+v", options.Messages)
	}

	options, _, err = parseNodeFlags([]string{
		"--mempool-max-messages", "20000",
		"--mempool-max-bytes", "1000000",
	}, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	if options.Messages.MempoolLimit != 20000 || options.Messages.MempoolBytesLimit != 1000000 {
		t.Fatalf("mempool limits = %+v", options.Messages)
	}

	for _, flag := range []string{"--mempool-max-messages=0", "--mempool-max-bytes=-1"} {
		if _, _, err = parseNodeFlags([]string{flag}, &bytes.Buffer{}); err == nil {
			t.Fatalf("%s was accepted", flag)
		}
	}
}

func TestParseNodeFlagsValidatorControlPubkey(t *testing.T) {
	_, commands, err := parseNodeFlags([]string{"--validator-control-pubkey"}, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	if !commands.validatorControlPubkey {
		t.Fatal("validator control public key command was not enabled")
	}
}

func TestParseNodeFlagsConsensusADNLID(t *testing.T) {
	_, commands, err := parseNodeFlags([]string{"--consensus-adnl-id"}, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	if !commands.consensusADNLID || commands.adnlID {
		t.Fatalf("consensus ADNL ID command = %+v", commands)
	}
}

func TestParseNodeFlagsGenesisOverridesAndDHTDescriptor(t *testing.T) {
	options, commands, err := parseNodeFlags([]string{
		"--data-dir", "seeded-data",
		"--global-config-file", "local-global.json",
		"--dht-descriptor",
	}, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	if options.DataDir != "seeded-data" || options.GlobalConfigFile != "local-global.json" {
		t.Fatalf("startup overrides = %#v", options)
	}
	if !commands.dhtDescriptor {
		t.Fatal("DHT descriptor command was not enabled")
	}
}

func TestParseNodeFlagsUnsafeRotations(t *testing.T) {
	options, _, err := parseNodeFlags([]string{
		"--unsafe-catchain-rotate", "100:7:1",
		"--unsafe-catchain-rotate=200:8:4294967295",
	}, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	want := []groups.UnsafeRotationRule{
		{FromMasterchainSeqno: 100, CatchainSeqno: 7, ID: 1},
		{FromMasterchainSeqno: 200, CatchainSeqno: 8, ID: 4294967295},
	}
	if !slices.Equal(options.UnsafeRotations, want) {
		t.Fatalf("unsafe rotations = %+v, want %+v", options.UnsafeRotations, want)
	}

	for _, value := range []string{"", "100", "100:7", "100:7:1:2", "100:7:", "-1:7:1", "100:7:4294967296", "100:x:1"} {
		if _, _, err = parseNodeFlags([]string{"--unsafe-catchain-rotate", value}, &bytes.Buffer{}); err == nil {
			t.Fatalf("unsafe rotation %q was accepted", value)
		}
	}
}

func TestStartPprofRejectsOccupiedAddress(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on pprof test address: %v", err)
	}
	defer listener.Close()

	addr := listener.Addr().String()
	err = startPprof(t.Context(), zerolog.Nop(), addr)
	if err == nil {
		t.Fatal("expected occupied pprof address error")
	}
	if !strings.Contains(err.Error(), "listen pprof on "+addr) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestWriteLiteServerPublicKey(t *testing.T) {
	seed := bytes.Repeat([]byte{0x42}, ed25519.SeedSize)
	cfg := nodeconfig.Config{Lite: nodeconfig.Lite{Key: seed}}

	var out bytes.Buffer
	if err := writeLiteServerPublicKey(&out, cfg, "config.json"); err != nil {
		t.Fatalf("write liteserver public key: %v", err)
	}

	publicKey := ed25519.NewKeyFromSeed(seed).Public().(ed25519.PublicKey)
	want := base64.StdEncoding.EncodeToString(publicKey) + "\n"
	if out.String() != want {
		t.Fatalf("stdout = %q, want %q", out.String(), want)
	}
}

func TestWriteADNLID(t *testing.T) {
	seed := bytes.Repeat([]byte{0x24}, ed25519.SeedSize)
	cfg := nodeconfig.Config{ADNL: nodeconfig.ADNL{Key: seed}}

	var out bytes.Buffer
	if err := writeADNLID(&out, cfg.ADNL, "config.json"); err != nil {
		t.Fatalf("write ADNL id: %v", err)
	}

	privateKey := ed25519.NewKeyFromSeed(seed)
	id, err := tl.Hash(keys.PublicKeyED25519{Key: privateKey.Public().(ed25519.PublicKey)})
	if err != nil {
		t.Fatalf("hash ADNL id: %v", err)
	}
	want := base64.StdEncoding.EncodeToString(id) + "\n"
	if out.String() != want {
		t.Fatalf("stdout = %q, want %q", out.String(), want)
	}
}

func TestWriteDHTDescriptor(t *testing.T) {
	seed := bytes.Repeat([]byte{0x25}, ed25519.SeedSize)
	cfg := nodeconfig.Config{
		ADNL: nodeconfig.ADNL{ExternalAddr: "127.0.0.1:30303"},
		DHT:  nodeconfig.DHT{Key: seed, ListenAddr: "0.0.0.0:30304"},
	}

	var out bytes.Buffer
	if err := writeDHTDescriptor(&out, cfg, "config.json", time.Unix(1_700_000_000, 0)); err != nil {
		t.Fatal(err)
	}
	var descriptor liteclient.DHTNode
	if err := json.Unmarshal(out.Bytes(), &descriptor); err != nil {
		t.Fatal(err)
	}
	global := &liteclient.GlobalConfig{DHT: liteclient.DHTConfig{
		StaticNodes: liteclient.DHTNodes{Nodes: []liteclient.DHTNode{descriptor}},
	}}
	nodes, err := dht.BootstrapNodesFromConfig(global)
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 1 {
		t.Fatalf("parsed DHT nodes = %d", len(nodes))
	}
	if err = nodes[0].CheckSignature(); err != nil {
		t.Fatalf("verify DHT descriptor: %v", err)
	}
	if descriptor.AddrList.Addrs[0].Port != 30304 {
		t.Fatalf("DHT descriptor port = %d", descriptor.AddrList.Addrs[0].Port)
	}
}

func TestWriteValidatorControlPublicKey(t *testing.T) {
	seed := bytes.Repeat([]byte{0x31}, ed25519.SeedSize)
	cfg := nodeconfig.Config{Validator: nodeconfig.Validator{
		Control: nodeconfig.ValidatorControl{Key: seed},
	}}

	var out bytes.Buffer
	if err := writeValidatorControlPublicKey(&out, cfg, "config.json"); err != nil {
		t.Fatalf("write validator control public key: %v", err)
	}

	serialized, err := base64.StdEncoding.DecodeString(strings.TrimSpace(out.String()))
	if err != nil {
		t.Fatal(err)
	}
	var publicKey any
	if _, err = tl.Parse(&publicKey, serialized, true); err != nil {
		t.Fatalf("parse boxed validator control public key: %v", err)
	}
	got, ok := publicKey.(keys.PublicKeyED25519)
	if !ok {
		t.Fatalf("public key type = %T", publicKey)
	}
	want := ed25519.NewKeyFromSeed(seed).Public().(ed25519.PublicKey)
	if !bytes.Equal(got.Key, want) {
		t.Fatalf("public key = %x, want %x", got.Key, want)
	}
}

func TestWriteValidatorControlPublicKeyRejectsMissingKey(t *testing.T) {
	var out bytes.Buffer
	err := writeValidatorControlPublicKey(&out, nodeconfig.Config{}, "config.json")
	if err == nil {
		t.Fatal("missing validator control key was accepted")
	}
	if err.Error() != "validator control key is missing in config.json" {
		t.Fatalf("unexpected error: %v", err)
	}
	if out.Len() != 0 {
		t.Fatalf("stdout = %q, want empty output", out.String())
	}
}

func TestParsePlumtreeStatsFile(t *testing.T) {
	for _, flag := range []string{"--collect-plumtree-stats", "--plumtree-stats-file"} {
		options, _, err := parseNodeFlags([]string{flag, "stats.jsonl"}, &bytes.Buffer{})
		if err != nil || options.Node.P2P.PlumtreeStatsFile != "stats.jsonl" {
			t.Fatalf("%s: got path %q, error %v", flag, options.Node.P2P.PlumtreeStatsFile, err)
		}
	}
}

func TestParsePublicRebroadcastOptions(t *testing.T) {
	id := strings.Repeat("af", 32)
	cert := id + "=AQI="
	flag := "--public-rebroadcast-certificate"
	options, _, err := parseNodeFlags([]string{"--public-rebroadcast", "--public-rebroadcast-fanout", "80", flag, cert}, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	opts := options.Node.P2P
	if !opts.PublicRebroadcast || opts.PublicRebroadcastFanout != 80 || len(opts.PublicRebroadcastCertificates) != 1 {
		t.Fatalf("unexpected relay configuration %+v", opts)
	}
	for id, raw := range opts.PublicRebroadcastCertificates {
		if !bytes.Equal(id[:], bytes.Repeat([]byte{0xaf}, 32)) || !bytes.Equal(raw, []byte{1, 2}) {
			t.Fatalf("relay certificate for %x decoded to %x", id[:], raw)
		}
	}
	for _, args := range [][]string{
		{"--public-rebroadcast-fanout", "0"}, {flag, "af=AQI="},
		{flag, id + "=?"}, {flag, cert, flag, cert},
	} {
		if _, _, err := parseNodeFlags(args, &bytes.Buffer{}); err == nil {
			t.Fatalf("accepted invalid relay arguments %q", args)
		}
	}
}

func TestSharedRuntimeOptionsFollowFlags(t *testing.T) {
	options, _, err := parseNodeFlags([]string{
		"--unsafe-catchain-rotate", "100:7:1",
		"--mempool-max-messages", "20000",
		"--mempool-max-bytes", "1000000",
	}, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}

	got := options.sharedRuntimeOptions(3)
	want := validator.SharedRuntimeOptions{
		Groups: groups.TrackerOptions{
			MaximalVerticalSeqno: 3,
			UnsafeRotations:      []groups.UnsafeRotationRule{{FromMasterchainSeqno: 100, CatchainSeqno: 7, ID: 1}},
		},
		Messages: msgpool.Config{MempoolLimit: 20000, MempoolBytesLimit: 1000000},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("runtime options = %+v, want %+v", got, want)
	}
}

func TestParseNodeFlagsQueryLimits(t *testing.T) {
	options, _, err := parseNodeFlags(nil, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	if options.Node.P2P.QueryLimits != p2p.DefaultQueryLimits() {
		t.Fatalf("default query limits = %+v", options.Node.P2P.QueryLimits)
	}

	options, _, err = parseNodeFlags([]string{
		"--fullnode-ratelimit-window-size", "0.5",
		"--fullnode-ratelimit-global", "1",
		"--fullnode-ratelimit-heavy", "2",
		"--fullnode-ratelimit-medium", "3",
		"--fullnode-ratelimit-small", "4",
		"--fullnode-ratelimit-window-size-protected", "0",
		"--fullnode-ratelimit-heavy-protected", "0",
		"--fullnode-ratelimit-small-custom", "1000",
	}, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	want := p2p.DefaultQueryLimits()
	want.Public = p2p.QueryLimit{Window: 500 * time.Millisecond, Global: 1, Heavy: 2, Medium: 3, Small: 4}
	want.Protected.Window = 0
	want.Protected.Heavy = 0
	want.Custom.Small = 1000
	if options.Node.P2P.QueryLimits != want {
		t.Fatalf("query limits = %+v, want %+v", options.Node.P2P.QueryLimits, want)
	}

	for _, value := range []string{"-1", "NaN", "+Inf", "86401", "1s", ""} {
		if _, _, err = parseNodeFlags([]string{"--fullnode-ratelimit-window-size=" + value}, &bytes.Buffer{}); err == nil {
			t.Fatalf("window size %q was accepted", value)
		}
	}
	if _, _, err = parseNodeFlags([]string{"--fullnode-ratelimit-small-custom=-1"}, &bytes.Buffer{}); err == nil {
		t.Fatal("negative limit was accepted")
	}
}

// The config defines only a part of the p2p options. What the command line set
// has to survive its merge.
func TestP2PFlagsSurviveConfig(t *testing.T) {
	options, _, err := parseNodeFlags([]string{
		"--public-rebroadcast",
		"--public-rebroadcast-fanout", "80",
		"--public-rebroadcast-certificate", strings.Repeat("ab", 32) + "=AQI=",
		"--plumtree-stats-file", "stats.jsonl",
		"--fullnode-ratelimit-small", "7",
	}, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}

	var cfg nodeconfig.Config
	cfg.TON.SyncBefore = 3600
	cfg.ADNL.ListenAddr = "127.0.0.1:30303"
	runtimeOpts, err := cfg.RuntimeOptions(options.Node)
	if err != nil {
		t.Fatal(err)
	}

	opts := runtimeOpts.Node.P2P
	if !opts.PublicRebroadcast || opts.PublicRebroadcastFanout != 80 ||
		len(opts.PublicRebroadcastCertificates) != 1 || opts.PlumtreeStatsFile != "stats.jsonl" {
		t.Fatalf("relay options were lost: %+v", opts)
	}
	if opts.QueryLimits != options.Node.P2P.QueryLimits || opts.QueryLimits.Public.Small != 7 {
		t.Fatalf("query limits were lost: %+v", opts.QueryLimits)
	}
	if opts.ListenAddr != "127.0.0.1:30303" {
		t.Fatalf("listen address = %q", opts.ListenAddr)
	}
}
