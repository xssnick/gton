package config

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/xssnick/gton/service"
)

const (
	DefaultPath                             = "config.json"
	DefaultGlobalConfigPath                 = "global.config.json"
	DefaultGlobalConfigURL                  = "https://ton-blockchain.github.io/global.config.json"
	DefaultSyncBefore                       = 6 * time.Hour
	ArchiveFromZeroSyncBefore               = int64(-1)
	DefaultStateTTL                         = 2 * 24 * time.Hour
	DefaultArchiveTTL                       = 7 * 24 * time.Hour
	DefaultNextCheckpointBlocks             = int64(400)
	DefaultArchiveCheckpointBlocks          = int64(2000)
	DefaultCheckpointBytes                  = int64(512 << 20)
	DefaultSyncBackpressureWindows          = int64(4)
	DefaultCellTotalCache                   = int64(8 << 30)
	DefaultDecodedCellCacheEnabled          = true
	DefaultDecodedCellCacheShards           = int64(64)
	DefaultDecodedCellCacheEntries          = int64(128 << 10)
	DefaultCellRecordCacheBytes             = int64(4 << 30)
	DefaultCellShardMemTable                = int64(256 << 20)
	DefaultCellMemTableStopWritesThreshold  = int64(4)
	DefaultLargeBOCShardReadWorkers         = int64(2)
	DefaultPersistentStateLargeBOCBatchSize = int64(512 << 10)
	DefaultArtifactFileMaxOpen              = int64(512)
	DefaultLiteMasterBlockCache             = 32
	DefaultLiteShardBlockCache              = 128
	DefaultLiteListen                       = "0.0.0.0:7445"
	DefaultLiteSendMessageBroadcastMaxDelay = 100 * time.Millisecond
	DefaultLiteSendMessageBroadcastFanout   = 5
	MinLiteSendMessageBroadcastFanout       = 3
	MaxLiteSendMessageBroadcastFanout       = 20
	DefaultHTTPAPIListen                    = "0.0.0.0:8081"
	DefaultHTTPAPIRequestTimeout            = 10 * time.Second
	DefaultValidatorControlListen           = "127.0.0.1:3030"
	DefaultMetricsNamespace                 = "gton"
	DefaultMetricsListen                    = "127.0.0.1:9090"
	defaultStorageDir                       = "data"
	defaultADNLPort                         = 30303
	defaultADNLListen                       = "0.0.0.0:30303"
	defaultDHTListen                        = "0.0.0.0:30304"
	defaultConsensusADNLPort                = 30305
	defaultConsensusADNLListen              = "0.0.0.0:30305"
	privateKeySeedSize                      = 32
	externalIPHTTPClient                    = 5 * time.Second
	globalConfigHTTPClient                  = 30 * time.Second
	ipAPILookupURL                          = "http://ip-api.com/json/?fields=status,message,query"
)

// MaxDecodedCellCacheEntries is the ceiling on the decoded cell cache.
//
// This knob is an entry count precisely because its cost is GC mark work, which
// tracks the live object COUNT and is paid on every collection: an entry is
// roughly 10 live objects. The derivation that used to size the cache was
// clamped here, and when the derivation was removed the clamp went with it,
// leaving the knob unbounded above — so a config could put back exactly the
// object count the resize removed, one heap at a time. 1 Mi entries is the same
// ceiling the clamp had: about 10 M live objects and ~820 MiB.
const MaxDecodedCellCacheEntries = int64(1 << 20)

// MaxCellRecordCacheBytes is a typo guard, not a tuning ceiling: the record
// cache's arenas live outside the GC (malloc under cgo), so nothing in the Go
// runtime pushes back on an absurd value — a config asking for more than 1 TiB
// of record arena is a mistake and is rejected at load.
const MaxCellRecordCacheBytes = int64(1 << 40)

var ErrConfigMissingWithExistingStorage = errors.New("config file is missing while storage metadata exists")

type Config struct {
	TON                       TON             `json:"ton"`
	ADNL                      ADNL            `json:"adnl"`
	ConsensusADNL             *ConsensusADNL  `json:"consensus_adnl,omitempty"`
	DHT                       DHT             `json:"dht"`
	Lite                      Lite            `json:"liteserver"`
	HTTPAPI                   HTTPAPI         `json:"http_api"`
	Storage                   Storage         `json:"storage"`
	Metrics                   Metrics         `json:"metrics"`
	Validator                 Validator       `json:"validator"`
	Collator                  Collator        `json:"collator"`
	CustomOverlays            []CustomOverlay `json:"custom_overlays"`
	DisableStateSerialization bool            `json:"disable_state_serialization"`
}

// Validator contains only operator-owned validator identity and lifecycle
// policy. Protocol timing and mempool limits follow network and implementation
// defaults instead of becoming local consensus knobs.
type Validator struct {
	Enabled           bool             `json:"enabled"`
	Control           ValidatorControl `json:"control"`
	Collators         [][]byte         `json:"collators,omitempty"`
	RegisterCollators [][]byte         `json:"register_collators,omitzero"`
}

// ValidatorControl configures the authenticated validator-engine-compatible
// TCP endpoint. Validator signing keys are deliberately absent: they live in
// the validator database and are created through this endpoint.
type ValidatorControl struct {
	ListenAddr string                   `json:"listen_addr"`
	Key        []byte                   `json:"key"`
	Clients    []ValidatorControlClient `json:"clients"`
}

type ValidatorControlClient struct {
	ID          []byte `json:"id"`
	Permissions uint32 `json:"permissions"`
}

// Collator configures the independent standalone delegated collator. It uses
// consensus_adnl when enabled and does not serve the local validator mode.
type Collator struct {
	Enabled            bool                       `json:"enabled"`
	ValidatorAllowlist CollatorValidatorAllowlist `json:"validator_allowlist"`
}

type CollatorValidatorAllowlist struct {
	Enabled bool     `json:"enabled"`
	ADNLIDs [][]byte `json:"adnl_ids"`
}

type TON struct {
	GlobalConfigPath string `json:"global_config_path"`
	SyncBefore       int64  `json:"sync_before"`
	SyncUntil        int64  `json:"sync_until"`
	StateTTL         int64  `json:"state_ttl"`
	ArchiveTTL       int64  `json:"archive_ttl"`

	NextCheckpointBlocks    int64 `json:"next_checkpoint_blocks"`
	ArchiveCheckpointBlocks int64 `json:"archive_checkpoint_blocks"`
	CheckpointBytes         int64 `json:"checkpoint_bytes"`
	SyncBackpressureWindows int64 `json:"sync_backpressure_windows"`
}

type ADNL struct {
	Key          []byte `json:"key"`
	ListenAddr   string `json:"listen_addr"`
	ExternalAddr string `json:"external_addr"`
}

type ConsensusADNL struct {
	Enabled bool `json:"enabled"`
	ADNL
}

type DHT struct {
	Key        []byte `json:"key"`
	ListenAddr string `json:"listen_addr"`
}

type Lite struct {
	Enabled                            bool       `json:"enabled"`
	NonFinalEnabled                    bool       `json:"non_final_enabled"`
	AllowDuplicateExternals            bool       `json:"allow_duplicate_externals"`
	Key                                []byte     `json:"key"`
	ListenAddr                         string     `json:"listen_addr"`
	MasterBlockCache                   int        `json:"master_block_cache"`
	ShardBlockCache                    int        `json:"shard_block_cache"`
	SendMessageBroadcastBytesPerSecond int64      `json:"send_message_broadcast_bytes_per_second"`
	SendMessageBroadcastMaxDelayMS     int64      `json:"send_message_broadcast_max_delay_ms"`
	SendMessageBroadcastFanout         int        `json:"send_message_broadcast_fanout"`
	Limits                             LiteLimits `json:"limits"`
}

type LiteLimits struct {
	CapacityPerIP       int64   `json:"capacity_per_ip"`
	CoolingPerSec       float64 `json:"cooling_per_sec"`
	MaxConnectionsPerIP int64   `json:"max_connections_per_ip"`
	MaxKeepAliveSeconds int64   `json:"max_keep_alive_seconds"`
	// MaxWaitsPerIP caps parked waitMasterchainSeqno requests per client
	// address; 0 applies the default of 256.
	MaxWaitsPerIP int64 `json:"max_waits_per_ip"`
}

type HTTPAPI struct {
	Enabled               bool   `json:"enabled"`
	ListenAddr            string `json:"listen_addr"`
	RequestTimeoutSeconds int64  `json:"request_timeout_seconds"`
}

type Storage struct {
	Dir string `json:"dir"`

	// CellTotalCacheSize is the PEBBLE block cache budget for celldb, in bytes.
	// It sizes an opaque allocation inside pebble: compressed blocks, cheap for
	// the Go GC because it is one big arena rather than millions of objects.
	// It has no influence on the decoded cell cache below — different tier,
	// different cost model. This is where bulk capacity belongs.
	CellTotalCacheSize int64 `json:"cell_total_cache_size"`

	// The decoded cell cache holds fully decoded *cell.Cell trees. Unlike the
	// pebble cache above, every entry is a live Go object graph that each GC mark
	// cycle has to walk, so its cost is measured in LIVE OBJECTS and the knob
	// that bounds it is an entry count, not a byte budget. That is why the
	// default is small: capacity here is paid for on every collection.
	//
	// There is ONE cache, shared by every consumer — lightserver, archive import,
	// sync, state download, collation and validation. It is not splittable per
	// consumer as a sizing decision: the collator and the validator must receive
	// the same *cell.Cell for a given parent (the validator compares tip states
	// by pointer), and two caches cannot both supply one object.
	//
	// Previously ONE knob drove both this Go cache and the pebble byte budget
	// above: entries were derived as cell_total_cache_size / bytes_per_entry.
	// Raising the pebble cache — the ordinary thing to do on a big machine —
	// therefore silently multiplied live Go objects, and the 16 KiB divisor
	// corresponded to nothing about a cell (a decoded cell is ~104 B of Cell
	// plus ~48 B of meta plus a body slice and its ref placeholders).
	DecodedCellCacheEnabled bool  `json:"decoded_cell_cache_enabled"`
	DecodedCellCacheShards  int64 `json:"decoded_cell_cache_shards"`
	DecodedCellCacheEntries int64 `json:"decoded_cell_cache_entries"`

	// CellRecordCacheBytes budgets the encoded cell RECORD cache, in BYTES —
	// the tier between the decoded cell cache above and the pebble block cache:
	// raw celldb records, pre-decode, in a ring of regions allocated OUTSIDE
	// the GC under cgo (Go-heap noscan bytes under cgo=0, where the budget then
	// counts as live heap for GOGC/GOMEMLIMIT). Bytes, not entries, because
	// this tier's memory has no per-object GC cost — its ring-of-regions design
	// is byte-denominated — and the derived lookup index adds ~22-25% on top of
	// this budget.
	//
	// 0 DISABLES the tier. The default applies when the field is ABSENT:
	// defaultConfig prefills it, so a config written before the knob existed
	// gets the default and an operator's explicit zero is honoured as off.
	CellRecordCacheBytes int64 `json:"cell_record_cache_bytes"`

	// ServiceDecodedCellCacheEntries is the FORMER name of the knob directly
	// above, from the period when there were two caches and this one sized the
	// non-collation half. It is still honoured — an operator who deliberately
	// tuned it should not silently lose the value on upgrade — and warned about,
	// so the name gets corrected once rather than carried forever. If both are
	// set, decoded_cell_cache_entries wins and this one is reported as ignored.
	ServiceDecodedCellCacheEntries int64 `json:"service_decoded_cell_cache_entries,omitempty"`

	// Deprecated and ignored. Every one of these sized something that no longer
	// exists, and none can be reinterpreted:
	//
	//   - operation_decoded_cell_cache_entries sized the second decoded cache.
	//     There is no second cache. Folding it into the single one would either
	//     halve or double an operator's stated intent depending on which knob
	//     they had tuned, so it is dropped rather than guessed at.
	//   - bytes_per_entry has the wrong unit for an entry count.
	//   - min/max_entries clamped a derivation that no longer happens; a stock
	//     config carries min_entries = 65536, so honouring it would override any
	//     smaller value an operator sets today.
	//
	// They remain explicit fields for range checks and startup deprecation
	// warnings when loading older configs.
	// omitempty keeps them out of newly written configs, so they fade out on
	// their own instead of being re-emitted forever.
	OperationDecodedCellCacheEntries int64 `json:"operation_decoded_cell_cache_entries,omitempty"`
	DecodedCellCacheBytesPerEntry    int64 `json:"decoded_cell_cache_bytes_per_entry,omitempty"`
	DecodedCellCacheMinEntries       int64 `json:"decoded_cell_cache_min_entries,omitempty"`
	DecodedCellCacheMaxEntries       int64 `json:"decoded_cell_cache_max_entries,omitempty"`

	CellShardMemTableSize            int64 `json:"cell_shard_memtable_size"`
	CellMemTableStopWritesThreshold  int64 `json:"cell_memtable_stop_writes_threshold"`
	LargeBOCShardReadWorkers         int64 `json:"large_boc_shard_read_workers"`
	PersistentStateLargeBOCBatchSize int64 `json:"persistent_state_large_boc_batch_size"`
	PersistentStateKeepRecent        int64 `json:"persistent_state_keep_recent"`
	StateSerializeOnePass            bool  `json:"state_serialize_one_pass"`
	ArtifactFileMaxOpen              int64 `json:"artifact_file_max_open"`
}

type LiteSendMessageBroadcastCapacity struct {
	BytesPerSecond int64
	MaxDelay       time.Duration
}

type HTTPAPIOptions struct {
	RequestTimeout time.Duration
}

type Metrics struct {
	Enabled    bool   `json:"enabled"`
	ListenAddr string `json:"listen_addr"`
	Namespace  string `json:"namespace"`
}

type CustomOverlay struct {
	Name              string               `json:"name"`
	Nodes             []CustomOverlayNode  `json:"nodes"`
	SenderShards      []CustomOverlayShard `json:"sender_shards"`
	SkipPublicMsgSend bool                 `json:"skip_public_msg_send"`
	UseQUIC           bool                 `json:"use_quic"`
	SendQueries       bool                 `json:"send_queries"`
}

type CustomOverlayNode struct {
	ADNLID            []byte `json:"adnl_id"`
	MsgSender         bool   `json:"msg_sender"`
	MsgSenderPriority int    `json:"msg_sender_priority"`
	BlockSender       bool   `json:"block_sender"`
	AcceptQueries     bool   `json:"accept_queries"`
	QUICIP            string `json:"quic_ip,omitempty"`
	QUICPort          int    `json:"quic_port,omitempty"`
}

type CustomOverlayShard struct {
	Workchain int32 `json:"workchain"`
	Shard     int64 `json:"shard"`
}

func defaultConfig() Config {
	return Config{
		TON: TON{
			GlobalConfigPath:        DefaultGlobalConfigPath,
			SyncBefore:              int64(DefaultSyncBefore / time.Second),
			StateTTL:                int64(DefaultStateTTL / time.Second),
			ArchiveTTL:              int64(DefaultArchiveTTL / time.Second),
			NextCheckpointBlocks:    DefaultNextCheckpointBlocks,
			ArchiveCheckpointBlocks: DefaultArchiveCheckpointBlocks,
			CheckpointBytes:         DefaultCheckpointBytes,
			SyncBackpressureWindows: DefaultSyncBackpressureWindows,
		},
		Lite: Lite{
			MasterBlockCache:               DefaultLiteMasterBlockCache,
			ShardBlockCache:                DefaultLiteShardBlockCache,
			SendMessageBroadcastMaxDelayMS: int64(DefaultLiteSendMessageBroadcastMaxDelay / time.Millisecond),
			SendMessageBroadcastFanout:     DefaultLiteSendMessageBroadcastFanout,
		},
		HTTPAPI: HTTPAPI{
			ListenAddr:            DefaultHTTPAPIListen,
			RequestTimeoutSeconds: int64(DefaultHTTPAPIRequestTimeout / time.Second),
		},
		Storage: Storage{
			CellTotalCacheSize:      DefaultCellTotalCache,
			DecodedCellCacheEnabled: DefaultDecodedCellCacheEnabled,
			DecodedCellCacheShards:  DefaultDecodedCellCacheShards,
			// DecodedCellCacheEntries is deliberately left at zero here, unlike
			// every knob around it. defaultConfig is the base Load decodes ON
			// TOP of, so a prefilled value is indistinguishable from one the
			// operator wrote — and this knob has a former name whose value must
			// only be honoured when the current name is ABSENT. Zero means
			// absent, decodedCellCacheOptionsFromConfig turns it into
			// DefaultDecodedCellCacheEntries, and generate() writes the real
			// value into a freshly created config so the knob is still visible
			// to an operator reading config.json.
			//
			// CellRecordCacheBytes is the opposite case, prefilled ON PURPOSE:
			// it has no former name to disambiguate, and prefilling is what
			// makes "absent = default 4 GiB" and "explicit 0 = off" two
			// different statements a JSON int64 can carry.
			CellRecordCacheBytes:             DefaultCellRecordCacheBytes,
			CellShardMemTableSize:            DefaultCellShardMemTable,
			CellMemTableStopWritesThreshold:  DefaultCellMemTableStopWritesThreshold,
			LargeBOCShardReadWorkers:         DefaultLargeBOCShardReadWorkers,
			PersistentStateLargeBOCBatchSize: DefaultPersistentStateLargeBOCBatchSize,
			PersistentStateKeepRecent:        service.DefaultPersistentStateKeepRecent,
			StateSerializeOnePass:            false,
			ArtifactFileMaxOpen:              DefaultArtifactFileMaxOpen,
		},
		Metrics: Metrics{
			Enabled:    true,
			ListenAddr: DefaultMetricsListen,
			Namespace:  DefaultMetricsNamespace,
		},
		Validator: Validator{
			Control: ValidatorControl{
				ListenAddr: DefaultValidatorControlListen,
				Clients:    []ValidatorControlClient{},
			},
		},
		CustomOverlays: []CustomOverlay{},
	}
}

func generate(ctx context.Context, externalIPLookup func(context.Context) (string, error)) (Config, error) {
	adnlSeed, err := generateSeed()
	if err != nil {
		return Config{}, fmt.Errorf("generate ADNL key: %w", err)
	}

	consensusADNLSeed, err := generateSeed()
	if err != nil {
		return Config{}, fmt.Errorf("generate consensus ADNL key: %w", err)
	}

	dhtSeed, err := generateSeed()
	if err != nil {
		return Config{}, fmt.Errorf("generate DHT key: %w", err)
	}

	liteSeed, err := generateSeed()
	if err != nil {
		return Config{}, fmt.Errorf("generate liteserver key: %w", err)
	}
	validatorControlSeed, err := generateSeed()
	if err != nil {
		return Config{}, fmt.Errorf("generate validator control key: %w", err)
	}

	externalIP, err := externalIPLookup(ctx)
	if err != nil {
		return Config{}, err
	}

	globalConfigPath, err := filepath.Abs(DefaultGlobalConfigPath)
	if err != nil {
		return Config{}, fmt.Errorf("resolve global config path: %w", err)
	}

	storageDir, err := filepath.Abs(defaultStorageDir)
	if err != nil {
		return Config{}, fmt.Errorf("resolve storage dir: %w", err)
	}

	// Generated keys, network addresses, the disabled consensus network,
	// resolved paths and decoded cell cache entry count differ from defaultConfig.
	cfg := defaultConfig()
	// defaultConfig leaves this zero so that Load can tell "absent" from
	// "written by the operator"; see the note there. A config file we create
	// ourselves has no such ambiguity, and spelling the value out keeps the knob
	// discoverable to whoever opens config.json.
	cfg.Storage.DecodedCellCacheEntries = DefaultDecodedCellCacheEntries
	cfg.TON.GlobalConfigPath = globalConfigPath
	cfg.ADNL = ADNL{
		Key:          adnlSeed,
		ListenAddr:   defaultADNLListen,
		ExternalAddr: net.JoinHostPort(externalIP, strconv.Itoa(defaultADNLPort)),
	}
	cfg.ConsensusADNL = &ConsensusADNL{
		ADNL: ADNL{
			Key:          consensusADNLSeed,
			ListenAddr:   defaultConsensusADNLListen,
			ExternalAddr: net.JoinHostPort(externalIP, strconv.Itoa(defaultConsensusADNLPort)),
		},
	}
	cfg.DHT = DHT{
		Key:        dhtSeed,
		ListenAddr: defaultDHTListen,
	}
	cfg.Lite.Key = liteSeed
	cfg.Lite.ListenAddr = DefaultLiteListen
	cfg.Storage.Dir = storageDir
	cfg.Validator.Control.Key = validatorControlSeed

	return cfg, nil
}

func LoadOrCreate(
	ctx context.Context,
	path string,
	externalIPLookup func(context.Context) (string, error),
) (LoadOrCreateResult, error) {
	if strings.TrimSpace(path) == "" {
		path = DefaultPath
	}

	cfg, err := Load(path)
	if err == nil {
		return LoadOrCreateResult{Config: cfg}, nil
	}
	if !os.IsNotExist(err) {
		return LoadOrCreateResult{}, err
	}

	metadata, err := defaultStorageMetadata()
	if err != nil {
		return LoadOrCreateResult{}, err
	}
	if metadata.Exists {
		return LoadOrCreateResult{}, fmt.Errorf("%w: config %s was not found, storage metadata exists at %s",
			ErrConfigMissingWithExistingStorage, path, metadata.Path)
	}

	cfg, err = generate(ctx, externalIPLookup)
	if err != nil {
		return LoadOrCreateResult{}, fmt.Errorf("generate default config: %w", err)
	}

	if err = write(path, cfg); err != nil {
		return LoadOrCreateResult{}, err
	}

	return LoadOrCreateResult{Config: cfg, Created: true}, nil
}

type LoadOrCreateResult struct {
	Config  Config
	Created bool
}

func Load(path string) (Config, error) {
	if strings.TrimSpace(path) == "" {
		path = DefaultPath
	}

	file, err := os.Open(path)
	if err != nil {
		return Config{}, err
	}
	defer func() {
		_ = file.Close()
	}()

	cfg := defaultConfig()
	dec := json.NewDecoder(file)
	if err = dec.Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("parse %s: %w", path, err)
	}

	if err = dec.Decode(&struct{}{}); err != io.EOF {
		return Config{}, fmt.Errorf("parse %s: multiple JSON values", path)
	}

	return cfg, nil
}

func EnsureGlobalConfig(ctx context.Context, path string, url string, replace bool) (EnsureGlobalConfigResult, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		path = DefaultGlobalConfigPath
	}
	url = strings.TrimSpace(url)
	if url == "" {
		url = DefaultGlobalConfigURL
	}

	if !replace {
		if _, err := os.Stat(path); err == nil {
			return EnsureGlobalConfigResult{}, nil
		} else if !os.IsNotExist(err) {
			return EnsureGlobalConfigResult{}, err
		}
	}

	client := http.Client{Timeout: globalConfigHTTPClient}
	if err := downloadFile(ctx, &client, path, url); err != nil {
		return EnsureGlobalConfigResult{}, err
	}
	return EnsureGlobalConfigResult{Downloaded: true}, nil
}

type EnsureGlobalConfigResult struct {
	Downloaded bool
}

type defaultStorageMetadataStatus struct {
	Exists bool
	Path   string
}

func defaultStorageMetadata() (defaultStorageMetadataStatus, error) {
	storageDir, err := filepath.Abs(defaultStorageDir)
	if err != nil {
		return defaultStorageMetadataStatus{}, fmt.Errorf("resolve storage dir: %w", err)
	}
	metadataPath := filepath.Join(storageDir, "metadb")
	_, err = os.Stat(metadataPath)
	if err == nil {
		return defaultStorageMetadataStatus{Exists: true, Path: metadataPath}, nil
	}
	if os.IsNotExist(err) {
		return defaultStorageMetadataStatus{Path: metadataPath}, nil
	}
	return defaultStorageMetadataStatus{Path: metadataPath}, fmt.Errorf("stat storage metadata %s: %w", metadataPath, err)
}

func write(path string, cfg Config) error {
	if dir := filepath.Dir(path); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return fmt.Errorf("create config dir: %w", err)
		}
	}

	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal config: %w", err)
	}
	data = append(data, '\n')

	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".node-config-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp config in %s: %w", dir, err)
	}
	tmpPath := tmp.Name()
	defer func() {
		_ = os.Remove(tmpPath)
	}()

	if err = tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()

		return fmt.Errorf("chmod temp config %s: %w", tmpPath, err)
	}
	if _, err = tmp.Write(data); err != nil {
		_ = tmp.Close()

		return fmt.Errorf("write temp config %s: %w", tmpPath, err)
	}
	if err = tmp.Sync(); err != nil {
		_ = tmp.Close()

		return fmt.Errorf("sync temp config %s: %w", tmpPath, err)
	}
	if err = tmp.Close(); err != nil {
		return fmt.Errorf("close temp config %s: %w", tmpPath, err)
	}
	if err = os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("replace config %s: %w", path, err)
	}

	return nil
}

func generateSeed() ([]byte, error) {
	seed := make([]byte, privateKeySeedSize)
	if _, err := rand.Read(seed); err != nil {
		return nil, err
	}
	return seed, nil
}

func DetectExternalIP(ctx context.Context) (string, error) {
	client := http.Client{Timeout: externalIPHTTPClient}
	ip, err := lookupExternalIP(ctx, &client, ipAPILookupURL)
	if err != nil {
		return "", fmt.Errorf("lookup external ip: %w", err)
	}
	return ip, nil
}

func downloadFile(ctx context.Context, client *http.Client, path string, url string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("download %s: %w", url, err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s returned %s", url, resp.Status)
	}

	if dir := filepath.Dir(path); dir != "." && dir != "" {
		if err = os.MkdirAll(dir, 0o700); err != nil {
			return fmt.Errorf("create global config dir: %w", err)
		}
	}

	tmp, err := os.CreateTemp(filepath.Dir(path), ".global-config-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp global config: %w", err)
	}
	tmpPath := tmp.Name()
	defer func() {
		_ = os.Remove(tmpPath)
	}()

	if _, err = io.Copy(tmp, resp.Body); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp global config: %w", err)
	}
	if err = tmp.Close(); err != nil {
		return fmt.Errorf("close temp global config: %w", err)
	}
	if err = os.Chmod(tmpPath, 0o644); err != nil {
		return fmt.Errorf("chmod temp global config: %w", err)
	}
	if err = os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("replace global config %s: %w", path, err)
	}
	return nil
}

type externalIPResponse struct {
	Status  string `json:"status"`
	Message string `json:"message"`
	Query   string `json:"query"`
}

func lookupExternalIP(ctx context.Context, client *http.Client, url string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}

	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("%s returned %s", url, resp.Status)
	}

	var res externalIPResponse
	if err = json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return "", fmt.Errorf("decode %s response: %w", url, err)
	}

	if res.Status != "success" {
		if res.Message == "" {
			res.Message = "unknown error"
		}
		return "", fmt.Errorf("%s failed: %s", url, res.Message)
	}

	ip := net.ParseIP(res.Query)
	if ip == nil {
		return "", fmt.Errorf("%s returned invalid ip %q", url, res.Query)
	}

	return ip.String(), nil
}
