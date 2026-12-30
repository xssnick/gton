# gton

<img align="right" width="512px" src="https://github.com/user-attachments/assets/b7ec1bc3-6cb0-4e93-bcf0-6c019e295147">

`gton` is a Go implementation of a TON full node with a liteserver API. The node is designed to be an efficient API access point for services, backends of projects, indexers, wallets, and other infrastructure that needs fast synchronization and stable data serving under heavy load.

The project focuses on:

- Fast block sync and live updates;
- Memory efficiency
- Liteserver optimized for live data availability, with smart cache;
- LSM Pebble-based storage with a sharded cell DB
- Runtime metrics for sync, storage, p2p, and liteserver observability.

The project is under active development. Storage format and configuration may change without backward compatibility.

Telegram group: [@gtonnode](https://t.me/gtonnode)

## Hardware Requirements

- Minimum RAM: `48 GB`.
- Recommended RAM: `64 GB`.
- Minimum CPU: `8` cores.
- Minimum disk: `512 GB SSD`.

## Running

Build the node binary:

```bash
go build -o gton-node ./cmd/node
```

Or download from [releases](https://github.com/xssnick/gton/releases).

The first run creates `config.json` and exits:

```bash
./gton-node
```

Review the generated config, enable the liteserver and metrics if needed, then start the node again:

If `global.config.json` is missing, the node downloads it automatically. To replace the global config before startup:

```bash
./gton-node --global-config https://ton-blockchain.github.io/global.config.json
```

The generated config defaults to:

- ADNL: `0.0.0.0:30303`;
- DHT: `0.0.0.0:30304`;
- storage directory: `data`;
- liteserver: disabled, non-final mode disabled, listen address `0.0.0.0:7445`.

Open the external ADNL/DHT (UDP) ports on your firewall and make sure `adnl.external_addr` points to the node's public address. If you enable the liteserver for external clients, open its port too (TCP).

After startup node will sync with the latest blockchain state. First it will download `state` and then blocks to apply them. This could take around 1 - 3 hours depending on your hardware and chain.

## CLI Flags

The main binary is `./cmd/node`.

```bash
./gton-node [flags] [status [full|db]]
```

Supported flags:

| Flag | Description |
| --- | --- |
| `--config <path>` | Path to the JSON config. Defaults to `config.json`. |
| `--data-dir <path>` | Override `storage.dir` from the node config. |
| `--global-config-file <path>` | Override `ton.global_config_path` from the node config. |
| `--ls-pubkey` | Print the liteserver public key (base64) and exit. |
| `--print-ls-config` | Print this liteserver's global config entry as formatted JSON and exit. |
| `--adnl-id` | Print the ADNL id derived from `adnl.key` (base64) and exit. |
| `--consensus-adnl-id` | Print the ADNL id used by the validator and collator (base64) and exit. |
| `--validator-control-pubkey` | Print the boxed validator-control server public key in base64 and exit. |
| `--dht-descriptor` | Print this node's signed public DHT descriptor as JSON and exit. |
| `--version` | Print the build version and exit. |
| `--verbosity <level>` | Global log verbosity: `trace`, `debug`, `info`, `warn`, `error`. |
| `--log-types <list>` | Per-category log verbosity overrides, for example `liteserver=debug,p2p=warn`. |
| `--log-json` | Write logs as JSON instead of pretty console output. |
| `--log-file <path>` | Also write logs to this rotating file. Disabled by default. |
| `--log-file-max-size <mb>` | Rotate the log file after it reaches this size. Defaults to `100`. |
| `--log-file-max-backups <n>` | Maximum rotated log files to keep. Defaults to `10`, `0` keeps all. |
| `--log-file-max-age <days>` | Maximum days to keep rotated log files. Defaults to `30`, `0` keeps all. |
| `--log-file-compress` | Compress rotated log files. |
| `--global-config <url>` | Download global config from the URL and replace the file from `ton.global_config_path` before startup. |
| `--pprof-addr <addr>` | Enable `net/http/pprof`, for example `127.0.0.1:6060`. |
| `--skip-cfg-check` | Continue startup after creating missing config file without manually reviewing it first. |
| `--archive-checkpoint-period <duration>` | Maximum current-state checkpoint interval during archive catch-up. Defaults to `2m`. |
| `--archive-prefetch-windows <n>` | Archive import window prefetch depth. Defaults to `2`. |
| `--mempool-max-messages <n>` | External messages the validator or collator pool keeps per priority level. Further ones are refused. Defaults to `8192`. |
| `--mempool-max-bytes <n>` | Serialized bytes of external messages the pool keeps per priority level. The parsed messages take more memory than that. Defaults to `268435456`. |
| `--fullnode-ratelimit-window-size <seconds>` | Sliding window of the limits on queries served to overlay peers. Defaults to `1`, `0` turns the limits off. This flag and the four below cover public overlays; add `-protected` or `-custom` to the name for the other two sorts. Each sort has its own budget, shared by all its overlays and peers. |
| `--fullnode-ratelimit-global <n>` | Heavy and medium queries together, per window. Defaults to `96`. |
| `--fullnode-ratelimit-heavy <n>` | Archive slices, persistent state slices and zero states per window, in units of 2 MiB of requested data. Defaults to `64`. |
| `--fullnode-ratelimit-medium <n>` | Block, proof and queue proof downloads per window. Defaults to `72`. |
| `--fullnode-ratelimit-small <n>` | Queries answered with metadata only, per window. Defaults to `200`. |
| `--public-rebroadcast` | Relay accepted candidates and finality from protected and custom overlays to the public shard overlay. Forward validated public external messages to their protected shard. Disabled by default. |
| `--public-rebroadcast-fanout <n>` | Number of live public Plumtree peers selected for each part or IHAVE advertisement. Defaults to `50`. |
| `--public-rebroadcast-certificate <overlay_hex>=<cert_base64>` | Supply a shard overlay broadcast certificate for the node's ADNL identity. Use the hex overlay short ID and the base64 boxed TL certificate. Repeat for other shards. A local signer authorized by the current shard policy can also issue the certificate. |
| `--unsafe-catchain-rotate <mc_seqno>:<cc_seqno>:<id>` | Dangerous. Force new session ids for all validator groups, masterchain and shards, while the masterchain catchain seqno equals `cc_seqno`, starting from masterchain seqno `mc_seqno`. The catchain seqno of a shard is never compared. For recovering a halted network only: every validator must use the same values. The id must not be zero. Repeat for other masterchain catchain seqnos. |
| `--collect-plumtree-stats <path>` | Append public and protected Plumtree topology records to a JSONL file. Rotates at 128 MiB and keeps the previous file as `.1`. Also accepts `--plumtree-stats-file`. |

To export one entry for the global config's `liteservers` array:

```bash
./gton-node --config config.json --print-ls-config
```

The command uses the IPv4 host from `adnl.external_addr`, the port from
`liteserver.listen_addr`, and the public key derived from `liteserver.key`.
It prints only the formatted JSON object and exits without starting the node
or modifying the config. The config must already exist and contain these
fields; IPv4 is encoded as a signed 32-bit integer.

## Creating a Test Network Genesis

Build the standalone genesis utility:

```bash
go build -o gton-genesis ./cmd/genesis
```

The first run without arguments creates `genesis.json` with standard testnet
settings and placeholders for three validators and one bootstrap DHT node. It
does not create or modify any node config:

```bash
./gton-genesis
```

Validator signing keys are created later through validator control and are
stored in the validator database, not in `config.json`. For a pre-seeded test
genesis, use the keys produced by the genesis workflow; use the node commands
for the network identities:

```bash
./gton-node --config node-0.json --adnl-id
./gton-node --config node-0.json --dht-descriptor
```

Before exporting the DHT descriptor, set `adnl.external_addr` to an address
reachable by the other nodes. Once all placeholders have been replaced, the
second run creates a complete Pebble node database, the global config, and a
resolved lock file:

```bash
./gton-genesis
```

All paths have defaults and can be overridden independently:

```bash
./gton-genesis \
  --genesis ./genesis.json \
  --data ./data \
  --global-config ./global.config.json \
  --lock ./genesis.lock.json
```

Start the seeded node with its own config and the generated artifacts:

```bash
./gton-node \
  --config node-0.json \
  --data-dir ./data \
  --global-config-file ./global.config.json
```

Distribute the same `global.config.json` to every initial node. The closed
generated data directory may also be copied to all three nodes before startup;
it contains no node identity or private key. Alternatively, start one seeded
node first and let the other nodes download the declared zerostates through the
normal protocol. `genesis.lock.json` records the exact block hashes, validator
key IDs, and bounceable testnet addresses for operator verification.

To generate the initial data cell for a role-based validator registry, supply a
`registryState.state` JSON file. The input format uses a base64-encoded 32-byte
ADNL ID and a signed 32-bit role mask for each node. Bit 0 grants the collator
role and bit 1 grants access to the protected overlay.

```json
{"nodes":[{"adnl_id":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=","roles":3}]}
```

```bash
./gton-genesis make-registry-state -i nodes.json -o registry.boc
./gton-genesis dump-validator-registry -i registry.boc
```

The dump command also reads account data exported from the network. Pass
`--config-boc config46.boc` to display the matching masterchain configuration,
including the thresholds for each role.

## Using Custom Overlays and Non-Final Blocks

Use this when the node must receive broadcasts from a private/custom overlay and optionally expose pending non-final shard blocks through its liteserver.

### 1. Configure `custom_overlays`

Custom overlays are configured directly in `config.json`. The local node must be listed in `nodes`; otherwise it will ignore the overlay. Set `block_sender=true` if this node should send block broadcasts to the overlay, and `msg_sender=true` if it should send external messages.

Minimal `custom_overlays` example:

```json
{
  "custom_overlays": [{
    "name": "private-a",
    "nodes": [{
      "adnl_id": "<base64 32-byte ADNL id>",
      "msg_sender": true,
      "msg_sender_priority": 0,
      "block_sender": true
    }],
    "sender_shards": [],
    "skip_public_msg_send": false
  }]
}
```

`sender_shards` may be empty to send all shards. To limit sending to a shard, add entries with `workchain` and `shard`:

```json
"sender_shards": [{
  "workchain": 0,
  "shard": -9223372036854775808
}]
```

`skip_public_msg_send` skips public-overlay external message broadcasting only when the message is actually sent through a matching custom overlay.

### 2. Enable non-final liteserver data

Set `liteserver.non_final_enabled=true` in the node config and restart:

```json
{
  "liteserver": {
    "enabled": true,
    "non_final_enabled": true
  }
}
```

Non-final data is kept in memory only. It is not applied to persistent state or written to storage, and it is dropped when the corresponding final shard blocks arrive or cache limits are reached. Supported liteserver methods use it transparently when the request references a pending non-final block; regular final-block requests do not touch the non-final cache. `getValidatorGroups` is not supported for non-final blocks.

## Console Commands

After startup, the process reads commands from stdin for diagnostics and maintenance.

To read the same status from another process, run the binary in the directory containing `config.json`:

```bash
./gton-node status
./gton-node status full
./gton-node status db
./gton-node --config /path/to/config.json status full
```

Place flags before `status`. These commands read the existing config, request `/status` from the local metrics HTTP server, print its text, and exit. They do not open node storage or start another node. A disabled server, connection failure, timeout, or HTTP error produces a non-zero exit code and a message on stderr.

| Command | Description                                                                                                                                   |
| --- |-----------------------------------------------------------------------------------------------------------------------------------------------|
| `status` | Prints a short sync, p2p, liteserver, and TPS status.                                                                                         |
| `status full` | Prints extended status with peer and overlay details.                                                                                         |
| `status db` | Prints Pebble/meta DB and cell DB generation status: cache, disk, L0, compaction, memtable, and read/write rates.                             |
| `status validator` | When the validator extension is enabled, prints group/session state and its isolated WAL-backed validator database status.                    |
| `serialize <masterchain_seqno>` | Starts persistent state serialization for the given masterchain seqno.                                                                        |
| `serialize cancel` | Cancels the current persistent state serialization.                                                                                           |
| `migrate <masterchain_seqno>` | Starts cell DB generation migration from the persistent state of the given masterchain block. Migration is used for cell db size optimization |
| `migrate stop` | Stops the current cell DB generation migration.                                                                                               |

Example:

```text
status
status db
status validator
serialize 48500000
migrate 48500000
```

## Background Routine

After startup, the node runs a background maintenance routine. It keeps stored data useful for serving requests while controlling disk usage. Only one heavy maintenance job runs at a time, so the node does not run several large cleanup or rebuild tasks at once.

The routine can run these jobs:

##### Persistent state serialization

Creates snapshot files with the full chain state at selected masterchain key blocks. These files let the node serve state downloads to other nodes and provide a stable point for later storage maintenance.

##### Cell database migration

Builds a fresh cell database from a serialized state snapshot, catches it up to the current chain state, and then switches to it. This keeps the state database compact and lets the node remove old state data after it is no longer needed.

##### Persistent state cleanup

After a successful full serialization, immediately removes snapshot groups beyond `persistent_state_keep_recent`. Background cleanup also removes expired leftovers. A snapshot still needed by an unfinished migration is kept temporarily even when it exceeds the configured limit.

##### Archive cleanup

Removes old archive packages and related block metadata after the configured archive retention period. This keeps archive storage inside the configured history window instead of growing forever.

## Archival liteserver

Use archival liteserver mode when the node should start from the zero state, import archive data forward, keep archive packages forever, and serve liteserver requests over the full stored history.

Enable it by setting `ton.sync_before=-1` and keeping both storage retention knobs disabled:

```json
{
  "ton": {
    "sync_before": -1,
    "state_ttl": 0,
    "archive_ttl": 0
  },
  "liteserver": {
    "enabled": true
  }
}
```

In this mode startup rejects non-zero `state_ttl` or `archive_ttl`. `state_ttl=0` keeps the current-state cell database generation, and `archive_ttl=0` disables archive package pruning. Disk usage grows with the archived history, so size the storage volume for long-term retention before enabling this mode.

## Configuration

The config is a JSON file. If it does not exist, the node generates a new file with ADNL/DHT/liteserver keys and default values, then exits so you can review it.

Simplified example:

```json
{
  "ton": {
    "global_config_path": "global.config.json",
    "sync_before": 14400,
    "sync_until": 0,
    "state_ttl": 172800,
    "archive_ttl": 604800,
    "next_checkpoint_blocks": 200,
    "archive_checkpoint_blocks": 2000,
    "checkpoint_bytes": 268435456,
    "sync_backpressure_windows": 4
  },
  "adnl": {
    "key": "<base64 ed25519 seed>",
    "listen_addr": "0.0.0.0:30303",
    "external_addr": "203.0.113.10:30303"
  },
  "dht": {
    "key": "<base64 ed25519 seed>",
    "listen_addr": "0.0.0.0:30304"
  },
  "liteserver": {
    "enabled": true,
    "non_final_enabled": false,
    "key": "<base64 ed25519 seed>",
    "listen_addr": "0.0.0.0:7445",
    "master_block_cache": 128,
    "shard_block_cache": 1024,
    "allow_duplicate_externals": false,
    "send_message_broadcast_bytes_per_second": 0,
    "send_message_broadcast_max_delay_ms": 100,
    "send_message_broadcast_fanout": 5
  },
  "storage": {
    "dir": "data",
    "cell_total_cache_size": 8589934592,
    "decoded_cell_cache_enabled": true,
    "decoded_cell_cache_shards": 64,
    "decoded_cell_cache_entries": 131072,
    "cell_record_cache_bytes": 4294967296,
    "cell_shard_memtable_size": 268435456,
    "cell_memtable_stop_writes_threshold": 4,
    "large_boc_shard_read_workers": 2,
    "persistent_state_large_boc_batch_size": 524288,
    "persistent_state_keep_recent": 1,
    "state_serialize_one_pass": false,
    "artifact_file_max_open": 512
  },
  "metrics": {
    "enabled": true,
    "listen_addr": "127.0.0.1:9090",
    "namespace": "gton"
  },
  "validator": {
    "enabled": false,
    "control": {
      "listen_addr": "127.0.0.1:3030",
      "key": "<base64 ed25519 seed>",
      "clients": [
        {
          "id": "<base64 client short key id>",
          "permissions": 15
        }
      ]
    }
  },
  "custom_overlays": [],
  "disable_state_serialization": false
}
```

### `ton`

| Field | Description |
| --- | --- |
| `global_config_path` | Path to the TON global config. If the file is missing, it is downloaded during startup. |
| `sync_before` | Minimum persistent state age for initial sync, in seconds. Defaults to `14400` (4 hours). Set to `-1` only for Archival liteserver mode. |
| `sync_until` | Optional UNIX block time cutoff. Defaults to `0` (disabled). When set, the node syncs only up to blocks not newer than this time, then switches p2p offline while keeping liteserver data available. |
| `state_ttl` | Current-state TTL for cell generation rotation, in seconds. Defaults to `172800` (2 days). Set to `0` to disable automatic cell DB generation rotation and keep the current-state DB generation forever. Required to be `0` when `sync_before=-1`. |
| `archive_ttl` | How long archive packages are kept, in seconds. Defaults to `604800` (7 days). Set to `0` to keep archives forever. Required to be `0` when `sync_before=-1`. |
| `next_checkpoint_blocks` | Current-state checkpoint frequency during next-block sync, in masterchain blocks. Defaults to `200`. |
| `archive_checkpoint_blocks` | Current-state checkpoint frequency during archive catch-up. |
| `checkpoint_bytes` | Pending checkpoint data threshold in bytes. Once reached, sync schedules a checkpoint. Defaults to `268435456` (256 MiB). |
| `sync_backpressure_windows` | Number of checkpoint windows allowed to accumulate while a checkpoint is still persisting before sync backpressure waits. Defaults to `4`. |

### `adnl`

| Field | Description |
| --- | --- |
| `key` | Base64-encoded Ed25519 seed for the ADNL key. Generated automatically. |
| `listen_addr` | Local address for the p2p ADNL listener. Empty value switches p2p to client mode. |
| `external_addr` | Public `ip:port` announced to other peers. |

### `consensus_adnl`

Dedicated network shared by the validator and standalone collator. Generated
configs always include this block with `enabled: false`, a random independent
key, and the detected public IP. With `enabled: false` or an omitted block,
both roles use `adnl.key` and the ordinary P2P listener. Old configs without
the block remain unchanged; an omitted `enabled` also means `false`.

```json
"consensus_adnl": {
  "enabled": false,
  "key": "<base64-encoded 32-byte Ed25519 seed>",
  "listen_addr": "0.0.0.0:30305",
  "external_addr": "203.0.113.10:30305"
}
```

Set `enabled: true` to use the dedicated network. Its key and both addresses
are required and validated only when enabled. The key must differ from the
ordinary ADNL and DHT keys. The dedicated network has its own ADNL/RLDP
connections, consensus overlays and identity-bound FastSync overlays; QUIC listens on the
ADNL port plus 1000 (31305 in this example). Both dedicated ports use UDP and
must be reachable at the advertised address. With NAT, forward both ports;
the advertised QUIC port is also the advertised ADNL port plus 1000.
Collisions with the ordinary ADNL, QUIC and DHT listeners or advertised
endpoints are rejected.

Public/custom overlays continue through the ordinary network, subject to the
isolation described in [`custom_overlays`](#custom_overlays). FastSync block
synchronization and publication use the dedicated identity when it is in the
validator roster or has the protected-overlay role in the on-chain registry. Both transports share
the process DHT, blockchain state and broadcast processing; no second
synchronizer is started. Full-node queries on the dedicated listener require
FastSync membership. Changes take effect on restart.

Use `./gton-node --config config.json --consensus-adnl-id` for validator
elections and collator registration. `--adnl-id` continues to print the ordinary
node identity. The validator-control `getConfig` and `addValidatorAdnlAddress`
use the selected consensus identity.

To move an existing validator to the dedicated port while preserving its
identity, move its existing `adnl.key` seed into `consensus_adnl.key` and assign
a new seed to `adnl.key`, then set `consensus_adnl.enabled: true`. Update
memberships and certificates tied to the ordinary node identity as needed.
This preserves validator key bindings and
session storage; the feature changes no database format. A conflicting,
unexpired validator key binding causes startup to fail with the affected IDs.
Choosing a new consensus identity requires the corresponding election or
collator registration; editing JSON does not rewrite existing key bindings.

### `dht`

| Field | Description |
| --- | --- |
| `key` | Base64-encoded Ed25519 seed for the DHT key. Generated automatically. |
| `listen_addr` | Local address for the DHT listener. Empty value disables DHT server mode. |

### `liteserver`

| Field | Description |
| --- | --- |
| `enabled` | Enables the liteserver. |
| `non_final_enabled` | Enables in-memory non-final shard block visibility for supported liteserver methods. Defaults to `false`. |
| `key` | Base64-encoded Ed25519 seed for the liteserver key. Required when `enabled=true`. |
| `listen_addr` | Liteserver listener address. Defaults to `0.0.0.0:7445`. |
| `master_block_cache` | Live cache size for masterchain blocks. |
| `shard_block_cache` | Live cache size for shard blocks. |
| `allow_duplicate_externals` | When `true`, duplicate external messages submitted through liteserver `sendMessage` are checked and broadcast again. Defaults to `false`; duplicates are accepted as a successful no-op. |
| `send_message_broadcast_bytes_per_second` | Leaky-bucket capacity for external message broadcast traffic. `0` disables the limit. |
| `send_message_broadcast_max_delay_ms` | Maximum pacing delay before `sendMessage` is rejected with `reason="broadcast_capacity"`. Defaults to `100`; set to `0` for no backlog. |
| `send_message_broadcast_fanout` | Number of active public-overlay peers selected for external message broadcasts originated by liteserver `sendMessage`. Defaults to `5` when omitted or set to `0`; valid range is `3` to `20`. When the node is lagged, the local-send fanout is halved, with a minimum of `1`. Inbound overlay rebroadcast fanout is unchanged. |

### `storage`

| Field | Description |
| --- | --- |
| `dir` | Pebble storage directory. |
| `cell_total_cache_size` | Pebble **block cache** budget for the cell DB, in bytes. Off-heap, opaque to the Go GC. Defaults to `8589934592` (8 GiB). |
| `decoded_cell_cache_enabled` | Enables the in-process decoded lazy-cell cache. Defaults to `true`. |
| `decoded_cell_cache_shards` | Number of shards in the decoded lazy-cell cache. Defaults to `64`. Clamped down to the entry count when there are fewer entries than shards. |
| `decoded_cell_cache_entries` | Capacity of the in-process **decoded** cell cache, in entries. Defaults to `131072`; `0` uses the default. The set-associative table rounds the per-shard budget down to its bucket geometry, so the effective capacity (logged at open) can be slightly below an odd request, never above. **Hard upper bound `1048576` (1 Mi) entries — a larger value is rejected at load and the node does not start.** |
| `cell_record_cache_bytes` | Arena budget for the encoded cell **record** cache, in bytes — the tier between the decoded cache and the pebble block cache, holding raw celldb records pre-decode. Defaults to `4294967296` (4 GiB) when the field is absent; an explicit `0` disables the tier. Under cgo builds (the deployed binary) the arenas are malloc'd outside the Go GC; under `CGO_ENABLED=0` they fall back to Go-heap noscan bytes, which the GC never scans but which count as live heap for GOGC pacing and GOMEMLIMIT. The derived lookup index adds ~22-25% on top of this budget (both figures are logged at open). Values above `1099511627776` (1 TiB) are rejected as typos; positive dust values are clamped up to the smallest workable ring. |
| `service_decoded_cell_cache_entries` | Deprecated: former name of `decoded_cell_cache_entries`. Still honoured when the current name is absent, and warned about at startup. |
| `operation_decoded_cell_cache_entries` | Deprecated and ignored: sized a second decoded cache that no longer exists. Warned about at startup. |
| `decoded_cell_cache_bytes_per_entry` | Deprecated and ignored: capacity is no longer derived from a byte budget. Warned about at startup. |
| `decoded_cell_cache_min_entries` | Deprecated and ignored. Warned about at startup. |
| `decoded_cell_cache_max_entries` | Deprecated and ignored. Warned about at startup. |
| `cell_shard_memtable_size` | Memtable size for one cell DB shard, in bytes. |
| `cell_memtable_stop_writes_threshold` | Pebble stop-writes threshold for memtables. |
| `large_boc_shard_read_workers` | Per-cell-DB-shard parallel readers for large-BOC state serialization loads. Defaults to `2`; `0` uses the default. |
| `persistent_state_large_boc_batch_size` | Large-BOC serialization batch size for persistent state files, in cells. Defaults to `524288`; `0` uses the default. |
| `persistent_state_keep_recent` | Maximum number of recent fully serialized persistent-state groups retained after a successful full serialization. Defaults to `1`; `0` also uses the default for compatibility with older configs. Set to `-1` to retain every persistent state and disable persistent-state cleanup, including low-disk emergency pruning. A group still needed by an unfinished cell-generation migration is retained temporarily even when it exceeds this limit. |
| `state_serialize_one_pass` | Forces persistent state serialization to use one-pass large-BOC serialization for every state part. Defaults to `false`. |
| `artifact_file_max_open` | Open-file limit for block/state artifacts. |

**Sizing the two cell caches.** `cell_total_cache_size` and `decoded_cell_cache_entries` are
independent knobs over different tiers, and raising one does not move the other. `cell_total_cache_size`
is pebble's block cache: compressed blocks in one off-heap arena, so its cost is bytes and nothing
else, and below it the OS page cache holds the rest of celldb for free. That is where bulk capacity
belongs — raise it freely on a large machine.

`decoded_cell_cache_entries` bounds fully decoded `*cell.Cell` trees on the Go heap. Each entry is
roughly 10 live objects and ~820 B, and **every GC mark cycle scans all of them**, so its cost is paid
per collection rather than once. Mark cost tracks the object COUNT, which is why the knob is an entry
count and not a byte budget, and why the default is small relative to the pebble cache. Raising it by
a factor of eight raises steady-state mark work by about the same factor. Earlier releases derived this
capacity from `cell_total_cache_size`; that coupling is gone, so a node that raises the pebble cache no
longer silently multiplies its live object count.

For the same reason the knob has a **hard ceiling of 1048576 entries**, enforced when the config is
loaded rather than clamped silently: a value above it fails startup with the reason. That ceiling is
about 10 M live objects and ~820 MiB, and it is the same bound the removed derivation was clamped to —
when the derivation went away the clamp went with it, which left the knob unbounded above and let a
config put back exactly the object count the resize had removed. The deprecated alias
`service_decoded_cell_cache_entries` is checked against the same ceiling when it is the value that wins.

There is one decoded cell cache for the whole process — the lightserver, archive import, sync,
collation and validation all share it. It is not splittable per consumer: the collator and the
validator must hold the same `*cell.Cell` for a given parent, because the validator's live-successor
carry-back compares tip states by pointer, and two caches cannot both supply one object.

### `metrics`

| Field | Description |
| --- | --- |
| `enabled` | Enables the Prometheus endpoint. |
| `listen_addr` | HTTP listener address for `/metrics`, for example `127.0.0.1:9090`. |
| `namespace` | Prometheus metric prefix. Defaults to `gton`; must match `[A-Za-z_][A-Za-z0-9_]*`. |

### `validator`

| Field | Description |
| --- | --- |
| `enabled` | Starts the validator workflow and the authenticated validator-control endpoint. |
| `register_collators` | Legacy registry only. Publishes the listed base64 ADNL IDs for your validator keys. Omitting the field preserves existing registrations. An explicit empty array clears them. |
| `collators` | Ordered list of base64-encoded collator ADNL IDs. Shard sessions delegate to the first ID authorized by the rotation. If none qualifies they collate locally. |
| `control.listen_addr` | TCP listen address. The generated default is loopback-only: `127.0.0.1:3030`. |
| `control.key` | Base64-encoded Ed25519 seed for the control server transport identity. |
| `control.clients[].id` | Base64-encoded 32-byte TON short ID of a trusted validator-console/MTC client key. |
| `control.clients[].permissions` | C++ validator-engine permission mask: default `1`, modify `2`, unsafe signing `4`; MTC normally uses `15`. |

The control server implements the MTC election path: `getStats`, `getConfig`,
`generateKeyPair`, `addValidatorPermanentKey`, `addValidatorTempKey`,
`exportPublicKey`, `addValidatorAdnlAddress`, and `sign`. Generated validator
keys and their election metadata are persisted under `storage.dir/validator`;
the trusted-client allowlist and authenticated connections remain in memory.

With a role-based validator registry, use the validator-console commands
`set-registry-voting-config <filename>` and `show-registry-voting-config` to manage the nodes
and role changes your validator may approve. Each rule supplies a base64
`adnl_id` and the bitmasks `roles_add` and `roles_remove`. Bit 0 denotes a
collator and bit 1 grants protected-overlay access. The control server saves
the configuration in `storage.dir/validator/registry-voting-config.json`.

### `custom_overlays`

Unknown JSON fields are ignored throughout the node config, including `@type` keys in overlay definitions copied from the C++ node.

List of private overlay definitions. Empty by default. Each overlay has:

| Field | Description |
| --- | --- |
| `name` | Custom overlay name used to derive the overlay id. |
| `nodes` | Fixed overlay members. The local ADNL id must be present here to join the overlay. |
| `sender_shards` | Optional shard filter for block and external-message sending. Empty means all shards. |
| `skip_public_msg_send` | When `true`, skips public-overlay external message broadcasting after the message is sent through this custom overlay. |
| `send_queries` | Enables outgoing queries to members that advertise `accept_queries`. Overlay traffic uses QUIC. |

Each `nodes` entry has:

| Field | Description |
| --- | --- |
| `adnl_id` | Base64-encoded 32-byte ADNL id. |
| `msg_sender` | Allows this node to send external-message broadcasts. |
| `msg_sender_priority` | Message sender priority preserved from the overlay config. |
| `block_sender` | Allows this node to send block broadcasts. |
| `accept_queries` | Allows this member to serve block and archive queries on this custom overlay. |
| `quic_ip`, `quic_port` | Optional fixed public IPv4 address and QUIC port of this member (the QUIC port is normally the ADNL port plus 1000). Set both or neither. An address in the on-chain registry takes precedence; otherwise the member is dialed here and never looked up in the DHT. An ADNL id must have the same address in every overlay. |

A validator or collator with protected-overlay access leaves the public network
and the DHT, and accepts QUIC only from the addresses in the on-chain registry
and from the configured `quic_ip` addresses. Members outside the registry
therefore need `quic_ip` and `quic_port` to stay connected; the node logs a
warning with the ids of members that have neither.

### `disable_state_serialization`

When `true`, automatic persistent state serialization is disabled. Manual serialization through the `serialize` console command is still a separate service operation.

## Metrics and status

New configs enable the metrics and status HTTP server on `127.0.0.1:9090` by default:

```json
{
  "metrics": {
    "enabled": true,
    "listen_addr": "127.0.0.1:9090",
    "namespace": "gton"
  }
}
```

The server exposes:

```text
http://127.0.0.1:9090/metrics
http://127.0.0.1:9090/status
http://127.0.0.1:9090/status?mode=full
http://127.0.0.1:9090/status?mode=db
```

The status endpoints return the same plain text as the stdin commands `status`, `status full`, and `status db`, including while the node is syncing. Set `metrics.enabled` to `false` to disable both endpoints. Existing configs that explicitly disable metrics retain that setting; enable it to use the CLI status commands. An omitted `metrics` section now uses the enabled loopback default. The CLI uses loopback addresses, translating wildcard listeners to `127.0.0.1` or `::1`; bind a loopback or wildcard address to use it. If the HTTP listener is exposed beyond localhost, `/status` is accessible along with `/metrics`.

The exported metrics cover liteserver latency, sync lag, block download/apply, checkpoint persistence, p2p queues, rebroadcasting, blocksync, and Pebble/cell DB status. The full metric list and PromQL examples are documented in [METRICS.md](METRICS.md). A Grafana dashboard is available in `metrics.json`.

## Extensions

The node can call a statically linked extension from a custom node binary.

The extension is compiled into the custom binary, so node builds do not need cgo.

For a standard node build with an additional extension, use `node.Run` as the
main entry point:

```go
package main

import (
    "github.com/xssnick/gton/cmd/node/node"
    "my/project/extension"
)

func main() {
    node.Run(extension.New)
}
```

`node.Run` uses the same CLI and config bootstrap as the standard `./cmd/node`
binary. It reads `config.json` (or the path passed through `--config`), starts
the configured liteserver and HTTP API as root-owned servers, and separately
composes the supplied extension factories. Multiple factories can be passed to
`node.Run`.

`gton.RunNode` is the lower-level entry point for a binary that owns its full
startup flow. It accepts already resolved `gton.NodeOptions`; it does not read
`config.json` or configure the built-in API servers automatically. Loading a config
with `Config.RuntimeOptions` and passing only `RuntimeOptions.Node` therefore
does not enable the liteserver or HTTP API. A custom bootstrap must configure
`NodeOptions.Liteserver` and `NodeOptions.HTTPAPI` explicitly.

For example, a fully custom binary can parse its own CLI and config files, then
pass typed startup values to `gton.RunNode`:

```go
package main

import (
    "context"
    "flag"
    "os"

    "github.com/xssnick/gton"
    nodeconfig "github.com/xssnick/gton/cmd/node/config"
    "github.com/rs/zerolog"
    "github.com/xssnick/tonutils-go/liteclient"
    "my/project/extension"
)

func main() {
    flags := flag.NewFlagSet("my-node", flag.ExitOnError)
    configPath := flags.String("config", nodeconfig.DefaultPath, "path to node config JSON")
    flags.Parse(os.Args[1:])

    cfg, err := nodeconfig.Load(*configPath)
    if err != nil {
        panic(err)
    }

    ctx := context.Background()
    runtimeOpts, err := cfg.RuntimeOptions(gton.DefaultNodeOptions())
    if err != nil {
        panic(err)
    }

    globalConfigPath := runtimeOpts.GlobalConfigPath
    if _, err = nodeconfig.EnsureGlobalConfig(ctx, globalConfigPath, nodeconfig.DefaultGlobalConfigURL, false); err != nil {
        panic(err)
    }
    globalConfig, err := liteclient.GetConfigFromFile(globalConfigPath)
    if err != nil {
        panic(err)
    }

    opts := runtimeOpts.Node
    opts.GlobalConfig = globalConfig
    opts.Logger = zerolog.New(os.Stdout).Level(zerolog.InfoLevel).With().Timestamp().Logger()
    opts.Extension = extension.New

    err = gton.RunNode(ctx, opts)
    if err != nil {
        panic(err)
    }
}
```

Custom binaries can load the node config themselves and keep extension config in
a separate file:

```go
nodeCfg, err := nodeconfig.Load("node.json")
if err != nil {
    panic(err)
}
runtimeOpts, err := nodeCfg.RuntimeOptions(gton.DefaultNodeOptions())
if err != nil {
    panic(err)
}
globalConfig, err := liteclient.GetConfigFromFile(runtimeOpts.GlobalConfigPath)
if err != nil {
    panic(err)
}
extensionCfg, err := extension.LoadConfig("extension.json")
if err != nil {
    panic(err)
}

opts := runtimeOpts.Node
opts.GlobalConfig = globalConfig
opts.Logger = zerolog.New(os.Stdout).Level(zerolog.InfoLevel).With().Timestamp().Logger()
opts.Extension = extension.NewFactory(extensionCfg)

err = gton.RunNode(context.Background(), opts)
```

See `example_extension/` for a complete static apply logger and live transaction
replay checker example. The example is a separate Go module with a local
`replace` to the repository root, so it does not become part of the main
module's `./...` package set.

Optional hooks adapters for the API servers live in `extensions/httpapi` and
`extensions/liteserver`. They were moved out of `api/httpapi` and
`api/liteserver` so core API packages never import the extension SDK. Custom
binaries using the old `api/*/NewExtension` entry points must switch those two
imports to `extensions/*`; no forwarding shim is kept in core.

The extension factory must have this signature:

```go
func New(node hooks.Node) (hooks.Extension, error)
```

`hooks.Node` gives the extension a small capability surface. `Network` can send
external messages and submit an already decoded local block to the normal node
pipeline. `PrivateOverlays` creates extension-owned fixed-membership overlays;
it exposes authenticated message, query, and broadcast transport without
depending on validator types. `BlockBroadcasts` accepts validator-produced
candidate and accepted-block artifacts for node-owned publication.
`Store` is a read-only live view backed by the same store/cache layer used by
the liteserver, while `TVM`, `Commands`, `Metrics`, and `Logger` expose their
corresponding runtime capabilities. None of these APIs exposes block download
control or direct storage mutation.

The returned value receives hook events through:

```go
type Extension interface {
    Start(context.Context) error
    Close(context.Context) error
    OnBlockApplied(context.Context, BlockAppliedEvent) error
    OnExternalMessage(context.Context, ExternalMessageEvent) error
    OnBlockReceived(context.Context, BlockReceivedEvent) error
}
```

`OnBlockApplied` is called after a block state update is applied and before that block flow can continue to checkpoint or persist. Block apply hook delivery is at least once: the same block apply call may be repeated if the node crashes or is hard-stopped before the block flow is fully persisted/checkpointed. If the method returns an error, the node retries the same event after a short delay and does not advance that block flow until the extension returns `nil`. This retry only blocks the affected block dependency branch; shard block apply is parallel, so other independent branches may continue and may call the same extension concurrently.

`Start` is called after the P2P node is ready and before the sync coordinator
and state/maintenance workers start. P2P callbacks can begin as the node becomes
ready, so factories must initialize all hook-visible state eagerly; `Start`
should only launch background work. During shutdown the node stops and joins all
ordinary hook delivery before calling `Close`; no new hook can begin and every
already admitted hook has returned. P2P remains available during `Close` so an
extension can deterministically retire private overlays, then the node stops the
network. `Close` should block until the extension exits or the context is done.
Extensions with no background work should return `nil`.

`OnExternalMessage` is called after an external message is accepted by TVM emulation and before it is rebroadcast further. `event.IsLocal` is `true` when the message came from this node's local API path and `false` for overlay broadcasts. If the method returns an error, that external message is dropped without retry.

`OnBlockReceived` is called when a block is received from broadcasts, downloads, or archive imports. `event.IsSigned` is `true` for signed block artifacts and downloaded/imported full blocks, and `false` for shard block candidates. If the method returns an error, the node logs it and continues the block flow.

Extension implementations must be thread-safe. They must also treat every object received in hook events as borrowed for the duration of the call only. Do not retain event fields, cells, metadata, state pointers, or payload slices after the hook returns. If an extension needs data later, it must copy or serialize the exact data it owns before returning.

`BlockAppliedEvent` includes block/proof BOC payloads, block root cell, block metadata, applied state roots, and the inclusion masterchain reference/state for shard blocks. The block id is available as `event.Meta.ID`. `InclusionMasterRef` and `InclusionMasterState` are `nil` for masterchain blocks. The node does not resolve execution masterchain data on the apply hot path. Extensions that need the execution master reference should parse `tlb.Block` from `BlockRoot`; state can then be taken from the event roots when it is already present or loaded through the normal read-only store APIs.

`BlockReceivedEvent` includes the received block/proof BOC payloads, block root cell, block metadata, and `IsSigned`. The block id is available as `event.Meta.ID`.

A minimal extension looks like:

```go
package extension

import (
    "context"

    "github.com/xssnick/gton/service/hooks"
)

type extension struct{}

func New(node hooks.Node) (hooks.Extension, error) {
    return extension{}, nil
}

func (extension) Start(ctx context.Context) error {
    return nil
}

func (extension) Close(ctx context.Context) error {
    return nil
}

func (extension) OnBlockApplied(ctx context.Context, event hooks.BlockAppliedEvent) error {
    return nil
}

func (extension) OnExternalMessage(ctx context.Context, event hooks.ExternalMessageEvent) error {
    return nil
}

func (extension) OnBlockReceived(ctx context.Context, event hooks.BlockReceivedEvent) error {
    return nil
}
```

Build a custom node binary from the wrapper package:

```bash
cd example_extension
CGO_ENABLED=0 go build -o gton-node-with-extensions .
```
