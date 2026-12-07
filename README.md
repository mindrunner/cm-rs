# cm

[![CI](https://github.com/mindrunner/cm-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/mindrunner/cm-rs/actions/workflows/ci.yml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

A decentralized Solana snapshot cluster manager. `cm` indexes local `.tar.zst`
snapshot files, exposes them over HTTP, discovers and polls peers (static list
and/or Tailscale), downloads newer snapshots from peers with parallel chunked
transfers, optionally uploads to S3, and exports Prometheus metrics. When no
(or only slow) peers can serve, it can optionally fall back to external
snapshot sources — public mirrors like
[avorio](https://avorio.network/snapshots/) and gossip-advertised RPC nodes —
speed-testing candidates and downloading from the fastest, similar to
[solana-snapshot-finder](https://github.com/1dad-io/solana-snapshot-finder).

## Architecture

```mermaid
graph LR
    subgraph daemon ["cm daemon"]
        Indexer["Indexer + inotify"]
        PeerMgr["Peer Manager"]
        API["HTTP API :13080"]
        MetricsSrv["Metrics :9184"]
        AutoFetch["Auto-Fetch Loop"]
        S3Upload["S3 Uploader"]
    end

    SnapshotDir["Snapshot Directory"] --> Indexer
    Indexer --> API
    PeerMgr --> API
    PeerMgr --> AutoFetch
    AutoFetch -->|"download"| SnapshotDir
    Indexer --> S3Upload
    S3Upload -->|"upload"| S3["S3 Bucket"]
    Prometheus["Prometheus"] -->|"scrape"| MetricsSrv

    StaticPeers["Static Peers"] --> PeerMgr
    Tailscale["Tailscale"] --> PeerMgr
```

## Installation

### From source

```bash
cargo install --git https://github.com/mindrunner/cm-rs
```

Requires Rust 1.91+ (edition 2024).

### Pre-built binaries

Download from [GitHub Releases](https://github.com/mindrunner/cm-rs/releases).
Binaries are available for `x86_64-unknown-linux-gnu` and
`aarch64-unknown-linux-gnu`.

### Docker

```bash
docker pull ghcr.io/mindrunner/cm-rs:latest
docker run --rm -v /etc/cm:/etc/cm -v /mnt/snapshots:/mnt/snapshots \
  ghcr.io/mindrunner/cm-rs:latest daemon --config /etc/cm/config.toml
```

Or build locally:

```bash
docker build -t cm .
```

## Quick Start

Create a minimal config at `/etc/cm/config.toml`:

```toml
[node]
snapshot_dir = "/mnt/snapshots"

[peers.static]
hosts = ["peer1:13080", "peer2:13080"]
```

Run the daemon:

```bash
cm daemon --config /etc/cm/config.toml
```

## CLI Reference

```
cm <COMMAND>
```

| Command   | Description                                                | Key Flags                                    |
|-----------|------------------------------------------------------------|----------------------------------------------|
| `daemon`  | Run the full service (indexer, peers, API, metrics, fetch) | `-c, --config <PATH>` (default `/etc/cm/config.toml`) |
| `fetch`   | One-shot: discover peers, download best snapshot, exit     | `-c, --config <PATH>`, `--force` (bypass `min_slots_behind` gate) |
| `status`  | Query a running daemon and print snapshot/peer info        | `-u, --url <URL>` (default `http://localhost:13080`)   |
| `peers`   | List known peers with latency/bandwidth stats              | `-u, --url <URL>`                            |
| `upload`  | One-shot: upload best snapshot to S3                       | `-c, --config <PATH>`                        |

Logging is controlled via `RUST_LOG` (default: `cm=info`).

## Configuration Reference

Configuration is a TOML file. See [`examples/config.toml`](examples/config.toml)
for a fully commented example.

### `[node]`

| Key            | Type   | Default          | Description                          |
|----------------|--------|------------------|--------------------------------------|
| `snapshot_dir` | path   | **required**     | Directory containing `.tar.zst` snapshots |
| `listen_addr`  | string | `0.0.0.0:13080`  | API server bind address              |
| `metrics_addr` | string | `0.0.0.0:9184`   | Prometheus metrics bind address      |
| `cluster_name` | string | none             | Label added to all metrics           |

### `[peers]`

| Key             | Type     | Default | Description                       |
|-----------------|----------|---------|-----------------------------------|
| `poll_interval` | duration | `15s`   | How often to poll peers           |
| `discovery_wait` | duration | `5m`   | How long `cm fetch` keeps retrying peer discovery (`poll_interval` apart) while it finds no peers, e.g. while Tailscale is still connecting after boot. `0s` fails after one attempt. Not used when `[fallback]` is enabled |
| `dc_affinity`   | string[] | `[]`    | Prefer peers in these datacenters |

### `[peers.static]`

| Key    | Type       | Default | Description                     |
|--------|------------|---------|---------------------------------|
| `hosts`| string[]   | `[]`    | List of `host:port` peer addresses |

### `[peers.tailscale]`

| Key       | Type   | Default | Description                          |
|-----------|--------|---------|--------------------------------------|
| `enabled` | bool   | `false` | Enable Tailscale peer discovery      |
| `tag`     | string | none    | Tailscale ACL tag to filter by       |
| `port`    | u16    | `13080` | Port peers listen on                 |

### `[download]`

| Key                      | Type     | Default   | Description                                    |
|--------------------------|----------|-----------|------------------------------------------------|
| `backend`                | string   | `builtin` | Download backend: `builtin` or `aria2c`        |
| `parallel_chunks`        | u16      | `16`      | Number of parallel download chunks             |
| `min_slots_behind`       | u64      | `2500`    | Gate for **full** downloads: fetch a full only when the local bootstrap slot is at least this far behind the best peer (or on bootstrap), and only when it improves the bootstrap by at least this much. Incremental top-ups on the local full are not gated. |
| `max_full_snapshots`     | u32      | `2`       | Max full snapshots to retain                   |
| `max_incremental_snapshots` | u32   | `4`       | Max incremental snapshots to retain            |
| `min_speed`              | u64      | `0`       | Min bytes/sec; abort after 60s below and skip that peer this cycle. Not enforced on the last candidate peer. A 60s stall always aborts |

### `[download.aria2c]`

| Key          | Type     | Default            | Description                  |
|--------------|----------|--------------------|------------------------------|
| `binary`     | string   | `/usr/bin/aria2c`  | Path to aria2c binary        |
| `extra_args` | string[] | `[]`               | Additional aria2c arguments  |

### `[s3]`

| Key               | Type     | Default | Description                        |
|-------------------|----------|---------|------------------------------------|
| `enabled`         | bool     | `false` | Enable S3 uploads                  |
| `bucket`          | string   | `""`    | S3 bucket name                     |
| `region`          | string   | none    | AWS region                         |
| `endpoint`        | string   | none    | Custom S3 endpoint URL             |
| `prefix`          | string   | `""`    | Key prefix for uploaded objects    |
| `path_style`      | bool     | `false` | Use path-style bucket addressing   |
| `upload_interval` | duration | `5m`    | How often to check for new uploads |

### `[auto]`

| Key              | Type     | Default | Description                       |
|------------------|----------|---------|-----------------------------------|
| `enabled`        | bool     | `true`  | Enable periodic auto-fetch        |
| `check_interval` | duration | `30s`   | How often to check for new snapshots |

### `[fallback]`

External snapshot sources used when no cm peers are known, every measured peer
is slow, or all peer downloads failed in a cycle. Sources must follow the
agave RPC snapshot convention (`{base}/snapshot.tar.bz2` redirecting to the
concrete file). Candidates are probed for latency, filtered by slot lag,
speed-tested, and tried fastest-first through the same fetch policy as peers.
External archives carry no source-reported checksum (a local SHA-256 sidecar
is computed on admit), which is why this tier is opt-in.

| Key                  | Type     | Default                                          | Description                                        |
|----------------------|----------|--------------------------------------------------|----------------------------------------------------|
| `enabled`            | bool     | `false`                                          | Enable the external fallback tier                  |
| `mirrors`            | string[] | `["https://snapshots.avorio.network/mainnet-beta"]` | Static mirror base URLs                        |
| `rpc_urls`           | string[] | `["https://api.mainnet-beta.solana.com"]`        | RPC endpoints for `getClusterNodes` node discovery and `getSlot` tip |
| `min_peer_bandwidth` | u64      | `10000000`                                       | Peers measured below this (bytes/sec) count as slow; if **all** measured peers are slow, external is tried first (0 = off) |
| `max_slot_lag`       | u64      | `1300`                                           | Reject external snapshots this far behind the tip  |
| `max_candidates`     | usize    | `5`                                              | Speed-test the N lowest-latency discovered nodes (mirrors are always tested) |
| `probe_concurrency`  | usize    | `16`                                             | Concurrent probes                                  |
| `speed_test_bytes`   | u64      | `16777216`                                       | Bytes downloaded per candidate to measure speed    |
| `min_source_speed`   | u64      | `0`                                              | Drop candidates below this (bytes/sec); 0 = accept any |
| `probe_timeout`      | duration | `5s`                                             | Per-probe request timeout                          |
| `speed_test_timeout` | duration | `15s`                                            | Per-candidate speed-test budget                    |
| `cooldown`           | duration | `10m`                                            | Probe results are cached and reused this long      |

Duration values accept human-readable strings: `30s`, `5m`, `1h`, etc.

## Deployment

### systemd

A service file is included at [`cm.service`](cm.service):

```bash
sudo cp cm.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now cm
```

The service runs `cm fetch` before starting the daemon to ensure an initial
snapshot is available. A failed fetch does not block the daemon.

When `cm fetch` finds no peers, it retries discovery every `poll_interval`
for up to `peers.discovery_wait` (default `5m`) before it gives up, so a
fetch that starts before the network is up still finds its peers. The
`ExecStartPre` step is bound by systemd's `TimeoutStartSec`; raise it when
the fetch should be allowed to wait and download.

`cm fetch` exits non-zero when no usable local snapshot exists, or when the
local bootstrap is at least `min_slots_behind` behind the best peer, and no
download landed. A failed incremental top-up within tolerance exits 0. Gate a
validator start on it so the validator never boots from a stale snapshot.

### Docker Compose

```yaml
services:
  cm:
    image: ghcr.io/mindrunner/cm-rs:latest
    volumes:
      - ./config.toml:/etc/cm/config.toml:ro
      - /mnt/snapshots:/mnt/snapshots
    ports:
      - "13080:13080"
      - "9184:9184"
```

## API Endpoints

All endpoints are served on the address configured by `node.listen_addr`
(default `:13080`).

| Method | Path                            | Description                                  |
|--------|---------------------------------|----------------------------------------------|
| GET    | `/api/v1/snapshots`             | List all local snapshots (JSON array)        |
| GET    | `/api/v1/snapshot/{filename}`   | Download a snapshot file (supports `Range`)  |
| GET    | `/api/v1/peers`                 | List known peers with stats                  |
| GET    | `/api/v1/status`                | Daemon status (snapshots, highest slot, peer count) |
| GET    | `/v1/best_snapshots?max=N`      | Blockdaemon-compatible snapshot listing      |

Metrics are served on a separate port (`node.metrics_addr`, default `:9184`):

| Method | Path       | Description                    |
|--------|------------|--------------------------------|
| GET    | `/metrics` | Prometheus text format metrics |

## Metrics

All metrics are prefixed with `cm_`. If `cluster_name` is set, a `cluster`
label is added to every metric.

| Metric                            | Type      | Description                    |
|-----------------------------------|-----------|--------------------------------|
| `cm_local_snapshot_slot`          | gauge     | Highest local snapshot slot    |
| `cm_snapshots_local_total`        | gauge     | Number of local snapshots      |
| `cm_peer_latency_seconds`         | histogram | Peer poll RTT                  |
| `cm_peer_download_bytes_per_second` | histogram | Peer download bandwidth      |
| `cm_peer_errors_total`            | counter   | Peer error count               |
| `cm_peers_total`                  | gauge     | Number of known peers          |
| `cm_download_duration_seconds`    | histogram | Snapshot download duration     |
| `cm_download_bytes_total`         | counter   | Total bytes downloaded         |
| `cm_fallback_attempts_total`      | counter   | External-source fallback attempts by trigger |
| `cm_fallback_downloads_total`     | counter   | Completed downloads from external sources |
| `cm_s3_upload_duration_seconds`   | histogram | S3 upload duration             |

## Acknowledgments

`cm` was inspired by [Blockdaemon's solana-cluster](https://github.com/Blockdaemon/solana-cluster),
a Go-based tool for managing Solana snapshots across private clusters. If you're
looking for an alternative with a different architecture (centralized tracker +
sidecar model), check it out.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) for
details.
