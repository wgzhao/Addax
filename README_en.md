<p align="center">
    <img alt="Addax Logo" src="https://github.com/wgzhao/Addax/blob/master/images/logo.svg?raw=true" width="205" />
</p>
<p align="center"><b>Addax Next — High-Density Single-Machine Offline Batch Ingestion Engine (Go)</b></p>
<p align="center"><a href="README.md">简体中文</a> | <b>English</b></p>

> [!IMPORTANT]
> You are on the long-lived **`next` branch** (Go next-generation engine, latest preview [`2026.12-alpha.2`](release-notes/2026.12-alpha.2.md)), maintained and released alongside the Java 6.x stable line on [`master`](https://github.com/wgzhao/Addax/tree/master).

## Scope & Core Design

Addax Next is purpose-built for **pure offline batch ingestion under high single-machine concurrency (dozens to hundreds of concurrent jobs)**. CDC/streaming (handled by Flink SQL / SeaTunnel) is explicitly out of scope so all engineering effort focuses on **throughput, low memory footprint, zero-dependency deployment, and fault recoverability**:

- **Low Footprint**: Pure Go static binary (`CGO_ENABLED=0`), millisecond startup, and **20–120 MB RSS** per job (vs 1.9–11.4 GB on Java), comfortably running 100+ concurrent jobs on one host.
- **29 Native Go Data Sources + Shared JDBC Bridge**: Built-in pure-Go plugins across RDBMS, OLAP, files, object storage, HDFS (pure-Go Parquet/ORC, Snappy/Zstd, and Kerberos), NoSQL, time-series, and MQ. Long-tail vendor JDBC sources (DM, Kingbase, DB2, OceanBase, Sybase, HANA, generic RDBMS) run through a precompiled Java 8+ shared `addax-jdbc-bridge` daemon (single JVM shared across concurrent jobs, auto-started on demand).
- **Columnar Batches & Bounded Backpressure**: Contiguous `ColumnarBatch` vectors recycled through a fixed-slot `BoundedPool`, with token-bucket rate limiting and configurable `errorLimit` (Fail-Fast by default).
- **Dynamic Split Scheduling (Work Stealing)**: Deterministic split planning (integer/date/string ranges and skew-resistant quantile sampling) paired with a shared worker queue eliminates tail latency.
- **Split-Level Checkpoint & Idempotency**: Local atomic split checkpoints (`--job-id`, `--state-dir`, `--resume`) and deterministic staging commits for file outputs.
- **Drop-In Config Compatibility**: Executes existing Addax JSON / JSONC / YAML job files with native `-p` / `-D` variable expansion, `${enc:...}` secret decryption, `conf/core.json` auto-discovery, legacy stringified booleans, and built-in lightweight transformers (`dx_substr`, `dx_replace`, `dx_filter`, `dx_pad`, `dx_trim`, `dx_lower`, `dx_upper`, `dx_md5`).

## Performance & Accuracy Baseline

See **[PERFORMANCE.md](PERFORMANCE.md)** for full methodology and verified checksums, and **[e2e/ACCURACY_MATRIX.md](e2e/ACCURACY_MATRIX.md)** for cross-plugin E2E accuracy coverage:

- **Throughput** (1M rows × 14 cols, ~150 MB logical, MySQL 8.0 / PostgreSQL 16):
  - MySQL read → txt: **3.6x–4.1x** faster (up to 3.47M rows/s)
  - MySQL copy: **2.2x–3.1x** faster (up to 532k rows/s)
  - PostgreSQL read → txt: **4.1x–6.3x** faster (up to 6.33M rows/s)
  - PostgreSQL copy (native `COPY FROM`): **2.7x–3.0x** faster (up to 1.18M rows/s)
- **Memory (RSS)**: Go **20–120 MB** vs Java **1.9–11.4 GB** (**1–2 orders of magnitude lower**).
- **Accuracy**: **0 mismatches** across MySQL/PostgreSQL boundary suites (BC..9999 dates, microsecond `DATETIME(6)`/`TIMESTAMP(6)`/`TIMESTAMPTZ(6)`/`TIME(6)`, PG `TIMETZ`, `DECIMAL(30,10)`, binary, UTF-8/emoji, NULL) under `TZ=UTC`, `TZ=Asia/Shanghai`, and `TZ=America/New_York`.

## Supported Data Sources

See **[support_data_sources.md](support_data_sources.md)** for the full plugin matrix (or run `./bin/addax --list-plugins`):

| Category | Supported Plugins |
| :--- | :--- |
| **RDBMS (Native Go)** | `mysql`, `postgresql`, `greenplum`, `sqlserver`, `oracle`, `sqlite` |
| **OLAP / Cloud DW (Native Go)** | `clickhouse`, `doris`, `starrocks`, `databend`, `bigquery` |
| **Files / Object Storage / Big Data (Native Go)** | `txtfile`, `jsonfile`, `excel`, `dbf`, `ftp` (FTP/SFTP), `http`, `s3`, `hdfs` (Parquet/ORC/Kerberos), `hive` (Reader) |
| **NoSQL / Time-Series / MQ / Test (Native Go)** | `mongodb`, `redis`, `elasticsearch`, `kafka`, `cassandra`, `influxdb2`, `tdengine`, `iotdb`, `stream` |
| **Shared JDBC Bridge (JRE 8+)** | `jdbcbridge`, `rdbms`, `dm`, `kingbase`, `oceanbase`, `db2`, `sybase`, `hana` |

## Install & Run

### Prebuilt Archives (Recommended)

Download the latest preview archive from [GitHub Releases](https://github.com/wgzhao/Addax/releases) (includes `bin/addax`, `bin/addax.sh`, precompiled `bridge/jdbc-bridge/addax-jdbc-bridge.jar`, `conf/core.json`, and sample jobs).

### Build from Source

Requires **Go 1.26+**:

```bash
# Native build
go build -o bin/addax ./cmd/addax

# Static Linux x86_64 cross-compile
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o bin/addax-linux ./cmd/addax

# Docker image
docker build -t addax:next .
```

### Common Commands

```bash
# Run a job (JSON / JSONC / YAML)
./bin/addax job/job.json

# Pass job variables natively (no shell re-expansion)
./bin/addax -Ddt=20261227 -p "-Denv=prod" job.json

# Static config validation & split dry-run
./bin/addax --check job.json
./bin/addax --dry-run job.json

# Run with split-level checkpoint & resume
./bin/addax --job-id sync-001 --state-dir /tmp/addax-state job.json
./bin/addax --job-id sync-001 --state-dir /tmp/addax-state --resume job.json

# List plugins / encrypt a secret / print version
./bin/addax --list-plugins
./bin/addax --encrypt "my-secret"
./bin/addax --version
```

Key runtime flags: `--parallelism N`, `--batch-size N`, `--max-memory MB`, `--speed-byte N`, `--speed-record N`, `--core-config PATH`, `--log-level LEVEL`, `--log-dir DIR`, `--no-log-file`.

## Roadmap & Architecture

- Engine roadmap: [ROADMAP.md](ROADMAP.md)
- Next-gen integrated Go control plane (`addax-server` + `addax worker`): [docs/adr/0001-addax-server-architecture.md](docs/adr/0001-addax-server-architecture.md)
- Release notes: [release-notes/](release-notes/)

## Development & Code Style

- Verify before opening a PR: `gofmt -l cmd internal`, `go vet ./...`, `go test ./...`, and `CGO_ENABLED=0 go build ./cmd/addax`.
- Architecture guidelines are documented in [AGENTS.md](AGENTS.md); PR and commit conventions are in [CONTRIBUTING.md](CONTRIBUTING.md).

## License

Licensed under the [Apache License 2.0](LICENSE).
