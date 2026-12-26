<p align="center">
    <img alt="Addax Logo" src="https://github.com/wgzhao/Addax/blob/master/images/logo.svg?raw=true" width="205" />
</p>
<p align="center"><b>Addax Next — High-Density Single-Machine Offline Batch Ingestion Engine (Go)</b></p>
<p align="center"><a href="README.md">简体中文</a> | <b>English</b></p>

> [!IMPORTANT]
> You are on the long-lived **`next` branch** (Go next-generation engine), maintained and released alongside the Java 6.x stable line on [`master`](https://github.com/wgzhao/Addax/tree/master).

## Scope & Core Design

Addax Next is purpose-built for **pure offline batch ingestion under high single-machine concurrency (dozens to hundreds of concurrent jobs)**. CDC/streaming (handled by Flink SQL / SeaTunnel) and schema evolution (handled by [Addax Admin](https://github.com/wgzhao/addax-admin)) are explicitly out of scope so all engineering effort focuses on **throughput, low memory footprint, and fault recoverability**:

- **Low Footprint**: Pure Go static binary (`CGO_ENABLED=0`, ~14 MB), millisecond startup, and **20–120 MB RSS** per job (vs 1.9–11.4 GB on Java).
- **Columnar Batches & Bounded Backpressure**: Arrow-like contiguous `ColumnarBatch` vectors recycled through a fixed-slot `BoundedPool` for minimal GC and strict memory caps.
- **Dynamic Split Scheduling (Work Stealing)**: Deterministic split planning paired with a shared worker queue eliminates tail latency from key skew.
- **Split-Level Checkpoint & Idempotency**: Local atomic split checkpoints (`--job-id`, `--state-dir`, `--resume`) and deterministic staging commits for file outputs.
- **Config Compatibility**: Executes existing Addax JSON job configurations directly (`content`, `connection`, `@table`, `splitPk`, `writeMode`, `preSql`/`postSql`).

## Performance & Accuracy Baseline

See **[PERFORMANCE.md](PERFORMANCE.md)** for full methodology, boundary coverage, and verified checksums:

- **Throughput** (1M rows × 14 cols, ~150 MB logical, MySQL 8.0 / PostgreSQL 16):
  - MySQL read → txt: **3.6x–4.1x** faster (up to 3.47M rows/s)
  - MySQL copy: **2.2x–3.1x** faster (up to 532k rows/s)
  - PostgreSQL read → txt: **4.1x–6.3x** faster (up to 6.33M rows/s)
  - PostgreSQL copy (native `COPY FROM`): **2.7x–3.0x** faster (up to 1.18M rows/s)
- **Memory (RSS)**: Go **20–120 MB** vs Java **1.9–11.4 GB** (**1–2 orders of magnitude lower**).
- **Accuracy**: **0 mismatches** across MySQL/PostgreSQL same-DB and cross-DB boundary suites (BC..9999 dates, microsecond `DATETIME(6)`/`TIMESTAMP(6)`/`TIMESTAMPTZ(6)`/`TIME(6)`, PG `TIMETZ`, extreme MySQL `TIME`, `DECIMAL(30,10)`, binary, UTF-8/emoji, NULL) under `TZ=UTC`, `TZ=Asia/Shanghai`, and `TZ=America/New_York`.

## Supported Data Sources

See **[support_data_sources.md](support_data_sources.md)** for the full plugin matrix (built-in native vs planned JDBC Bridge). Currently built in:

| Data Source | Reader | Writer | Highlights |
| :--- | :---: | :---: | :--- |
| `stream` | ✅ | ✅ | Constant / `random` / `incr` generators; console, staged file, or discard sink |
| `txtfile` | — | ✅ | `txt`/`csv`, `truncate`/`overwrite`/`append`/`nonConflict`, `gzip`, atomic split staging |
| `mysql` | ✅ | ✅ | `jdbc:mysql://` support, `splitPk` range splits, `insert`/`replace`/`update`, synchronized UTC timezone |
| `postgresql` | ✅ | ✅ | `jdbc:postgresql://` support, `splitPk` range splits, native binary `COPY FROM` (auto-fallback to parameterized `INSERT` for unknown OIDs like `TIMETZ`), `update(keys...)` |

## Build & Run

Requires **Go 1.25+**.

```bash
# Native build
go build -o bin/addax ./cmd/addax

# Static Linux x86_64 cross-compile
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o bin/addax-linux ./cmd/addax

# Docker image
docker build -t addax:next .

# Run a job
./bin/addax job.json

# Run with split-level checkpoint & resume
./bin/addax --job-id sync-001 --state-dir /tmp/addax-state job.json
./bin/addax --job-id sync-001 --state-dir /tmp/addax-state --resume job.json
```

## Development & Code Style

- Format and verify before opening a PR: `gofmt -w .`, `go vet ./...`, `go test ./...`, and `CGO_ENABLED=0 go build ./cmd/addax`.
- Architecture guidelines are documented in [AGENTS.md](AGENTS.md); PR and commit conventions are in [CONTRIBUTING.md](CONTRIBUTING.md).

## License

Licensed under the [Apache License 2.0](LICENSE).
