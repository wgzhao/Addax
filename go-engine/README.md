# Addax Go Engine PoC

Experimental Go implementation of the proposed high-density offline batch ingestion engine (`streamreader`, `streamwriter`, `txtfilewriter`) for head-to-head benchmarking against Java Addax.

## Build

```bash
cd go-engine
go build -o bin/addax-go ./cmd/addax-go
```

## Quick Run & Benchmark

```bash
# Smoke tests with standard Addax jobs
./bin/addax-go ../core/src/main/job/job.json
./bin/addax-go ../core/src/main/job/stream2txt.json

# Fair end-to-end benchmarks with txtfilewriter (full row formatting + write)
/usr/bin/time -l ./bin/addax-go bench/stream2txt_1m_devnull.json
/usr/bin/time -l ./bin/addax-go bench/stream2txt_1m_dynamic.json
/usr/bin/time -l ./bin/addax-go bench/stream2txt_10m_const.json

# Checkpoint & Resume
./bin/addax-go --job-id demo-01 --state-dir /tmp/addax-go-state bench/stream2txt_1m_dynamic.json
./bin/addax-go --job-id demo-01 --state-dir /tmp/addax-go-state --resume bench/stream2txt_1m_dynamic.json

# 50 concurrent processes (50M total dynamic rows)
/usr/bin/time -p sh -c 'for i in $(seq 1 50); do ./bin/addax-go bench/stream2txt_1m_devnull.json >/dev/null 2>&1 & done; wait'
```

## Head-to-Head Comparison with Java Addax

Because Java `TxtFileWriter` validates that `path` is a writable directory (rejecting `/dev/null`), use `stream2txt_1m_dynamic.json` and `stream2txt_10m_const.json` (both write to `/tmp/addax-bench-out`) for an exact apples-to-apples run:

```bash
# Go engine
/usr/bin/time -l ./go-engine/bin/addax-go go-engine/bench/stream2txt_1m_dynamic.json
/usr/bin/time -l ./go-engine/bin/addax-go go-engine/bench/stream2txt_10m_const.json

# Java Addax (after: mvn package -Pdistribution -T1C -DskipTests)
/usr/bin/time -l sh target/addax-<version>/bin/addax.sh go-engine/bench/stream2txt_1m_dynamic.json
/usr/bin/time -l sh target/addax-<version>/bin/addax.sh go-engine/bench/stream2txt_10m_const.json
```
