# Addax Go POC Evaluation Report (MySQL / PostgreSQL)

Date: 2026-12-26
Host: Linux, 20 vCPU, 30 GiB RAM, local Docker containers
- MySQL 8.0.46 (127.0.0.1:13306, UTC)
- PostgreSQL 16.15 (127.0.0.1:15432, UTC)
- Go POC: `/var/tmp/addax-go-linux`
- Java baseline: `/opt/app/addax` 6.4.1-SNAPSHOT, OpenJDK 17.0.21.1
- Accuracy jobs run with `TZ=UTC` unless stated otherwise; performance jobs all `TZ=UTC`.

Artifacts: `/tmp/addax-go-eval/` (`sql/`, `jobs/`, `bench2/bench.csv`, `logs/`, `bench_run2.log`).

## 1. Accuracy Tests

### Coverage
- MySQL -> MySQL roundtrip on 9 rows: DATE 1000-01-01..9999-12-31, TIME 838:59:59 / -12:34:56 / 100:00:00, TIME(6), DATETIME, DATETIME(6), TIMESTAMP, TIMESTAMP(6), YEAR, DECIMAL(30,10), DOUBLE, VARBINARY, UTF-8/emoji/newline, NULL row, epoch/leap/pre-epoch/max-boundary rows.
- PostgreSQL -> PostgreSQL roundtrip on 11 rows: DATE/TIME/TIME(6)/TIMESTAMP/TIMESTAMP(6)/TIMESTAMPTZ/TIMESTAMPTZ(6)/TIMETZ, 0001 AD, BC dates, 1500/1582 ancient dates, 9999 boundary, DST transition instants with offsets, bytea/numeric/text, NULL row.
- Cross-DB MySQL <-> PostgreSQL on a 7-row portable dataset (DATE, TIME(6), DATETIME(6)->TIMESTAMP(6), TIMESTAMP(6)->TIMESTAMPTZ(6) and reverse).
- Same jobs were run with the Java Addax distribution as a behavioral reference; ground truth was checked with SQL `<=>` / `IS NOT DISTINCT FROM` against source rows.

### Results

| Area | Go POC result |
|---|---|
| DATE, TIME (seconds), TIME(6) | Exact on MySQL and PostgreSQL; MySQL TIME >24h / negative preserved correctly |
| DATETIME / TIMESTAMP / TIMESTAMPTZ (no fraction) | Exact |
| DATETIME(6) / TIMESTAMP(6) / TIMESTAMPTZ(6) | **FAIL: sub-millisecond precision truncated to milliseconds** - `.123456 -> .123`, `.000001 -> .000`, `.999999 -> .999`; MySQL->MySQL 7/9 rows, PG->PG 6/11 rows for ts6 and 5/11 for tstz6; same loss in both cross directions. TIME(6) retains full microseconds |
| PostgreSQL TIMETZ write | **FAIL: job aborts** with `ERROR: time out of range (SQLSTATE 22008)` for any non-NULL TIMETZ; reading TIMETZ is correct and preserves `.ffffff+offset` |
| Timezone = UTC | All remaining types/row boundaries exact (BC, 1500/1582, DST TIMESTAMPTZ instants, decimal, double, binary, unicode/newline, NULL) |
| Timezone = Asia/Shanghai (host default) | **FAIL: Go mishandles local TZ** - PG->PG naive TIMESTAMP shifted +8h (`08:30:45 -> 16:30:45`); MySQL TIMESTAMP -> PG TIMESTAMPTZ shifted -8h (instant changed); PG TIMESTAMPTZ -> MySQL TIMESTAMP shifted +8h and max-boundary row fails. Java same-DB roundtrips under Asia/Shanghai were exact for these rows; Java cross-DB TIMESTAMP/TIMESTAMPTZ also shifts, so both implementations need a defined TZ policy |
| MySQL extreme TIME | Go succeeds on `838:59:59`, `-12:34:56`, `100:00:00`; Java 6.4.1 fails these 3 rows as dirty records |
| Java reference issues | Java preserves datetime micros on MySQL copy, but its PG TIMETZ write shifts offsets and loses fractional digits (6/11 rows), and PG TIME(6) loses micros on some boundary rows (3/11); Java MySQL full table fails on extreme TIME |

Conclusion: Go POC is accurate for ordinary dates/times and all non-temporal types, but **not release-ready for date/time fidelity** until (1) microsecond precision for DATETIME/TIMESTAMP/TIMESTAMPTZ is preserved, (2) PG TIMETZ write is implemented, (3) timezone behavior is fixed/configured (currently requires `TZ=UTC`).

## 2. Performance Tests

### Method
- Dataset: 1,000,000 rows x 14 columns (int/bigint/decimal/double/varchar/text/tinyint/date/datetime(3)/time/timestamp/bytea, ~5% NULLs), ~150 MB logical, ~180 MB text output. Same data in both DBs.
- Workloads: `*_read` = reader -> txtfilewriter to tmpfs (`/dev/shm`); `*_copy` = same-DB reader -> writer with `writeMode=insert`, `batchSize=2048`, `preSql` truncate.
- 1 warmup + 3 measured runs per tool/channel; medians reported; all runs verified 1,000,000 rows and 0 failed.
- Channels 1/4/8. Go splits = 4x channel (1/16/32); Java splits = 5x channel (5/20/40).
- Go: default binary flags (`-max-memory 64` MB). Java: `/opt/app/addax` plugin jars with a measurement copy where `core.container.job.sleepInterval` was reduced 3000 -> 100 ms and report upload disabled; phase = first `Begin reading` log to `scheduler has completed all tasks` (includes <=100 ms final poll). Wall adds ~0.7 s JVM startup. Java launcher leaves `DEFAULT_JVM` empty, so heap is JVM default (~7.7 GB max); a check with `-Xmx1G` gave the same phase times with RSS 1.9-2.7 GB.
- MySQL container was tuned to `innodb_redo_log_capacity=1G`, `innodb_buffer_pool_size=1G` to remove redo-checkpoint stalls observed with the default 100 MB redo log. MySQL ch1 copy remains fsync-bound and variable (Go 7.7-14.0 s, Java 24-25 s).

### Results (median phase time / rows per second)

| Workload | Ch | Go time (s) | Go rows/s | Java time (s) | Java rows/s | Speedup |
|---|---:|---:|---:|---:|---:|---:|
| mysql read -> txt | 1 | 0.74 | 1,351,000 | 2.70 | 370,000 | 3.6x |
| mysql read -> txt | 4 | 0.29 | 3,472,000 | 1.20 | 834,000 | 4.1x |
| mysql read -> txt | 8 | 0.31 | 3,226,000 | 1.11 | 903,000 | 3.6x |
| mysql copy | 1 | 11.10 (7.8-13.7) | 90,000 | 24.65 (24.6-29.6) | 40,600 | 2.2x |
| mysql copy | 4 | 2.73 | 367,000 | 8.41 | 119,000 | 3.1x |
| mysql copy | 8 | 1.88 | 532,000 | 5.11 | 196,000 | 2.7x |
| postgres read -> txt | 1 | 0.64 | 1,572,000 | 2.60 | 385,000 | 4.1x |
| postgres read -> txt | 4 | 0.21 | 4,695,000 | 1.10 | 912,000 | 5.2x |
| postgres read -> txt | 8 | 0.16 | 6,329,000 | 1.00 | 1,003,000 | 6.3x |
| postgres copy | 1 | 4.42 | 226,000 | 12.62 | 79,000 | 2.9x |
| postgres copy | 4 | 1.35 | 739,000 | 4.10 | 244,000 | 3.0x |
| postgres copy | 8 | 0.85 | 1,176,000 | 2.29 | 436,000 | 2.7x |

Resource usage (median of measured runs):
- Memory: Go 20-120 MB RSS; Java 2.7-11.4 GB RSS (default unbounded heap; still 1.9-2.7 GB with `-Xmx1G`).
- CPU (wall-normalized): Go copy mysql ch4 79%, PG ch4 394%; Java copy mysql ch4 274%, PG ch4 212%. Go read uses 155-809% CPU, Java read 216-790%.
- Scaling: both scale to 4-8 channels; Go read peaks at ch4 for MySQL (~3.5M rows/s) and keeps improving to ch8 for PG (~6.3M rows/s); copy improves through ch8 for both.

### Key takeaways
1. Go POC is **2.7x-6.3x faster** than Java 6.4.1 on the data path for local MySQL/PostgreSQL, with **1-2 orders of magnitude lower RSS**.
2. Highest-priority correctness fix: datetime/timestamp microsecond truncation to milliseconds (affects all DB-to-DB paths, including cross-DB).
3. Implement PostgreSQL TIMETZ write; preserve Go's better MySQL TIME handling.
4. Fix timezone semantics: naive timestamps and cross-DB TIMESTAMP/TIMESTAMPTZ currently break under Asia/Shanghai; require/force UTC connection/process timezone or implement explicit `common.column.timeZone` handling.
