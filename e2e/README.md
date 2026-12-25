# Addax plugin E2E suite

Runs the *packaged distribution* -- real `bin/addax.sh`, real `plugin/` tree, real job
config files -- against throwaway databases, and asserts what came out. It exists
because a change to shared code (`CommonRdbmsWriter`, the `writeMode` templates in
`WriterUtil`, the type handling in `CommonRdbmsReader`) has no other way of showing its
blast radius: the build compiles, and nothing else checks that a plugin still moves data.

Because it drives the packaged layout, it also covers things a unit test cannot: plugin
resolution through `plugin.json`, the `JarLoader` classpath built from each plugin's
`libs/`, the `${placeholder}` substitution in job files, and `addax.sh`'s argument
handling and exit codes.

## Requirements

- JDK 17 on `PATH` (the launcher enforces it)
- A built distribution: `target/addax-<version>/`
- A container runtime: Docker, or Apple's `container` on macOS — only for the cases that
  read or write a database. The file and HDFS cases run without one.

## Quick start

```bash
# 1. build the distribution (the same two invocations the release uses)
mvn -B -T 1C -DskipTests -Dmaven.javadoc.skip=true -Dmaven.source.skip=true -Dgpg.skip=true clean package
mvn -B -T 1  -DskipTests -Dmaven.javadoc.skip=true -Dmaven.source.skip=true -Dgpg.skip=true package -Pdistribution

# 2. start the databases
./e2e/start-db.sh --dbs mysql,postgres

# 3. run
./e2e/run.sh                          # everything
./e2e/run.sh --dbs mysql '060*'       # one case
./e2e/run.sh --list                   # what would run
./e2e/stop-db.sh                      # throw the databases away
```

`run.sh` finds the newest `target/addax-*/` by default; set `ADDAX_HOME` to test a
different one (for example an installed `/opt/addax`).

## Container runtimes

`E2E_RUNTIME` selects the runtime; by default Docker is preferred and Apple's
`container` is the fallback. Docker is what CI uses, so a machine that can run both
tests the same way CI does.

| | Docker | Apple `container` |
|---|---|---|
| Databases reachable at | `127.0.0.1:<published port>` | the container's own address |
| Port publishing | used | **not used** |
| Start the daemon | Docker Desktop / OrbStack / colima | `container system start` |

Apple's `container` (0.8.0) publishes a port that accepts a TCP connection and then
silently drops it: `nc -z` reports the port open, no protocol ever gets through, with
either `-p 13306:3306` or `-p 127.0.0.1:13306:3306`. Its containers are directly
routable on the vmnet bridge though, so on that runtime the suite skips publishing and
connects to the container address instead (`rt_apply_endpoints` in `lib/runtime.sh`).
An explicitly configured `MYSQL_HOST`/`POSTGRES_HOST` always wins over that
substitution.

Host ports are deliberately not 3306/5432: developer machines tend to have a real
database on those, and the suite must not care.

## Layout

```
e2e/
├── db.env                   connection parameters, container names, image tags
├── start-db.sh / stop-db.sh docker run + readiness polling for core DBs
├── start-service.sh / stop-service.sh modular container lifecycle for Tier 1 services
├── assemble.sh              minimal distribution builder for targeted plugin runs
├── select-cases.py          change-driven CI router (tier + pom.xml dep mapping)
├── run.sh                   the runner
├── lib/
│   ├── common.sh            logging, case discovery, summary
│   ├── runtime.sh           docker <-> Apple container abstraction
│   ├── service.sh           modular service loader & readiness polling
│   ├── db.sh                db_reset / db_query / db_load
│   ├── assert.sh            assertions available to verify scripts
│   └── addax.sh             ADDAX_HOME resolution, -p building, job execution
├── services/<svc>/          per-service container definitions (clickhouse, mongodb, elasticsearch, sftp, s3)
├── fixtures/<db>/           schema.sql + seed.sql, shared by every case
└── cases/<NNN_name>/        one directory per case
```

## Two-tier suite & on-demand assembly

Cases are split into two tiers via `TIER` in `case.env`:

- `TIER="core"` (default when omitted): the core regression suite (`010_`–`270_`). Runs whenever `core/`, `lib/`, a core plugin, shared fixtures/harness, or a core dependency version in `pom.xml` changes.
- `TIER="plugin"`: on-demand plugin suites (`300_`+). Run when the corresponding plugin (or its dependency in root `pom.xml`) changes, on the weekly schedule, or via `workflow_dispatch`.

To build and run only specific plugin cases without building all 68 plugins:

```bash
./e2e/assemble.sh --cases 300_duckdb_roundtrip,340_jsonfilereader --out target/addax-e2e-min
ADDAX_HOME="$(pwd)/target/addax-e2e-min" ./e2e/run.sh --tier plugin 300_duckdb_roundtrip 340_jsonfilereader
```

## Adding a case

Adding a case means adding a directory under `cases/`. Nothing else needs editing --
`run.sh` discovers them.

| File | Required | Meaning |
|---|---|---|
| `case.env` | yes | `DBS="mysql postgres"`, `SRC_DB`, `DST_DB`; optional `TIER="core\|plugin"`, `SERVICES="..."`, `PLUGINS="..."`, `EXTRA_PLUGINS="..."`, `CASE_JVM_ARGS="..."` |
| `job.json` or `job.NN.json` | yes | one job, or several executed in `sort -V` order (round-trip cases need two) |
| `setup.sh` | no | runs after the fixture reset, before the first job. Sourced, so it sees `$E2E_CASE_OUT`, `$CASE_DIR`. May write `$E2E_CASE_WORK/extra.params` (`key=value` injected as `-D`) or `$E2E_CASE_WORK/setup.env` (sourced before `build_addax_params`, e.g. to override `ADDAX_HOME`). Exiting 77 skips the case |
| `teardown.sh` | no | runs on case exit (pass or fail) to clean up local test servers or background processes |
| `verify.sh` | no* | sourced on top of `lib/*.sh`; non-zero means the case failed |
| `verify.<db>.sql` | no* | declarative: run against `<db>`, compared with a golden file |
| `expect.txt` / `expect.<db>.txt` | no | the golden file |
| `EXPECTED_FAIL="reason"` in `case.env` | no | marks a known defect (see below) |

\* exactly one of `verify.sh` / `verify.<db>.sql`.

`case.env` may also set `CASE_TIMEOUT` (seconds, applied only where `timeout(1)`
exists -- not on macOS by default).

A case runs when every database it lists in `DBS` is covered by `--dbs`, so
`./e2e/run.sh --dbs mysql` skips anything needing PostgreSQL.

## How cases prove themselves

- **Database targets** -- a query is run against the target and compared line by line
  with a golden file. Project every column through `CONCAT_WS`/`concat_ws` into one
  delimited column with an `ORDER BY`, and null-wrap every column: a NULL reaching
  `CONCAT_WS` is dropped silently, which shifts the remaining columns left and turns a
  real bug into an unreadable diff. Wrap string columns in brackets -- an empty string
  is then visibly `[]` rather than an ambiguous empty field, and a value with trailing
  spaces does not end a line in invisible whitespace that an editor can strip away.
- **File targets** -- the produced file is compared byte for byte. Where the writer
  mints its own file name (`hdfswriter` always appends a timestamp), match it with a
  glob and assert the count. `assert_dir_matches` concatenates the parts in name order.
- **Binary formats** -- parquet and ORC are read back with `hdfsreader` and landed as
  csv, which is then compared. That also covers the reader. `compress` is deliberately
  not `NONE`: parquet is written with ZSTD (zstd-jni) and ORC with LZ4 (aircompressor),
  so the codec paths are on the tested route instead of being skipped, and the round
  trip proves the reader decodes what the writer compressed.

Golden files are deliberately small enough to review by eye in a pull request. That is
the only thing standing between this suite and goldens that quietly encode a bug.

## Date and time

The fixture carries `d`, `t`, `dt` and `ts` on every table, seeded with the values
that break implementations: just after the epoch, the far end of the MySQL TIMESTAMP
range (2038-01-19), a leap day, a pre-epoch date, and NULLs. The two dialects declare
them so the rows stay logically identical -- MySQL `TIMESTAMP` where PostgreSQL has
`timestamptz`, which is the one column whose JDBC type differs meaningfully between
the two.

Two different things are being asserted, and the distinction matters:

- **Naive columns** (`DATE`, `TIME`, `DATETIME` / `timestamp`) hold a wall clock. Their
  goldens assert the wall clock survived.
- **tz-aware columns** (`TIMESTAMP` / `timestamptz`) hold an instant. Their goldens
  render it `AT TIME ZONE 'UTC'`, so the comparison says nothing about which zone the
  process ran in -- and that is the point. `150_postgresql_datetime_tz` runs the exact
  same job as `140` with `CASE_TZ=Asia/Shanghai` against the **same golden**: if the
  pipeline ever let the JVM's zone leak into a stored instant, 140 would still pass and
  150 would fail by eight hours.

The JVM default timezone is otherwise pinned to `UTC` for every job (see `TZ=` in
`lib/addax.sh`), because it decides the wall clock for the whole RDBMS path: the reader
converts through `Calendar.getInstance()`, the drivers render in the connection's zone,
and `TimestampColumn.asString()` uses it directly. Without the pin, a laptop in
Asia/Shanghai and a CI runner in UTC produce different text from the same job, and a
golden could only ever be right on one of them.

Two quirks are recorded in the goldens rather than worked around:

- A writer-level `dateFormat` (txtfilewriter, `fileFormat: csv`/`text`) formats **every**
  date/time column through one pattern, including `TIME` -- whose value is
  millis-of-day, so it comes out anchored at the epoch:
  `08:30:45` renders as `1970-01-01 08:30:45` (`160_mysql_datetime_to_txt`).
- Without a `dateFormat`, `DATE` and `TIME` (`DateColumn`) are timezone-free civil values
  rendered directly in the proleptic Gregorian calendar without applying
  `common.column.timeZone` (`165_postgresql_date_time_tz_txt`), whereas an epoch-millis
  `DATETIME` `DateColumn` renders through `common.column.timeZone` (PRC/`GMT+8` by default)
  and a `TIMESTAMP` (`TimestampColumn`) renders through the JVM zone.
- Known upstream library/driver limitations on the `1582-10-05`..`1582-10-14` Gregorian
  cutover gap dates (tracked upstream rather than worked around in Addax):
  - `javadbf` (`dbfwriter`) requires `java.util.Date` for `DBFDataType.DATE` and formats it
    with a hybrid `GregorianCalendar`, mapping `1582-10-05`..`1582-10-14` to `1582-10-15`..`1582-10-24`
    (non-gap pre-1582 dates such as `1500-02-28` and `0001-01-01` round-trip intact).
  - DuckDB JDBC maps `1582-10-05`..`1582-10-14` to `1582-10-20` in both `getObject(LocalDate.class)`
    reads and `LocalDateTime` `TIMESTAMP` writes (`append(LocalDateTime)` / `setObject(LocalDateTime)`).

Also worth knowing when writing job files: `connection.jdbcUrl` is read with
`getString()`, so it must be a **plain string**. The list form (`["jdbc:..."]`) is
tolerated on the reader side -- cases 010 and 020 exercise it -- but on the writer side
it fails with `Cannot create JDBC driver ... for connect URL '["jdbc:..."]'`, which at
least names the mangled URL.

Every job sets an explicit `errorLimit`:

```json
"errorLimit": { "record": 0 }
```

Without it both `checkRecordLimit` and `checkPercentageLimit` return early -- they only
act when a limit is configured -- so a job whose records all fail to write still exits
0. With the limit set, the same failure stops the job with a message naming the
underlying database error, which is a far better diagnostic than a diff against a
golden file. The exit code alone is never the whole assertion: every case also checks
content.

## Updating a golden

```bash
./e2e/run.sh --dbs mysql '060*' --update-expect
git diff e2e/cases/060_mysql2txt_csv/expect.txt      # read every line
```

Run it to capture output you have *already* decided is correct -- never to make a
failing case green. The diff is a normal file diff, so a reviewer sees exactly what
was blessed.

## Known defects

`EXPECTED_FAIL="..."` in a `case.env` marks a case that documents a real, unfixed
defect. The case still runs, and its result is reported as `XFAIL` instead of `FAIL`.
If it ever passes, the run **fails** with `XPASS`: the defect is gone, and the marker
must be removed so the fix stays protected.

No case is currently marked.

## The `-p` minefield

Job files get their connection parameters as `${placeholders}`, substituted from
System properties. To set one you pass:

```bash
addax.sh -p"-Dmysql_host=127.0.0.1" job.json
```

Three rules follow from how that is implemented, and all three are silent failures if
you get them wrong:

1. **Values may only contain `[A-Za-z0-9_.:/@%+,=-]`.** `addax.sh` expands the `-p`
   argument through `sh -c` *without quoting it*, so a `&`, a space, a quote or a `$`
   in a value is shell syntax there -- a JDBC URL with a query string would background
   the JVM and try to run the rest as a command. `run.sh` rejects anything else up
   front (`assert_param_safe`). Keep JDBC URLs query-string free; the drivers do not
   need one here.
2. **Placeholders are `${lower_snake_case}`, never dotted.** The substitution regex is
   `(\$)\{?(\w+)\}?`, so `${mysql.host}` silently becomes `${mysql` + `.host}`.
3. **An undefined variable is left literally in the job file**, with no error. Every
   value `run.sh` passes is checked to be non-empty, but a new placeholder needs adding
   to `build_addax_params` in `lib/addax.sh`.

## When a case fails

Everything lands under `$E2E_WORK_DIR` (`${TMPDIR:-/tmp}/addax-e2e` by default):

```
<case>/logs/<job>.console.log   the addax console output for that job
<case>/actual/                  what the verify queries returned, next to the golden
<case>/addax-params.txt         the resolved ADDAX_HOME and the full -p string
<case>/evidence/                collected on failure: job files, goldens, logs
```

The `-p` string matters because the `${placeholder}` substitution happens in memory
before parsing: there is no "resolved job file" anywhere on disk to look at.

In CI the whole work directory is uploaded as the `e2e-logs` artifact on failure.

## Coverage

| Case | Reader | Writer | Also covers |
|---|---|---|---|
| 010_mysql2postgresql | mysqlreader | postgresqlwriter | `splitPk`, 3 channels, `preSql` |
| 020_postgresql2mysql | postgresqlreader | mysqlwriter | `splitPk`, `preSql` |
| 040_mysql2mysql_upsert | mysqlreader | mysqlwriter | `writeMode: update(id)` -> ON DUPLICATE KEY UPDATE |
| 050_postgresql2postgresql_upsert | postgresqlreader | postgresqlwriter | `writeMode: update(id)` -> ON CONFLICT, `postSql` |
| 060_mysql2txt_csv | mysqlreader | txtfilewriter | csv quoting, header, `nullFormat` |
| 070_postgresql2hdfs_text | postgresqlreader | hdfswriter | TEXT on `file:///` |
| 080_mysql2hdfs_parquet | mysqlreader + hdfsreader | hdfswriter | parquet round-trip |
| 090_postgresql2hdfs_orc | postgresqlreader + hdfsreader | hdfswriter | ORC round-trip |
| 100_mysql2hdfs_overwrite | mysqlreader | hdfswriter | `overwrite` replaces the previous file |
| 110_mysql2txt_append | mysqlreader | txtfilewriter | append extends the file a previous run wrote |
| 120_postgresql2txt_sql | postgresqlreader | txtfilewriter | `fileFormat: sql` |
| 130_mysql_datetime | mysqlreader | mysqlwriter | DATE, TIME, DATETIME, TIMESTAMP round-trip |
| 140_postgresql_datetime | postgresqlreader | postgresqlwriter | date, time, timestamp, timestamptz round-trip |
| 150_postgresql_datetime_tz | postgresqlreader | postgresqlwriter | same, run with a JVM zone 8 hours from UTC |
| 160_mysql_datetime_to_txt | mysqlreader | txtfilewriter | writer-level `dateFormat` rendering |
| 170_mysql_datetime_to_postgresql | mysqlreader | postgresqlwriter | the same values across dialects |
| 180_bit_mysql2postgresql | mysqlreader | postgresqlwriter | BIT widths 1/3/8/16/64 and NULL survive MySQL -> PostgreSQL |
| 190_bit_postgresql2mysql | postgresqlreader | mysqlwriter | the same widths in the opposite direction |
| 200_sqlite2sqlite | sqlitereader | sqlitewriter | embedded SQLite: dynamic typing, DECIMAL and DATETIME fidelity, `splitPk` |
| 210_driver_isolation | mysqlreader | mysqlwriter | the reader's `connection.driver` must not leak into the writer (deprecated Connector/J shim load count) |
| 220_mysql_split_nullable_pk | mysqlreader | mysqlwriter | nullable `splitPk` with NULL rows: `IS NULL` slice, `where` containing OR, MIN/MAX stays aggregate-free |
| 230_postgresql_money | postgresqlreader | postgresqlwriter | `money` columns under US dot-decimal and `de_DE.utf8` comma-decimal locales, NULLs, negative sub-unit, and large 64-bit values |
| 260_hdfsreader_roundtrip | streamreader + hdfsreader | hdfswriter | parquet and ORC round-trip on `file:///`: decimal, date, timestamp, boolean, array, map, type aliases, `column: ["*"]` |
| 270_txtfile_reader | txtfilereader | txtfilewriter | `column.name` over a quoted header, four files on two channels, single path ending in `]`, gzip, regex-metachar delimiter |

### On-demand plugin coverage (Tier 0, zero-container)

| Case | Reader | Writer | Also covers |
|---|---|---|---|
| 300_duckdb_roundtrip | txtfilereader + duckdbreader | duckdbwriter + txtfilewriter | DuckDB appender path, `DECIMAL(10,2)`, `DATE`/`TIMESTAMP`, `splitPk`, CJK/quotes/nulls |
| 310_access_roundtrip | txtfilereader + accessreader | accesswriter + txtfilewriter | UCanAccess `.accdb` round-trip, `YESNO`/`TIMESTAMP`, `fetchSize`, `splitPk` |
| 320_dbf_roundtrip | txtfilereader + dbfreader | dbfwriter + txtfilewriter | DBF auto-schema inference, explicit reordered columns + constant column, `logical`/`date` |
| 330_excel_roundtrip | txtfilereader + excelreader | excelwriter + txtfilewriter | `.xlsx` streaming write/read, `header`, `skipRows`, `trim`, XML-special characters |
| 340_jsonfilereader | jsonfilereader | txtfilewriter | JSON Lines, nested JsonPath, arrays as JSON text, gzip, `singleLine: false`, 0-byte empty file |
| 350_httpreader | httpreader | txtfilewriter | GET pagination (`pageParams`), custom headers, POST `authConfig` token flow, `column: ["*"]` |
| 360_rdbms_roundtrip | rdbmsreader | rdbmswriter + txtfilewriter | generic JDBC driver auto-guess (`jdbc:sqlite:`), explicit `connection.driver`, `splitPk`, `querySql` |
| 370_stream_writer_reader | txtfilereader + streamreader | streamwriter + txtfilewriter | `streamwriter` file output + `nullFormat`, `streamreader` multi-slice `incr` (long & date) |
| 380_iceberg_roundtrip | txtfilereader + icebergreader | icebergwriter + txtfilewriter | empty table, Parquet write/read, reordered column projection, schema evolution + `snapshotId` time-travel, microsecond `TimestampColumn`, append-only incremental reads, V2 position delete, schema-only evolution |
| 390_paimon_roundtrip | txtfilereader + paimonreader | paimonwriter + txtfilewriter | empty table, `paimonwriter`+`paimonreader` round-trip, reordered column projection, multi-channel PK table parallel split read, microsecond `TimestampColumn`, `snapshotId` time-travel, `tagName`, delta incremental reads, `TIME` + `ARRAY`/`MAP`/`ROW` null preservation, `scanOptions` |
| 395_deltalake_roundtrip | txtfilereader + deltalakereader | deltalakewriter + txtfilewriter | empty table, Parquet write/read round-trip, reordered column projection, `mergeSchema` schema evolution, `version` & `timestamp` time-travel, `overwrite` mode, inline Deletion Vectors read, partitioned table multi-channel parallel read |

### On-demand plugin coverage (Tier 1, lightweight container)

Each Tier 1 case runs in an isolated CI matrix leg with its own modular service container (`./e2e/start-service.sh <svc>` / `--services <svc>`):

| Case | Service | Reader | Writer | Also covers |
|---|---|---|---|---|
| 400_clickhouse_roundtrip | clickhouse | txtfilereader + clickhousereader | clickhousewriter + txtfilewriter | `Int64` (>32-bit), `Decimal(10,2)`, `Date`/`DateTime`, `splitPk`, `where` |
| 410_mongodb_roundtrip | mongodb | txtfilereader + mongodbreader | mongodbwriter + txtfilewriter | `preSql` drop, `insert`, `update(id)`, arrays, nested JSON, date, constant column |
| 420_elasticsearch_roundtrip | elasticsearch | txtfilereader + elasticsearchreader | elasticsearchwriter + txtfilewriter | `_id` + typed mappings, array/object, `batchSize` scroll pagination, filtered search |
| 421_opensearch_roundtrip | opensearch | txtfilereader + elasticsearchreader | elasticsearchwriter + txtfilewriter | OpenSearch 2.x typeless mappings, exclusive alias, scroll pagination, OpenSearch PIT (`/_search/point_in_time`) + `search_after` |
| 422_elasticsearch8_roundtrip | elasticsearch8 | txtfilereader + elasticsearchreader | elasticsearchwriter + txtfilewriter | Elasticsearch 8.x typeless mappings, `_source_includes`, exclusive alias, scroll pagination, ES PIT (`/_pit`) + `_shard_doc` tiebreaker + `search_after` |
| 430_sftp_roundtrip | sftp | txtfilereader + ftpreader | ftpwriter + txtfilewriter | SFTP plain CSV (`header`/`skipHeader`) and `gzip` compressed round-trip (`column: ["*"]`) |
| 440_s3_roundtrip | s3 | txtfilereader + s3reader | s3writer + txtfilewriter | path-style S3 API (RustFS), multi-channel write (`part_<uuid>.csv`), wildcard read (`part_*.csv`) |
| 450_bigquery_roundtrip | bigquery | txtfilereader + bigqueryreader | bigquerywriter + txtfilewriter | `goccy/bigquery-emulator`, multi-channel batched NDJSON Load Job (`writeMode: truncate`), REST Query pagination (`pageSize`), `querySql` filtering |

The fixture behind all of them is six rows carrying the values that readers and writers
actually get wrong: CJK, an embedded delimiter and double quote, a backslash, leading
and trailing spaces, an empty string, a single quote, a 64-character maximum-width
value, and negative and zero decimals.

## Excluded plugins policy

The following plugins are intentionally excluded from automated CI E2E coverage for now
(tested manually off-machine or deferred until an issue/demand warrants dedicated CI fixtures):

- **Heavy / commercial / manually verified**: `oracle`, `sqlserver`, `doris`, `hive`, `hana`, `sybase`
- **Cluster / low-frequency**: `starrocks`, `greenplum`, `hbase20x`, `hbase20xsql`, `influxdb2`, `paimonwriter`, `tdengine`, `kafka`, `redis`, `kudu`, `cassandra`, `iotdb`, `databend`

## Not covered yet

- **Oracle.** Needs the `gvenzl/oracle-xe` image (~2 GB, 2-3 minute first boot); it is
  amd64-only, so on Apple Silicon it would run under emulation. The harness is built
  for it as an addition: a `DBS` value, a `start-db.sh` branch, a `fixtures/oracle/`
  pair, and a matrix leg in the workflow.
- **Date and time through the hdfs writers.** Every case that targets `hdfswriter`
  still uses only the original six columns, so the ORC and Parquet timestamp paths
  (`OrcWriter`'s `SimpleDateFormat`, Parquet's INT96 handling) and their `hdfsreader`
  counterparts are untested. This is the largest remaining gap: those paths pick their
  own zones, and `MyParquetReader` treats INT96 as UTC while `MyOrcReader` uses the JVM
  default.
- **The other mirror direction.** 170 covers MySQL -> PostgreSQL for date/time values;
  PostgreSQL -> MySQL (a `timestamptz` read as a string and parsed into a MySQL
  `TIMESTAMP`) is not covered.
- **Decimal columns through hdfswriter.** The hdfs cases declare `price` as `double`,
  so the goldens show `1.5` rather than `1.50`. A `decimal(10,2)` case would cover the
  scale-preserving path.
- **Large values.** The Oracle MERGE path binds at most 8191 characters / 32767 bytes
  for LOBs (`OracleWriter`), and nothing here goes near that.
