# shellcheck shell=bash

# 1. Empty table read produces 0 rows (job.01)
empty_lines="$(cat "$E2E_CASE_OUT"/empty*.csv 2>/dev/null | wc -l | tr -d ' ')"
[ "$empty_lines" = "0" ] || die "expected 0 rows from empty Delta table, got $empty_lines"

# 2. Full round-trip: deltalakewriter wrote 6 rows & Parquet files, deltalakereader read 6 rows (job.02 & job.03)
assert_contains "$E2E_CASE_WORK/logs/job.02.console.log" "write size :6" "deltalakewriter wrote 6 rows"
assert_contains "$E2E_CASE_WORK/logs/job.03.console.log" "read 6 row(s) from" "deltalakereader read 6 rows"
parquet_count="$(find "$E2E_CASE_OUT/tables/main_tbl" -name '*.parquet' | wc -l | tr -d ' ')"
[ "$parquet_count" -ge 1 ] || die "expected at least 1 Parquet data file in tables/main_tbl"

actual="$E2E_CASE_WORK/actual/delta_out.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/out*.csv | LC_ALL=C sort -t, -k1,1n >"$actual"
assert_file_matches "$actual" "$CASE_DIR/expect.txt"

# 3. Reordered column projection: ["price", "name", "id"] (job.04)
projected="$E2E_CASE_WORK/actual/delta_projected.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/projected*.csv | LC_ALL=C sort >"$projected"
assert_file_matches "$projected" "$CASE_DIR/expect.projected.txt"

# 4. Schema evolution (mergeSchema=true) + append read (job.05 & job.06)
evolved="$E2E_CASE_WORK/actual/delta_evolved.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/evolved*.csv | LC_ALL=C sort -t, -k1,1n >"$evolved"
assert_file_matches "$evolved" "$CASE_DIR/expect.evolved.txt"

# 5. Time Travel by version=0 returns original 6 rows & original schema (job.07)
tt_v0="$E2E_CASE_WORK/actual/delta_tt_v0.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/tt_v0*.csv | LC_ALL=C sort -t, -k1,1n >"$tt_v0"
assert_file_matches "$tt_v0" "$CASE_DIR/expect.txt"

# 6. Overwrite mode replaces prior data (job.08 & job.09)
overwritten="$E2E_CASE_WORK/actual/delta_overwritten.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/overwritten*.csv | LC_ALL=C sort -t, -k1,1n >"$overwritten"
assert_file_matches "$overwritten" "$CASE_DIR/expect.overwritten.txt"

# 7. Time Travel by timestamp returns v0 snapshot rows (job.10)
tt_ts="$E2E_CASE_WORK/actual/delta_tt_ts.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/tt_ts*.csv | LC_ALL=C sort -t, -k1,1n >"$tt_ts"
assert_file_matches "$tt_ts" "$CASE_DIR/expect.tt_ts.txt"

# 8. Deletion Vectors table filters out deleted rows 0 and 2 (job.11)
dv_actual="$E2E_CASE_WORK/actual/delta_dv.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/dv*.csv | LC_ALL=C sort -t, -k1,1n >"$dv_actual"
assert_file_matches "$dv_actual" "$CASE_DIR/expect.dv.txt"

# 9. Partitioned table multi-channel write (2 tasks, single atomic commit) & parallel read (job.12 & job.13)
assert_contains "$E2E_CASE_WORK/logs/job.12.console.log" "The Reader.Job \[txtfilereader\] is divided into \[2\] task" "job.12 reader split into 2 tasks"
assert_contains "$E2E_CASE_WORK/logs/job.12.console.log" "The Writer.Job \[deltalakewriter\] is divided into \[2\] task" "job.12 writer split into 2 tasks"
assert_contains "$E2E_CASE_WORK/logs/job.12.console.log" "started \[2\] channels" "job.12 started 2 parallel channels"
[ -f "$E2E_CASE_OUT/tables/part_tbl/_delta_log/00000000000000000000.json" ] || die "expected version 0 commit for part_tbl"
[ ! -f "$E2E_CASE_OUT/tables/part_tbl/_delta_log/00000000000000000001.json" ] || die "expected single atomic commit from multi-channel writer"
[ -d "$E2E_CASE_OUT/tables/part_tbl/active=true" ] || die "expected partition directory active=true"
[ -d "$E2E_CASE_OUT/tables/part_tbl/active=false" ] || die "expected partition directory active=false"
part_actual="$E2E_CASE_WORK/actual/delta_part.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/part_out*.csv | LC_ALL=C sort -t, -k1,1n >"$part_actual"
assert_file_matches "$part_actual" "$CASE_DIR/expect.txt"

# 10. timestamp_ntz & timestamp roundtrip from DateColumn under non-UTC timezone (TZ=Asia/Shanghai)
cat >"$E2E_CASE_WORK/ntz_write.json" <<JSON
{
  "job": {
    "setting": { "speed": { "channel": 1 }, "errorLimit": { "record": 0 } },
    "content": [{
      "reader": {
        "name": "txtfilereader",
        "parameter": {
          "path": ["${E2E_CASE_OUT}/ntz_in.csv"],
          "encoding": "UTF-8",
          "fieldDelimiter": ",",
          "nullFormat": "<null>",
          "column": [
            { "index": 0, "type": "long" },
            { "index": 1, "type": "date", "format": "yyyy-MM-dd HH:mm:ss" },
            { "index": 2, "type": "date", "format": "yyyy-MM-dd HH:mm:ss" }
          ]
        }
      },
      "writer": {
        "name": "deltalakewriter",
        "parameter": {
          "path": "file://${E2E_CASE_OUT}/tables/ntz_tbl",
          "writeMode": "append",
          "column": [
            { "name": "id", "type": "long" },
            { "name": "ts", "type": "timestamp" },
            { "name": "ts_ntz", "type": "timestamp_ntz" }
          ]
        }
      }
    }]
  }
}
JSON

cat >"$E2E_CASE_WORK/ntz_read.json" <<JSON
{
  "job": {
    "setting": { "speed": { "channel": 1 }, "errorLimit": { "record": 0 } },
    "content": [{
      "reader": {
        "name": "deltalakereader",
        "parameter": {
          "path": "file://${E2E_CASE_OUT}/tables/ntz_tbl"
        }
      },
      "writer": {
        "name": "txtfilewriter",
        "parameter": {
          "path": "${E2E_CASE_OUT}",
          "fileName": "ntz_out",
          "fileFormat": "csv",
          "writeMode": "truncate",
          "fieldDelimiter": ",",
          "nullFormat": "<null>",
          "dateFormat": "yyyy-MM-dd HH:mm:ss",
          "suffix": ".csv"
        }
      }
    }]
  }
}
JSON

TZ=Asia/Shanghai "$ADDAX_HOME/bin/addax.sh" -l "$E2E_CASE_WORK/logs" "$E2E_CASE_WORK/ntz_write.json" \
    >"$E2E_CASE_WORK/logs/ntz_write.console.log" 2>&1 || die "timestamp_ntz write under TZ=Asia/Shanghai failed"
TZ=Asia/Shanghai "$ADDAX_HOME/bin/addax.sh" -l "$E2E_CASE_WORK/logs" "$E2E_CASE_WORK/ntz_read.json" \
    >"$E2E_CASE_WORK/logs/ntz_read.console.log" 2>&1 || die "timestamp_ntz read under TZ=Asia/Shanghai failed"

cat >"$E2E_CASE_WORK/expect.ntz.txt" <<'TXT'
1,1970-01-01 00:00:01,1970-01-01 00:00:01
2,2024-02-29 12:30:45,2024-02-29 12:30:45
3,<null>,<null>
TXT
ntz_actual="$E2E_CASE_WORK/actual/delta_ntz.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/ntz_out*.csv | LC_ALL=C sort -t, -k1,1n >"$ntz_actual"
assert_file_matches "$ntz_actual" "$E2E_CASE_WORK/expect.ntz.txt"
