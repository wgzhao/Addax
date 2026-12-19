# shellcheck shell=bash

# 1. Empty table read produces 0 rows (job.01)
empty_lines="$(cat "$E2E_CASE_OUT"/empty*.csv 2>/dev/null | wc -l | tr -d ' ')"
[ "$empty_lines" = "0" ] || fail "expected 0 rows from empty Delta table, got $empty_lines"

# 2. Full round-trip: deltalakewriter wrote 6 rows & Parquet files, deltalakereader read 6 rows (job.02 & job.03)
assert_contains "$E2E_CASE_WORK/logs/job.02.console.log" "write size :6" "deltalakewriter wrote 6 rows"
assert_contains "$E2E_CASE_WORK/logs/job.03.console.log" "read 6 row(s) from" "deltalakereader read 6 rows"
parquet_count="$(find "$E2E_CASE_OUT/tables/main_tbl" -name '*.parquet' | wc -l | tr -d ' ')"
[ "$parquet_count" -ge 1 ] || fail "expected at least 1 Parquet data file in tables/main_tbl"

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

# 9. Partitioned table multi-channel write (single atomic commit) & parallel read (job.12 & job.13)
[ -f "$E2E_CASE_OUT/tables/part_tbl/_delta_log/00000000000000000000.json" ] || fail "expected version 0 commit for part_tbl"
[ ! -f "$E2E_CASE_OUT/tables/part_tbl/_delta_log/00000000000000000001.json" ] || fail "expected single atomic commit from multi-channel writer"
[ -d "$E2E_CASE_OUT/tables/part_tbl/active=true" ] || fail "expected partition directory active=true"
[ -d "$E2E_CASE_OUT/tables/part_tbl/active=false" ] || fail "expected partition directory active=false"
part_actual="$E2E_CASE_WORK/actual/delta_part.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/part_out*.csv | LC_ALL=C sort -t, -k1,1n >"$part_actual"
assert_file_matches "$part_actual" "$CASE_DIR/expect.txt"
