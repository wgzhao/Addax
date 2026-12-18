# shellcheck shell=bash

# 1. Empty table read produces 0 rows
empty_lines="$(cat "$E2E_CASE_OUT"/empty*.csv 2>/dev/null | wc -l | tr -d ' ')"
[ "$empty_lines" = "0" ] || fail "expected 0 rows from empty Iceberg table, got $empty_lines"

# 2. Verify icebergwriter wrote Parquet data files and 6 rows, and icebergreader read them back
assert_contains "$E2E_CASE_WORK/logs/job.02.console.log" "write size :6" "icebergwriter wrote 6 rows"
assert_contains "$E2E_CASE_WORK/logs/job.03.console.log" "read 6 row(s) from \[e2e\.src\]" "icebergreader read 6 rows"
parquet_count="$(find "$E2E_CASE_OUT/warehouse/e2e/src/data" -name '*.parquet' | wc -l | tr -d ' ')"
[ "$parquet_count" -ge 1 ] || fail "expected at least 1 Parquet data file in warehouse/e2e/src/data"

# 3. Full round-trip (job.03)
actual="$E2E_CASE_WORK/actual/iceberg_out.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/out*.csv | LC_ALL=C sort -t, -k1,1n >"$actual"
assert_file_matches "$actual" "$CASE_DIR/expect.txt"

# 4. Reordered column projection: ["price", "name", "id"] (job.04)
projected="$E2E_CASE_WORK/actual/iceberg_projected.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/projected*.csv | LC_ALL=C sort >"$projected"
assert_file_matches "$projected" "$CASE_DIR/expect.projected.txt"

# 5. Historical snapshot read after schema evolution + microsecond timestamps (job.05)
s1_actual="$E2E_CASE_WORK/actual/iceberg_s1.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/s1*.csv | LC_ALL=C sort -t, -k1,1n >"$s1_actual"
assert_file_matches "$s1_actual" "$CASE_DIR/expect.s1.txt"

# 6. Append-only incremental read (startSnapshotId exclusive, endSnapshotId inclusive) (job.06)
incr_actual="$E2E_CASE_WORK/actual/iceberg_incr.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/incr*.csv | LC_ALL=C sort -t, -k1,1n >"$incr_actual"
assert_file_matches "$incr_actual" "$CASE_DIR/expect.incr.txt"

# 7. Latest V2 snapshot with position delete and schema-only evolution (["*"]) (job.07)
v2del_actual="$E2E_CASE_WORK/actual/iceberg_v2delete.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/v2delete*.csv | LC_ALL=C sort -t, -k1,1n >"$v2del_actual"
assert_file_matches "$v2del_actual" "$CASE_DIR/expect.v2delete.txt"

# 8. Default read selecting newly added column after schema-only evolution (job.08)
schema_only_actual="$E2E_CASE_WORK/actual/iceberg_schema_only.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/schema_only*.csv | LC_ALL=C sort -t, -k1,1n >"$schema_only_actual"
assert_file_matches "$schema_only_actual" "$CASE_DIR/expect.schema_only.txt"
