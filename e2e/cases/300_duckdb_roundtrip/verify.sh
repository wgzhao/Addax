# shellcheck shell=bash

assert_contains "$E2E_CASE_WORK/logs/job.01.console.log" "with the DuckDB appender" "appender used for insert"

actual="$E2E_CASE_WORK/actual/duckdb_out.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/out*.csv | LC_ALL=C sort -t, -k1,1n >"$actual"
assert_file_matches "$actual" "$CASE_DIR/expect.txt"
