# shellcheck shell=bash

actual_full="$E2E_CASE_WORK/actual/bq_full.sorted.txt"
LC_ALL=C sort -t, -k1,1n "$E2E_CASE_OUT/out_full.csv" >"$actual_full"
assert_file_matches "$actual_full" "$CASE_DIR/expect.txt"

assert_file_matches "$E2E_CASE_OUT/out_filtered.csv" "$CASE_DIR/expect.filtered.txt"
