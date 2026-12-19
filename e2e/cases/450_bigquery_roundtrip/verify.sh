# shellcheck shell=bash

assert_file_count "$E2E_CASE_OUT" 'out_full_*.csv' 1 "full table read must produce one output file"
actual_full="$E2E_CASE_WORK/actual/bq_full.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/out_full_*.csv | LC_ALL=C sort -t, -k1,1n >"$actual_full"
assert_file_matches "$actual_full" "$CASE_DIR/expect.txt"

assert_file_count "$E2E_CASE_OUT" 'out_filtered_*.csv' 1 "querySql read must produce one output file"
actual_filtered="$E2E_CASE_WORK/actual/bq_filtered.txt"
cat "$E2E_CASE_OUT"/out_filtered_*.csv >"$actual_filtered"
assert_file_matches "$actual_filtered" "$CASE_DIR/expect.filtered.txt"
