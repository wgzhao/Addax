# shellcheck shell=bash

assert_file_count "$E2E_CASE_OUT" 'out_*.csv' 2 "two s3reader splits must produce two part files"
actual="$E2E_CASE_WORK/actual/s3_out.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/out_*.csv | LC_ALL=C sort -t, -k1,1n >"$actual"
assert_file_matches "$actual" "$CASE_DIR/expect.txt"
