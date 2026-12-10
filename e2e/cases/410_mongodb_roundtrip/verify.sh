# shellcheck shell=bash

actual="$E2E_CASE_WORK/actual/mongo_out.sorted.txt"
LC_ALL=C sort -t, -k1,1n "$E2E_CASE_OUT/out.csv" >"$actual"
assert_file_matches "$actual" "$CASE_DIR/expect.txt"
