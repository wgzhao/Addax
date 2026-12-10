# shellcheck shell=bash

assert_file_exists "$E2E_CASE_OUT/e2e.accdb" "Access database file created"

actual="$E2E_CASE_WORK/actual/access_out.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/out*.csv | LC_ALL=C sort -t, -k1,1n >"$actual"
assert_file_matches "$actual" "$CASE_DIR/expect.txt"
