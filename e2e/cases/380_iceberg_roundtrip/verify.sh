# shellcheck shell=bash

actual="$E2E_CASE_WORK/actual/iceberg_out.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/out*.csv | LC_ALL=C sort -t, -k1,1n >"$actual"
assert_file_matches "$actual" "$CASE_DIR/expect.txt"

projected="$E2E_CASE_WORK/actual/iceberg_projected.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/projected*.csv | LC_ALL=C sort -t, -k1,1n >"$projected"
assert_file_matches "$projected" "$CASE_DIR/expect.projected.txt"
