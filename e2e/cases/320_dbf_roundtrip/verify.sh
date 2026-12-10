# shellcheck shell=bash

assert_file_exists "$E2E_CASE_OUT/roundtrip.dbf" "DBF file created"
assert_file_matches "$E2E_CASE_OUT/auto_out.csv" "$CASE_DIR/expect.auto.txt"
assert_file_matches "$E2E_CASE_OUT/explicit_out.csv" "$CASE_DIR/expect.explicit.txt"
