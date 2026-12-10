# shellcheck shell=bash

assert_file_matches "$E2E_CASE_OUT/paged_out.csv" "$CASE_DIR/expect.paged.txt"
assert_file_matches "$E2E_CASE_OUT/auth_out.csv" "$CASE_DIR/expect.auth.txt"
