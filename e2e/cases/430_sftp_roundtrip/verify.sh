# shellcheck shell=bash

assert_file_matches "$E2E_CASE_OUT/plain_out.csv" "$CASE_DIR/expect.plain.txt"
assert_file_matches "$E2E_CASE_OUT/gz_out.csv" "$CASE_DIR/expect.gz.txt"
