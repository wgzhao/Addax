# shellcheck shell=bash

assert_file_matches "$E2E_CASE_OUT/rdbms_out.csv" "$CASE_DIR/expect.txt"
