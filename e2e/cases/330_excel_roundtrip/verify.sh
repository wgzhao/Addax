# shellcheck shell=bash

assert_file_exists "$E2E_CASE_OUT/roundtrip.xlsx" "Excel workbook created"
assert_file_matches "$E2E_CASE_OUT/raw_out.csv" "$CASE_DIR/expect.raw.txt"
assert_file_matches "$E2E_CASE_OUT/trimmed_out.csv" "$CASE_DIR/expect.trimmed.txt"
