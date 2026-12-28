# shellcheck shell=bash

assert_file_count "$E2E_CASE_OUT" 'jsonl_*.csv' 2 "two jsonl files over two channels must produce two part files"
actual="$E2E_CASE_WORK/actual/jsonl.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/jsonl_*.csv | LC_ALL=C sort -t, -k1,1n >"$actual"
assert_file_matches "$actual" "$CASE_DIR/expect.jsonl.txt"

assert_file_matches "$E2E_CASE_OUT/gzip_out.csv" "$CASE_DIR/expect.gzip.txt"
assert_file_matches "$E2E_CASE_OUT/array_out.csv" "$CASE_DIR/expect.array.txt"
if [ -s "$E2E_CASE_OUT/empty_out.csv" ]; then
    die "expected empty_out.csv to be absent or empty, got non-empty file"
fi
