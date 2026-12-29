# shellcheck shell=bash

assert_file_matches "$E2E_CASE_OUT/stream.out" "$CASE_DIR/expect.writer.txt"

assert_file_count "$E2E_CASE_OUT" 'stream_gen_*.csv' 2 "two streamreader slices must produce two part files"
actual="$E2E_CASE_WORK/actual/stream_gen.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/stream_gen_*.csv | LC_ALL=C sort -t, -k1,1n >"$actual"
assert_file_matches "$actual" "$CASE_DIR/expect.reader.txt"

assert_file_count "$E2E_CASE_OUT" 'stream_single*.csv' 1 "splitCount=1 must produce a single output file"
assert_file_matches "$E2E_CASE_OUT/stream_single.csv" "$CASE_DIR/expect.reader.txt"
