# shellcheck shell=bash

# Job 1 spreads four files over two channels. The writer names its part files with a
# timestamp, so their order is not stable; compare the sorted union to assert content
# without asserting which channel wrote which file. The count is the other half: a
# reader that ignores the channel advice would hand the writer four splits, not two.
assert_file_count "$E2E_CASE_OUT" 'named_*.csv' 2 "four files over two channels must produce two part files"
actual="$E2E_CASE_WORK/actual/named.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/named_*.csv | LC_ALL=C sort >"$actual"
assert_file_matches "$actual" "$CASE_DIR/expect.txt"

assert_file_matches "$E2E_CASE_OUT/bracket.csv" "$CASE_DIR/expect.bracket.txt"
assert_file_matches "$E2E_CASE_OUT/gzip.csv" "$CASE_DIR/expect.gzip.txt"
assert_file_matches "$E2E_CASE_OUT/dot.csv" "$CASE_DIR/expect.dot.txt"
