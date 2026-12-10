# shellcheck shell=bash

assert_contains "$E2E_CASE_WORK/logs/job.02.console.log" "read finished: 10 records" \
    "every document is read once"
assert_contains "$E2E_CASE_WORK/logs/job.02.console.log" "using scroll page size batchSize=3" \
    "scroll without size pages with batchSize"

actual_all="$E2E_CASE_WORK/actual/all_out.sorted.txt"
LC_ALL=C sort -t, -k1,1n "$E2E_CASE_OUT/all_out.csv" >"$actual_all"
assert_file_matches "$actual_all" "$CASE_DIR/expect.all.txt"

actual_filtered="$E2E_CASE_WORK/actual/filtered_out.sorted.txt"
LC_ALL=C sort -t, -k1,1n "$E2E_CASE_OUT/filtered_out.csv" >"$actual_filtered"
assert_file_matches "$actual_filtered" "$CASE_DIR/expect.filtered.txt"
