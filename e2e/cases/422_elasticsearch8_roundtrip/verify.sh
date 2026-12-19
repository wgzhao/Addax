# shellcheck shell=bash

assert_contains "$E2E_CASE_WORK/logs/job.02.console.log" "read finished: 10 records" \
    "scroll reads every document once from Elasticsearch 8 alias"
assert_contains "$E2E_CASE_WORK/logs/job.02.console.log" "using scroll page size batchSize=3" \
    "scroll without size pages with batchSize"
assert_contains "$E2E_CASE_WORK/logs/job.03.console.log" "read finished: 10 records" \
    "PIT reads every document once from Elasticsearch 8"
assert_contains "$E2E_CASE_WORK/logs/job.03.console.log" "using pit page size batchSize=3" \
    "PIT without size pages with batchSize"
assert_contains "$E2E_CASE_WORK/logs/job.03.console.log" "pit pages" \
    "PIT pagination path executed"

actual_scroll="$E2E_CASE_WORK/actual/scroll_out.sorted.txt"
LC_ALL=C sort -t, -k1,1n "$E2E_CASE_OUT/scroll_out.csv" >"$actual_scroll"
assert_file_matches "$actual_scroll" "$CASE_DIR/expect.all.txt"

assert_file_matches "$E2E_CASE_OUT/pit_out.csv" "$CASE_DIR/expect.all.txt"
