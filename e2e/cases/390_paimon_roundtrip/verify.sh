# shellcheck shell=bash

# 1. Empty table read takes the empty-split path and produces a 0-line output file
assert_contains "$E2E_CASE_WORK/logs/job.01.console.log" "empty split for table \[e2e\.src\]" "paimonreader took empty-split path"
assert_file_count "$E2E_CASE_OUT" 'empty*.csv' 1 "empty table output file"
empty_lines="$(cat "$E2E_CASE_OUT"/empty*.csv | wc -l | tr -d ' ')"
[ "$empty_lines" = "0" ] || die "expected 0 rows from empty Paimon table, got $empty_lines"

# 2. Verify paimonwriter wrote 6 rows and paimonreader read them back
assert_contains "$E2E_CASE_WORK/logs/job.02.console.log" "write size :6" "paimonwriter wrote 6 rows"
assert_contains "$E2E_CASE_WORK/logs/job.03.console.log" "read 6 row(s) from \[e2e\.src\]" "paimonreader read 6 rows"

# 3. Full round-trip (job.03)
actual="$E2E_CASE_WORK/actual/paimon_out.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/out*.csv | LC_ALL=C sort -t, -k1,1n >"$actual"
assert_file_matches "$actual" "$CASE_DIR/expect.txt"

# 4. Reordered column projection: ["price", "name", "id"] (job.04)
projected="$E2E_CASE_WORK/actual/paimon_projected.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/projected*.csv | LC_ALL=C sort >"$projected"
assert_file_matches "$projected" "$CASE_DIR/expect.projected.txt"

# 5. Historical snapshot read + microsecond timestamps (job.05)
s1_actual="$E2E_CASE_WORK/actual/paimon_s1.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/s1*.csv | LC_ALL=C sort -t, -k1,1n >"$s1_actual"
assert_file_matches "$s1_actual" "$CASE_DIR/expect.s1.txt"

# 6. Tag read with column projection (job.06)
tag_actual="$E2E_CASE_WORK/actual/paimon_tag.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/tag*.csv | LC_ALL=C sort -t, -k1,1n >"$tag_actual"
assert_file_matches "$tag_actual" "$CASE_DIR/expect.tag.txt"

# 7. Delta incremental read between snapshot 1 and snapshot 2 (job.07)
incr_actual="$E2E_CASE_WORK/actual/paimon_incr.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/incr*.csv | LC_ALL=C sort -t, -k1,1n >"$incr_actual"
assert_file_matches "$incr_actual" "$CASE_DIR/expect.incr.txt"

# 8. Latest primary-key merged state with multi-channel parallel split read (job.08)
assert_contains "$E2E_CASE_WORK/logs/job.08.console.log" "across 2 task(s)" "paimonreader distributed splits across 2 tasks"
assert_file_count "$E2E_CASE_OUT" 'latest*.csv' 2 "job.08 parallel output files"
latest_actual="$E2E_CASE_WORK/actual/paimon_latest.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/latest*.csv | LC_ALL=C sort -t, -k1,1n >"$latest_actual"
assert_file_matches "$latest_actual" "$CASE_DIR/expect.latest.txt"

# 9. TIME and nested types (ARRAY/MAP/ROW with null entries preserved) (job.09)
complex_actual="$E2E_CASE_WORK/actual/paimon_complex.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/complex* | LC_ALL=C sort -t'|' -k1,1n >"$complex_actual"
assert_file_matches "$complex_actual" "$CASE_DIR/expect.complex.txt"

# 10. Dynamic scanOptions pass-through (scan.snapshot-id) (job.10)
scanopts_actual="$E2E_CASE_WORK/actual/paimon_scanopts.sorted.txt"
LC_ALL=C cat "$E2E_CASE_OUT"/scanopts*.csv | LC_ALL=C sort -t, -k1,1n >"$scanopts_actual"
assert_file_matches "$scanopts_actual" "$CASE_DIR/expect.s1.txt"
