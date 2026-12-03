# shellcheck shell=bash
#
# The destination must hold exactly the source rows selected by the reader: no NULL
# split key dropped, no row duplicated across a range boundary, no min/max row lost.
# Every column is projected through CONCAT_WS with explicit NULL wrapping because
# CONCAT_WS silently drops NULL arguments, which would shift the remaining columns.

project_all() { # table
    printf "SELECT CONCAT_WS('|', CAST(id AS CHAR), IFNULL(CAST(sk AS CHAR), '<null>'), IFNULL(CONCAT('[', note, ']'), '<null>')) FROM %s ORDER BY id" "$1"
}

src_all="$E2E_CASE_WORK/actual/split_null_src_all.txt"
dst_all="$E2E_CASE_WORK/actual/split_null_dst_all.txt"
db_query_normalized mysql "$(project_all e2e_split_null_src)" >"$src_all"
db_query_normalized mysql "$(project_all e2e_split_null_dst_all)" >"$dst_all"
assert_files_equal "$src_all" "$dst_all" \
    "every source row (including NULL split keys) must reach the target exactly once"

assert_eq "$(db_query mysql 'SELECT COUNT(*) FROM e2e_split_null_dst_all')" "17" \
    "all seeded rows must be copied"
assert_eq "$(db_query mysql 'SELECT COUNT(*) FROM e2e_split_null_dst_all WHERE sk IS NULL')" "4" \
    "all NULL split keys must be copied by the IS NULL slice"

# The second job repeats the exercise with a WHERE clause containing an OR. The NULL
# slice is built as "WHERE (<user where>) AND sk IS NULL"; without the parentheses the
# filter would not be confined to the slice and rows outside it could leak in.
where="id > 5 OR id = 3"
src_filtered="$E2E_CASE_WORK/actual/split_null_src_filtered.txt"
dst_filtered="$E2E_CASE_WORK/actual/split_null_dst_filtered.txt"
db_query_normalized mysql "SELECT CONCAT_WS('|', CAST(id AS CHAR), IFNULL(CAST(sk AS CHAR), '<null>'), IFNULL(CONCAT('[', note, ']'), '<null>')) FROM e2e_split_null_src WHERE ($where) ORDER BY id" >"$src_filtered"
db_query_normalized mysql "$(project_all e2e_split_null_dst_filtered)" >"$dst_filtered"
assert_files_equal "$src_filtered" "$dst_filtered" \
    "the filtered run must copy exactly the rows selected by the WHERE clause"

assert_eq "$(db_query mysql 'SELECT COUNT(*) FROM e2e_split_null_dst_filtered')" "13" \
    "the WHERE clause must select 13 rows"
assert_eq "$(db_query mysql 'SELECT COUNT(*) FROM e2e_split_null_dst_filtered WHERE sk IS NULL')" "3" \
    "only NULL split keys inside the filter may reach the target"
# id = 1 has a NULL split key but fails the WHERE clause; if the NULL slice ignored
# the filter it would appear here.
assert_eq "$(db_query mysql 'SELECT COUNT(*) FROM e2e_split_null_dst_filtered WHERE id = 1')" "0" \
    "a NULL split key outside the WHERE clause must not be read"

# The performance fix: MIN/MAX must stay a plain two-column query (an index lookup).
# Folding the NULL count into it (SUM(CASE ...)) degrades it into a full scan on large
# tables; the NULL probe must remain a separate query reached only for nullable keys.
all_log="$E2E_CASE_WORK/logs/job.01.console.log"
[ -f "$all_log" ] || die "missing job console log: $all_log"
assert_contains "$all_log" "MIN(sk), MAX(sk) FROM e2e_split_null_src" \
    "the split phase must query MIN/MAX without extra aggregates"
assert_eq "$(grep -c 'SUM(CASE WHEN' "$all_log" || true)" "0" \
    "the min/max query must not carry the NULL-count aggregate"
assert_contains "$all_log" "has null value" \
    "the nullable split key must be detected as containing NULLs"
assert_contains "$all_log" "WHERE sk IS NULL" \
    "a dedicated IS NULL slice must be generated for the nullable split key"
assert_eq "$(grep -c 'Begin reading records by executing SQL query' "$all_log" || true)" "16" \
    "15 range tasks plus the NULL slice must read the source"

# A NOT NULL split key (the usual auto-increment primary key) must be recognised from
# JDBC metadata: no NULL probe, no IS NULL slice, and therefore exactly the range
# tasks. This guards the fast path that keeps MIN/MAX an index lookup.
notnull_log="$E2E_CASE_WORK/logs/job.03.console.log"
[ -f "$notnull_log" ] || die "missing job console log: $notnull_log"
assert_contains "$notnull_log" "The split key .id. is NOT NULL, skip null value check" \
    "a NOT NULL split key must skip the NULL probe"
assert_eq "$(grep -c 'Check null split key' "$notnull_log" || true)" "0" \
    "a NOT NULL split key must not run the NULL probe"
assert_eq "$(grep -c 'Begin reading records by executing SQL query' "$notnull_log" || true)" "15" \
    "only the 15 range tasks read the source; there is no NULL slice"

dst_notnull="$E2E_CASE_WORK/actual/split_null_dst_notnull.txt"
db_query_normalized mysql "$(project_all e2e_split_null_dst_notnull)" >"$dst_notnull"
assert_files_equal "$src_all" "$dst_notnull" \
    "the NOT NULL split key run must still copy every source row exactly once"
