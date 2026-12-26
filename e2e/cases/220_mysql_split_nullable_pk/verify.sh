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

dst_notnull="$E2E_CASE_WORK/actual/split_null_dst_notnull.txt"
db_query_normalized mysql "$(project_all e2e_split_null_dst_notnull)" >"$dst_notnull"
assert_files_equal "$src_all" "$dst_notnull" \
    "the NOT NULL split key run must still copy every source row exactly once"
