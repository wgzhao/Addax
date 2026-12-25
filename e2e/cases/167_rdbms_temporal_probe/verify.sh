# shellcheck shell=bash

fallback_warn="The JDBC driver cannot return java.time.LocalTime for column"

assert_not_contains() { # file, pattern, what
    if LC_ALL=C grep -q -- "$2" "$1"; then
        printf 'ASSERT FAILED: %s: %s unexpectedly contains [%s]\n' "$3" "$1" "$2" >&2
        exit 1
    fi
}

# 1. Dirty TIME '25:00:00' on row 1 (while probe is UNKNOWN) must not disable LocalTime
#    for subsequent rows or emit a misleading driver fallback warning.
actual_first="$E2E_CASE_WORK/actual/first.txt"
db_query_normalized postgres "
SELECT concat_ws('|', id, coalesce(to_char(t, 'HH24:MI:SS.US'), '<null>'))
FROM e2e_probe_time_first_dst
ORDER BY id;
" >"$actual_first"
assert_file_matches "$actual_first" "$CASE_DIR/expect.first.txt"
assert_not_contains "$E2E_CASE_WORK/logs/job.01.console.log" "$fallback_warn" \
    "job.01 must not disable LocalTime on dirty first row"

# 2. Dirty TIME '25:00:00' on row 3 (after row 1 NULL and row 2 valid) must not disable
#    LocalTime for row 4 or emit a misleading driver fallback warning.
actual_mid="$E2E_CASE_WORK/actual/mid.txt"
db_query_normalized postgres "
SELECT concat_ws('|', id, coalesce(to_char(t, 'HH24:MI:SS.US'), '<null>'))
FROM e2e_probe_time_mid_dst
ORDER BY id;
" >"$actual_mid"
assert_file_matches "$actual_mid" "$CASE_DIR/expect.mid.txt"
assert_not_contains "$E2E_CASE_WORK/logs/job.02.console.log" "$fallback_warn" \
    "job.02 must not disable LocalTime on dirty middle row"

# 3. PostgreSQL TIMETZ reports Types.TIME and rejects getObject(LocalTime.class) after a
#    NULL row 1, falling back to rs.getTime(i) for column 3 only while sibling TIME(6)
#    columns before and after it retain full microsecond precision.
actual_timetz="$E2E_CASE_WORK/actual/timetz.txt"
db_query_normalized postgres "
SELECT concat_ws('|',
                 id,
                 coalesce(to_char(t_before, 'HH24:MI:SS.US'), '<null>'),
                 coalesce(t_tz, '<null>'),
                 coalesce(to_char(t_after, 'HH24:MI:SS.US'), '<null>'))
FROM e2e_probe_pg_timetz_dst
ORDER BY id;
" >"$actual_timetz"
assert_file_matches "$actual_timetz" "$CASE_DIR/expect.timetz.txt"
assert_contains "$E2E_CASE_WORK/logs/job.03.console.log" \
    "The JDBC driver cannot return java.time.LocalTime for column t_tz (timetz)" \
    "job.03 should log the column-specific legacy fallback warning for timetz"

# 4. Dirty MySQL DATE '2020-02-00' on row 1 (not intercepted by zeroDateTimeBehavior) must
#    not disable LocalDate for subsequent rows; otherwise rs.getDate(i) shifts '1582-10-10'
#    across the Gregorian cutover to '1582-10-20'.
actual_date="$E2E_CASE_WORK/actual/date.txt"
db_query_normalized postgres "
SELECT concat_ws('|', id, coalesce(to_char(d, 'YYYY-MM-DD'), '<null>'))
FROM e2e_probe_date_dst
ORDER BY id;
" >"$actual_date"
assert_file_matches "$actual_date" "$CASE_DIR/expect.date.txt"
