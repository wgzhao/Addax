# Regression for #1830:
# 1. DATE and TIME rendered via DateColumn.asString() (no writer dateFormat) must stay
#    unchanged when JVM TZ (Asia/Tokyo) differs from common.column.timeZone (PRC),
#    and pre-1582 dates must not shift across calendars.
assert_file_count "$E2E_CASE_OUT" 'e2e_date_time*' 1 "date/time text output"
assert_dir_matches "$E2E_CASE_OUT" 'e2e_date_time*' "$CASE_DIR/expect.txt"

# 2. Writer-level dateFormat path must preserve proleptic pre-1582 dates (including 1582-10-10).
assert_file_count "$E2E_CASE_OUT" 'e2e_date_fmt*' 1 "dateFormat text output"
assert_dir_matches "$E2E_CASE_OUT" 'e2e_date_fmt*' "$CASE_DIR/expect.dateformat.txt"

# 3. MySQL -> PostgreSQL under Asia/Tokyo must preserve pre-1582 DATE (including 1582-10-10)
#    and TIME(6) microsecond digits through JDBC 4.2 LocalDate/LocalTime read and bind.
actual_rdbms="$E2E_CASE_WORK/actual/rdbms.txt"
db_query_normalized postgres "
SELECT concat_ws('|',
                 id,
                 coalesce(to_char(d, 'YYYY-MM-DD'), '<null>'),
                 coalesce(to_char(t, 'HH24:MI:SS.US'), '<null>'))
FROM e2e_dt_dst
ORDER BY id;
" >"$actual_rdbms"
assert_file_matches "$actual_rdbms" "$CASE_DIR/expect.rdbms.txt"
