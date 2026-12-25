# Regression for #1830 under a negative-offset DST timezone (America/New_York):
# 1. PostgreSQL -> txtfilewriter (no dateFormat) preserves DATE/TIME on DST days,
#    pre-1582 dates (including 1582-10-10), and cross-midnight TIME offsets from PRC.
assert_file_count "$E2E_CASE_OUT" 'e2e_west_date_time*' 1 "west-tz date/time text output"
assert_dir_matches "$E2E_CASE_OUT" 'e2e_west_date_time*' "$CASE_DIR/expect.txt"

# 2. txtfilereader (explicit format, lenient single-digit month/day, and no format)
#    -> PostgreSQL DATE / TIMESTAMP(6) preserves DST-gap wall times, 1582-10-10, and pre-1582 dates.
actual_rdbms="$E2E_CASE_WORK/actual/rdbms.txt"
db_query_normalized postgres "
SELECT concat_ws('|',
                 id,
                 coalesce(to_char(d, 'YYYY-MM-DD'), '<null>'),
                 coalesce(to_char(ts_fmt, 'YYYY-MM-DD HH24:MI:SS'), '<null>'),
                 coalesce(to_char(ts_auto, 'YYYY-MM-DD HH24:MI:SS'), '<null>'))
FROM e2e_dt_west_dst
ORDER BY id;
" >"$actual_rdbms"
assert_file_matches "$actual_rdbms" "$CASE_DIR/expect.rdbms.txt"
