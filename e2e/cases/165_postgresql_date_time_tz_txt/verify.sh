# Regression for #1830: DATE and TIME rendered via DateColumn.asString() (no writer
# dateFormat) must stay unchanged when JVM TZ (Asia/Tokyo) differs from
# common.column.timeZone (PRC), and pre-1582 dates must not shift across calendars.
assert_file_count "$E2E_CASE_OUT" 'e2e_date_time*' 1 "date/time text output"
assert_dir_matches "$E2E_CASE_OUT" 'e2e_date_time*' "$CASE_DIR/expect.txt"
