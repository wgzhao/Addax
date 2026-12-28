# shellcheck shell=bash

actual_full="$E2E_CASE_WORK/actual/bq_full.sorted.txt"
LC_ALL=C sort -t, -k1,1n "$E2E_CASE_OUT/out_full.csv" >"$actual_full"
assert_file_matches "$actual_full" "$CASE_DIR/expect.txt"

assert_file_matches "$E2E_CASE_OUT/out_filtered.csv" "$CASE_DIR/expect.filtered.txt"

# Additional verification:
# 1. Non-UTC (TZ=Asia/Shanghai) DATE/TIME/DATETIME roundtrip + multi-channel writeMode=empty
# 2. writeMode=empty rejects non-empty table even for 0-row input
# 3. Per-row dirty record collection with errorLimit.record > 0
bq_base="http://${BIGQUERY_HOST}:${BIGQUERY_PORT}/bigquery/v2/projects/${BIGQUERY_PROJECT}"
TZ_TABLE="e2e_tz_$(date +%s)_$$"

curl -fsS --noproxy '*' -X POST \
    -H 'Content-Type: application/json' \
    -d "{
      \"tableReference\": {
        \"projectId\": \"${BIGQUERY_PROJECT}\",
        \"datasetId\": \"${BIGQUERY_DATASET}\",
        \"tableId\": \"${TZ_TABLE}\"
      },
      \"schema\": {
        \"fields\": [
          {\"name\": \"id\", \"type\": \"INT64\", \"mode\": \"NULLABLE\"},
          {\"name\": \"dt\", \"type\": \"DATE\", \"mode\": \"NULLABLE\"},
          {\"name\": \"tm\", \"type\": \"TIME\", \"mode\": \"NULLABLE\"},
          {\"name\": \"dttm\", \"type\": \"DATETIME\", \"mode\": \"NULLABLE\"}
        ]
      }
    }" \
    "${bq_base}/datasets/${BIGQUERY_DATASET}/tables" >/dev/null

cat >"$E2E_CASE_OUT/tz_part1.csv" <<'CSV'
1,2024-02-29,12:34:56,2024-02-29 12:34:56
CSV

cat >"$E2E_CASE_OUT/tz_part2.csv" <<'CSV'
2,1970-01-01,00:05:09,2025-01-02 01:02:03
CSV

cat >"$E2E_CASE_WORK/tz_write.json" <<JSON
{
  "job": {
    "setting": { "speed": { "channel": 2 }, "errorLimit": { "record": 0 } },
    "content": [{
      "reader": {
        "name": "txtfilereader",
        "parameter": {
          "path": [
            "${E2E_CASE_OUT}/tz_part1.csv",
            "${E2E_CASE_OUT}/tz_part2.csv"
          ],
          "encoding": "UTF-8",
          "fieldDelimiter": ",",
          "nullFormat": "<null>",
          "column": [
            { "index": 0, "type": "long" },
            { "index": 1, "type": "date", "format": "yyyy-MM-dd" },
            { "index": 2, "type": "date", "format": "HH:mm:ss" },
            { "index": 3, "type": "date", "format": "yyyy-MM-dd HH:mm:ss" }
          ]
        }
      },
      "writer": {
        "name": "bigquerywriter",
        "parameter": {
          "endpoint": "http://${BIGQUERY_HOST}:${BIGQUERY_PORT}",
          "projectId": "${BIGQUERY_PROJECT}",
          "dataset": "${BIGQUERY_DATASET}",
          "table": "${TZ_TABLE}",
          "writeMode": "empty",
          "batchSize": 1,
          "column": ["*"]
        }
      }
    }]
  }
}
JSON

cat >"$E2E_CASE_WORK/tz_read.json" <<JSON
{
  "job": {
    "setting": { "speed": { "channel": 1 }, "errorLimit": { "record": 0 } },
    "content": [{
      "reader": {
        "name": "bigqueryreader",
        "parameter": {
          "endpoint": "http://${BIGQUERY_HOST}:${BIGQUERY_PORT}",
          "projectId": "${BIGQUERY_PROJECT}",
          "dataset": "${BIGQUERY_DATASET}",
          "table": "${TZ_TABLE}",
          "column": ["id", "dt", "tm", "dttm"]
        }
      },
      "writer": {
        "name": "txtfilewriter",
        "parameter": {
          "path": "${E2E_CASE_OUT}",
          "fileName": "tz_out",
          "fileFormat": "csv",
          "writeMode": "truncate",
          "fieldDelimiter": ",",
          "nullFormat": "<null>",
          "encoding": "UTF-8"
        }
      }
    }]
  }
}
JSON

TZ=Asia/Shanghai "$ADDAX_HOME/bin/addax.sh" -l "$E2E_CASE_WORK/logs" "$E2E_CASE_WORK/tz_write.json" \
    >"$E2E_CASE_WORK/logs/tz_write.console.log" 2>&1 || die "BigQuery TZ=Asia/Shanghai writeMode=empty write failed"
TZ=Asia/Shanghai "$ADDAX_HOME/bin/addax.sh" -l "$E2E_CASE_WORK/logs" "$E2E_CASE_WORK/tz_read.json" \
    >"$E2E_CASE_WORK/logs/tz_read.console.log" 2>&1 || die "BigQuery TZ=Asia/Shanghai read failed"

cat >"$E2E_CASE_WORK/expect.tz.txt" <<'TXT'
1,2024-02-29,12:34:56,2024-02-29 12:34:56
2,1970-01-01,00:05:09,2025-01-02 01:02:03
TXT
tz_actual="$E2E_CASE_WORK/actual/bq_tz.sorted.txt"
LC_ALL=C sort -t, -k1,1n "$E2E_CASE_OUT/tz_out.csv" >"$tz_actual"
assert_file_matches "$tz_actual" "$E2E_CASE_WORK/expect.tz.txt"

# Pre-1582 DATE/TIME/DATETIME roundtrip under TZ=Asia/Tokyo (east of default PRC):
# verifies civil LocalDate/LocalTime/LocalDateTime avoid both timezone/LMT shifts
# and Julian/Gregorian calendar drift on 1582-10-15, 1582-10-10, 1500-02-28, 0001-01-01.
PRE1582_TABLE="e2e_pre1582_$(date +%s)_$$"
curl -fsS --noproxy '*' -X POST \
    -H 'Content-Type: application/json' \
    -d "{
      \"tableReference\": {
        \"projectId\": \"${BIGQUERY_PROJECT}\",
        \"datasetId\": \"${BIGQUERY_DATASET}\",
        \"tableId\": \"${PRE1582_TABLE}\"
      },
      \"schema\": {
        \"fields\": [
          {\"name\": \"id\", \"type\": \"INT64\", \"mode\": \"NULLABLE\"},
          {\"name\": \"dt\", \"type\": \"DATE\", \"mode\": \"NULLABLE\"},
          {\"name\": \"tm\", \"type\": \"TIME\", \"mode\": \"NULLABLE\"},
          {\"name\": \"dttm\", \"type\": \"DATETIME\", \"mode\": \"NULLABLE\"}
        ]
      }
    }" \
    "${bq_base}/datasets/${BIGQUERY_DATASET}/tables" >/dev/null

cat >"$E2E_CASE_OUT/pre1582_in.csv" <<'CSV'
1,2024-02-29,03:04:05,2024-02-29 03:04:05
2,1582-10-15,23:59:59,1582-10-15 23:59:59
3,1582-10-10,12:30:45,1582-10-10 12:30:45
4,1500-02-28,16:45:00,1500-02-28 16:45:00
5,0001-01-01,01:02:03,0001-01-01 01:02:03
CSV

cat >"$E2E_CASE_WORK/pre1582_write.json" <<JSON
{
  "job": {
    "setting": { "speed": { "channel": 1 }, "errorLimit": { "record": 0 } },
    "content": [{
      "reader": {
        "name": "txtfilereader",
        "parameter": {
          "path": ["${E2E_CASE_OUT}/pre1582_in.csv"],
          "encoding": "UTF-8",
          "fieldDelimiter": ",",
          "nullFormat": "<null>",
          "column": [
            { "index": 0, "type": "long" },
            { "index": 1, "type": "string" },
            { "index": 2, "type": "string" },
            { "index": 3, "type": "string" }
          ]
        }
      },
      "writer": {
        "name": "bigquerywriter",
        "parameter": {
          "endpoint": "http://${BIGQUERY_HOST}:${BIGQUERY_PORT}",
          "projectId": "${BIGQUERY_PROJECT}",
          "dataset": "${BIGQUERY_DATASET}",
          "table": "${PRE1582_TABLE}",
          "writeMode": "empty",
          "batchSize": 10,
          "column": ["*"]
        }
      }
    }]
  }
}
JSON

cat >"$E2E_CASE_WORK/pre1582_read.json" <<JSON
{
  "job": {
    "setting": { "speed": { "channel": 1 }, "errorLimit": { "record": 0 } },
    "content": [{
      "reader": {
        "name": "bigqueryreader",
        "parameter": {
          "endpoint": "http://${BIGQUERY_HOST}:${BIGQUERY_PORT}",
          "projectId": "${BIGQUERY_PROJECT}",
          "dataset": "${BIGQUERY_DATASET}",
          "table": "${PRE1582_TABLE}",
          "column": ["id", "dt", "tm", "dttm"]
        }
      },
      "writer": {
        "name": "txtfilewriter",
        "parameter": {
          "path": "${E2E_CASE_OUT}",
          "fileName": "pre1582_out",
          "fileFormat": "csv",
          "writeMode": "truncate",
          "fieldDelimiter": ",",
          "nullFormat": "<null>",
          "encoding": "UTF-8"
        }
      }
    }]
  }
}
JSON

TZ=Asia/Tokyo "$ADDAX_HOME/bin/addax.sh" -l "$E2E_CASE_WORK/logs" "$E2E_CASE_WORK/pre1582_write.json" \
    >"$E2E_CASE_WORK/logs/pre1582_write.console.log" 2>&1 || die "BigQuery pre-1582 write failed"
TZ=Asia/Tokyo "$ADDAX_HOME/bin/addax.sh" -l "$E2E_CASE_WORK/logs" "$E2E_CASE_WORK/pre1582_read.json" \
    >"$E2E_CASE_WORK/logs/pre1582_read.console.log" 2>&1 || die "BigQuery pre-1582 read failed"

pre1582_actual="$E2E_CASE_WORK/actual/bq_pre1582.sorted.txt"
LC_ALL=C sort -t, -k1,1n "$E2E_CASE_OUT/pre1582_out.csv" >"$pre1582_actual"
assert_file_matches "$pre1582_actual" "$E2E_CASE_OUT/pre1582_in.csv"

# writeMode=empty must fail on a non-empty table even when the source has 0 rows
: >"$E2E_CASE_OUT/empty_input.csv"
cat >"$E2E_CASE_WORK/empty_nonempty_check.json" <<JSON
{
  "job": {
    "setting": { "speed": { "channel": 1 }, "errorLimit": { "record": 0 } },
    "content": [{
      "reader": {
        "name": "txtfilereader",
        "parameter": {
          "path": ["${E2E_CASE_OUT}/empty_input.csv"],
          "encoding": "UTF-8",
          "fieldDelimiter": ",",
          "column": [
            { "index": 0, "type": "long" },
            { "index": 1, "type": "string" },
            { "index": 2, "type": "string" },
            { "index": 3, "type": "string" }
          ]
        }
      },
      "writer": {
        "name": "bigquerywriter",
        "parameter": {
          "endpoint": "http://${BIGQUERY_HOST}:${BIGQUERY_PORT}",
          "projectId": "${BIGQUERY_PROJECT}",
          "dataset": "${BIGQUERY_DATASET}",
          "table": "${TZ_TABLE}",
          "writeMode": "empty",
          "column": ["*"]
        }
      }
    }]
  }
}
JSON
if "$ADDAX_HOME/bin/addax.sh" -l "$E2E_CASE_WORK/logs" "$E2E_CASE_WORK/empty_nonempty_check.json" \
    >"$E2E_CASE_WORK/logs/empty_nonempty_check.console.log" 2>&1; then
    die "writeMode=empty unexpectedly succeeded on non-empty table ${TZ_TABLE}"
fi

# Per-row dirty record collection with errorLimit.record=1
cat >"$E2E_CASE_OUT/dirty_input.csv" <<'CSV'
not_a_number,2024-03-01,08:00:00,2024-03-01 08:00:00
3,2024-03-01,08:00:00,2024-03-01 08:00:00
CSV
cat >"$E2E_CASE_WORK/dirty_write.json" <<JSON
{
  "job": {
    "setting": { "speed": { "channel": 1 }, "errorLimit": { "record": 1 } },
    "content": [{
      "reader": {
        "name": "txtfilereader",
        "parameter": {
          "path": ["${E2E_CASE_OUT}/dirty_input.csv"],
          "encoding": "UTF-8",
          "fieldDelimiter": ",",
          "column": [
            { "index": 0, "type": "string" },
            { "index": 1, "type": "date", "format": "yyyy-MM-dd" },
            { "index": 2, "type": "date", "format": "HH:mm:ss" },
            { "index": 3, "type": "date", "format": "yyyy-MM-dd HH:mm:ss" }
          ]
        }
      },
      "writer": {
        "name": "bigquerywriter",
        "parameter": {
          "endpoint": "http://${BIGQUERY_HOST}:${BIGQUERY_PORT}",
          "projectId": "${BIGQUERY_PROJECT}",
          "dataset": "${BIGQUERY_DATASET}",
          "table": "${TZ_TABLE}",
          "writeMode": "append",
          "column": ["*"]
        }
      }
    }]
  }
}
JSON
TZ=Asia/Shanghai "$ADDAX_HOME/bin/addax.sh" -l "$E2E_CASE_WORK/logs" "$E2E_CASE_WORK/dirty_write.json" \
    >"$E2E_CASE_WORK/logs/dirty_write.console.log" 2>&1 || die "BigQuery dirty-record append failed"
TZ=Asia/Shanghai "$ADDAX_HOME/bin/addax.sh" -l "$E2E_CASE_WORK/logs" "$E2E_CASE_WORK/tz_read.json" \
    >"$E2E_CASE_WORK/logs/tz_read_after_dirty.console.log" 2>&1 || die "BigQuery read after dirty append failed"

cat >"$E2E_CASE_WORK/expect.tz.after_dirty.txt" <<'TXT'
1,2024-02-29,12:34:56,2024-02-29 12:34:56
2,1970-01-01,00:05:09,2025-01-02 01:02:03
3,2024-03-01,08:00:00,2024-03-01 08:00:00
TXT
tz_dirty_actual="$E2E_CASE_WORK/actual/bq_tz_dirty.sorted.txt"
LC_ALL=C sort -t, -k1,1n "$E2E_CASE_OUT/tz_out.csv" >"$tz_dirty_actual"
assert_file_matches "$tz_dirty_actual" "$E2E_CASE_WORK/expect.tz.after_dirty.txt"
