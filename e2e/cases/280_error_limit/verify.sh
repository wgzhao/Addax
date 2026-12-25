# shellcheck shell=bash

run_subjob() { # name, job_file -> sets SUBJOB_RC and SUBJOB_LOG
    local name="$1" job="$2"
    SUBJOB_LOG="$E2E_CASE_WORK/logs/${name}.console.log"
    SUBJOB_RC=0
    log "  addax.sh ${name} (subjob)"
    if command -v timeout >/dev/null 2>&1; then
        TZ=UTC timeout "${E2E_JOB_TIMEOUT:-600}" "$ADDAX_HOME/bin/addax.sh" \
            -p"$ADDAX_PARAMS" -l "$E2E_CASE_WORK/logs" -L info "$job" >"$SUBJOB_LOG" 2>&1 || SUBJOB_RC=$?
    else
        TZ=UTC "$ADDAX_HOME/bin/addax.sh" \
            -p"$ADDAX_PARAMS" -l "$E2E_CASE_WORK/logs" -L info "$job" >"$SUBJOB_LOG" 2>&1 || SUBJOB_RC=$?
    fi
}

assert_subjob_failed() { # name, job_file, expected_log_pattern
    local name="$1" job="$2" pattern="$3"
    run_subjob "$name" "$job"
    if [ "$SUBJOB_RC" -eq 0 ]; then
        printf 'ASSERT FAILED: subjob %s unexpectedly succeeded\n' "$name" >&2
        tail -40 "$SUBJOB_LOG" >&2 || true
        exit 1
    fi
    assert_contains "$SUBJOB_LOG" "$pattern" "subjob $name failure reason"
}

assert_subjob_succeeded() { # name, job_file
    local name="$1" job="$2"
    run_subjob "$name" "$job"
    if [ "$SUBJOB_RC" -ne 0 ]; then
        printf 'ASSERT FAILED: subjob %s failed with rc=%s\n' "$name" "$SUBJOB_RC" >&2
        tail -40 "$SUBJOB_LOG" >&2 || true
        exit 1
    fi
}

# 1. Baseline job.json: errorLimit.record=1 tolerates exactly 1 dirty row and writes the 3 good rows.
assert_file_matches "$E2E_CASE_OUT/record_1_ok.csv" "$CASE_DIR/expect.txt"

# 2. Issue #1831 regression + failover exemption: MySQL invalid TIME '25:00:00' on row 2 with
#    errorLimit.record=0 and failover-enabled mysqlwriter (writeMode=replace, maxRetryTimes=3).
#    Rows after the breaching row (id >= 2) must not be written and the task must not retry.
cat >"$E2E_CASE_WORK/rdbms_record0.json" <<'JSON'
{
  "core": {
    "container": {
      "task": {
        "failOver": {
          "maxRetryTimes": 3,
          "retryIntervalInMsec": 200
        }
      }
    }
  },
  "job": {
    "setting": {
      "speed": { "channel": 1 },
      "errorLimit": { "record": 0 }
    },
    "content": [
      {
        "reader": {
          "name": "mysqlreader",
          "parameter": {
            "username": "${mysql_user}",
            "password": "${mysql_password}",
            "connection": {
              "jdbcUrl": "${mysql_jdbc_url}",
              "querySql": [
                "SELECT id, CAST(IF(id = 2, '25:00:00', '12:34:56') AS TIME) AS v FROM (SELECT 1 AS id UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6) AS s ORDER BY id"
              ]
            }
          }
        },
        "writer": {
          "name": "mysqlwriter",
          "parameter": {
            "username": "${mysql_user}",
            "password": "${mysql_password}",
            "writeMode": "replace",
            "batchSize": 1,
            "column": ["id", "v"],
            "connection": {
              "jdbcUrl": "${mysql_jdbc_url}",
              "table": ["e2e_errlimit_dst"]
            }
          }
        }
      }
    ]
  }
}
JSON
assert_subjob_failed "rdbms_record0" "$E2E_CASE_WORK/rdbms_record0.json" \
    "The number of dirty data records did not pass the check"

after_bad_count="$(db_query_normalized mysql "SELECT COUNT(*) FROM e2e_errlimit_dst WHERE id >= 2")"
assert_eq "$after_bad_count" "0" "rows at/after breaching MySQL TIME row must not be written"

rdbms_attempts="$(grep -c "Begin reading records by executing SQL query" "$SUBJOB_LOG" || true)"
assert_eq "$rdbms_attempts" "1" "OVER_LIMIT_ERROR must not trigger failover retry on mysqlwriter replace"

# 3. Failover control check: a non-OVER_LIMIT_ERROR failure on the same failover-enabled writer still retries.
cat >"$E2E_CASE_WORK/rdbms_retry_control.json" <<'JSON'
{
  "core": {
    "container": {
      "task": {
        "failOver": {
          "maxRetryTimes": 2,
          "retryIntervalInMsec": 200
        }
      }
    }
  },
  "job": {
    "setting": {
      "speed": { "channel": 1 },
      "errorLimit": { "record": 0 }
    },
    "content": [
      {
        "reader": {
          "name": "mysqlreader",
          "parameter": {
            "username": "${mysql_user}",
            "password": "${mysql_password}",
            "connection": {
              "jdbcUrl": "${mysql_jdbc_url}",
              "querySql": ["SELECT id, v FROM e2e_errlimit_nonexistent_table"]
            }
          }
        },
        "writer": {
          "name": "mysqlwriter",
          "parameter": {
            "username": "${mysql_user}",
            "password": "${mysql_password}",
            "writeMode": "replace",
            "column": ["id", "v"],
            "connection": {
              "jdbcUrl": "${mysql_jdbc_url}",
              "table": ["e2e_errlimit_dst"]
            }
          }
        }
      }
    ]
  }
}
JSON
assert_subjob_failed "rdbms_retry_control" "$E2E_CASE_WORK/rdbms_retry_control.json" \
    "e2e_errlimit_nonexistent_table"

retry_attempts="$(grep -c "Begin reading records by executing SQL query" "$SUBJOB_LOG" || true)"
assert_eq "$retry_attempts" "2" "non-OVER_LIMIT_ERROR failure must still retry up to maxRetryTimes"

# 4. record=N boundary: 2 dirty rows under errorLimit.record=1 must fail.
cat >"$E2E_CASE_WORK/record_1_breach.json" <<'JSON'
{
  "job": {
    "setting": {
      "speed": { "channel": 1 },
      "errorLimit": { "record": 1 }
    },
    "content": [
      {
        "reader": {
          "name": "txtfilereader",
          "parameter": {
            "path": ["${e2e_case_work}/in/boundary_2dirty.csv"],
            "encoding": "UTF-8",
            "fieldDelimiter": ",",
            "column": [
              { "index": 0, "type": "long" },
              { "index": 1, "type": "string" }
            ]
          }
        },
        "writer": {
          "name": "txtfilewriter",
          "parameter": {
            "path": "${e2e_out_dir}",
            "fileName": "record_1_breach",
            "fileFormat": "csv",
            "writeMode": "truncate",
            "fieldDelimiter": "|",
            "encoding": "UTF-8"
          }
        }
      }
    ]
  }
}
JSON
assert_subjob_failed "record_1_breach" "$E2E_CASE_WORK/record_1_breach.json" \
    "The number of dirty data records did not pass the check"

# 5. Multi-channel job-wide counting: 2 channels, 1 dirty row per file (2 total) under record=1 must fail.
cat >"$E2E_CASE_WORK/multichannel_record1.json" <<'JSON'
{
  "job": {
    "setting": {
      "speed": { "channel": 2 },
      "errorLimit": { "record": 1 }
    },
    "content": [
      {
        "reader": {
          "name": "txtfilereader",
          "parameter": {
            "path": [
              "${e2e_case_work}/in/multi_a.csv",
              "${e2e_case_work}/in/multi_b.csv"
            ],
            "encoding": "UTF-8",
            "fieldDelimiter": ",",
            "column": [
              { "index": 0, "type": "long" },
              { "index": 1, "type": "string" }
            ]
          }
        },
        "writer": {
          "name": "txtfilewriter",
          "parameter": {
            "path": "${e2e_out_dir}",
            "fileName": "multichannel_record1",
            "fileFormat": "csv",
            "writeMode": "truncate",
            "fieldDelimiter": "|",
            "encoding": "UTF-8"
          }
        }
      }
    ]
  }
}
JSON
assert_subjob_failed "multichannel_record1" "$E2E_CASE_WORK/multichannel_record1.json" \
    "The number of dirty data records did not pass the check"

# 6. Transformer exception dirty record under errorLimit.record=0: must fail fast and not write row 3.
cat >"$E2E_CASE_WORK/transformer_record0.json" <<'JSON'
{
  "job": {
    "setting": {
      "speed": { "channel": 1 },
      "errorLimit": { "record": 0 }
    },
    "content": [
      {
        "reader": {
          "name": "txtfilereader",
          "parameter": {
            "path": ["${e2e_case_work}/in/transformer_bad.csv"],
            "encoding": "UTF-8",
            "fieldDelimiter": ",",
            "column": [
              { "index": 0, "type": "long" },
              { "index": 1, "type": "string" }
            ]
          }
        },
        "writer": {
          "name": "txtfilewriter",
          "parameter": {
            "path": "${e2e_out_dir}",
            "fileName": "transformer_record0",
            "fileFormat": "csv",
            "writeMode": "truncate",
            "fieldDelimiter": "|",
            "encoding": "UTF-8"
          }
        },
        "transformer": [
          {
            "name": "dx_substr",
            "parameter": {
              "idx": 1,
              "pos": 5,
              "length": 1
            }
          }
        ]
      }
    ]
  }
}
JSON
assert_subjob_failed "transformer_record0" "$E2E_CASE_WORK/transformer_record0.json" \
    "The number of dirty data records did not pass the check"
if [ -f "$E2E_CASE_OUT/transformer_record0.csv" ] && grep -q '^3|' "$E2E_CASE_OUT/transformer_record0.csv"; then
    printf 'ASSERT FAILED: row after transformer failure was unexpectedly written\n' >&2
    exit 1
fi

# 7. Writer write-failure dirty record (MySQL PK conflict on id=10):
#    record=0 fails fast before inserting rows 11 and 12; record=1 succeeds and inserts rows 11 and 12.
cat >"$E2E_CASE_WORK/writer_pk_record0.json" <<'JSON'
{
  "job": {
    "setting": {
      "speed": { "channel": 1 },
      "errorLimit": { "record": 0 }
    },
    "content": [
      {
        "reader": {
          "name": "txtfilereader",
          "parameter": {
            "path": ["${e2e_case_work}/in/writer_pk_conflict.csv"],
            "encoding": "UTF-8",
            "fieldDelimiter": ",",
            "column": [
              { "index": 0, "type": "long" },
              { "index": 1, "type": "string" }
            ]
          }
        },
        "writer": {
          "name": "mysqlwriter",
          "parameter": {
            "username": "${mysql_user}",
            "password": "${mysql_password}",
            "writeMode": "insert",
            "batchSize": 1,
            "column": ["id", "v"],
            "connection": {
              "jdbcUrl": "${mysql_jdbc_url}",
              "table": ["e2e_errlimit_writer_dst"]
            }
          }
        }
      }
    ]
  }
}
JSON
assert_subjob_failed "writer_pk_record0" "$E2E_CASE_WORK/writer_pk_record0.json" \
    "The number of dirty data records did not pass the check"

writer_after_count="$(db_query_normalized mysql "SELECT COUNT(*) FROM e2e_errlimit_writer_dst WHERE id > 10")"
assert_eq "$writer_after_count" "0" "rows after writer PK conflict must not be written under record=0"

cat >"$E2E_CASE_WORK/writer_pk_record1.json" <<'JSON'
{
  "job": {
    "setting": {
      "speed": { "channel": 1 },
      "errorLimit": { "record": 1 }
    },
    "content": [
      {
        "reader": {
          "name": "txtfilereader",
          "parameter": {
            "path": ["${e2e_case_work}/in/writer_pk_conflict.csv"],
            "encoding": "UTF-8",
            "fieldDelimiter": ",",
            "column": [
              { "index": 0, "type": "long" },
              { "index": 1, "type": "string" }
            ]
          }
        },
        "writer": {
          "name": "mysqlwriter",
          "parameter": {
            "username": "${mysql_user}",
            "password": "${mysql_password}",
            "writeMode": "insert",
            "batchSize": 1,
            "column": ["id", "v"],
            "connection": {
              "jdbcUrl": "${mysql_jdbc_url}",
              "table": ["e2e_errlimit_writer_dst"]
            }
          }
        }
      }
    ]
  }
}
JSON
assert_subjob_succeeded "writer_pk_record1" "$E2E_CASE_WORK/writer_pk_record1.json"

writer_rows="$(db_query_normalized mysql "SELECT CONCAT_WS('|', id, v) FROM e2e_errlimit_writer_dst ORDER BY id")"
expected_writer_rows="$(printf '10|existing\n11|ok11\n12|ok12')"
assert_eq "$writer_rows" "$expected_writer_rows" "writer_pk_record1 must keep seeded row and insert remaining rows"

# 8. errorLimit.percentage mode remains unchanged: 2/4 (50%) starting with a dirty row on line 1
#    must succeed at percentage=0.5 and fail at percentage=0.4.
cat >"$E2E_CASE_WORK/pct_ok.json" <<'JSON'
{
  "job": {
    "setting": {
      "speed": { "channel": 1 },
      "errorLimit": { "percentage": 0.5 }
    },
    "content": [
      {
        "reader": {
          "name": "txtfilereader",
          "parameter": {
            "path": ["${e2e_case_work}/in/pct_input.csv"],
            "encoding": "UTF-8",
            "fieldDelimiter": ",",
            "column": [
              { "index": 0, "type": "long" },
              { "index": 1, "type": "string" }
            ]
          }
        },
        "writer": {
          "name": "txtfilewriter",
          "parameter": {
            "path": "${e2e_out_dir}",
            "fileName": "pct_ok",
            "fileFormat": "csv",
            "writeMode": "truncate",
            "fieldDelimiter": "|",
            "encoding": "UTF-8"
          }
        }
      }
    ]
  }
}
JSON
assert_subjob_succeeded "pct_ok" "$E2E_CASE_WORK/pct_ok.json"
cat >"$E2E_CASE_WORK/expect.pct_ok.txt" <<'TXT'
2|r2
4|r4
TXT
assert_file_matches "$E2E_CASE_OUT/pct_ok.csv" "$E2E_CASE_WORK/expect.pct_ok.txt"

cat >"$E2E_CASE_WORK/pct_fail.json" <<'JSON'
{
  "job": {
    "setting": {
      "speed": { "channel": 1 },
      "errorLimit": { "percentage": 0.4 }
    },
    "content": [
      {
        "reader": {
          "name": "txtfilereader",
          "parameter": {
            "path": ["${e2e_case_work}/in/pct_input.csv"],
            "encoding": "UTF-8",
            "fieldDelimiter": ",",
            "column": [
              { "index": 0, "type": "long" },
              { "index": 1, "type": "string" }
            ]
          }
        },
        "writer": {
          "name": "txtfilewriter",
          "parameter": {
            "path": "${e2e_out_dir}",
            "fileName": "pct_fail",
            "fileFormat": "csv",
            "writeMode": "truncate",
            "fieldDelimiter": "|",
            "encoding": "UTF-8"
          }
        }
      }
    ]
  }
}
JSON
assert_subjob_failed "pct_fail" "$E2E_CASE_WORK/pct_fail.json" \
    "The dirty data percentage check failed"

# 9. Retry-subtraction window test: with channel=2, errorLimit.record=1, and retryIntervalInMsec=3000,
#    task 0 collects 1 dirty row then fails with a retryable SQL error (Invalid JSON text),
#    while task 1 sleeps briefly (~1s, well inside the 3s retry interval) before collecting 1 dirty
#    row and 1 valid row (id=11). Because task 0's discarded dirty count is subtracted as soon as
#    its workers terminate, task 1 must NOT falsely trip errorLimit.record=1: row id=11 must be
#    written and task 0 must still reach its 2nd attempt.
cat >"$E2E_CASE_WORK/retry_subtraction.json" <<'JSON'
{
  "core": {
    "container": {
      "task": {
        "failOver": {
          "maxRetryTimes": 2,
          "retryIntervalInMsec": 3000
        }
      }
    }
  },
  "job": {
    "setting": {
      "speed": { "channel": 2 },
      "errorLimit": { "record": 1 }
    },
    "content": [
      {
        "reader": {
          "name": "mysqlreader",
          "parameter": {
            "username": "${mysql_user}",
            "password": "${mysql_password}",
            "connection": {
              "jdbcUrl": "${mysql_jdbc_url}",
              "querySql": [
                "SELECT id, v FROM e2e_errlimit_retry_src WHERE JSON_EXTRACT(payload, '$') IS NOT NULL ORDER BY id",
                "SELECT id, v FROM (SELECT 10 AS id, CAST('25:00:00' AS TIME) AS v UNION ALL SELECT 11 AS id, CAST('12:34:56' AS TIME) AS v) AS s WHERE SLEEP(0.5) = 0 ORDER BY id"
              ]
            }
          }
        },
        "writer": {
          "name": "mysqlwriter",
          "parameter": {
            "username": "${mysql_user}",
            "password": "${mysql_password}",
            "writeMode": "replace",
            "batchSize": 1,
            "column": ["id", "v"],
            "connection": {
              "jdbcUrl": "${mysql_jdbc_url}",
              "table": ["e2e_errlimit_retry_dst"]
            }
          }
        }
      }
    ]
  }
}
JSON
assert_subjob_failed "retry_subtraction" "$E2E_CASE_WORK/retry_subtraction.json" \
    "The number of dirty data records did not pass the check"

sibling_row_count="$(db_query_normalized mysql "SELECT COUNT(*) FROM e2e_errlimit_retry_dst WHERE id = 11")"
assert_eq "$sibling_row_count" "1" "sibling task must write row 11 during retry interval after failed attempt's dirty count is released"

retry_src_attempts="$(grep -c "Begin reading records by executing SQL query: \[SELECT id, v FROM e2e_errlimit_retry_src" "$SUBJOB_LOG" || true)"
assert_eq "$retry_src_attempts" "2" "task 0 must reach its 2nd attempt after task 1 finishes during retry interval"

