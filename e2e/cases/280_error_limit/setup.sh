# shellcheck shell=bash

# Tables and CSV fixtures for testing synchronous errorLimit.record enforcement,
# multi-channel counting, transformer/writer dirty records, percentage mode,
# and failover retry exemption on OVER_LIMIT_ERROR.

db_exec mysql "
DROP TABLE IF EXISTS e2e_errlimit_dst;
CREATE TABLE e2e_errlimit_dst
(
    id int         NOT NULL PRIMARY KEY,
    v  varchar(64) NULL
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4;

DROP TABLE IF EXISTS e2e_errlimit_writer_dst;
CREATE TABLE e2e_errlimit_writer_dst
(
    id int         NOT NULL PRIMARY KEY,
    v  varchar(64) NOT NULL
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4;

INSERT INTO e2e_errlimit_writer_dst (id, v) VALUES (10, 'existing');

DROP TABLE IF EXISTS e2e_errlimit_retry_src;
CREATE TABLE e2e_errlimit_retry_src
(
    id      int         NOT NULL PRIMARY KEY,
    v       time        NOT NULL,
    payload varchar(32) NOT NULL
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4;

-- Row 1 yields a TIME conversion dirty record ('25:00:00'); row 2 triggers a
-- non-OVER_LIMIT_ERROR SQL failure in JSON_EXTRACT while streaming in PK order.
INSERT INTO e2e_errlimit_retry_src (id, v, payload)
VALUES (1, '25:00:00', '{}'),
       (2, '12:34:56', 'not-json');

DROP TABLE IF EXISTS e2e_errlimit_retry_dst;
CREATE TABLE e2e_errlimit_retry_dst
(
    id int         NOT NULL PRIMARY KEY,
    v  varchar(64) NULL
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4;
"

mkdir -p "$E2E_CASE_WORK/in"

# 1 dirty row out of 4 (col 0 declared as long)
cat >"$E2E_CASE_WORK/in/boundary_1dirty.csv" <<'CSV'
1,ok1
bad,oops
2,ok2
3,ok3
CSV

# 2 dirty rows out of 5 (col 0 declared as long)
cat >"$E2E_CASE_WORK/in/boundary_2dirty.csv" <<'CSV'
1,ok1
bad1,oops1
2,ok2
bad2,oops2
3,ok3
CSV

# Two input files (1 dirty row each) for 2-channel job-wide counting under record=1
cat >"$E2E_CASE_WORK/in/multi_a.csv" <<'CSV'
1,ok_a
bad_a,oops_a
2,after_a
CSV

cat >"$E2E_CASE_WORK/in/multi_b.csv" <<'CSV'
10,ok_b
bad_b,oops_b
20,after_b
CSV

# Row 2 is shorter than dx_substr pos=5, triggering a transformer dirty record
cat >"$E2E_CASE_WORK/in/transformer_bad.csv" <<'CSV'
1,abcdef
2,xy
3,ghijkl
CSV

# Writer PK conflict input: row 1 conflicts with seeded id=10
cat >"$E2E_CASE_WORK/in/writer_pk_conflict.csv" <<'CSV'
10,dup
11,ok11
12,ok12
CSV

# 2 dirty rows out of 4 (50%), starting with a dirty row on line 1 to confirm
# errorLimit.percentage is not tripped early at 1/1 = 100%
cat >"$E2E_CASE_WORK/in/pct_input.csv" <<'CSV'
bad1,r1
2,r2
bad2,r3
4,r4
CSV
