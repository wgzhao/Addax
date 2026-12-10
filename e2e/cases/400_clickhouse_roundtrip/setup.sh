require_commands curl

rm -rf "$E2E_CASE_OUT"
mkdir -p "$E2E_CASE_OUT"

cat >"$E2E_CASE_OUT/in.csv" <<'CSV'
1,"alpha-中文",3000000000,1.25,true,1970-01-01,1970-01-01 00:00:01
2,"a,b",-3000000000,-0.05,false,2024-02-29,2024-02-29 12:30:45
3,"quote""here",-5,0.00,true,2026-06-15,2026-06-15 23:59:59
4,"",0,123.45,false,2025-01-02,2025-01-02 03:04:05
5,<null>,<null>,<null>,<null>,<null>,<null>
6,"  padded  ",100,99.99,true,2038-01-19,2038-01-19 03:14:07
CSV

ch_exec() {
    curl -fsS --noproxy '*' \
        -u "${CLICKHOUSE_USER}:${CLICKHOUSE_PASSWORD}" \
        "http://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT}/?database=${CLICKHOUSE_DB}" \
        --data-binary "$1" >/dev/null
}

ch_exec "DROP TABLE IF EXISTS e2e_src"
ch_exec "CREATE TABLE e2e_src (id Int64, name Nullable(String), qty Nullable(Int64), price Nullable(Decimal(10, 2)), active Nullable(Bool), d Nullable(Date), dt Nullable(DateTime('UTC'))) ENGINE = MergeTree() ORDER BY id"
