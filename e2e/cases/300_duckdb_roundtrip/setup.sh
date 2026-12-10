rm -rf "$E2E_CASE_OUT"
mkdir -p "$E2E_CASE_OUT"

cat >"$E2E_CASE_OUT/in.csv" <<'CSV'
1,"alpha-中文",10,1.25,true,1970-01-01,1970-01-01 00:00:01
2,"a,b",20,-0.05,false,2024-02-29,2024-02-29 12:30:45
3,"quote""here",-5,0.00,true,2026-06-15,2026-06-15 23:59:59
4,"",0,123.45,false,1969-12-31,1969-12-31 23:59:59
5,<null>,<null>,<null>,<null>,<null>,<null>
6,"  padded  ",100,99.99,true,2038-01-19,2038-01-19 03:14:07
CSV

addax_jdbc_sql \
    "${ADDAX_HOME}/plugin/writer/duckdbwriter/libs/*" \
    "jdbc:duckdb:${E2E_CASE_OUT}/e2e.duckdb" \
    "CREATE TABLE e2e_src (id BIGINT, name VARCHAR, qty INTEGER, price DECIMAL(10,2), active BOOLEAN, d DATE, ts TIMESTAMP)"
