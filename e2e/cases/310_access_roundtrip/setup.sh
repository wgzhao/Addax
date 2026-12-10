rm -rf "$E2E_CASE_OUT"
mkdir -p "$E2E_CASE_OUT"

cat >"$E2E_CASE_OUT/in.csv" <<'CSV'
1,"alpha-中文",12.5,true,2024-02-29 12:30:45
2,"a,b",0.0,false,1970-01-01 00:00:01
3,"quote""here",-3.25,true,2026-06-15 23:59:59
4,"",99.99,false,2038-01-19 03:14:07
5,<null>,<null>,false,<null>
6,"  padded  ",42.125,true,2025-01-02 03:04:05
CSV

addax_jdbc_sql \
    "${ADDAX_HOME}/plugin/writer/accesswriter/libs/*" \
    "jdbc:ucanaccess://${E2E_CASE_OUT}/e2e.accdb;newDatabaseVersion=V2010" \
    "CREATE TABLE e2e_src (id INTEGER PRIMARY KEY, name VARCHAR(100), amount DOUBLE, active YESNO, created_at TIMESTAMP)"
