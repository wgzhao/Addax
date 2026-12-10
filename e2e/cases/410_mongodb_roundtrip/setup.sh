rm -rf "$E2E_CASE_OUT"
mkdir -p "$E2E_CASE_OUT"

cat >"$E2E_CASE_OUT/in_insert.csv" <<'CSV'
1,"alpha-中文",10,1.25,true,"a|b","{""origin"":""bj""}",2024-02-29
2,"a,b",20,-0.5,false,"x","{""origin"":""sh""}",1970-01-01
3,"quote""here",30,0.0,true,"","{""origin"":""gz""}",2026-06-15
4,"",40,42.75,false,<null>,<null>,2038-01-19
5,"  padded  ",50,99.5,true,"c|d","{""origin"":""sz""}",2025-01-02
CSV

cat >"$E2E_CASE_OUT/in_upsert.csv" <<'CSV'
2,"updated-中文",200,2.5,true,"y|z","{""origin"":""hz""}",2025-05-01
6,<null>,60,6.25,false,"m","{""origin"":""cd""}",2026-01-01
CSV
