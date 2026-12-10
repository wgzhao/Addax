rm -rf "$E2E_CASE_OUT"
mkdir -p "$E2E_CASE_OUT"

cat >"$E2E_CASE_OUT/in.csv" <<'CSV'
1,"alpha-中文",1.25,true,2024-02-29
2,"a,b",-3.5,false,1970-01-01
3,"quote""here",0.0,true,2026-06-15
4,"",42.75,false,2038-01-19
5,<null>,<null>,<null>,<null>
6,"  padded  ",99.5,true,2025-01-02
CSV
