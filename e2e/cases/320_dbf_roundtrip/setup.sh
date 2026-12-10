rm -rf "$E2E_CASE_OUT"
mkdir -p "$E2E_CASE_OUT"

cat >"$E2E_CASE_OUT/in.csv" <<'CSV'
1,"alpha-中文",1.25,true,2024-02-29
2,"plain",-3.25,false,1970-01-01
3,"",0.00,true,2026-06-15
4,<null>,<null>,<null>,<null>
5,"trailing  ",100.50,false,2038-01-19
CSV
