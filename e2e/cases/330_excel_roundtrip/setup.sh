rm -rf "$E2E_CASE_OUT"
mkdir -p "$E2E_CASE_OUT"

cat >"$E2E_CASE_OUT/in.csv" <<'CSV'
1,"alpha-中文",1.25,true,2024-02-29 12:30:45
2,"<tag>&""q""",-3.5,false,1970-01-01 00:00:01
3,"  padded  ",0.0,true,2026-06-15 23:59:59
4,<null>,<null>,<null>,<null>
5,"a,b",42.75,false,2038-01-19 03:14:07
CSV
