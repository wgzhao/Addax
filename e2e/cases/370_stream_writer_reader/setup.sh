rm -rf "$E2E_CASE_OUT"
mkdir -p "$E2E_CASE_OUT"

cat >"$E2E_CASE_OUT/in.csv" <<'CSV'
1,"alpha-中文",1.25,true,2024-02-29
2,"",-3,false,1970-01-01
3,<null>,<null>,<null>,<null>
4,"  padded  ",0.0,true,2026-06-15
CSV
