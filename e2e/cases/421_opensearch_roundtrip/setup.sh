require_commands curl

rm -rf "$E2E_CASE_OUT"
mkdir -p "$E2E_CASE_OUT"

curl -sS --noproxy '*' -XDELETE "http://${OPENSEARCH_HOST}:${OPENSEARCH_PORT}/addax_e2e_os" >/dev/null || true

cat >"$E2E_CASE_OUT/in.csv" <<'CSV'
1,"alpha-中文",1,1.5,true,"a;b",-3000000000,"{""origin"":""beijing""}"
2,"  padded  ",2147483647,0.0,false,"中文;a,b",2147483648,"{""origin"":""shanghai""}"
3,"",-2147483648,0.0,true,<null>,-2147483648,<null>
4,"quote""and\back",1,5904.744,true,"x",9223372036854775807,"{""origin"":""c,d""}"
5,<null>,<null>,<null>,<null>,<null>,<null>,<null>
6,"filler-06",6,6.5,true,"t6",-6,<null>
7,"filler-07",7,7.5,false,"t7",-7,<null>
8,"filler-08",8,8.5,true,"t8",-8,<null>
9,"filler-09",9,9.5,false,"t9",-9,<null>
10,"filler-10",10,10.5,true,"t10",-10,<null>
CSV
