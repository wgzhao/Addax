IN="$E2E_CASE_WORK/in"
rm -rf "$IN" "$E2E_CASE_OUT"
mkdir -p "$IN" "$E2E_CASE_OUT"

cat >"$IN/part1.jsonl" <<'JSONL'
{"id":1,"user":{"name":"alpha-中文"},"tags":["a","b"],"active":true,"score":1.5,"d":"2024-02-29"}

{"id":2,"user":{"name":"quote\"here"},"tags":[],"active":false,"score":-0.25}
JSONL

cat >"$IN/part2.jsonl" <<'JSONL'
{"id":3,"user":{},"tags":null,"active":true,"score":0.0,"d":"1970-01-01"}
{"id":4,"user":{"name":""},"tags":["x"],"active":false,"score":42.5,"d":"2026-06-15"}
JSONL

gzip -c "$IN/part1.jsonl" >"$IN/part1.jsonl.gz"

cat >"$IN/array.json" <<'JSON'
{
  "items": [
    {"id": 10, "label": "first-中文", "flag": true},
    {"id": 11, "label": "a,b", "flag": false}
  ]
}
JSON

: >"$IN/empty.json"
