rm -rf "$E2E_CASE_OUT"
mkdir -p "$E2E_CASE_OUT"

cat >"$E2E_CASE_OUT/in_part1.csv" <<'CSV'
1,"alpha-中文",1.25,true,2024-02-29
2,"a,b",-3.5,false,1970-01-01
3,"quote""here",0.0,true,2026-06-15
CSV

cat >"$E2E_CASE_OUT/in_part2.csv" <<'CSV'
4,"",42.75,false,2038-01-19
5,<null>,<null>,<null>,<null>
6,"  padded  ",99.5,true,2025-01-02
CSV

bq_base="http://${BIGQUERY_HOST}:${BIGQUERY_PORT}/bigquery/v2/projects/${BIGQUERY_PROJECT}"

# Ensure dataset exists (ignore 409 / already exists)
curl -sS --noproxy '*' -X POST \
    -H 'Content-Type: application/json' \
    -d "{\"datasetReference\":{\"projectId\":\"${BIGQUERY_PROJECT}\",\"datasetId\":\"${BIGQUERY_DATASET}\"}}" \
    "${bq_base}/datasets" >/dev/null || true

# Use a unique table name per run to avoid repeated DROP/CREATE catalog issues in the emulator.
BQ_TABLE="e2e_roundtrip_$(date +%s)_$$"
cat >"$E2E_CASE_WORK/extra.params" <<EOF
bigquery_table=${BQ_TABLE}
EOF

# Create target table with explicit schema
curl -fsS --noproxy '*' -X POST \
    -H 'Content-Type: application/json' \
    -d "{
      \"tableReference\": {
        \"projectId\": \"${BIGQUERY_PROJECT}\",
        \"datasetId\": \"${BIGQUERY_DATASET}\",
        \"tableId\": \"${BQ_TABLE}\"
      },
      \"schema\": {
        \"fields\": [
          {\"name\": \"id\", \"type\": \"INT64\", \"mode\": \"NULLABLE\"},
          {\"name\": \"name\", \"type\": \"STRING\", \"mode\": \"NULLABLE\"},
          {\"name\": \"amount\", \"type\": \"NUMERIC\", \"mode\": \"NULLABLE\"},
          {\"name\": \"active\", \"type\": \"BOOL\", \"mode\": \"NULLABLE\"},
          {\"name\": \"dt\", \"type\": \"DATE\", \"mode\": \"NULLABLE\"}
        ]
      }
    }" \
    "${bq_base}/datasets/${BIGQUERY_DATASET}/tables" >/dev/null
