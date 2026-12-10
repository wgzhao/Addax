require_commands python3

rm -rf "$E2E_CASE_OUT"
mkdir -p "$E2E_CASE_OUT"

port_file="$E2E_CASE_WORK/http.port"
pid_file="$E2E_CASE_WORK/http.pid"
rm -f "$port_file" "$pid_file"

python3 "$CASE_DIR/server.py" "$port_file" "$pid_file" >"$E2E_CASE_WORK/logs/http_server.log" 2>&1 &

i=0
while [ ! -s "$port_file" ] && [ "$i" -lt 100 ]; do
    sleep 0.1
    i=$((i + 1))
done
[ -s "$port_file" ] || die "local http server did not publish its port"

http_port="$(cat "$port_file")"
printf 'http_port=%s\n' "$http_port" >"$E2E_CASE_WORK/extra.params"
