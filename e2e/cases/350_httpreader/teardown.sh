if [ -f "$E2E_CASE_WORK/http.pid" ]; then
    pid="$(cat "$E2E_CASE_WORK/http.pid")"
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
        kill "$pid" 2>/dev/null || true
    fi
fi
