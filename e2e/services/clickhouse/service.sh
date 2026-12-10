# shellcheck shell=bash
# ClickHouse service definition for on-demand Tier 1 E2E cases.

CLICKHOUSE_IMAGE="${CLICKHOUSE_IMAGE:-clickhouse/clickhouse-server:24.8-alpine}"
CLICKHOUSE_CONTAINER="${CLICKHOUSE_CONTAINER:-addax-e2e-clickhouse}"
CLICKHOUSE_HOST="${CLICKHOUSE_HOST:-127.0.0.1}"
CLICKHOUSE_PORT="${CLICKHOUSE_PORT:-18123}"
CLICKHOUSE_USER="${CLICKHOUSE_USER:-addax}"
CLICKHOUSE_PASSWORD="${CLICKHOUSE_PASSWORD:-addax_pw}"
CLICKHOUSE_DB="${CLICKHOUSE_DB:-addax_e2e}"

svc_container() {
    printf '%s' "$CLICKHOUSE_CONTAINER"
}

svc_image() {
    printf '%s' "$CLICKHOUSE_IMAGE"
}

svc_apply_endpoint() {
    [ "${E2E_RUNTIME:-}" = container ] || return 0
    if [ "${CLICKHOUSE_HOST}" = '127.0.0.1' ]; then
        local ip
        ip="$(rt_container_ip "$CLICKHOUSE_CONTAINER" || true)"
        if [ -n "$ip" ]; then
            export CLICKHOUSE_HOST="$ip"
            export CLICKHOUSE_PORT=8123
        fi
    fi
}

svc_start() {
    if rt_is_running "$CLICKHOUSE_CONTAINER"; then
        log "clickhouse: container ${CLICKHOUSE_CONTAINER} already running"
    elif rt_exists "$CLICKHOUSE_CONTAINER"; then
        log "clickhouse: starting existing container ${CLICKHOUSE_CONTAINER}"
        rt start "$CLICKHOUSE_CONTAINER" >/dev/null
    else
        log "clickhouse: creating container ${CLICKHOUSE_CONTAINER} from ${CLICKHOUSE_IMAGE}"
        # shellcheck disable=SC2046
        rt run -d --name "$CLICKHOUSE_CONTAINER" \
            -e CLICKHOUSE_DB="$CLICKHOUSE_DB" \
            -e CLICKHOUSE_USER="$CLICKHOUSE_USER" \
            -e CLICKHOUSE_PASSWORD="$CLICKHOUSE_PASSWORD" \
            -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 \
            $(rt_publish_port "$CLICKHOUSE_HOST" "$CLICKHOUSE_PORT" 8123) \
            "$CLICKHOUSE_IMAGE" >/dev/null
    fi
}

svc_ready() {
    curl -fsS --noproxy '*' -u "${CLICKHOUSE_USER}:${CLICKHOUSE_PASSWORD}" \
        "http://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT}/?query=SELECT%201" >/dev/null 2>&1
}

svc_stop() {
    if rt_exists "$CLICKHOUSE_CONTAINER"; then
        log "clickhouse: removing ${CLICKHOUSE_CONTAINER}"
        rt rm -f "$CLICKHOUSE_CONTAINER" >/dev/null || true
    fi
}

svc_params() {
    printf 'clickhouse_host=%s\n' "$CLICKHOUSE_HOST"
    printf 'clickhouse_port=%s\n' "$CLICKHOUSE_PORT"
    printf 'clickhouse_user=%s\n' "$CLICKHOUSE_USER"
    printf 'clickhouse_password=%s\n' "$CLICKHOUSE_PASSWORD"
    printf 'clickhouse_db=%s\n' "$CLICKHOUSE_DB"
    printf 'clickhouse_jdbc_url=jdbc:clickhouse://%s:%s/%s\n' \
        "$CLICKHOUSE_HOST" "$CLICKHOUSE_PORT" "$CLICKHOUSE_DB"
}
