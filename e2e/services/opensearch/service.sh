# shellcheck shell=bash
# OpenSearch 2.x service definition for on-demand Tier 1 E2E cases.

OPENSEARCH_IMAGE="${OPENSEARCH_IMAGE:-opensearchproject/opensearch:2.19.1}"
OPENSEARCH_CONTAINER="${OPENSEARCH_CONTAINER:-addax-e2e-opensearch}"
OPENSEARCH_HOST="${OPENSEARCH_HOST:-127.0.0.1}"
OPENSEARCH_PORT="${OPENSEARCH_PORT:-19201}"

svc_container() {
    printf '%s' "$OPENSEARCH_CONTAINER"
}

svc_image() {
    printf '%s' "$OPENSEARCH_IMAGE"
}

svc_apply_endpoint() {
    [ "${E2E_RUNTIME:-}" = container ] || return 0
    if [ "${OPENSEARCH_HOST}" = '127.0.0.1' ]; then
        local ip
        ip="$(rt_container_ip "$OPENSEARCH_CONTAINER" || true)"
        if [ -n "$ip" ]; then
            export OPENSEARCH_HOST="$ip"
            export OPENSEARCH_PORT=9200
        fi
    fi
}

svc_start() {
    if rt_is_running "$OPENSEARCH_CONTAINER"; then
        log "opensearch: container ${OPENSEARCH_CONTAINER} already running"
    elif rt_exists "$OPENSEARCH_CONTAINER"; then
        log "opensearch: starting existing container ${OPENSEARCH_CONTAINER}"
        rt start "$OPENSEARCH_CONTAINER" >/dev/null
    else
        log "opensearch: creating container ${OPENSEARCH_CONTAINER} from ${OPENSEARCH_IMAGE}"
        # shellcheck disable=SC2046
        rt run -d --name "$OPENSEARCH_CONTAINER" \
            -e discovery.type=single-node \
            -e DISABLE_SECURITY_PLUGIN=true \
            -e bootstrap.memory_lock=false \
            -e "OPENSEARCH_JAVA_OPTS=-Xms512m -Xmx512m" \
            $(rt_publish_port "$OPENSEARCH_HOST" "$OPENSEARCH_PORT" 9200) \
            "$OPENSEARCH_IMAGE" >/dev/null
    fi
}

svc_ready() {
    curl -fsS --noproxy '*' \
        "http://${OPENSEARCH_HOST}:${OPENSEARCH_PORT}/_cluster/health?wait_for_status=yellow&timeout=2s" >/dev/null 2>&1
}

svc_stop() {
    if rt_exists "$OPENSEARCH_CONTAINER"; then
        log "opensearch: removing ${OPENSEARCH_CONTAINER}"
        rt rm -f "$OPENSEARCH_CONTAINER" >/dev/null || true
    fi
}

svc_params() {
    printf 'os_host=%s\n' "$OPENSEARCH_HOST"
    printf 'os_port=%s\n' "$OPENSEARCH_PORT"
    printf 'os_endpoint=http://%s:%s\n' "$OPENSEARCH_HOST" "$OPENSEARCH_PORT"
}
