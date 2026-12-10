# shellcheck shell=bash
# Elasticsearch 7.x service definition for on-demand Tier 1 E2E cases.

ES_IMAGE="${ES_IMAGE:-docker.elastic.co/elasticsearch/elasticsearch:7.17.26}"
ES_CONTAINER="${ES_CONTAINER:-addax-e2e-elasticsearch}"
ES_HOST="${ES_HOST:-127.0.0.1}"
ES_PORT="${ES_PORT:-19200}"

svc_container() {
    printf '%s' "$ES_CONTAINER"
}

svc_image() {
    printf '%s' "$ES_IMAGE"
}

svc_apply_endpoint() {
    [ "${E2E_RUNTIME:-}" = container ] || return 0
    if [ "${ES_HOST}" = '127.0.0.1' ]; then
        local ip
        ip="$(rt_container_ip "$ES_CONTAINER" || true)"
        if [ -n "$ip" ]; then
            export ES_HOST="$ip"
            export ES_PORT=9200
        fi
    fi
}

svc_start() {
    if rt_is_running "$ES_CONTAINER"; then
        log "elasticsearch: container ${ES_CONTAINER} already running"
    elif rt_exists "$ES_CONTAINER"; then
        log "elasticsearch: starting existing container ${ES_CONTAINER}"
        rt start "$ES_CONTAINER" >/dev/null
    else
        log "elasticsearch: creating container ${ES_CONTAINER} from ${ES_IMAGE}"
        # shellcheck disable=SC2046
        rt run -d --name "$ES_CONTAINER" \
            -e discovery.type=single-node \
            -e xpack.security.enabled=false \
            -e "ES_JAVA_OPTS=-Xms512m -Xmx512m" \
            $(rt_publish_port "$ES_HOST" "$ES_PORT" 9200) \
            "$ES_IMAGE" >/dev/null
    fi
}

svc_ready() {
    curl -fsS --noproxy '*' \
        "http://${ES_HOST}:${ES_PORT}/_cluster/health?wait_for_status=yellow&timeout=2s" >/dev/null 2>&1
}

svc_stop() {
    if rt_exists "$ES_CONTAINER"; then
        log "elasticsearch: removing ${ES_CONTAINER}"
        rt rm -f "$ES_CONTAINER" >/dev/null || true
    fi
}

svc_params() {
    printf 'es_host=%s\n' "$ES_HOST"
    printf 'es_port=%s\n' "$ES_PORT"
    printf 'es_endpoint=http://%s:%s\n' "$ES_HOST" "$ES_PORT"
}
