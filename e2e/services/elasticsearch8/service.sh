# shellcheck shell=bash
# Elasticsearch 8.x service definition for on-demand Tier 1 E2E cases.

ES8_IMAGE="${ES8_IMAGE:-docker.elastic.co/elasticsearch/elasticsearch:8.17.4}"
ES8_CONTAINER="${ES8_CONTAINER:-addax-e2e-elasticsearch8}"
ES8_HOST="${ES8_HOST:-127.0.0.1}"
ES8_PORT="${ES8_PORT:-19202}"

svc_container() {
    printf '%s' "$ES8_CONTAINER"
}

svc_image() {
    printf '%s' "$ES8_IMAGE"
}

svc_apply_endpoint() {
    [ "${E2E_RUNTIME:-}" = container ] || return 0
    if [ "${ES8_HOST}" = '127.0.0.1' ]; then
        local ip
        ip="$(rt_container_ip "$ES8_CONTAINER" || true)"
        if [ -n "$ip" ]; then
            export ES8_HOST="$ip"
            export ES8_PORT=9200
        fi
    fi
}

svc_start() {
    if rt_is_running "$ES8_CONTAINER"; then
        log "elasticsearch8: container ${ES8_CONTAINER} already running"
    elif rt_exists "$ES8_CONTAINER"; then
        log "elasticsearch8: starting existing container ${ES8_CONTAINER}"
        rt start "$ES8_CONTAINER" >/dev/null
    else
        log "elasticsearch8: creating container ${ES8_CONTAINER} from ${ES8_IMAGE}"
        # shellcheck disable=SC2046
        rt run -d --name "$ES8_CONTAINER" \
            -e discovery.type=single-node \
            -e xpack.security.enabled=false \
            -e xpack.security.http.ssl.enabled=false \
            -e "ES_JAVA_OPTS=-Xms512m -Xmx512m" \
            $(rt_publish_port "$ES8_HOST" "$ES8_PORT" 9200) \
            "$ES8_IMAGE" >/dev/null
    fi
}

svc_ready() {
    curl -fsS --noproxy '*' \
        "http://${ES8_HOST}:${ES8_PORT}/_cluster/health?wait_for_status=yellow&timeout=2s" >/dev/null 2>&1
}

svc_stop() {
    if rt_exists "$ES8_CONTAINER"; then
        log "elasticsearch8: removing ${ES8_CONTAINER}"
        rt rm -f "$ES8_CONTAINER" >/dev/null || true
    fi
}

svc_params() {
    printf 'es8_host=%s\n' "$ES8_HOST"
    printf 'es8_port=%s\n' "$ES8_PORT"
    printf 'es8_endpoint=http://%s:%s\n' "$ES8_HOST" "$ES8_PORT"
}
