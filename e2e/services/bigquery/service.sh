# shellcheck shell=bash
# BigQuery Emulator (goccy/bigquery-emulator) service definition for Tier 1 E2E cases.

BIGQUERY_IMAGE="${BIGQUERY_IMAGE:-ghcr.io/goccy/bigquery-emulator:0.8.1}"
BIGQUERY_CONTAINER="${BIGQUERY_CONTAINER:-addax-e2e-bigquery}"
BIGQUERY_HOST="${BIGQUERY_HOST:-127.0.0.1}"
BIGQUERY_PORT="${BIGQUERY_PORT:-19050}"
BIGQUERY_GRPC_PORT="${BIGQUERY_GRPC_PORT:-19060}"
BIGQUERY_PROJECT="${BIGQUERY_PROJECT:-addax_e2e}"
BIGQUERY_DATASET="${BIGQUERY_DATASET:-e2e_ds}"

svc_container() {
    printf '%s' "$BIGQUERY_CONTAINER"
}

svc_image() {
    printf '%s' "$BIGQUERY_IMAGE"
}

svc_apply_endpoint() {
    [ "${E2E_RUNTIME:-}" = container ] || return 0
    if [ "${BIGQUERY_HOST}" = '127.0.0.1' ]; then
        local ip
        ip="$(rt_container_ip "$BIGQUERY_CONTAINER" || true)"
        if [ -n "$ip" ]; then
            export BIGQUERY_HOST="$ip"
        fi
    fi
}

svc_start() {
    if rt_is_running "$BIGQUERY_CONTAINER"; then
        log "bigquery: container ${BIGQUERY_CONTAINER} already running"
    elif rt_exists "$BIGQUERY_CONTAINER"; then
        log "bigquery: starting existing container ${BIGQUERY_CONTAINER}"
        rt start "$BIGQUERY_CONTAINER" >/dev/null
    else
        log "bigquery: creating container ${BIGQUERY_CONTAINER} from ${BIGQUERY_IMAGE}"
        # Bind IPv4 0.0.0.0 and match the container port to the published host port:
        # goccy/bigquery-emulator 0.8.1 builds resumable upload Location headers directly
        # from httpServer.Addr (defaulting to [::]:port), which fails with Connection refused
        # when Docker only publishes the IPv4 127.0.0.1 host port.
        # shellcheck disable=SC2046
        rt run -d --name "$BIGQUERY_CONTAINER" \
            $(rt_publish_port "$BIGQUERY_HOST" "$BIGQUERY_PORT" "$BIGQUERY_PORT") \
            $(rt_publish_port "$BIGQUERY_HOST" "$BIGQUERY_GRPC_PORT" "$BIGQUERY_GRPC_PORT") \
            "$BIGQUERY_IMAGE" \
            --host=0.0.0.0 \
            --project="$BIGQUERY_PROJECT" \
            --port="$BIGQUERY_PORT" \
            --grpc-port="$BIGQUERY_GRPC_PORT" >/dev/null
    fi
}

svc_ready() {
    curl -fsS --noproxy '*' \
        "http://${BIGQUERY_HOST}:${BIGQUERY_PORT}/bigquery/v2/projects/${BIGQUERY_PROJECT}/datasets" \
        >/dev/null 2>&1
}

svc_stop() {
    if rt_exists "$BIGQUERY_CONTAINER"; then
        log "bigquery: removing ${BIGQUERY_CONTAINER}"
        rt rm -f "$BIGQUERY_CONTAINER" >/dev/null || true
    fi
}

svc_params() {
    printf 'bigquery_host=%s\n' "$BIGQUERY_HOST"
    printf 'bigquery_port=%s\n' "$BIGQUERY_PORT"
    printf 'bigquery_endpoint=http://%s:%s\n' "$BIGQUERY_HOST" "$BIGQUERY_PORT"
    printf 'bigquery_project=%s\n' "$BIGQUERY_PROJECT"
    printf 'bigquery_dataset=%s\n' "$BIGQUERY_DATASET"
}
