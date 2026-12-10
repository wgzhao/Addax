# shellcheck shell=bash
# S3 (RustFS) service definition for on-demand Tier 1 E2E cases.

S3_IMAGE="${S3_IMAGE:-rustfs/rustfs:1.0.7}"
S3_CONTAINER="${S3_CONTAINER:-addax-e2e-s3}"
S3_HOST="${S3_HOST:-127.0.0.1}"
S3_PORT="${S3_PORT:-19000}"
S3_ACCESS_ID="${S3_ACCESS_ID:-addaxe2e}"
S3_ACCESS_KEY="${S3_ACCESS_KEY:-addaxe2epw}"
S3_REGION="${S3_REGION:-us-east-1}"
S3_BUCKET="${S3_BUCKET:-addax-e2e-s3}"

svc_container() {
    printf '%s' "$S3_CONTAINER"
}

svc_image() {
    printf '%s' "$S3_IMAGE"
}

svc_apply_endpoint() {
    [ "${E2E_RUNTIME:-}" = container ] || return 0
    if [ "${S3_HOST}" = '127.0.0.1' ]; then
        local ip
        ip="$(rt_container_ip "$S3_CONTAINER" || true)"
        if [ -n "$ip" ]; then
            export S3_HOST="$ip"
            export S3_PORT=9000
        fi
    fi
}

svc_start() {
    if rt_is_running "$S3_CONTAINER"; then
        log "s3: container ${S3_CONTAINER} already running"
    elif rt_exists "$S3_CONTAINER"; then
        log "s3: starting existing container ${S3_CONTAINER}"
        rt start "$S3_CONTAINER" >/dev/null
    else
        log "s3: creating container ${S3_CONTAINER} from ${S3_IMAGE}"
        # shellcheck disable=SC2046
        rt run -d --name "$S3_CONTAINER" \
            -e RUSTFS_ACCESS_KEY="$S3_ACCESS_ID" \
            -e RUSTFS_SECRET_KEY="$S3_ACCESS_KEY" \
            -e RUSTFS_ADDRESS="0.0.0.0:9000" \
            -e RUSTFS_CONSOLE_ENABLE="false" \
            $(rt_publish_port "$S3_HOST" "$S3_PORT" 9000) \
            "$S3_IMAGE" >/dev/null
    fi
}

svc_ready() {
    curl -fsS --noproxy '*' "http://${S3_HOST}:${S3_PORT}/health/ready" >/dev/null 2>&1
}

svc_stop() {
    if rt_exists "$S3_CONTAINER"; then
        log "s3: removing ${S3_CONTAINER}"
        rt rm -f "$S3_CONTAINER" >/dev/null || true
    fi
}

svc_params() {
    printf 's3_host=%s\n' "$S3_HOST"
    printf 's3_port=%s\n' "$S3_PORT"
    printf 's3_endpoint=http://%s:%s\n' "$S3_HOST" "$S3_PORT"
    printf 's3_access_id=%s\n' "$S3_ACCESS_ID"
    printf 's3_access_key=%s\n' "$S3_ACCESS_KEY"
    printf 's3_region=%s\n' "$S3_REGION"
    printf 's3_bucket=%s\n' "$S3_BUCKET"
}
