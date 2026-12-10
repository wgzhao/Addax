# shellcheck shell=bash
# SFTP service definition for on-demand Tier 1 E2E cases.

SFTP_IMAGE="${SFTP_IMAGE:-atmoz/sftp:alpine}"
SFTP_CONTAINER="${SFTP_CONTAINER:-addax-e2e-sftp}"
SFTP_HOST="${SFTP_HOST:-127.0.0.1}"
SFTP_PORT="${SFTP_PORT:-2222}"
SFTP_USER="${SFTP_USER:-addax}"
SFTP_PASSWORD="${SFTP_PASSWORD:-addax_pw}"

svc_container() {
    printf '%s' "$SFTP_CONTAINER"
}

svc_image() {
    printf '%s' "$SFTP_IMAGE"
}

svc_apply_endpoint() {
    [ "${E2E_RUNTIME:-}" = container ] || return 0
    if [ "${SFTP_HOST}" = '127.0.0.1' ]; then
        local ip
        ip="$(rt_container_ip "$SFTP_CONTAINER" || true)"
        if [ -n "$ip" ]; then
            export SFTP_HOST="$ip"
            export SFTP_PORT=22
        fi
    fi
}

svc_start() {
    if rt_is_running "$SFTP_CONTAINER"; then
        log "sftp: container ${SFTP_CONTAINER} already running"
    elif rt_exists "$SFTP_CONTAINER"; then
        log "sftp: starting existing container ${SFTP_CONTAINER}"
        rt start "$SFTP_CONTAINER" >/dev/null
    else
        log "sftp: creating container ${SFTP_CONTAINER} from ${SFTP_IMAGE}"
        # shellcheck disable=SC2046
        rt run -d --name "$SFTP_CONTAINER" \
            $(rt_publish_port "$SFTP_HOST" "$SFTP_PORT" 22) \
            "$SFTP_IMAGE" \
            "${SFTP_USER}:${SFTP_PASSWORD}:1001:100:upload" >/dev/null
    fi
}

svc_ready() {
    python3 - "$SFTP_HOST" "$SFTP_PORT" >/dev/null 2>&1 <<'PY'
import socket, sys
s = socket.create_connection((sys.argv[1], int(sys.argv[2])), 2)
try:
    banner = s.recv(16)
finally:
    s.close()
sys.exit(0 if banner.startswith(b"SSH-") else 1)
PY
}

svc_stop() {
    if rt_exists "$SFTP_CONTAINER"; then
        log "sftp: removing ${SFTP_CONTAINER}"
        rt rm -f "$SFTP_CONTAINER" >/dev/null || true
    fi
}

svc_params() {
    printf 'sftp_host=%s\n' "$SFTP_HOST"
    printf 'sftp_port=%s\n' "$SFTP_PORT"
    printf 'sftp_user=%s\n' "$SFTP_USER"
    printf 'sftp_password=%s\n' "$SFTP_PASSWORD"
}
