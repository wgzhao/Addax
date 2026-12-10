# shellcheck shell=bash
# MongoDB service definition for on-demand Tier 1 E2E cases.

MONGO_IMAGE="${MONGO_IMAGE:-mongo:7.0}"
MONGO_CONTAINER="${MONGO_CONTAINER:-addax-e2e-mongodb}"
MONGO_HOST="${MONGO_HOST:-127.0.0.1}"
MONGO_PORT="${MONGO_PORT:-27117}"
MONGO_USER="${MONGO_USER:-addax}"
MONGO_PASSWORD="${MONGO_PASSWORD:-addax_pw}"
MONGO_DB="${MONGO_DB:-addax_e2e}"
MONGO_AUTH_DB="${MONGO_AUTH_DB:-admin}"

svc_container() {
    printf '%s' "$MONGO_CONTAINER"
}

svc_image() {
    printf '%s' "$MONGO_IMAGE"
}

svc_apply_endpoint() {
    [ "${E2E_RUNTIME:-}" = container ] || return 0
    if [ "${MONGO_HOST}" = '127.0.0.1' ]; then
        local ip
        ip="$(rt_container_ip "$MONGO_CONTAINER" || true)"
        if [ -n "$ip" ]; then
            export MONGO_HOST="$ip"
            export MONGO_PORT=27017
        fi
    fi
}

svc_start() {
    if rt_is_running "$MONGO_CONTAINER"; then
        log "mongodb: container ${MONGO_CONTAINER} already running"
    elif rt_exists "$MONGO_CONTAINER"; then
        log "mongodb: starting existing container ${MONGO_CONTAINER}"
        rt start "$MONGO_CONTAINER" >/dev/null
    else
        log "mongodb: creating container ${MONGO_CONTAINER} from ${MONGO_IMAGE}"
        # shellcheck disable=SC2046
        rt run -d --name "$MONGO_CONTAINER" \
            -e MONGO_INITDB_ROOT_USERNAME="$MONGO_USER" \
            -e MONGO_INITDB_ROOT_PASSWORD="$MONGO_PASSWORD" \
            $(rt_publish_port "$MONGO_HOST" "$MONGO_PORT" 27017) \
            "$MONGO_IMAGE" >/dev/null
    fi
}

svc_ready() {
    rt exec "$MONGO_CONTAINER" mongosh --quiet \
        -u "$MONGO_USER" -p "$MONGO_PASSWORD" --authenticationDatabase "$MONGO_AUTH_DB" \
        --eval 'db.adminCommand("ping").ok' </dev/null 2>/dev/null | grep -q '^1$'
}

svc_stop() {
    if rt_exists "$MONGO_CONTAINER"; then
        log "mongodb: removing ${MONGO_CONTAINER}"
        rt rm -f "$MONGO_CONTAINER" >/dev/null || true
    fi
}

svc_params() {
    printf 'mongo_host=%s\n' "$MONGO_HOST"
    printf 'mongo_port=%s\n' "$MONGO_PORT"
    printf 'mongo_address=%s:%s\n' "$MONGO_HOST" "$MONGO_PORT"
    printf 'mongo_user=%s\n' "$MONGO_USER"
    printf 'mongo_password=%s\n' "$MONGO_PASSWORD"
    printf 'mongo_db=%s\n' "$MONGO_DB"
    printf 'mongo_auth_db=%s\n' "$MONGO_AUTH_DB"
}
