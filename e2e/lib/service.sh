# shellcheck shell=bash
#
# Modular service loader, readiness polling, and -p parameter emitter.
# Each service lives under e2e/services/<svc>/service.sh and defines:
#   svc_container, svc_image, svc_apply_endpoint, svc_start, svc_ready, svc_stop, svc_params

service_file() { # service_name
    local path="${E2E_DIR}/services/$1/service.sh"
    [ -f "$path" ] || die "unknown E2E service '$1' (missing $path)"
    printf '%s' "$path"
}

service_load() { # service_name
    local path
    path="$(service_file "$1")"
    # shellcheck source=/dev/null
    . "$path"
}

service_wait() { # service_name, timeout_seconds
    local svc="$1"
    local timeout="${2:-180}"
    local waited=0 container
    container="$(svc_container)"
    printf 'waiting for %s' "$svc"
    while [ "$waited" -lt "$timeout" ]; do
        if svc_ready; then
            printf ' ready (%ss)\n' "$waited"
            return 0
        fi
        printf '.'
        sleep 2
        waited=$((waited + 2))
    done
    printf ' TIMEOUT\n'
    printf 'last 50 log lines from %s:\n' "$container" >&2
    rt_logs "$container" 50 >&2 2>&1 || true
    return 1
}

service_append_params() { # service_name
    local svc="$1" lines k v
    lines="$(
        service_load "$svc"
        svc_apply_endpoint
        svc_params
    )"
    while IFS='=' read -r k v || [ -n "${k:-}" ]; do
        [ -n "${k:-}" ] || continue
        append_param "$k" "$v"
    done <<EOF
$lines
EOF
}
