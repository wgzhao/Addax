#!/usr/bin/env bash
#
# Start one or more modular E2E service containers and wait until ready.
#
# Usage: ./e2e/start-service.sh [--timeout seconds] <svc1[,svc2] ...>

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd -P)"
# shellcheck source=lib/common.sh
. "${SCRIPT_DIR}/lib/common.sh"
# shellcheck source=lib/runtime.sh
. "${SCRIPT_DIR}/lib/runtime.sh"
# shellcheck source=lib/service.sh
. "${SCRIPT_DIR}/lib/service.sh"

WAIT_TIMEOUT=180
SERVICES=()

usage() {
    cat <<'EOF'
Usage: start-service.sh [--timeout seconds] <service[,service] ...>

Starts the named E2E service containers (e.g. clickhouse, mongodb, elasticsearch, sftp, s3)
and waits until each passes its readiness probe.
EOF
}

while [ $# -gt 0 ]; do
    case "$1" in
        --timeout) WAIT_TIMEOUT="$2"; shift 2 ;;
        -h|--help) usage; exit 0 ;;
        -*) die "unknown option: $1 (try --help)" ;;
        *)
            for s in $(printf '%s' "$1" | tr ',' ' '); do
                [ -n "$s" ] && SERVICES[${#SERVICES[@]}]="$s"
            done
            shift
            ;;
    esac
done

[ ${#SERVICES[@]} -gt 0 ] || die "specify at least one service (try --help)"

rt_detect
log "container runtime: $E2E_RUNTIME"

for svc in "${SERVICES[@]}"; do
    service_load "$svc"
    svc_start
    container="$(svc_container)"
    rt_is_running "$container" ||
        die "$svc: container ${container} is not running after start"
    svc_apply_endpoint
    service_wait "$svc" "$WAIT_TIMEOUT" || die "$svc is not ready"
done

log "services ready: ${SERVICES[*]}"
