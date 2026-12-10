#!/usr/bin/env bash
#
# Remove modular E2E service containers.
#
# Usage: ./e2e/stop-service.sh [svc1[,svc2] ...]

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd -P)"
# shellcheck source=lib/common.sh
. "${SCRIPT_DIR}/lib/common.sh"
# shellcheck source=lib/runtime.sh
. "${SCRIPT_DIR}/lib/runtime.sh"
# shellcheck source=lib/service.sh
. "${SCRIPT_DIR}/lib/service.sh"

SERVICES=()

if [ $# -eq 0 ]; then
    for d in "${E2E_DIR}"/services/*/; do
        [ -d "$d" ] || continue
        SERVICES[${#SERVICES[@]}]="$(basename "${d%/}")"
    done
else
    while [ $# -gt 0 ]; do
        case "$1" in
            -h|--help)
                cat <<'EOF'
Usage: stop-service.sh [service[,service] ...]

Stops and removes the named E2E service containers (default: all defined services).
EOF
                exit 0
                ;;
            *)
                for s in $(printf '%s' "$1" | tr ',' ' '); do
                    [ -n "$s" ] && SERVICES[${#SERVICES[@]}]="$s"
                done
                shift
                ;;
        esac
    done
fi

[ ${#SERVICES[@]} -gt 0 ] || exit 0

if ! rt_usable docker && ! rt_usable container; then
    warn "no container runtime running; nothing to stop"
    exit 0
fi

rt_detect
for svc in "${SERVICES[@]}"; do
    service_load "$svc"
    svc_stop
done
