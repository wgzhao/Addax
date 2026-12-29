#!/usr/bin/env bash
#
# Assemble a runnable Addax Go distribution directory under --out:
#   <out>/
#     bin/addax
#     conf/core.json
#     job/job.json

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd -P)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd -P)"
# shellcheck source=lib/common.sh
. "${SCRIPT_DIR}/lib/common.sh"

usage() {
    cat <<'EOF'
Usage: assemble.sh [options]

Options:
  --out <dir>       output ADDAX_HOME directory (default: target/addax-go-e2e)
  --skip-build      reuse existing bin/addax instead of running go build
  --tags <tags>     optional Go build tags (e.g. bigquery; default: $GO_BUILD_TAGS)
  --cases <list>    accepted for CLI compatibility (all built-in plugins are compiled in)
  --plugins <list>  accepted for CLI compatibility
  --tier <tier>     accepted for CLI compatibility
  -h, --help        this message
EOF
}

OUT_DIR="${ROOT_DIR}/target/addax-go-e2e"
SKIP_BUILD=0
BUILD_TAGS="${GO_BUILD_TAGS:-}"

while [ $# -gt 0 ]; do
    case "$1" in
        --out) OUT_DIR="$2"; shift 2 ;;
        --skip-build) SKIP_BUILD=1; shift ;;
        --tags) BUILD_TAGS="$2"; shift 2 ;;
        --cases|--plugins|--tier) shift 2 ;;
        -h|--help) usage; exit 0 ;;
        *) die "unknown option: $1 (try --help)" ;;
    esac
done

mkdir -p "${OUT_DIR}/bin" "${OUT_DIR}/conf" "${OUT_DIR}/job"

if [ "$SKIP_BUILD" -eq 1 ]; then
    [ -x "${ROOT_DIR}/bin/addax" ] || die "missing prebuilt binary: ${ROOT_DIR}/bin/addax"
    cp "${ROOT_DIR}/bin/addax" "${OUT_DIR}/bin/addax"
else
    GO_BIN="${GO_BIN:-$(command -v go || true)}"
    if [ -z "$GO_BIN" ] && [ -x /usr/local/go/bin/go ]; then
        GO_BIN=/usr/local/go/bin/go
    fi
    [ -n "$GO_BIN" ] || die "go toolchain not found in PATH"
    log "Building Addax Go binary into ${OUT_DIR}/bin/addax"
    (
        cd "$ROOT_DIR"
        if [ -n "$BUILD_TAGS" ]; then
            "$GO_BIN" build -tags "$BUILD_TAGS" -o "${OUT_DIR}/bin/addax" ./cmd/addax
        else
            "$GO_BIN" build -o "${OUT_DIR}/bin/addax" ./cmd/addax
        fi
    )
fi

chmod +x "${OUT_DIR}/bin/addax"
if [ -f "${ROOT_DIR}/scripts/addax.sh" ]; then
    cp "${ROOT_DIR}/scripts/addax.sh" "${OUT_DIR}/bin/addax.sh"
    chmod +x "${OUT_DIR}/bin/addax.sh"
fi
[ -f "${ROOT_DIR}/conf/core.json" ] && cp "${ROOT_DIR}/conf/core.json" "${OUT_DIR}/conf/core.json"
[ -f "${ROOT_DIR}/job/job.json" ] && cp "${ROOT_DIR}/job/job.json" "${OUT_DIR}/job/job.json"

log "ADDAX_HOME=${OUT_DIR}"
