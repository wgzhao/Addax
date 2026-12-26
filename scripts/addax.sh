#!/bin/sh
#
# Thin compatibility wrapper around the Go `addax` binary for schedulers and
# management tools (e.g. addax-admin) that still invoke `bin/addax.sh`.
#
# Translates legacy Java addax.sh flags:
#   -p / --params <args>   forwarded directly to `addax -p` (no shell eval)
#   -v / --version         forwarded to `addax --version`
#   -j / --jvm <opts>      ignored (Go engine has no JVM)
#   -d / --debug           mapped to `addax -L debug`
#   -l / --logdir <dir>    mapped to `addax --log-dir <dir>`
#   -L / --loglevel <lvl>  mapped to `addax -L <lvl>`
#   gen -l [...]           mapped to `addax --list-plugins`
# All other flags and arguments are passed through unchanged to `addax`.

set -eu

SCRIPT_DIR="$(
    cd -- "$(dirname "$0")" >/dev/null 2>&1
    pwd -P
)"
ADDAX_BIN="${SCRIPT_DIR}/addax"

if [ ! -x "$ADDAX_BIN" ]; then
    echo "Error: Go binary not found or not executable at ${ADDAX_BIN}" >&2
    exit 1
fi

TMPDIR_JOB=""
cleanup() {
    if [ -n "$TMPDIR_JOB" ] && [ -d "$TMPDIR_JOB" ]; then
        rm -rf "$TMPDIR_JOB"
    fi
}
trap cleanup EXIT

# Legacy `addax.sh gen -l` lists installed plugins.
if [ "${1:-}" = "gen" ]; then
    shift
    for a in "$@"; do
        case "$a" in
            -l|--list*) exec "$ADDAX_BIN" --list-plugins ;;
        esac
    done
    echo "Note: 'addax.sh gen' template generation is not available in the Go engine; use '--list-plugins' to list built-in plugins." >&2
    exit 1
fi

# Rebuild filtered argv using positional parameters (POSIX-safe, no eval).
set -- "$@" "__ADDAX_END__"
while [ "$1" != "__ADDAX_END__" ]; do
    arg="$1"
    shift
    case "$arg" in
        -j|--jvm)
            # Consume deprecated JVM option and its value.
            if [ "$1" != "__ADDAX_END__" ]; then
                shift
            fi
            ;;
        -j*|--jvm=*)
            ;;
        -l|--logdir)
            if [ "$1" != "__ADDAX_END__" ]; then
                set -- "$@" "--log-dir" "$1"
                shift
            fi
            ;;
        --logdir=*)
            set -- "$@" "--log-dir" "${arg#--logdir=}"
            ;;
        -L|--loglevel)
            if [ "$1" != "__ADDAX_END__" ]; then
                set -- "$@" "-L" "$1"
                shift
            fi
            ;;
        --loglevel=*)
            set -- "$@" "-L" "${arg#--loglevel=}"
            ;;
        -d|--debug)
            set -- "$@" "-L" "debug"
            ;;
        -p|--params)
            if [ "$1" != "__ADDAX_END__" ]; then
                set -- "$@" "-p" "$1"
                shift
            fi
            ;;
        -p*)
            set -- "$@" "-p" "${arg#-p}"
            ;;
        --params=*)
            set -- "$@" "-p" "${arg#--params=}"
            ;;
        http://*|https://*|HTTP://*|HTTPS://*)
            if ! command -v curl >/dev/null 2>&1; then
                echo "Error: curl not found, cannot download remote job file: ${arg}" >&2
                exit 1
            fi
            TMPDIR_JOB="$(mktemp -d "${TMPDIR:-/tmp}/addax.XXXXXX")"
            job_file="${TMPDIR_JOB}/job.json"
            if ! curl -sS -f -o "$job_file" "$arg"; then
                echo "Error: failed to download job file from ${arg}" >&2
                exit 1
            fi
            set -- "$@" "$job_file"
            ;;
        *)
            set -- "$@" "$arg"
            ;;
    esac
done
shift # drop __ADDAX_END__

exec "$ADDAX_BIN" "$@"
