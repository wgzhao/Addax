# shellcheck shell=bash
#
# Locating and driving the Addax Go distribution.
#
# Everything here runs the compiled `bin/addax` binary against real job config
# files and throwaway databases/services.

# ADDAX_HOME resolution: explicit env var wins, then target/addax-go-e2e, then
# repository root if bin/addax has been built locally.
resolve_addax_home() {
    if [ -n "${ADDAX_HOME:-}" ]; then
        if [ ! -x "${ADDAX_HOME}/bin/addax" ]; then
            die "ADDAX_HOME=$ADDAX_HOME does not contain an executable bin/addax"
        fi
        printf '%s' "$ADDAX_HOME"
        return 0
    fi

    local cand
    for cand in "${E2E_DIR}/../target/addax-go-e2e" "${E2E_DIR}/.."; do
        if [ -x "${cand}/bin/addax" ]; then
            printf '%s' "$(cd "$cand" && pwd -P)"
            return 0
        fi
    done

    return 1
}

# Validate parameter values passed via -p. The Go engine parses -p natively
# without invoking a shell, so whitespace/quotes are rejected here only when
# unquoted tokens would split the -p string.
assert_param_safe() { # name, value
    case "$2" in
        *[[:space:]\'\"]*)
            die "whitespace or quote in -p value for '$1': [$2]"
            ;;
    esac
    [ -n "$2" ] || die "empty -p value for '$1' (an undefined \${placeholder} would be left literally in the job file)"
}

ADDAX_PARAMS=""

append_param() { # name, value
    assert_param_safe "$1" "$2"
    ADDAX_PARAMS="${ADDAX_PARAMS}${ADDAX_PARAMS:+ }-D$1=$2"
}

build_addax_params() {
    ADDAX_PARAMS=""
    append_param mysql_host "$MYSQL_HOST"
    append_param mysql_port "$MYSQL_PORT"
    append_param mysql_user "$MYSQL_USER"
    append_param mysql_password "$MYSQL_PASSWORD"
    append_param mysql_db "$MYSQL_DB"
    append_param mysql_jdbc_url "$(db_jdbc_url mysql)"

    append_param postgres_host "$POSTGRES_HOST"
    append_param postgres_port "$POSTGRES_PORT"
    append_param postgres_user "$POSTGRES_USER"
    append_param postgres_password "$POSTGRES_PASSWORD"
    append_param postgres_db "$POSTGRES_DB"
    append_param postgres_jdbc_url "$(db_jdbc_url postgres)"

    append_param e2e_out_dir "$E2E_CASE_OUT"
    append_param e2e_case_work "$E2E_CASE_WORK"

    if [ -n "${SERVICES:-}" ]; then
        local svc
        for svc in $SERVICES; do
            service_append_params "$svc"
        done
    fi

    if [ -f "${E2E_CASE_WORK}/extra.params" ]; then
        local k v
        while IFS='=' read -r k v || [ -n "${k:-}" ]; do
            case "$k" in
                ""|\#*) continue ;;
            esac
            append_param "$k" "$v"
        done <"${E2E_CASE_WORK}/extra.params"
    fi
}

# Run one job file using the Go addax binary.
run_addax_job() { # job_file, log_dir
    local job="$1" logdir="$2"
    local base out rc=0
    base="$(basename "$job" .json)"
    out="$logdir/${base}.console.log"

    local tz="${CASE_TZ:-UTC}"

    log "  addax ${base}  (TZ=${tz})"
    if command -v timeout >/dev/null 2>&1; then
        TZ="$tz" timeout "${E2E_JOB_TIMEOUT:-600}" "$ADDAX_HOME/bin/addax" \
            -p"$ADDAX_PARAMS" "$job" >"$out" 2>&1 || rc=$?
    else
        TZ="$tz" "$ADDAX_HOME/bin/addax" \
            -p"$ADDAX_PARAMS" "$job" >"$out" 2>&1 || rc=$?
    fi

    if [ "$rc" -ne 0 ]; then
        printf 'ERROR: job %s failed with exit code %s. Last 40 lines of %s:\n' \
            "$base" "$rc" "$out" >&2
        tail -40 "$out" >&2
        return 1
    fi
    return 0
}

# Collect case artifacts and logs on failure for debugging.
collect_evidence() { # case_name, case_dir
    local case_name="$1"
    local case_dir="$2"
    local work="$E2E_WORK_DIR/$case_name"
    local dest="$work/evidence"
    mkdir -p "$dest"

    cp "$case_dir"/case.env "$case_dir"/job*.json "$dest/" 2>/dev/null || true
    cp "$case_dir"/setup.sh "$case_dir"/teardown.sh "$case_dir"/verify.sh \
        "$case_dir"/verify.*.sql "$case_dir"/expect*.txt "$dest/" 2>/dev/null || true
    [ -f "$work/extra.params" ] && cp "$work/extra.params" "$dest/" 2>/dev/null || true
    cp -R "$work/logs" "$dest/" 2>/dev/null || true
    cp -R "$work/actual" "$dest/" 2>/dev/null || true

    log "  evidence: $dest"
}
