#!/usr/bin/env bash
#
# Addax plugin E2E runner.
#
# Drives the packaged distribution (bin/addax.sh + the plugin/ tree) against
# throwaway databases, using the same job config files a user would write.
#
#   ./e2e/run.sh                          # every case
#   ./e2e/run.sh --dbs mysql '040*'       # only cases whose DBS is a subset of the filter
#   ./e2e/run.sh --list                   # what would run
#   ./e2e/run.sh --update-expect '060*'   # rewrite goldens (review the diff!)
#
# Adding a case means adding a directory under cases/ -- nothing here needs editing.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd -P)"
# shellcheck source=lib/common.sh
. "${SCRIPT_DIR}/lib/common.sh"
# shellcheck source=lib/db.sh
. "${SCRIPT_DIR}/lib/db.sh"
# shellcheck source=lib/assert.sh
. "${SCRIPT_DIR}/lib/assert.sh"
# shellcheck source=lib/addax.sh
. "${SCRIPT_DIR}/lib/addax.sh"
# shellcheck source=lib/runtime.sh
. "${SCRIPT_DIR}/lib/runtime.sh"
# shellcheck source=lib/service.sh
. "${SCRIPT_DIR}/lib/service.sh"

usage() {
    cat <<'EOF'
Usage: run.sh [options] [case-glob ...]

Options:
  -d, --dbs <list>      databases available this run (comma or space separated).
                        A case runs only if every database it needs is listed.
                        Default: no filtering -- every case runs.
  -s, --services <list> modular services available this run (comma or space separated).
                        A case runs only if every service it needs is listed.
                        Default: no filtering -- every case runs.
  -t, --tier <tier>     filter cases by tier: core, plugin, or all (default: all)
  -l, --list            list the cases that would run, then exit
      --update-expect   rewrite expect*.txt from actual output (review the diff!)
  -h, --help            this message

Environment:
  ADDAX_HOME           distribution to test (default: newest ../target/addax-*)
  E2E_WORK_DIR         where per-case logs and evidence go
                       (default: ${TMPDIR:-/tmp}/addax-e2e)
  E2E_JOB_TIMEOUT      per-job timeout in seconds, when `timeout` is available
EOF
}

DB_FILTER=""
SERVICE_FILTER=""
TIER_FILTER="all"
LIST_ONLY=0
CASE_GLOBS=()

while [ $# -gt 0 ]; do
    case "$1" in
        -d|--dbs) DB_FILTER="$(printf '%s' "$2" | tr ',' ' ')"; shift 2 ;;
        -s|--services) SERVICE_FILTER="$(printf '%s' "$2" | tr ',' ' ')"; shift 2 ;;
        -t|--tier) TIER_FILTER="$2"; shift 2 ;;
        -l|--list) LIST_ONLY=1; shift ;;
        --update-expect) E2E_UPDATE_EXPECT=1; shift ;;
        -h|--help) usage; exit 0 ;;
        -*) die "unknown option: $1 (try --help)" ;;
        *) CASE_GLOBS[${#CASE_GLOBS[@]}]="$1"; shift ;;
    esac
done
case "$TIER_FILTER" in
    core|plugin|all) ;;
    *) die "unknown --tier value: $TIER_FILTER (expected core, plugin, or all)" ;;
esac
export E2E_UPDATE_EXPECT="${E2E_UPDATE_EXPECT:-0}"

# --- case selection ----------------------------------------------------------

case_matches_glob() { # case_name
    [ ${#CASE_GLOBS[@]} -gt 0 ] || return 0
    local g
    for g in "${CASE_GLOBS[@]}"; do
        # shellcheck disable=SC2254 # glob is intentional
        case "$1" in $g) return 0 ;; esac
    done
    return 1
}

case_dbs_available() { # case_dbs
    [ -n "$DB_FILTER" ] || return 0
    local db
    for db in $1; do
        case " ${DB_FILTER} " in
            *" ${db} "*) ;;
            *) return 1 ;;
        esac
    done
    return 0
}

case_services_available() { # case_services
    [ -n "$SERVICE_FILTER" ] || return 0
    local svc
    for svc in $1; do
        case " ${SERVICE_FILTER} " in
            *" ${svc} "*) ;;
            *) return 1 ;;
        esac
    done
    return 0
}

case_matches_tier() { # case_dir
    [ "$TIER_FILTER" = "all" ] && return 0
    local tier
    tier="$(read_case_env "$1" TIER)"
    [ -n "$tier" ] || tier="core"
    [ "$tier" = "$TIER_FILTER" ]
}

select_cases() { # prints one case directory per line
    local dir name dbs svcs
    for dir in "${E2E_CASES_DIR}"/*/; do
        [ -d "$dir" ] || continue
        dir="${dir%/}"
        name="$(basename "$dir")"
        case_matches_glob "$name" || continue
        case_matches_tier "$dir" || continue
        dbs="$(read_case_env "$dir" DBS)"
        case_dbs_available "$dbs" || continue
        svcs="$(read_case_env "$dir" SERVICES)"
        case_services_available "$svcs" || continue
        printf '%s\n' "$dir"
    done
}

# Whether any case of the selection asks for a database or service, which decides if a
# container runtime is needed at all.
selected_cases_need_db() { # case_list_file
    local dir
    while IFS= read -r dir; do
        [ -n "$(read_case_env "$dir" DBS)" ] && return 0
    done <"$1"
    return 1
}

selected_cases_need_services() { # case_list_file
    local dir
    while IFS= read -r dir; do
        [ -n "$(read_case_env "$dir" SERVICES)" ] && return 0
    done <"$1"
    return 1
}

collect_selected_services() { # case_list_file -> space-separated unique service list
    local dir svcs s seen=" " out=""
    while IFS= read -r dir; do
        svcs="$(read_case_env "$dir" SERVICES)"
        for s in $svcs; do
            case "$seen" in
                *" ${s} "*) ;;
                *)
                    seen="${seen}${s} "
                    out="${out}${out:+ }${s}"
                    ;;
            esac
        done
    done <"$1"
    printf '%s' "$out"
}

# --- running one case --------------------------------------------------------

verify_case() { # case_dir
    local case_dir="$1" f db golden actual found=0

    if [ -f "$case_dir/verify.sh" ]; then
        ( . "$case_dir/verify.sh" ) || die "verify.sh failed"
        return 0
    fi

    for f in "$case_dir"/verify.*.sql; do
        [ -e "$f" ] || continue
        found=1
        db="$(basename "$f" .sql | sed -e 's/^verify\.//')"
        db_container "$db" >/dev/null || die "verify.$db.sql names an unknown database"

        golden="$case_dir/expect.$db.txt"
        [ -f "$golden" ] || golden="$case_dir/expect.txt"
        [ -f "$golden" ] || die "no golden file for verify.$db.sql (expected expect.$db.txt or expect.txt)"

        actual="$E2E_CASE_WORK/actual/verify.$db.txt"
        db_query_normalized "$db" "$(cat "$f")" >"$actual"

        if [ "$E2E_UPDATE_EXPECT" = 1 ]; then
            cp "$actual" "$golden"
            log "  updated golden: $(basename "$golden")"
        else
            assert_file_matches "$actual" "$golden" \
                || die "verify.$db.sql output does not match $(basename "$golden")"
        fi
    done

    [ "$found" -eq 1 ] || die "case has no verify.sh and no verify.<db>.sql"
    return 0
}

run_case() { # case_dir -- runs in a subshell, so a failure cannot take the suite down
    local case_dir="$1" name db job
    name="$(basename "$case_dir")"

    cleanup_case() {
        if [ -f "$case_dir/teardown.sh" ]; then
            ( . "$case_dir/teardown.sh" ) || warn "teardown.sh failed for $name"
        fi
    }
    trap cleanup_case EXIT

    E2E_CASE_WORK="${E2E_WORK_DIR}/${name}"
    rm -rf "$E2E_CASE_WORK"
    mkdir -p "$E2E_CASE_WORK/logs" "$E2E_CASE_WORK/out" "$E2E_CASE_WORK/actual"
    export E2E_CASE_WORK
    export E2E_CASE_OUT="${E2E_CASE_WORK}/out"
    export CASE_DIR="$case_dir"
    export CASE_NAME="$name"

    [ -f "$case_dir/case.env" ] ||
        die "$case_dir has no case.env. Every case directory needs one (at minimum
DBS=...); a directory without it is not a case."

    cp "$case_dir/case.env" "$E2E_CASE_WORK/case.env"

    # shellcheck source=/dev/null
    . "$case_dir/case.env"
    # declare, not populate: an embedded database (DuckDB, SQLite) is a file the case
    # builds itself, so DBS is legitimately empty and no container is involved
    : "${DBS?case.env must define DBS}"
    SRC_DB="${SRC_DB:-}"
    DST_DB="${DST_DB:-}"
    SERVICES="${SERVICES:-}"
    export DBS SRC_DB DST_DB SERVICES

    log_step "${name}   [DBS=${DBS}${SERVICES:+ SERVICES=${SERVICES}}]"

    for db in $DBS; do
        db_container "$db" >/dev/null || die "case.env lists an unknown database: $db"
        db_reset "$db"
    done

    local svc
    for svc in $SERVICES; do
        service_load "$svc"
        svc_apply_endpoint
    done

    if [ -f "$case_dir/setup.sh" ]; then
        local setup_rc=0
        ( . "$case_dir/setup.sh" ) || setup_rc=$?
        # 77 is how a case says it cannot run here: an optional dependency (the S3 test
        # double, for one) is missing. A missing optional dependency is not a failure of
        # the change under test, so the case is skipped rather than failed.
        [ "$setup_rc" -eq 77 ] && return 77
        [ "$setup_rc" -eq 0 ] || die "setup.sh failed"
    fi

    # Allow setup.sh to export per-case overrides (e.g. a staged ADDAX_HOME or CASE_JVM_ARGS)
    if [ -f "$E2E_CASE_WORK/setup.env" ]; then
        # shellcheck source=/dev/null
        . "$E2E_CASE_WORK/setup.env"
    fi

    build_addax_params
    # Written here rather than at evidence-collection time: ADDAX_PARAMS only exists
    # inside this subshell, and the resolved values are the first thing you need when
    # a job fails (the ${placeholder} substitution happens in memory, never on disk).
    printf 'ADDAX_HOME=%s\nADDAX_PARAMS=%s\n' "$ADDAX_HOME" "$ADDAX_PARAMS" \
        >"$E2E_CASE_WORK/addax-params.txt"

    for job in "$case_dir"/job*.json; do
        [ -e "$job" ] || continue
        run_addax_job "$job" "$E2E_CASE_WORK/logs" || return 1
    done

    verify_case "$case_dir"
}

# --- main --------------------------------------------------------------------

# Listing needs neither a runtime nor a distribution -- it is the one command that
# works before anything has been started or built.
if [ "$LIST_ONLY" = 1 ]; then
    select_cases | while IFS= read -r dir; do
        tier="$(read_case_env "$dir" TIER)"
        [ -n "$tier" ] || tier="core"
        plugins="$(read_case_env "$dir" PLUGINS)"
        svcs="$(read_case_env "$dir" SERVICES)"
        printf '%-34s TIER=%-6s DBS=%-14s %s%s%s\n' "$(basename "$dir")" \
            "$tier" "$(read_case_env "$dir" DBS)" "$(describe_verify "$dir")" \
            "${svcs:+  SERVICES=${svcs}}" \
            "${plugins:+  PLUGINS=${plugins}}"
    done
    exit 0
fi

set -a
# shellcheck source=db.env
. "${SCRIPT_DIR}/db.env"
set +a

ADDAX_HOME="$(resolve_addax_home)" || die "no Addax distribution found.
Build one first:
  mvn -B -T 1C clean package -DskipTests -Dgpg.skip=true
  mvn -B -T 1 package -Pdistribution -DskipTests -Dgpg.skip=true
or point ADDAX_HOME at an existing distribution."
ADDAX_HOME="$(cd "$ADDAX_HOME" && pwd -P)"
export ADDAX_HOME

mkdir -p "$E2E_WORK_DIR"

CASE_LIST_FILE="${E2E_WORK_DIR}/cases.txt"
select_cases >"$CASE_LIST_FILE"

if [ ! -s "$CASE_LIST_FILE" ]; then
    die "no cases selected (globs: ${CASE_GLOBS[*]:-<none>}, dbs: ${DB_FILTER:-<any>})"
fi

# The container runtime is only needed for the cases that ask for a database or service:
# the Tier 0 file and embedded cases run against nothing but the distribution.
need_db=0
need_svc=0
selected_cases_need_db "$CASE_LIST_FILE" && need_db=1
selected_cases_need_services "$CASE_LIST_FILE" && need_svc=1

if [ "$need_db" -eq 1 ] || [ "$need_svc" -eq 1 ]; then
    rt_detect
    if [ "$need_db" -eq 1 ]; then
        # After db.env (which supplies the container names) and before any JDBC URL is
        # built: the container runtime reaches its databases at the container's own
        # address rather than through a published port.
        rt_apply_endpoints

        for db in $DB_FILTER; do
            db_container "$db" >/dev/null || die "--dbs lists an unknown database: $db"
            db_ready "$db" || die "$db is not reachable. Start the databases first:
  ./e2e/start-db.sh --dbs ${DB_FILTER// /,}"
        done
    fi
    if [ "$need_svc" -eq 1 ]; then
        check_services="${SERVICE_FILTER:-$(collect_selected_services "$CASE_LIST_FILE")}"
        for svc in $check_services; do
            service_load "$svc"
            svc_apply_endpoint
            svc_ready || die "$svc is not reachable. Start the service first:
  ./e2e/start-service.sh $svc"
        done
    fi
else
    log "no selected case needs a database or service, the container runtime stays unused"
fi

log "ADDAX_HOME: $ADDAX_HOME"
log "runtime:    ${E2E_RUNTIME:-none}"
log "work dir:   $E2E_WORK_DIR"

# The case list is read from fd 3, not fd 0: anything a case runs (a database client,
# a job reader) may read stdin, and on fd 0 that would truncate the loop after the
# first case with no error anywhere.
while IFS= read -r case_dir <&3; do
    name="$(basename "$case_dir")"
    expected_fail="$(read_case_env "$case_dir" EXPECTED_FAIL)"
    start=$SECONDS
    result=PASS
    rc=0
    ( run_case "$case_dir" ) || rc=$?
    if [ "$rc" -eq 77 ]; then
        result=SKIP
    elif [ "$rc" -ne 0 ]; then
        if [ -n "$expected_fail" ]; then result=XFAIL; else result=FAIL; fi
    elif [ -n "$expected_fail" ]; then
        result=XPASS
    fi
    elapsed=$((SECONDS - start))

    if [ "$result" = SKIP ]; then
        log "  SKIP: a dependency of this case is missing here (see the log above for which one)"
    elif [ "$result" = XFAIL ]; then
        log "  XFAIL (known defect): ${expected_fail}"
    elif [ "$result" = XPASS ]; then
        log "  XPASS: this case is marked EXPECTED_FAIL but passed -- the defect is fixed,"
        log "         remove EXPECTED_FAIL from ${name}/case.env so the fix stays protected."
        gh_error "$name" "expected failure now passes -- remove the EXPECTED_FAIL marker"
    fi

    if [ "$result" = FAIL ]; then
        gh_error "$name" "E2E case failed"
        ( collect_evidence "$name" "$case_dir" ) || warn "could not collect evidence for $name"
    fi
    record_result "$name" "$result" "$elapsed" "$(describe_verify "$case_dir")"
done 3<"$CASE_LIST_FILE"

print_summary
