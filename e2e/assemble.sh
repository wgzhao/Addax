#!/usr/bin/env bash
#
# Assemble a minimal Addax distribution containing only core, shared libs, and
# the plugins needed by the selected E2E cases. This avoids building all 68
# plugins when running targeted plugin E2E tests.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd -P)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd -P)"
# shellcheck source=lib/common.sh
. "${SCRIPT_DIR}/lib/common.sh"

usage() {
    cat <<'EOF'
Usage: assemble.sh [options]

Options:
  --cases <list>    comma or space separated case names/globs under e2e/cases/
  --plugins <list>  comma or space separated plugin names (e.g. duckdbreader,txtfilewriter)
  --tier <tier>     when neither --cases nor --plugins is given, collect plugins from
                    cases matching tier: core, plugin, or all (default: all)
  --out <dir>       output ADDAX_HOME directory (default: target/addax-e2e-min)
  --skip-build      assemble from existing target/ directories without running mvn
  -h, --help        this message
EOF
}

CASES_ARG=""
PLUGINS_ARG=""
TIER_ARG="all"
OUT_DIR="${ROOT_DIR}/target/addax-e2e-min"
SKIP_BUILD=0

while [ $# -gt 0 ]; do
    case "$1" in
        --cases) CASES_ARG="${CASES_ARG}${CASES_ARG:+ }$2"; shift 2 ;;
        --plugins) PLUGINS_ARG="${PLUGINS_ARG}${PLUGINS_ARG:+ }$2"; shift 2 ;;
        --tier) TIER_ARG="$2"; shift 2 ;;
        --out) OUT_DIR="$2"; shift 2 ;;
        --skip-build) SKIP_BUILD=1; shift ;;
        -h|--help) usage; exit 0 ;;
        *) die "unknown option: $1 (try --help)" ;;
    esac
done

case "$TIER_ARG" in
    core|plugin|all) ;;
    *) die "unknown --tier value: $TIER_ARG (expected core, plugin, or all)" ;;
esac

require_commands python3 awk
if [ "$SKIP_BUILD" -eq 0 ]; then
    require_commands mvn
fi

VERSION="$(awk -F'[<>]' '/<version>/ {print $3; exit}' "${ROOT_DIR}/pom.xml")"
[ -n "$VERSION" ] || die "cannot determine project version from ${ROOT_DIR}/pom.xml"

PLUGIN_MODULES_RAW="$(python3 - "$ROOT_DIR" "$CASES_ARG" "$PLUGINS_ARG" "$TIER_ARG" <<'PY'
import fnmatch
import glob
import json
import os
import re
import sys

root_dir, cases_arg, plugins_arg, tier_arg = sys.argv[1:5]
cases_root = os.path.join(root_dir, "e2e", "cases")

def split_tokens(s):
    return [t for t in re.split(r"[\s,]+", s.strip()) if t]

def read_case_env(case_dir):
    env = {}
    env_path = os.path.join(case_dir, "case.env")
    if not os.path.isfile(env_path):
        return env
    with open(env_path, encoding="utf-8") as fh:
        for raw in fh:
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k = k.strip()
            v = v.strip()
            if len(v) >= 2 and ((v[0] == '"' and v[-1] == '"') or (v[0] == "'" and v[-1] == "'")):
                v = v[1:-1]
            env[k] = v
    return env

def plugins_from_case(case_dir):
    found = []
    env = read_case_env(case_dir)
    for key in ("PLUGINS", "EXTRA_PLUGINS"):
        found.extend(split_tokens(env.get(key, "")))
    for job_path in sorted(glob.glob(os.path.join(case_dir, "job*.json"))):
        with open(job_path, encoding="utf-8") as fh:
            data = json.load(fh)
        content = data.get("job", {}).get("content", [])
        if isinstance(content, dict):
            content = [content]
        for entry in content:
            for side in ("reader", "writer"):
                name = entry.get(side, {}).get("name")
                if name:
                    found.append(name)
    return found

case_globs = split_tokens(cases_arg)
explicit_plugins = split_tokens(plugins_arg)

selected_plugins = []
if case_globs or not explicit_plugins:
    for entry in sorted(os.listdir(cases_root)):
        case_dir = os.path.join(cases_root, entry)
        if not os.path.isdir(case_dir):
            continue
        if case_globs:
            if not any(fnmatch.fnmatchcase(entry, g) for g in case_globs):
                continue
        else:
            tier = read_case_env(case_dir).get("TIER", "") or "core"
            if tier_arg != "all" and tier != tier_arg:
                continue
        selected_plugins.extend(plugins_from_case(case_dir))

selected_plugins.extend(explicit_plugins)

modules = []
seen = set()
for name in selected_plugins:
    if name in seen:
        continue
    seen.add(name)
    if os.path.isdir(os.path.join(root_dir, "plugin", "reader", name)):
        modules.append(f"plugin/reader/{name}")
    elif os.path.isdir(os.path.join(root_dir, "plugin", "writer", name)):
        modules.append(f"plugin/writer/{name}")
    else:
        sys.stderr.write(f"ERROR: unknown plugin '{name}' (not found under plugin/reader or plugin/writer)\n")
        sys.exit(1)

if not modules:
    sys.stderr.write("ERROR: no plugins resolved for assembly\n")
    sys.exit(1)

for m in modules:
    print(m)
PY
)"

PLUGIN_MODULES=()
while IFS= read -r m; do
    [ -n "$m" ] || continue
    PLUGIN_MODULES[${#PLUGIN_MODULES[@]}]="$m"
done <<EOF
$PLUGIN_MODULES_RAW
EOF

[ ${#PLUGIN_MODULES[@]} -gt 0 ] || die "no plugins resolved for assembly"

MODULE_LIST="core,lib/addax-rdbms,lib/addax-storage"
for m in "${PLUGIN_MODULES[@]}"; do
    MODULE_LIST="${MODULE_LIST},${m}"
done

log "Assembling minimal Addax ${VERSION} distribution"
log "  out:     ${OUT_DIR}"
log "  plugins: ${PLUGIN_MODULES[*]}"

if [ "$SKIP_BUILD" -eq 0 ]; then
    (
        cd "$ROOT_DIR"
        mvn -B -V -T 1C \
            -DskipTests -Dmaven.javadoc.skip=true -Dmaven.source.skip=true -Dgpg.skip=true \
            -pl "$MODULE_LIST" -am package
    )
fi

CORE_STAGE="${ROOT_DIR}/core/target/addax-core-${VERSION}"
RDBMS_STAGE="${ROOT_DIR}/lib/addax-rdbms/target/addax-rdbms-${VERSION}/lib"
STORAGE_STAGE="${ROOT_DIR}/lib/addax-storage/target/addax-storage-${VERSION}/lib"

[ -d "$CORE_STAGE" ] || die "missing staged core directory: $CORE_STAGE"
[ -d "$RDBMS_STAGE" ] || die "missing staged addax-rdbms directory: $RDBMS_STAGE"
[ -d "$STORAGE_STAGE" ] || die "missing staged addax-storage directory: $STORAGE_STAGE"

rm -rf "$OUT_DIR"
mkdir -p "${OUT_DIR}/lib" "${OUT_DIR}/plugin/reader" "${OUT_DIR}/plugin/writer"

cp -R "${CORE_STAGE}/." "${OUT_DIR}/"
cp -R "${RDBMS_STAGE}/." "${OUT_DIR}/lib/"
cp -R "${STORAGE_STAGE}/." "${OUT_DIR}/lib/"

for m in "${PLUGIN_MODULES[@]}"; do
    plugin_name="$(basename "$m")"
    plugin_stage="${ROOT_DIR}/${m}/target/${plugin_name}-${VERSION}"
    [ -d "$plugin_stage" ] || die "missing staged plugin directory: $plugin_stage"
    cp -R "${plugin_stage}/." "${OUT_DIR}/"
done

chmod +x "${OUT_DIR}/bin/addax.sh"

log "ADDAX_HOME=${OUT_DIR}"
