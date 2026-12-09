#!/bin/bash
#
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing,
#  software distributed under the License is distributed on an
#  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
#  KIND, either express or implied.  See the License for the
#  specific language governing permissions and limitations
#  under the License.
#

# Install or upgrade Addax plugins directly from Maven HTTP repositories
# using the dependency manifest embedded in plugin jars (Addax >= 6.4.2),
# without requiring Maven to be installed on the host.

set -u
set -o pipefail

SCRIPT_PATH="$({
    cd -- "$(dirname "$0")" >/dev/null 2>&1
    pwd -P
})"

ADDAX_HOME="$(dirname "$SCRIPT_PATH")"
MIN_SUPPORTED_VERSION="6.4.2"
MANIFEST_ENTRY="META-INF/addax-deps.txt"

VERSION=""
OFFLINE=0
FORCE=0
VERIFY=1
JOBS=4
USER_REPOS=()
REPOS=()

JAR_CMD=""
UNZIP_CMD=""
SHA1_TOOL=""
SHA256_TOOL=""

PLUGINS=()
INSTALLED=0
SKIPPED=0
FAILED=0
FAILED_LIST=""

STAGE_DIR=""
TMP_DIR=""
LOCK_DIR=""
LOCK_OWNED=0
REPLACE_TARGET=""
REPLACE_BACKUP=""
ACTIVE_PIDS=()

err() {
    printf '%s\n' "$*" >&2
}

warn() {
    printf 'Warning: %s\n' "$*" >&2
}

usage() {
    cat <<EOF
Usage: $0 [options] <plugin1 plugin2 ...>

Install or upgrade Addax plugins over HTTP without Maven.
Supported versions: Addax >= ${MIN_SUPPORTED_VERSION} (requires embedded ${MANIFEST_ENTRY}).
For Addax versions earlier than ${MIN_SUPPORTED_VERSION}, use the legacy Maven installer:
  ${SCRIPT_PATH}/install_plugins_mvn.sh

Options:
  -v, --version <ver>  Plugin version (default: detected from the addax-core jar)
  -r, --repo <url>     Maven repository base URL (repeatable; overrides default repos)
                       Can also be set via ADDAX_MAVEN_REPO (comma or space separated)
  -o, --offline        Install from local caches only (~/.m2, .cache/repo, shared/)
  -f, --force          Reinstall even when the same version is already installed
  -j, --jobs <N>       Max parallel dependency downloads (default: ${JOBS})
  --no-verify          Skip SHA-256/SHA-1 checksum verification
  -h, --help           Show this help

Environment:
  ADDAX_MAVEN_REPO         Override repository URL(s)
  ADDAX_DUCKDB_CLASSIFIER  Override DuckDB native classifier (e.g. linux_amd64_musl)

Examples:
  $0 mysqlreader mysqlwriter
  $0 -v ${MIN_SUPPORTED_VERSION} hdfswriter
  $0 -r https://maven.aliyun.com/repository/public mysqlreader
EOF
}

help() {
    usage
    exit 0
}

usage_error() {
    err "Error: $*"
    usage >&2
    exit 1
}

command_exists() {
    command -v "$1" >/dev/null 2>&1
}

create_tmpdir() {
    if command_exists mktemp; then
        mktemp -d 2>/dev/null && return 0
        mktemp -d -t addax-plugin 2>/dev/null && return 0
    fi
    return 1
}

trim_whitespace() {
    local s="$1"
    s="${s%$'\r'}"
    s="${s#"${s%%[![:space:]]*}"}"
    s="${s%"${s##*[![:space:]]}"}"
    printf '%s' "$s"
}

is_version_supported() {
    local ver="$1"
    local min_ver="$MIN_SUPPORTED_VERSION"
    local base="${ver%%-*}"
    local v1 v2 v3 m1 m2 m3

    IFS='.' read -r v1 v2 v3 _ <<EOF
$base
EOF
    IFS='.' read -r m1 m2 m3 _ <<EOF
$min_ver
EOF

    case "${v1:-}:${v2:-}:${v3:-}" in
        ''|*[!0-9:]*)
            # Unrecognized version format; let manifest inspection decide.
            return 0
            ;;
    esac
    if [ -z "${v1:-}" ] || [ -z "${v2:-}" ] || [ -z "${v3:-}" ]; then
        return 0
    fi

    if [ "$v1" -gt "$m1" ]; then
        return 0
    elif [ "$v1" -lt "$m1" ]; then
        return 1
    fi
    if [ "$v2" -gt "$m2" ]; then
        return 0
    elif [ "$v2" -lt "$m2" ]; then
        return 1
    fi
    if [ "$v3" -ge "$m3" ]; then
        return 0
    fi
    return 1
}

print_legacy_hint() {
    local ver="$1"
    shift
    err "Use the legacy Maven-based installer instead:"
    err "  ${SCRIPT_PATH}/install_plugins_mvn.sh -v ${ver} $*"
}

resolve_tools() {
    if [ -z "$UNZIP_CMD" ] && command_exists unzip; then
        UNZIP_CMD="unzip"
    fi
    if [ -z "$JAR_CMD" ]; then
        if command_exists jar; then
            JAR_CMD="jar"
        elif [ -n "${JAVA_HOME:-}" ] && [ -x "${JAVA_HOME}/bin/jar" ]; then
            JAR_CMD="${JAVA_HOME}/bin/jar"
        fi
    fi
    if [ -z "$UNZIP_CMD" ] && [ -z "$JAR_CMD" ]; then
        err "Neither 'unzip' nor 'jar' command found"
        return 1
    fi

    if ! command_exists mktemp; then
        err "'mktemp' command not found"
        return 1
    fi

    if [ "$OFFLINE" -eq 0 ] && ! command_exists curl && ! command_exists wget; then
        err "Neither 'curl' nor 'wget' command found"
        return 1
    fi

    if command_exists sha256sum; then
        SHA256_TOOL="sha256sum"
    elif command_exists shasum; then
        SHA256_TOOL="shasum"
    fi

    if command_exists sha1sum; then
        SHA1_TOOL="sha1sum"
    elif command_exists shasum; then
        SHA1_TOOL="shasum"
    fi

    if [ "$VERIFY" -eq 1 ] && [ "$OFFLINE" -eq 0 ] && [ -z "$SHA1_TOOL" ] && [ -z "$SHA256_TOOL" ]; then
        err "No checksum tool found (sha256sum, sha1sum, or shasum); install one or pass --no-verify"
        return 1
    fi
    return 0
}

init_repos() {
    local raw token repo

    REPOS=()
    if [ "${#USER_REPOS[@]}" -gt 0 ]; then
        for repo in "${USER_REPOS[@]}"; do
            repo="${repo%/}"
            [ -n "$repo" ] && REPOS+=("$repo")
        done
    elif [ -n "${ADDAX_MAVEN_REPO:-}" ]; then
        raw="${ADDAX_MAVEN_REPO//,/ }"
        for token in $raw; do
            token="${token%/}"
            [ -n "$token" ] && REPOS+=("$token")
        done
    else
        REPOS=(
            "https://repo1.maven.org/maven2"
            "https://maven.aliyun.com/repository/public"
        )
    fi

    if [ "${#REPOS[@]}" -eq 0 ]; then
        err "No valid Maven repository URL configured"
        return 1
    fi
    return 0
}

download_url() {
    local url="$1"
    local dest="$2"
    local max_time="${3:-300}"

    rm -f "$dest"
    if command_exists curl; then
        # Some curl builds reset the exit status when -f and --retry hit HTTP 404,
        # so verify a non-empty file was actually written.
        curl -fsSL --retry 3 --retry-delay 2 --connect-timeout 15 --max-time "$max_time" "$url" -o "$dest" 2>/dev/null \
            && [ -s "$dest" ]
    elif command_exists wget; then
        wget -q -O "$dest" --timeout=30 --tries=3 "$url" 2>/dev/null \
            && [ -s "$dest" ]
    else
        return 1
    fi
}

compute_hash() {
    local algo="$1"
    local file="$2"

    case "$algo" in
        sha256)
            if [ "$SHA256_TOOL" = "sha256sum" ]; then
                sha256sum "$file" | awk '{print tolower($1)}'
            elif [ "$SHA256_TOOL" = "shasum" ]; then
                shasum -a 256 "$file" | awk '{print tolower($1)}'
            else
                return 1
            fi
            ;;
        sha1)
            if [ "$SHA1_TOOL" = "sha1sum" ]; then
                sha1sum "$file" | awk '{print tolower($1)}'
            elif [ "$SHA1_TOOL" = "shasum" ]; then
                shasum -a 1 "$file" | awk '{print tolower($1)}'
            else
                return 1
            fi
            ;;
        *)
            return 1
            ;;
    esac
}

extract_expected_hash() {
    local file="$1"
    local hex_len="$2"
    local content token

    [ -s "$file" ] || return 1
    content="$(tr -d '\r\n' < "$file" 2>/dev/null || true)"
    # Maven checksum files may contain a bare hash, "<hash> <file>", or "SHA1(file)= <hash>".
    for token in $content; do
        case "$token" in
            ''|*[!0-9a-fA-F]*)
                continue
                ;;
        esac
        if [ "${#token}" -eq "$hex_len" ]; then
            printf '%s' "$token" | tr 'A-F' 'a-f'
            return 0
        fi
    done
    return 1
}

verify_downloaded_artifact() {
    local url="$1"
    local file="$2"
    local sum_file="${file}.checksum"
    local expected actual

    if [ "$VERIFY" -eq 0 ]; then
        return 0
    fi

    if [ -n "$SHA256_TOOL" ]; then
        rm -f "$sum_file"
        if download_url "${url}.sha256" "$sum_file" 30; then
            if expected="$(extract_expected_hash "$sum_file" 64)"; then
                actual="$(compute_hash sha256 "$file" || true)"
                rm -f "$sum_file"
                if [ "$actual" = "$expected" ]; then
                    return 0
                fi
                err "SHA-256 mismatch for $url"
                return 1
            fi
        fi
        rm -f "$sum_file"
    fi

    if [ -n "$SHA1_TOOL" ]; then
        rm -f "$sum_file"
        if download_url "${url}.sha1" "$sum_file" 30; then
            if expected="$(extract_expected_hash "$sum_file" 40)"; then
                actual="$(compute_hash sha1 "$file" || true)"
                rm -f "$sum_file"
                if [ "$actual" = "$expected" ]; then
                    return 0
                fi
                err "SHA-1 mismatch for $url"
                return 1
            fi
            rm -f "$sum_file"
            err "Invalid SHA-1 checksum file for $url"
            return 1
        fi
        rm -f "$sum_file"
    fi

    err "Failed to download checksum (.sha256/.sha1) for $url (pass --no-verify to skip)"
    return 1
}

acquire_lock() {
    local dir="$1"
    local waited=0
    local other_pid

    while :; do
        if mkdir "$dir" 2>/dev/null; then
            LOCK_DIR="$dir"
            LOCK_OWNED=1
            if ! printf '%s\n' "$$" >"${dir}/pid" 2>/dev/null; then
                release_lock
                err "Failed to record lock owner: $dir"
                return 1
            fi
            return 0
        fi

        if [ ! -e "$dir" ]; then
            err "Failed to create lock: $dir"
            return 1
        fi
        if [ ! -d "$dir" ]; then
            err "Lock path exists but is not a directory: $dir"
            return 1
        fi

        if [ -f "${dir}/pid" ]; then
            other_pid="$(cat "${dir}/pid" 2>/dev/null || true)"
            case "$other_pid" in
                ''|*[!0-9]*) ;;
                *)
                    if ! kill -0 "$other_pid" 2>/dev/null; then
                        rm -rf "$dir"
                        continue
                    fi
                    ;;
            esac
        fi

        if [ "$waited" -eq 0 ]; then
            warn "Another installer is running for $(basename "$dir"); waiting..."
        fi
        waited=$((waited + 1))
        if [ "$waited" -ge 300 ]; then
            err "Timed out waiting for lock: $dir"
            return 1
        fi
        sleep 1
    done
}

release_lock() {
    if [ "${LOCK_OWNED:-0}" -eq 1 ] && [ -n "${LOCK_DIR:-}" ]; then
        rm -rf "$LOCK_DIR"
    fi
    LOCK_DIR=""
    LOCK_OWNED=0
}

kill_active_workers() {
    local pid
    if [ "${#ACTIVE_PIDS[@]}" -gt 0 ]; then
        for pid in "${ACTIVE_PIDS[@]}"; do
            kill "$pid" 2>/dev/null || true
        done
        for pid in "${ACTIVE_PIDS[@]}"; do
            wait "$pid" 2>/dev/null || true
        done
        ACTIVE_PIDS=()
    fi
}

cleanup_plugin_work() {
    kill_active_workers

    # Restore a plugin moved aside if the process is interrupted mid-swap.
    if [ -n "${REPLACE_BACKUP:-}" ] && [ -e "$REPLACE_BACKUP" ] \
        && [ -n "${REPLACE_TARGET:-}" ] && [ ! -e "$REPLACE_TARGET" ]; then
        mv "$REPLACE_BACKUP" "$REPLACE_TARGET" 2>/dev/null \
            || err "Failed to restore interrupted plugin install from $REPLACE_BACKUP"
    fi
    REPLACE_TARGET=""
    REPLACE_BACKUP=""

    if [ -n "${STAGE_DIR:-}" ]; then
        rm -rf "$STAGE_DIR"
        STAGE_DIR=""
    fi
    if [ -n "${TMP_DIR:-}" ]; then
        rm -rf "$TMP_DIR"
        TMP_DIR=""
    fi
    release_lock
}

cleanup() {
    cleanup_plugin_work
    release_lock
}

get_version() {
    local ng=0
    local jar
    local base
    local version
    local -a candidates
    local -a valid

    shopt -q nullglob && ng=1
    shopt -s nullglob
    candidates=("${ADDAX_HOME}/lib/addax-core-"*.jar)
    [ "$ng" -eq 0 ] && shopt -u nullglob

    if [ "${#candidates[@]}" -eq 0 ]; then
        err "No addax-core jar found in ${ADDAX_HOME}/lib"
        return 1
    fi

    valid=()
    for jar in "${candidates[@]}"; do
        base="$(basename "$jar")"
        case "$base" in
            *-sources.jar|*-javadoc.jar|*-tests.jar)
                continue
                ;;
        esac
        valid+=("$jar")
    done

    if [ "${#valid[@]}" -eq 0 ]; then
        err "No usable addax-core jar found in ${ADDAX_HOME}/lib"
        return 1
    fi
    if [ "${#valid[@]}" -gt 1 ]; then
        err "Multiple addax-core jars found; keep exactly one:"
        for jar in "${valid[@]}"; do
            err "  $jar"
        done
        return 1
    fi

    base="$(basename "${valid[0]}")"
    version="${base%.jar}"
    version="${version#addax-core-}"
    if [ -z "$version" ]; then
        err "Failed to parse Addax version from ${valid[0]}"
        return 1
    fi
    printf '%s\n' "$version"
}

validate_plugin() {
    local plugin="$1"

    case "$plugin" in
        ''|*[!a-z0-9_-]*)
            err "Invalid plugin name '$plugin': expected a lowercase artifact ending in 'reader' or 'writer'"
            return 1
            ;;
    esac
    case "$plugin" in
        [a-z0-9]*)
            ;;
        *)
            err "Invalid plugin name '$plugin': expected a lowercase artifact ending in 'reader' or 'writer'"
            return 1
            ;;
    esac
    case "$plugin" in
        *reader|*writer)
            return 0
            ;;
        *)
            err "Invalid plugin name '$plugin': expected a lowercase artifact ending in 'reader' or 'writer'"
            return 1
            ;;
    esac
}

validate_version() {
    local version="$1"

    case "$version" in
        ''|.*|*..*|*[!A-Za-z0-9._-]*)
            err "Invalid plugin version '$version'"
            return 1
            ;;
    esac
    case "$version" in
        [A-Za-z0-9]*)
            return 0
            ;;
        *)
            err "Invalid plugin version '$version'"
            return 1
            ;;
    esac
}

validate_rel_path() {
    local rel="$1"
    case "$rel" in
        ''|/*|*..*|*[[:space:]]*)
            return 1
            ;;
    esac
    return 0
}

plugin_is_complete() {
    local dir="$1"
    local plugin="$2"
    local jar

    [ -s "${dir}/plugin.json" ] || return 1
    # Older installers used lib/ by mistake; force a reinstall into libs/.
    [ -d "${dir}/lib" ] && return 1

    for jar in "${dir}/${plugin}"-*.jar; do
        if [ -f "$jar" ]; then
            return 0
        fi
    done
    return 1
}

plugin_installed_version() {
    local dir="$1"
    local plugin="$2"
    local jar
    local name

    for jar in "${dir}/${plugin}"-*.jar; do
        [ -f "$jar" ] || continue
        name="$(basename "$jar")"
        name="${name%.jar}"
        printf '%s\n' "${name#${plugin}-}"
        return 0
    done
    return 1
}

extract_zip_entry() {
    local jar="$1"
    local entry="$2"
    local dest="$3"
    local work_dir="$4"
    local tmp="${dest}.tmp.$$"

    rm -f "$tmp"
    if [ -n "$UNZIP_CMD" ] \
        && "$UNZIP_CMD" -p "$jar" "$entry" >"$tmp" 2>/dev/null \
        && [ -s "$tmp" ]; then
        mv "$tmp" "$dest"
        return 0
    fi
    rm -f "$tmp"

    if [ -n "$JAR_CMD" ]; then
        local extract_dir="${work_dir}/extract.$$"
        mkdir -p "$extract_dir"
        if ( cd "$extract_dir" && "$JAR_CMD" xf "$jar" "$entry" >/dev/null 2>&1 ) \
            && [ -s "${extract_dir}/${entry}" ]; then
            mv "${extract_dir}/${entry}" "$dest"
            rm -rf "$extract_dir"
            return 0
        fi
        rm -rf "$extract_dir"
    fi
    return 1
}

detect_duckdb_classifier() {
    if [ -n "${ADDAX_DUCKDB_CLASSIFIER:-}" ]; then
        printf '%s\n' "$ADDAX_DUCKDB_CLASSIFIER"
        return 0
    fi

    local os arch libc=""
    os="$(uname -s 2>/dev/null || true)"
    arch="$(uname -m 2>/dev/null || true)"

    case "$arch" in
        x86_64|amd64) arch="amd64" ;;
        aarch64|arm64) arch="arm64" ;;
        *) return 1 ;;
    esac

    case "$os" in
        Linux)
            if command_exists ldd && ldd --version 2>&1 | grep -qi musl; then
                libc="_musl"
            elif [ -e /lib/ld-musl-x86_64.so.1 ] || [ -e /lib/ld-musl-aarch64.so.1 ]; then
                libc="_musl"
            fi
            printf 'linux_%s%s\n' "$arch" "$libc"
            ;;
        Darwin)
            printf 'macos_%s\n' "$arch"
            ;;
        MINGW*|MSYS*|CYGWIN*)
            printf 'windows_%s\n' "$arch"
            ;;
        *)
            return 1
            ;;
    esac
}

map_extension() {
    local packaging="$1"
    case "$packaging" in
        jar|bundle|test-jar|maven-plugin|eclipse-plugin)
            printf 'jar\n'
            ;;
        *)
            printf '%s\n' "$packaging"
            ;;
    esac
}

# Fetch an artifact into dest_file, reusing local caches when available.
# allow_shared=1 permits reusing ${ADDAX_HOME}/shared/<filename> for third-party deps.
fetch_artifact() {
    local rel_path="$1"
    local dest_file="$2"
    local allow_shared="${3:-1}"
    local filename
    local cache_root="${ADDAX_HOME}/.cache/repo"
    local cache_file="${cache_root}/${rel_path}"
    local m2_file="${HOME:-}/.m2/repository/${rel_path}"
    local shared_file=""
    local repo url tmp_file cache_tmp

    filename="$(basename "$rel_path")"
    shared_file="${ADDAX_HOME}/shared/${filename}"

    if [ -s "$cache_file" ]; then
        cp "$cache_file" "$dest_file"
        return $?
    fi
    if [ -n "${HOME:-}" ] && [ -s "$m2_file" ]; then
        cp "$m2_file" "$dest_file"
        return $?
    fi
    if [ "$allow_shared" -eq 1 ] && [ -s "$shared_file" ]; then
        cp "$shared_file" "$dest_file"
        return $?
    fi

    if [ "$OFFLINE" -eq 1 ]; then
        err "Offline mode enabled and artifact not found in local caches: ${rel_path}"
        return 1
    fi

    tmp_file="${dest_file}.part.$$.${RANDOM:-0}"
    for repo in "${REPOS[@]}"; do
        url="${repo}/${rel_path}"
        rm -f "$tmp_file"
        if ! download_url "$url" "$tmp_file" 300; then
            continue
        fi
        if [ ! -s "$tmp_file" ]; then
            rm -f "$tmp_file"
            continue
        fi
        if ! verify_downloaded_artifact "$url" "$tmp_file"; then
            rm -f "$tmp_file"
            continue
        fi

        if mkdir -p "$(dirname "$cache_file")" 2>/dev/null; then
            cache_tmp="${cache_file}.tmp.$$.${RANDOM:-0}"
            if cp "$tmp_file" "$cache_tmp" 2>/dev/null; then
                mv -f "$cache_tmp" "$cache_file" 2>/dev/null || rm -f "$cache_tmp"
            else
                rm -f "$cache_tmp"
            fi
        fi

        mv "$tmp_file" "$dest_file"
        return 0
    done

    rm -f "$tmp_file"
    err "Failed to download ${rel_path} from configured Maven repositories"
    return 1
}

# Parse META-INF/addax-deps.txt into newline-separated Maven relative paths.
parse_manifest_paths() {
    local manifest="$1"
    local out_file="$2"
    local raw_line line coord
    local group_id artifact_id pkg classifier version scope ext
    local group_path filename rel_path host_classifier
    local -a parts

    : > "$out_file"
    while IFS= read -r raw_line || [ -n "$raw_line" ]; do
        line="$(trim_whitespace "$raw_line")"
        case "$line" in
            ''|'#'*|'The following files have been resolved:'|none|None|NONE)
                continue
                ;;
        esac

        # Strip trailing JPMS module annotation (e.g. " -- module foo (auto)").
        coord="${line%%[[:space:]]*}"
        IFS=':' read -r -a parts <<EOF
$coord
EOF
        if [ "${#parts[@]}" -eq 5 ]; then
            group_id="${parts[0]}"
            artifact_id="${parts[1]}"
            pkg="${parts[2]}"
            classifier=""
            version="${parts[3]}"
            scope="${parts[4]}"
        elif [ "${#parts[@]}" -eq 6 ]; then
            group_id="${parts[0]}"
            artifact_id="${parts[1]}"
            pkg="${parts[2]}"
            classifier="${parts[3]}"
            version="${parts[4]}"
            scope="${parts[5]}"
        else
            err "Malformed coordinate in ${MANIFEST_ENTRY}: ${line}"
            return 1
        fi

        case "$scope" in
            compile|runtime) ;;
            *) continue ;;
        esac
        if [ "$group_id" = "com.wgzhao.addax" ]; then
            continue
        fi
        if [ "$pkg" = "pom" ]; then
            continue
        fi

        # Release builds run on Linux x86_64, so remap DuckDB's native classifier
        # to the target host architecture at install time.
        if [ "$group_id" = "org.duckdb" ] && [ "$artifact_id" = "duckdb_jdbc" ]; then
            case "$classifier" in
                linux_*|macos_*|windows_*)
                    if host_classifier="$(detect_duckdb_classifier)"; then
                        classifier="$host_classifier"
                    else
                        warn "Could not detect host platform for duckdb_jdbc; keeping classifier '${classifier}'"
                    fi
                    ;;
            esac
        fi

        ext="$(map_extension "$pkg")"
        group_path="${group_id//.//}"
        if [ -n "$classifier" ]; then
            filename="${artifact_id}-${version}-${classifier}.${ext}"
        else
            filename="${artifact_id}-${version}.${ext}"
        fi
        rel_path="${group_path}/${artifact_id}/${version}/${filename}"

        if ! validate_rel_path "$rel_path"; then
            err "Unsafe artifact path derived from manifest: ${rel_path}"
            return 1
        fi
        printf '%s\n' "$rel_path" >> "$out_file"
    done < "$manifest"

    return 0
}

download_dependencies() {
    local paths_file="$1"
    local libs_dir="$2"
    local total=0
    local idx=0
    local batch_failed=0
    local rel_path filename dest pid
    local -a paths
    local -a batch_pids
    local -a batch_names

    paths=()
    while IFS= read -r rel_path || [ -n "$rel_path" ]; do
        [ -n "$rel_path" ] && paths+=("$rel_path")
    done < "$paths_file"

    total="${#paths[@]}"
    if [ "$total" -eq 0 ]; then
        echo "No external runtime dependencies required"
        return 0
    fi

    echo "Fetching ${total} runtime dependencies (concurrency: ${JOBS})..."

    while [ "$idx" -lt "$total" ]; do
        batch_pids=()
        batch_names=()
        ACTIVE_PIDS=()

        while [ "$idx" -lt "$total" ] && [ "${#batch_pids[@]}" -lt "$JOBS" ]; do
            rel_path="${paths[$idx]}"
            filename="$(basename "$rel_path")"
            dest="${libs_dir}/${filename}"
            idx=$((idx + 1))

            if [ "$JOBS" -le 1 ]; then
                if ! fetch_artifact "$rel_path" "$dest" 1; then
                    return 1
                fi
            else
                fetch_artifact "$rel_path" "$dest" 1 &
                pid=$!
                batch_pids+=("$pid")
                batch_names+=("$filename")
                ACTIVE_PIDS+=("$pid")
            fi
        done

        if [ "${#batch_pids[@]}" -gt 0 ]; then
            local i=0
            while [ "$i" -lt "${#batch_pids[@]}" ]; do
                if ! wait "${batch_pids[$i]}"; then
                    err "Failed to fetch dependency: ${batch_names[$i]}"
                    batch_failed=1
                fi
                i=$((i + 1))
            done
            ACTIVE_PIDS=()
            if [ "$batch_failed" -ne 0 ]; then
                return 1
            fi
        fi
    done

    return 0
}

download_plugin() {
    local plugin="$1"
    local grp
    local plugin_root
    local plugin_dir
    local stage_dir
    local tmpdir
    local installed_version
    local backup_dir=""
    local main_rel
    local main_jar
    local manifest_file
    local deps_list_file

    echo "Installing plugin ${plugin}:${VERSION}"

    case "$plugin" in
        *reader)
            grp="reader"
            ;;
        *writer)
            grp="writer"
            ;;
        *)
            err "Invalid plugin name $plugin"
            return 1
            ;;
    esac

    plugin_root="${ADDAX_HOME}/plugin/${grp}"
    plugin_dir="${plugin_root}/${plugin}"

    mkdir -p "$plugin_root" || {
        err "Failed to create plugin root directory: $plugin_root"
        return 1
    }

    if [ -d "$plugin_dir" ] && plugin_is_complete "$plugin_dir" "$plugin"; then
        installed_version="$(plugin_installed_version "$plugin_dir" "$plugin" || true)"
        if [ "$FORCE" -eq 0 ] && [ -n "$installed_version" ] && [ "$installed_version" = "$VERSION" ]; then
            echo "Plugin ${plugin} ${VERSION} is already installed, skipping"
            SKIPPED=$((SKIPPED + 1))
            return 0
        fi
    fi

    if ! resolve_tools; then
        return 1
    fi

    if ! acquire_lock "${plugin_root}/.${plugin}.lock"; then
        return 1
    fi

    if [ -d "$plugin_dir" ] && plugin_is_complete "$plugin_dir" "$plugin"; then
        installed_version="$(plugin_installed_version "$plugin_dir" "$plugin" || true)"
        if [ "$FORCE" -eq 0 ] && [ -n "$installed_version" ] && [ "$installed_version" = "$VERSION" ]; then
            echo "Plugin ${plugin} ${VERSION} is already installed, skipping"
            SKIPPED=$((SKIPPED + 1))
            release_lock
            return 0
        fi
        echo "Reinstalling ${plugin} (installed: ${installed_version:-unknown}, requested: ${VERSION})"
    elif [ -d "$plugin_dir" ]; then
        echo "Reinstalling ${plugin} (existing directory is incomplete or uses the legacy lib/ layout)"
    fi

    stage_dir="$(mktemp -d "${plugin_root}/.${plugin}.install.XXXXXX")" || {
        err "Failed to create staging directory for plugin $plugin"
        release_lock
        return 1
    }
    STAGE_DIR="$stage_dir"
    mkdir -p "${stage_dir}/libs" || {
        err "Failed to create dependency directory for plugin $plugin"
        cleanup_plugin_work
        return 1
    }

    tmpdir="$(create_tmpdir)" || {
        err "Failed to create temporary directory for plugin $plugin"
        cleanup_plugin_work
        return 1
    }
    TMP_DIR="$tmpdir"

    main_rel="com/wgzhao/addax/${plugin}/${VERSION}/${plugin}-${VERSION}.jar"
    main_jar="${stage_dir}/${plugin}-${VERSION}.jar"

    echo "Downloading ${plugin}-${VERSION}.jar..."
    if ! fetch_artifact "$main_rel" "$main_jar" 0; then
        cleanup_plugin_work
        return 1
    fi

    manifest_file="${tmpdir}/addax-deps.txt"
    if ! extract_zip_entry "$main_jar" "$MANIFEST_ENTRY" "$manifest_file" "$tmpdir"; then
        err "Plugin jar ${plugin}-${VERSION}.jar does not contain ${MANIFEST_ENTRY}."
        print_legacy_hint "$VERSION" "$plugin"
        cleanup_plugin_work
        return 1
    fi

    if ! extract_zip_entry "$main_jar" "plugin.json" "${stage_dir}/plugin.json" "$tmpdir"; then
        err "Missing or empty plugin.json in ${main_jar}"
        cleanup_plugin_work
        return 1
    fi
    if ! extract_zip_entry "$main_jar" "plugin_job_template.json" "${stage_dir}/plugin_job_template.json" "$tmpdir"; then
        warn "plugin_job_template.json is missing or empty in ${main_jar}; template-based generation will not work for ${plugin}"
        rm -f "${stage_dir}/plugin_job_template.json"
    fi

    deps_list_file="${tmpdir}/deps-paths.txt"
    if ! parse_manifest_paths "$manifest_file" "$deps_list_file"; then
        cleanup_plugin_work
        return 1
    fi

    if ! download_dependencies "$deps_list_file" "${stage_dir}/libs"; then
        cleanup_plugin_work
        return 1
    fi

    if ! plugin_is_complete "$stage_dir" "$plugin"; then
        err "Plugin $plugin is incomplete after download"
        cleanup_plugin_work
        return 1
    fi

    if [ -e "$plugin_dir" ]; then
        backup_dir="${plugin_dir}.bak.$$"
        REPLACE_TARGET="$plugin_dir"
        REPLACE_BACKUP="$backup_dir"
        if ! mv "$plugin_dir" "$backup_dir"; then
            REPLACE_TARGET=""
            REPLACE_BACKUP=""
            err "Failed to move existing plugin $plugin aside"
            cleanup_plugin_work
            return 1
        fi
    fi

    if ! mv "$stage_dir" "$plugin_dir"; then
        err "Failed to install plugin $plugin"
        if [ -n "$backup_dir" ] && [ -e "$backup_dir" ]; then
            if mv "$backup_dir" "$plugin_dir"; then
                REPLACE_TARGET=""
                REPLACE_BACKUP=""
            else
                err "Failed to restore previous plugin $plugin from $backup_dir"
            fi
        fi
        cleanup_plugin_work
        return 1
    fi
    STAGE_DIR=""
    if [ -n "$backup_dir" ]; then
        rm -rf "$backup_dir" || warn "Failed to remove backup directory $backup_dir"
        REPLACE_TARGET=""
        REPLACE_BACKUP=""
    fi

    cleanup_plugin_work
    INSTALLED=$((INSTALLED + 1))
    echo "Plugin ${plugin} ${VERSION} installed successfully"
    return 0
}

# -------------- main -----------
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

while [ $# -gt 0 ]; do
    case "$1" in
        -v|--version)
            if [ $# -lt 2 ]; then
                usage_error "Option $1 requires an argument"
            fi
            case "$2" in
                ''|-*)
                    usage_error "Option $1 requires a version, got '$2'"
                    ;;
            esac
            VERSION="$2"
            shift 2
            ;;
        -r|--repo)
            if [ $# -lt 2 ]; then
                usage_error "Option $1 requires an argument"
            fi
            case "$2" in
                ''|-*)
                    usage_error "Option $1 requires a repository URL, got '$2'"
                    ;;
            esac
            USER_REPOS+=("$2")
            shift 2
            ;;
        -j|--jobs)
            if [ $# -lt 2 ]; then
                usage_error "Option $1 requires an argument"
            fi
            case "$2" in
                ''|*[!0-9]*|0)
                    usage_error "Option $1 requires a positive integer, got '$2'"
                    ;;
            esac
            JOBS="$2"
            shift 2
            ;;
        -o|--offline)
            OFFLINE=1
            shift
            ;;
        -f|--force)
            FORCE=1
            shift
            ;;
        --no-verify)
            VERIFY=0
            shift
            ;;
        -h|--help)
            help
            ;;
        --)
            shift
            while [ $# -gt 0 ]; do
                PLUGINS+=("$1")
                shift
            done
            ;;
        -*)
            usage_error "Unknown option: $1"
            ;;
        *)
            PLUGINS+=("$1")
            shift
            ;;
    esac
done

if [ "${#PLUGINS[@]}" -lt 1 ]; then
    usage_error "At least one plugin is required"
fi
for plugin in "${PLUGINS[@]}"; do
    validate_plugin "$plugin" || exit 1
done

if [ ! -d "${ADDAX_HOME}/lib" ]; then
    err "This script must run from an installed Addax distribution's bin/ directory (ADDAX_HOME=${ADDAX_HOME})"
    exit 1
fi

if [ -z "$VERSION" ]; then
    VERSION="$(get_version)" || exit 1
    echo "Using detected Addax version: $VERSION"
else
    validate_version "$VERSION" || exit 1
    detected_version="$(get_version 2>/dev/null || true)"
    if [ -n "$detected_version" ] && [ "$detected_version" != "$VERSION" ]; then
        warn "Plugin version ${VERSION} differs from detected Addax core version ${detected_version}"
    fi
fi
validate_version "$VERSION" || exit 1

if ! is_version_supported "$VERSION"; then
    err "Error: install_plugins.sh only supports Addax >= ${MIN_SUPPORTED_VERSION} (requested: ${VERSION})."
    err "Versions earlier than ${MIN_SUPPORTED_VERSION} do not embed ${MANIFEST_ENTRY}."
    print_legacy_hint "$VERSION" "${PLUGINS[*]}"
    exit 1
fi

case "$VERSION" in
    *-SNAPSHOT*)
        if [ "$OFFLINE" -eq 0 ]; then
            warn "Version ${VERSION} is a snapshot; Maven Central hosts releases only. Use --offline with ~/.m2 or configure a snapshot repository with -r."
        fi
        ;;
esac

init_repos || exit 1

if [ "$OFFLINE" -eq 1 ]; then
    echo "Offline mode enabled"
fi

for plugin in "${PLUGINS[@]}"; do
    if ! download_plugin "$plugin"; then
        FAILED=$((FAILED + 1))
        FAILED_LIST="${FAILED_LIST} ${plugin}"
    fi
done

echo "Summary: installed ${INSTALLED}, skipped ${SKIPPED}, failed ${FAILED}"
if [ "$FAILED" -gt 0 ]; then
    err "Failed plugins:${FAILED_LIST}"
    exit 1
fi

exit 0
