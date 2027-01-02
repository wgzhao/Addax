#!/usr/bin/env python3
"""Select Go E2E suites and cases based on git changes and workflow inputs.

Trigger policy on `next`:
- Any non-documentation change triggers the Go-compatible core E2E suite.
- Plugin-tier E2E cases (local and containerized services) are triggered only
  when their corresponding Go plugin package (`internal/plugins/<pkg>/`),
  case directory (`e2e/cases/<case>/`), service script (`e2e/services/<svc>/`),
  or E2E harness files change.
"""

from __future__ import annotations

import argparse
import fnmatch
import json
import re
import subprocess
import sys
from pathlib import Path


DOC_ONLY_FILES = {
    "LICENSE",
    "NOTICE",
    "CITATION.cff",
}

DOC_ONLY_PREFIXES = (
    ".github/ISSUE_TEMPLATE/",
)

# Paths that cannot affect the pure-Go `cmd/addax` engine binary or E2E suites.
NON_ENGINE_PREFIXES = (
    "web/",
    "internal/server/",
    "cmd/addax-server/",
)

HARNESS_LOCAL_PLUGIN_TRIGGERS = (
    "e2e/lib/",
    "e2e/run.sh",
    "e2e/assemble.sh",
    "e2e/select-cases.py",
    ".github/workflows/e2e.yml",
)

HARNESS_SERVICE_PLUGIN_TRIGGERS = HARNESS_LOCAL_PLUGIN_TRIGGERS + (
    "e2e/start-service.sh",
    "e2e/stop-service.sh",
)

# Cases that rely on Java-only plugins/classloaders or P1 features not yet
# implemented in the Go engine. Remove entries as P1 features land.
GO_SKIP_CASES = {
    # Java-only JDBC classloader isolation test (not applicable to static Go binary).
    "210_driver_isolation",
    # Local file:/// Hadoop FS & Parquet/ORC formats (tracked in ROADMAP P1).
    "070_postgresql2hdfs_text",
    "080_mysql2hdfs_parquet",
    "090_postgresql2hdfs_orc",
    "100_mysql2hdfs_overwrite",
    "260_hdfsreader_roundtrip",
    # Row-level errorLimit fallback and cross-DB BIT(N) width codec (follow-up).
    "167_rdbms_temporal_probe",
    "180_bit_mysql2postgresql",
    "190_bit_postgresql2mysql",
    "280_error_limit",
    # Plugins not built into the pure-Go binary (tracked in ROADMAP P1 JDBC Bridge).
    "300_duckdb_roundtrip",
    "310_access_roundtrip",
    "360_rdbms_roundtrip",
    "380_iceberg_roundtrip",
    "390_paimon_roundtrip",
    "395_deltalake_roundtrip",
}

GO_PLUGIN_PATH_RE = re.compile(r"^internal/plugins/([^/]+)/")
CASE_PATH_RE = re.compile(r"^e2e/cases/([^/]+)/")
SERVICE_PATH_RE = re.compile(r"^e2e/services/([^/]+)/")


def split_tokens(raw: str) -> list[str]:
    return [t for t in re.split(r"[\s,]+", raw.strip()) if t]


def is_doc_only_path(path: str) -> bool:
    if path.endswith(".md"):
        return True
    if path in DOC_ONLY_FILES:
        return True
    return any(path.startswith(p) for p in DOC_ONLY_PREFIXES)


def is_non_engine_path(path: str) -> bool:
    return any(path.startswith(p) for p in NON_ENGINE_PREFIXES)


def read_case_env(case_dir: Path) -> dict[str, str]:
    env: dict[str, str] = {}
    env_file = case_dir / "case.env"
    if not env_file.is_file():
        return env
    for raw in env_file.read_text(encoding="utf-8").splitlines():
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


def discover_cases(root: Path, include_skipped: bool = False) -> dict[str, dict]:
    cases_dir = root / "e2e" / "cases"
    cases: dict[str, dict] = {}
    for entry in sorted(cases_dir.iterdir()):
        if not entry.is_dir():
            continue
        if not include_skipped and entry.name in GO_SKIP_CASES:
            continue
        env = read_case_env(entry)
        tier = env.get("TIER", "") or "core"
        dbs = split_tokens(env.get("DBS", ""))
        services = split_tokens(env.get("SERVICES", ""))
        plugins = split_tokens(env.get("PLUGINS", ""))
        job_plugins: list[str] = []
        for job_file in sorted(entry.glob("job*.json")):
            data = json.loads(job_file.read_text(encoding="utf-8"))
            content = data.get("job", {}).get("content", [])
            if isinstance(content, dict):
                content = [content]
            for item in content:
                for side in ("reader", "writer"):
                    name = item.get(side, {}).get("name")
                    if name and name not in job_plugins:
                        job_plugins.append(name)
        cases[entry.name] = {
            "tier": tier,
            "dbs": dbs,
            "services": services,
            "plugins": plugins if plugins else job_plugins,
            "job_plugins": job_plugins,
        }
    return cases


def expand_go_plugin_dir(pkg: str) -> set[str]:
    """Map internal/plugins/<pkg> to candidate reader/writer plugin names."""
    names = {pkg, f"{pkg}reader", f"{pkg}writer"}
    return names


def git_changed_files(root: Path, base: str, head: str) -> list[str]:
    # Handle zero-SHA base on initial push/new branch by falling back to HEAD~1.
    if not base or set(base) == {"0"}:
        base = f"{head}~1"
    try:
        out = subprocess.check_output(
            ["git", "diff", "--name-only", f"{base}...{head}"],
            cwd=root,
            text=True,
            stderr=subprocess.DEVNULL,
        )
    except subprocess.CalledProcessError:
        out = subprocess.check_output(
            ["git", "diff-tree", "--no-commit-id", "--name-only", "-r", head],
            cwd=root,
            text=True,
        )
    return [line.strip() for line in out.splitlines() if line.strip()]


def build_service_matrix(case_names: list[str], cases: dict[str, dict]) -> list[dict[str, str]]:
    grouped: dict[str, list[str]] = {}
    for cname in case_names:
        svc_key = " ".join(cases[cname]["services"])
        grouped.setdefault(svc_key, []).append(cname)
    return [{"service": svc_key, "cases": " ".join(cnames)} for svc_key, cnames in grouped.items()]


def main() -> int:
    parser = argparse.ArgumentParser(description="Select Go E2E suites and cases.")
    parser.add_argument("--base", default=None, help="Git base ref for diff")
    parser.add_argument("--head", default="HEAD", help="Git head ref for diff")
    parser.add_argument("--files", nargs="*", default=None, help="Explicit changed file paths")
    parser.add_argument("--mode", choices=["auto", "core", "plugins", "all"], default="auto")
    parser.add_argument("--cases", default="", help="Optional case globs (comma/space separated)")
    parser.add_argument("--github-output", default=None, help="Path to $GITHUB_OUTPUT")
    args = parser.parse_args()

    root = Path(__file__).resolve().parent.parent
    manual_globs = split_tokens(args.cases)
    cases = discover_cases(root, include_skipped=bool(manual_globs))

    core_case_names = [name for name, meta in cases.items() if meta["tier"] == "core"]
    local_plugin_case_names = [
        name
        for name, meta in cases.items()
        if meta["tier"] == "plugin" and not meta["dbs"] and not meta["services"]
    ]
    service_plugin_case_names = [
        name
        for name, meta in cases.items()
        if meta["tier"] == "plugin" and not meta["dbs"] and meta["services"]
    ]

    run_core = False
    selected_core_cases: list[str] = []
    selected_local_plugins: list[str] = []
    selected_service_plugins: list[str] = []
    reasons: list[str] = []

    if args.mode in ("core", "plugins", "all"):
        if args.mode in ("core", "all"):
            if manual_globs:
                matched_core = [c for c in core_case_names if any(fnmatch.fnmatchcase(c, g) for g in manual_globs)]
                if matched_core:
                    run_core = True
                    selected_core_cases = matched_core
                    reasons.append(f"mode={args.mode} matched core cases {matched_core}")
            else:
                run_core = True
                selected_core_cases = list(core_case_names)
                reasons.append(f"mode={args.mode} runs full Go core suite")

        if args.mode in ("plugins", "all"):
            if manual_globs:
                selected_local_plugins = [
                    c for c in local_plugin_case_names if any(fnmatch.fnmatchcase(c, g) for g in manual_globs)
                ]
                selected_service_plugins = [
                    c for c in service_plugin_case_names if any(fnmatch.fnmatchcase(c, g) for g in manual_globs)
                ]
            else:
                selected_local_plugins = list(local_plugin_case_names)
                selected_service_plugins = list(service_plugin_case_names)
            if selected_local_plugins:
                reasons.append(f"mode={args.mode} selected local plugin cases {selected_local_plugins}")
            if selected_service_plugins:
                reasons.append(f"mode={args.mode} selected service plugin cases {selected_service_plugins}")
    else:
        if manual_globs:
            matched_core = [c for c in core_case_names if any(fnmatch.fnmatchcase(c, g) for g in manual_globs)]
            matched_local = [c for c in local_plugin_case_names if any(fnmatch.fnmatchcase(c, g) for g in manual_globs)]
            matched_svc = [c for c in service_plugin_case_names if any(fnmatch.fnmatchcase(c, g) for g in manual_globs)]
            if matched_core:
                run_core = True
                selected_core_cases = matched_core
            selected_local_plugins = matched_local
            selected_service_plugins = matched_svc
            reasons.append(f"manual case globs={manual_globs}")
        else:
            if args.files is not None:
                changed = list(args.files)
            elif args.base is not None:
                changed = git_changed_files(root, args.base, args.head)
            else:
                changed = git_changed_files(root, "HEAD~1", "HEAD")

            non_doc_changed = [f for f in changed if not is_doc_only_path(f)]
            engine_changed = [f for f in non_doc_changed if not is_non_engine_path(f)]
            if not non_doc_changed:
                reasons.append("docs-only change; skipping E2E")
            elif not engine_changed:
                reasons.append("web/server-only change; skipping engine E2E")
            else:
                run_core = True
                selected_core_cases = list(core_case_names)
                reasons.append(f"engine changes trigger core E2E ({len(engine_changed)} files)")

            touched_plugins: set[str] = set()
            touched_local_cases: set[str] = set()
            touched_service_cases: set[str] = set()
            touched_services: set[str] = set()
            harness_for_local_plugins = False
            harness_for_service_plugins = False

            for f in non_doc_changed:
                if any(f == p or f.startswith(p) for p in HARNESS_LOCAL_PLUGIN_TRIGGERS):
                    harness_for_local_plugins = True
                    reasons.append(f"harness change: {f}")
                if any(f == p or f.startswith(p) for p in HARNESS_SERVICE_PLUGIN_TRIGGERS):
                    harness_for_service_plugins = True

                sm = SERVICE_PATH_RE.match(f)
                if sm:
                    svc = sm.group(1)
                    touched_services.add(svc)
                    reasons.append(f"service definition changed: {svc}")

                cm = CASE_PATH_RE.match(f)
                if cm:
                    cname = cm.group(1)
                    if cname in cases and cases[cname]["tier"] == "plugin" and not cases[cname]["dbs"]:
                        if cases[cname]["services"]:
                            touched_service_cases.add(cname)
                            reasons.append(f"service plugin case changed: {cname}")
                        else:
                            touched_local_cases.add(cname)
                            reasons.append(f"plugin case changed: {cname}")

                pm = GO_PLUGIN_PATH_RE.match(f)
                if pm:
                    pkg = pm.group(1)
                    touched_plugins.update(expand_go_plugin_dir(pkg))
                    reasons.append(f"Go plugin package changed: {pkg}")

            if harness_for_local_plugins:
                selected_local_plugins = list(local_plugin_case_names)
            else:
                for cname in local_plugin_case_names:
                    c_plugins = set(cases[cname]["plugins"])
                    if cname in touched_local_cases or (c_plugins & touched_plugins):
                        selected_local_plugins.append(cname)

            if harness_for_service_plugins:
                selected_service_plugins = list(service_plugin_case_names)
            else:
                for cname in service_plugin_case_names:
                    c_plugins = set(cases[cname]["plugins"])
                    c_services = set(cases[cname]["services"])
                    if (
                        cname in touched_service_cases
                        or (c_plugins & touched_plugins)
                        or (c_services & touched_services)
                    ):
                        selected_service_plugins.append(cname)

    service_matrix = build_service_matrix(selected_service_plugins, cases)
    service_matrix_json = json.dumps(service_matrix, separators=(",", ":"))

    summary = {
        "run_core": run_core,
        "core_cases": selected_core_cases,
        "local_plugin_cases": selected_local_plugins,
        "service_plugin_cases": selected_service_plugins,
        "service_plugin_matrix": service_matrix,
        "reasons": list(dict.fromkeys(reasons)),
    }

    if args.github_output:
        with open(args.github_output, "a", encoding="utf-8") as fh:
            fh.write(f"run_core={'true' if run_core else 'false'}\n")
            fh.write(f"core_cases={' '.join(selected_core_cases)}\n")
            fh.write(f"local_plugin_cases={' '.join(selected_local_plugins)}\n")
            fh.write(f"service_plugin_matrix={service_matrix_json}\n")

    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
