#!/usr/bin/env python3
"""Select E2E suites and cases based on git changes and workflow inputs."""

from __future__ import annotations

import argparse
import fnmatch
import json
import re
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path


CORE_TRIGGER_PREFIXES = (
    "core/",
    "lib/addax-rdbms/",
    "lib/addax-storage/",
    "lib/addax-gen/",
    "e2e/lib/",
    "e2e/fixtures/",
)

CORE_TRIGGER_FILES = {
    "package.xml",
    "e2e/run.sh",
    "e2e/start-db.sh",
    "e2e/stop-db.sh",
    "e2e/start-service.sh",
    "e2e/stop-service.sh",
    "e2e/db.env",
    "e2e/assemble.sh",
    "e2e/select-cases.py",
    ".github/workflows/e2e.yml",
}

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

PLUGIN_PATH_RE = re.compile(r"^plugin/(?:reader|writer)/([^/]+)/")
CASE_PATH_RE = re.compile(r"^e2e/cases/([^/]+)/")
SERVICE_PATH_RE = re.compile(r"^e2e/services/([^/]+)/")
PROP_REF_RE = re.compile(r"\$\{([^}]+)\}")


def split_tokens(raw: str) -> list[str]:
    return [t for t in re.split(r"[\s,]+", raw.strip()) if t]


def strip_ns(tag: str) -> str:
    return tag.split("}", 1)[-1]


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


def discover_cases(root: Path) -> dict[str, dict]:
    cases_dir = root / "e2e" / "cases"
    cases: dict[str, dict] = {}
    for entry in sorted(cases_dir.iterdir()):
        if not entry.is_dir():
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


def build_maven_maps(
    root: Path,
) -> tuple[
    set[str],
    dict[str, set[str]],
    dict[str, set[str]],
    dict[str, set[str]],
    dict[str, set[str]],
    dict[str, set[str]],
]:
    """Build dependency mappings from root pom.xml and module poms."""
    root_pom = root / "pom.xml"
    tree = ET.parse(root_pom)
    project = tree.getroot()

    root_props: set[str] = set()
    prop_to_artifacts: dict[str, set[str]] = {}
    prop_to_bom_groups: dict[str, set[str]] = {}

    for child in project:
        tag = strip_ns(child.tag)
        if tag == "properties":
            for prop in child:
                root_props.add(strip_ns(prop.tag))
        elif tag == "dependencyManagement":
            for deps in child:
                if strip_ns(deps.tag) != "dependencies":
                    continue
                for dep in deps:
                    if strip_ns(dep.tag) != "dependency":
                        continue
                    grp_id = ""
                    art_id = ""
                    ver_text = ""
                    dep_type = ""
                    dep_scope = ""
                    for elem in dep:
                        etag = strip_ns(elem.tag)
                        if etag == "groupId" and elem.text:
                            grp_id = elem.text.strip()
                        elif etag == "artifactId" and elem.text:
                            art_id = elem.text.strip()
                        elif etag == "version" and elem.text:
                            ver_text = elem.text.strip()
                        elif etag == "type" and elem.text:
                            dep_type = elem.text.strip()
                        elif etag == "scope" and elem.text:
                            dep_scope = elem.text.strip()
                    if art_id and ver_text:
                        for prop in PROP_REF_RE.findall(ver_text):
                            if dep_type == "pom" and dep_scope == "import" and grp_id:
                                prop_to_bom_groups.setdefault(prop, set()).add(grp_id)
                            else:
                                prop_to_artifacts.setdefault(prop, set()).add(art_id)

    module_poms: list[tuple[str, Path]] = []
    for mod in ("core", "server"):
        p = root / mod / "pom.xml"
        if p.is_file():
            module_poms.append((mod, p))
    for lib_dir in sorted((root / "lib").iterdir()):
        p = lib_dir / "pom.xml"
        if p.is_file():
            module_poms.append((f"lib/{lib_dir.name}", p))
    for kind in ("reader", "writer"):
        for plug_dir in sorted((root / "plugin" / kind).iterdir()):
            p = plug_dir / "pom.xml"
            if p.is_file():
                module_poms.append((f"plugin/{kind}/{plug_dir.name}", p))

    artifact_to_modules: dict[str, set[str]] = {}
    group_to_modules: dict[str, set[str]] = {}
    prop_to_modules: dict[str, set[str]] = {}
    for mod_path, pom_path in module_poms:
        mod_tree = ET.parse(pom_path)
        for dep in mod_tree.getroot().iter():
            if strip_ns(dep.tag) != "dependency":
                continue
            grp_id = ""
            art_id = ""
            ver_text = ""
            for elem in dep:
                etag = strip_ns(elem.tag)
                if etag == "groupId" and elem.text:
                    grp_id = elem.text.strip()
                elif etag == "artifactId" and elem.text:
                    art_id = elem.text.strip()
                elif etag == "version" and elem.text:
                    ver_text = elem.text.strip()
            if grp_id:
                group_to_modules.setdefault(grp_id, set()).add(mod_path)
            if art_id:
                artifact_to_modules.setdefault(art_id, set()).add(mod_path)
            if ver_text:
                for prop in PROP_REF_RE.findall(ver_text):
                    prop_to_modules.setdefault(prop, set()).add(mod_path)

    return root_props, prop_to_artifacts, prop_to_bom_groups, artifact_to_modules, group_to_modules, prop_to_modules


def index_root_pom_lines(root: Path) -> dict[int, tuple[str, str]]:
    """Map 1-based line numbers in root pom.xml to (section, artifact_or_prop)."""
    lines = (root / "pom.xml").read_text(encoding="utf-8").splitlines()
    line_map: dict[int, tuple[str, str]] = {}
    in_props = False
    in_dep_mgmt = False
    in_dep = False
    dep_lines: list[int] = []
    dep_artifact = ""
    prop_re = re.compile(r"^<([A-Za-z0-9_.-]+)>[^<]*</\1>$")
    art_re = re.compile(r"^<artifactId>([^<]+)</artifactId>$")
    ver_re = re.compile(r"^<version>([^<]+)</version>$")

    for idx, raw in enumerate(lines, start=1):
        s = raw.strip()
        if s.startswith("<properties"):
            in_props = True
            continue
        if s.startswith("</properties>"):
            in_props = False
            continue
        if s.startswith("<dependencyManagement"):
            in_dep_mgmt = True
            continue
        if s.startswith("</dependencyManagement>"):
            in_dep_mgmt = False
            continue

        if in_props:
            m = prop_re.match(s)
            if m:
                line_map[idx] = ("prop", m.group(1))
        elif in_dep_mgmt:
            if s.startswith("<dependency>"):
                in_dep = True
                dep_lines = []
                dep_artifact = ""
            elif s.startswith("</dependency>"):
                if dep_artifact:
                    for dl in dep_lines:
                        line_map[dl] = ("dep_version", dep_artifact)
                in_dep = False
            elif in_dep:
                am = art_re.match(s)
                if am:
                    dep_artifact = am.group(1).strip()
                elif ver_re.match(s):
                    dep_lines.append(idx)
    return line_map


def analyze_root_pom_diff(
    root: Path,
    diff_text: str,
    root_props: set[str],
    prop_to_artifacts: dict[str, set[str]],
    prop_to_bom_groups: dict[str, set[str]],
    artifact_to_modules: dict[str, set[str]],
    group_to_modules: dict[str, set[str]],
    prop_to_modules: dict[str, set[str]],
) -> tuple[bool, set[str], list[str]]:
    """Return (triggers_core, affected_plugin_names, reasons) from root pom.xml diff."""
    if not diff_text.strip():
        return False, set(), []

    line_map = index_root_pom_lines(root)
    hunk_re = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,\d+)? @@")
    prop_tag_re = re.compile(r"^<([A-Za-z0-9_.-]+)>[^<]*</\1>$")
    ver_tag_re = re.compile(r"^<version>([^<]+)</version>$")

    touched_props: set[str] = set()
    touched_artifacts: set[str] = set()
    structural_change = False

    new_line = 0
    for raw in diff_text.splitlines():
        if raw.startswith(("diff ", "index ", "--- ", "+++ ")):
            continue
        hm = hunk_re.match(raw)
        if hm:
            new_line = int(hm.group(1))
            continue
        if raw.startswith(" "):
            new_line += 1
            continue
        if raw.startswith("+"):
            content = raw[1:].strip()
            info = line_map.get(new_line)
            if info and info[0] == "prop":
                touched_props.add(info[1])
            elif info and info[0] == "dep_version":
                touched_artifacts.add(info[1])
            else:
                pm = prop_tag_re.match(content)
                if pm and pm.group(1) in root_props:
                    touched_props.add(pm.group(1))
                else:
                    structural_change = True
            new_line += 1
        elif raw.startswith("-"):
            content = raw[1:].strip()
            pm = prop_tag_re.match(content)
            vm = ver_tag_re.match(content)
            if pm and pm.group(1) in root_props:
                touched_props.add(pm.group(1))
            elif vm:
                for p in PROP_REF_RE.findall(vm.group(1)):
                    touched_props.add(p)
            elif not content:
                pass
            else:
                structural_change = True

    if structural_change:
        return True, set(), ["pom.xml: structural change outside version properties"]

    affected_modules: set[str] = set()
    unmapped_props: set[str] = set()
    for prop in sorted(touched_props):
        mods = set(prop_to_modules.get(prop, set()))
        for art in prop_to_artifacts.get(prop, set()):
            mods.update(artifact_to_modules.get(art, set()))
        for grp in prop_to_bom_groups.get(prop, set()):
            mods.update(group_to_modules.get(grp, set()))
        if not mods:
            unmapped_props.add(prop)
        affected_modules.update(mods)

    unmapped_artifacts: set[str] = set()
    for art in sorted(touched_artifacts):
        mods = artifact_to_modules.get(art, set())
        if not mods:
            unmapped_artifacts.add(art)
        affected_modules.update(mods)

    if unmapped_props or unmapped_artifacts:
        detail = sorted(unmapped_props | unmapped_artifacts)
        return True, set(), [f"pom.xml: unmapped version change {detail}"]

    triggers_core = False
    plugins: set[str] = set()
    reasons: list[str] = []
    for mod in sorted(affected_modules):
        if mod == "core" or mod.startswith("lib/") or mod == "server":
            triggers_core = True
            reasons.append(f"pom.xml: dependency update affects {mod}")
        elif mod.startswith("plugin/"):
            plug = mod.split("/", 2)[-1]
            plugins.add(plug)
            reasons.append(f"pom.xml: dependency update affects {plug}")

    return triggers_core, plugins, reasons


def git_changed_files(root: Path, base: str, head: str) -> list[str]:
    out = subprocess.check_output(
        ["git", "diff", "--name-only", f"{base}...{head}"],
        cwd=root,
        text=True,
    )
    return [line.strip() for line in out.splitlines() if line.strip()]


def git_pom_diff(root: Path, base: str, head: str) -> str:
    return subprocess.check_output(
        ["git", "diff", "-U0", f"{base}...{head}", "--", "pom.xml"],
        cwd=root,
        text=True,
    )


def build_service_matrix(case_names: list[str], cases: dict[str, dict]) -> list[dict[str, str]]:
    grouped: dict[str, list[str]] = {}
    for cname in case_names:
        svc_key = " ".join(cases[cname]["services"])
        grouped.setdefault(svc_key, []).append(cname)
    return [{"service": svc_key, "cases": " ".join(cnames)} for svc_key, cnames in grouped.items()]


def main() -> int:
    parser = argparse.ArgumentParser(description="Select E2E suites and cases.")
    parser.add_argument("--base", default=None, help="Git base ref for diff")
    parser.add_argument("--head", default="HEAD", help="Git head ref for diff")
    parser.add_argument("--files", nargs="*", default=None, help="Explicit changed file paths")
    parser.add_argument("--pom-diff-file", default=None, help="File containing pom.xml diff")
    parser.add_argument("--mode", choices=["auto", "core", "plugins", "all"], default="auto")
    parser.add_argument("--cases", default="", help="Optional case globs (comma/space separated)")
    parser.add_argument("--github-output", default=None, help="Path to $GITHUB_OUTPUT")
    args = parser.parse_args()

    root = Path(__file__).resolve().parent.parent
    cases = discover_cases(root)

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

    core_plugins: set[str] = set()
    for name in core_case_names:
        core_plugins.update(cases[name]["plugins"])

    run_core = False
    selected_core_cases: list[str] = []
    selected_local_plugins: list[str] = []
    selected_service_plugins: list[str] = []
    reasons: list[str] = []

    manual_globs = split_tokens(args.cases)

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
                reasons.append(f"mode={args.mode} runs full core suite")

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
            elif args.base:
                changed = git_changed_files(root, args.base, args.head)
            else:
                changed = git_changed_files(root, "HEAD~1", "HEAD")

            touched_plugins: set[str] = set()
            touched_local_cases: set[str] = set()
            touched_service_cases: set[str] = set()
            touched_services: set[str] = set()
            harness_for_local_plugins = False
            harness_for_service_plugins = False

            for f in changed:
                if f in CORE_TRIGGER_FILES or any(f.startswith(p) for p in CORE_TRIGGER_PREFIXES):
                    run_core = True
                    reasons.append(f"core/harness change: {f}")

                if any(f == p or f.startswith(p) for p in HARNESS_LOCAL_PLUGIN_TRIGGERS):
                    harness_for_local_plugins = True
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
                    if cname in cases:
                        if cases[cname]["tier"] == "core":
                            run_core = True
                            reasons.append(f"core case changed: {cname}")
                        elif not cases[cname]["dbs"]:
                            if cases[cname]["services"]:
                                touched_service_cases.add(cname)
                                reasons.append(f"service plugin case changed: {cname}")
                            else:
                                touched_local_cases.add(cname)
                                reasons.append(f"plugin case changed: {cname}")

                pm = PLUGIN_PATH_RE.match(f)
                if pm:
                    plug = pm.group(1)
                    touched_plugins.add(plug)
                    if plug in core_plugins:
                        run_core = True
                        reasons.append(f"core plugin changed: {plug}")

                if f == "pom.xml":
                    if args.pom_diff_file:
                        diff_text = Path(args.pom_diff_file).read_text(encoding="utf-8")
                    elif args.base:
                        diff_text = git_pom_diff(root, args.base, args.head)
                    else:
                        diff_text = "" if args.files is not None else git_pom_diff(root, "HEAD~1", "HEAD")

                    if diff_text.strip():
                        (
                            root_props,
                            prop_to_art,
                            prop_to_bom,
                            art_to_mod,
                            grp_to_mod,
                            prop_to_mod,
                        ) = build_maven_maps(root)
                        pom_core, pom_plugins, pom_reasons = analyze_root_pom_diff(
                            root,
                            diff_text,
                            root_props,
                            prop_to_art,
                            prop_to_bom,
                            art_to_mod,
                            grp_to_mod,
                            prop_to_mod,
                        )
                        reasons.extend(pom_reasons)
                        if pom_core:
                            run_core = True
                        for plug in pom_plugins:
                            touched_plugins.add(plug)
                            if plug in core_plugins:
                                run_core = True
                    elif args.files is not None:
                        run_core = True
                        reasons.append("pom.xml changed without diff context")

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
