"""Run the enrolled TypeScript checks on the revision identified by CI."""

import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

RECORD = "tools/conventions/enrollment.json"
DRIVER = "tools/conventions/typescript/run.mjs"
OUTPUT = Path(".lvlup/ts-conventions")


def git(root, *args):
    result = subprocess.run(["git", "--no-replace-objects", "-C", root, *args], capture_output=True)
    if result.returncode:
        raise ValueError(result.stderr.decode(errors="replace").strip() or f"git {args[0]} failed")
    return result.stdout


def revision(root, env):
    tested = git(root, "rev-parse", "HEAD").decode().strip()
    if env.get("BUILDKITE_COMMIT"):
        expected = env["BUILDKITE_COMMIT"]
        is_pr = bool(re.fullmatch(r"refs/pull/[1-9][0-9]*/merge", env.get("BUILDKITE_REFSPEC", "")))
        if not is_pr and (env.get("BUILDKITE_PIPELINE_SLUG", "").endswith("-pr-run")
                          or env.get("BUILDKITE_PULL_REQUEST", "false") not in ("false", "")):
            raise ValueError("Expected the admitted refs/pull/<number>/merge refspec")
        parents = None
    elif env.get("GITHUB_SHA"):
        expected = env["GITHUB_SHA"]
        event = json.loads(Path(env["GITHUB_EVENT_PATH"]).read_text())
        kind = env.get("GITHUB_EVENT_NAME")
        if kind not in ("push", "pull_request"):
            raise ValueError(f"Unsupported GitHub event {kind}")
        is_pr = kind == "pull_request"
        if is_pr:
            pr = event["pull_request"]
            parents = [pr["base"]["sha"], pr["head"]["sha"]]
            if env.get("GITHUB_REF") != f"refs/pull/{event['number']}/merge":
                raise ValueError("Expected GitHub's tested PR merge ref")
        elif event["after"] != expected:
            raise ValueError("Push event commit differs from GITHUB_SHA")
        else:
            parents = None
    else:
        raise ValueError("Missing Buildkite or GitHub commit identity")
    if tested != expected:
        raise ValueError("Checked out commit differs from the CI revision")
    info = {"tested": tested, "base": None, "head": None, "source": tested,
            "event": "pull_request" if is_pr else "push"}
    if not is_pr:
        return info, None
    headers = git(root, "cat-file", "-p", tested).split(b"\n\n", 1)[0]
    ids = [line[7:].decode() for line in headers.splitlines() if line.startswith(b"parent ")]
    if parents is not None and parents != ids:
        raise ValueError("Merge parents differ from GitHub event identities")
    if len(ids) != 2:
        return info, "Expected exactly two admitted merge parents"
    info.update(base=ids[0], head=ids[1])
    try:
        for value in ids:
            git(root, "cat-file", "-e", value + "^{commit}")
        common = git(root, "merge-base", "--all", *ids).decode().splitlines()
        if len(common) != 1:
            raise ValueError("No unique merge base")
    except ValueError:
        return info, "Incomplete parent history or ambiguous merge base"
    info.update(source=ids[1], common=common[0])
    return info, None


def changes(root, before, after):
    fields = iter(git(root, "diff", "--name-status", "--no-ext-diff", "--find-renames",
                      "-z", before, after, "--").split(b"\0"))
    for status in fields:
        if not status:
            break
        path = os.fsdecode(next(fields))
        kind = status[:1]
        other = os.fsdecode(next(fields)) if kind in (b"R", b"C") else path
        yield (None if kind in (b"A", b"C") else path,
               None if kind == b"D" else other,
               other if kind in (b"A", b"R", b"C", b"M") else None)


def record_at(root, commit):
    if not git(root, "ls-tree", commit, "--", RECORD):
        return {"projects": []}
    return json.loads(git(root, "show", f"{commit}:{RECORD}"))


def within(path, roots):
    return any(root == "." or path == root or path.startswith(root.rstrip("/") + "/") for root in roots)


def affected(path, project):
    if path is None:
        return False
    global_inputs = ["tools/conventions", ".editorconfig", ".buildkite/pipeline.yml"]
    inputs = [str(Path(project["root"]) / name) for name in
              ("package.json", "package-lock.json", "bun.lock", "bun.lockb", ".editorconfig")]
    inputs.extend([project["tsconfig"], *project["triggers"], *project["sources"], *project["typedSources"]])
    return within(path, global_inputs + inputs)


def selection(root, ids, current):
    if "common" not in ids:
        return {p["id"]: [] for p in current["projects"]}, []
    base = record_at(root, ids["base"])
    merged = record_at(root, ids["tested"])
    impacted = set()
    for old, new, _ in changes(root, ids["base"], ids["tested"]):
        for record, path in ((base, old), (merged, new), (current, new)):
            impacted.update(p["id"] for p in record["projects"] if affected(path, p))
    destinations = [dst for _, _, dst in changes(root, ids["common"], ids["head"]) if dst is not None]
    selected = {}
    for project in current["projects"]:
        if project["id"] in impacted:
            selected[project["id"]] = [p for p in destinations
                                       if within(p, project["writable"]) and within(p, project["sources"])
                                       and not within(p, project["excluded"])]
    return selected, sorted(impacted - selected.keys())


def checkout(root, dest, sha):
    # A separate index, object namespace and work tree keep fixes out of the CI checkout.
    git(root, "clone", "--local", "--shared", "--no-checkout", "--", str(root), str(dest))
    git(dest, "checkout", "--detach", sha)


def package_env():
    # The Buildkite lane supplies the isolation boundary. Package commands need no CI credentials.
    names = ("HOME", "PATH", "TMPDIR", "TMP", "TEMP", "LANG", "LC_ALL", "TERM", "TZ",
             "XDG_CACHE_HOME", "NPM_CONFIG_CACHE", "npm_config_cache", "BUN_INSTALL_CACHE_DIR")
    return {**{key: os.environ[key] for key in names if key in os.environ}, "CI": "true"}


def command(root, project, action, files, scratch):
    report = scratch / "report.json"
    report.unlink(missing_ok=True)
    args = ["node", DRIVER, action, "--project", project, "--report", str(report)]
    if files is not None:
        input_path = scratch / "files.json"
        input_path.write_text(json.dumps(files))
        args.extend(["--files-from", str(input_path)])
    code = subprocess.run(args, cwd=root, env=package_env()).returncode
    if code not in (0, 1, 2) or not report.is_file():
        raise ValueError(f"{action} failed to produce a report (exit {code})")
    return {"exit": code, "report": json.loads(report.read_text())}


def patch_bytes(work, allowed):
    if git(work, "diff", "--cached", "--name-only", "-z"):
        raise ValueError("Conventions staged tracked edits")
    fields = iter(git(work, "diff", "--raw", "--no-renames", "-z", "HEAD", "--").split(b"\0"))
    for meta in fields:
        if not meta:
            break
        old_mode, new_mode, _, _, status = meta.split()
        path = os.fsdecode(next(fields))
        if path not in allowed or old_mode[1:] != new_mode or new_mode not in (b"100644", b"100755") or status != b"M":
            raise ValueError(f"Unexpected tracked change: {path}")
    return git(work, "diff", "--no-color", "--no-ext-diff", "--no-textconv", "--binary", "HEAD", "--")


def prepare_output(root):
    out = root / OUTPUT
    if out.parent.is_symlink() or out.is_symlink():
        raise ValueError("CI artifact directory may not be a symlink")
    if git(root, "ls-files", "-z", "--", str(OUTPUT)):
        raise ValueError("CI artifact directory must be untracked")
    if out.exists():
        shutil.rmtree(out)
    out.mkdir(parents=True)
    return out


def execute(root, scratch, env, summary):
    ids, missing = revision(root, env)
    summary.update(ids)
    if missing:
        summary["errors"].append(missing + "; scanning the tested merge read-only")
    source = ids["source"]
    record = record_at(root, source)
    summary["revision"] = record["revision"]
    selected, removed = selection(root, ids, record)
    summary["absentAtSource"] = removed
    if not selected:
        if missing:
            return 2
        summary["patch"] = {"status": "empty" if ids["event"] == "pull_request" else "not-applicable"}
        return 0
    work = scratch / "source"
    checkout(root, work, source)
    installed = set()
    allowed = set()
    worst = 2 if missing else 0
    for project in record["projects"]:
        name = project["id"]
        if name not in selected:
            continue
        result = {"id": name}
        summary["projects"].append(result)
        try:
            folder = (work / project["root"]).resolve()
            if not folder.is_relative_to(work):
                raise ValueError("Install root escapes the source checkout")
            install = tuple(project["install"])
            if (folder, install) not in installed:
                before = patch_bytes(work, allowed)
                subprocess.run(install, cwd=folder, check=True, env=package_env())
                if patch_bytes(work, allowed) != before:
                    raise ValueError("Locked install changed tracked files")
                installed.add((folder, install))
            files = selected[name]
            if files:
                files = [path for path in files if re.search(r"\.(?:[cm]?ts|tsx)$", path, re.I)
                         and (work / path).is_file() and not (work / path).is_symlink()]
            if files:
                allowed.update(files)
                result["fix"] = command(work, name, "fix", files, scratch)
                worst = max(worst, result["fix"]["exit"])
            before = patch_bytes(work, allowed)
            result["check"] = command(work, name, "check", None, scratch)
            if patch_bytes(work, allowed) != before:
                raise ValueError("Read-only check modified tracked files")
            worst = max(worst, result["check"]["exit"])
        except (KeyError, OSError, TypeError, ValueError, subprocess.CalledProcessError) as exc:
            result["error"] = str(exc)
            worst = 2
    diff = patch_bytes(work, allowed)
    if worst < 2 and diff:
        if ids["event"] != "pull_request" or source != ids["head"]:
            raise ValueError("Patch requires verified PR head")
        clean = scratch / "clean"
        checkout(root, clean, source)
        candidate = scratch / "fixes.patch"
        candidate.write_bytes(diff)
        git(clean, "apply", "--check", "--", str(candidate))
        (root / OUTPUT / "fixes.patch").write_bytes(diff)
        summary["patch"] = {"status": "available", "appliesTo": source}
        worst = max(worst, 1)
    elif worst < 2:
        summary["patch"] = {"status": "empty" if ids["event"] == "pull_request" else "not-applicable"}
    return worst


def run(root, env):
    out = prepare_output(root)
    summary = {"projects": [], "errors": [], "patch": {"status": "unavailable"}}
    try:
        with tempfile.TemporaryDirectory(prefix="ts-conventions-") as temp:
            code = execute(root, Path(temp), env, summary)
    except (KeyError, OSError, TypeError, ValueError, subprocess.CalledProcessError) as exc:
        summary["errors"].append(str(exc))
        code = 2
    summary["status"] = ("clean", "findings", "incomplete")[code]
    (out / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))
    return code


if __name__ == "__main__":
    sys.exit(run(Path.cwd().resolve(), os.environ))
