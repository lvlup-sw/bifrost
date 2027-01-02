"""Current kernel checks for #581. Never write historical ratings or certify the catalogue."""
import argparse
import hashlib
import json
import os
import re
import subprocess
from pathlib import Path

import ledger
import p1

MANIFEST = p1.HERE / "current.csv"


def digest(path):
    if not path.is_file() or path.is_symlink() or not path.stat().st_size:
        raise ValueError(f"Missing or empty evidence file {path}")
    return hashlib.sha256(path.read_bytes()).hexdigest()


def runtime_files(project):
    names = [project, "Bifrost", "Bifrost.Durable"]
    if project == "Bifrost.Server.Tests":
        names.append("Bifrost.Server")
    return {name + ".dll" for name in names}


def runtime_build(project, revision):
    folder = p1.ROOT / "tests" / project / "bin" / "Release" / "net10.0"
    files = {}
    for name in sorted(runtime_files(project)):
        path = folder / name
        files[name] = digest(path)
        if ("+" + revision).encode() not in path.read_bytes():
            raise ValueError(f"Stale or unidentified assembly {name}, rebuild at {revision}")
    return {"revision": revision, "files": files}


def check_build(path, project, revision):
    info = json.loads(path.read_text())
    if (info["revision"] != revision or set(info["files"]) != runtime_files(project)
            or not all(re.fullmatch("[0-9a-f]{64}", value) for value in info["files"].values())):
        raise ValueError(f"Missing or stale assembly identity for {project}")


def select(rows, requested):
    available = {r["id"] for r in rows}
    if not rows or len({r["test"] for r in rows}) != len(rows):
        raise ValueError("Missing or duplicate current tests")
    selected = available if requested is None else set(requested)
    if not selected or not selected <= available or (requested and len(requested) != len(selected)):
        raise ValueError(f"Expected distinct IDs from {sorted(available)}")
    active = [r for r in rows if r["id"] in selected]
    for row in active:
        variants = row["variants"].split("|")
        if (not re.fullmatch(r"\w+", row["test"]) or row["project"] not in
                {"Bifrost.Durable.Tests", "Bifrost.Server.Tests"} or not all(variants)
                or len(set(variants)) != len(variants)):
            raise ValueError(row)
    return active


def discovery(path, rows):
    names = {r["test"] for r in rows}
    listed = [s.strip() for s in path.read_text().splitlines() if s.strip().split("(")[0] in names]
    p1.exact(listed, p1.names(rows))


def assemble(directory, revision, selected):
    rows = select(ledger.read_csv(MANIFEST), selected)
    if (directory / "revision.txt").read_text().strip() != revision:
        raise ValueError("Source revision changed")
    files = {"revision.txt": digest(directory / "revision.txt")}
    sources = {row["test"]: ledger.location(row, revision) for row in rows}
    for project in sorted({r["project"] for r in rows}):
        cases = [r for r in rows if r["project"] == project]
        for filename in ("discovery.txt", "matrix.trx", "run.log", "binaries.json"):
            name = project + "/" + filename
            files[name] = digest(directory / name)
        check_build(directory / project / "binaries.json", project, revision)
        discovery(directory / project / "discovery.txt", cases)
        p1.results(directory / project / "matrix.trx", p1.names(cases))
    return dict(scope="current-kernel-only", catalogue_certified=False, revision=revision,
                manifest_sha256=digest(MANIFEST), ids=sorted({row["id"] for row in rows}),
                cases=rows, variants=p1.names(rows), sources=sources, artifacts=files)


def run(directory, requested, no_build, serial):
    revision = p1.revision()
    rows = select(ledger.read_csv(MANIFEST), requested)
    if not p1.clean():
        raise ValueError("Commit the candidate before recording evidence")
    if not os.environ.get("BIFROST_ALLOCATION_TEST_CONN"):
        raise ValueError("An isolated PostgreSQL workload is required")
    directory.mkdir()
    (directory / "revision.txt").write_text(revision + "\n")
    for project in sorted({r["project"] for r in rows}):
        cases = [r for r in rows if r["project"] == project]
        location = directory / project
        location.mkdir()
        cmd = ["dotnet", "run", "--project", "tests/" + project, "-c", "Release"]
        if not no_build:
            subprocess.run(["dotnet", "build", "tests/" + project, "-c", "Release"], cwd=p1.ROOT, check=True)
        before = runtime_build(project, revision)
        (location / "binaries.json").write_text(json.dumps(before, indent=2) + "\n")
        pattern = "/*/*/*/(" + "|".join(r["test"] for r in cases) + ")"
        cmd += ["--no-build", "--", "--treenode-filter", pattern, "--results-directory", str(location)]
        if serial:
            cmd += ["--maximum-parallel-tests", "1"]
        with (location / "discovery.txt").open("x") as output:
            subprocess.run(cmd + ["--list-tests"], cwd=p1.ROOT, stdout=output, stderr=subprocess.STDOUT, check=True)
        discovery(location / "discovery.txt", cases)
        with (location / "run.log").open("x") as output:
            subprocess.run(cmd + ["--report-trx", "--report-trx-filename", "matrix.trx", "--output", "Detailed"],
                           cwd=p1.ROOT, stdout=output, stderr=subprocess.STDOUT, check=True)
        if before != runtime_build(project, revision):
            raise ValueError(f"Assembly contents changed during {project}")
    if p1.revision() != revision or not p1.clean():
        raise ValueError("Source changed while running the matrix")
    report = assemble(directory, revision, requested)
    (directory / "current.json").write_text(json.dumps(report, indent=2) + "\n")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--ids", help="Comma-separated current criterion IDs. Omit to require every current variant.")
    parser.add_argument("--check", action="store_true", help="Revalidate the recorded artifacts against HEAD")
    parser.add_argument("--no-build", action="store_true", help="Use the clean prebuilt candidate")
    parser.add_argument("--serial", action="store_true")
    args = parser.parse_args()
    path = args.directory.resolve()
    ids = args.ids.split(",") if args.ids is not None else None
    if args.check:
        report = assemble(path, p1.revision(), ids)
        if report != json.loads((path / "current.json").read_text()):
            raise ValueError("Manifest, selection or artifacts changed")
    else:
        report = run(path, ids, args.no_build, args.serial)
    print(f"Passed {len(report['variants'])} current variants for {report['ids']}. No catalogue certification.")
