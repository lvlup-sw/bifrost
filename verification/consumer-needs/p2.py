"""Acceptance runner for the revised P2 matrix on stack 587."""
import argparse
import hashlib
import json
import os
import re
import subprocess
from pathlib import Path

import ledger
import p1

PLAN = p1.ROOT / "docs/plans/2026-12-17-stack-587-p2.md"
CATALOG = p1.ROOT / "docs/testing/evidence/p1-587/disposition.csv"
CONTROL = "59a77dda88ace8598725d3982db8a4a3fe16f641"


def planned():
    catalog = ledger.read_csv(CATALOG)
    if len(catalog) != 500 or len({r["GitHub handle"].casefold() for r in catalog}) != 500:
        raise ValueError("Expected one record per account")
    selected = {r["ID"]: r for r in catalog if
                (r["Disposition"] == "Later" and r["Original area"] == "Diagnostics") or
                (r["Disposition"] == "Unscheduled" and r["Capability"] in
                 ("Crash recovery and failover", "Run inspection and intervention"))}
    matrix = re.findall(r"^\| \[(\d+)\]\(([^)]+)\) \| `(\w+)` \| (\w+) \| \*\*(\w+)\.\*\* [^|]+ \| ([^|]+) \| ([^|]+) \|$",
                        PLAN.read_text(), re.M)
    p1.exact([r[0] for r in matrix], selected.keys())
    if len(matrix) != 50 or len({r[2] for r in matrix}) != 50:
        raise ValueError("Expected 50 unique tests")
    for key, source, test, fit, assessment, need, criterion in matrix:
        row = selected[key]
        if (source, fit, need) != (row["Developer evidence"], row["Current fit"], row["Need"]):
            raise ValueError(f"Changed consumer {key}")
        yield dict(id=key, account=row["GitHub handle"], source=source, test=test, fit=fit,
                   assessment=assessment, need=need, criterion=criterion)


def cases(manifest=p1.HERE / "p2.csv"):
    rows = ledger.read_csv(manifest)
    for spec, case in zip(planned(), rows, strict=True):
        variants = case["variants"].split("|")
        if (any(case[k] != v for k, v in spec.items()) or not all(variants)
                or len(set(variants)) != len(variants)
                or not re.fullmatch(r"Bifrost[.\w]+\.Tests", case["project"])):
            raise ValueError(f"Changed P2 case {case['id']}")
    return rows


def discover(listing, rows):
    names = {row["test"] for row in rows}
    p1.exact([s.strip() for s in listing.splitlines() if s.strip().split("(")[0] in names], p1.names(rows))


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def run(out, rows):
    import p2ledger

    revision = p1.revision()
    if not p1.clean():
        raise ValueError("Commit changes before recording acceptance evidence")
    out.mkdir()
    (out / "revision.txt").write_text(revision + "\n")
    hashes = {}
    for project in sorted({row["project"] for row in rows}):
        selected = [row for row in rows if row["project"] == project]
        folder = out / project
        folder.mkdir()
        pattern = "/*/*/*/(" + "|".join(row["test"] for row in selected) + ")"
        flags = ["--treenode-filter", pattern, "--results-directory", str(folder)]
        env = dict(os.environ, BIFROST_P2_PROBES="1", BIFROST_EVIDENCE=str(folder), BIFROST_REVISION=revision)
        cmd = ["dotnet", "run", "--project", "tests/" + project, "-c", "Release"]
        listing = subprocess.check_output(cmd + ["--", "--list-tests", *flags], cwd=p1.ROOT, text=True, env=env)
        (folder / "discovery.txt").write_text(listing)
        discover(listing, selected)
        subprocess.run(cmd + ["--no-build", "--", *flags, "--report-trx", "--report-trx-filename",
                              "matrix.trx"], check=True, cwd=p1.ROOT, env=env)
        p1.results(folder / "matrix.trx", p1.names(selected))
        for name in ("matrix.trx", "discovery.txt"):
            hashes[project + "/" + name] = digest(folder / name)
        for row in selected:
            if row["id"] in {"115", "313"}:
                name = row["id"] + ".json"
                p2ledger.measurements(folder / name, revision)
                hashes[project + "/" + name] = digest(folder / name)
    if p1.revision() != revision or not p1.clean():
        raise ValueError("Candidate changed during execution")
    (out / "passed.json").write_text(json.dumps(dict(revision=revision, cases=rows, hashes=hashes), indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("--ids")
    args = parser.parse_args()
    rows = cases()
    if args.ids:
        ids = args.ids.split(",")
        rows = [r for r in rows if r["id"] in ids]
        p1.exact([r["id"] for r in rows], ids)
    run(args.out.resolve(), rows)
