"""Execute a fresh P1 acceptance run. Each output directory is write-once."""

import argparse
import collections
import csv
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import xml.etree.ElementTree as ET

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
PLAN = ROOT / "docs/plans/2026-12-15-stack-587-p1.md"
CATALOG = ROOT / "docs/research/2026-12-15-stack-579-disposition.csv"


def cases(manifest=HERE / "p1.csv"):
    planned = re.findall(r"^\| \[(\d+)\]\(([^)]+)\) \| `(\w+)`", PLAN.read_text(), re.M)
    with CATALOG.open() as f:
        sources = {r["ID"]: r["Developer evidence"] for r in csv.DictReader(f)}
    with manifest.open() as f:
        rows = list(csv.DictReader(f))
    if (len(rows) != 68 or len({r["id"] for r in rows}) != 68 or len({r["test"] for r in rows}) != 68
            or [(r["id"], r["source"], r["test"]) for r in rows] != planned):
        raise ValueError("Expected the 68 distinct P1 IDs, links and test names in plan order")
    for row in rows:
        variants = row["variants"].split("|")
        if (sources[row["id"]] != row["source"] or row["paired"] not in {"0", "1"}
                or not re.fullmatch(r"Bifrost[.\w]+\.Tests", row["project"])
                or len(set(variants)) != len(variants) or not all(variants)):
            raise ValueError(row)
    return rows


def names(rows):
    return [r["test"] + ("" if v == "default" else "(" + v + ")")
            for r in rows for v in r["variants"].split("|")]


def exact(observed, expected):
    if collections.Counter(observed) != collections.Counter(expected):
        raise ValueError(f"Expected {expected}, found {observed}")


def results(path, expected):
    items = ET.parse(path).findall(".//{*}UnitTestResult")
    exact([item.attrib["testName"] for item in items], expected)
    for item in items:
        if item.attrib["outcome"] != "Passed":
            raise ValueError(f"{path}: {item.attrib['testName']} {item.attrib['outcome']}")


def check_samples(directory, row, revision):
    path = directory / (row["id"] + ".json")
    data = json.loads(path.read_text())
    if data["revision"] != revision or data["id"] != row["id"]:
        raise ValueError(f"{path}: wrong revision or consumer")
    if not data["cells"]:
        raise ValueError(f"{path}: missing trials")
    for cell in data["cells"]:
        if [p["order"] for p in cell["pairs"]] != ["AB", "BA"] * 3:
            raise ValueError(f"{path}: expected six counterbalanced pairs")
        for pair in cell["pairs"]:
            if not all(pair[k] for k in ("A", "B")):
                raise ValueError(f"{path}: missing measurements")
            if row["id"] in ("127", "140", "415"):
                for label in ("A", "B"):
                    run = pair[label]
                    name = run["samples"]
                    if not re.fullmatch(r"[0-9-]+[AB]\.json\.gz", name):
                        raise ValueError(f"{path}: invalid sample filename")
                    if hashlib.sha256((directory / name).read_bytes()).hexdigest() != run["sha256"]:
                        raise ValueError(f"{path}: changed dispatch samples in {name}")
    return hashlib.sha256(path.read_bytes()).hexdigest()


def revision():
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()


def clean():
    return not subprocess.check_output(["git", "status", "--porcelain", "--", ".", ":(exclude).codex"],
                                       cwd=ROOT, text=True).strip()


def main(args):
    parser = argparse.ArgumentParser()
    parser.add_argument("out", type=Path)
    parser.add_argument("--ids", help="Comma-separated consumer IDs for a focused run")
    options = parser.parse_args(args)
    rows = cases()
    if options.ids:
        subset = options.ids.split(",")
        rows = [row for row in rows if row["id"] in subset]
        exact([row["id"] for row in rows], subset)
    commit = revision()
    if not clean():
        raise ValueError("Commit the changes before recording acceptance evidence")
    out = options.out.resolve()
    out.mkdir()
    (out / "revision.txt").write_text(commit + "\n")
    for project in sorted({row["project"] for row in rows}):
        selected = [row for row in rows if row["project"] == project]
        folder = out / project
        folder.mkdir()
        cmd = ["dotnet", "run", "--project", "tests/" + project, "-c", "Release"]
        pattern = "/*/*/*/(" + "|".join(row["test"] for row in selected) + ")"
        flags = ["--treenode-filter", pattern, "--results-directory", str(folder)]
        env = dict(os.environ, BIFROST_P1_PROBES="1", BIFROST_EVIDENCE=str(folder), BIFROST_REVISION=commit)
        listing = subprocess.check_output(cmd + ["--", "--list-tests", *flags], cwd=ROOT, text=True, env=env)
        (folder / "discovery.txt").write_text(listing)
        expected = names(selected)
        exact([s.strip() for s in listing.splitlines() if s.strip().split("(")[0] in
               {r["test"] for r in selected}], expected)
        subprocess.run(cmd + ["--no-build", "--", *flags, "--report-trx", "--report-trx-filename",
                              "matrix.trx"], check=True, cwd=ROOT, env=env)
        results(folder / "matrix.trx", expected)
        for row in selected:
            if row["paired"] == "1":
                row["sha256"] = check_samples(folder, row, commit)
    if revision() != commit or not clean():
        raise ValueError("Source changed during validation")
    (out / "passed.json").write_text(json.dumps(dict(revision=commit, cases=rows), indent=2))
    print(f"{len(rows)}/68 P1 criteria passed at {commit}")
