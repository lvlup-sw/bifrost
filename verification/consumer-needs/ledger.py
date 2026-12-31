"""Build the P1 evidence ledger and the full disposition from clean verifier runs."""

import argparse
from collections import Counter
import csv
import hashlib
import json
from pathlib import Path
import re
import subprocess
import xml.etree.ElementTree as ET

import p1
import ratings


def read_csv(path):
    with path.open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def write_csv(path, rows):
    with path.open("x", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def evidence(directory, manifest, revision):
    report = json.loads((directory / "passed.json").read_text())
    if report["revision"] != revision or (directory / "revision.txt").read_text().strip() != revision:
        raise ValueError(f"Stale verification run {directory}")
    if not report["cases"]:
        raise ValueError(f"Empty verification run {directory}")
    checked = {}
    for project in sorted({case["project"] for case in report["cases"]}):
        selected = [case for case in report["cases"] if case["project"] == project]
        if any(case["id"] not in manifest or manifest[case["id"]]["project"] != project for case in selected):
            raise ValueError(f"Unknown consumer or incorrect project in {directory}")
        folder = directory / project
        trx = folder / "matrix.trx"
        for row in selected:
            key = row["id"]
            expected = manifest[key].copy()
            if expected["paired"] == "1":
                expected["sha256"] = p1.check_samples(folder, expected, revision)
            if row != expected or key in checked:
                raise ValueError(f"Unexpected or repeated evidence for {key}")
            checked[key] = (directory.name, hashlib.sha256(trx.read_bytes()).hexdigest(), row.get("sha256", ""))
        p1.results(trx, p1.names(selected))
    return checked


def location(row, revision):
    prefix = "tests/" + row["project"]
    result = subprocess.run(
        ["git", "grep", "-nE", r"public (async )?(Task|ValueTask|void) " + row["test"] + r"\(", revision,
         "--", prefix], cwd=p1.ROOT, text=True, stdout=subprocess.PIPE)
    if result.returncode not in (0, 1):
        result.check_returncode()
    found = result.stdout.splitlines()
    if len(found) != 1:
        raise ValueError(f"Expected one source for {row['test']} at {revision}, found {found}")
    _, path, line, _ = found[0].split(":", 3)
    return f"{path}#L{line}"


def portable_results(trx):
    """Keep execution evidence without publishing console output or machine identifiers."""
    results = ET.Element("Results")
    for result in ET.parse(trx).findall(".//{*}UnitTestResult"):
        ET.SubElement(results, "UnitTestResult", {key: result.attrib[key] for key in
                      ("testName", "outcome", "duration", "startTime", "endTime") if key in result.attrib})
    ET.indent(results)
    return ET.tostring(results, encoding="utf-8") + b"\n"


def bundle(output, ledger, directories):
    sources = {folder.name: folder for folder in directories}
    if len(sources) != len(directories) or any(not re.fullmatch(r"[\w-]+", key) for key in sources):
        raise ValueError("Use distinct output folder names with letters, digits, underscores or dashes")
    for row in ledger:
        row["original_trx_sha256"] = row["trx_sha256"]
        if not row["artifact"]:
            continue
        name, project, _ = Path(row["artifact"]).parts
        src = sources[name] / project
        target = output / row["artifact"]
        target.parent.mkdir(parents=True, exist_ok=True)
        if not target.exists():
            raw = src / "matrix.trx"
            if hashlib.sha256(raw.read_bytes()).hexdigest() != row["original_trx_sha256"]:
                raise ValueError(f"Changed results in {src}")
            target.write_bytes(portable_results(raw))
        row["trx_sha256"] = hashlib.sha256(target.read_bytes()).hexdigest()
        if row["samples"]:
            sample = output / row["samples"]
            raw = (src / sample.name).read_bytes()
            if hashlib.sha256(raw).hexdigest() != row["samples_sha256"]:
                raise ValueError(f"Changed sample {sample.name}")
            sample.write_bytes(raw)


def build(output, revision, directories, partial=False, portable=False):
    if not re.fullmatch("[a-f0-9]{40}", revision):
        raise ValueError("Use a full commit hash")
    cases = {row["id"]: row for row in p1.cases()}
    scope = read_csv(p1.HERE / "p1-scope.csv")
    p1.exact([r["id"] for r in scope], cases.keys())
    notes = {r["id"]: r for r in scope}
    runs = {}
    for folder in directories:
        accepted = evidence(folder, cases, revision)
        if runs.keys() & accepted.keys():
            raise ValueError(f"Multiple runs selected for {runs.keys() & accepted.keys()}")
        runs.update(accepted)
    if not partial:
        p1.exact(runs.keys(), cases.keys())

    catalog = ratings.before("P1")
    if len({row["GitHub handle"].casefold() for row in catalog}) != 500 or len(catalog) != 500:
        raise ValueError("Expected one sample per account")
    by_id = {row["ID"]: row for row in catalog}
    ledger = []
    for key, row in cases.items():
        sample = by_id[key]
        name, trx_digest, raw_digest = runs.get(key, ("", "", ""))
        verified = key in runs
        test = location(row, revision) if verified else ""
        path = name + "/" + row["project"] + "/" if verified else ""
        ledger.append(dict(id=key, source=row["source"], commit=revision, test=row["test"], file=test,
                           variants=row["variants"], outcome="Passed" if verified else "Unverified",
                           artifact=path + "matrix.trx" if verified else "", trx_sha256=trx_digest,
                           samples=path + key + ".json" if raw_digest else "", samples_sha256=raw_digest,
                           scope=notes[key]["scope"], boundary=notes[key]["boundary"]))
        if verified:
            sample.update({"Current fit": "Supported", "Disposition": "Demonstrate",
                           "Scope or gap": notes[key]["scope"] + " " + notes[key]["boundary"],
                           "Bifrost evidence": test, "Assessment basis": "P1 at " + revision[:12]})
    output.mkdir()
    if portable:
        bundle(output, ledger, directories)
    write_csv(output / "p1-ledger.csv", ledger)
    write_csv(output / "disposition.csv", catalog)
    print(f"Verified {len(runs)}/68. Catalog totals {dict(Counter(row['Current fit'] for row in catalog))}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("revision")
    parser.add_argument("runs", nargs="+", type=Path)
    parser.add_argument("--partial", action="store_true", help="Preserve the P0 fit of every unverified row")
    parser.add_argument("--portable", action="store_true", help="Include test outcomes and paired reports under the ledger")
    opts = parser.parse_args()
    build(opts.output, opts.revision, opts.runs, opts.partial, opts.portable)
