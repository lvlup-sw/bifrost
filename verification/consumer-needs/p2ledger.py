"""Recompute P2 dispositions from exact discovery, retained TRX results and paired evidence."""
import argparse
import hashlib
import subprocess
import json
import math
import re
import statistics
from pathlib import Path

import ledger
import p1
import p2


def measurements(path, revision, require_pass=True):
    data = json.loads(path.read_text())
    if data["id"] != path.stem or data["revision"] != revision:
        raise ValueError("Wrong measurement revision or consumer")
    if path.stem == "115":
        sent, received = data["produced"], data["received"]
        if not (5000 <= data["pausedMs"] and 95 <= data["backlog"] <= 200 and
                0 <= data["resumeMs"] <= 5000 and 0 <= data["clearMs"] <= 15000 and
                len(sent) == len(set(sent)) == 200 and len(received) == 201 and set(sent) < received.keys()):
            raise ValueError("Invalid or incomplete backlog measurements")
        return {}
    if path.stem != "313" or data["baseline"] != p2.CONTROL or data["hash"] != hashlib.sha256(
            subprocess.check_output(["git", "show", revision + ":tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.BenchmarkArm.cs"], cwd=p1.ROOT)).hexdigest():
        raise ValueError("Wrong control or benchmark driver")
    samples = {}
    for row in data["results"]:
        key = row["Scale"], row["Pair"], row["Arm"]
        if key in samples or row["Order"] != ("AB" if row["Pair"] % 2 == 0 else "BA"):
            raise ValueError("Duplicate trial or invalid order")
        stats = {}
        for field, size in [("Render", 5), ("Refresh", 100), ("Search", 105)]:
            values = row[field]
            if len(values) != size or not all(math.isfinite(x) and x > 0 for x in values):
                raise ValueError("Invalid or missing timing")
            stats[field] = sorted(values)[math.ceil(.95 * len(values)) - 1]
        stats["Dispatch"] = row["Completed"] / row["Seconds"]
        if not math.isfinite(stats["Dispatch"]) or stats["Dispatch"] <= 0:
            raise ValueError("Invalid dispatch")
        samples[key] = stats
    if set(samples) != {(s, i, a) for s in [70, 700] for i in range(6) for a in "AB"}:
        raise ValueError("Missing paired measurements")
    groups = {}
    for scale in [70, 700]:
        for order, indices in [("AB", range(0, 6, 2)), ("BA", range(1, 6, 2)), ("both", range(6))]:
            stats = {k: statistics.median(samples[scale, i, "B"][k] / samples[scale, i, "A"][k] for i in indices)
                     for k in ("Render", "Refresh", "Dispatch")}
            stats["Search"] = max(samples[scale, i, "B"]["Search"] for i in indices)
            groups[f"{scale}-{order}"] = stats
            if require_pass and exceeds(stats):
                raise ValueError("Performance budget exceeded")
    return groups


def evidence(folder, revision, cases):
    report = json.loads((folder / "passed.json").read_text())
    if report["revision"] != revision or (folder / "revision.txt").read_text().strip() != revision:
        raise ValueError("Stale evidence")
    found = {}
    hashes = {}
    for project in {row["project"] for row in report["cases"]}:
        selected = [r for r in report["cases"] if r["project"] == project]
        for row in selected:
            key = row["id"]
            if key in found or cases.get(key) != row:
                raise ValueError("Unknown, changed or duplicate case")
            found[key] = folder
        raw = folder / project
        p2.discover((raw / "discovery.txt").read_text(), selected)
        p1.results(raw / "matrix.trx", p1.names(selected))
        for name in ["matrix.trx", "discovery.txt"]:
            hashes[project + "/" + name] = p2.digest(raw / name)
        for key in {r["id"] for r in selected} & {"115", "313"}:
            name = key + ".json"
            measurements(raw / name, revision)
            hashes[project + "/" + name] = p2.digest(raw / name)
    if hashes != report["hashes"]:
        raise ValueError("Changed artifact")
    return found


def build(output, revision, folders, partial=False, failed=None):
    if not re.fullmatch("[0-9a-f]{40}", revision):
        raise ValueError("Supply a full candidate SHA")
    cases = {r["id"]: r for r in p2.cases()}
    scope = ledger.read_csv(p1.HERE / "p2-scope.csv")
    p1.exact([r["id"] for r in scope], cases.keys())
    notes = {r["id"]: r for r in scope}
    found = {}
    for folder in folders:
        run = evidence(folder, revision, cases)
        if found.keys() & run.keys():
            raise ValueError("Duplicate evidence assignment")
        found.update(run)
    if not partial:
        p1.exact(found.keys(), cases.keys())
    if failed:
        if not partial or "313" in found or (failed / "revision.txt").read_text().strip() != revision:
            raise ValueError("Ambiguous or stale browser trial")
        failed_browser(failed, revision, cases["313"])
        found["313"] = failed
        folders = [*folders, failed]
    catalog = ledger.read_csv(p2.CATALOG)
    by_id = {r["ID"]: r for r in catalog}
    rows = []
    for key, case in cases.items():
        note = notes[key]
        file = ledger.location(case, revision)
        sample = by_id[key]
        observed = key in found
        passed = observed and found[key] != failed
        promoted = passed and note["complete"] == "yes"
        location = found[key].name + "/" + case["project"] + "/" if observed else ""
        path = found[key] / case["project"] if observed else None
        timed = observed and key in {"115", "313"}
        rows.append(dict(id=key, account=case["account"], source=case["source"], baseline=note["baseline"],
                         test=case["test"], file=file, commit=revision, variants=case["variants"],
                         outcome="Passed" if passed else "Failed" if observed else "Unverified", artifact=location + "matrix.trx" if observed else "",
                         trx_sha256=p2.digest(path / "matrix.trx") if observed else "",
                         samples=location + key + ".json" if timed else "",
                         samples_sha256=p2.digest(path / (key + ".json")) if timed else "",
                         scope=note["scope"], boundary=note["boundary"], promoted=promoted))
        if passed:
            sample.update({"Current fit": "Supported" if promoted else "Partial",
                           "Disposition": "Demonstrate" if promoted else sample["Disposition"],
                           "Scope or gap": note["scope"] + " " + note["boundary"],
                           "Bifrost evidence": file, "Assessment basis": "P2 at " + revision[:12]})
    output.mkdir()
    ledger.bundle(output, rows, folders)
    ledger.write_csv(output / "ledger.csv", rows)
    ledger.write_csv(output / "disposition.csv", catalog)
    for folder in folders:
        for project in {cases[key]["project"] for key, source in found.items() if source == folder}:
            src = folder / project / "discovery.txt"
            names = {r["test"] for r in cases.values()}
            listing = [s.strip() for s in src.read_text().splitlines() if s.strip().split("(")[0] in names]
            (output / folder.name / project / "discovery.txt").write_text("\n".join(listing) + "\n")
    verify(output, revision)
    print(sum(r["outcome"] == "Passed" for r in rows), "passed,", sum(r["promoted"] for r in rows), "promoted")



def verify(output, revision):
    """Replay the portable ledger against the frozen scope and the candidate's test methods."""
    cases = {row["id"]: row for row in p2.cases()}
    scope = {r["id"]: r for r in ledger.read_csv(p1.HERE / "p2-scope.csv")}
    rows = ledger.read_csv(output / "ledger.csv")
    catalog = ledger.read_csv(p2.CATALOG)
    before = {row["ID"]: row for row in catalog}
    p1.exact([row["id"] for row in rows], cases.keys())
    groups = {}
    for row in rows:
        key = row["id"]
        case = cases[key]
        note = scope[key]
        promoted = row["outcome"] == "Passed" and note["complete"] == "yes"
        if (row["commit"] != revision or row["file"] != ledger.location(case, revision) or
                any(row[k] != case[k] for k in ("account", "source", "test", "variants")) or
                any(row[k] != note[k] for k in ("scope", "boundary", "baseline")) or row["promoted"] != str(promoted)):
            raise ValueError("Ledger disagrees with candidate or scope")
        if row["outcome"] == "Unverified":
            if any(row[k] for k in ("artifact", "samples", "trx_sha256", "original_trx_sha256", "samples_sha256")):
                raise ValueError("Unexpected artifact")
            continue
        if not re.fullmatch(r"[\w-]+/" + re.escape(case["project"]) + "/matrix.trx", row["artifact"]):
            raise ValueError("Wrong project")
        path = output / row["artifact"]
        if p2.digest(path) != row["trx_sha256"] or not re.fullmatch("[a-f0-9]{64}", row["original_trx_sha256"]):
            raise ValueError("Incorrect TRX digest")
        groups.setdefault(path, []).append(case)
        if key in {"115", "313"}:
            name = path.with_name(key + ".json")
            if output / row["samples"] != name or p2.digest(name) != row["samples_sha256"]:
                raise ValueError("Incorrect measurements")
            measurements(name, revision, row["outcome"] == "Passed")
        if row["outcome"] == "Failed" and key == "313":
            failed_browser(path.parent.parent, revision, case)
            continue
        if row["outcome"] != "Passed":
            raise ValueError("Missing pass")
        sample = before[key]
        sample.update({"Current fit": "Supported" if promoted else "Partial",
                       "Disposition": "Demonstrate" if promoted else sample["Disposition"],
                       "Scope or gap": note["scope"] + " " + note["boundary"],
                       "Bifrost evidence": row["file"], "Assessment basis": "P2 at " + revision[:12]})
    for path, selected in groups.items():
        p2.discover(path.with_name("discovery.txt").read_text(), selected)
        if not any(r["artifact"] == str(path.relative_to(output)) and r["outcome"] == "Failed" for r in rows):
            p1.results(path, p1.names(selected))
    if ledger.read_csv(output / "disposition.csv") != catalog:
        raise ValueError("Incorrect disposition")
    old = p2.CATALOG.read_bytes().splitlines(keepends=True)
    new = (output / "disposition.csv").read_bytes().splitlines(keepends=True)
    if len(old) != 501 or len(new) != 501 or any(old[i] != new[i] for i, row in enumerate(catalog, 1) if row["ID"] not in cases):
        raise ValueError("The untouched 450 records changed")


def failed_browser(folder, revision, case):
    raw = folder / case["project"]
    p2.discover((raw / "discovery.txt").read_text(), [case])
    results = ledger.ET.parse(raw / "matrix.trx").findall(".//{*}UnitTestResult")
    if [(r.get("testName"), r.get("outcome")) for r in results] != [(case["test"], "Failed")]:
        raise ValueError("Expected one failed browser result")
    stats = measurements(raw / "313.json", revision, False)
    if not any(exceeds(s) for s in stats.values()):
        raise ValueError("Expected a measured failure")


def exceeds(stats):
    return stats["Render"] > 1.10 or stats["Refresh"] > 1.10 or stats["Dispatch"] < .95 or stats["Search"] >= 250


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("out", type=Path)
    parser.add_argument("revision")
    parser.add_argument("folders", type=Path, nargs="*")
    parser.add_argument("--partial", action="store_true")
    parser.add_argument("--failed-browser", type=Path)
    parser.add_argument("--verify", action="store_true")
    args = parser.parse_args()
    if args.verify:
        verify(args.out, args.revision)
    else:
        build(args.out, args.revision, args.folders, args.partial, args.failed_browser)
