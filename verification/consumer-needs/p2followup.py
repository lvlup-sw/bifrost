"""Build and replay the 16-case P2 follow-up without rewriting the original snapshot."""
import argparse
import collections
import json
import re
from pathlib import Path

import ledger
import p1
import p2
import p2ledger


ORIGINAL = p1.ROOT / "docs/testing/evidence/p2-587/candidate"
PROJECT = "Bifrost.Durable.Tests"
SCOPE = {
    "111": "Two deadlocked child processes exhaust the same visit budget. A coordinator review holds that visit while unrelated work is admitted. A stale release and a second release fail.",
    "113": "The writer reconciles transient failures on either side of commit, holds corrupt typed results and requires a safe effect decision before retry.",
    "114": "A waiting peer takes over an expired partition twice. Each live old process is fenced on return and independent progress continues.",
    "120": "Two crashes inside definition loading quarantine that revision. The previous definition remains readable until a corrected revision wins promotion.",
    "199": "A registered vocabulary restricts codes in durable history, retries and remote diagnostics. Unknown codes are stripped while sanitized causes survive.",
    "204": "Local and supervised failures reach one observer. A replacement drains a pending receipt, duplicate delivery is suppressed and observer exceptions leave outcomes intact.",
    "233": "One thousand consecutive PostgreSQL schedule deliveries produce independent trace roots with stable workflow identity in the OpenTelemetry exporter.",
    "234": "Separate worker processes log two live fork arms. One exits after append. The reader recovers both histories with the open tail marked incomplete.",
    "240": "An OpenTelemetry processor suppresses export of observed spans while all three worker errors reach the separate sanitized logger.",
    "245": "The packaged tool discovers failed attempts by run, preserves segments after gaps, records inclusive missing ranges, checks authorization and rejects offline tampering.",
    "249": "A pinned start and committed completion span external wait, retry and supervisor replacement. Reopening diagnostics and replaying completion produce a single duration.",
    "304": "A remote readiness check follows worker prerequisites and drain. An empty index precedes the isolated canary, whose failure is found by trace.",
    "313": "The populated upgrade comparison meets render, refresh, search and dispatch budgets in both orders at both scales with capture off and on.",
    "316": "Two calls to a child workflow each fork and join. The browser verifies the hierarchy, nonoverlapping instances and keyboard access to the failed launch.",
    "320": "Two independent embedded dispatchers finish active work and return prefetched leases. Direct claims, batch grants, new arrivals and supervised launches stay fenced through restart.",
    "326": "Simplified Chinese covers navigation, search, incident actions and calendar validation. Wire values and operator data survive and unsupported locales fall back to English.",
}


def selected():
    expected = [r["id"] for r in ledger.read_csv(ORIGINAL / "ledger.csv") if r["promoted"] == "False"]
    p1.exact(list(SCOPE), expected)
    return {r["id"]: r for r in p2.cases() if r["id"] in SCOPE}


def retain_trial(folder, destination):
    revision = (folder / "revision.txt").read_text().strip()
    source = folder / PROJECT
    data = source / "313.json"
    stats = p2ledger.measurements(data, revision, False)
    destination.mkdir(parents=True)
    raw = source / "matrix.trx"
    extract = destination / raw.name
    extract.write_bytes(ledger.portable_results(raw))
    (destination / data.name).write_bytes(data.read_bytes())
    summary = dict(revision=revision, capture=json.loads(data.read_text())["capture"],
                   samples=p2.digest(data), stats=stats, extract=p2.digest(extract), original=p2.digest(raw))
    (destination / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


def regressions(root, revision, raw=None):
    """Verify the other 34 P2 needs at the same commit as the follow-up."""
    cases = {r["id"]: r for r in p2.cases() if r["id"] not in SCOPE}
    directory = root / "regression"
    if raw is not None:
        p1.exact(list(p2ledger.evidence(raw, revision, cases)), list(cases))
        directory.mkdir()
        (directory / "115.json").write_bytes((raw / PROJECT / "115.json").read_bytes())
    p2ledger.measurements(directory / "115.json", revision)
    for project in sorted({r["project"] for r in cases.values()}):
        group = [r for r in cases.values() if r["project"] == project]
        result = directory / (project + ".trx")
        discovery = directory / (project + ".txt")
        if raw is not None:
            source = raw / project
            trx = source / "matrix.trx"
            result.write_bytes(ledger.portable_results(trx))
            (directory / (project + ".sha256")).write_text(p2.digest(trx) + "\n")
            names = set(p1.names(group))
            listing = (source / "discovery.txt").read_text().splitlines()
            discovery.write_text("".join(s.strip() + "\n" for s in listing if s.strip() in names))
        p1.results(result, p1.names(group))
        p2.discover(discovery.read_text(), group)
        for case in group:
            ledger.location(case, revision)


def rows(root, revision):
    if not re.fullmatch("[a-f0-9]{40}", revision):
        raise ValueError("Invalid revision")
    regressions(root, revision)
    cases = selected()
    functional = [r for k, r in cases.items() if k != "313"]
    trx = root / "functional.trx"
    p1.results(trx, p1.names(functional))
    p2.discover((root / "discovery.txt").read_text(), functional)
    p2ledger.verify_trials(root, revision)
    for mode in ("default", "diagnostics"):
        folder = root / "performance" / mode
        sample = folder / "313.json"
        if json.loads(sample.read_text())["capture"] != (mode == "diagnostics"):
            raise ValueError("Wrong diagnostics mode")
        p2ledger.measurements(sample, revision)
        p1.results(folder / "matrix.trx", p1.names([cases["313"]]))
        p2.discover((folder / "discovery.txt").read_text(), [cases["313"]])
    prior = ledger.read_csv(ORIGINAL / "disposition.csv")
    catalog = {r["ID"]: r for r in prior}
    if len(catalog) != 500 or len(prior) != 500:
        raise ValueError("Invalid baseline")
    results = []
    for key, case in cases.items():
        sample = catalog[key]
        if sample["Current fit"] != "Partial" or sample["Developer evidence"] != case["source"]:
            raise ValueError("Baseline mismatch")
        proof = ["performance/" + m + "/matrix.trx" for m in ("default", "diagnostics")] if key == "313" else [trx.name]
        row = dict(id=key, account=case["account"], source=case["source"], test=case["test"], variants=case["variants"],
                   commit=revision, file=ledger.location(case, revision), outcome="Passed", scope=SCOPE[key], boundary="",
                   artifact="|".join(proof), sha256="|".join(p2.digest(root / path) for path in proof))
        results.append(row)
        p2ledger.assess(sample, row, True)
        sample["Scope or gap"] = SCOPE[key]
    print(collections.Counter(r["Current fit"] for r in prior))
    return {"ledger.csv": results, "disposition.csv": prior}


def build(root, raw, earlier):
    cases = selected()
    revision = (raw / "revision").read_text().strip()
    root.mkdir(parents=True)
    for mode in ("functional", "default", "diagnostics"):
        folder = raw / mode
        expected = [k for k in cases if (k == "313") == (mode != "functional")]
        p1.exact(list(p2ledger.evidence(folder, revision, cases)), expected)
        source = folder / PROJECT
        destination = root if mode == "functional" else root / "performance" / mode
        if mode == "functional":
            (root / "functional.trx").write_bytes(ledger.portable_results(source / "matrix.trx"))
            (root / "revision.txt").write_text(revision + "\n")
            (root / "original.sha256").write_text(p2.digest(source / "matrix.trx") + "\n")
        else:
            retain_trial(folder, destination)
        names = set(p1.names([cases[k] for k in expected]))
        listing = [s.strip() for s in (source / "discovery.txt").read_text().splitlines() if s.strip() in names]
        (destination / "discovery.txt").write_text("\n".join(listing) + "\n")
    regressions(root, revision, raw / "regression")
    for index, folder in enumerate(earlier, 1):
        retain_trial(folder, root / "performance" / f"earlier-{index}")
    for name, contents in rows(root, revision).items():
        ledger.write_csv(root / name, contents)
    (root / "SHA256SUMS").write_text(checksums(root))


def checksums(root):
    return "".join(f"{p2.digest(path)}  {path.relative_to(root)}\n" for path in sorted(root.rglob("*"))
                   if path.is_file() and path.name != "SHA256SUMS")


def verify(root):
    if checksums(root) != (root / "SHA256SUMS").read_text():
        raise ValueError("Changed evidence")
    for name, expected in rows(root, (root / "revision.txt").read_text().strip()).items():
        if ledger.read_csv(root / name) != expected:
            raise ValueError(f"Stale or altered {name}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--build", type=Path)
    parser.add_argument("--earlier", type=Path, action="append", default=[])
    args = parser.parse_args()
    if args.build:
        build(args.output, args.build, args.earlier)
    verify(args.output)
