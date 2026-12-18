"""Run all non-benchmark acceptance criteria. Optionally check a completed operations job."""

import os
from pathlib import Path
import re
import subprocess
import sys
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[2]
PLAN = ROOT / "docs/plans/2026-12-15-stack-579-p0.md"
CASES = dict(re.findall(r"^\| \[(\d+)\]\([^)]+\) \| `(\w+)`", PLAN.read_text(), re.M))


def verify(path, names):
    results = ET.parse(path).findall(".//{*}UnitTestResult")
    observed = set()
    for row in results:
        name = row.attrib["testName"].split("(")[0]
        if row.attrib["outcome"] != "Passed":
            raise SystemExit(f"{path}: {name} did not pass")
        observed.add(name)
    if set(names) != observed:
        raise SystemExit(f"{path}: unexpected or absent tests {observed ^ set(names)}")


def run(project, names, out):
    directory = out / project
    directory.mkdir()
    pattern = "/*/*/*/(" + "|".join(names) + ")"
    subprocess.run(["dotnet", "run", "--project", f"tests/{project}", "-c", "Release",
                    "-p:UseSharedCompilation=false", "--", "--treenode-filter", pattern,
                    "--results-directory", str(directory), "--report-trx", "--report-trx-filename", "matrix.trx"],
                   cwd=ROOT, check=True)
    verify(directory / "matrix.trx", names)


def main():
    if sys.argv[1:2] == ["--p1"]:
        import p1
        return p1.main(sys.argv[2:])
    if len(CASES) != 42 or len(set(CASES.values())) != 42:
        raise SystemExit("Expected 42 distinct consumer tests")
    for key in ("ALLOCATION_TEST_CONN", "RECOVERY_CONTROL_TEST_CONN", "RABBITMQ_TEST_URI",
                "INSPECTOR_PLAYWRIGHT", "CAPACITY_CLIENT"):
        if not os.getenv("BIFROST_" + key):
            raise SystemExit(f"Set BIFROST_{key}")
    out = Path(sys.argv[1]).resolve()
    out.mkdir()
    run("Bifrost.Tests", [CASES["51"]], out)
    followups = ["OrderedTransfersAvoidDeadlock", "ScopedProducerRejectsIndependentWrites",
                 "JobTagsAreScoped", "QueueSamplesAreShared",
                 "FastClaimHistoryMaterializesWhenReclaimedOrOperatorDecided"]
    if os.getenv("BIFROST_ELASTICMQ_URL"):
        followups.append("LongPollSkipsMissedTicks")
    else:
        print("ElasticMQ integration omitted. Set BIFROST_ELASTICMQ_URL for SQS protocol coverage.")
    run("Bifrost.Durable.Tests", [name for i, name in CASES.items() if i not in {"51", "254", "303"}]
        + ["RecurringImportSurvivesLostConfirmation"] + followups, out)
    if len(sys.argv) == 2:
        print("40 criteria passed. IDs 254 and 303 require a separate benchmark directory.")
        return
    bench = Path(sys.argv[2])
    for scale in (70, 700):
        for pair in range(5):
            for key in ("254", "303"):
                verify(bench / f"report-{scale}-{pair}-{CASES[key]}" / "bench.trx", [CASES[key]])
    subprocess.run([sys.executable, ROOT / "verification/benchmarks/operations/grade.py", bench], check=True)
    print("All 42 criteria passed.")


if __name__ == "__main__":
    main()
