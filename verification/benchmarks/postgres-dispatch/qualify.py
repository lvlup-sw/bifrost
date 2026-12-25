"""Check a full seven-engine qualification without changing the session or the published site."""
import argparse
import csv
import json
import math
from pathlib import Path
import runpy
import tempfile

import compare
import suite_schema

MODES = ("inngest-live", "inngest-workflow", "inngest-latency")
SITE = compare.ROOT / "scripts/benchmarks/postgres-dispatch-site-data.py"


def check_session(host, revision):
    if not host.get("finished_utc") or host["bifrost_commit"] != revision:
        raise ValueError("Expected a completed run of the specified commit")
    if sorted(host.get("inngest_modes", "").split(",")) != sorted(MODES):
        raise ValueError("All three Inngest modes are required")
    count = host["repeats"]
    if count < 5 or count % 2 == 0 or [r["round"] for r in host["rounds"]] != list(range(1, count + 1)):
        raise ValueError("Expected five or more complete rounds and an odd sample count")
    for r in host["rounds"]:
        if r.get("failed_blocks") or any(r["order"].count(mode) != 1 for mode in MODES):
            raise ValueError(f"Incomplete round {r['round']}")
    preflight = host.get("parity_preflight")
    if not isinstance(preflight, dict) or preflight.get("passed") is not True:
        raise ValueError("Missing or failed parity_preflight verdict in host.json")
    arms = preflight.get("arms", {})
    for wf in ("bifrost-workflow", "bifrost-server-workflow", "dbos-workflow", "restate-go-workflow", "inngest-workflow"):
        if not arms.get(wf, {}).get("step_barrier_verified"):
            raise ValueError(f"Workflow arm {wf} lacks verified step durability barrier in host.json")
    return count


def check_arrivals(file, rate):
    expected = 3 * rate
    with file.open(encoding="utf-8") as stream:
        for sample in csv.DictReader(stream):
            handler = float(sample["handler_ms"])
            finish = float(sample["complete_ms"])
            if (int(sample["job"]) != expected or not math.isfinite(handler) or not math.isfinite(finish)
                    or handler < 0 or finish < 0 or finish < handler - 2):
                raise ValueError(f"Invalid Inngest sample in {file} at position {expected}")
            expected += 1
    if expected != 23 * rate:
        raise ValueError(f"Missing Inngest arrivals in {file}")


def check_suite_summary(session: Path) -> int:
    suite_path = session / "suite-summary.csv"
    if not suite_path.exists():
        return 0
    with suite_path.open(encoding="utf-8") as stream:
        rows = list(csv.DictReader(stream))
    suite_schema.validate_suite_rows(rows)
    return len(rows)


def qualify(session, revision):
    host = json.loads((session / "host.json").read_text())
    rounds = check_session(host, revision)
    validate = runpy.run_path(str(SITE))["validate_cells"]
    for paced, name in ((False, "summary"), (True, "latency-summary")):
        with (session / f"{name}.csv").open(encoding="utf-8") as stream:
            rows = list(csv.DictReader(stream))
        validate(session, rows, rounds, paced=paced, inngest_modes=host["inngest_modes"])
        if any(int(row["runs"]) != rounds for row in rows):
            raise ValueError("Wrong sample count in " + name)
        print(f"{name} checked {len(rows)} cells over {rounds} rounds")
    suite_count = check_suite_summary(session)
    if suite_count:
        print(f"suite-summary checked {suite_count} cells")
    for rnd in range(1, rounds + 1):
        for rate in (100, 1000, 4000):
            check_arrivals(session / "latency" / f"Inngest__inngest-latency__{rate}__r{rnd}.csv", rate)
    with tempfile.TemporaryDirectory() as temp:
        out = Path(temp)
        (out / "latency").symlink_to((session / "latency").resolve(), target_is_directory=True)
        compare.write_latency_csv(out)
        for name in ("latency.csv", "latency-summary.csv"):
            if (session / name).read_text() != (out / name).read_text():
                raise ValueError(f"Per-job timestamps do not reproduce {name}")
    print(f"Verified all seven engines at {revision}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("session", type=Path)
    parser.add_argument("revision", help="Full Bifrost commit hash")
    args = parser.parse_args()
    qualify(args.session, args.revision)
