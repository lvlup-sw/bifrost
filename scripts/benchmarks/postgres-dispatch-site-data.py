#!/usr/bin/env python3
"""Refresh the benchmarks site's shootout data from one compare.py session.

Reads summary.csv and host.json from a compare.py output directory and rewrites the environment and
shootoutArms of benchmarks/site/src/data/migration-replay.json. The historical migration acts, their reference lines and the WAL-compaction rows
are kept as they are, because they come from the earlier i9-13900K session. Every number written is a median over the session's rounds, with its range alongside.

Usage: postgres-dispatch-site-data.py <compare.py output dir> [--data benchmarks/site/src/data/migration-replay.json]
"""
import argparse
from collections import defaultdict
import csv
import json
import math
from pathlib import Path
import re
import shlex
import statistics

ROOT = Path(__file__).resolve().parents[2]
DEPTHS = ("64", "2048", "20000")

# Arms drawn in the site's chart; every other arm still appears in the full results table.
FEATURED = {
    "bifrost-relaxed",
    "bifrost-keyed-relaxed",
    "bifrost-fifo",
    "bifrost-relaxed-hosted",
    "restate-default",
    "restate-default-p4",
    "restate-go-default",
    "restate-keyed-rules",
    "warp-dispatcher-prefetch-w10",
    "warp-dispatcher-prefetch-default",
    "dbos-keyed-local",
    "dbos-default",
    "tickerq-live",
    "tickerq-default",
    "hangfire-default",
    "hangfire-w32",
}
VERSIONS = {
    "Restate": "Restate 1.8.1",
    "DBOS": "DBOS 1.10.0",
    "Inngest": "Inngest 1.57.0",
    "TickerQ": "TickerQ 10.3.0",
    "Hangfire": "Hangfire 1.8.25",
    "Warp": "Warp",
    "Bifrost": "Bifrost",
}
BIFROST_MODES = {
    "default": "drain fast path, default options",
    "hosted": "hosted continuous loop, default options, backlog committed while idle",
    "hosted128": "hosted continuous loop, 4 workers with 31 prefetched leases each",
    "cold": "drain fast path, cold connections and statements",
    "strict4": "4 workers, no prefetch (4 in flight)",
    "window32": "4 workers, prefetch 7 (32 in flight)",
    "window20": "4 workers, prefetch 4 (20 in flight)",
    "window64": "4 workers, prefetch 15 (64 in flight)",
}


def kebab(name: str) -> str:
    return re.sub(r"(?<!^)(?=[A-Z])", "-", name).lower()


def arm_id(row: dict[str, str]) -> str:
    if row["family"] == "Bifrost":
        policy = kebab(row["arm"].removeprefix("Bifrost "))
        return f"bifrost-{policy}" if row["mode"] == "default" else f"bifrost-{policy}-{row['mode']}"
    return row["arm"]


def number(value: str, scale: float = 1.0) -> float | None:
    return round(float(value) * scale, 4) if value not in ("", None) else None


WORKFLOWS = {"bifrost-workflow", "bifrost-server-workflow", "restate-go-workflow", "dbos-workflow"}
BIFROST_CONFIGS = ("default", "hosted", "cold", "strict4", "window32", "hosted128")
DRAINS = {
    "bifrost-" + policy + ("" if mode == "default" else "-" + mode)
    for mode in BIFROST_CONFIGS for policy in ("fifo", "relaxed", "keyed-relaxed")
} | {
    "bifrost-server", "bifrost-server-keyed",
    "tickerq-default", "tickerq-strict4", "tickerq-w32", "tickerq-w128", "tickerq-live",
    "hangfire-default", "hangfire-strict4", "hangfire-w32", "hangfire-w128",
    "restate-strict4", "restate-w32", "restate-w128", "restate-default", "restate-default-p4",
    "restate-keyed-rules", "restate-go-default", "restate-go-default-p4", "restate-go-keyed-rules",
    "dbos-default", "dbos-local-w4", "dbos-local-w32", "dbos-keyed-local", "dbos-keyed-poll10",
} | {"warp-dispatcher" + variant + "-" + workers for variant in ("", "-prefetch") for workers in ("default", "w4", "w10")}
PACED = {"Bifrost Relaxed", "Bifrost KeyedRelaxed", "Bifrost Fifo", "bifrost-server",
         "tickerq-latency", "hangfire-latency", "restate-latency", "restate-go-latency", "dbos-latency"}


def validate_parity_preflight(session: Path, workflows: set[str]) -> None:
    """Reject publication when host.json lacks a passing parity_preflight or verified workflow barriers."""
    host_path = session / "host.json"
    if not host_path.exists():
        return
    host = json.loads(host_path.read_text(encoding="utf-8"))
    preflight = host.get("parity_preflight")
    if not isinstance(preflight, dict) or preflight.get("passed") is not True:
        raise ValueError("Missing or failed parity_preflight verdict in host.json")
    arms = preflight.get("arms", {})
    for wf in sorted(workflows):
        arm = arms.get(wf, {})
        if arm.get("step_barrier_verified") is not True:
            raise ValueError(f"Workflow arm {wf} cannot be published without step_barrier_verified=true")


def validate_cells(session: Path, summaries: list[dict], rounds: int, *, paced: bool, inngest_modes: str = "none") -> None:
    """A complete count can still hide a duplicated round or an entirely missing cell."""
    optional = set() if inngest_modes == "none" else set(inngest_modes.split(","))
    if optional - {"inngest-live", "inngest-workflow", "inngest-latency"}:
        raise ValueError("Invalid Inngest modes")
    paced_arms = PACED | (optional & {"inngest-latency"})
    optional.discard("inngest-latency")
    workflows = WORKFLOWS | (optional & {"inngest-workflow"})
    if not paced:
        validate_parity_preflight(session, workflows)

    def key(row):
        if paced:
            return row["arm"], row["offered_per_s"]
        return (row["arm"] if row["arm"] in workflows else arm_id(row)), row["jobs"]

    expected = ({(a, r) for a in paced_arms for r in ("100", "1000", "4000")} if paced
                else {(a, d) for a in DRAINS | WORKFLOWS | optional for d in DEPTHS})
    groups = defaultdict(list)
    with (session / ("latency.csv" if paced else "unified.csv")).open(encoding="utf-8") as stream:
        for row in csv.DictReader(stream):
            groups[key(row)].append(row)
    keys = {key(row) for row in summaries}
    if set(groups) != expected or keys != expected or len(summaries) != len(expected):
        raise ValueError(f"Unexpected matrix. Raw difference {set(groups) ^ expected}, summary difference {keys ^ expected}")
    for summary in summaries:
        cell = key(summary)
        samples = groups[cell]
        if sorted(int(r["run"]) for r in samples) != list(range(1, rounds + 1)):
            raise ValueError(f"Missing or duplicate rounds for {cell}")
        if paced:
            if any(r["saturated"] not in ("True", "False") or int(r["jobs"]) != int(cell[1]) * 20 or
                   not 0 < int(r["completed"]) <= int(r["jobs"]) or
                   (r["completed"] != r["jobs"] and r["saturated"] != "True") for r in samples):
                raise ValueError(f"Invalid paced counts for {cell}")
            values = {"saturated_runs": sum(r["saturated"] == "True" for r in samples),
                      "complete_p99_ms_worst": max(float(r["complete_p99_ms"]) for r in samples)}
            for metric in ("complete_p50_ms", "complete_p99_ms"):
                values[metric + "_median"] = statistics.median(float(r[metric]) for r in samples)
        else:
            if any(not math.isfinite(float(r["drain_s"])) or float(r["drain_s"]) <= 0 for r in samples):
                raise ValueError(f"Invalid duration for {cell}")
            rates = [int(r["jobs"]) / float(r["drain_s"]) for r in samples]
            values = {}
            for field in ("family", "mode", "inflight", "workers", "prefetch", "pool_capacity"):
                if any(r.get(field, "") != summary.get(field, "") for r in samples):
                    raise ValueError(f"Inconsistent {field} for {cell}")
            for name in ("event_per_s", "commits_per_job", "stmts_per_job", "wal_syncs_per_job",
                         "wal_b_per_job", "db_ms_per_job", "store_cpu_ms_per_job", "worker_cpu_ms_per_job"):
                readings = [float(r[name]) for r in samples if r.get(name)]
                field = name + "_median"
                if readings:
                    if len(readings) != rounds or any(not math.isfinite(v) or v < 0 for v in readings):
                        raise ValueError(f"Invalid {name} readings for {cell}")
                    values[field] = round(statistics.median(readings), 4)
                elif summary.get(field):
                    raise ValueError(f"Missing raw {name} for {cell}")
            prefixes = ["drain_per_s"]
            if cell[0] in workflows:
                if any(r.get("completed_workflows") != cell[1] for r in samples):
                    raise ValueError(f"Unverified terminal counts for {cell}")
                prefixes.append("completed_workflows_per_s")
            for prefix in prefixes:
                for label, stat in (("median", statistics.median), ("min", min), ("max", max)):
                    values[prefix + "_" + label] = round(stat(rates), 1)
        if any(not summary.get(field) or float(summary[field]) != value for field, value in values.items()):
            raise ValueError(f"Summary does not match raw rows for {cell}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("session", type=Path)
    parser.add_argument("--data", type=Path, default=ROOT / "benchmarks/site/src/data/migration-replay.json")
    args = parser.parse_args()

    host = json.loads((args.session / "host.json").read_text(encoding="utf-8"))
    rows = list(csv.DictReader((args.session / "summary.csv").open(encoding="utf-8")))
    data = json.loads(args.data.read_text(encoding="utf-8"))

    rounds = int(host["repeats"])
    if (rounds < 5 or rounds % 2 == 0 or
            [r["round"] for r in host.get("rounds", [])] != list(range(1, rounds + 1)) or
            any(item.get("failed_blocks") for item in host["rounds"])):
        raise ValueError("A site refresh needs five or more complete rounds")
    inngest_modes = host.get("inngest_modes", "none")
    validate_cells(args.session, rows, rounds, paced=False, inngest_modes=inngest_modes)
    workflows = []
    arms: dict[str, dict] = {}
    for row in rows:
        if row["jobs"] not in DEPTHS:
            continue
        if int(row["runs"]) != rounds:
            raise ValueError(f"Incomplete rounds for {row['arm']} at {row['jobs']}")
        if "workflow" in row["arm"]:
            if not row.get("completed_workflows_per_s_median"):
                raise ValueError(f"Unverified terminal count for {row['arm']} at {row['jobs']}")
            workflows.append({
                "arm": row["arm"],
                "engine": row["mode"],
                "workload": "live" if row["family"] in ("Bifrost", "BifrostServer", "Inngest") else "parked",
                "depth": int(row["jobs"]),
                "runs": rounds,
                "completedPerSec": number(row["completed_workflows_per_s_median"]),
                "minimum": number(row["completed_workflows_per_s_min"]),
                "maximum": number(row["completed_workflows_per_s_max"]),
                "storeCpuMs": number(row["store_cpu_ms_per_job_median"]),
                "walBytes": number(row["wal_b_per_job_median"]),
            })
            continue
        aid = arm_id(row)
        family = row["family"]
        arm = arms.get(aid)
        if arm is None:
            if family == "BifrostServer":
                label = "Bifrost HTTP/2" + (" keyed" if aid.endswith("-keyed") else "")
                mode = "HTTP/2 loopback, " + ("eight keys, cap 32 per key" if aid.endswith("-keyed") else "FIFO")
                family = "Bifrost"
            elif family == "Bifrost":
                policy = row["arm"].removeprefix("Bifrost ")
                suffix = "" if row["mode"] == "default" else f" {row['mode']}"
                label = f"Bifrost {policy}{suffix}"
                mode = BIFROST_MODES.get(row["mode"], row["mode"])
            else:
                configuration = aid.removeprefix(family.lower() + "-")
                label = f"{VERSIONS[family]} {configuration}"
                mode = configuration
            arm = {
                "id": aid,
                "label": label,
                "shortLabel": label.replace(" ", "\n", 1),
                "engineFamily": family,
                "mode": mode,
                "workersLabel": row["inflight"],
                "featuredInChart": aid in FEATURED,
                "depths": {d: None for d in DEPTHS},
            }
            arms[aid] = arm
        arm["depths"][row["jobs"]] = {
            "drainPerSec": number(row["drain_per_s_median"]),
            "secondaryPerSec": number(row.get("event_per_s_median", "")),
            "commitsPerJob": number(row["commits_per_job_median"]),
            "stmtsPerJob": number(row["stmts_per_job_median"]),
            "walKbPerJob": number(row["wal_b_per_job_median"], 1 / 1024),
            "serverMsPerJob": number(row["db_ms_per_job_median"]),
            "walSyncsPerJob": number(row["wal_syncs_per_job_median"]),
            "runs": int(row["runs"]),
            "drainPerSecMin": number(row["drain_per_s_min"]),
            "drainPerSecMax": number(row["drain_per_s_max"]),
        }

    empty = {k: None for k in ("drainPerSec", "secondaryPerSec", "commitsPerJob", "stmtsPerJob", "walKbPerJob", "serverMsPerJob", "walSyncsPerJob", "runs", "drainPerSecMin", "drainPerSecMax")}
    for arm in arms.values():
        arm["depths"] = {d: (m if m is not None else dict(empty)) for d, m in arm["depths"].items()}

    cpu = next((line.split(":", 1)[1].strip() for line in host["lscpu"].splitlines() if line.startswith("Model name")), "unknown CPU")
    settings = host["postgres_settings"]
    runtime = re.search(r"Microsoft.NETCore.App ([\d.]+)", host["tools"].get("dotnet", ""))
    dotnet = runtime[1] if runtime else host["tools"].get("dotnet", "")
    postgres = (args.session / "postgres.txt").read_text(encoding="utf-8").splitlines()[0].split(" (")[0]
    data["environment"] = {
        "cpu": f"{cpu}, {host['nproc']} vCPUs (Linux x64)",
        "runtime": f".NET {dotnet}, {host['tools'].get('go', '')}, workers pinned to CPUs {host['worker_cpus']}",
        "containerSpec": f"stores pinned to CPUs {host['store_cpus']}, --memory=4g",
        "postgresVersion": postgres,
        "durabilityFlags": f"fsync={settings['fsync']}, synchronous_commit={settings['synchronous_commit']}, full_page_writes={settings['full_page_writes']}, wal_compression={settings.get('wal_compression', 'off')}",
        "restateVersion": "Restate 1.8.1 (replicated loglet, replication 1, log-server WAL fsync on)",
        "dbosVersion": "DBOS Transact 1.10.0 (official Go SDK)",
        "reproduceCommand": (
            "python3 verification/benchmarks/postgres-dispatch/compare.py /tmp/postgres-dispatch-results "
            f"--engine docker --repeats {host['repeats']} --store-cpus {host['store_cpus']} --worker-cpus {host['worker_cpus']} "
            f"--seed {host['order_seed']} --bifrost-modes {','.join(BIFROST_CONFIGS)} "
            "--bifrost-server-modes default,keyed,workflow "
            f"--wal-segment-mb {host.get('wal_segment_mb', 16)}"
            + f" --wal-compression {settings.get('wal_compression', 'off')}"
            + (" --store-data-dir " + shlex.quote(host["store_data_dir"]) if host.get("store_data_dir") else "")
            + (" --inngest-modes " + inngest_modes if inngest_modes != "none" else "")
            + (" --warm-wal" if host.get("warm_wal") else "")
            + (" --prebuilt ./release" if (args.session / "build.json").exists() else "")
        ),
        "commit": host["bifrost_commit"],
        "build": host["bifrost_describe"],
        "walSegmentMb": host.get("wal_segment_mb", 16),
        "recycledWal": host.get("warm_wal", False),
        "session": host["started_utc"][:10],
        "repeats": host["repeats"],
    }
    with (args.session / "latency-summary.csv").open(encoding="utf-8") as stream:
        latency = []
        cells = list(csv.DictReader(stream))
        validate_cells(args.session, cells, rounds, paced=True, inngest_modes=inngest_modes)
        for cell in cells:
            if int(cell["runs"]) != rounds:
                raise ValueError(f"Incomplete paced rounds for {cell['arm']}")
            latency.append({
                "arm": cell["arm"],
                "rate": int(cell["offered_per_s"]),
                "saturated": int(cell["saturated_runs"]),
                "p50Ms": number(cell["complete_p50_ms_median"]),
                "p99Ms": number(cell["complete_p99_ms_median"]),
                "worstP99Ms": number(cell["complete_p99_ms_worst"]),
            })
    data["shootoutArms"] = list(arms.values())
    data["workflowResults"] = workflows
    data["pacedResults"] = latency
    text = json.dumps(data, indent=2, ensure_ascii=False)
    # Keep flat array entries and each depth's metrics on one line, as the file was written by hand.
    text = re.sub(
        r'^(\s*)((?:"(?:64|2048|20000)": )?)\{\n([^{}\[\]]*?)\n\s*\}',
        lambda m: m.group(1) + m.group(2) + "{ " + re.sub(r",\n\s+", ", ", m.group(3).strip()) + " }",
        text,
        flags=re.M,
    )
    args.data.write_text(text + "\n", encoding="utf-8")
    print(f"wrote {len(arms)} arms to {args.data}")


if __name__ == "__main__":
    main()
