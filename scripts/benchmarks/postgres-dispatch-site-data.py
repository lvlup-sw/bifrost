#!/usr/bin/env python3
"""Refresh the benchmarks site's shootout data from one compare.py session.

Reads summary.csv and host.json from a compare.py output directory and rewrites the environment, referenceLines and
shootoutArms of benchmarks/src/data/migration-replay.json. The historical migration acts and WAL-compaction rows are
kept as they are. Every number written is a median over the session's rounds, with its range alongside.

Usage: postgres-dispatch-site-data.py <compare.py output dir> [--data benchmarks/src/data/migration-replay.json]
"""
import argparse
import csv
import json
from pathlib import Path
import re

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
REFERENCE_LINES = ("hangfire-default", "tickerq-live", "dbos-keyed-local", "restate-default")
VERSIONS = {
    "Restate": "Restate 1.8.1",
    "DBOS": "DBOS 1.10.0",
    "TickerQ": "TickerQ 10.3.0",
    "Hangfire": "Hangfire 1.8.25",
    "Warp": "Warp",
    "Bifrost": "Bifrost",
}
BIFROST_MODES = {
    "default": "drain fast path, default options (4 workers, 128-lease window)",
    "hosted": "hosted continuous loop, default options, backlog committed while idle",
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


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("session", type=Path)
    parser.add_argument("--data", type=Path, default=ROOT / "benchmarks/src/data/migration-replay.json")
    args = parser.parse_args()

    host = json.loads((args.session / "host.json").read_text(encoding="utf-8"))
    rows = list(csv.DictReader((args.session / "summary.csv").open(encoding="utf-8")))
    data = json.loads(args.data.read_text(encoding="utf-8"))

    arms: dict[str, dict] = {}
    for row in rows:
        if row["jobs"] not in DEPTHS:
            continue
        aid = arm_id(row)
        family = row["family"]
        arm = arms.get(aid)
        if arm is None:
            if family == "Bifrost":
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
    data["environment"] = {
        "cpu": f"{cpu}, {host['nproc']} vCPUs (Linux x64)",
        "runtime": f".NET {host['tools'].get('dotnet', '')}, {host['tools'].get('go', '')}; workers pinned to CPUs {host['worker_cpus']}",
        "containerSpec": f"stores pinned to CPUs {host['store_cpus']}, --memory=4g",
        "postgresVersion": "PostgreSQL 16",
        "durabilityFlags": f"fsync={settings['fsync']}, synchronous_commit={settings['synchronous_commit']}, full_page_writes={settings['full_page_writes']}",
        "restateVersion": "Restate 1.8.1 (replicated loglet, replication 1, log-server WAL fsync on)",
        "dbosVersion": "DBOS Transact 1.10.0 (official Go SDK)",
        "reproduceCommand": (
            "python3 verification/benchmarks/postgres-dispatch/compare.py /tmp/postgres-dispatch-results "
            f"--engine docker --repeats {host['repeats']} --store-cpus {host['store_cpus']} --worker-cpus {host['worker_cpus']}"
        ),
        "session": host["started_utc"][:10],
        "repeats": host["repeats"],
    }
    data["shootoutArms"] = list(arms.values())
    data["referenceLines"] = [
        {
            "id": rid,
            "label": f"{arms[rid]['label']} ({arms[rid]['depths']['20000']['drainPerSec']:,.0f}/s)",
            "ratePerSec": arms[rid]["depths"]["20000"]["drainPerSec"],
            "engine": VERSIONS[arms[rid]["engineFamily"]],
        }
        for rid in REFERENCE_LINES
        if rid in arms and arms[rid]["depths"]["20000"]["drainPerSec"] is not None
    ]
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
