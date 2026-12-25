#!/usr/bin/env python3
"""Interleaved A/B runner for the #528 gate campaign.

Runs two or more bench arms alternately on one fresh, CPU-pinned PostgreSQL 16 store, records the store's fdatasync
latency before and after, and applies the campaign's decision rule (docs/plans/2026-12-11-issue-528-gate-campaign.md,
section 3) against the first arm.

An arm is a directory with one subdirectory per published bench (BifrostWorkflowBench/, BifrostServerBench/,
BifrostBench/), plus optional environment variables, so a configuration experiment (for example a GC setting) is
the same directory with different variables:

    ab.py --arm base=/bench/base --arm cand=/bench/new \
          --arm gen0=/bench/new:DOTNET_GCgen0size=0x4000000 \
          --cells emb:2048,srv:2048 --rounds 3 --out results/2026-12-12-s1

Cells:
    emb:N          embedded 3-step workflows   (BifrostWorkflowBench <conn> N)
    srv:N          server HTTP/2 3-step workflows (BifrostServerBench <conn> workflow N)
    srvinproc:N    server kernel, in-process steps, no HTTP (BifrostServerBench <conn> workflow-inproc N)
    srvdrain:N     server HTTP/2 drain          (BifrostServerBench <conn> drain N)
    srvkeyed:N     server HTTP/2 keyed drain    (BifrostServerBench <conn> keyed N)
    drain:MODE:POLICY:N  embedded dispatch drain (BifrostBench <conn> MODE POLICY N)

Named low-depth, keyed-guard, and certification cells:
    emb:64, emb:2048, emb:20000
    srv:64, srv:2048, srv:20000
    srvdrain:64, srvdrain:20000
    drain:hosted:Fifo:20000, drain:hosted:Relaxed:20000
    drain:hosted:KeyedRelaxed:64, drain:hosted:KeyedRelaxed:20000

Cell presets (--cells):
    low-depth    emb:64,srv:64,srvdrain:64,drain:hosted:KeyedRelaxed:64
    keyed-guard  drain:hosted:KeyedRelaxed:64,drain:hosted:KeyedRelaxed:20000
    gate         emb:2048,srv:2048,emb:20000,srv:20000,drain:hosted:Fifo:20000,drain:hosted:Relaxed:20000,drain:hosted:KeyedRelaxed:20000,srvdrain:20000
    post-t2      emb:64,emb:2048,emb:20000,srv:64,srv:2048,srv:20000,srvdrain:64,srvdrain:20000,drain:hosted:Fifo:20000,drain:hosted:Relaxed:20000,drain:hosted:KeyedRelaxed:64,drain:hosted:KeyedRelaxed:20000
"""

from __future__ import annotations

import argparse
import csv
import datetime
import json
import os
import statistics
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import compare  # noqa: E402  (shares the store and pinning code with the full suite)

MIN_GAIN = 0.03
NOISE_MULTIPLE = 2.0
GUARD_REGRESSION = 0.03


DRAIN_MODES = (
    "default",
    "cold",
    "hosted",
    "hostedDI",
    "hosted2x31",
    "hosted4x15",
    "hosted2x63",
    "hosted128",
    "sweep128",
    "sweep192",
    "sweep256",
    "strict4",
    "window20",
    "window32",
    "window64",
    "asyncgrant",
)
DRAIN_POLICIES = (
    "Fifo",
    "Exact",
    "Relaxed",
    "Keyed",
    "KeyedExact",
    "KeyedRelaxed",
)
DRAIN_MODES_BY_LOWER = {mode.lower(): mode for mode in DRAIN_MODES}
DRAIN_POLICIES_BY_LOWER = {policy.lower(): policy for policy in DRAIN_POLICIES}

LOW_DEPTH_CELLS = (
    "emb:64",
    "srv:64",
    "srvdrain:64",
    "drain:hosted:KeyedRelaxed:64",
)
KEYED_GUARD_CELLS = (
    "drain:hosted:KeyedRelaxed:64",
    "drain:hosted:KeyedRelaxed:20000",
)
GATE_CELLS = (
    "emb:2048",
    "srv:2048",
    "emb:20000",
    "srv:20000",
    "drain:hosted:Fifo:20000",
    "drain:hosted:Relaxed:20000",
    "drain:hosted:KeyedRelaxed:20000",
    "srvdrain:20000",
)
POST_T2_CELLS = (
    "emb:64",
    "emb:2048",
    "emb:20000",
    "srv:64",
    "srv:2048",
    "srv:20000",
    "srvdrain:64",
    "srvdrain:20000",
    "drain:hosted:Fifo:20000",
    "drain:hosted:Relaxed:20000",
    "drain:hosted:KeyedRelaxed:64",
    "drain:hosted:KeyedRelaxed:20000",
)
SUITE_A_CELLS = (
    "emb-fork4:64",
    "emb-branch-loop:64",
    "emb-saga-retry:64",
    "emb-saga-compensate:64",
    "srv-fork4:64",
    "srv-branch-loop:64",
    "srv-saga-retry:64",
    "srv-saga-compensate:64",
)
SUITE_A_EMB_MODES = ("fork4", "fork8", "branch-loop", "saga-0", "saga-retry", "saga-compensate")
SUITE_A_SRV_MODES = ("fork4", "branch-loop", "saga-0", "saga-retry", "saga-compensate")
SUITE_B_CELLS = (
    "emb-sleep-timers:64",
    "emb-signal-late:64",
    "emb-signal-early:64",
    "emb-approval:64",
    "emb-tx-admit-emit:64",
    "srv-sleep-timers:64",
    "srv-signal-late:64",
    "srv-signal-early:64",
    "srv-tx-admit-emit:64",
)
SUITE_B_EMB_MODES = ("sleep-timers", "signal-late", "signal-early", "approval", "tx-admit-emit")
SUITE_B_SRV_MODES = ("sleep-timers", "signal-late", "signal-early", "tx-admit-emit")
SUITE_C_CELLS = (
    "emb-noisy-neighbor:64",
    "emb-payload-io-matrix:64",
    "emb-mixed-ops-crash:64",
    "srv-noisy-neighbor:64",
    "srv-payload-io-matrix:64",
)
SUITE_C_EMB_MODES = ("noisy-neighbor", "payload-io-matrix", "mixed-ops-crash")
SUITE_C_SRV_MODES = ("noisy-neighbor", "payload-io-matrix")
SUITE_D_CELLS = (
    "sub-agents-memo:32",
    "sub-ontology-guardrails:32",
    "sub-multicell-r14:32",
)
SUITE_D_SUB_MODES = ("agents-memo", "ontology-guardrails", "multicell-r14")
CELL_PRESETS: dict[str, tuple[str, ...]] = {
    "low-depth": LOW_DEPTH_CELLS,
    "keyed-guard": KEYED_GUARD_CELLS,
    "gate": GATE_CELLS,
    "post-t2": POST_T2_CELLS,
    "suite-a": SUITE_A_CELLS,
    "suite-b": SUITE_B_CELLS,
    "suite-c": SUITE_C_CELLS,
    "suite-d": SUITE_D_CELLS,
}


@dataclass
class Arm:
    name: str
    directory: Path
    env: dict[str, str] = field(default_factory=dict)


@dataclass
class Cell:
    label: str
    dll: str
    args: list[str]
    higher_is_better: bool = True
    metric: str = "drain_per_s"


NAMED_CELLS: dict[str, Cell] = {
    "emb:64": Cell("emb:64", "BifrostWorkflowBench.dll", ["64"]),
    "emb:2048": Cell("emb:2048", "BifrostWorkflowBench.dll", ["2048"]),
    "emb:20000": Cell("emb:20000", "BifrostWorkflowBench.dll", ["20000"]),
    "srv:64": Cell("srv:64", "BifrostServerBench.dll", ["workflow", "64"]),
    "srv:2048": Cell("srv:2048", "BifrostServerBench.dll", ["workflow", "2048"]),
    "srv:20000": Cell("srv:20000", "BifrostServerBench.dll", ["workflow", "20000"]),
    "srvinproc:64": Cell("srvinproc:64", "BifrostServerBench.dll", ["workflow-inproc", "64"]),
    "srvinproc:2048": Cell("srvinproc:2048", "BifrostServerBench.dll", ["workflow-inproc", "2048"]),
    "srvinproc:20000": Cell("srvinproc:20000", "BifrostServerBench.dll", ["workflow-inproc", "20000"]),
    "srvdrain:64": Cell("srvdrain:64", "BifrostServerBench.dll", ["drain", "64"]),
    "srvdrain:2048": Cell("srvdrain:2048", "BifrostServerBench.dll", ["drain", "2048"]),
    "srvdrain:20000": Cell("srvdrain:20000", "BifrostServerBench.dll", ["drain", "20000"]),
    "drain:hosted:Fifo:20000": Cell("drain:hosted:Fifo:20000", "BifrostBench.dll", ["hosted", "Fifo", "20000"]),
    "drain:hosted:Relaxed:20000": Cell("drain:hosted:Relaxed:20000", "BifrostBench.dll", ["hosted", "Relaxed", "20000"]),
    "drain:hosted:KeyedRelaxed:64": Cell("drain:hosted:KeyedRelaxed:64", "BifrostBench.dll", ["hosted", "KeyedRelaxed", "64"]),
    "drain:hosted:KeyedRelaxed:20000": Cell("drain:hosted:KeyedRelaxed:20000", "BifrostBench.dll", ["hosted", "KeyedRelaxed", "20000"]),
}


def parse_arm(text: str) -> Arm:
    name, _, rest = text.partition("=")
    if not name or not rest:
        raise argparse.ArgumentTypeError(f"--arm expects NAME=DIR[:KEY=VAL,...], got {text!r}")
    directory, _, env_text = rest.partition(":")
    env: dict[str, str] = {}
    for pair in filter(None, env_text.split(",")):
        key, _, value = pair.partition("=")
        env[key] = value
    path = Path(directory).resolve()
    if not path.is_dir():
        raise argparse.ArgumentTypeError(f"arm {name}: {path} is not a directory")
    return Arm(name, path, env)


def parse_depth(raw: str, selector: str) -> str:
    try:
        depth = int(raw, 10)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"cell {selector!r}: depth {raw!r} must be a positive integer") from exc
    if depth <= 0:
        raise argparse.ArgumentTypeError(f"cell {selector!r}: depth {depth} must be positive")
    return str(depth)


def parse_cell(text: str) -> Cell:
    token = text.strip()
    if token in NAMED_CELLS:
        named = NAMED_CELLS[token]
        return Cell(named.label, named.dll, list(named.args), named.higher_is_better, named.metric)
    parts = token.split(":")
    kind = parts[0]
    if kind == "emb" and len(parts) == 2:
        depth = parse_depth(parts[1], token)
        return Cell(f"emb:{depth}", "BifrostWorkflowBench.dll", [depth])
    if kind.startswith("emb-") and len(parts) == 2:
        mode = kind[len("emb-"):]
        if mode in SUITE_A_EMB_MODES or mode in SUITE_B_EMB_MODES or mode in SUITE_C_EMB_MODES:
            depth = parse_depth(parts[1], token)
            return Cell(f"emb-{mode}:{depth}", "BifrostWorkflowBench.dll", ["--mode", mode, depth])
    if kind == "srv" and len(parts) == 2:
        depth = parse_depth(parts[1], token)
        return Cell(f"srv:{depth}", "BifrostServerBench.dll", ["workflow", depth])
    if kind.startswith("srv-") and len(parts) == 2:
        mode = kind[len("srv-"):]
        if mode in SUITE_A_SRV_MODES or mode in SUITE_B_SRV_MODES or mode in SUITE_C_SRV_MODES:
            depth = parse_depth(parts[1], token)
            return Cell(f"srv-{mode}:{depth}", "BifrostServerBench.dll", [mode, depth])
    if kind.startswith("sub-") and len(parts) == 2:
        mode = kind[len("sub-"):]
        if mode in SUITE_D_SUB_MODES:
            depth = parse_depth(parts[1], token)
            return Cell(f"sub-{mode}:{depth}", "BifrostSubsystemsBench.dll", ["--mode", mode, "--depths", depth])
    if kind == "srvinproc" and len(parts) == 2:
        depth = parse_depth(parts[1], token)
        return Cell(f"srvinproc:{depth}", "BifrostServerBench.dll", ["workflow-inproc", depth])
    if kind == "srvdrain" and len(parts) == 2:
        depth = parse_depth(parts[1], token)
        return Cell(f"srvdrain:{depth}", "BifrostServerBench.dll", ["drain", depth])
    if kind == "srvkeyed" and len(parts) == 2:
        depth = parse_depth(parts[1], token)
        return Cell(f"srvkeyed:{depth}", "BifrostServerBench.dll", ["keyed", depth])
    if kind == "drain" and len(parts) == 4:
        mode = DRAIN_MODES_BY_LOWER.get(parts[1].lower())
        if mode is None:
            raise argparse.ArgumentTypeError(f"cell {token!r}: unknown drain mode {parts[1]!r}")
        policy = DRAIN_POLICIES_BY_LOWER.get(parts[2].lower())
        if policy is None:
            raise argparse.ArgumentTypeError(f"cell {token!r}: unknown drain policy {parts[2]!r}")
        depth = parse_depth(parts[3], token)
        return Cell(f"drain:{mode}:{policy}:{depth}", "BifrostBench.dll", [mode, policy, depth])
    raise argparse.ArgumentTypeError(f"unknown cell {text!r}")


def parse_cells(text: str) -> list[Cell]:
    cells: list[Cell] = []
    seen: set[str] = set()
    for raw in text.split(","):
        token = raw.strip()
        if not token:
            continue
        expanded = CELL_PRESETS.get(token.lower(), (token,))
        for selector in expanded:
            cell = parse_cell(selector)
            if cell.label not in seen:
                seen.add(cell.label)
                cells.append(cell)
    if not cells:
        raise argparse.ArgumentTypeError("--cells requires at least one cell selector or preset")
    return cells


def fdatasync_usecs(pg: compare.Postgres) -> float | None:
    """Median-free single sample of 8 kB fdatasync latency on the store's data volume."""
    probe = subprocess.run(
        [pg.engine, "exec", pg.cid, "pg_test_fsync", "-s", "2", "-f", "/var/lib/postgresql/data/ab_fsync.tmp"],
        capture_output=True,
        text=True,
    )
    in_single = False
    for line in probe.stdout.splitlines():
        if "one 8kB write" in line:
            in_single = True
            continue
        if in_single and line.strip().startswith("fdatasync"):
            parts = line.split()
            try:
                return float(parts[3])
            except (IndexError, ValueError):
                return None
    return None


def last_row(path: Path) -> dict[str, str] | None:
    if not path.exists():
        return None
    with path.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    return rows[-1] if rows else None


def with_warmup(cell: Cell, warmup: str) -> list[str]:
    """Prepends warm-up depths to the cell's depth argument; the bench runs them in the same process and the last
    CSV row is the measured cell."""
    if not warmup:
        return cell.args
    return [*cell.args[:-1], f"{warmup},{cell.args[-1]}"]


def run_cell(arm: Arm, cell: Cell, pg: compare.Postgres, out: Path, rnd: int, worker_cpus: str, timeout: int, warmup: str = "") -> dict[str, object]:
    # Each bench is published to its own folder (ARM/BifrostWorkflowBench/...), because the benches pin different
    # Microsoft.Extensions versions and one shared output folder would mix them.
    dll = arm.directory / Path(cell.dll).stem / cell.dll
    if not dll.exists():
        dll = arm.directory / cell.dll
    if not dll.exists():
        raise FileNotFoundError(f"arm {arm.name} has no {cell.dll} in {arm.directory}")
    safe = cell.label.replace(":", "-")
    csv_path = out / f"{arm.name}.{safe}.r{rnd}.csv"
    log_path = out / f"{arm.name}.{safe}.r{rnd}.log"
    worker_count = len(compare.parse_cpuset(worker_cpus))
    env = {**os.environ, "DOTNET_PROCESSOR_COUNT": str(worker_count), **arm.env}
    cmd = ["taskset", "-c", worker_cpus, "dotnet", str(dll), pg.conn, *with_warmup(cell, warmup), str(csv_path)]
    started = time.monotonic()
    with log_path.open("w", encoding="utf-8") as log:
        result = subprocess.run(cmd, env=env, stdout=log, stderr=subprocess.STDOUT, timeout=timeout, check=False)
    row = last_row(csv_path) or {}
    depth = cell.args[-1]
    workflow = cell.label.startswith(("emb:", "emb-", "srv:", "srv-", "srvinproc:"))
    qualified = row.get("jobs") == depth and (
        not workflow or "completed_workflows" not in row or row.get("completed_workflows") == depth
    )
    record: dict[str, object] = {
        "arm": arm.name,
        "cell": cell.label,
        "round": rnd,
        "exit": result.returncode or (0 if qualified else 1),
        "qualified": qualified and result.returncode == 0,
        "wall_s": round(time.monotonic() - started, 2),
        **row,
    }
    return record


def summarize(records: list[dict[str, object]], arms: list[Arm], cells: list[Cell]) -> tuple[list[dict[str, object]], list[str]]:
    lines: list[str] = []
    summary: list[dict[str, object]] = []
    base = arms[0].name
    cell_width = max((len(c.label) for c in cells), default=22)
    cell_width = max(22, cell_width)
    for cell in cells:
        per_arm: dict[str, list[float]] = {}
        for arm in arms:
            values = [
                float(r[cell.metric])
                for r in records
                if r["arm"] == arm.name and r["cell"] == cell.label and r.get("exit") == 0 and r.get(cell.metric) not in (None, "")
            ]
            per_arm[arm.name] = values
        cvs = [statistics.pstdev(v) / statistics.mean(v) for v in per_arm.values() if len(v) >= 2 and statistics.mean(v) > 0]
        noise = max(cvs) if cvs else 0.0
        base_values = per_arm.get(base, [])
        base_median = statistics.median(base_values) if base_values else float("nan")
        for arm in arms:
            values = per_arm[arm.name]
            if not values:
                lines.append(f"{cell.label:{cell_width}} {arm.name:14} no successful rounds")
                continue
            median = statistics.median(values)
            ratio = median / base_median if base_median else float("nan")
            gain = (ratio - 1.0) if cell.higher_is_better else (1.0 - ratio)
            if arm.name == base:
                decision = "baseline"
            elif min(len(values), len(base_values)) < 2:
                decision = "too-few-rounds"
            elif gain >= MIN_GAIN and gain >= NOISE_MULTIPLE * noise:
                decision = "keep"
            elif gain <= -GUARD_REGRESSION:
                decision = "regress"
            else:
                decision = "no-signal"
            row = {
                "cell": cell.label,
                "arm": arm.name,
                "n": len(values),
                "median": round(median, 2),
                "min": round(min(values), 2),
                "max": round(max(values), 2),
                "spread": round(max(values) / min(values), 3) if min(values) > 0 else None,
                "ratio_vs_base": round(ratio, 4),
                "session_cv": round(noise, 4),
                "decision": decision,
            }
            extra = {}
            for column in ("worker_cpu_ms_per_job", "store_cpu_ms_per_job", "wal_b_per_job", "stmts_per_job", "commits_per_job"):
                col_values = [float(r[column]) for r in records if r["arm"] == arm.name and r["cell"] == cell.label and r.get(column) not in (None, "")]
                if col_values:
                    extra[column] = round(statistics.median(col_values), 3)
            row.update(extra)
            summary.append(row)
            lines.append(
                f"{cell.label:{cell_width}} {arm.name:14} median {median:10.1f}  [{min(values):.1f}..{max(values):.1f}]  "
                f"x{ratio:.3f}  cv {noise:.3f}  {decision:9}  "
                + "  ".join(f"{k.replace('_per_job', '')}={v}" for k, v in extra.items())
            )
    return summary, lines


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--arm", action="append", type=parse_arm, required=True, help="NAME=DIR[:KEY=VAL,...]; the first arm is the baseline.")
    parser.add_argument(
        "--cells",
        required=True,
        help="Comma-separated cell selectors or presets (low-depth, keyed-guard, gate, post-t2), e.g. emb:64,emb:2048,srv:64,srv:2048.",
    )
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--out", required=True)
    parser.add_argument("--engine", default="podman")
    parser.add_argument("--store-cpus", default="0,1")
    parser.add_argument("--worker-cpus", default="2,3")
    parser.add_argument("--store-data-dir", default=None, help="Host directory for the store's data files (local SSD or NVMe).")
    parser.add_argument("--timeout", type=int, default=1200, help="Seconds per cell run.")
    parser.add_argument(
        "--warmup",
        default="",
        help="Comma-separated depths run first in the same process (e.g. 64 as compare.py does, or 2048,2048,2048 for steady state).",
    )
    parser.add_argument("--max-fsync-drift", type=float, default=0.25, help="Flag the session when fdatasync moves by more than this fraction.")
    args = parser.parse_args()

    if len(args.arm) < 2:
        parser.error("give at least two arms")
    names = [a.name for a in args.arm]
    if len(set(names)) != len(names):
        parser.error("arm names must be unique")
    try:
        cells = parse_cells(args.cells)
    except argparse.ArgumentTypeError as exc:
        parser.error(str(exc))

    out = Path(args.out).resolve()
    out.mkdir(parents=True, exist_ok=True)
    compare.STORE_DATA_DIR = Path(args.store_data_dir).resolve() if args.store_data_dir else None
    compare.POSTGRES_SETTINGS["wal_compression"] = "lz4"

    session: dict[str, object] = {
        "started_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
        "arms": [{"name": a.name, "dir": str(a.directory), "env": a.env} for a in args.arm],
        "cells": [c.label for c in cells],
        "rounds": args.rounds,
        "warmup": args.warmup,
        "store_cpus": args.store_cpus,
        "worker_cpus": args.worker_cpus,
        "store_data_dir": args.store_data_dir,
        "lscpu_model": next((l.split(":", 1)[1].strip() for l in compare.capture(["lscpu"]).splitlines() if l.startswith("Model name")), ""),
        "postgres_settings": compare.POSTGRES_SETTINGS,
    }
    progress_width = max(18, *(len(c.label) for c in cells))
    records: list[dict[str, object]] = []
    pg = compare.Postgres(args.engine, args.store_cpus, out)
    try:
        session["fdatasync_us_before"] = fdatasync_usecs(pg)
        print(f"store {pg.conn.split(';')[1]}  fdatasync {session['fdatasync_us_before']} us", flush=True)
        for rnd in range(1, args.rounds + 1):
            # Alternate the arm order each round so neither arm always runs on a warmer store.
            order = args.arm if rnd % 2 == 1 else list(reversed(args.arm))
            for cell in cells:
                for arm in order:
                    record = run_cell(arm, cell, pg, out, rnd, args.worker_cpus, args.timeout, args.warmup)
                    records.append(record)
                    print(
                        f"r{rnd} {cell.label:{progress_width}} {arm.name:14} exit={record['exit']} "
                        f"{cell.metric}={record.get(cell.metric, '-')} worker={record.get('worker_cpu_ms_per_job', '-')} "
                        f"store={record.get('store_cpu_ms_per_job', '-')} wal={record.get('wal_b_per_job', '-')}",
                        flush=True,
                    )
        session["fdatasync_us_after"] = fdatasync_usecs(pg)
    finally:
        pg.close()

    before, after = session.get("fdatasync_us_before"), session.get("fdatasync_us_after")
    drift = abs(after / before - 1.0) if isinstance(before, float) and isinstance(after, float) and before > 0 else None
    session["fdatasync_drift"] = drift
    session["valid"] = drift is not None and drift <= args.max_fsync_drift and all(r["qualified"] for r in records)
    session["finished_utc"] = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")

    keys: list[str] = []
    for record in records:
        for key in record:
            if key not in keys:
                keys.append(key)
    with (out / "ab.csv").open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=keys)
        writer.writeheader()
        writer.writerows(records)

    summary, lines = summarize(records, args.arm, cells)
    session["summary"] = summary
    (out / "session.json").write_text(json.dumps(session, indent=2) + "\n", encoding="utf-8")
    header = f"fdatasync {before} -> {after} us" + (f" (drift {drift:.0%})" if drift is not None else "")
    if not session["valid"]:
        header += "  ** SESSION INVALID: check disk drift and cell qualification **"
    text = header + "\n" + "\n".join(lines) + "\n"
    (out / "summary.txt").write_text(text, encoding="utf-8")
    print(text, end="")
    return 0 if session["valid"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
