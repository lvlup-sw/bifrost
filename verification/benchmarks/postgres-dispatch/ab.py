#!/usr/bin/env python3
"""Interleaved A/B runner for the #528 gate campaign.

Runs two or more bench arms in a balanced order: a random order of the cells and the arms in each odd round, and its
reverse in the next round. Each cell of each arm gets a fresh, CPU-pinned PostgreSQL 16 store. The runner records the
fdatasync latency of the store disk before and after, and applies the campaign's decision rule (docs/plans/2026-12-11-issue-528-gate-campaign.md,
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
    emb-ENTRY[:N], srv-ENTRY[:N], sub-ENTRY[:N], wlv-ENTRY[:N]
                   the cells of a matrix.json entry through `suite-run` (CONTRACT.md): embedded, server, subsystems and
                   Wolverine bench, with the settings of --profile. N selects one depth of the profile. Each profile cell
                   gets its own driver call and result, the profile sets the warm-up, and the verdict is the paired one of
                   the contract. These cells use wal_compression=off, as the contract says. The other cells use lz4.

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
    suite-a, suite-b, suite-c, suite-d    every Bifrost cell of that suite
"""

from __future__ import annotations

import argparse
import contextlib
import csv
import datetime
import json
import re
import secrets
import statistics
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import compare  # noqa: E402  (shares the store and pinning code with the full suite)
import suite_schema  # noqa: E402

# The contract sets off for the suite cells. The gate campaign of the other cells uses lz4.
WAL_COMPRESSION = {"suite": "off", "baseline": "lz4"}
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
# Selector prefix -> (driver name in matrix.json, bench).
SUITE_BENCHES = {
    "emb": ("workflow", "BifrostWorkflowBench.dll"),
    "srv": ("server", "BifrostServerBench.dll"),
    "sub": ("subsystems", "BifrostSubsystemsBench.dll"),
    "wlv": ("wolverine", "BifrostWolverineBench.dll"),
}
CELL_PRESETS: dict[str, tuple[str, ...]] = {
    "low-depth": LOW_DEPTH_CELLS,
    "keyed-guard": KEYED_GUARD_CELLS,
    "gate": GATE_CELLS,
    "post-t2": POST_T2_CELLS,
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
    suite: list[dict] = field(default_factory=list)  # The profile cells of a suite selector. results() splits them.

    def results(self) -> list[Cell]:
        """One entry for each driver call and its result row."""
        if not self.suite:
            return [self]
        return [Cell(suite_schema.label(c), self.dll, [], c["better"] == "higher", c["metric"], [c]) for c in self.suite]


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


def parse_suite_cell(token: str, suite_cells: list[dict]) -> Cell:
    selector, _, depth = token.partition(":")
    prefix, _, entry = selector.partition("-")
    driver, dll = SUITE_BENCHES[prefix]
    if depth:
        depth = parse_depth(depth, token)
    found = [c for c in suite_cells if c["driver"] == driver and c["entry"] == entry and depth in ("", str(c["depth"]))]
    if not found:
        raise argparse.ArgumentTypeError(f"cell {token!r}: the profile and the matrix have no such cell for the {driver} bench")
    return Cell(selector + (f":{depth}" if depth else ""), dll, [], suite=found)


def parse_cell(text: str, suite_cells: list[dict]) -> Cell:
    token = text.strip()
    if token in NAMED_CELLS:
        named = NAMED_CELLS[token]
        return Cell(named.label, named.dll, list(named.args), named.higher_is_better, named.metric)
    parts = token.split(":")
    kind = parts[0]
    if kind == "emb" and len(parts) == 2:
        depth = parse_depth(parts[1], token)
        return Cell(f"emb:{depth}", "BifrostWorkflowBench.dll", [depth])
    if kind.partition("-")[0] in SUITE_BENCHES and "-" in kind and len(parts) <= 2:
        return parse_suite_cell(token, suite_cells)
    if kind == "srv" and len(parts) == 2:
        depth = parse_depth(parts[1], token)
        return Cell(f"srv:{depth}", "BifrostServerBench.dll", ["workflow", depth])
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


def parse_cells(text: str, suite_cells: list[dict]) -> list[Cell]:
    presets = dict(CELL_PRESETS)
    for suite in suite_schema.SUITES:
        presets[suite] = tuple(dict.fromkeys(
            f"{prefix}-{c['entry']}" for c in suite_cells if c["suite"] == suite for prefix, (driver, _) in SUITE_BENCHES.items() if c["driver"] == driver))
    cells: list[Cell] = []
    seen: set[str] = set()
    for raw in text.split(","):
        token = raw.strip()
        if not token:
            continue
        expanded = presets.get(token.lower(), (token,))
        for selector in expanded:
            cell = parse_cell(selector, suite_cells)
            if cell.label not in seen:
                seen.add(cell.label)
                cells.append(cell)
    if not cells:
        raise argparse.ArgumentTypeError("--cells requires at least one cell selector or preset")
    labels = [result.label for cell in cells for result in cell.results()]
    if repeated := sorted({label for label in labels if labels.count(label) > 1}):
        raise argparse.ArgumentTypeError(f"--cells selects {', '.join(repeated)} more than once")
    return cells


def fdatasync_usecs(engine: str, store_cpus: str, out: Path) -> float | None:
    """The latency of one 8 kB write with fdatasync on the store's data volume."""
    methods = compare.calibrate_fsync(engine, store_cpus, out)["single_8kb_write"]
    return methods.get("fdatasync", {}).get("usecs_per_op")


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


def run_cell(arm: Arm, cell: Cell, args: argparse.Namespace, out: Path, rnd: int, suite: SuiteSession | None) -> dict[str, object]:
    """Run one cell of one arm against its own new store."""
    # Each bench is published to its own folder (ARM/BifrostWorkflowBench/...), because the benches pin different
    # Microsoft.Extensions versions and one shared output folder would mix them.
    dll = arm.directory / Path(cell.dll).stem / cell.dll
    if not dll.exists():
        dll = arm.directory / cell.dll
    if not dll.exists():
        raise FileNotFoundError(f"arm {arm.name} has no {cell.dll} in {arm.directory}")
    stem = out / f"{arm.name}.{re.sub(r'[^A-Za-z0-9.=_]+', '-', cell.label)}.r{rnd}"
    env = {**compare.driver_environment(), "DOTNET_PROCESSOR_COUNT": str(len(compare.parse_cpuset(args.worker_cpus))), **arm.env}
    command = ["taskset", "-c", args.worker_cpus, "dotnet", str(dll)]
    compare.POSTGRES_SETTINGS["wal_compression"] = WAL_COMPRESSION["suite" if cell.suite else "baseline"]
    started = time.monotonic()
    row: dict[str, str] = {}
    code = 0
    try:
        image = suite.images["pgvector"]["pinned"] if cell.suite and cell.suite[0]["vector_store"] else None
        memory_gb = suite.profile["contract"]["store_memory_gb"] if cell.suite else compare.BASELINE_MEMORY_GB
        with contextlib.closing(compare.Postgres(args.engine, args.store_cpus, out, image=image, memory_gb=memory_gb)) as pg:
            if cell.suite:
                row = suite.run(command, cell.suite[0], pg, stem, env)
            else:
                csv_path = stem.with_name(stem.name + ".csv")
                with stem.with_name(stem.name + ".log").open("w", encoding="utf-8") as log:
                    compare.run_driver([*command, pg.conn, *with_warmup(cell, args.warmup), str(csv_path)], env=env, timeout=args.timeout, log=log)
                row = last_row(csv_path) or {}
    except subprocess.CalledProcessError as error:
        code = error.returncode
    except (subprocess.TimeoutExpired, OSError, ValueError, RuntimeError) as error:
        code = 1
        print(f"{stem.name}: {compare.failure_text(error)}", flush=True)
    qualified = code == 0 and bool(row)
    if qualified and not cell.suite:
        depth = cell.args[-1]
        workflow = cell.label.startswith(("emb:", "srv:", "srvinproc:"))
        qualified = row.get("jobs") == depth and (
            not workflow or "completed_workflows" not in row or row.get("completed_workflows") == depth
        )
    return {
        "arm": arm.name,
        "cell": cell.label,
        "round": rnd,
        "exit": code or (0 if qualified else 1),
        "qualified": qualified,
        "wall_s": round(time.monotonic() - started, 2),
        # The `arm` of a suite row names the engine arm, which the cell label holds already.
        **{k: v for k, v in row.items() if k != "arm"},
    }


class SuiteSession:
    """The profile and the images that the suite cells of all arms share."""

    def __init__(self, engine: str, store_cpus: str, profile_path: Path, images: dict[str, dict[str, str]]) -> None:
        raw = profile_path.read_bytes()
        self.engine, self.store_cpus, self.profile_path, self.images = engine, store_cpus, profile_path, images
        self.profile, self.digest = json.loads(raw), suite_schema.sha256(raw)

    def run(self, command: list[str], cell: dict, pg: compare.Postgres, stem: Path, env: dict[str, str]) -> dict[str, str]:
        timeout = self.profile["session"]["cell_timeout_s"] + 30
        with compare.suite_store(self.engine, self.store_cpus, cell["driver"], self.images, pg) as store:
            output = compare.call_suite_driver("suite-run", command, [cell], store, stem, {**env, "BENCH_PROFILE": str(self.profile_path)}, timeout)
        rows = suite_schema.read_rows(output)
        suite_schema.check_block(rows, [cell], self.profile, self.digest)
        return rows[0]


def summarize(records: list[dict[str, object]], arms: list[Arm], cells: list[Cell], min_effect: float) -> tuple[list[dict[str, object]], list[str]]:
    lines: list[str] = []
    summary: list[dict[str, object]] = []
    base = arms[0].name
    cell_width = max((len(c.label) for c in cells), default=22)
    cell_width = max(22, cell_width)
    for cell in cells:
        by_round: dict[str, dict[int, float]] = {}
        for arm in arms:
            by_round[arm.name] = {
                r["round"]: float(r[cell.metric])
                for r in records
                if r["arm"] == arm.name and r["cell"] == cell.label and r.get("exit") == 0 and r.get(cell.metric) not in (None, "")
            }
        per_arm = {name: list(values.values()) for name, values in by_round.items()}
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
            elif cell.suite:
                common = by_round[arm.name].keys() & by_round[base].keys()
                a, b = ({n: by_round[name][n] for n in common} for name in (arm.name, base))
                decision = suite_schema.paired(a, b, "higher" if cell.higher_is_better else "lower", min_effect)["verdict"]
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
            unit = "unit" if cell.suite else "job"
            for column in (f"{name}_per_{unit}" for name in ("worker_cpu_ms", "store_cpu_ms", "wal_b", "stmts", "commits")):
                col_values = [float(r[column]) for r in records if r["arm"] == arm.name and r["cell"] == cell.label and r.get(column) not in (None, "")]
                if col_values:
                    extra[column] = round(statistics.median(col_values), 3)
            row.update(extra)
            summary.append(row)
            lines.append(
                f"{cell.label:{cell_width}} {arm.name:14} median {median:10.1f}  [{min(values):.1f}..{max(values):.1f}]  "
                f"x{ratio:.3f}  cv {noise:.3f}  {decision:9}  "
                + "  ".join(f"{k.rpartition('_per_')[0]}={v}" for k, v in extra.items())
            )
    return summary, lines


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--arm", action="append", type=parse_arm, required=True, help="NAME=DIR[:KEY=VAL,...]; the first arm is the baseline.")
    parser.add_argument(
        "--cells",
        required=True,
        help="Comma-separated cell selectors or presets (low-depth, keyed-guard, gate, post-t2, suite-a to suite-d), e.g. emb:64,srv:2048,emb-fork4.",
    )
    parser.add_argument("--profile", choices=("standard", "smoke"), default="standard", help="Settings of the suite cells (profile.json).")
    parser.add_argument("--vector-image", default=compare.VECTOR_IMAGE, help="PostgreSQL image for the vector workloads.")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--seed", type=int, default=None, help="Seed for the order of the cells and the arms (recorded in session.json).")
    parser.add_argument("--out", required=True)
    parser.add_argument("--engine", default="podman")
    parser.add_argument("--store-cpus", default="0,1")
    parser.add_argument("--worker-cpus", default="2,3")
    parser.add_argument("--store-data-dir", default=None, help="Host directory for the store's data files (local SSD or NVMe).")
    parser.add_argument("--timeout", type=int, default=1200, help="Seconds per baseline cell run. The profile limits the suite cells.")
    parser.add_argument(
        "--warmup",
        default="",
        help="Comma-separated depths run first in the same process of a baseline cell (e.g. 64 as compare.py does, or 2048,2048,2048 for steady state).",
    )
    parser.add_argument("--max-fsync-drift", type=float, default=0.25, help="Flag the session when fdatasync moves by more than this fraction.")
    args = parser.parse_args()

    if len(args.arm) < 2:
        parser.error("give at least two arms")
    names = [a.name for a in args.arm]
    if len(set(names)) != len(names):
        parser.error("arm names must be unique")
    compare.unwind_on_signals()
    profile_bytes = suite_schema.resolve(args.profile)
    profile = json.loads(profile_bytes)
    suite_cells, _ = suite_schema.expected(profile, json.loads(suite_schema.MATRIX.read_bytes()), suite_schema.SUITES)
    try:
        cells = parse_cells(args.cells, suite_cells)
    except argparse.ArgumentTypeError as exc:
        parser.error(str(exc))
    selected = [c for cell in cells for c in cell.suite]
    if selected and not args.store_data_dir:
        parser.error("suite cells need --store-data-dir")

    out = Path(args.out).resolve()
    out.mkdir(parents=True, exist_ok=True)
    compare.STORE_DATA_DIR = Path(args.store_data_dir).resolve() if args.store_data_dir else None
    seed = secrets.randbelow(2**31) if args.seed is None else args.seed
    images = {name: compare.resolve_image(args.engine, reference) for name, reference, needed in (
        ("postgres", compare.POSTGRES_IMAGE, True),
        ("pgvector", args.vector_image, any(c["vector_store"] for c in selected)),
        ("rabbitmq", compare.RABBITMQ_IMAGE, any(c["driver"] == "wolverine" for c in selected))) if needed}
    compare.POSTGRES_IMAGE = images["postgres"]["pinned"]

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
        "postgres_settings": {k: v for k, v in compare.POSTGRES_SETTINGS.items() if k != "wal_compression"},
        "wal_compression": WAL_COMPRESSION,
        "images": images,
        "seed": seed,
    }
    suite = None
    if selected:
        (out / "profile.json").write_bytes(profile_bytes)
        suite = SuiteSession(args.engine, args.store_cpus, out / "profile.json", images)
        session.update(profile=args.profile, profile_sha256=suite.digest)
    results = [result for cell in cells for result in cell.results()]
    progress_width = max(18, *(len(c.label) for c in results))
    records: list[dict[str, object]] = []
    try:
        session["fdatasync_us_before"] = fdatasync_usecs(args.engine, args.store_cpus, out)
        print(f"fdatasync {session['fdatasync_us_before']} us", flush=True)
        for rnd in range(1, args.rounds + 1):
            order = compare.in_round_order(seed, rnd, lambda rng: [
                (cell, arm) for cell in rng.sample(results, len(results)) for arm in rng.sample(args.arm, len(args.arm))])
            for cell, arm in order:
                record = run_cell(arm, cell, args, out, rnd, suite)
                records.append(record)
                unit = "unit" if cell.suite else "job"
                print(
                    f"r{rnd} {cell.label:{progress_width}} {arm.name:14} exit={record['exit']} "
                    f"{cell.metric}={record.get(cell.metric, '-')} worker={record.get(f'worker_cpu_ms_per_{unit}', '-')} "
                    f"store={record.get(f'store_cpu_ms_per_{unit}', '-')} wal={record.get(f'wal_b_per_{unit}', '-')}",
                    flush=True,
                )
        session["fdatasync_us_after"] = fdatasync_usecs(args.engine, args.store_cpus, out)
    finally:
        compare.remove_session_containers(args.engine)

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

    summary, lines = summarize(records, args.arm, results, profile["session"]["min_effect"])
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
