"""Shared suite schema, topology buckets, and parity validation (Epic #657 DR-1 / U-20)."""
from __future__ import annotations

import csv
import math
import statistics
from pathlib import Path

TOPOLOGY_EMBEDDED = "embedded-in-process"
TOPOLOGY_HTTP2_SERVER = "http2-server"
TOPOLOGY_EVENT_BROKER = "event-driven-broker"
TOPOLOGY_MULTI_CELL = "multi-cell-distributed"

VALID_TOPOLOGY_BUCKETS = (
    TOPOLOGY_EMBEDDED,
    TOPOLOGY_HTTP2_SERVER,
    TOPOLOGY_EVENT_BROKER,
    TOPOLOGY_MULTI_CELL,
)

SUITE_A_WORKLOADS = (
    "fork4",
    "branch-loop",
    "saga-0",
    "saga-retry",
    "saga-compensate",
)

SUITE_B_WORKLOADS = (
    "sleep-timers",
    "signal-late",
    "signal-early",
    "approval",
    "tx-admit-emit",
)

SUITE_C_WORKLOADS = (
    "noisy-neighbor",
    "payload-io-matrix",
    "mixed-ops-crash",
)

SUITE_D_WORKLOADS = (
    "agents-memo",
    "ontology-guardrails",
    "multicell-r14",
)

LOGICAL_STEPS_PER_RUN: dict[str, float] = {
    "three-steps": 3.0,
    "fork4": 5.0,
    "fork8": 9.0,
    "branch-loop": 2.9,
    "saga-0": 3.0,
    "saga-retry": 3.1,
    "saga-compensate": 2.9,
    "sleep-timers": 1.0,
    "signal-late": 2.0,
    "signal-early": 2.0,
    "approval": 2.0,
    "tx-admit-emit": 1.0,
    "noisy-neighbor": 1.0,
    "payload-io-matrix": 3.0,
    "mixed-ops-crash": 3.0,
    "agents-memo": 5.0,
    "ontology-guardrails": 1.0,
    "multicell-r14": 3.0,
}

SUITE_CODE_FOR_WORKLOAD: dict[str, str] = {
    "three-steps": "baseline",
    "fork4": "A1",
    "fork8": "A1",
    "branch-loop": "A2",
    "saga-0": "A3",
    "saga-retry": "A3",
    "saga-compensate": "A3",
    "sleep-timers": "B1",
    "signal-late": "B2",
    "signal-early": "B2",
    "approval": "B2",
    "tx-admit-emit": "B3",
    "noisy-neighbor": "C1",
    "payload-io-matrix": "C2",
    "mixed-ops-crash": "C3",
    "agents-memo": "D1",
    "ontology-guardrails": "D2",
    "multicell-r14": "D3",
}

SUITE_SUMMARY_COLUMNS = (
    "suite",
    "topology_bucket",
    "workload",
    "arm",
    "engine",
    "pg_major",
    "depth",
    "runs",
    "fault_rate",
    "payload_bytes",
    "handler_delay_ms",
    "runs_per_s",
    "runs_per_s_min",
    "runs_per_s_max",
    "logical_steps_per_s",
    "commits_per_unit",
    "stmts_per_unit",
    "wal_b_per_unit",
    "db_ms_per_unit",
    "wal_syncs_per_unit",
    "store_cpu_ms_per_unit",
    "worker_cpu_ms_per_unit",
    "p50_ms",
    "p95_ms",
    "p99_ms",
    "wake_lag_p99_ms",
    "quiet_tenant_p99_ms",
    "recovery_takeover_ms",
    "barrier_verified",
    "census_verified",
)


def topology_bucket_for(arm: str) -> str:
    """Return the strict topology bucket for a benchmark arm (U-20)."""
    lowered = arm.strip().lower()
    if lowered.startswith("bifrost-multicell"):
        return TOPOLOGY_MULTI_CELL
    if lowered.startswith(("bifrost-server", "restate-")):
        return TOPOLOGY_HTTP2_SERVER
    if lowered.startswith("inngest-"):
        return TOPOLOGY_EVENT_BROKER
    if lowered.startswith(("bifrost", "dbos-", "tickerq-", "hangfire-", "warp-")):
        return TOPOLOGY_EMBEDDED
    raise ValueError(f"Unclassified benchmark arm '{arm}' has no topology bucket (U-20).")


def workload_from_arm(arm: str) -> str:
    """Extract canonical workload slug from a benchmark arm name."""
    lowered = arm.strip().lower()
    for suffix in (
        "fork8",
        "fork4",
        "branch-loop",
        "saga-compensate",
        "saga-retry",
        "saga-0",
        "sleep-timers",
        "signal-late",
        "signal-early",
        "approval",
        "tx-admit-emit",
        "noisy-neighbor",
        "payload-io-matrix",
        "mixed-ops-crash",
        "agents-memo",
        "ontology-guardrails",
        "multicell-r14",
    ):
        if lowered.endswith(f"-{suffix}") or lowered == suffix:
            return suffix
    if lowered.endswith("-workflow") or lowered == "bifrost-workflow":
        return "three-steps"
    return "single-job"


def fault_rate_for_workload(workload: str) -> str:
    if workload in ("saga-retry", "saga-compensate"):
        return "0.10"
    if workload == "saga-0":
        return "0.00"
    return "0.00"


def _median_or_blank(values: list[float], fmt: str) -> str:
    clean = [v for v in values if math.isfinite(v)]
    if not clean:
        return ""
    return format(statistics.median(clean), fmt)


def _float_or_nan(raw: object) -> float:
    if raw is None or raw == "":
        return math.nan
    try:
        return float(raw)
    except (TypeError, ValueError):
        return math.nan


def write_suite_summary_csv(
    out_path: Path,
    raw_rows: list[dict[str, object]],
    pg_major: str,
    parity_preflight: dict[str, object] | None,
) -> list[dict[str, str]]:
    """Aggregate per-round suite observations into the unified DR-1 suite-summary.csv schema."""
    preflight_arms = (parity_preflight or {}).get("arms", {}) if isinstance(parity_preflight, dict) else {}
    grouped: dict[tuple[str, str, int, str, str], list[dict[str, object]]] = {}
    for row in raw_rows:
        arm = str(row.get("arm") or row.get("mode") or "").strip()
        engine = str(row.get("engine") or "").strip()
        depth = int(row.get("depth") or row.get("jobs") or 0)
        payload_bytes = str(row.get("payload_bytes") or "64").strip() or "64"
        handler_delay_ms = str(row.get("handler_delay_ms") or "0").strip() or "0"
        if not arm or depth <= 0:
            continue
        grouped.setdefault((arm, engine, depth, payload_bytes, handler_delay_ms), []).append(row)

    summary_rows: list[dict[str, str]] = []
    for (arm, engine, depth, payload_bytes, handler_delay_ms), group in sorted(grouped.items()):
        workload = str(group[0].get("workload") or workload_from_arm(arm))
        suite_code = str(group[0].get("suite") or SUITE_CODE_FOR_WORKLOAD.get(workload, "baseline"))
        bucket = topology_bucket_for(arm)
        steps_mult = LOGICAL_STEPS_PER_RUN.get(workload, 1.0)
        rates = [_float_or_nan(r.get("runs_per_s") or r.get("drain_per_s")) for r in group]
        valid_rates = [r for r in rates if math.isfinite(r) and r > 0]
        med_rate = statistics.median(valid_rates) if valid_rates else math.nan

        barrier_entry = preflight_arms.get(arm) or preflight_arms.get(f"{bucket}:{workload}") or {}
        if isinstance(barrier_entry, dict) and "step_barrier_verified" in barrier_entry:
            barrier_ok = bool(barrier_entry["step_barrier_verified"])
        else:
            barrier_ok = all(str(r.get("barrier_verified", "")).lower() == "true" for r in group) and bool(group)

        census_ok = all(str(r.get("census_verified", "true")).lower() == "true" for r in group)

        summary_rows.append({
            "suite": suite_code,
            "topology_bucket": bucket,
            "workload": workload,
            "arm": arm,
            "engine": engine,
            "pg_major": str(pg_major),
            "depth": str(depth),
            "runs": str(len(group)),
            "fault_rate": str(group[0].get("fault_rate") or fault_rate_for_workload(workload)),
            "payload_bytes": payload_bytes,
            "handler_delay_ms": handler_delay_ms,
            "runs_per_s": f"{med_rate:.1f}" if math.isfinite(med_rate) else "",
            "runs_per_s_min": f"{min(valid_rates):.1f}" if valid_rates else "",
            "runs_per_s_max": f"{max(valid_rates):.1f}" if valid_rates else "",
            "logical_steps_per_s": f"{med_rate * steps_mult:.1f}" if math.isfinite(med_rate) else "",
            "commits_per_unit": _median_or_blank([_float_or_nan(r.get("commits_per_unit") or r.get("commits_per_job")) for r in group], ".4f"),
            "stmts_per_unit": _median_or_blank([_float_or_nan(r.get("stmts_per_unit") or r.get("stmts_per_job")) for r in group], ".3f"),
            "wal_b_per_unit": _median_or_blank([_float_or_nan(r.get("wal_b_per_unit") or r.get("wal_b_per_job")) for r in group], ".1f"),
            "db_ms_per_unit": _median_or_blank([_float_or_nan(r.get("db_ms_per_unit") or r.get("db_ms_per_job")) for r in group], ".3f"),
            "wal_syncs_per_unit": _median_or_blank([_float_or_nan(r.get("wal_syncs_per_unit") or r.get("wal_syncs_per_job")) for r in group], ".4f"),
            "store_cpu_ms_per_unit": _median_or_blank([_float_or_nan(r.get("store_cpu_ms_per_unit") or r.get("store_cpu_ms_per_job")) for r in group], ".4f"),
            "worker_cpu_ms_per_unit": _median_or_blank([_float_or_nan(r.get("worker_cpu_ms_per_unit") or r.get("worker_cpu_ms_per_job")) for r in group], ".4f"),
            "p50_ms": _median_or_blank([_float_or_nan(r.get("p50_ms")) for r in group], ".3f"),
            "p95_ms": _median_or_blank([_float_or_nan(r.get("p95_ms")) for r in group], ".3f"),
            "p99_ms": _median_or_blank([_float_or_nan(r.get("p99_ms")) for r in group], ".3f"),
            "wake_lag_p99_ms": _median_or_blank([_float_or_nan(r.get("wake_lag_p99_ms")) for r in group], ".3f"),
            "quiet_tenant_p99_ms": _median_or_blank([_float_or_nan(r.get("quiet_tenant_p99_ms")) for r in group], ".3f"),
            "recovery_takeover_ms": _median_or_blank([_float_or_nan(r.get("recovery_takeover_ms")) for r in group], ".1f"),
            "barrier_verified": "true" if barrier_ok else "false",
            "census_verified": "true" if census_ok else "false",
        })

    with out_path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=SUITE_SUMMARY_COLUMNS)
        writer.writeheader()
        writer.writerows(summary_rows)
    return summary_rows


def validate_suite_rows(rows: list[dict[str, str]]) -> None:
    """Fail-closed validation for DR-1 suite summary rows (used by qualify.py)."""
    if not rows:
        raise ValueError("suite-summary.csv contains no rows")
    for row in rows:
        arm = row.get("arm", "")
        bucket = row.get("topology_bucket", "")
        if bucket not in VALID_TOPOLOGY_BUCKETS:
            raise ValueError(f"Invalid topology_bucket '{bucket}' for arm '{arm}'")
        if bucket != topology_bucket_for(arm):
            raise ValueError(f"Mismatched topology_bucket '{bucket}' for arm '{arm}' (expected '{topology_bucket_for(arm)}')")
        if row.get("barrier_verified") != "true":
            raise ValueError(f"Arm '{arm}' ({row.get('workload')}) lacks verified durability barrier")
        if row.get("census_verified") != "true":
            raise ValueError(f"Arm '{arm}' ({row.get('workload')}) lacks verified deterministic census")
