"""The suite contract as code: profile resolution, expected cells, row checks and reports (CONTRACT.md).

compare.py, ab.py and qualify.py share this file, so a row passes the same checks when it is written and when it is
published. It uses only the standard library and starts nothing.
"""
from __future__ import annotations

import copy
import csv
import hashlib
import json
import math
from pathlib import Path
import statistics

HERE = Path(__file__).resolve().parent
PROFILE = HERE / "profile.json"
MATRIX = HERE / "matrix.json"
SUITES = ("suite-a", "suite-b", "suite-c", "suite-d")
LOADS = ("closed", "open", "parked", "fixed")
ROLES = ("ranked", "control", "diagnostic")
# The end of the name of a diagnostic arm that is a ranked arm with its store sized for the host (CONTRACT.md section 9).
TUNED_STORE = "-partitions"
WITHHELD = "no verdict"

TOPOLOGY_EMBEDDED = "embedded-in-process"
TOPOLOGY_HTTP2_SERVER = "http2-server"
TOPOLOGY_EVENT_BROKER = "event-driven-broker"
TOPOLOGY_MULTI_CELL = "multi-cell-distributed"
TOPOLOGY_BUCKETS = (TOPOLOGY_EMBEDDED, TOPOLOGY_HTTP2_SERVER, TOPOLOGY_EVENT_BROKER, TOPOLOGY_MULTI_CELL)

ROW_COLUMNS = tuple(
    """arm,entry,engine,store,depth,variant,units,started,window_s,runs_per_s,saturated,
    p50_ms,p95_ms,p99_ms,max_ms,samples,
    timer_lag_p50_ms,timer_lag_p99_ms,wake_lag_p50_ms,wake_lag_p99_ms,
    quiet_p50_ms,quiet_p95_ms,quiet_p99_ms,noisy_per_s,jain,
    takeover_ms,delivery_lag_p50_ms,delivery_lag_p99_ms,recall,overhead_ms,
    commits_per_unit,stmts_per_unit,wal_b_per_unit,db_ms_per_unit,wal_syncs_per_unit,store_cpu_ms_per_unit,worker_cpu_ms_per_unit,
    retries,compensations,children,re_executions,resends,parked_peak,parked_slots,peak_handlers,
    work_verified,census_verified,profile_sha256""".replace("\n", "").replace(" ", "").split(",")
)
TEXT_COLUMNS = ("arm", "entry", "engine", "store", "variant", "saturated", "work_verified", "census_verified", "profile_sha256")
NUMBER_COLUMNS = tuple(c for c in ROW_COLUMNS if c not in TEXT_COLUMNS)
POSTGRES_ONLY = ("commits_per_unit", "stmts_per_unit", "db_ms_per_unit", "wal_syncs_per_unit")
COSTS = (*POSTGRES_ONLY, "wal_b_per_unit", "store_cpu_ms_per_unit", "worker_cpu_ms_per_unit")
LATENCY = ("p50_ms", "p95_ms", "p99_ms", "max_ms", "samples")
P99_COLUMNS = ("p99_ms", "timer_lag_p99_ms", "wake_lag_p99_ms", "quiet_p99_ms", "delivery_lag_p99_ms")
# A run that ends or a timer that fires earlier than this many ms before its due time is a defect. A delivery can precede the terminal state.
MAX_EARLY_MS = 2
# The clock of a runtime can end a delay this many ms early.
TIMER_TOLERANCE_MS = 1
DUE_COLUMNS = ("p50_ms", "timer_lag_p50_ms", "wake_lag_p50_ms", "quiet_p50_ms")
# The workloads or the load that a column belongs to. Elsewhere it is blank.
OWNED_COLUMNS = {
    **dict.fromkeys(("quiet_p50_ms", "quiet_p95_ms", "quiet_p99_ms", "noisy_per_s", "jain"), ("noisy-neighbor",)),
    **dict.fromkeys(("wake_lag_p50_ms", "wake_lag_p99_ms", "parked_peak", "parked_slots"), ("parked",)),
    **dict.fromkeys(("delivery_lag_p50_ms", "delivery_lag_p99_ms"), ("tx-admit-emit", "tx-admit-emit-paced", "forward-reply")),
    "takeover_ms": ("crash-takeover", "cell-crash"), "recall": ("vector-search",), "overhead_ms": ("memo-write", "memo-replay"),
}
# The runs of these workloads are in a step or in the code after a step when SIGKILL ends their worker.
KILLED = ("crash-takeover", "memo-replay", "cell-crash")
# The least that a qualified session needs. The gate judges a session by the profile of its own revision, so a profile can ask
# for more than this and not for less.
FLOORS = {"min_rounds": 5, "min_window_s": 10, "min_effect": 0.05, "min_p99_samples": 1000}
# The workloads that measure a number of operations and not a window. They need this many samples in place of min_window_s.
SAMPLE_FLOORS = {
    "sleep-timers": 1000, "run-search": 100, "crash-takeover": 5, "memo-write": 1000, "memo-replay": 64, "vector-search": 1000,
    "escrow-transfer": 1000, "drained-cutover": 20, "cell-crash": 5,
}
# The values that suite-probe must report as applied, by their profile names.
EFFECTIVE = ("producers", "max_executing_handlers", "client_poll_ms", "retry")
MEDIANS = tuple(c for c in NUMBER_COLUMNS if c != "depth")
CELL_COLUMNS = ("run", *ROW_COLUMNS, "barrier_verified")
SUMMARY_COLUMNS = (
    "suite", "code", "entry", "topology_bucket", "arm", "engine", "role", "pg_major", "depth", "variant", "runs",
    "metric", "better", "metric_median", "metric_min", "metric_max", "saturated_runs", *MEDIANS,
    "barrier_verified", "census_verified", "work_verified",
)
COMPARISON_COLUMNS = (
    "suite", "code", "entry", "topology_bucket", "depth", "variant", "metric", "better", "arm", "against",
    "rounds", "ratio", "low", "high", "coverage", "verdict",
)
EXCLUSION_COLUMNS = ("suite", "code", "entry", "engine", "reason")
VERDICT_COLUMNS = ("verdicts", "coverage", "wrong_by_chance")
REPORTS = ("suite-cells.csv", "suite-summary.csv", "suite-comparisons.csv", "suite-verdicts.csv", "suite-exclusions.csv")
# The coverage of the interval that every verdict has at least (CONTRACT.md section 9).
COVERAGE = 0.9375


def topology_bucket_for(arm: str) -> str:
    """Return the strict topology bucket for a benchmark arm (U-20)."""
    lowered = arm.strip().lower()
    if lowered.startswith("bifrost-multicell-"):
        return TOPOLOGY_MULTI_CELL
    if lowered.startswith(("bifrost-server-", "restate-")):
        return TOPOLOGY_HTTP2_SERVER
    if lowered.startswith(("inngest-", "bifrost-rabbitmq-")):
        return TOPOLOGY_EVENT_BROKER
    if lowered.startswith(("bifrost-", "npgsql-", "dbos-")):
        return TOPOLOGY_EMBEDDED
    raise ValueError(f"Unclassified benchmark arm '{arm}' has no topology bucket (U-20).")


def only_postgres(cell: dict) -> bool:
    """Whether the store of the arm is PostgreSQL alone. The event-driven arms add Redis or RabbitMQ, and Restate has its own store."""
    return cell["engine"] != "restate" and cell["bucket"] != TOPOLOGY_EVENT_BROKER


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _merge(base: dict, overlay: dict, at: str) -> None:
    for key, value in overlay.items():
        where = f"{at}.{key}"
        if key not in base:
            raise ValueError(f"The overlay sets the unknown key {where}")
        old = base[key]
        numbers = all(type(v) in (int, float) for v in (old, value))
        if type(old) is not type(value) and not numbers:
            raise ValueError(f"The overlay changes the type of {where}")
        if isinstance(value, dict):
            _merge(old, value, where)
            continue
        if key == "cells" and any(set(cell) != set(old[0]) for cell in value):
            raise ValueError(f"Each cell of {where} needs exactly the keys {sorted(old[0])}")
        base[key] = copy.deepcopy(value)


def resolve(name: str, raw: bytes | None = None) -> bytes:
    """The resolved profile file. In an overlay, `*` sets a key only in the workloads that already have it."""
    profile = json.loads(PROFILE.read_bytes() if raw is None else raw)
    overlays = profile.pop("overlays")
    workloads = profile["workloads"]
    for entry, settings in workloads.items():
        if not settings["cells"] or any(set(cell) != set(settings["cells"][0]) for cell in settings["cells"]):
            raise ValueError(f"The cells of {entry} need the same keys")
    if name != "standard":
        if name not in overlays:
            raise ValueError(f"Unknown profile {name!r} (valid: standard, {', '.join(overlays)})")
        overlay = overlays[name]
        shared = overlay["workloads"].pop("*", {})
        for key in shared:
            if not any(key in settings for settings in workloads.values()):
                raise ValueError(f"The overlay sets workloads.*.{key}, and no workload has that key")
        for entry, settings in workloads.items():
            _merge(settings, {k: v for k, v in shared.items() if k in settings}, f"workloads.{entry}")
        _merge(profile, overlay, "profile")
    profile["name"] = name
    return (json.dumps(profile, indent=2, sort_keys=True) + "\n").encode()


def variant_of(entry: str, spec: dict, cell: dict) -> str:
    missing = [axis for axis in spec.get("axes", ()) if axis not in cell]
    if missing:
        raise ValueError(f"The cells of {entry} lack the axes {missing}")
    return ";".join(f"{axis}={cell[axis]}" for axis in spec.get("axes", ()))


def key_of(cell: dict) -> tuple[str, int, str]:
    """Identity of a cell and of its row. An arm belongs to one entry."""
    return str(cell["arm"]), int(cell["depth"]), str(cell["variant"])


def expected(profile: dict, matrix: dict, suites, workloads=None, engines=None) -> tuple[list[dict], list[dict]]:
    """Every cell that the selection must contain, and every recorded exclusion. The whole matrix is checked first."""
    entries, known = matrix["entries"], matrix["engines"]
    if set(entries) != set(profile["workloads"]):
        raise ValueError(f"The matrix and the profile name different workloads: {sorted(set(entries) ^ set(profile['workloads']))}")
    if set(matrix["drivers"]["defaults"]) != set(known):
        raise ValueError("Each engine needs exactly one default driver")
    for name, names, valid in (("suite", suites, SUITES), ("workload", workloads or (), entries), ("engine", engines or (), known)):
        if unknown := sorted(set(names) - set(valid)):
            raise ValueError(f"Unknown {name}(s): {', '.join(unknown)}")
    if outside := sorted(e for e in workloads or () if entries[e]["suite"] not in suites):
        raise ValueError(f"The selected suites do not have: {', '.join(outside)}")

    cells: list[dict] = []
    exclusions: list[dict] = []
    owners: dict[str, str] = {}
    for entry, spec in entries.items():
        settings = profile["workloads"][entry]
        if set(spec["arms"]) != set(known):
            raise ValueError(f"{entry}: these engines need an arm or an exclusion: {sorted(set(spec['arms']) ^ set(known))}")
        if spec["suite"] not in SUITES or settings["load"] not in LOADS or spec["better"] not in ("higher", "lower") or spec["metric"] not in NUMBER_COLUMNS:
            raise ValueError(f"{entry}: invalid suite, load, metric or direction")
        shapes = [(cell["depth"], variant_of(entry, spec, cell)) for cell in settings["cells"]]
        if len(set(shapes)) != len(shapes):
            raise ValueError(f"{entry}: two cells have the same depth and variant")
        selected = spec["suite"] in suites and (not workloads or entry in workloads)
        for engine in known:
            arms = spec["arms"][engine]
            keep = selected and (not engines or engine in engines)
            if "excluded" in arms:
                if len(arms) != 1 or not arms["excluded"]:
                    raise ValueError(f"{entry}: an exclusion of {engine} needs one reason and no arm")
                if keep:
                    exclusions.append(dict(suite=spec["suite"], code=spec["code"], entry=entry, engine=engine, reason=arms["excluded"]))
                continue
            if not arms:
                raise ValueError(f"{entry}: {engine} has no arm and no exclusion")
            for arm, role in arms.items():
                if role not in ROLES or owners.setdefault(arm, entry) != entry:
                    raise ValueError(f"{entry}: arm {arm} has an unknown role or belongs to two entries")
                bucket = topology_bucket_for(arm)
                if not keep:
                    continue
                for cell, (depth, variant) in zip(settings["cells"], shapes):
                    params = {**profile["contract"], **settings, **cell}
                    for key in ("cells", "load", "depth"):
                        del params[key]
                    cells.append(dict(
                        arm=arm, entry=entry, code=spec["code"], load=settings["load"], depth=depth, variant=variant, params=params,
                        suite=spec["suite"], engine=engine, driver=matrix["drivers"]["arms"].get(arm, matrix["drivers"]["defaults"][engine]),
                        role=role, bucket=bucket, metric=spec["metric"], better=spec["better"], vector_store=spec.get("vector_store", False),
                    ))
    if stray := sorted(set(matrix["drivers"]["arms"]) - set(owners)):
        raise ValueError(f"The driver overrides name unknown arms: {', '.join(stray)}")
    return cells, exclusions


def cells_json(cells: list[dict]) -> str:
    """The `cells.json` that a driver reads."""
    return json.dumps([{k: c[k] for k in ("arm", "entry", "code", "load", "depth", "variant", "params")} for c in cells], indent=1) + "\n"


def number(value: object) -> float:
    """A finite number, or NaN for a blank or malformed field."""
    try:
        parsed = float(str(value))
    except ValueError:
        return math.nan
    return parsed if math.isfinite(parsed) else math.nan


def implied_counts(cell: dict, runs: int) -> dict[str, int]:
    """Retries, compensations, children and repeated steps that the run indexes imply (CONTRACT.md section 5).

    `runs` is the number of started runs.
    """
    params, workload = cell["params"], cell["entry"].removesuffix("-paced")
    faults = math.ceil(runs / params["retry"]["fault_every"])
    # A kill loses the one open dispatch of each run. In a cell crash, half of the runs start only after the kill.
    lost = {"cell-crash": runs // 2}.get(workload, runs) if workload in KILLED else 0
    retries = faults if workload == "saga-retry" else lost
    return {
        "retries": retries,
        "re_executions": 0 if workload == "memo-replay" else retries,
        "compensations": faults if workload == "saga-compensate" else 0,
        "children": runs // 10 * 3 + max(0, runs % 10 - 7) if workload == "branch-loop" else 0,
    }


def planned_runs(cell: dict) -> int | None:
    """The number of runs that the cell must start, or the quiet runs of a noisy neighbor. A closed load has no fixed number."""
    params, depth, entry = cell["params"], cell["depth"], cell["entry"]
    if cell["load"] == "parked" or entry == "memo-replay":
        return depth
    if entry in ("crash-takeover", "cell-crash"):
        return depth * params["trials"] * (2 if entry == "cell-crash" else 1)
    if entry == "escrow-transfer":
        return max(depth, params["min_samples"])
    if entry == "drained-cutover":
        return math.ceil(params["background_per_s"] * depth / params["moves_per_s"]) + 2 * params["side_runs"] * depth
    return math.ceil(open_rate(cell) * (params["ramp_s"] + params["window_s"])) if cell["load"] == "open" else None


def open_rate(cell: dict) -> float:
    """The depth of a noisy neighbor is the backlog of one tenant. Its open load comes from the quiet tenants."""
    params = cell["params"]
    return params["quiet_tenants"] * params["quiet_rate_per_s"] if cell["entry"] == "noisy-neighbor" else cell["depth"]


def due_runs(cell: dict) -> float | None:
    """The number of latency samples that an open or parked load must give, from the due times in the window."""
    if cell["load"] == "parked":
        return cell["depth"]
    return open_rate(cell) * cell["params"]["window_s"] if cell["load"] == "open" else None


def delay_errors(row: dict, cell: dict) -> list[str]:
    """A result that is faster than the delays of the workload permit, so a handler did not wait."""
    params, entry = cell["params"], cell["entry"]
    if entry == "noisy-neighbor" and number(row["quiet_p50_ms"]) < params["handler_delay_ms"] - TIMER_TOLERANCE_MS:
        return [f"quiet_p50_ms={row['quiet_p50_ms']}, and one handler takes {params['handler_delay_ms']} ms"]
    if entry == "payload-io-matrix":
        least = 3 * max(0, params["handler_delay_ms"] - TIMER_TOLERANCE_MS)
    elif entry == "agent-stream":
        least = params["chunks"] * params["chunk_delay_ms"] - TIMER_TOLERANCE_MS
    else:
        return []
    # The runs that were in progress when the window began can end in it too.
    limit = cell["depth"] * (1000 / least + 1 / params["window_s"]) if least > 0 else math.inf
    if number(row["runs_per_s"]) > limit:
        return [f"runs_per_s={row['runs_per_s']}, and the delays of {cell['depth']} runs permit {limit:.6g}"]
    return []


def check_row(row: dict, cell: dict, profile: dict, digest: str) -> list[str]:
    """Every rule that one row can break on its own."""
    errors: list[str] = []
    contract, session, params = profile["contract"], profile["session"], cell["params"]
    value = {c: number(row[c]) for c in NUMBER_COLUMNS}
    errors += [f"{c}={row[c]!r} is not a finite number" for c in NUMBER_COLUMNS if row[c] != "" and math.isnan(value[c])]
    if row["profile_sha256"] != digest:
        errors.append("the driver read another profile")
    errors += [f"{c}={row[c]!r}" for c in ("census_verified", "work_verified") if row[c] != "true"]
    if row["engine"] != cell["engine"]:
        errors.append(f"engine={row['engine']!r}, and the matrix says {cell['engine']!r}")
    if row["entry"] != cell["entry"]:
        errors.append(f"entry={row['entry']!r} belongs to another workload")
    if not row["store"].strip() or row["store"].startswith("postgres") != only_postgres(cell):
        errors.append(f"store={row['store']!r}: it starts with postgres if and only if the store is PostgreSQL alone")
    if row["saturated"] not in (("true", "false") if cell["load"] == "open" else ("",)):
        errors.append(f"saturated={row['saturated']!r} in a {cell['load']} cell")
    if cell["load"] in ("parked", "fixed") and row["runs_per_s"]:
        errors.append(f"runs_per_s={row['runs_per_s']!r} must be blank for a {cell['load']} load")
    if cell["load"] == "open" and not value["runs_per_s"] >= 0:
        errors.append(f"runs_per_s={row['runs_per_s']!r} in an open cell")
    if cell["load"] == "closed" and (filled := [c for c in LATENCY if row[c]]):
        errors.append(f"{', '.join(filled)} must be blank for a closed load")
    if cell["load"] != "closed" and (blank := [c for c in LATENCY if c != "p99_ms" and not row[c]]):
        errors.append(f"{', '.join(blank)} must have a value for a {cell['load']} load")
    if stray := [c for c, owners in OWNED_COLUMNS.items() if row[c] and not {cell["entry"], cell["load"]} & set(owners)]:
        errors.append(f"{', '.join(stray)} must be blank for {cell['entry']}")

    metric = value[cell["metric"]]
    if math.isnan(metric) or (cell["role"] == "ranked" and metric <= 0):
        errors.append(f"the metric {cell['metric']} is {row[cell['metric']]!r}")
    floor = params.get("min_window_s", session["min_window_s"])
    if floor > 0 and not value["window_s"] >= floor:
        errors.append(f"window_s={row['window_s']!r} is below {floor}")
    window = cell["depth"] / params["release_per_s"] if cell["load"] == "parked" else params["window_s"] if cell["load"] != "fixed" else None
    if window is not None and not math.isclose(value["window_s"], window, rel_tol=0.001):
        errors.append(f"window_s={row['window_s']!r}, and the profile says {window:g}")
    units = value["units"]
    if not (units >= 1 and units == int(units)):
        return [*errors, f"units={row['units']!r} is not a positive count"]
    started = value["started"]
    if not (started >= 1 and started == int(started)):
        return [*errors, f"started={row['started']!r} is not a positive count"]
    if cell["load"] == "closed" and started < units:
        errors.append(f"started={row['started']} is below units={row['units']}")
    if (planned := planned_runs(cell)) is not None:
        if cell["entry"] == "noisy-neighbor" and started < planned + cell["depth"]:
            errors.append(f"started={row['started']} is below the {planned} quiet runs and the backlog of {cell['depth']}")
        if cell["entry"] != "noisy-neighbor" and started != planned:
            errors.append(f"started={row['started']}, and the profile implies {planned}")
    if cell["load"] != "closed" and value["samples"] != units:
        errors.append(f"samples={row['samples']!r}, and units={row['units']}: each measured run or operation is one sample")
    if cell["entry"] in ("memo-write", "memo-replay", "escrow-transfer") and units != started:
        errors.append(f"units={row['units']}, and started={row['started']}: each run gives one sample")
    if cell["entry"] == "drained-cutover" and units != cell["depth"]:
        errors.append(f"units={row['units']}, and the cell moves {cell['depth']} buckets")
    if "trials" in params and units != params["trials"]:
        errors.append(f"units={row['units']}, and the profile has {params['trials']} trials")
    if cell["load"] == "closed" and not abs(value["runs_per_s"] * value["window_s"] / units - 1) <= 0.01:
        errors.append(f"runs_per_s={row['runs_per_s']} is not units / window_s")
    if cell["load"] == "fixed" and units < params["min_samples"]:
        errors.append(f"units={row['units']} is below min_samples {params['min_samples']}")
    if cell["load"] == "parked" and (units, value["parked_peak"], value["parked_slots"]) != (cell["depth"], cell["depth"], 0):
        errors.append(f"units={row['units']}, parked_peak={row['parked_peak']!r}, parked_slots={row['parked_slots']!r}: all {cell['depth']} runs must park and hold no slot")
    if (due := due_runs(cell)) is not None and not value["samples"] >= due - 1:
        errors.append(f"samples={row['samples']!r}, and {due:g} runs are due: a slow run must not be left out")
    if value["peak_handlers"] > contract["max_executing_handlers"] or (cell["role"] == "ranked" and not value["peak_handlers"] >= 1):
        errors.append(f"peak_handlers={row['peak_handlers']!r}, and the limit is {contract['max_executing_handlers']}")
    measured = [c for c in COSTS if "postgres" in row["store"] or c not in POSTGRES_ONLY]
    if wrong := [f"{c}={row[c]!r}" for c in measured if not value[c] >= 0]:
        errors.append(f"{', '.join(wrong)}: the store {row['store']!r} gives each of these costs")
    if filled := [c for c in COSTS if row[c] and c not in measured]:
        errors.append(f"{', '.join(filled)} must be blank for the store {row['store']!r}")
    # The units of a closed load are its measured runs, and `samples` is blank.
    enough = units >= session["min_p99_samples"]
    if any(row[c] for c in P99_COLUMNS) and not enough:
        errors.append(f"a p99 needs {session['min_p99_samples']} samples, and units={row['units']}")
    if enough and (absent := [c for c in P99_COLUMNS if row[c.replace("p99", "p50")] and not row[c]]):
        errors.append(f"{', '.join(absent)} must have a value for {row['units']} samples")
    if cell["load"] == "parked" and cell["role"] == "ranked" and not row["wake_lag_p50_ms"]:
        errors.append("wake_lag_p50_ms='' in a ranked arm: it proves that no run woke early")
    errors += delay_errors(row, cell)
    if early := [f"{c}={row[c]}" for c in DUE_COLUMNS if value[c] < -MAX_EARLY_MS]:
        errors.append(f"{', '.join(early)}: a run ended or a timer fired before its due time")
    if row["jain"] and not 1 / params.get("quiet_tenants", 1) - 1e-3 <= value["jain"] <= 1 + 1e-3:
        errors.append(f"jain={row['jain']} is outside 1/n to 1")
    for columns in (("p50_ms", "p95_ms", "p99_ms", "max_ms"), ("quiet_p50_ms", "quiet_p95_ms", "quiet_p99_ms")):
        known = [value[c] for c in columns if not math.isnan(value[c])]
        if known != sorted(known):
            errors.append(f"the percentiles {', '.join(columns)} are not in order")
    for column, want in implied_counts(cell, int(started)).items():
        # Only a cell that kills its worker must report the repeated steps.
        optional = cell["entry"] not in KILLED if column == "re_executions" else want == 0
        if value[column] != want and not (optional and row[column] == ""):
            errors.append(f"{column}={row[column]!r}, and the run indexes imply {want}")
    return errors


def floor_errors(profile: dict, cells: list[dict]) -> list[str]:
    """Every value of the profile that is too low for a qualified session."""
    session = profile["session"]
    errors = [f"the profile sets {key} to {session[key]}, and a qualified session needs at least {least}" for key, least in FLOORS.items() if not session[key] >= least]
    for cell in cells:
        entry, params = cell["entry"], cell["params"]
        if entry in SAMPLE_FLOORS:
            key, value, least = "samples", params.get("trials", params.get("min_samples", cell["depth"])), SAMPLE_FLOORS[entry]
        else:
            key, value, least = "min_window_s", params.get("min_window_s", session["min_window_s"]), FLOORS["min_window_s"]
        if not value >= least:
            errors.append(f"the profile sets the {key} of {entry} to {value}, and a qualified session needs at least {least}")
    return list(dict.fromkeys(errors))


def read_rows(path: Path) -> list[dict]:
    with path.open(newline="", encoding="utf-8") as stream:
        reader = csv.DictReader(stream)
        if tuple(reader.fieldnames or ()) != ROW_COLUMNS:
            raise ValueError(f"{path.name}: the header differs from suite_schema.ROW_COLUMNS")
        rows = list(reader)
    if any(None in row or None in row.values() for row in rows):
        raise ValueError(f"{path.name}: a row has the wrong number of fields")
    return rows


def label(cell: dict) -> str:
    return f"{cell['arm']} depth={cell['depth']}" + (f" {cell['variant']}" if cell["variant"] else "")


def check_block(rows: list[dict], cells: list[dict], profile: dict, digest: str) -> None:
    """One driver call must write exactly the cells it got, in that order, and each row must be valid."""
    errors = []
    if [label(r) for r in rows] != [label(c) for c in cells]:
        errors.append(f"expected the rows {[label(c) for c in cells]}, got {[label(r) for r in rows]}")
    known = {label(c): c for c in cells}
    errors += [f"{label(r)}: {e}" for r in rows if label(r) in known for e in check_row(r, known[label(r)], profile, digest)]
    if errors:
        raise ValueError("; ".join(errors))


def check(rows: list[dict], cells: list[dict], profile: dict, digest: str, rounds: int) -> list[str]:
    """Every error of a session: exact cells for each round, valid rows and a verified barrier for each arm."""
    errors: list[str] = []
    known = {key_of(c): c for c in cells}
    seen: set[tuple] = set()
    texts: dict[str, set] = {}
    for row in rows:
        key, run = key_of(row), int(row["run"])
        where = f"{label(row)} r{run}"
        if key not in known or not 1 <= run <= rounds:
            errors.append(f"{where}: unexpected cell")
            continue
        if (key, run) in seen:
            errors.append(f"{where}: duplicate row")
        seen.add((key, run))
        texts.setdefault(row["arm"], set()).add((row["engine"], row["store"]))
        errors += [f"{where}: {e}" for e in check_row(row, known[key], profile, digest)]
        if row["barrier_verified"] != "true":
            errors.append(f"{where}: barrier_verified={row['barrier_verified']!r}")
    errors += [f"{arm}: the engine or store text changes between rows" for arm, found in texts.items() if len(found) > 1]
    return errors + [f"{label(c)} r{run}: missing" for c in cells for run in range(1, rounds + 1) if (key_of(c), run) not in seen]


def has_retry_delay(matrix: dict, driver: str) -> bool:
    """Whether the driver must apply the retry delay. The matrix excludes an engine that cannot from `saga-retry`, with the reason."""
    return not any("excluded" in arms and matrix["drivers"]["defaults"][engine] == driver for engine, arms in matrix["entries"]["saga-retry"]["arms"].items())


def check_effective(effective: dict, profile: dict, retry_delay: bool) -> list[str]:
    """The values that a driver applied must be the values of the profile."""
    contract = profile["contract"]
    errors = [f"the probe does not report the effective {key}" for key in EFFECTIVE if key not in effective]
    for key in contract.keys() & effective.keys():
        want, have = contract[key], effective[key]
        if key == "retry":
            # A probe may leave out fault_every, which is a rule of the workload.
            want = {k: v for k, v in want.items() if k in ("max_attempts", "delay_ms") or k in have}
            if not retry_delay:
                want, have = ({k: v for k, v in values.items() if k != "delay_ms"} for values in (want, have))
        if have != want:
            errors.append(f"the effective {key} is {have!r}, and the profile says {want!r}")
    return errors


def check_verdicts(verdicts: dict, arms: list[str], profile: dict, digest: str, retry_delay: bool) -> list[str]:
    """Problems of one suite-probe result: another profile, other effective values or an arm without its own proof."""
    errors = check_effective(verdicts["effective"], profile, retry_delay)
    if verdicts["profile_sha256"] != digest:
        errors.append("the probe read another profile")
    found = verdicts["arms"]
    if set(found) != set(arms):
        errors.append(f"the probe has verdicts for other arms: {sorted(set(found) ^ set(arms))}")
    for arm in sorted(set(arms) & set(found)):
        if found[arm]["step_barrier_verified"] is not True or not found[arm]["evidence"]:
            errors.append(f"{arm}: the step durability barrier is not proven ({found[arm]['evidence']!r})")
    return errors


def paired(a: dict[int, float], b: dict[int, float], better: str, min_effect: float) -> dict[str, object]:
    """Compare two arms round by round (CONTRACT.md section 9). A ratio above 1 means that `a` is better."""
    if set(a) != set(b):
        raise ValueError("The two arms have different rounds")
    ratios = sorted(a[r] / b[r] if better == "higher" else b[r] / a[r] for r in a)
    n = len(ratios)

    def miss(trim: int) -> float:
        """Probability that the interval without `trim` ratios at each end does not cover the true median."""
        return 2 * sum(math.comb(n, i) for i in range(trim + 1)) / 2**n

    if miss(0) > 1 - COVERAGE:
        return dict(rounds=n, verdict="not enough rounds")
    trim = max(k for k in range((n + 1) // 2) if miss(k) <= 1 - COVERAGE)
    low, middle, high = ratios[trim], statistics.median(ratios), ratios[n - 1 - trim]
    verdict = "no difference shown"
    if low > 1 and middle >= 1 + min_effect:
        verdict = "better"
    elif high < 1 and 1 / middle >= 1 + min_effect:
        verdict = "worse"
    return dict(rounds=n, ratio=middle, low=low, high=high, coverage=1 - miss(trim), verdict=verdict)


def block_name(cell: dict) -> str:
    """One driver call: one workload, one engine and one driver."""
    return f"{cell['entry']}.{cell['engine']}.{cell['driver']}"


def session_rows(session: Path, cells: list[dict], preflight: dict) -> list[dict]:
    """The raw rows of all rounds, with the probe verdict of exactly the row's arm."""
    rows = []
    arms = preflight.get("arms", {})
    files = {p for block in {block_name(c) for c in cells} for p in (session / "suites").glob(f"{block}.r*.csv")}
    for path in files:
        for row in read_rows(path):
            verified = arms.get(row["arm"], {}).get("step_barrier_verified") is True
            rows.append({"run": path.name.rsplit(".r", 1)[1].removesuffix(".csv"), **row, "barrier_verified": str(verified).lower()})
    return sorted(rows, key=lambda r: (r["entry"], key_of(r), int(r["run"])))


def write_csv(path: Path, columns: tuple[str, ...], rows: list[dict]) -> None:
    with path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=columns, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def _text(value: float) -> str:
    return "" if math.isnan(value) else f"{value:.6g}"


def _median(values: list[float]) -> float:
    clean = [v for v in values if not math.isnan(v)]
    return statistics.median(clean) if clean else math.nan


def comparisons(rows: list[dict], cells: list[dict], profile: dict) -> list[dict]:
    """The verdict of each ranked arm. Bifrost is `arm` and the other engine is `against`, inside one topology bucket."""
    values: dict[tuple, dict[int, float]] = {}
    metrics = {key_of(c): c["metric"] for c in cells}
    saturated = {key_of(row) for row in rows if row["saturated"] == "true"}
    for row in rows:
        values.setdefault(key_of(row), {})[int(row["run"])] = number(row[metrics[key_of(row)]])
    groups: dict[tuple, list[dict]] = {}
    for cell in cells:
        if cell["role"] == "ranked":
            groups.setdefault((cell["entry"], cell["bucket"], cell["depth"], cell["variant"]), []).append(cell)
    result = []
    for (entry, bucket, depth, variant), group in groups.items():
        base = dict(suite=group[0]["suite"], code=group[0]["code"], entry=entry, topology_bucket=bucket, depth=depth, variant=variant,
                    metric=group[0]["metric"], better=group[0]["better"])
        ours = [c for c in group if c["engine"].startswith("bifrost")]
        others = [c for c in group if c not in ours]
        if not ours or not others:
            result += [dict(base, arm=c["arm"], against="", verdict=f"no ratio: {c['arm']} did not sustain the load" if key_of(c) in saturated
                            else "no comparison in this bucket") for c in group]
        for left in ours:
            for right in others:
                a, b = (values.get(key_of(c), {}) for c in (left, right))
                common = a.keys() & b.keys()
                if late := [c["arm"] for c in (left, right) if key_of(c) in saturated]:
                    result.append(dict(base, arm=left["arm"], against=right["arm"], rounds=len(common), verdict=f"no ratio: {' and '.join(late)} did not sustain the load"))
                    continue
                outcome = paired({r: a[r] for r in common}, {r: b[r] for r in common}, base["better"], profile["session"]["min_effect"])
                for other in cells:
                    tuned = values.get(key_of(other), {})
                    if (other["role"] != "diagnostic" or not other["arm"].startswith(f"{right['arm']}{TUNED_STORE}") or key_of(other) in saturated
                            or (other["entry"], other["bucket"], other["depth"], other["variant"]) != (entry, bucket, depth, variant) or not common <= tuned.keys()):
                        continue
                    if paired({r: a[r] for r in common}, {r: tuned[r] for r in common}, base["better"], profile["session"]["min_effect"])["verdict"] != outcome["verdict"]:
                        outcome["verdict"] = f"{WITHHELD}: {other['arm']} gives a different one"
                shown = {k: _text(outcome[k]) for k in ("ratio", "low", "high", "coverage") if k in outcome}
                result.append(dict(base, arm=left["arm"], against=right["arm"], rounds=outcome["rounds"], verdict=outcome["verdict"], **shown))
    return result


def count_verdicts(compared: list[dict]) -> dict[str, object]:
    """The verdicts of a session, and how many would be wrong by chance if no real difference existed."""
    count = sum(bool(row.get("ratio")) and not row["verdict"].startswith(WITHHELD) for row in compared)
    return dict(verdicts=count, coverage=COVERAGE, wrong_by_chance=_text(count * (1 - COVERAGE)))


def write_reports(out: Path, rows: list[dict], cells: list[dict], exclusions: list[dict], profile: dict, pg_major: str) -> str:
    """The files in REPORTS. They depend only on the raw rows, so qualify.py can rebuild them. Returns the note on the verdicts."""
    write_csv(out / "suite-cells.csv", CELL_COLUMNS, rows)
    grouped: dict[tuple, list[dict]] = {}
    for row in rows:
        grouped.setdefault(key_of(row), []).append(row)
    summary = []
    for cell in cells:
        if not (group := grouped.get(key_of(cell))):
            continue
        metric = [number(r[cell["metric"]]) for r in group]
        summary.append(dict(
            suite=cell["suite"], code=cell["code"], entry=cell["entry"], topology_bucket=cell["bucket"], arm=cell["arm"],
            engine=group[0]["engine"], role=cell["role"], pg_major=pg_major if "postgres" in group[0]["store"] else "",
            depth=cell["depth"], variant=cell["variant"], runs=len(group), metric=cell["metric"], better=cell["better"],
            metric_median=_text(_median(metric)), metric_min=_text(min(metric)), metric_max=_text(max(metric)),
            saturated_runs=sum(r["saturated"] == "true" for r in group),
            **{c: _text(_median([number(r[c]) for r in group])) for c in MEDIANS},
            **{c: str(all(r[c] == "true" for r in group)).lower() for c in ("barrier_verified", "census_verified", "work_verified")},
        ))
    write_csv(out / "suite-summary.csv", SUMMARY_COLUMNS, summary)
    compared = comparisons(rows, cells, profile)
    verdicts = count_verdicts(compared)
    write_csv(out / "suite-comparisons.csv", COMPARISON_COLUMNS, compared)
    write_csv(out / "suite-verdicts.csv", VERDICT_COLUMNS, [verdicts])
    write_csv(out / "suite-exclusions.csv", EXCLUSION_COLUMNS, exclusions)
    return (f"{verdicts['verdicts']} verdicts. Each one stands alone at {COVERAGE:.2%} coverage, "
            f"so about {verdicts['wrong_by_chance']} of them would be wrong by chance if no real difference existed.")
