#!/usr/bin/env python3
"""A stand-in for dotnet, go, node and npm that speaks the suite commands of CONTRACT.md. It holds no tests.

test_suites.py puts it on PATH. STUB_FAULTS maps an arm to a fault, or to `fault@round`. It measures nothing: the
numbers follow from the arm name.
"""
import csv
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time


def row(cell, profile, digest):
    """A row that breaks no rule."""
    import suite_schema

    engine = next(engine for spec in json.loads(suite_schema.MATRIX.read_bytes())["entries"].values() for engine, arms in spec["arms"].items() if cell["arm"] in arms)
    cell = dict(cell, engine=engine, bucket=suite_schema.topology_bucket_for(cell["arm"]))
    entry, params, load, depth = cell["entry"], cell["params"], cell["load"], cell["depth"]
    speed = 1 + int(hashlib.sha256(cell["arm"].encode()).hexdigest()[:2], 16) / 64
    window = depth / params["release_per_s"] if load == "parked" else params.get("window_s", 12)
    planned = suite_schema.planned_runs(cell)
    units = {"closed": lambda: 1000, "parked": lambda: depth, "open": lambda: math.ceil(suite_schema.due_runs(cell)),
             "fixed": lambda: params["trials"] if "trials" in params else depth if entry == "drained-cutover" else planned or max(depth, params["min_samples"])}[load]()
    runs = (planned or units) + (depth if entry == "noisy-neighbor" else 0)
    store = "postgres-16" if suite_schema.only_postgres(cell) else {"restate": "restate", "inngest": "redis+postgres"}.get(engine, "rabbitmq+postgres")
    values = dict.fromkeys(suite_schema.ROW_COLUMNS, "")
    values.update(
        arm=cell["arm"], entry=entry, engine=engine, store=store, depth=depth, variant=cell["variant"], units=units, started=runs, window_s=window,
        profile_sha256=digest, work_verified="true", census_verified="true", peak_handlers=8, **suite_schema.implied_counts(cell, runs),
        **{c: 3 for c in suite_schema.COSTS if "postgres" in store or c not in suite_schema.POSTGRES_ONLY},
        **{c: speed for c, owners in suite_schema.OWNED_COLUMNS.items() if {entry, load} & set(owners)})
    if load in ("closed", "open"):
        values["runs_per_s"] = round(units / window, 3)
    if load == "open":
        values["saturated"] = "false"
    if load != "closed":
        values.update(p50_ms=speed, p95_ms=2 * speed, p99_ms=3 * speed, max_ms=4 * speed, samples=units)
    if load == "parked":
        values.update(parked_peak=depth, parked_slots=0)
    least = {"payload-io-matrix": lambda: 3 * params["handler_delay_ms"], "agent-stream": lambda: params["chunks"] * params["chunk_delay_ms"]}.get(entry, int)()
    if least:
        units = values["units"] = values["started"] = min(units, int(depth * window * 1000 / least))
        values["runs_per_s"] = round(units / window, 3)
    if entry == "noisy-neighbor":
        values.update(jain=1, **{f"quiet_{q}_ms": params["handler_delay_ms"] + n * speed for n, q in enumerate(("p50", "p95", "p99"), 1)})
    if load != "closed" and units < profile["session"]["min_p99_samples"]:
        values.update(dict.fromkeys(suite_schema.P99_COLUMNS, ""))
    return values


def leave_leftovers(store):
    """A server in its own session and on another CPU, as the server driver starts one, a labelled container and a store directory."""
    child = subprocess.Popen(["setsid", "taskset", "-c", os.environ["STUB_SERVER_CPU"], "sleep", "300"])
    Path(os.environ["STUB_STATE"], "grandchild").write_text(str(child.pid))
    # The real image keeps the container alive when this runs against a real container engine.
    subprocess.run([store["container_engine"], "run", "-d", "--label", f"bifrost-bench={store['session']}", os.environ.get("STUB_IMAGE", "stub"), "sleep", "300"],
                   check=True, stdout=subprocess.DEVNULL)
    (Path(store["data_dir"]) / "restate").mkdir()


def suite(action, store, cells, out):
    if reached := set(os.environ.get("STUB_FORBIDDEN", "").split(",")) & set(os.environ):
        sys.exit(f"variables of the caller reached the driver: {reached}")
    raw = Path(os.environ["BENCH_PROFILE"]).read_bytes()
    profile, digest = json.loads(raw), hashlib.sha256(raw).hexdigest()
    faults = {arm: fault.partition("@") for arm, fault in json.loads(os.environ.get("STUB_FAULTS", "{}")).items()}
    fault = next((name for arm, (name, _, only) in faults.items() if arm in {c["arm"] for c in cells} and only in ("", os.environ.get("BENCH_ROUND"))), "")
    contract = profile["contract"]
    if action == "suite-probe":
        result = dict(profile_sha256=digest, effective={k: contract[k] for k in ("producers", "max_executing_handlers", "client_poll_ms", "retry")},
                      arms={c["arm"]: dict(step_barrier_verified=True, evidence=f"stub {c['arm']}") for c in cells})
        if fault == "probe-crash":
            sys.exit(5)
        if fault == "probe-barrier":
            result["arms"][cells[0]["arm"]]["step_barrier_verified"] = False
        if fault == "probe-missing":
            del result["arms"][cells[0]["arm"]]
        if fault == "probe-effective":
            result["effective"]["producers"] = 16
        if fault == "probe-hash":
            result["profile_sha256"] = "0"
        Path(out).write_text(json.dumps(result))
        return
    if fault.startswith("probe"):
        fault = ""
    if fault == "crash":
        sys.exit(7)
    if fault == "hang":
        leave_leftovers(store)
        time.sleep(300)
    if fault == "leak":
        leave_leftovers(store)
    rows = [row(c, profile, digest) for c in cells]
    if fault == "extra":
        rows.append(dict(rows[0], depth=999))
    if fault == "missing":
        rows.pop()
    if fault == "hash":
        rows[0]["profile_sha256"] = "0" * 64
    if fault == "census":
        rows[0]["census_verified"] = ""
    with open(out, "w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(row(cells[0], profile, digest)))
        writer.writeheader()
        writer.writerows(rows)


def call(args):
    """Run the suite command in ARGS and return whether there was one."""
    action = next((a for a in args if a in ("suite-probe", "suite-run")), None)
    if action:
        options = dict(zip(args[args.index(action) + 1::2], args[args.index(action) + 2::2]))
        store, cells = (json.loads(Path(options[name]).read_text()) for name in ("--store", "--cells"))
        suite(action, store, cells, options["--out"])
    return action is not None


def main():
    tool, args = Path(sys.argv[0]).name, sys.argv[1:]
    if call(args):
        return
    if tool == "go" and args[0] == "build":
        if os.environ.get("GOENV") != "off":
            sys.exit("the Go settings of the user can change this build")
        shutil.copy(__file__, args[args.index("-o") + 1])
    elif tool == "go" and args[0] == "version":
        print(args[2] + ": go1.26.0\n\tpath\tstub\n\tbuild\t-buildmode=exe\n\tbuild\t-compiler=gc\n\tbuild\t-trimpath=true\n\tbuild\tCGO_ENABLED=1\n"
              "\tbuild\tGOARCH=amd64\n\tbuild\tGOOS=linux\n\tbuild\tGOAMD64=v1\n\tbuild\tvcs.modified=false")
    elif args[0] == "--list-runtimes":
        print(os.environ.get("STUB_RUNTIMES", "Microsoft.NETCore.App 10.0.1 [/usr/lib/dotnet]"))
    elif args[0] in ("--version", "env"):
        print("v22.0.0")


if __name__ == "__main__":
    sys.path.insert(0, os.environ["STUB_HARNESS"])
    main()
