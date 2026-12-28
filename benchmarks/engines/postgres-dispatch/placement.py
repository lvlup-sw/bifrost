#!/usr/bin/env python3
"""Local placement screen. Preserve raw observations. This cannot qualify a provider."""
import argparse
import csv
import json
import math
import os
from pathlib import Path
import signal
import statistics
import subprocess
import time

import compare
from placement_report import check_census

ARMS = ("localjobs", "portable", "tsworker", "signednode", "fetchworker")


def read_census(pg, target, runs):
    # Failure can also target End. Check every saved step after the window, in the same
    # way for untouched external controls and local binaries. Exclude the warmup scopes.
    database = f"bsrv_{target}_{runs}_1"
    sql = """
        WITH completed AS MATERIALIZED (
            SELECT run_id, revision, status, scope, started_at, updated_at
            FROM bifrost_server.workflow_run WHERE scope LIKE 'run-%'
        )
        SELECT json_build_object(
            'durations', json_agg(1000 * extract(epoch FROM updated_at - started_at) ORDER BY scope),
            'confirmed', count(DISTINCT scope) FILTER (WHERE status='Succeeded' AND revision=4),
            'checkpoints', (SELECT count(*) FROM completed r JOIN bifrost_server.workflow_checkpoint c USING(run_id)
                WHERE c.revision BETWEEN 1 AND 4 AND c.state_envelope->'payload'
                    = jsonb_build_object('count', c.revision - 1, 'tags', '[]'::jsonb)),
            'retries', (SELECT count(*) FROM bifrost_server.workflow_attempt_event JOIN completed USING (run_id)),
            'decisionFailures', (SELECT count(*) FROM bifrost_server.workflow_decision_failure JOIN completed USING (run_id)),
            'queued', (SELECT count(*) FROM bifrost_server.workflow_queue),
            'slots', (SELECT count(*) FROM bifrost_server.workflow_slot))
        FROM completed"""
    result = subprocess.run([*pg.exec_psql(), "-d", database, "-c", sql], capture_output=True, text=True)
    if result.returncode:
        raise RuntimeError("Cannot read the completed workflows from the disposable benchmark cell")
    census = json.loads(result.stdout)
    check_census(census, runs)
    return census


def pin_store(pg, store, use_processes):
    """Rootless Docker can accept --cpuset-cpus without honoring it. Check an actual backend."""
    if use_processes:
        # Limit this to the isolated, disposable PostgreSQL namespace created by compare.Postgres.
        pin = """set -eu
        test "$(cat /proc/1/comm)" = postgres
        test "$(getconf CLK_TCK)" = 100
        for f in /proc/[0-9]*/comm; do
            if test "$(cat "$f")" = postgres; then
                dir=${f%/comm}
                taskset -pc "$1" "${dir##*/}" >/dev/null
            fi
        done"""
        subprocess.run([pg.engine, "exec", "--user", "postgres", pg.cid, "sh", "-c", pin, "sh", store], check=True)
    else:
        driver = subprocess.check_output([pg.engine, "info", "--format", "{{.CgroupDriver}}"], text=True).strip()
        if driver in ("none", ""):
            raise RuntimeError("Shared CPU accounting. Use --store-processes and rebuild the control with placement-control.targets.")
    allowed = pg.psql("SELECT substring(pg_read_file('/proc/self/status') from 'Cpus_allowed_list:[[:space:]]*([0-9,-]+)')")
    if compare.parse_cpuset(allowed) != compare.parse_cpuset(store):
        raise RuntimeError("Cannot confirm PostgreSQL CPU affinity")


def cell(pg, dll, out, arm, runs, cpus, timeout, use_processes):
    # This harness only creates disposable, loopback PostgreSQL. Never print argv.
    target = {"sharded": "fetchworker", "stock": "portable", "resident": "portable", "on-demand": "portable"}.get(arm, arm)
    command = ["taskset", "-c", cpus, "dotnet", str(dll), pg.conn, target, str(runs), str(out)]
    start = time.monotonic()
    process = subprocess.Popen(
        command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        start_new_session=True, env={**os.environ, "BIFROST_BENCH_PLACEMENT": "1", "BIFROST_BENCH_WARM_MODE": arm,
             "BIFROST_BENCH_PG_PROCESSES": "1" if use_processes else "0",
             "BIFROST_BENCH_KEEP_DB": "1",
             "BIFROST_BENCH_REPLAY": "16" if arm == "sharded" else "1"},
    )
    try:
        log, _ = process.communicate(timeout=timeout)
    except BaseException as exc:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
        log, _ = process.communicate()
        if isinstance(exc, subprocess.TimeoutExpired):
            raise RuntimeError(f"{arm} exceeded {timeout}s\n" + log[-2000:].replace(pg.password, "<redacted>")) from None
        raise
    if process.returncode:
        raise RuntimeError(f"{arm} failed\n" + log[:3000].replace(pg.password, "<redacted>"))
    if arm == "stock":
        metrics = {"childCpuMs": 0}
    else:
        [metrics] = [json.loads(x.removeprefix("PLACEMENT ")) for x in log.splitlines() if x.startswith("PLACEMENT ")]
    metrics.update(read_census(pg, target, runs))
    if use_processes:
        readings = [int(x.split()[1]) for x in log.splitlines() if x.startswith("PLACEMENT_STORE_TICKS ")]
        if len(readings) != 2 or readings[1] <= readings[0]:
            raise RuntimeError("Missing store CPU. Rebuild the external control with placement-control.targets.")
        metrics["storeTicks"] = readings
    with out.open() as source:
        [row] = list(csv.DictReader(source))
    samples = sorted(metrics["durations"])
    if int(row["completed_workflows"]) != runs or len(samples) != runs or samples[0] < 0:
        raise RuntimeError(f"{arm} returned an incomplete or invalid observation")
    return dict(
        arm=arm, elapsed=time.monotonic() - start, runs=runs,
        throughput=runs / float(row["drain_s"]), p50=statistics.median(samples),
        walB=float(row["wal_b_per_job"]), statements=float(row["stmts_per_job"]),
        p99=samples[math.ceil(runs * 0.99) - 1],
        clientMs=float(row["worker_cpu_ms_per_job"]) + metrics["childCpuMs"] / runs,
        storeMs=float(row["store_cpu_ms_per_job"]) if row["store_cpu_ms_per_job"] else None,
        **metrics,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--dll", type=Path, default=compare.HERE / "BifrostServerBench/bin/Release/net10.0/BifrostServerBench.dll")
    parser.add_argument("--arms", nargs="+", choices=(*ARMS, "sharded", "stock", "resident", "on-demand"), default=ARMS)
    parser.add_argument("--baseline-dll", type=Path, help="Unmodified BifrostServerBench at 4bf4da5e for the stock arm")
    parser.add_argument("--runs", type=int, default=128)
    parser.add_argument("--blocks", type=int, default=2)
    parser.add_argument("--smoke", action="store_true", help="one pass, no mirrored repeats")
    parser.add_argument("--pg-image", default="docker.io/library/postgres:16-alpine")
    parser.add_argument("--engine", default="docker")
    parser.add_argument("--store", default="0")
    parser.add_argument("--store-processes", action="store_true",
                        help="Use Linux PostgreSQL process ticks on a shared cgroup (Debian image with taskset)")
    parser.add_argument("--workers", default="1-3")
    parser.add_argument("--timeout", type=int, default=180)
    args = parser.parse_args()
    if args.blocks < 1 or args.runs < 1 or not args.dll.is_file():
        parser.error("Require a built bench and positive block and run counts")
    if "stock" in args.arms and (not args.baseline_dll or not args.baseline_dll.is_file()
                                or args.baseline_dll.samefile(args.dll)):
        parser.error("stock requires a separate compiled --baseline-dll")
    if compare.parse_cpuset(args.workers) & compare.parse_cpuset(args.store):
        parser.error("Separate worker CPUs from the store")
    args.output.mkdir(parents=True, exist_ok=False)
    compare.POSTGRES_IMAGE = args.pg_image
    data = {"screen": True, "settings": vars(args), "cells": []}
    pg = compare.Postgres(args.engine, args.store, args.output)
    try:
        pin_store(pg, args.store, args.store_processes)
        data["storeCpu"] = "linux-processes-100hz" if args.store_processes else "isolated-cgroup"
        data["verifiedStoreCpus"] = sorted(compare.parse_cpuset(args.store))
        for block in range(1 if args.smoke else args.blocks):
            offset = block % len(args.arms)
            order = list(args.arms[offset:]) + list(args.arms[:offset])
            for arm in order if args.smoke else order + order[::-1]:
                name = f"{len(data['cells']):03}-{arm}"
                print(name, flush=True)
                metrics = cell(pg, args.baseline_dll if arm == "stock" else args.dll, args.output / (name + ".csv"), arm, args.runs, args.workers, args.timeout, args.store_processes)
                data["cells"].append(dict(block=block, **metrics))
                (args.output / "progress.json").write_text(json.dumps(data, default=str, indent=2) + "\n")
    finally:
        pg.close()


if __name__ == "__main__":
    main()
