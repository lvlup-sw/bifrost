"""Reduce the Linux drain probes to process-level medians and trace censuses."""
import csv
import math
import sys
from collections import Counter, defaultdict
from pathlib import Path
from statistics import mean, median

root = Path(sys.argv[1])
scored = 5
count = 65_536


def read(name):
    with (root / name).open() as data:
        yield from csv.DictReader(data)


def write(name, fields, rows):
    with (root / name).open("w") as handle:
        output = csv.writer(handle, lineterminator="\n")
        output.writerow(fields)
        output.writerows(rows)


def trial(row):
    return row["round"], row["token"], row["watch"]


def percentile(values, p):
    return sorted(values)[math.ceil(p * len(values)) - 1]


processes = []
lifetimes = []
phases = []
for mode, blocks in [("clean", range(1, 6)), ("workers", range(1, 6)),
                     ("nogc-clean", range(1, 6)), ("stages", range(1, 4)),
                     ("control", range(1, 6)), ("quiet", range(1, 6))]:
    for block in blocks:
        worker_windows = defaultdict(list)
        if mode in ("workers", "stages"):
            for row in read(f"windows-{mode}-{block}.csv"):
                worker_windows[trial(row)].append(row)
        measurements = defaultdict(list)
        for row in read(f"{mode}-{block}.csv"):
            if int(row["round"]) < 2:
                continue
            round_id, token, watch = trial(row)
            release, receipt, idle = (int(row[k]) for k in ("release", "receipt", "idle"))
            metrics = {
                "idle_ms": (idle - release) / 1e6,
                "gc_pause_ms": float(row["gc_pause_ms"]),
                "bytes_per_job": int(row["allocated_bytes"]) / count,
            }
            if receipt:
                metrics["receipt_ms"] = (receipt - release) / 1e6
                metrics["receipt_minus_idle_ms"] = (receipt - idle) / 1e6
            windows = worker_windows[trial(row)]
            if windows:
                assert len(windows) == 16 and int(row["nworkers"]) == 16
                horizon = max(idle, receipt, *(int(w["end"]) for w in windows))
                capacity = 16 * (horizon - release) / 1e6
                elapsed = sum(int(w["end"]) - int(w["start"]) for w in windows) / 1e6
                cpu = sum(int(w["cpu_ns"]) for w in windows) / 1e6
                ready = sum(int(w["ready_ns"]) for w in windows) / 1e6
                residual = elapsed - cpu - ready
                unused = capacity - elapsed
                metrics.update(worker_cpu_pct=100 * cpu / elapsed, worker_ready_pct=100 * ready / elapsed,
                               worker_other_off_cpu_pct=100 * residual / elapsed)
                if mode == "stages":
                    metrics["gate_acquires"] = sum(int(w["gate_count"]) for w in windows)
                    metrics["gate_acquire_worker_ms"] = sum(int(w["gate_ns"]) for w in windows) / 1e6
                if mode == "workers" and token == "shared" and watch == "all":
                    lifetimes.append((block, round_id, metrics["receipt_ms"], metrics["gc_pause_ms"],
                                      (horizon - release) / 1e6, cpu, ready, residual, unused))
                assert residual >= 0 and unused >= 0
            if mode == "nogc-clean":
                assert metrics["gc_pause_ms"] == 0 and all(int(row[g]) == 0 for g in ("gen0", "gen1", "gen2"))
            for metric, value in metrics.items():
                measurements[token, watch, metric].append(value)
        for key, vals in sorted(measurements.items()):
            assert len(vals) == scored
            processes.append((mode, block, *key, round(median(vals), 6)))
        if mode == "stages":
            samples = defaultdict(list)
            for row in read(f"phases-{mode}-{block}.csv"):
                if int(row["round"]) < 2:
                    continue
                for phase in ("unregister", "link", "dispose", "publish", "execute", "context", "relay_release", "clock_floor"):
                    samples[row["token"], row["watch"], phase].append(int(row[phase]))
            for key, vals in sorted(samples.items()):
                assert len(vals) == count // 64 * scored
                phases.append((block, *key, len(vals), median(vals), percentile(vals, .95)))
write("profile-processes.csv", ["build", "block", "token", "observer", "metric", "median"], processes)
write("profile-worker-time.csv", ["block", "round", "receipt_ms", "gc_pause_ms", "horizon_ms",
      "cpu_worker_ms", "ready_worker_ms", "other_off_cpu_worker_ms", "unoccupied_worker_ms"], lifetimes)
write("profile-phases.csv", ["block", "token", "observer", "phase", "samples", "median_ns", "p95_ns"], phases)

phase_bytes = []
for block in range(1, 4):
    sampled_bytes = defaultdict(list)
    for row in read(f"phases-allocs-{block}.csv"):
        if int(row["round"]) < 2:
            continue
        for phase in ("unregister", "link", "dispose", "publish", "execute", "context", "relay_release",
                      "clock_floor", "start_instruments", "finish_instruments"):
            sampled_bytes[row["token"], row["watch"], phase].append(int(row[phase]))
    for key, vals in sorted(sampled_bytes.items()):
        assert len(vals) == count // 64 * scored
        phase_bytes.append((block, *key, len(vals), median(vals), round(mean(vals), 6)))
write("profile-phase-allocation.csv", ["block", "token", "observer", "phase", "samples", "median_bytes", "mean_bytes"], phase_bytes)

census = defaultdict(Counter)
for row in read("stack-17.csv"):
    if int(row["round"]) < 2:
        continue
    stack = row["stack"]
    key = trial(row)
    census[key]["all"] += 1
    # These categories may overlap if one method calls another.
    if "CancellationTokenSource+Registrations" in stack and "<EnterLock>g__Contention" in stack:
        census[key]["cancel_registration_contention"] += 1
    if "Monitor.Enter_Slowpath" in stack and "TryRemoveInternal" in stack:
        census[key]["live_dictionary_monitor"] += 1
    if "PollGCWorker" in stack:
        census[key]["gc_poll"] += 1
    if "Task.RunContinuations" in stack:
        census[key]["task_run_continuations"] += 1
    if "WhenAllPromise" in stack:
        census[key]["when_all"] += 1
    if "ThreadPoolWorkQueue.Enqueue" in stack:
        census[key]["thread_pool_enqueue"] += 1
    if "TryDequeue" in stack and "Bifrost.Concurrency" in stack:
        census[key]["cpq_pop"] += 1
    if "TryEnterSlow" in stack and ("EnterPool" in stack or "RevalidateWorkerSlot" in stack):
        census[key]["pool_gate_slow"] += 1
trace_fields = ["all", "cancel_registration_contention", "live_dictionary_monitor", "when_all",
                "thread_pool_enqueue", "cpq_pop", "pool_gate_slow", "gc_poll", "task_run_continuations"]
write("profile-stack-census.csv", ["round", "token", "observer", *trace_fields],
      [(*key, *(totals[name] for name in trace_fields)) for key, totals in sorted(census.items())])

allocations = defaultdict(Counter)
for row in read("alloc-trace/allocations-17.csv"):
    if int(row["round"]) < 2:
        continue
    allocations[row["token"], row["watch"]][row["type"]] += int(row["bytes"])
write("profile-allocation-census.csv", ["token", "observer", "type", "sampled_bytes", "all_sampled_bytes"],
      [(*key, name, weight, total.total()) for key, total in sorted(allocations.items())
       for name, weight in total.most_common()])
