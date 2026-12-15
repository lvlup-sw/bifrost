#!/usr/bin/env python3
"""Sample an isolated PostgreSQL container during a Bifrost paced or sustained diagnostic."""
import argparse
import csv
from itertools import chain, groupby
import json
import os
from pathlib import Path
import subprocess
import time

import compare

SAMPLE = """
SELECT extract(epoch FROM clock_timestamp()), pg_current_wal_insert_lsn(),
       pg_walfile_name(pg_current_wal_insert_lsn()), wal_bytes, wal_fpi, wal_write, wal_sync,
       wal_write_time, wal_sync_time, checkpoints_timed, checkpoints_req,
       checkpoint_write_time, checkpoint_sync_time, segments, first_file, last_file
FROM pg_stat_wal CROSS JOIN pg_stat_bgwriter CROSS JOIN LATERAL
  (SELECT count(*) AS segments, min(name) AS first_file, max(name) AS last_file
   FROM pg_ls_waldir() WHERE name ~ '^[0-9A-F]{24}$') AS files
"""


def intervals(path: Path, rate: int, seconds: int = 60) -> None:
    """Process bounded chunks so a 90-minute run never needs 21.6 million Python objects."""
    start = int(Path(str(path) + ".start-ns").read_text())
    with path.open() as source, Path(str(path) + ".intervals").open("w") as target:
        out = csv.writer(target)
        fields = ("handler_ms", "complete_ms")
        out.writerow(["unix_ns", "jobs", "missing", *[f"{f}_{q}" for f in fields for q in ("p50", "p90", "p99", "p999", "max")]])
        reader = csv.DictReader(source)
        first = next(reader)
        offset = int(first["job"])
        for _, batch in groupby(chain([first], reader), key=lambda r: (int(r["job"]) - offset) // (rate * seconds)):
            rows = list(batch)
            measured = [sorted(float(row[f]) for row in rows if row[f]) for f in fields]
            due = start + int(rows[0]["job"]) * 1_000_000_000 // rate
            out.writerow([due, len(rows), len(rows) - len(measured[1]),
                          *[compare.percentile(values, q) for values in measured for q in (.5, .9, .99, .999, 1)]])


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("--dotnet", required=True)
    parser.add_argument("--dll", required=True)
    parser.add_argument("--rates", default="4000")
    parser.add_argument("--seconds", type=int, default=20)
    parser.add_argument("--burst", action="store_true")
    parser.add_argument("--segments", type=int, default=0)
    parser.add_argument("--min-mb", type=int, default=512)
    parser.add_argument("--segment-mb", choices=[16, 256], type=int, default=16)
    parser.add_argument("--mode", default="hosted")
    parser.add_argument("--store-cpus", default="0,2")
    parser.add_argument("--worker-cpus", default="4,6")
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=False)
    compare.POSTGRES_SETTINGS.update({"track_wal_io_timing": "on", "log_checkpoints": "on"})
    env = dict(DOTNET_PROCESSOR_COUNT=str(len(compare.parse_cpuset(args.worker_cpus))),
               BENCH_LATENCY_RATES=args.rates, BENCH_LATENCY_SECONDS=str(args.seconds),
               BENCH_LATENCY_DIR=str(out / "latency"), BENCH_HOSTED_MODES=args.mode,
               BIFROST_BENCH_SUSTAIN="1" if args.burst else "0")
    (out / "config.json").write_text(json.dumps(dict(args=vars(args), env=env), default=str, indent=2))
    pg = compare.Postgres("docker", args.store_cpus, out, args.segment_mb, args.segments > 0, args.segments, args.min_mb)
    monitors = []
    try:
        delay = 1 if args.seconds > 120 else 0.1
        cmd = pg.exec_psql()
        cmd.insert(2, "-i")
        with (out / "timeline.txt").open("w") as timeline, (out / "segments.txt").open("w") as segments:
            sql = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=timeline, stderr=subprocess.STDOUT, text=True)
            monitors.append(sql)
            sql.stdin.write(SAMPLE + "\\watch " + str(delay) + "\n")
            sql.stdin.close()
            if args.seconds > 120:
                monitor = "while true; do date +%s.%N; stat -c '%i %n' /var/lib/postgresql/data/pg_wal/0*; sleep 15; done"
                monitors.append(subprocess.Popen(["docker", "exec", pg.cid, "sh", "-c", monitor], stdout=segments))
            time.sleep(0.5)
            if sql.poll() is not None:
                raise RuntimeError("WAL sampler failed, see timeline.txt")
            with (out / "run.log").open("w") as log:
                result = subprocess.run(["taskset", "-c", args.worker_cpus, args.dotnet, args.dll, pg.conn,
                                         "latency", "Relaxed", "64", str(out / "raw.csv"), "1"],
                                        env={**os.environ, **env}, stdout=log, stderr=subprocess.STDOUT,
                                        timeout=args.seconds * len(args.rates.split(",")) + 1800)
            if result.returncode:
                raise RuntimeError(f"Paced workload exited {result.returncode}, see run.log")
    finally:
        with (out / "postgres.log").open("w") as log:
            subprocess.run(["docker", "logs", pg.cid], stdout=log, stderr=subprocess.STDOUT)
        pg.close()
        for monitor in monitors:
            monitor.wait(timeout=20)
    for path in (out / "latency").glob("*.csv"):
        rate = int(path.stem.split("__")[2])
        intervals(path, rate)
        if args.burst:
            intervals(Path(str(path) + ".burst"), rate * 2, seconds=1)
    if args.seconds <= 120:
        compare.write_latency_csv(out)


if __name__ == "__main__":
    main()
