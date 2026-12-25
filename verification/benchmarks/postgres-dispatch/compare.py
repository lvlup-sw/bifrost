#!/usr/bin/env python3
"""Run matched durable dispatch benchmarks across Bifrost, Warp, TickerQ, Hangfire, Restate, DBOS, and optionally Inngest.

Every engine runs the same number of interleaved rounds in one session. Each round shuffles the engine order,
gives every PostgreSQL engine a fresh PostgreSQL container, and pins the store (PostgreSQL or Restate) and the
worker processes to disjoint CPU sets. summary.csv reports the median of each cell with its range.
"""
import argparse
import contextlib
import csv
import datetime
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import random
import secrets
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import time
import tomllib
import urllib.request

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))
import suite_schema  # noqa: E402

WARP_COMMIT = "128ac1bbc9cf67f121446175766ab0557001d1e7"
RESTATE_IMAGE = "docker.io/restatedev/restate:1.8.1"
POSTGRES_IMAGE = "docker.io/library/postgres:16"
STORE_DATA_DIR: Path | None = None
ROOT = HERE.parents[2]
BIFROST_PROJ = HERE / "BifrostBench/BifrostBench.csproj"
EXTERNAL_PROJ = HERE / "ExternalSchedulersBench/ExternalSchedulersBench.csproj"
BIFROST_WORKFLOW_PROJ = HERE / "BifrostWorkflowBench/BifrostWorkflowBench.csproj"
BIFROST_WOLVERINE_PROJ = HERE / "BifrostWolverineBench/BifrostWolverineBench.csproj"
BIFROST_SERVER_PROJ = HERE / "BifrostServerBench/BifrostServerBench.csproj"
BIFROST_SUBSYSTEMS_PROJ = HERE / "BifrostSubsystemsBench/BifrostSubsystemsBench.csproj"
INNGEST_DIR = HERE / "InngestBench"
INNGEST_IMAGE = "docker.io/inngest/inngest@sha256:f4d2774e65fc25ddee146878af407da47b08d87e82d0bf90714404cf203bb1c7"
REDIS_IMAGE = "docker.io/library/redis@sha256:e4ee3e03ce8f75471f40937a7c6b2b0e500390b6812fcdf5cb32c01295ded446"
DBOS_DIR = HERE / "DbosBench"
RESTATE_GO_DIR = HERE / "RestateGoBench"
DBOS_SDK = "dbos-transact-golang v1.10.0"
RESTATE_GO_SDK = "restatedev/sdk-go v1.2.0"
WARP_PROJ = Path("src/benchmarks/Warp.Comparison/Warp.Comparison.csproj")
WARP_DLL = Path("src/benchmarks/Warp.Comparison/bin/Release/net10.0/Warp.Comparison.dll")

DEFAULT_BIFROST_MODES = "default,hosted,cold,strict4,window32"
DEFAULT_BIFROST_POLICIES = "Fifo,Relaxed,KeyedRelaxed"
DEFAULT_BIFROST_SERVER_MODES = "default,workflow"
# The portable arms of BifrostServerBench (task 5.14). A token of --bifrost-server-modes selects one, and portable-all selects every one.
PORTABLE_SERVER_ARMS = ("portable", "approval", "signal", "crosspool", "tsworker", "mtls")
DEFAULT_EXTERNAL_MODES = "all"
DEFAULT_DBOS_MODES = "dbos-default,dbos-local-w4,dbos-local-w32,dbos-keyed-local,dbos-keyed-poll10,dbos-workflow"
DEFAULT_RESTATE_MODES = (
    "restate-strict4,restate-w32,restate-w128,restate-default,restate-default-p4,"
    "restate-keyed-rules,restate-go-default,restate-go-default-p4,restate-go-keyed-rules,restate-go-workflow"
)
SUITE_A_DBOS_MODES = "dbos-wf-fork4,dbos-wf-branch-loop,dbos-wf-saga-0,dbos-wf-saga-retry,dbos-wf-saga-compensate"
SUITE_A_RESTATE_MODES = (
    "restate-go-wf-fork4,restate-go-wf-branch-loop,"
    "restate-go-wf-saga-0,restate-go-wf-saga-retry,restate-go-wf-saga-compensate"
)
SUITE_A_INNGEST_MODES = (
    "inngest-wf-fork4",
    "inngest-wf-branch-loop",
    "inngest-wf-saga-0",
    "inngest-wf-saga-retry",
    "inngest-wf-saga-compensate",
)
SUITE_B_DBOS_MODES = "dbos-wf-sleep-timers,dbos-wf-signal-late,dbos-wf-signal-early,dbos-wf-tx-admit-emit"
SUITE_B_RESTATE_MODES = "restate-go-wf-sleep-timers,restate-go-wf-signal-late"
SUITE_B_INNGEST_MODES = (
    "inngest-wf-sleep-timers",
    "inngest-wf-signal-late",
)
SUITE_C_DBOS_MODES = "dbos-c1-partitioned-noisy-neighbor,dbos-wf-payload-io-matrix"
SUITE_C_RESTATE_MODES = "restate-go-c1-keyed-noisy-neighbor,restate-go-wf-payload-io-matrix"
SUITE_C_INNGEST_MODES = (
    "inngest-wf-payload-io-matrix",
)
VALID_SUITES = ("baseline", "suite-a", "suite-b", "suite-c", "suite-d", "all")
DEFAULT_HTTP2_MAX_STREAMS = 1024
CROSS_SDK_EQUIVALENCE_PAIRS = (
    ("restate-default", "restate-go-default"),
    ("restate-default-p4", "restate-go-default-p4"),
    ("restate-keyed-rules", "restate-go-keyed-rules"),
)
WORKFLOW_STEPS = 3
# Count dispatched steps per verified run. Approval and signal each have two
# dispatches around a wait. The cross-pool program dispatches once in each pool.
WORKFLOW_DISPATCHES = {
    "bifrost-workflow": WORKFLOW_STEPS,
    "bifrost-server-workflow": WORKFLOW_STEPS,
    "restate-workflow": WORKFLOW_STEPS,
    "restate-go-workflow": WORKFLOW_STEPS,
    "dbos-workflow": WORKFLOW_STEPS,
    "inngest-workflow": WORKFLOW_STEPS,
    **{
        f"bifrost-server-{name}": 2 if name in ("approval", "signal", "crosspool") else WORKFLOW_STEPS
        for name in PORTABLE_SERVER_ARMS
    },
}
# The paced-latency workload: each engine's headline arm under open-loop arrivals (see Shared/BenchLatency.cs).
LATENCY_BIFROST_POLICIES = "Relaxed,Fifo,KeyedRelaxed"
LATENCY_EXTERNAL_MODES = "tickerq-latency,hangfire-latency"
LATENCY_RESTATE_MODES = "restate-latency,restate-go-latency"
LATENCY_DBOS_MODES = "dbos-latency"
WARP_ENGINES = ("warp-dispatcher", "warp-dispatcher-prefetch")
WARP_WORKERS = ("4", "10", "default")

# PostgreSQL settings every PostgreSQL engine runs under. Durability is the stock, fully synchronous configuration;
# memory and checkpoint spacing follow the PostgreSQL tuning guidance for a 4 GiB server, and statement statistics
# track top-level statements without planning time (track_planning taxes engines that issue many statements).
POSTGRES_SETTINGS = {
    "max_connections": "300",
    "fsync": "on",
    "synchronous_commit": "on",
    "full_page_writes": "on",
    "wal_compression": "off",
    "shared_buffers": "1GB",
    "max_wal_size": "4GB",
    "checkpoint_timeout": "30min",
    "shared_preload_libraries": "pg_stat_statements",
    "pg_stat_statements.track": "top",
    "pg_stat_statements.track_planning": "off",
}
# The PostgreSQL container's own cgroup CPU counter, read through SQL (Shared/BenchCpu.cs and DbosBench/cpu.go use the same query).
STORE_CPU_SQL = (
    "SELECT coalesce("
    "CASE WHEN (pg_stat_file('/sys/fs/cgroup/cpu.stat', true)).modification IS NOT NULL THEN pg_read_file('/sys/fs/cgroup/cpu.stat') END, "
    "CASE WHEN (pg_stat_file('/sys/fs/cgroup/cpuacct/cpuacct.usage', true)).modification IS NOT NULL THEN pg_read_file('/sys/fs/cgroup/cpuacct/cpuacct.usage') END, "
    "'')"
)
ASSERTED_SETTINGS = ("fsync", "synchronous_commit", "full_page_writes", "wal_compression", "shared_buffers", "max_wal_size", "pg_stat_statements.track_planning")


def inflight_limit(family: str, arm: str, mode: str) -> str:
    """Largest number of jobs the arm can run at once (the matched in-flight window), or 'unbounded'."""
    if family == "Bifrost":
        return {"strict4": "4", "window20": "20", "window32": "32", "window64": "64"}.get(mode, "128")
    if family == "BifrostServer":
        return "128"
    if family == "TickerQ":
        return {"tickerq-strict4": "4", "tickerq-w32": "32", "tickerq-w128": "128"}.get(arm, "processor count")
    if family == "Hangfire":
        return {"hangfire-strict4": "4", "hangfire-w32": "32", "hangfire-w128": "128"}.get(arm, "min(5 x processors, 20)")
    if family == "DBOS":
        return {"dbos-local-w4": "4", "dbos-local-w32": "32", "dbos-keyed-local": "128", "dbos-keyed-poll10": "128", "dbos-keyed": "128"}.get(arm, "unbounded")
    if family == "Restate":
        return {"restate-strict4": "4", "restate-w32": "32", "restate-w128": "128", "restate-keyed-rules": "128"}.get(arm, "unbounded")
    if family == "Inngest":
        return "server default"
    if family == "Warp":
        return {"w4": "4 workers + prefetch" if "prefetch" in arm else "4", "w10": "10 workers + prefetch" if "prefetch" in arm else "10"}.get(mode, "20 workers (default)")
    return ""


def run_build(dotnet: str, project: Path, cwd: Path, log_path: Path, env: dict[str, str]) -> None:
    with log_path.open("w", encoding="utf-8") as log:
        subprocess.run(
            [dotnet, "build", str(project), "-c", "Release", "-m:1", "--nologo"],
            cwd=cwd,
            stdout=log,
            stderr=subprocess.STDOUT,
            check=True,
            env=env,
        )


def capture(cmd: list[str], cwd: Path | None = None) -> str:
    try:
        return subprocess.run(cmd, capture_output=True, text=True, check=False, timeout=120, cwd=cwd).stdout.strip()
    except (OSError, subprocess.TimeoutExpired):
        return ""


def calibrate_fsync(engine: str, store_cpus: str, out: Path) -> dict[str, object]:
    """Measures synchronous WAL sync latency on the PostgreSQL container data volume via pg_test_fsync."""
    cid, pinned_mode, data_dir = start_store(
        engine,
        store_cpus,
        ["-e", f"POSTGRES_PASSWORD={secrets.token_hex(16)}", POSTGRES_IMAGE, "sleep", "120"],
    )
    try:
        raw = subprocess.check_output(
            [engine, "exec", cid, "sh", "-c", "mkdir -p /var/lib/postgresql/data && exec pg_test_fsync -f /var/lib/postgresql/data/pg_test_fsync.out --secs-per-test=2"],
            text=True,
            stderr=subprocess.STDOUT,
        )
        (out / "pg_test_fsync.txt").write_text(raw, encoding="utf-8")
        methods: dict[str, dict[str, float]] = {}
        in_single_8k = False
        for line in raw.splitlines():
            if "Compare file sync methods using one 8kB write:" in line:
                in_single_8k = True
                continue
            if in_single_8k and line.startswith("Compare "):
                break
            if in_single_8k:
                parts = line.split()
                if len(parts) == 5 and parts[2] == "ops/sec" and parts[4] == "usecs/op":
                    methods[parts[0]] = {
                        "ops_per_sec": float(parts[1]),
                        "usecs_per_op": float(parts[3]),
                    }
        return {
            "pin_mode": pinned_mode,
            "single_8kb_write": methods,
        }
    finally:
        stop_store(engine, cid, data_dir)


def start_store(engine: str, cpus: str, args: list[str]) -> tuple[str, str, Path | None]:
    """Place calibration and each PostgreSQL instance on separate, fresh directories on the selected disk."""
    directory = None
    mount = []
    if STORE_DATA_DIR is not None:
        directory = Path(tempfile.mkdtemp(prefix="store-", dir=STORE_DATA_DIR))
        mount = ["-v", f"{directory}:/var/lib/postgresql/data:Z"]
        if engine == "docker" and os.getuid() != 0:
            mount += ["--user", f"{os.getuid()}:{os.getgid()}"]
    try:
        cid, mode = start_pinned_container(engine, cpus, ["-e", "PGDATA=/var/lib/postgresql/data", *args], mount)
        return cid, mode, directory
    except BaseException:
        remove_store_mount(engine, directory)
        raise


def remove_store_mount(engine: str, directory: Path | None) -> None:
    if directory is None:
        return
    if engine == "podman":
        subprocess.run([engine, "unshare", "rm", "-rf", "--", str(directory)], check=True)
    else:
        shutil.rmtree(directory)


def stop_store(engine: str, cid: str, directory: Path | None) -> None:
    subprocess.run([engine, "rm", "-f", "-v", cid], stdout=subprocess.DEVNULL, check=True)
    remove_store_mount(engine, directory)


def start_pinned_container(engine: str, store_cpus: str, tail_args: list[str], extra_run_args: list[str] | None = None) -> tuple[str, str]:
    """Starts a container pinned to store_cpus via cgroup cpuset or host taskset when rootless cpuset is undelegated."""
    probe_name = f"bifrost-bench-store-{secrets.token_hex(6)}"
    base = [engine, "run", "-d", "--memory=4g", *(extra_run_args or [])]
    probe = subprocess.run([*base, "--name", probe_name, f"--cpuset-cpus={store_cpus}", *tail_args], capture_output=True, text=True)
    if probe.returncode == 0:
        return probe.stdout.strip(), "cgroup-cpuset"
    subprocess.run([engine, "rm", "-f", "-v", probe_name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
    if "cpuset" not in probe.stderr:
        raise RuntimeError(f"Container start failed ({probe.returncode}): {probe.stderr.strip()}")
    cpu_count = max(1, len(parse_cpuset(store_cpus)))
    try:
        cid = subprocess.check_output([*base, "--name", probe_name, f"--cpus={cpu_count}", *tail_args], text=True).strip()
        pid = subprocess.check_output([engine, "inspect", "--format", "{{.State.Pid}}", cid], text=True).strip()
        subprocess.run(["taskset", "-pc", store_cpus, pid], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
        subprocess.run(["taskset", "-apc", store_cpus, pid], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
    except BaseException:
        subprocess.run([engine, "rm", "-f", "-v", probe_name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
        raise
    return cid, "host-taskset+cpus-quota"


def write_host_json(out: Path, args: argparse.Namespace, tools: dict[str, str], bifrost_commit: str, bifrost_describe: str) -> None:
    """Records the host, immutable Bifrost SHA, and WAL fsync calibration the session ran under."""
    fsync_calibration = calibrate_fsync(args.engine, args.store_cpus, out)
    host = {
        "started_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
        "bifrost_commit": bifrost_commit,
        "bifrost_describe": bifrost_describe,
        "platform": platform.platform(),
        "kernel": capture(["uname", "-r"]),
        "lscpu": capture(["lscpu"]),
        "nproc": os.cpu_count(),
        "meminfo_total": next((line for line in Path("/proc/meminfo").read_text().splitlines() if line.startswith("MemTotal")), ""),
        "disk": capture(["df", "-hT", str(STORE_DATA_DIR or ("/var/lib/docker" if Path("/var/lib/docker").exists() else "/"))]),
        "block_devices": capture(["lsblk", "-d", "-o", "NAME,ROTA,SIZE,MODEL"]),
        "container_runtime": capture([args.engine, "version", "--format", "{{.Server.Version}}"]) or capture([args.engine, "--version"]),
        "loadavg_start": Path("/proc/loadavg").read_text().strip(),
        "store_cpus": args.store_cpus,
        "store_data_dir": str(STORE_DATA_DIR) if STORE_DATA_DIR else None,
        "worker_cpus": args.worker_cpus,
        "repeats": args.repeats,
        "block_cooldown_seconds": args.block_cooldown_seconds,
        "order_seed": args.seed,
        "postgres_settings": POSTGRES_SETTINGS,
        "wal_segment_mb": args.wal_segment_mb,
        "warm_wal": args.warm_wal,
        "bifrost_latency_modes": args.bifrost_latency_modes,
        "suites": getattr(args, "suites", "baseline"),
        "pg_image": POSTGRES_IMAGE,
        "pg_test_fsync": fsync_calibration,
        "inngest_modes": args.inngest_modes,
        "tools": tools,
    }
    (out / "host.json").write_text(json.dumps(host, indent=2) + "\n", encoding="utf-8")


def finish_host_json(out: Path, rounds: list[dict[str, object]]) -> None:
    path = out / "host.json"
    host = json.loads(path.read_text(encoding="utf-8"))
    host["finished_utc"] = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")
    host["loadavg_end"] = Path("/proc/loadavg").read_text().strip()
    host["rounds"] = rounds
    path.write_text(json.dumps(host, indent=2) + "\n", encoding="utf-8")


def verify_wal_reserve(psql, requested: int) -> int:
    """Count consecutive usable segments from the current insert position, including its file."""
    # A checkpoint can retain old segments. Only count full-sized files in the write direction.
    usable = int(psql(f"""
        WITH head AS MATERIALIZED (
            SELECT pg_current_wal_insert_lsn() AS lsn,
                   pg_size_bytes(current_setting('wal_segment_size')) AS bytes
        ), files AS MATERIALIZED (
            SELECT name FROM pg_ls_waldir(), head WHERE size = head.bytes
        )
        SELECT coalesce(min(n), {requested})
        FROM head CROSS JOIN generate_series(0, {requested - 1}) n
        WHERE NOT EXISTS (
            SELECT FROM files
            WHERE name = pg_walfile_name(head.lsn + (n * head.bytes + 1)::numeric)
        )
    """))
    if usable < requested:
        raise RuntimeError(f"Expected {requested} consecutive WAL segments from the insert position, got {usable}")
    return usable


class Postgres:
    """A fresh, CPU-pinned PostgreSQL 16 container with the suite's settings verified."""

    def __init__(self, engine: str, store_cpus: str, out: Path, wal_segment_mb: int = 16, warm_wal: bool = False,
                 reserve_segments: int = 24, reserve_mb: int = 512) -> None:
        if warm_wal and (wal_segment_mb != 16 or not 1 <= reserve_segments <= 512 or
                         not 16 * reserve_segments <= reserve_mb <= 8192):
            raise ValueError("The requested reserve must fit in min_wal_size on a disposable 16 MiB cluster")
        self.engine = engine
        self.password = secrets.token_hex(20)
        tail = ["-p", "127.0.0.1::5432", "-e", f"POSTGRES_PASSWORD={self.password}", POSTGRES_IMAGE]
        if wal_segment_mb != 16:
            tail[:0] = ["-e", f"POSTGRES_INITDB_ARGS=--wal-segsize={wal_segment_mb}"]
        for key, value in POSTGRES_SETTINGS.items():
            tail += ["-c", f"{key}={value}"]
        if warm_wal:
            tail += ["-c", f"min_wal_size={reserve_mb}MB"]
        self.cid, _, self.data_dir = start_store(engine, store_cpus, tail)
        try:
            # The image's entrypoint runs a temporary, socket-only server for initdb and then restarts, so every
            # call goes over TCP, which only the final server accepts.
            query = "SELECT " + ",".join(f"current_setting('{s}')" for s in ASSERTED_SETTINGS)
            expected = [POSTGRES_SETTINGS[s] for s in ASSERTED_SETTINGS]
            settings: list[str] = []
            for _ in range(240):
                probe = subprocess.run(
                    [*self.exec_psql(), "-c", query],
                    capture_output=True,
                    text=True,
                )
                settings = probe.stdout.strip().split("|")
                if probe.returncode == 0 and settings == expected:
                    break
                time.sleep(0.25)
            else:
                raise RuntimeError(f"PostgreSQL 16 container did not start with the expected settings: {settings} (expected {expected})")
            segment = self.psql("SHOW wal_segment_size").strip()
            if segment != f"{wal_segment_mb}MB":
                raise RuntimeError(f"Expected {wal_segment_mb}MB WAL segments, got {segment}")
            self.psql("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
            reserve_start = time.monotonic()
            if warm_wal:
                # Only on this disposable cluster. Leave enough recycled segments for a
                # paced run without increasing the size or latency of one segment switch.
                self.psql(f"""
                    DO $$
                    BEGIN
                        FOR i IN 1..{reserve_segments} LOOP
                            PERFORM pg_create_restore_point('bench_warm_' || i);
                            PERFORM pg_switch_wal();
                        END LOOP;
                    END $$;
                """)
                self.psql("CHECKPOINT")
            segments = int(self.psql("SELECT count(*) FROM pg_ls_waldir() WHERE name ~ '^[0-9A-F]{24}$'"))
            if warm_wal:
                usable = verify_wal_reserve(self.psql, reserve_segments)
            config = [self.psql("SELECT version()").strip(), f"wal_segment_size={segment}",
                      f"min_wal_size={self.psql('SHOW min_wal_size').strip()}", f"initial_wal_segments={segments}"]
            if warm_wal:
                config += [f"verified_wal_segments={usable}", f"reserve_seconds={time.monotonic() - reserve_start:.4f}",
                           f"reserve_bytes={self.psql('SELECT sum(size) FROM pg_ls_waldir()').strip()}"]
            config += [f"{k}={v}" for k, v in zip(ASSERTED_SETTINGS, settings)]
            (out / "postgres.txt").write_text("\n".join(config) + "\n", encoding="utf-8")
            port = subprocess.check_output([engine, "port", self.cid, "5432/tcp"], text=True).strip().splitlines()[0].rsplit(":", 1)[1]
        except BaseException:
            self.close()
            raise
        self.port = port
        self.conn = f"Host=127.0.0.1;Port={port};Username=postgres;Password={self.password}"
        self.url = f"postgres://postgres:{self.password}@127.0.0.1:{port}"

    def exec_psql(self) -> list[str]:
        return [self.engine, "exec", "-e", f"PGPASSWORD={self.password}", self.cid, "psql", "-h", "127.0.0.1", "-U", "postgres", "-XAtq", "-v", "ON_ERROR_STOP=1"]

    def psql(self, sql: str) -> str:
        return subprocess.check_output([*self.exec_psql(), "-c", sql], text=True)

    def close(self) -> None:
        stop_store(self.engine, self.cid, self.data_dir)


def verify_restate_durability(engine: str, dotnet: str, external_dll: Path, modes: str, out: Path) -> None:
    """Dumps the effective configuration for each Restate server environment the run uses and checks durability.

    The dump runs with exactly the environment the measured containers get, which the runner prints itself. The log server must fsync its
    write-ahead log; the default log provider must be the replicated loglet, here at replication factor 1 on one node.
    """
    seen: dict[str, str] = {}
    for mode in (m for m in modes.split(",") if m):
        env = subprocess.check_output([dotnet, str(external_dll), "--restate-env", mode], text=True).split()
        key = ";".join(env)
        if key in seen:
            continue
        cmd = [engine, "run", "--rm"]
        for variable in env:
            cmd += ["-e", variable]
        dump = subprocess.check_output([*cmd, RESTATE_IMAGE, "--dump-config"], text=True)
        cfg = tomllib.loads(dump)
        log_server = cfg.get("log-server", {})
        problems = []
        if log_server.get("rocksdb-disable-wal-fsync", False):
            problems.append("log-server.rocksdb-disable-wal-fsync is true")
        if log_server.get("rocksdb-disable-wal", False):
            problems.append("log-server.rocksdb-disable-wal is true")
        if cfg.get("bifrost", {}).get("default-provider") != "replicated":
            problems.append(f"bifrost.default-provider is {cfg.get('bifrost', {}).get('default-provider')!r}")
        if problems:
            raise RuntimeError(f"Restate durability check failed for {mode}: {problems}")
        label = f"restate-{len(seen) + 1}"
        seen[key] = label
        (out / f"{label}.toml").write_text(f"# env: {env}\n# partitions={cfg.get('default-num-partitions')} replication={cfg.get('default-replication')}\n" + dump, encoding="utf-8")


def run_inngest_barrier_probe(args, pg: Postgres, pin: list[str], probe_mode: str = "barrier-probe") -> dict[str, object]:
    """Run InngestBench's durability barrier probe against an isolated Inngest server."""
    with contextlib.ExitStack() as stack:
        def start(command):
            cid, _ = start_pinned_container(args.engine, args.store_cpus, command)
            stack.callback(subprocess.run, [args.engine, "rm", "-fv", cid], stdout=subprocess.DEVNULL)
            return cid

        redis = start(["-p", "127.0.0.1::6379", REDIS_IMAGE, "redis-server", "--appendonly", "yes",
                       "--appendfsync", "always", "--save", ""])
        redis_port = subprocess.check_output([args.engine, "port", redis, "6379/tcp"], text=True).strip().rsplit(":", 1)[1]
        db_name = f"inngest_probe_{secrets.token_hex(4)}"
        pg.psql(f"DROP DATABASE IF EXISTS {db_name}")
        pg.psql(f"CREATE DATABASE {db_name}")
        with contextlib.ExitStack() as reservations:
            ports = []
            for _ in range(4):
                sock = reservations.enter_context(socket.socket())
                sock.bind(("127.0.0.1", 0))
                ports.append(str(sock.getsockname()[1]))
        port, gateway, executor_rpc, gateway_rpc = ports
        base_url = f"http://127.0.0.1:{port}"
        event_key, signing_key = secrets.token_hex(32), secrets.token_hex(32)
        database = f"{pg.url}/{db_name}?sslmode=disable"
        start(["--network", "host", INNGEST_IMAGE, "inngest", "start", "--no-ui",
               "--host", "127.0.0.1", "--port", port, "--connect-gateway-port", gateway,
               "--connect-executor-grpc-port", executor_rpc, "--connect-gateway-grpc-port", gateway_rpc,
               "--postgres-uri", database, "--redis-uri", f"redis://127.0.0.1:{redis_port}",
               "--event-key", event_key, "--signing-key", signing_key])
        for _ in range(150):
            try:
                with urllib.request.urlopen(base_url + "/health", timeout=1) as response:
                    if response.status == 200:
                        break
            except OSError:
                time.sleep(0.2)
        else:
            raise RuntimeError("Inngest barrier-probe server did not become healthy")
        probe_env = {k: v for k, v in os.environ.items() if not k.startswith("INNGEST_")}
        probe_env.update(INNGEST_BASE_URL=base_url, INNGEST_EVENT_KEY=event_key, INNGEST_SIGNING_KEY=signing_key,
                         INNGEST_DEV="0", BENCH_DATABASE_URL=database)
        output = subprocess.check_output([*pin, "node", "bench.mjs", probe_mode], cwd=INNGEST_DIR, text=True, env=probe_env)
        return json.loads(output.strip().splitlines()[-1])


def _expand_suite_arm_verdicts(prefix: str, workloads: tuple[str, ...], verdict: dict[str, object]) -> dict[str, dict[str, object]]:
    verified = bool(verdict.get("step_barrier_verified", verdict.get("passed")))
    entry = {**verdict, "passed": verified}
    return {f"{prefix}-{w}": dict(entry) for w in workloads}


def run_parity_preflight(
    args,
    out: Path,
    pin: list[str],
    env: dict[str, str],
    worker_count: int,
    *,
    dotnet: str,
    external_dll: Path | None,
    bifrost_workflow_dll: Path | None,
    bifrost_server_dll: Path | None,
    dbos_bin: Path | None,
    run_restate: bool,
    run_bifrost_workflow: bool,
    run_bifrost_server_workflow: bool,
    run_dbos_workflow: bool,
    run_inngest_workflow: bool,
    run_suite_a: bool = False,
    run_restate_suite_a: bool = False,
    run_bifrost_suite_a: bool = False,
    run_bifrost_server_suite_a: bool = False,
    run_dbos_suite_a: bool = False,
    run_inngest_suite_a: bool = False,
    bifrost_wolverine_dll: Path | None = None,
    run_suite_b: bool = False,
    run_restate_suite_b: bool = False,
    run_bifrost_suite_b: bool = False,
    run_bifrost_wolverine_suite_b: bool = False,
    run_bifrost_server_suite_b: bool = False,
    run_dbos_suite_b: bool = False,
    run_inngest_suite_b: bool = False,
    run_suite_c: bool = False,
    run_restate_suite_c: bool = False,
    run_bifrost_suite_c: bool = False,
    run_bifrost_server_suite_c: bool = False,
    run_dbos_suite_c: bool = False,
    run_inngest_suite_c: bool = False,
    run_suite_d: bool = False,
    run_bifrost_suite_d: bool = False,
    bifrost_subsystems_dll: Path | None = None,
) -> dict[str, object]:
    """Fail-closed parity preflight across all selected workflow engines and Restate endpoints."""
    arms: dict[str, dict[str, object]] = {}
    failures: list[str] = []

    if (run_restate or run_restate_suite_a or run_restate_suite_b or run_restate_suite_c) and external_dll is not None:
        restate_modes_for_probe = []
        if run_restate:
            restate_modes_for_probe.append(args.restate_modes)
        if run_restate_suite_a:
            restate_modes_for_probe.append(SUITE_A_RESTATE_MODES)
        if run_restate_suite_b:
            restate_modes_for_probe.append(SUITE_B_RESTATE_MODES)
        if run_restate_suite_c:
            restate_modes_for_probe.append(SUITE_C_RESTATE_MODES)
        cmd = [*pin, dotnet, str(external_dll), "--restate-preflight", args.engine, RESTATE_IMAGE, ",".join(restate_modes_for_probe), args.store_cpus]
        if args.allow_unverified_barrier:
            cmd.append("--allow-unverified-barrier")
        raw = subprocess.check_output(cmd, text=True, env=env)
        restate_verdict = json.loads(raw.strip().splitlines()[-1])
        arms.update(restate_verdict.get("arms", {}))
        failures.extend(restate_verdict.get("failures", []))

    need_pg_probe = (
        run_bifrost_workflow
        or run_bifrost_server_workflow
        or run_dbos_workflow
        or run_inngest_workflow
        or run_bifrost_suite_a
        or run_bifrost_server_suite_a
        or run_dbos_suite_a
        or run_inngest_suite_a
        or run_bifrost_suite_b
        or run_bifrost_wolverine_suite_b
        or run_bifrost_server_suite_b
        or run_dbos_suite_b
        or run_inngest_suite_b
        or run_bifrost_suite_c
        or run_bifrost_server_suite_c
        or run_dbos_suite_c
        or run_inngest_suite_c
        or run_bifrost_suite_d
    )
    if need_pg_probe:
        pg = Postgres(args.engine, args.store_cpus, out, args.wal_segment_mb, args.warm_wal)
        try:
            probes: list[tuple[str, list[str], tuple[str, tuple[str, ...]] | None]] = []
            if run_bifrost_workflow and bifrost_workflow_dll is not None:
                probes.append(("bifrost-workflow", [*pin, dotnet, str(bifrost_workflow_dll), pg.conn, "--barrier-probe"], None))
            if run_bifrost_server_workflow and bifrost_server_dll is not None:
                probes.append(("bifrost-server-workflow", [*pin, dotnet, str(bifrost_server_dll), pg.conn, "barrier-probe"], None))
            if run_dbos_workflow and dbos_bin is not None:
                probes.append(("dbos-workflow", [*pin, str(dbos_bin), "--barrier-probe", pg.url], None))
            if run_suite_a and run_bifrost_suite_a and bifrost_workflow_dll is not None:
                probes.append(("bifrost-suite-a", [*pin, dotnet, str(bifrost_workflow_dll), pg.conn, "--barrier-probe-suite-a"], ("bifrost-wf", suite_schema.SUITE_A_WORKLOADS)))
            if run_suite_a and run_bifrost_server_suite_a and bifrost_server_dll is not None:
                probes.append(("bifrost-server-suite-a", [*pin, dotnet, str(bifrost_server_dll), pg.conn, "suite-a-barrier-probe"], ("bifrost-server-wf", suite_schema.SUITE_A_WORKLOADS)))
            if run_suite_a and run_dbos_suite_a and dbos_bin is not None:
                probes.append(("dbos-suite-a", [*pin, str(dbos_bin), "--barrier-probe-suite-a", pg.url], ("dbos-wf", suite_schema.SUITE_A_WORKLOADS)))
            if run_suite_b and run_bifrost_suite_b and bifrost_workflow_dll is not None:
                probes.append(("bifrost-suite-b", [*pin, dotnet, str(bifrost_workflow_dll), pg.conn, "--barrier-probe-suite-b"], ("bifrost-wf", suite_schema.SUITE_B_WORKLOADS)))
            if run_suite_b and run_bifrost_wolverine_suite_b and bifrost_wolverine_dll is not None:
                probes.append(("bifrost-wolverine-suite-b", [*pin, dotnet, str(bifrost_wolverine_dll), pg.conn, "--barrier-probe-suite-b"], ("bifrost-wolverine", ("tx-admit-emit",))))
            if run_suite_b and run_bifrost_server_suite_b and bifrost_server_dll is not None:
                probes.append(("bifrost-server-suite-b", [*pin, dotnet, str(bifrost_server_dll), pg.conn, "suite-b-barrier-probe"], ("bifrost-server-wf", suite_schema.SUITE_B_WORKLOADS)))
            if run_suite_b and run_dbos_suite_b and dbos_bin is not None:
                probes.append(("dbos-suite-b", [*pin, str(dbos_bin), "--barrier-probe-suite-b", pg.url], ("dbos-wf", suite_schema.SUITE_B_WORKLOADS)))
            if run_suite_c and run_bifrost_suite_c and bifrost_workflow_dll is not None:
                probes.append(("bifrost-suite-c", [*pin, dotnet, str(bifrost_workflow_dll), pg.conn, "--barrier-probe-suite-c"], None))
            if run_suite_c and run_bifrost_server_suite_c and bifrost_server_dll is not None:
                probes.append(("bifrost-server-suite-c", [*pin, dotnet, str(bifrost_server_dll), pg.conn, "suite-c-barrier-probe"], None))
            if run_suite_c and run_dbos_suite_c and dbos_bin is not None:
                probes.append(("dbos-suite-c", [*pin, str(dbos_bin), "--barrier-probe-suite-c", pg.url], None))
            if run_suite_d and run_bifrost_suite_d and bifrost_subsystems_dll is not None:
                probes.append(("bifrost-suite-d", [*pin, dotnet, str(bifrost_subsystems_dll), pg.conn, "--barrier-probe-suite-d"], None))
            for arm_name, cmd, suite_expand in probes:
                raw = subprocess.check_output(cmd, text=True, env=env)
                verdict = json.loads(raw.strip().splitlines()[-1])
                verified = bool(verdict.get("step_barrier_verified", verdict.get("passed")))
                arms[arm_name] = {
                    **verdict,
                    "passed": verified,
                }
                if isinstance(verdict.get("arms"), dict):
                    arms.update(verdict["arms"])
                elif suite_expand is not None:
                    prefix, workloads = suite_expand
                    arms.update(_expand_suite_arm_verdicts(prefix, workloads, verdict))
                if not verified and not args.allow_unverified_barrier:
                    failures.append(f"{arm_name}: step durability barrier probe FAILED ({verdict.get('detail') or verdict.get('arms')})")
            if run_inngest_workflow:
                verdict = run_inngest_barrier_probe(args, pg, pin, "barrier-probe")
                verified = bool(verdict.get("step_barrier_verified"))
                arms["inngest-workflow"] = {
                    **verdict,
                    "passed": verified,
                }
                if not verified and not args.allow_unverified_barrier:
                    failures.append(f"inngest-workflow: step durability barrier probe FAILED ({verdict.get('detail')})")
            if run_suite_a and run_inngest_suite_a:
                verdict = run_inngest_barrier_probe(args, pg, pin, "suite-a-barrier-probe")
                verified = bool(verdict.get("step_barrier_verified", verdict.get("passed")))
                arms["inngest-suite-a"] = {
                    **verdict,
                    "passed": verified,
                }
                if isinstance(verdict.get("arms"), dict):
                    arms.update(verdict["arms"])
                else:
                    arms.update(_expand_suite_arm_verdicts("inngest-wf", suite_schema.SUITE_A_WORKLOADS, verdict))
                if not verified and not args.allow_unverified_barrier:
                    failures.append(f"inngest-suite-a: step durability barrier probe FAILED ({verdict.get('detail') or verdict.get('arms')})")
            if run_suite_b and run_inngest_suite_b:
                verdict = run_inngest_barrier_probe(args, pg, pin, "suite-b-barrier-probe")
                verified = bool(verdict.get("step_barrier_verified", verdict.get("passed")))
                arms["inngest-suite-b"] = {
                    **verdict,
                    "passed": verified,
                }
                if isinstance(verdict.get("arms"), dict):
                    arms.update(verdict["arms"])
                else:
                    arms.update(_expand_suite_arm_verdicts("inngest-wf", ("sleep-timers", "signal-late"), verdict))
                if not verified and not args.allow_unverified_barrier:
                    failures.append(f"inngest-suite-b: step durability barrier probe FAILED ({verdict.get('detail') or verdict.get('arms')})")
            if run_suite_c and run_inngest_suite_c:
                verdict = run_inngest_barrier_probe(args, pg, pin, "suite-c-barrier-probe")
                verified = bool(verdict.get("step_barrier_verified", verdict.get("passed")))
                arms["inngest-suite-c"] = {
                    **verdict,
                    "passed": verified,
                }
                if isinstance(verdict.get("arms"), dict):
                    arms.update(verdict["arms"])
                else:
                    arms.update(_expand_suite_arm_verdicts("inngest-wf", ("payload-io-matrix",), verdict))
                if not verified and not args.allow_unverified_barrier:
                    failures.append(f"inngest-suite-c: step durability barrier probe FAILED ({verdict.get('detail') or verdict.get('arms')})")
        finally:
            pg.close()

    result: dict[str, object] = {
        "passed": len(failures) == 0,
        "http2_max_streams": DEFAULT_HTTP2_MAX_STREAMS,
        "worker_cpus": worker_count,
        "arms": arms,
        "failures": failures,
    }
    record_parity_preflight(out, result)
    if failures:
        raise RuntimeError("Benchmark parity preflight failed: " + "; ".join(failures))
    return result


def record_parity_preflight(out: Path, verdict: dict[str, object]) -> None:
    path = out / "host.json"
    if not path.exists():
        return
    host = json.loads(path.read_text(encoding="utf-8"))
    host["parity_preflight"] = verdict
    path.write_text(json.dumps(host, indent=2) + "\n", encoding="utf-8")


def verify_cross_sdk_work_equivalence(summary_rows: list[dict[str, object]], max_relative_delta: float = 0.05) -> None:
    """Assert paired same-engine SDK arms commit equivalent records and WAL bytes per job."""
    by_key = {(str(r["arm"]), str(r["jobs"])): r for r in summary_rows}
    for left, right in CROSS_SDK_EQUIVALENCE_PAIRS:
        depths = {jobs for arm, jobs in by_key if arm == left} & {jobs for arm, jobs in by_key if arm == right}
        for jobs in sorted(depths):
            a, b = by_key[(left, jobs)], by_key[(right, jobs)]
            for field in ("stmts_per_job_median", "wal_b_per_job_median"):
                av, bv = a.get(field, ""), b.get(field, "")
                if av in ("", None) or bv in ("", None):
                    continue
                af, bf = float(av), float(bv)
                denom = max(abs(af), abs(bf), 1e-9)
                delta = abs(af - bf) / denom
                if delta > max_relative_delta:
                    raise ValueError(
                        f"Cross-SDK work divergence at depth {jobs} for {left} vs {right} on {field}: "
                        f"{af} vs {bf} ({delta * 100:.1f}% > {max_relative_delta * 100:.1f}%)"
                    )


def run_inngest(args, pg: Postgres, mode: str, pin: list[str], output: Path, rnd: int = 1) -> None:
    """Run an isolated self-hosted server, queue and Node SDK worker against this round's store."""
    with contextlib.ExitStack() as stack:
        def start(command):
            cid, _ = start_pinned_container(args.engine, args.store_cpus, command)
            stack.callback(subprocess.run, [args.engine, "rm", "-fv", cid], stdout=subprocess.DEVNULL)
            return cid

        redis = start(["-p", "127.0.0.1::6379", REDIS_IMAGE, "redis-server", "--appendonly", "yes",
                       "--appendfsync", "always", "--save", ""])
        redis_port = subprocess.check_output([args.engine, "port", redis, "6379/tcp"], text=True).strip().rsplit(":", 1)[1]
        with contextlib.ExitStack() as reservations:
            ports = []
            for _ in range(4):
                sock = reservations.enter_context(socket.socket())
                sock.bind(("127.0.0.1", 0))
                ports.append(str(sock.getsockname()[1]))
        port, gateway, executor_rpc, gateway_rpc = ports
        base_url = f"http://127.0.0.1:{port}"
        event_key, signing_key = secrets.token_hex(32), secrets.token_hex(32)
        database = pg.url + "/postgres?sslmode=disable"
        start(["--network", "host", INNGEST_IMAGE, "inngest", "start", "--no-ui",
               "--host", "127.0.0.1", "--port", port, "--connect-gateway-port", gateway,
               "--connect-executor-grpc-port", executor_rpc, "--connect-gateway-grpc-port", gateway_rpc,
               "--postgres-uri", database, "--redis-uri", f"redis://127.0.0.1:{redis_port}",
               "--event-key", event_key, "--signing-key", signing_key])
        for _ in range(100):
            try:
                with urllib.request.urlopen(base_url + "/health", timeout=1):
                    break
            except OSError:
                time.sleep(0.2)
        else:
            raise RuntimeError("Inngest did not become healthy")
        env = {k: v for k, v in os.environ.items() if not k.startswith("INNGEST_")}
        env.update(INNGEST_BASE_URL=base_url, INNGEST_EVENT_KEY=event_key, INNGEST_SIGNING_KEY=signing_key,
                   INNGEST_DEV="0", BENCH_DATABASE_URL=database)
        if mode == "inngest-latency":
            env.update(BENCH_LATENCY_DIR=str(output.parent.resolve() / "latency"), BENCH_ROUND=str(rnd),
                       BENCH_LATENCY_RATES=args.latency_rates, BENCH_LATENCY_SECONDS=args.latency_seconds)
        depths_arg = args.suite_depths if mode.startswith("inngest-wf-") else args.depths
        result = subprocess.check_output([*pin, "node", "bench.mjs", mode, depths_arg],
                                         cwd=INNGEST_DIR, text=True, env=env)
        rows = json.loads(result.strip().splitlines()[-1])
        if mode == "inngest-latency":
            rates = list(map(int, args.latency_rates.split(",")))
            if len(rows) != len(rates):
                raise ValueError("Missing Inngest latency measurements")
            for rate, row in zip(rates, rows):
                size = round(rate * (3 + float(args.latency_seconds)))
                raw = output.parent / "latency" / f"Inngest__inngest-latency__{rate}__r{rnd}.csv"
                cell = latency_cell(raw, rate)
                if (row["completed"] != size or row["jobs"] != size or cell["completed"] != size - 3 * rate
                        or cell["jobs"] != cell["completed"]):
                    raise ValueError("Incomplete Inngest latency measurement")
        else:
            write_inngest(output, mode, rows, list(map(int, depths_arg.split(","))))


def write_inngest(output: Path, mode: str, rows: list[dict], depths: list[int]) -> None:
    is_matrix = mode == "inngest-wf-payload-io-matrix"
    if (not is_matrix and [r["jobs"] for r in rows] != depths) or (is_matrix and not rows) or any(
        r["completed"] != r["jobs"] or not math.isfinite(r["seconds"]) or r["seconds"] <= 0 for r in rows
    ):
        raise ValueError(f"{mode}: missing or invalid measurement")
    workflow = mode == "inngest-workflow" or mode.startswith("inngest-wf-")
    steps_mult = suite_schema.LOGICAL_STEPS_PER_RUN.get(suite_schema.workload_from_arm(mode), WORKFLOW_STEPS) if workflow else 1
    with output.open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow("engine,mode,jobs,drain_s,drain_per_s,handler_per_s,commits_per_job,stmts_per_job,wal_b_per_job,db_ms_per_job,completed_workflows,payload_bytes,handler_delay_ms,p50_ms,p95_ms,p99_ms,wake_lag_p99_ms".split(","))
        for row in rows:
            jobs, seconds = row["jobs"], row["seconds"]
            rate = jobs / seconds
            writer.writerow([
                "Inngest 1.57.0 (live)", mode, jobs, seconds, rate, rate * steps_mult,
                "", "", "", "", row["completed"] if workflow else "",
                row.get("payload_bytes", "64"), row.get("handler_delay_ms", "0"),
                row.get("p50_ms", ""), row.get("p95_ms", ""), row.get("p99_ms", ""), row.get("wake_lag_p99_ms", ""),
            ])


def parse_suites(raw: str) -> set[str]:
    """Parse --suites CSV into canonical suite names."""
    tokens = [t.strip().lower() for t in raw.split(",") if t.strip()]
    if not tokens:
        raise ValueError(f"--suites must name at least one suite ({', '.join(VALID_SUITES)})")
    invalid = [t for t in tokens if t not in VALID_SUITES]
    if invalid:
        raise ValueError(f"Unknown suite(s): {', '.join(invalid)} (valid: {', '.join(VALID_SUITES)})")
    selected = set(tokens)
    if "all" in selected:
        selected.discard("all")
        selected.update({"baseline", "suite-a", "suite-b", "suite-c", "suite-d"})
    return selected


def verify_prebuilt(directory: Path) -> dict:
    """Verify every binary and dependency, including unexpected files, before starting a store."""
    manifest = json.loads((directory / "build.json").read_text(encoding="utf-8"))
    actual = {}
    for path in sorted(directory.rglob("*")):
        if path.is_file() and path != directory / "build.json":
            with path.open("rb") as stream:
                actual[path.relative_to(directory).as_posix()] = hashlib.file_digest(stream, "sha256").hexdigest()
    if not actual or actual != manifest["sha256"]:
        raise ValueError("Prebuilt files differ from the build manifest")
    return manifest


def verify_keyed_server_output(path):
    # Older servers silently interpret an unknown mode as an ordinary FIFO drain.
    with path.open(newline="") as stream:
        rows = list(csv.DictReader(stream))
    if not rows or any(row.get("mode") != "bifrost-server-keyed" for row in rows):
        raise ValueError("The HTTP/2 driver did not produce keyed results")


def block_samples(out: Path, rnd: int) -> set[Path]:
    return {*out.glob(f"*.r{rnd}.csv"), *(out / "latency").glob(f"*__r{rnd}.csv"), *(out / "warp").glob(f"*_r{rnd}.*")}


def check_block_clock(out: Path, rnd: int, block: str, before: float, prior: set[Path]) -> None:
    """Exclude clock jumps including suspend. A block may write several latency and drain files."""
    if abs(time.time() - time.monotonic() - before) <= 1:
        return
    invalid = out / "interrupted" / f"{block}.r{rnd}.{time.time_ns()}"
    invalid.mkdir(parents=True)
    for sample in block_samples(out, rnd) - prior:
        target = invalid / sample.relative_to(out)
        target.parent.mkdir(exist_ok=True)
        sample.rename(target)
    raise RuntimeError(f"Clock changed during {block} in round {rnd}. Preserved samples in {invalid}.")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("out", type=Path, help="New directory for benchmark CSVs, JSONs, and logs.")
    parser.add_argument("--depths", default="64,2048,20000", help="Comma-separated backlog sizes.")
    parser.add_argument("--bifrost-latency-modes", default="hosted", help="Comma-separated hosted modes for paced Bifrost arrivals.")
    parser.add_argument("--bifrost-modes", default=DEFAULT_BIFROST_MODES, help="Bifrost dispatcher modes (or 'none' to skip).")
    parser.add_argument("--bifrost-policies", default=DEFAULT_BIFROST_POLICIES, help="Bifrost dispatch policies (or 'all').")
    parser.add_argument("--bifrost-server-modes", default=DEFAULT_BIFROST_SERVER_MODES, help="Bifrost Server HTTP/2 loopback modes ('default,keyed,workflow', the portable arms 'portable,approval,signal,crosspool,tsworker,mtls' or 'portable-all', individual modes, or 'none' to skip). The portable arms use --bifrost-server-workflow-depths.")
    parser.add_argument("--bifrost-server-workflow-depths", default="64,2048,20000", help="Runs per Bifrost Server HTTP/2 workflow cell (or 'none' to skip).")
    parser.add_argument("--external-modes", default=DEFAULT_EXTERNAL_MODES, help="TickerQ / Hangfire modes (or 'none' to skip).")
    parser.add_argument("--restate-modes", default=DEFAULT_RESTATE_MODES, help="Restate modes (or 'none' to skip).")
    parser.add_argument("--inngest-modes", default="none", help="Opt in to inngest-live,inngest-workflow,inngest-latency (Node 20+).")
    parser.add_argument("--dbos-modes", default=DEFAULT_DBOS_MODES, help="DBOS modes (or 'none' to skip). Needs Go 1.26+.")
    parser.add_argument("--prebuilt", type=Path, help="Directory containing Release binaries and a SHA-256 build.json manifest.")
    parser.add_argument("--go", default="go")
    parser.add_argument("--skip-warp", action="store_true", help="Skip cloning and running upstream Warp.Comparison.")
    parser.add_argument("--dotnet", default="dotnet")
    parser.add_argument("--engine", default="podman", help="Container runtime (podman or docker).")
    parser.add_argument("--repeats", type=int, default=5, help="Interleaved rounds; every engine runs every cell once per round. Use an odd number.")
    parser.add_argument("--store-cpus", default="0,1", help="CPU set for the PostgreSQL and Restate containers.")
    parser.add_argument("--worker-cpus", default="2-5", help="CPU set for every worker, driver and SDK endpoint process.")
    parser.add_argument("--seed", type=int, default=None, help="Seed for the per-round engine order (recorded in host.json).")
    parser.add_argument("--bifrost-workflow-depths", default="64,2048,20000", help="Runs per Bifrost workflow cell (or 'none' to skip the arm).")
    parser.add_argument("--latency-rates", default="100,1000,4000", help="Offered jobs/s for the paced-latency workload (or 'none' to skip it).")
    parser.add_argument("--resume-from-round", type=int, default=1, help="Rerun an interrupted session in OUT from this round, keeping the earlier rounds (reuses the recorded seed).")
    parser.add_argument("--latency-seconds", default="20", help="Measured seconds per latency cell, after a 3 s ramp.")
    parser.add_argument("--store-data-dir", type=Path, help="Parent directory for fresh PostgreSQL clusters and pg_test_fsync.")
    parser.add_argument("--wal-compression", choices=("off", "lz4", "pglz", "zstd"), default="off",
                        help="Set wal_compression on every PostgreSQL store in this session.")
    parser.add_argument("--wal-segment-mb", type=int, choices=(16, 32, 64, 128, 256), default=16,
                        help="PostgreSQL initdb WAL segment size in MiB. Record larger segments as a separate storage experiment.")
    parser.add_argument("--warm-wal", action="store_true",
                        help="Measure a separately labelled warm store with recycled 16 MiB WAL segments and min_wal_size=512MB.")
    parser.add_argument("--block-cooldown-seconds", type=float, default=0.0, help="Idle seconds before each block so consumer NVMe volatile-cache flush budgets recover equally for every engine.")
    parser.add_argument("--allow-unverified-barrier", action="store_true",
                        help="Diagnostic only: allow workflow arms that fail the sequential step durability barrier probe.")
    parser.add_argument("--suites", default="baseline",
                        help="Comma-separated benchmark suites to run (baseline, suite-a, suite-b, suite-c, suite-d, all; default baseline).")
    parser.add_argument("--suite-depths", default="64,256",
                        help="Comma-separated run counts for Suite A-D cells (default 64,256).")
    parser.add_argument("--skip-wolverine", action="store_true",
                        help="Skip the opt-in Bifrost.Durable.Wolverine outbox/inbox arm in Suite B3.")
    global POSTGRES_IMAGE
    parser.add_argument("--pg-image", default=POSTGRES_IMAGE,
                        help=f"PostgreSQL container image (default {POSTGRES_IMAGE}; supports PostgreSQL 16–19).")
    args = parser.parse_args()
    POSTGRES_IMAGE = args.pg_image
    try:
        selected_suites = parse_suites(args.suites)
    except ValueError as exc:
        parser.error(str(exc))
    run_baseline = "baseline" in selected_suites
    run_suite_a = "suite-a" in selected_suites
    run_suite_b = "suite-b" in selected_suites
    run_suite_c = "suite-c" in selected_suites
    run_suite_d = "suite-d" in selected_suites
    if run_suite_d and "pgvector" not in POSTGRES_IMAGE:
        # Suite D2 requires the pgvector extension; map stock postgres:<major> images to pgvector/pgvector:pg<major>.
        for major in ("16", "17", "18", "19"):
            if POSTGRES_IMAGE.endswith(f":{major}"):
                POSTGRES_IMAGE = f"pgvector/pgvector:pg{major}"
                args.pg_image = POSTGRES_IMAGE
                break
    inngest_modes = [] if args.inngest_modes == "none" else args.inngest_modes.split(",")
    if len(set(inngest_modes)) != len(inngest_modes) or set(inngest_modes) - {"inngest-live", "inngest-workflow", "inngest-latency"}:
        parser.error("Select distinct inngest-live,inngest-workflow,inngest-latency modes or none")
    if "inngest-latency" in inngest_modes:
        rates = args.latency_rates.split(",")
        if (any(not r.isdecimal() or int(r) < 1 for r in rates) or len(set(map(int, rates))) != len(rates)
                or not args.latency_seconds.isdecimal() or int(args.latency_seconds) < 1):
            parser.error("Inngest latency requires distinct positive rates and a positive integer duration")
    if inngest_modes and any(not d.isdecimal() or int(d) < 1 for d in args.depths.split(",")):
        parser.error("Inngest depths must be positive integers")
    if inngest_modes and args.prebuilt:
        parser.error("Inngest requires a source checkout")
    global STORE_DATA_DIR
    STORE_DATA_DIR = args.store_data_dir.resolve() if args.store_data_dir else None
    if STORE_DATA_DIR is not None and not STORE_DATA_DIR.is_dir():
        parser.error("--store-data-dir must be an existing directory")
    POSTGRES_SETTINGS["wal_compression"] = args.wal_compression
    if args.warm_wal and args.wal_segment_mb != 16:
        parser.error("--warm-wal requires 16 MiB WAL segments")
    resuming = args.resume_from_round > 1
    if resuming:
        # The per-round engine order comes from the seed, so a resumed session replays the orders the original drew.
        host = json.loads((args.out / "host.json").read_text(encoding="utf-8"))
        if args.wal_compression != host["postgres_settings"].get("wal_compression", "off"):
            parser.error("Resumed rounds must use the original --wal-compression setting")
        if host.get("store_data_dir") != (str(STORE_DATA_DIR) if STORE_DATA_DIR else None):
            parser.error("Resumed rounds must use the original --store-data-dir setting")
        if args.bifrost_latency_modes != host.get("bifrost_latency_modes", "hosted"):
            parser.error("Resumed rounds must use the original --bifrost-latency-modes setting")
        if args.warm_wal != host.get("warm_wal", False):
            parser.error("Resumed rounds must use the original --warm-wal setting")
        if args.wal_segment_mb != host.get("wal_segment_mb", 16):
            parser.error("Resumed rounds must use the original --wal-segment-mb setting")
        if args.inngest_modes != host.get("inngest_modes", "none"):
            parser.error("Resumed rounds must use the original --inngest-modes setting")
        args.seed = host["order_seed"]
    if args.seed is None:
        args.seed = secrets.randbelow(2**31)
    if args.repeats % 2 == 0:
        print(f"warning: --repeats {args.repeats} is even; summary.csv reports the mean of the two middle runs", flush=True)

    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=resuming)
    dotnet = shutil.which(args.dotnet)
    if not dotnet:
        raise RuntimeError(".NET 10 SDK is required")
    taskset = shutil.which("taskset")
    if not taskset:
        raise RuntimeError("taskset (util-linux) is required to pin worker processes")
    worker_count = len(os.sched_getaffinity(0) & parse_cpuset(args.worker_cpus))
    if worker_count == 0:
        raise RuntimeError(f"--worker-cpus {args.worker_cpus} names no CPU this process may use")
    pin = [taskset, "-c", args.worker_cpus]
    env = {
        **os.environ,
        "DOTNET_PROCESSOR_COUNT": str(worker_count),
        "GOMAXPROCS": str(worker_count),
        "BENCH_HTTP2_MAX_STREAMS": str(DEFAULT_HTTP2_MAX_STREAMS),
    }
    prebuilt = args.prebuilt.resolve() if args.prebuilt else None
    if prebuilt:
        manifest = verify_prebuilt(prebuilt)
        bifrost_commit = manifest["commit"]
        bifrost_describe = manifest["description"]
        saved = out / "build.json"
        if resuming and (not saved.exists() or json.loads(saved.read_text()) != manifest):
            parser.error("Resumed rounds require identical prebuilt binaries")
        shutil.copyfile(prebuilt / "build.json", saved)
    else:
        if resuming and (out / "build.json").exists():
            parser.error("This session used --prebuilt")
        bifrost_commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
        bifrost_describe = capture(["git", "describe", "--tags", "--always", "--dirty"], cwd=ROOT)

    bifrost_enabled = args.bifrost_modes.lower() != "none"
    run_bifrost = run_baseline and bifrost_enabled
    server_mode_tokens = {m.strip().lower() for m in args.bifrost_server_modes.split(",") if m.strip()}
    run_bifrost_server_any = "none" not in server_mode_tokens and len(server_mode_tokens) > 0
    run_bifrost_server_drain = run_baseline and run_bifrost_server_any and ("default" in server_mode_tokens or "drain" in server_mode_tokens or "all" in server_mode_tokens)
    run_bifrost_server_keyed = run_baseline and run_bifrost_server_any and bool(server_mode_tokens & {"all", "keyed"})
    run_bifrost_server_workflow = (
        run_baseline
        and run_bifrost_server_any
        and args.bifrost_server_workflow_depths.lower() != "none"
        and ("workflow" in server_mode_tokens or "all" in server_mode_tokens)
    )
    portable_arm_blocks = [
        f"bifrost-server-{arm}"
        for arm in PORTABLE_SERVER_ARMS
        if run_baseline and run_bifrost_server_any and args.bifrost_server_workflow_depths.lower() != "none" and (arm in server_mode_tokens or "portable-all" in server_mode_tokens)
    ]
    run_external = run_baseline and args.external_modes.lower() != "none"
    restate_enabled = args.restate_modes.lower() != "none"
    dbos_enabled = args.dbos_modes.lower() != "none"
    run_restate = run_baseline and restate_enabled
    run_dbos = run_baseline and dbos_enabled
    run_warp = run_baseline and not args.skip_warp

    run_bifrost_suite_a = run_suite_a and bifrost_enabled
    run_bifrost_server_suite_a = run_suite_a and run_bifrost_server_any
    run_dbos_suite_a = run_suite_a and dbos_enabled
    run_restate_suite_a = run_suite_a and restate_enabled
    run_inngest_suite_a = run_suite_a and bool(inngest_modes)

    run_bifrost_suite_b = run_suite_b and bifrost_enabled
    run_bifrost_wolverine_suite_b = run_suite_b and bifrost_enabled and not args.skip_wolverine
    run_bifrost_server_suite_b = run_suite_b and run_bifrost_server_any
    run_dbos_suite_b = run_suite_b and dbos_enabled
    run_restate_suite_b = run_suite_b and restate_enabled
    run_inngest_suite_b = run_suite_b and bool(inngest_modes)

    run_bifrost_suite_c = run_suite_c and bifrost_enabled
    run_bifrost_server_suite_c = run_suite_c and run_bifrost_server_any
    run_dbos_suite_c = run_suite_c and dbos_enabled
    run_restate_suite_c = run_suite_c and restate_enabled
    run_inngest_suite_c = run_suite_c and bool(inngest_modes)

    run_bifrost_suite_d = run_suite_d and bifrost_enabled

    tools = {"dotnet": capture([dotnet, "--list-runtimes" if prebuilt else "--version"])}

    if inngest_modes:
        node = capture(["node", "--version"])
        if not node or int(node.lstrip("v").split(".")[0]) < 20 or not shutil.which("npm"):
            parser.error("Inngest requires Node.js 20+ and npm")
        sdk = json.loads((INNGEST_DIR / "package.json").read_text())["dependencies"]["inngest"]
        tools.update(node=node, inngest=INNGEST_IMAGE, inngest_sdk=sdk, redis=REDIS_IMAGE)
        subprocess.run(["npm", "ci", "--ignore-scripts", "--no-audit", "--no-fund"], cwd=INNGEST_DIR, check=True)

    def executable(project: Path, label: str, cwd: Path) -> Path:
        if prebuilt:
            return prebuilt / project.stem / (project.stem + ".dll")
        run_build(dotnet, project, cwd, out / f"{label}-build.log", env)
        return project.parent / "bin/Release/net10.0" / (project.stem + ".dll")

    run_bifrost_workflow = run_bifrost and args.bifrost_workflow_depths.lower() != "none"
    bifrost_dll = executable(BIFROST_PROJ, "bifrost", ROOT) if run_bifrost else None
    bifrost_workflow_dll = executable(BIFROST_WORKFLOW_PROJ, "bifrost-workflow", ROOT) if (run_bifrost_workflow or run_bifrost_suite_a or run_bifrost_suite_b or run_bifrost_suite_c) else None
    bifrost_wolverine_dll = executable(BIFROST_WOLVERINE_PROJ, "bifrost-wolverine", ROOT) if run_bifrost_wolverine_suite_b else None
    bifrost_subsystems_dll = executable(BIFROST_SUBSYSTEMS_PROJ, "bifrost-subsystems", ROOT) if run_bifrost_suite_d else None
    bifrost_server_dll = None
    if run_bifrost_server_drain or run_bifrost_server_keyed or run_bifrost_server_workflow or portable_arm_blocks or run_bifrost_server_suite_a or run_bifrost_server_suite_b or run_bifrost_server_suite_c:
        bifrost_server_dll = executable(BIFROST_SERVER_PROJ, "bifrost-server", ROOT)
    need_external = run_external or run_restate or run_restate_suite_a or run_restate_suite_b or run_restate_suite_c
    external_dll = executable(EXTERNAL_PROJ, "external", EXTERNAL_PROJ.parent) if need_external else None

    need_dbos = run_dbos or run_dbos_suite_a or run_dbos_suite_b or run_dbos_suite_c
    need_restate = run_restate or run_restate_suite_a or run_restate_suite_b or run_restate_suite_c
    go = shutil.which(args.go)
    if (need_dbos or need_restate) and not go and not prebuilt:
        raise RuntimeError("Go 1.26+ is required for the DBOS arm and the official-SDK Restate arm (or skip both)")
    dbos_bin = None
    if prebuilt and (need_dbos or need_restate):
        tools["go"] = manifest["go"]
        dbos_bin = prebuilt / "DbosBench"
        env["RESTATE_GO_BENCH_BIN"] = str(prebuilt / "RestateGoBench")
    if need_dbos and not prebuilt:
        dbos_bin = out / "dbosbench"
        with (out / "dbos-build.log").open("w", encoding="utf-8") as log:
            subprocess.run([go, "build", "-trimpath", "-o", str(dbos_bin), "."], cwd=DBOS_DIR, stdout=log, stderr=subprocess.STDOUT, check=True)
    if need_restate and not prebuilt:
        restate_go_bin = out / "restategobench"
        with (out / "restate-go-build.log").open("w", encoding="utf-8") as log:
            subprocess.run([go, "build", "-trimpath", "-o", str(restate_go_bin), "."], cwd=RESTATE_GO_DIR, stdout=log, stderr=subprocess.STDOUT, check=True)
        env["RESTATE_GO_BENCH_BIN"] = str(restate_go_bin)
    if go and not prebuilt:
        # The modules pin go 1.26; with GOTOOLCHAIN=auto the go command may run a newer toolchain than its own.
        tools["go"] = capture([go, "env", "GOVERSION"], cwd=DBOS_DIR)

    if not resuming:
        write_host_json(out, args, tools, bifrost_commit, bifrost_describe)
    rng = random.Random(args.seed)
    round_log: list[dict[str, object]] = []

    with tempfile.TemporaryDirectory() as tmp:
        warp_dir = (prebuilt or Path(tmp)) / "warp"
        if run_warp and prebuilt and manifest["warp"] != WARP_COMMIT:
            raise ValueError("Prebuilt Warp revision differs from the pinned comparison")
        if run_warp and not prebuilt:
            subprocess.run(["git", "clone", "--quiet", "https://github.com/moberghr/warp.git", str(warp_dir)], check=True)
            subprocess.run(["git", "checkout", "--quiet", "--detach", WARP_COMMIT], cwd=warp_dir, check=True)
            for proj in ("Warp.Core", "Warp.Worker", "providers/Warp.Provider.PostgreSql"):
                name = Path(proj).name + ".csproj"
                cs = warp_dir / "src/core" / proj / name
                cs.write_text(cs.read_text(encoding="utf-8").replace("net10.0;net11.0", "net10.0"), encoding="utf-8")
            run_build(dotnet, WARP_PROJ, warp_dir, out / "warp-build.log", env)

        (out / "commits.txt").write_text(
            f"Bifrost {bifrost_commit}\nWarp {WARP_COMMIT if run_warp else 'skipped'}\n"
            "TickerQ 10.3.0\nHangfire 1.8.25 (Hangfire.PostgreSql 1.21.1)\n"
            f"Restate {RESTATE_IMAGE + ' (Restate.Sdk 0.5.0 community .NET SDK; ' + RESTATE_GO_SDK + ' official Go SDK)' if need_restate else 'skipped'}\n"
            f"DBOS {DBOS_SDK if need_dbos else 'skipped'}\n"
            f"PostgreSQL {POSTGRES_IMAGE}\n",
            encoding="utf-8",
        )
        if need_restate:
            restate_durability_modes = ",".join(
                m for m in (
                    args.restate_modes if run_restate else "",
                    SUITE_A_RESTATE_MODES if run_restate_suite_a else "",
                    SUITE_B_RESTATE_MODES if run_restate_suite_b else "",
                    SUITE_C_RESTATE_MODES if run_restate_suite_c else "",
                ) if m
            )
            verify_restate_durability(args.engine, dotnet, external_dll, restate_durability_modes, out)
        run_parity_preflight(
            args,
            out,
            pin,
            env,
            worker_count,
            dotnet=dotnet,
            external_dll=external_dll,
            bifrost_workflow_dll=bifrost_workflow_dll,
            bifrost_server_dll=bifrost_server_dll,
            dbos_bin=dbos_bin,
            run_restate=run_restate,
            run_bifrost_workflow=run_bifrost_workflow,
            run_bifrost_server_workflow=run_bifrost_server_workflow,
            run_dbos_workflow=run_dbos and any(m.strip() in ("all", "dbos-workflow") for m in args.dbos_modes.split(",")),
            run_inngest_workflow=run_baseline and "inngest-workflow" in inngest_modes,
            run_suite_a=run_suite_a,
            run_restate_suite_a=run_restate_suite_a,
            run_bifrost_suite_a=run_bifrost_suite_a,
            run_bifrost_server_suite_a=run_bifrost_server_suite_a,
            run_dbos_suite_a=run_dbos_suite_a,
            run_inngest_suite_a=run_inngest_suite_a,
            bifrost_wolverine_dll=bifrost_wolverine_dll,
            run_suite_b=run_suite_b,
            run_restate_suite_b=run_restate_suite_b,
            run_bifrost_suite_b=run_bifrost_suite_b,
            run_bifrost_wolverine_suite_b=run_bifrost_wolverine_suite_b,
            run_bifrost_server_suite_b=run_bifrost_server_suite_b,
            run_dbos_suite_b=run_dbos_suite_b,
            run_inngest_suite_b=run_inngest_suite_b,
            run_suite_c=run_suite_c,
            run_restate_suite_c=run_restate_suite_c,
            run_bifrost_suite_c=run_bifrost_suite_c,
            run_bifrost_server_suite_c=run_bifrost_server_suite_c,
            run_dbos_suite_c=run_dbos_suite_c,
            run_inngest_suite_c=run_inngest_suite_c,
            run_suite_d=run_suite_d,
            run_bifrost_suite_d=run_bifrost_suite_d,
            bifrost_subsystems_dll=bifrost_subsystems_dll,
        )

        blocks = []
        if run_bifrost:
            blocks.append("bifrost")
        if run_bifrost_workflow:
            blocks.append("bifrost-workflow")
        if run_bifrost_server_drain:
            blocks.append("bifrost-server")
        if run_bifrost_server_keyed:
            blocks.append("bifrost-server-keyed")
        if run_bifrost_server_workflow:
            blocks.append("bifrost-server-workflow")
        blocks.extend(portable_arm_blocks)
        if run_external:
            blocks.append("external")
        if run_dbos:
            blocks.append("dbos")
        if run_baseline:
            blocks.extend(inngest_modes)
        if run_warp:
            blocks.append("warp")
        if run_restate:
            blocks.append("restate")
        run_latency = run_baseline and args.latency_rates.lower() != "none"
        if run_latency:
            # One latency block per engine, shuffled with the drain blocks; each gets its own fresh store.
            blocks += [f"{b}-latency" for b in ("bifrost", "bifrost-server", "external", "dbos", "restate") if b in blocks]
            env.update({"BENCH_HOSTED_MODES": args.bifrost_latency_modes, "BENCH_LATENCY_RATES": args.latency_rates, "BENCH_LATENCY_SECONDS": args.latency_seconds, "BENCH_LATENCY_DIR": str(out / "latency")})

        if run_bifrost_suite_a:
            blocks.append("bifrost-suite-a")
        if run_bifrost_server_suite_a:
            blocks.append("bifrost-server-suite-a")
        if run_dbos_suite_a:
            blocks.append("dbos-suite-a")
        if run_restate_suite_a:
            blocks.append("restate-suite-a")
        if run_inngest_suite_a:
            blocks.extend(SUITE_A_INNGEST_MODES)

        if run_bifrost_suite_b:
            blocks.append("bifrost-suite-b")
        if run_bifrost_wolverine_suite_b:
            blocks.append("bifrost-wolverine-suite-b")
        if run_bifrost_server_suite_b:
            blocks.append("bifrost-server-suite-b")
        if run_dbos_suite_b:
            blocks.append("dbos-suite-b")
        if run_restate_suite_b:
            blocks.append("restate-suite-b")
        if run_inngest_suite_b:
            blocks.extend(SUITE_B_INNGEST_MODES)

        if run_bifrost_suite_c:
            blocks.append("bifrost-suite-c")
        if run_bifrost_server_suite_c:
            blocks.append("bifrost-server-suite-c")
        if run_dbos_suite_c:
            blocks.append("dbos-suite-c")
        if run_restate_suite_c:
            blocks.append("restate-suite-c")
        if run_inngest_suite_c:
            blocks.extend(SUITE_C_INNGEST_MODES)

        if run_bifrost_suite_d:
            blocks.append("bifrost-suite-d")

        for rnd in range(1, args.repeats + 1):
            order = blocks[:]
            rng.shuffle(order)
            if rnd < args.resume_from_round:
                round_log.append({"round": rnd, "order": order, "kept_from_interrupted_session": True})
                continue
            for stale in block_samples(out, rnd):
                stale.unlink()
            round_log.append({"round": rnd, "order": order, "started_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"), "failed_blocks": []})
            print(f"=== round {rnd}/{args.repeats}: {' -> '.join(order)}", flush=True)
            env["BENCH_ROUND"] = str(rnd)
            for block in order:
                if args.block_cooldown_seconds > 0:
                    time.sleep(args.block_cooldown_seconds)
                prior = block_samples(out, rnd)
                before = time.time() - time.monotonic()
                try:
                    if block == "restate-latency":
                        subprocess.run(
                            [*pin, dotnet, str(external_dll), "--restate", args.engine, RESTATE_IMAGE, LATENCY_RESTATE_MODES, "64", str(out / f"restate-latency.r{rnd}.csv"), "1", args.store_cpus],
                            check=True,
                            env=env,
                        )
                        continue
                    if block == "restate":
                        subprocess.run(
                            [*pin, dotnet, str(external_dll), "--restate", args.engine, RESTATE_IMAGE, args.restate_modes, args.depths, str(out / f"restate.r{rnd}.csv"), "1", args.store_cpus],
                            check=True,
                            env=env,
                        )
                        continue
                    if block == "restate-suite-a":
                        subprocess.run(
                            [*pin, dotnet, str(external_dll), "--restate", args.engine, RESTATE_IMAGE, SUITE_A_RESTATE_MODES, args.suite_depths, str(out / f"restate-suite-a.r{rnd}.csv"), "1", args.store_cpus],
                            check=True,
                            env=env,
                        )
                        continue
                    if block == "restate-suite-b":
                        subprocess.run(
                            [*pin, dotnet, str(external_dll), "--restate", args.engine, RESTATE_IMAGE, SUITE_B_RESTATE_MODES, args.suite_depths, str(out / f"restate-suite-b.r{rnd}.csv"), "1", args.store_cpus],
                            check=True,
                            env=env,
                        )
                        continue
                    if block == "restate-suite-c":
                        subprocess.run(
                            [*pin, dotnet, str(external_dll), "--restate", args.engine, RESTATE_IMAGE, SUITE_C_RESTATE_MODES, args.suite_depths, str(out / f"restate-suite-c.r{rnd}.csv"), "1", args.store_cpus],
                            check=True,
                            env=env,
                        )
                        continue
                    pg = Postgres(args.engine, args.store_cpus, out, args.wal_segment_mb, args.warm_wal)
                    try:
                        if block == "bifrost":
                            subprocess.run(
                                [*pin, dotnet, str(bifrost_dll), pg.conn, args.bifrost_modes, args.bifrost_policies, args.depths, str(out / f"bifrost.r{rnd}.csv"), "1"],
                                check=True,
                                env=env,
                            )
                        elif block == "bifrost-workflow":
                            subprocess.run(
                                [*pin, dotnet, str(bifrost_workflow_dll), pg.conn, args.bifrost_workflow_depths, str(out / f"bifrost-workflow.r{rnd}.csv")],
                                check=True,
                                env=env,
                            )
                        elif block == "bifrost-suite-a":
                            subprocess.run(
                                [*pin, dotnet, str(bifrost_workflow_dll), pg.conn, "--mode", "suite-a", args.suite_depths, str(out / f"bifrost-suite-a.r{rnd}.csv")],
                                check=True,
                                env=env,
                            )
                        elif block == "bifrost-suite-b":
                            subprocess.run(
                                [*pin, dotnet, str(bifrost_workflow_dll), pg.conn, "--mode", "suite-b", args.suite_depths, str(out / f"bifrost-suite-b.r{rnd}.csv")],
                                check=True,
                                env=env,
                            )
                        elif block == "bifrost-suite-c":
                            subprocess.run(
                                [*pin, dotnet, str(bifrost_workflow_dll), pg.conn, "--mode", "suite-c", args.suite_depths, str(out / f"bifrost-suite-c.r{rnd}.csv")],
                                check=True,
                                env=env,
                            )
                        elif block == "bifrost-suite-d":
                            subprocess.run(
                                [*pin, dotnet, str(bifrost_subsystems_dll), pg.conn, "--mode", "suite-d", "--depths", args.suite_depths, "--out", str(out / f"bifrost-suite-d.r{rnd}.csv")],
                                check=True,
                                env=env,
                            )
                        elif block == "bifrost-wolverine-suite-b":
                            subprocess.run(
                                [*pin, dotnet, str(bifrost_wolverine_dll), pg.conn, args.suite_depths, str(out / f"bifrost-wolverine-suite-b.r{rnd}.csv")],
                                check=True,
                                env=env,
                            )
                        elif block in ("bifrost-server", "bifrost-server-keyed"):
                            server_mode = "keyed" if block.endswith("-keyed") else "drain"
                            subprocess.run(
                                [*pin, dotnet, str(bifrost_server_dll), pg.conn, server_mode, args.depths, str(out / f"{block}.r{rnd}.csv")],
                                check=True,
                                env=env,
                            )
                            if server_mode == "keyed":
                                verify_keyed_server_output(out / f"{block}.r{rnd}.csv")
                        elif block == "bifrost-server-workflow":
                            subprocess.run(
                                [*pin, dotnet, str(bifrost_server_dll), pg.conn, "workflow", args.bifrost_server_workflow_depths, str(out / f"bifrost-server-workflow.r{rnd}.csv")],
                                check=True,
                                env=env,
                            )
                        elif block in portable_arm_blocks:
                            subprocess.run(
                                [*pin, dotnet, str(bifrost_server_dll), pg.conn, block.removeprefix("bifrost-server-"), args.bifrost_server_workflow_depths, str(out / f"{block}.r{rnd}.csv")],
                                check=True,
                                env=env,
                            )
                        elif block == "bifrost-server-suite-a":
                            subprocess.run(
                                [*pin, dotnet, str(bifrost_server_dll), pg.conn, "suite-a", args.suite_depths, str(out / f"bifrost-server-suite-a.r{rnd}.csv")],
                                check=True,
                                env=env,
                            )
                        elif block == "bifrost-server-suite-b":
                            subprocess.run(
                                [*pin, dotnet, str(bifrost_server_dll), pg.conn, "suite-b", args.suite_depths, str(out / f"bifrost-server-suite-b.r{rnd}.csv")],
                                check=True,
                                env=env,
                            )
                        elif block == "bifrost-server-suite-c":
                            subprocess.run(
                                [*pin, dotnet, str(bifrost_server_dll), pg.conn, "suite-c", args.suite_depths, str(out / f"bifrost-server-suite-c.r{rnd}.csv")],
                                check=True,
                                env=env,
                            )
                        elif block == "bifrost-server-latency":
                            subprocess.run(
                                [*pin, dotnet, str(bifrost_server_dll), pg.conn, "latency", "64", str(out / f"bifrost-server-latency.r{rnd}.csv")],
                                check=True,
                                env=env,
                            )
                        elif block == "external":
                            subprocess.run(
                                [*pin, dotnet, str(external_dll), pg.conn, args.external_modes, args.depths, str(out / f"external.r{rnd}.csv")],
                                check=True,
                                env=env,
                            )
                        elif block in inngest_modes or block in SUITE_A_INNGEST_MODES or block in SUITE_B_INNGEST_MODES or block in SUITE_C_INNGEST_MODES:
                            run_inngest(args, pg, block, pin, out / f"{block}.r{rnd}.csv", rnd)
                        elif block == "dbos":
                            # DBOS runs as a Go process (no official .NET SDK); fresh database per cell.
                            subprocess.run([*pin, str(dbos_bin), pg.url, args.dbos_modes, args.depths, str(out / f"dbos.r{rnd}.csv")], check=True, env=env)
                        elif block == "dbos-suite-a":
                            subprocess.run([*pin, str(dbos_bin), pg.url, SUITE_A_DBOS_MODES, args.suite_depths, str(out / f"dbos-suite-a.r{rnd}.csv")], check=True, env=env)
                        elif block == "dbos-suite-b":
                            subprocess.run([*pin, str(dbos_bin), pg.url, SUITE_B_DBOS_MODES, args.suite_depths, str(out / f"dbos-suite-b.r{rnd}.csv")], check=True, env=env)
                        elif block == "dbos-suite-c":
                            subprocess.run([*pin, str(dbos_bin), pg.url, SUITE_C_DBOS_MODES, args.suite_depths, str(out / f"dbos-suite-c.r{rnd}.csv")], check=True, env=env)
                        elif block == "warp":
                            run_warp_round(pg, dotnet, warp_dir, out, args.depths, rnd, pin, env)
                        elif block == "bifrost-latency":
                            subprocess.run(
                                [*pin, dotnet, str(bifrost_dll), pg.conn, "latency", LATENCY_BIFROST_POLICIES, "64", str(out / f"bifrost-latency.r{rnd}.csv"), "1"],
                                check=True,
                                env=env,
                            )
                        elif block == "external-latency":
                            subprocess.run(
                                [*pin, dotnet, str(external_dll), pg.conn, LATENCY_EXTERNAL_MODES, "64", str(out / f"external-latency.r{rnd}.csv")],
                                check=True,
                                env=env,
                            )
                        elif block == "dbos-latency":
                            subprocess.run([*pin, str(dbos_bin), pg.url, LATENCY_DBOS_MODES, "64", str(out / f"dbos-latency.r{rnd}.csv")], check=True, env=env)
                    finally:
                        pg.close()
                except subprocess.CalledProcessError as error:
                    # One failed block costs its own cells, not the session; the round log records it.
                    print(f"block {block} failed in round {rnd} with exit code {error.returncode}", flush=True)
                    round_log[-1]["failed_blocks"].append(block)
                finally:
                    check_block_clock(out, rnd, block, before, prior)

    merge_rounds(out, "bifrost", args.repeats)
    merge_rounds(out, "bifrost-workflow", args.repeats)
    merge_rounds(out, "bifrost-server", args.repeats)
    merge_rounds(out, "bifrost-server-keyed", args.repeats)
    merge_rounds(out, "bifrost-server-workflow", args.repeats)
    for arm in PORTABLE_SERVER_ARMS:
        merge_rounds(out, f"bifrost-server-{arm}", args.repeats)
    merge_rounds(out, "external", args.repeats)
    for mode in inngest_modes:
        if mode != "inngest-latency":
            merge_rounds(out, mode, args.repeats)
    merge_rounds(out, "dbos", args.repeats)
    merge_rounds(out, "restate", args.repeats)
    for suite_block in (
        "bifrost-suite-a",
        "bifrost-server-suite-a",
        "dbos-suite-a",
        "restate-suite-a",
        *SUITE_A_INNGEST_MODES,
        "bifrost-suite-b",
        "bifrost-wolverine-suite-b",
        "bifrost-server-suite-b",
        "dbos-suite-b",
        "restate-suite-b",
        *SUITE_B_INNGEST_MODES,
        "bifrost-suite-c",
        "bifrost-server-suite-c",
        "dbos-suite-c",
        "restate-suite-c",
        *SUITE_C_INNGEST_MODES,
        "bifrost-suite-d",
    ):
        merge_rounds(out, suite_block, args.repeats)
    finish_host_json(out, round_log)
    write_unified_csv(out)
    write_summary_csv(out)
    write_latency_csv(out)
    write_suite_summary_for_session(out)


def parse_cpuset(spec: str) -> set[int]:
    cpus: set[int] = set()
    for part in spec.split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            lo, hi = part.split("-", 1)
            cpus.update(range(int(lo), int(hi) + 1))
        else:
            cpus.add(int(part))
    return cpus


def wal_sync_count(pg: "Postgres") -> int:
    """Cumulative WAL fsyncs across PostgreSQL 16-17 (pg_stat_wal.wal_sync) and 18+ (pg_stat_io)."""
    ver_num = int(pg.psql("SELECT current_setting('server_version_num')::int").strip())
    if ver_num >= 180000:
        return int(pg.psql("SELECT coalesce(sum(fsyncs), 0)::bigint FROM pg_stat_io WHERE object = 'wal'").strip())
    return int(pg.psql("SELECT wal_sync::bigint FROM pg_stat_wal").strip())


def store_cpu_ns(pg: "Postgres") -> int:
    """The PostgreSQL container's CPU in nanoseconds, or -1 when its cgroup counter cannot be read."""
    text = pg.psql(STORE_CPU_SQL)
    for line in text.splitlines():
        if line.startswith("usage_usec "):
            return int(line.split()[1]) * 1000
    try:
        return int(text.strip())
    except ValueError:
        return -1


def run_warp_round(pg: Postgres, dotnet: str, warp_dir: Path, out: Path, depths_csv: str, rnd: int, pin: list[str], env: dict[str, str]) -> None:
    """Runs upstream Warp.Comparison at 4 workers, at its README benchmark's 10 workers, and at its default worker count."""
    warp_out = out / "warp"
    warp_out.mkdir(exist_ok=True)
    depths = [int(x) for x in depths_csv.split(",") if x.strip()]
    for arm in WARP_ENGINES:
        for workers in WARP_WORKERS:
            for size in depths:
                label = "default" if workers == "default" else f"w{workers}"
                db_name = f"cmp_{arm.replace('-', '_')}_{label}_{size}"
                pg.psql(f"DROP DATABASE IF EXISTS {db_name}")
                pg.psql(f"CREATE DATABASE {db_name}")
                cmd = [
                    *pin,
                    dotnet,
                    str(warp_dir / WARP_DLL),
                    "run",
                    f"--engine={arm}",
                    "--job=noop",
                    f"--jobs={size}",
                    "--servers=1",
                    f"--conn={pg.conn};Database={db_name}",
                    f"--out={warp_out / f'{arm}_{label}_{size}_r{rnd}.json'}",
                ]
                if workers != "default":
                    cmd.insert(-2, f"--workers={workers}")
                pg.psql("CHECKPOINT")
                # Warp.Comparison reports its own counters but not WAL fsyncs, so read them around the whole process;
                # the count includes Warp's own seeding, a handful of transactions.
                # Store CPU is read the same way, so it is an upper bound that includes Warp's seeding. Worker CPU is
                # left out: around the whole process it is mostly .NET start-up.
                syncs_before = wal_sync_count(pg)
                store_before = store_cpu_ns(pg)
                subprocess.run(cmd, check=True, env=env)
                store_after = store_cpu_ns(pg)
                syncs = wal_sync_count(pg) - syncs_before
                (warp_out / f"{arm}_{label}_{size}_r{rnd}.syncs").write_text(str(syncs), encoding="utf-8")
                store = store_after - store_before if store_before >= 0 and store_after >= 0 else -1
                (warp_out / f"{arm}_{label}_{size}_r{rnd}.cpu").write_text(str(store), encoding="utf-8")
                pg.psql(f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname='{db_name}' AND pid <> pg_backend_pid()")
                pg.psql(f"DROP DATABASE IF EXISTS {db_name}")


def merge_rounds(out: Path, name: str, repeats: int) -> None:
    """Concatenates per-round CSVs into <name>.csv with a 'run' column naming the round."""
    rows: list[dict[str, str]] = []
    header: list[str] | None = None
    for rnd in range(1, repeats + 1):
        part = out / f"{name}.r{rnd}.csv"
        if not part.exists():
            continue
        with part.open(encoding="utf-8") as f:
            reader = csv.DictReader(f)
            if header is None:
                header = [c for c in reader.fieldnames or [] if c != "run"] + ["run"]
            for r in reader:
                r["run"] = str(rnd)
                rows.append(r)
    if header is None:
        return
    with (out / f"{name}.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=header)
        w.writeheader()
        w.writerows(rows)


def median_of(values: list[float]) -> float:
    return statistics.median(values)


def write_summary_csv(out: Path) -> None:
    """Collapse rounds into one row per cell: median drain rate, its range, and the median of each counter."""
    unified = out / "unified.csv"
    if not unified.exists():
        return
    groups: dict[tuple[str, str, str, str], list[dict[str, str]]] = {}
    with unified.open(encoding="utf-8") as f:
        for r in csv.DictReader(f):
            groups.setdefault((r["family"], r["arm"], r["mode"], r["jobs"]), []).append(r)
    counters = [
        "event_per_s",
        "commits_per_job",
        "wal_syncs_per_job",
        "stmts_per_job",
        "wal_b_per_job",
        "db_ms_per_job",
        "store_cpu_ms_per_job",
        "worker_cpu_ms_per_job",
        "first_handler_s",
    ]
    fieldnames = [
        "family",
        "arm",
        "mode",
        "jobs",
        "inflight",
        "workers",
        "prefetch",
        "pool_capacity",
        "observed_peak_max",
        "runs",
        "drain_per_s_median",
        "drain_per_s_min",
        "drain_per_s_max",
        "spread",
        "bimodal",
        "drain_s_median",
        "completed_workflows_per_s_median",
        "completed_workflows_per_s_min",
        "completed_workflows_per_s_max",
        "steps_per_s_median",
        *(f"{c}_median" for c in counters),
    ]
    summary_rows: list[dict[str, object]] = []
    with (out / "summary.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        for (family, arm, mode, jobs), runs in groups.items():
            rates = sorted(int(jobs) / float(r["drain_s"]) for r in runs)
            # Historical embedded runs only checked step outcomes. Never promote them
            # to verified workflow completions, even when mixed with newer rounds.
            completed = [r.get("completed_workflows") for r in runs]
            dispatches = WORKFLOW_DISPATCHES.get(arm)
            if any(completed) and (dispatches is None or any(not count or int(count) != int(jobs) for count in completed)):
                raise ValueError(f"{arm} at depth {jobs}: inconsistent workflow completion counts {completed}")
            if dispatches is None:
                dispatches = WORKFLOW_STEPS if "workflow" in arm or mode == "workflow" else 1
            configuration = {}
            for field in ("inflight", "workers", "prefetch", "pool_capacity"):
                values = {r.get(field, "") for r in runs}
                if len(values) != 1:
                    raise ValueError(f"{arm}/{mode}: mixed {field} settings {values}")
                configuration[field] = values.pop()
            row: dict[str, object] = {
                "family": family,
                "arm": arm,
                "mode": mode,
                "jobs": jobs,
                **configuration,
                "observed_peak_max": max((int(r["observed_peak"]) for r in runs if r.get("observed_peak")), default=""),
                "runs": len(runs),
                "drain_per_s_median": f"{median_of(rates):.1f}",
                "drain_per_s_min": f"{rates[0]:.1f}",
                "drain_per_s_max": f"{rates[-1]:.1f}",
                "spread": f"{rates[-1] / rates[0]:.2f}",
                # A cell whose fastest run is 1.5x its slowest has two regimes, not noise around one value.
                "bimodal": "yes" if rates[-1] / rates[0] >= 1.5 else "",
                "drain_s_median": f"{median_of([float(r['drain_s']) for r in runs]):.4f}",
                "completed_workflows_per_s_median": f"{median_of(rates):.1f}" if all(completed) else "",
                "completed_workflows_per_s_min": f"{rates[0]:.1f}" if all(completed) else "",
                "completed_workflows_per_s_max": f"{rates[-1]:.1f}" if all(completed) else "",
                "steps_per_s_median": f"{median_of(rates) * dispatches:.1f}",
            }
            for c in counters:
                vals = [float(r[c]) for r in runs if r.get(c) not in (None, "")]
                row[f"{c}_median"] = f"{median_of(vals):.4f}" if vals else ""
            w.writerow(row)
            summary_rows.append(row)
    verify_cross_sdk_work_equivalence(summary_rows)


def percentile(sorted_values: list[float], q: float) -> float:
    """Nearest-rank percentile of an ascending list."""
    return sorted_values[min(len(sorted_values) - 1, max(0, math.ceil(q * len(sorted_values)) - 1))]


def latency_cell(path: Path, rate: int) -> dict[str, object]:
    """Percentiles of one latency cell's per-job file, its achieved completion rate, and whether it kept up."""
    with path.open(encoding="utf-8") as stream:
        rows = list(csv.DictReader(stream))
    complete = [(int(r["job"]), float(r["complete_ms"])) for r in rows if r["complete_ms"]]
    if not complete:
        raise ValueError(f"{path}: no durable completions")
    handler = sorted(float(r["handler_ms"]) for r in rows if r["handler_ms"])
    lat = sorted(v for _, v in complete)
    # Completion instants relative to the producer start: due time plus latency.
    done_at = sorted(i / rate + v / 1000.0 for i, v in complete)
    achieved = (len(done_at) - 1) / (done_at[-1] - done_at[0]) if len(done_at) > 1 and done_at[-1] > done_at[0] else 0.0
    tenth = max(1, len(complete) // 10)
    first = sorted(v for _, v in complete[:tenth])
    last = sorted(v for _, v in complete[-tenth:])
    # Saturated: the engine finished slower than jobs arrived, or its queue kept growing through the window.
    saturated = len(complete) < len(rows) or achieved < 0.95 * rate or percentile(last, 0.5) > 2 * percentile(first, 0.5) + 50
    cell: dict[str, object] = {"jobs": len(rows), "completed": len(complete), "achieved_per_s": achieved, "saturated": saturated}
    for name, q in (("p50", 0.5), ("p90", 0.9), ("p99", 0.99), ("p999", 0.999)):
        cell[f"complete_{name}_ms"] = percentile(lat, q)
        cell[f"handler_{name}_ms"] = percentile(handler, q) if handler else None
    cell["complete_max_ms"] = lat[-1]
    return cell


def write_latency_csv(out: Path) -> None:
    """latency.csv: one row per latency cell and round; latency-summary.csv: the median of each figure across rounds."""
    files = sorted((out / "latency").glob("*.csv")) if (out / "latency").exists() else []
    if not files:
        return
    cells: dict[tuple[str, str, int], list[dict[str, object]]] = {}
    per_round = []
    for p in files:
        family, arm, rate, rnd = p.stem.split("__")
        cell = latency_cell(p, int(rate))
        cells.setdefault((family, arm, int(rate)), []).append(cell)
        per_round.append({"family": family, "arm": arm, "offered_per_s": rate, "run": rnd.lstrip("r"), **cell})
    figures = ["achieved_per_s", "complete_p50_ms", "complete_p90_ms", "complete_p99_ms", "complete_p999_ms", "complete_max_ms", "handler_p50_ms", "handler_p90_ms", "handler_p99_ms", "handler_p999_ms"]
    with (out / "latency.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["family", "arm", "offered_per_s", "run", "jobs", "completed", "saturated", *figures])
        w.writeheader()
        for r in per_round:
            w.writerow({k: (f"{v:.3f}" if isinstance(v, float) else v) for k, v in r.items()})
    with (out / "latency-summary.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["family", "arm", "offered_per_s", "runs", "saturated_runs", "complete_p99_ms_worst", *(f"{c}_median" for c in figures)])
        w.writeheader()
        for (family, arm, rate), runs in sorted(cells.items(), key=lambda kv: (kv[0][2], kv[0][0], kv[0][1])):
            row: dict[str, object] = {"family": family, "arm": arm, "offered_per_s": rate, "runs": len(runs), "saturated_runs": sum(1 for r in runs if r["saturated"])}
            row["complete_p99_ms_worst"] = f"{max(r['complete_p99_ms'] for r in runs):.3f}"
            for c in figures:
                vals = [float(r[c]) for r in runs if r[c] is not None]
                row[f"{c}_median"] = f"{median_of(vals):.3f}" if vals else ""
            w.writerow(row)


def write_unified_csv(out: Path) -> None:
    unified = out / "unified.csv"
    fieldnames = [
        "family",
        "arm",
        "mode",
        "jobs",
        "inflight",
        "workers",
        "prefetch",
        "pool_capacity",
        "observed_peak",
        "drain_s",
        "drain_per_s",
        "event_per_s",
        "commits_per_job",
        "wal_syncs_per_job",
        "stmts_per_job",
        "wal_b_per_job",
        "db_ms_per_job",
        "store_cpu_ms_per_job",
        "worker_cpu_ms_per_job",
        "first_handler_s",
        "run",
        "completed_workflows",
    ]
    rows: list[dict[str, object]] = []
    bifrost_csv = out / "bifrost.csv"
    if bifrost_csv.exists():
        with bifrost_csv.open(encoding="utf-8") as f:
            for r in csv.DictReader(f):
                rows.append(
                    {
                        "family": "Bifrost",
                        "arm": f"Bifrost {r['policy']}",
                        **{key: r.get(key, "") for key in ("workers", "prefetch", "pool_capacity", "observed_peak")},
                        "mode": r["mode"],
                        "jobs": r["jobs"],
                        "inflight": r.get("inflight") or inflight_limit("Bifrost", r["policy"], r["mode"]),
                        "drain_s": r["drain_s"],
                        "drain_per_s": r["drain_per_s"],
                        "event_per_s": r["event_per_s"],
                        "commits_per_job": r["commits_per_job"],
                        "wal_syncs_per_job": r.get("wal_syncs_per_job", ""),
                        "stmts_per_job": r["stmts_per_job"],
                        "wal_b_per_job": r["wal_b_per_job"],
                        "db_ms_per_job": r["db_ms_per_job"],
                        "store_cpu_ms_per_job": r.get("store_cpu_ms_per_job", ""),
                        "worker_cpu_ms_per_job": r.get("worker_cpu_ms_per_job", ""),
                        "first_handler_s": r.get("first_handler_s", ""),
                        "run": r.get("run", "1"),
                    }
                )
    for ext_path in (
        out / "bifrost-workflow.csv",
        out / "bifrost-server.csv",
        out / "bifrost-server-keyed.csv",
        out / "bifrost-server-workflow.csv",
        *(out / f"bifrost-server-{arm}.csv" for arm in PORTABLE_SERVER_ARMS),
        out / "external.csv",
        out / "restate.csv",
        out / "dbos.csv",
        out / "inngest-live.csv",
        out / "inngest-workflow.csv",
    ):
        if ext_path.exists():
            with ext_path.open(encoding="utf-8") as f:
                for r in csv.DictReader(f):
                    if r["engine"].startswith("Bifrost-server"):
                        family = "BifrostServer"
                    elif r["engine"].startswith("Bifrost"):
                        family = "Bifrost"
                    elif r["engine"].startswith("Hangfire"):
                        family = "Hangfire"
                    elif r["engine"].startswith("Restate"):
                        family = "Restate"
                    elif r["engine"].startswith("Inngest"):
                        family = "Inngest"
                    elif r["engine"].startswith("DBOS"):
                        family = "DBOS"
                    else:
                        family = "TickerQ"
                    rows.append(
                        {
                            "family": family,
                            "arm": r["mode"],
                            "mode": r["engine"],
                            "jobs": r["jobs"],
                            "inflight": inflight_limit(family, r["mode"], r["engine"]),
                            "drain_s": r["drain_s"],
                            "drain_per_s": r["drain_per_s"],
                            "event_per_s": r["handler_per_s"],
                            "commits_per_job": r["commits_per_job"],
                            "wal_syncs_per_job": r.get("wal_syncs_per_job", ""),
                            "stmts_per_job": r["stmts_per_job"],
                            "wal_b_per_job": r["wal_b_per_job"],
                            "db_ms_per_job": r["db_ms_per_job"],
                            "store_cpu_ms_per_job": r.get("store_cpu_ms_per_job", ""),
                            "worker_cpu_ms_per_job": r.get("worker_cpu_ms_per_job", ""),
                            "first_handler_s": "",
                            "run": r.get("run", "1"),
                            "completed_workflows": r.get("completed_workflows", ""),
                        }
                    )
    warp_dir = out / "warp"
    if warp_dir.exists():
        for p in sorted(warp_dir.glob("*.json")):
            d = json.loads(p.read_text(encoding="utf-8"))
            stem = p.stem
            engine, workers, _size, rnd = stem.rsplit("_", 3)
            drain_rate = d["jobs"] / d["drainSeconds"]
            store_cpu = ""
            if p.with_suffix(".cpu").exists():
                store_ns = int(p.with_suffix(".cpu").read_text())
                store_cpu = f"{store_ns / 1e6 / d['jobs']:.4f}" if store_ns >= 0 else ""
            rows.append(
                {
                    "family": "Warp",
                    "arm": f"{engine}-{workers}",
                    "mode": workers,
                    "jobs": d["jobs"],
                    "inflight": inflight_limit("Warp", engine, workers),
                    "drain_s": f"{d['drainSeconds']:.4f}",
                    "drain_per_s": f"{drain_rate:.1f}",
                    "event_per_s": f"{d['jobsPerSecondFirstToLast']:.1f}",
                    "commits_per_job": f"{d['commitsPerJob']:.4f}",
                    "wal_syncs_per_job": f"{int(p.with_suffix('.syncs').read_text()) / d['jobs']:.4f}" if p.with_suffix(".syncs").exists() else "",
                    "stmts_per_job": f"{d['statementsPerJob']:.3f}",
                    "wal_b_per_job": f"{d['walBytesPerJob']:.1f}",
                    "db_ms_per_job": f"{d['dbMsPerJob']:.3f}",
                    "store_cpu_ms_per_job": store_cpu,
                    "worker_cpu_ms_per_job": "",
                    "first_handler_s": "",
                    "run": rnd.lstrip("r"),
                }
            )
    with unified.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)


def _detect_pg_major(out: Path, host: dict[str, object]) -> str:
    pg_txt = out / "postgres.txt"
    if pg_txt.exists():
        first_line = pg_txt.read_text(encoding="utf-8").splitlines()[0] if pg_txt.read_text(encoding="utf-8").splitlines() else ""
        parts = first_line.split()
        if len(parts) >= 2 and parts[0] == "PostgreSQL":
            return parts[1].split(".")[0]
    image = str(host.get("pg_image") or POSTGRES_IMAGE)
    if ":" in image:
        tag = image.rsplit(":", 1)[1]
        major = tag.split("-", 1)[0].split(".", 1)[0].removeprefix("pg")
        if major.isdigit():
            return major
    return "16"


def write_suite_summary_for_session(out: Path) -> None:
    """Write DR-1 suite-summary.csv when any Suite A-D merged CSV exists in the session directory."""
    suite_files = [
        out / "bifrost-suite-a.csv",
        out / "bifrost-server-suite-a.csv",
        out / "dbos-suite-a.csv",
        out / "restate-suite-a.csv",
        *(out / f"{mode}.csv" for mode in SUITE_A_INNGEST_MODES),
        out / "bifrost-suite-b.csv",
        out / "bifrost-wolverine-suite-b.csv",
        out / "bifrost-server-suite-b.csv",
        out / "dbos-suite-b.csv",
        out / "restate-suite-b.csv",
        *(out / f"{mode}.csv" for mode in SUITE_B_INNGEST_MODES),
        out / "bifrost-suite-c.csv",
        out / "bifrost-server-suite-c.csv",
        out / "dbos-suite-c.csv",
        out / "restate-suite-c.csv",
        *(out / f"{mode}.csv" for mode in SUITE_C_INNGEST_MODES),
        out / "bifrost-suite-d.csv",
    ]
    raw_rows: list[dict[str, object]] = []
    for path in suite_files:
        if not path.exists():
            continue
        with path.open(encoding="utf-8") as stream:
            for row in csv.DictReader(stream):
                raw_rows.append(dict(row))
    if not raw_rows:
        return
    host_path = out / "host.json"
    host = json.loads(host_path.read_text(encoding="utf-8")) if host_path.exists() else {}
    pg_major = _detect_pg_major(out, host)
    preflight = host.get("parity_preflight") if isinstance(host, dict) else None
    suite_schema.write_suite_summary_csv(out / "suite-summary.csv", raw_rows, pg_major, preflight)


if __name__ == "__main__":
    main()
