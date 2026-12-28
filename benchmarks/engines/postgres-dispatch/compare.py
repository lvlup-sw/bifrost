#!/usr/bin/env python3
"""Run matched durable dispatch and workflow benchmarks across Bifrost, Warp, TickerQ, Hangfire, Restate, DBOS and Inngest.

Every engine runs the same number of interleaved rounds in one session. Each odd round shuffles the engine order and the
round after it runs the reverse, gives every PostgreSQL engine a fresh PostgreSQL container, and pins the store
(PostgreSQL or Restate) and the worker processes to disjoint CPU sets. summary.csv reports the median of each cell with
its range.

Suites A to D follow CONTRACT.md: matrix.json names their arms, profile.json holds their settings, and suite_schema.py
checks each row. Exit code 3 means that at least one block failed; host.json names it. Exit code 4 means that no block
failed, but that a standard session of the suites cannot qualify because of its host.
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
import signal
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
VECTOR_IMAGE = "docker.io/pgvector/pgvector:pg16"
RABBITMQ_IMAGE = "docker.io/library/rabbitmq:4-alpine"
STORE_DATA_DIR: Path | None = None
# Every container of a run has the label bifrost-bench=SESSION, so a killed driver leaves nothing behind.
SESSION = secrets.token_hex(6)
# How the containers of the round were held on their CPUs.
PIN_MODES: set[str] = set()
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
VALID_SUITES = ("baseline", *suite_schema.SUITES, "all")
# The stores that a suite driver starts itself, or that it gets besides PostgreSQL.
DRIVER_IMAGES = {"external": ("restate",), "wolverine": ("rabbitmq",), "inngest": ("inngest", "redis")}
# An Inngest server repeats a lost step only after its retry interval. These workloads kill a worker, so they get the shortest interval.
WORKER_KILL_ENTRIES = ("crash-takeover", "memo-replay")
# The only variables of the caller that a build or a driver gets. A variable that is not here cannot change a result.
PASSED_VARIABLES = (
    "PATH", "HOME", "USER", "TMPDIR", "XDG_RUNTIME_DIR", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "DBUS_SESSION_BUS_ADDRESS",
    "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "no_proxy", "all_proxy",
    "SSL_CERT_FILE", "SSL_CERT_DIR", "NODE_EXTRA_CA_CERTS", "CURL_CA_BUNDLE", "DOCKER_HOST", "DOCKER_CONFIG", "CONTAINER_HOST",
    "DOTNET_ROOT", "DOTNET_CLI_HOME", "DOTNET_CLI_TELEMETRY_OPTOUT", "DOTNET_NOLOGO", "DOTNET_SKIP_FIRST_TIME_EXPERIENCE", "NUGET_PACKAGES",
    "GOROOT", "GOPATH", "GOCACHE", "GOMODCACHE", "GOPROXY", "GOSUMDB", "GONOSUMDB", "GOPRIVATE", "GOTOOLCHAIN",
)
PASSED_PREFIXES = ("BENCH_", "BIFROST_BENCH_", "npm_config_", "NPM_CONFIG_")
# The passed variables that host.json records. A proxy address can hold a password, so the others stay out.
RECORDED_VARIABLES = ("BENCH_", "BIFROST_BENCH_", "DOTNET_", "GOTOOLCHAIN")
# The directory in OUT that holds the drivers of the session.
DRIVERS = "drivers"
# A host that does not meet these limits at the start of a round cannot give a qualified session.
MIN_CORES = 2
MAX_BUSY_CPUS = 0.5
MAX_FSYNC_RATIO = 1.5
# The time of one load sample. The pause before a block ends with one, and lasts at most MAX_SETTLE_S longer on a busy host.
BUSY_SAMPLE_S = 2.0
MAX_SETTLE_S = 60.0
# The memory of the host beside two full store containers: for the drivers, the engine servers outside a container and the system.
HOST_RESERVE_GB = 8
# What a session needs from the host besides its CPU model, images and disk. A resume refuses another value.
MACHINE = ("dotnet_runtimes", "node", "kernel", "container_runtime", "nproc", "memory_gib")
# The settings of a plain `go build -trimpath`. The gate refuses a driver that was built in another way.
GO_BUILD = {"-buildmode": "exe", "-compiler": "gc", "-trimpath": "true", "GOOS": "linux", "GOAMD64": "v1", "GOARM64": "v8.0"}
GO_BUILD_FREE = ("GOARCH", "CGO_ENABLED", "DefaultGODEBUG", "vcs")
POSTGRES_DATA = "/var/lib/postgresql/data"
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

# The memory limit of each store container of the baseline modes. The suites take theirs from the profile.
BASELINE_MEMORY_GB = 4
# /dev/shm of each store container. The 64 MB of Docker are less than one segment of a parallel VACUUM, query or index build
# of PostgreSQL, so a statement on a large table fails there. Used pages count toward the memory limit.
STORE_SHM = "1g"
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


def driver_environment() -> dict[str, str]:
    """The part of the caller's environment that a build and a driver get."""
    return {k: v for k, v in os.environ.items() if k in PASSED_VARIABLES or k.startswith(PASSED_PREFIXES)}


def run_build(dotnet: str, project: Path, cwd: Path, target: Path, log_path: Path, env: dict[str, str]) -> None:
    """Build PROJECT and copy its output to TARGET."""
    with log_path.open("w", encoding="utf-8") as log:
        subprocess.run(
            [dotnet, "build", str(project), "-c", "Release", "-m:1", "--nologo"],
            cwd=cwd,
            stdout=log,
            stderr=subprocess.STDOUT,
            check=True,
            env=env,
        )
    shutil.copytree((cwd / project).parent / "bin/Release/net10.0", target, symlinks=True)


def go_build_settings(go: str, binary: Path) -> dict[str, str]:
    """The settings that the Go linker recorded in BINARY."""
    lines = capture([go, "version", "-m", str(binary)]).splitlines()
    return dict(line.split("\t", 2)[2].split("=", 1) for line in lines if line.startswith("\tbuild\t"))


def capture(cmd: list[str], cwd: Path | None = None, env: dict[str, str] | None = None) -> str:
    try:
        return subprocess.run(cmd, capture_output=True, text=True, check=False, timeout=120, cwd=cwd, env=env).stdout.strip()
    except (OSError, subprocess.TimeoutExpired):
        return ""


def kill_marked(mark: str) -> None:
    """Kill each process that has MARK in its environment. A driver can start a server or a worker in another process group."""
    wanted = mark.encode() + b"\0"
    for _ in range(500):
        found = []
        for process in Path("/proc").glob("[0-9]*"):
            with contextlib.suppress(OSError):
                # A Podman monitor inherits the environment too, and the removal of its container needs it.
                if wanted in (process / "environ").read_bytes() and (process / "comm").read_text().strip() not in ("conmon", "catatonit"):
                    found.append(int(process.name))
        if not found:
            return
        for pid in found:
            with contextlib.suppress(ProcessLookupError):
                os.kill(pid, signal.SIGKILL)
        time.sleep(0.02)
    raise RuntimeError(f"These processes of a driver stay after SIGKILL: {found}")


def run_driver(cmd: list[str], *, env: dict[str, str], timeout: float | None = None, cwd: Path | None = None, log=None, capture_output: bool = False) -> str:
    """Run a driver in its own process group. No process that it started is left when this returns or raises."""
    token = secrets.token_hex(8)
    stdout = subprocess.PIPE if capture_output else log
    process = subprocess.Popen(cmd, env={**env, "BENCH_DRIVER": token}, cwd=cwd, stdout=stdout, stderr=subprocess.STDOUT if log else None, text=True, start_new_session=True)
    try:
        output, _ = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        # Some Python versions report the time that is left and not the limit.
        raise subprocess.TimeoutExpired(cmd, timeout) from None
    finally:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL)
        process.wait()
        kill_marked(f"BENCH_DRIVER={token}")
    if process.returncode:
        raise subprocess.CalledProcessError(process.returncode, cmd)
    return output or ""


def unwind_on_signals() -> None:
    """End with the clean-up of every driver and container when a terminal closes or another program asks for the end."""
    # nohup ignores SIGHUP, so that the session outlives its terminal.
    caught = [number for number in (signal.SIGTERM, signal.SIGHUP) if signal.getsignal(number) != signal.SIG_IGN]

    def stop(number: int, _: object) -> None:
        # The shell and the kernel can both send SIGHUP, and the second one must not stop the clean-up.
        for each in caught:
            signal.signal(each, signal.SIG_IGN)
        sys.exit(128 + number)

    for number in caught:
        signal.signal(number, stop)


def failure_text(error: Exception) -> str:
    """The reason of a failed block. A driver's command line holds the store password, so it is left out."""
    if isinstance(error, subprocess.CalledProcessError):
        return f"exit code {error.returncode}"
    if isinstance(error, subprocess.TimeoutExpired):
        return f"no result after {error.timeout:g} s"
    return f"{type(error).__name__}: {error}"


def remove_session_containers(engine: str, keep: tuple[str, ...] = ()) -> None:
    for _ in range(20):
        found = subprocess.check_output([engine, "ps", "-aq", "--no-trunc", "--filter", f"label=bifrost-bench={SESSION}"], text=True).split()
        left = [cid for cid in found if cid not in keep]
        # The engine refuses a container that a dead driver's `run --rm` or `rm -f` still removes, so list again.
        if not left or subprocess.run([engine, "rm", "-f", "-v", *left], capture_output=True).returncode == 0:
            return
        time.sleep(0.5)
    raise RuntimeError(f"These containers stay after rm: {', '.join(left)}")


def resolve_image(engine: str, reference: str) -> dict[str, str]:
    """The image as `name@sha256:...`, so that every round and a resumed session run the same bytes."""
    inspect = [engine, "image", "inspect", "--format", "{{.Id}} {{json .RepoDigests}}", reference]
    found = subprocess.run(inspect, capture_output=True, text=True)
    if found.returncode:
        subprocess.run([engine, "pull", "-q", reference], stdout=subprocess.DEVNULL, check=True)
        found = subprocess.run(inspect, capture_output=True, text=True, check=True)
    image_id, digests = found.stdout.split(" ", 1)
    name, _, digest = reference.partition("@")
    if not digest:
        name = name.rsplit(":", 1)[0] if ":" in name.rsplit("/", 1)[-1] else name

        def short(repository: str) -> str:
            return repository.removeprefix("docker.io/").removeprefix("library/")

        digest = next((d.split("@")[1] for d in json.loads(digests) or [] if short(d.split("@")[0]) == short(name)), "")
        if not digest:
            raise RuntimeError(f"{reference} has no registry digest, so its version cannot be recorded")
    return {"reference": reference, "pinned": f"{name}@{digest}", "digest": digest, "id": image_id}


def calibrate_fsync(engine: str, store_cpus: str, out: Path) -> dict[str, object]:
    """Measures synchronous WAL sync latency on the PostgreSQL container data volume via pg_test_fsync."""
    cid, pinned_mode, data_dir = start_store(
        engine,
        store_cpus,
        ["-e", f"PGDATA={POSTGRES_DATA}", "-e", f"POSTGRES_PASSWORD={secrets.token_hex(16)}", POSTGRES_IMAGE, "sleep", "120"],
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


def session_directory(kind: str) -> Path:
    """A new directory on the store disk. Its name holds the session, so that a resume finds what a killed run left."""
    return Path(tempfile.mkdtemp(prefix=f"{kind}-{SESSION}-", dir=STORE_DATA_DIR))


def remove_session_directories(engine: str) -> None:
    """Remove the directories of this session only. Other sessions can share the store disk."""
    if STORE_DATA_DIR is not None:
        for kind in ("store", "driver"):
            for directory in sorted(STORE_DATA_DIR.glob(f"{kind}-{SESSION}-*")):
                remove_store_mount(engine, directory)


def start_store(engine: str, cpus: str, args: list[str], destination: str = POSTGRES_DATA, memory_gb: int = BASELINE_MEMORY_GB) -> tuple[str, str, Path | None]:
    """Place calibration and each store instance on separate, fresh directories on the selected disk."""
    directory = None
    mount = []
    if STORE_DATA_DIR is not None:
        directory = session_directory("store")
        mount = ["-v", f"{directory}:{destination}:Z"]
        if engine == "docker" and os.getuid() != 0:
            mount += ["--user", f"{os.getuid()}:{os.getgid()}"]
    try:
        cid, mode = start_pinned_container(engine, cpus, args, mount, memory_gb)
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
        try:
            shutil.rmtree(directory)
        except PermissionError:
            # A driver's container that runs as root leaves files that only root can delete.
            subprocess.run([engine, "run", "--rm", "--user", "0", "--entrypoint", "rm", "-v", f"{directory.parent}:/stores", POSTGRES_IMAGE,
                            "-rf", "--", f"/stores/{directory.name}"], check=True)


def stop_store(engine: str, cid: str, directory: Path | None) -> None:
    subprocess.run([engine, "rm", "-f", "-v", cid], stdout=subprocess.DEVNULL, check=True)
    remove_store_mount(engine, directory)


def start_pinned_container(engine: str, store_cpus: str, tail_args: list[str], extra_run_args: list[str] | None = None, memory_gb: int = BASELINE_MEMORY_GB) -> tuple[str, str]:
    """Starts a container pinned to store_cpus via cgroup cpuset or host taskset when rootless cpuset is undelegated."""
    probe_name = f"bifrost-bench-store-{secrets.token_hex(6)}"
    # Without --memory-swap, Docker gives a container as much swap as memory.
    base = [engine, "run", "-d", f"--memory={memory_gb}g", f"--memory-swap={memory_gb}g", f"--shm-size={STORE_SHM}", "--label", f"bifrost-bench={SESSION}", *(extra_run_args or [])]
    probe = subprocess.run([*base, "--name", probe_name, f"--cpuset-cpus={store_cpus}", *tail_args], capture_output=True, text=True)
    if probe.returncode == 0:
        PIN_MODES.add("cgroup-cpuset")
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
    PIN_MODES.add("host-taskset+cpus-quota")
    return cid, "host-taskset+cpus-quota"


def fsync_usecs(directory: Path, seconds: float = 1.0) -> float:
    """The median time of one 8 kB write with fdatasync, in microseconds."""
    samples = []
    with tempfile.NamedTemporaryFile(dir=directory, prefix="fsync-", buffering=0) as stream:
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            stream.seek(0)
            before = time.perf_counter()
            stream.write(bytes(8192))
            os.fdatasync(stream.fileno())
            samples.append((time.perf_counter() - before) * 1e6)
    return round(statistics.median(samples), 1)


def busy_cpus(seconds: float = BUSY_SAMPLE_S) -> float:
    """The number of CPUs that other programs use now. The load average still holds the block before."""
    def ticks() -> tuple[int, int]:
        fields = [int(v) for v in Path("/proc/stat").read_text(encoding="ascii").split("\n", 1)[0].split()[1:9]]
        return sum(fields), sum(fields) - fields[3] - fields[4]
    before = ticks()
    time.sleep(seconds)
    total, busy = (b - a for a, b in zip(before, ticks()))
    return round(busy / max(1, total) * (os.cpu_count() or 1), 2)


def settle(cooldown: float, patience: float) -> float:
    """Pause for COOLDOWN seconds before a block, and up to PATIENCE seconds longer while other programs use the host.

    Returns the load in the last sample, which ends the pause. A pause is never shorter than this sample.
    """
    time.sleep(max(0.0, cooldown - BUSY_SAMPLE_S))
    end = time.monotonic() + BUSY_SAMPLE_S + patience
    while (busy := busy_cpus()) > MAX_BUSY_CPUS and time.monotonic() < end:
        pass
    return busy


def busy_errors(busy: object) -> list[str]:
    """Why the load of other programs before a round or a block is too high for a comparison."""
    if isinstance(busy, (int, float)) and busy <= MAX_BUSY_CPUS:
        return []
    return [f"other programs used {busy} CPUs, and the limit is {MAX_BUSY_CPUS}"]


def cpu_topology() -> list[list[int]]:
    """Each CPU of the host as [cpu, core, socket]."""
    lines = capture(["lscpu", "-p=CPU,CORE,SOCKET"]).splitlines()
    return [[int(v or 0) for v in line.split(",")] for line in lines if not line.startswith("#")]


def host_fit(cooldown: float, patience: float, others: list[dict[str, object]]) -> dict[str, object]:
    """The state of the host at the start of a round: its CPUs, its load after a pause and the speed of its store disk.

    A session that waits for a quiet host compares the disk with the OTHERS, its finished rounds. One slow sample can be an
    accident, so the probe then runs a second time, and that result counts.
    """
    fit = {"cpus": cpu_topology(), "busy_cpus": settle(cooldown, patience), "loadavg": Path("/proc/loadavg").read_text(encoding="ascii").split()[:3],
           "fsync_usecs": fsync_usecs(STORE_DATA_DIR) if STORE_DATA_DIR else None}
    if patience and None in drifted_rounds([*others, {"round": None, "host_fit": fit}]):
        fit.update(first_fsync_usecs=fit["fsync_usecs"], fsync_usecs=fsync_usecs(STORE_DATA_DIR))
    return fit


def host_fit_errors(fit: dict[str, object], store_cpus: str, worker_cpus: str) -> list[str]:
    """Why a comparison on this host is not fair. A small host can still run the smoke profile."""
    cores = {cpu: (core, socket_id) for cpu, core, socket_id in fit.get("cpus") or []}
    sides = {"--store-cpus": parse_cpuset(store_cpus), "--worker-cpus": parse_cpuset(worker_cpus)}
    errors, used = [], []
    for option, cpus in sides.items():
        if missing := sorted(cpus - cores.keys()):
            errors.append(f"{option} names CPUs that the host does not have: {missing}")
        used.append({cores[cpu] for cpu in cpus & cores.keys()})
        if len(used[-1]) < MIN_CORES:
            errors.append(f"{option} has {len(used[-1])} physical core(s), and each side needs {MIN_CORES}")
    if shared := sorted(used[0] & used[1]):
        errors.append(f"the stores and the workers share the physical cores {[core for core, _ in shared]}")
    return errors + busy_errors(fit.get("busy_cpus"))


def round_host_errors(record: dict[str, object], locked: dict[str, object]) -> list[str]:
    """The limits of the gate that the host samples of one round break."""
    errors = host_fit_errors(record.get("host_fit") or {}, locked.get("--store-cpus") or "", locked.get("--worker-cpus") or "")
    for block in record.get("suite_order") or []:
        errors += [f"{e} before the block {block}" for e in busy_errors((record.get("busy_cpus") or {}).get(block))]
    if record.get("pin_modes") != ["cgroup-cpuset"]:
        errors.append(f"the containers were held on their CPUs by {record.get('pin_modes')}, not by a cgroup cpuset")
    return errors


def drifted_rounds(rounds: list[dict[str, object]]) -> list[object]:
    """The rounds without which the fsync times of the others differ by at most MAX_FSYNC_RATIO. The one farthest from the middle goes first."""
    times = {r.get("round"): (r.get("host_fit") or {}).get("fsync_usecs") for r in rounds}
    left = {rnd: usecs for rnd, usecs in times.items() if usecs}
    while left and max(left.values()) > MAX_FSYNC_RATIO * min(left.values()):
        middle = statistics.median_low(left.values())
        del left[max(left, key=lambda rnd: max(left[rnd] / middle, middle / left[rnd]))]
    return [rnd for rnd in times if rnd not in left]


def waits_for_host(locked: dict[str, object]) -> bool:
    """Only a session of the suites with the standard profile can qualify, so only its host has limits."""
    return locked.get("--profile") == "standard" and bool(parse_suites(locked.get("--suites") or "baseline") - {"baseline"})


def unfit_rounds(host: dict[str, object]) -> dict[int, list[str]]:
    """Each finished round that cannot qualify because of its host, with the reasons."""
    locked = host.get("locked") or {}
    if not waits_for_host(locked):
        return {}
    finished = [r for r in host["rounds"] if r.get("finished_utc")]
    drifted = drifted_rounds(finished)
    errors = {r["round"]: round_host_errors(r, locked) for r in finished}
    for r in finished:
        if r["round"] in drifted:
            errors[r["round"]].append(f"its fsync time of {(r.get('host_fit') or {}).get('fsync_usecs')} us differs from the other rounds by more than the factor {MAX_FSYNC_RATIO}")
    return {rnd: found for rnd, found in errors.items() if found}


def fixed_host_errors(host: dict[str, object], store_memory_gb: int) -> list[str]:
    """The limits of the gate that no round can repair: the store disk and the memory."""
    errors, disk, memory = [], host.get("store_disk") or {}, host.get("memory_gib") or 0
    if not disk.get("device") or disk.get("filesystem") in (None, "", "tmpfs", "ramfs", "overlay"):
        errors.append(f"the stores need one recorded disk, not {disk!r}")
    if memory < (needed := 2 * store_memory_gb + HOST_RESERVE_GB):
        errors.append(f"the host has {memory} GiB of memory, and two stores of {store_memory_gb} GB with a reserve of {HOST_RESERVE_GB} GB need {needed}")
    return errors


def save_host_json(out: Path, host: dict[str, object]) -> None:
    """Replace host.json in one step, so an interrupted session keeps the record of its last finished block."""
    temporary = out / "host.json.tmp"
    temporary.write_text(json.dumps(host, indent=2) + "\n", encoding="utf-8")
    temporary.replace(out / "host.json")


def cpu_model() -> str:
    return next((line.split(":", 1)[1].strip() for line in capture(["lscpu"]).splitlines() if line.startswith("Model name")), "")


def source_is_dirty(prebuilt: Path | None, describe: str) -> bool:
    return describe.endswith("-dirty") if prebuilt else bool(subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT))


def store_disk() -> dict[str, object] | None:
    """The disk that every store of a suite session shares. The name of its device can change with a restart, so `disks` has the model and the size."""
    if STORE_DATA_DIR is None:
        return None
    source, _, filesystem = capture(["findmnt", "-vT", str(STORE_DATA_DIR), "-no", "SOURCE,FSTYPE"]).rpartition(" ")
    source, disks = source.strip(), []
    nodes = json.loads(capture(["lsblk", "-Jsbo", "TYPE,MODEL,SIZE", source]) or "{}").get("blockdevices", [])
    while nodes:
        node = nodes.pop()
        nodes += node.get("children", [])
        if node["type"] == "disk":
            disks.append(f"{(node['model'] or 'no model').strip()}, {node['size']} bytes")
    return {"directory": str(STORE_DATA_DIR), "device": os.stat(STORE_DATA_DIR).st_dev, "source": source, "filesystem": filesystem, "disks": sorted(disks)}


def memory_gib() -> int:
    """The memory of the host. The exact size changes by some kB with each boot."""
    total = next(line for line in Path("/proc/meminfo").read_text(encoding="ascii").splitlines() if line.startswith("MemTotal"))
    return round(int(total.split()[1]) / 2**20)


def machine(engine: str, dotnet: str) -> dict[str, object]:
    """The values of MACHINE. The drivers are copied into the session, but they run on the .NET and the Node of the host."""
    return {
        "dotnet_runtimes": capture([dotnet, "--list-runtimes"]).splitlines(),
        "node": capture(["node", "--version"]),
        "kernel": capture(["uname", "-r"]),
        "container_runtime": capture([engine, "version", "--format", "{{.Server.Version}}"]) or capture([engine, "--version"]),
        "nproc": os.cpu_count(),
        "memory_gib": memory_gib(),
    }


def session_lock(args: argparse.Namespace, commit: str, dirty: bool, images: dict[str, dict[str, str]], suite_hashes: dict[str, str],
                 host_machine: dict[str, object]) -> dict[str, object]:
    """Everything that must stay the same for all rounds of a session."""
    free = ("out", "resume_from_round", "seed")
    disk = store_disk()
    return {
        **{f"--{k.replace('_', '-')}": None if v is None else str(v) for k, v in vars(args).items() if k not in free},
        "commit": commit,
        "dirty": dirty,
        "cpu_model": cpu_model(),
        "images": {name: image["pinned"] for name, image in images.items()},
        "postgres_settings": dict(POSTGRES_SETTINGS),
        "store_disk": disk and [disk["disks"] or disk["source"], disk["filesystem"]],
        "environment": {k: v for k, v in sorted(driver_environment().items()) if k.startswith(RECORDED_VARIABLES)},
        **host_machine,
        **suite_hashes,
    }


def is_clean(record: dict[str, object]) -> bool:
    return bool(record.get("finished_utc")) and record.get("failed_blocks") == []


def check_resume(host: dict[str, object], lock: dict[str, object], first_round: int) -> None:
    """Refuse a resume that would mix two configurations or that has a hole in the kept rounds."""
    recorded = host.get("locked")
    if not isinstance(recorded, dict):
        raise ValueError("The session has no lock record, so it cannot be resumed")
    for key in sorted(recorded.keys() | lock.keys()):
        if recorded.get(key) != lock.get(key):
            raise ValueError(f"Resumed rounds must use the original {key} setting: {recorded.get(key)!r}, not {lock.get(key)!r}")
    if lock["dirty"]:
        raise ValueError("Resumed rounds need a clean checkout, because a dirty one has no fixed revision")
    kept = [r["round"] for r in host["rounds"] if r.get("finished_utc") and r["round"] < first_round]
    if kept != list(range(1, first_round)):
        raise ValueError(f"Rounds 1 to {first_round - 1} must be finished; the session has {kept}")
    if first_round not in unfit_rounds(host) and any(r["round"] == first_round and is_clean(r) for r in host["rounds"]):
        raise ValueError(f"Round {first_round} finished with no failed block and no broken limit of the host, so it cannot run again")


def new_host_json(out: Path, args: argparse.Namespace, tools: dict[str, str], host_machine: dict[str, object], bifrost_commit: str, bifrost_describe: str) -> dict[str, object]:
    """Records the host, immutable Bifrost SHA, and WAL fsync calibration the session ran under."""
    return {
        "session": SESSION,
        "argv": sys.argv[1:],
        "started_utc": utc_now(),
        "bifrost_commit": bifrost_commit,
        "bifrost_describe": bifrost_describe,
        "platform": platform.platform(),
        **host_machine,
        "lscpu": capture(["lscpu"]),
        "meminfo_total": next((line for line in Path("/proc/meminfo").read_text().splitlines() if line.startswith("MemTotal")), ""),
        "disk": capture(["df", "-hT", str(STORE_DATA_DIR or ("/var/lib/docker" if Path("/var/lib/docker").exists() else "/"))]),
        "store_disk": store_disk(),
        "block_devices": capture(["lsblk", "-d", "-o", "NAME,ROTA,SIZE,MODEL"]),
        "container_root": capture([args.engine, "info", "--format", "{{.DockerRootDir}}" if args.engine == "docker" else "{{.Store.GraphRoot}}"]),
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
        "suites": args.suites,
        "pg_image": args.pg_image,
        "pg_test_fsync": calibrate_fsync(args.engine, args.store_cpus, out),
        "inngest_modes": args.inngest_modes,
        "tools": tools,
        "rounds": [],
    }


def utc_now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")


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


def free_ports(count: int) -> list[str]:
    """Free ports of 127.0.0.1 for containers on the network of the host."""
    with contextlib.ExitStack() as reservations:
        sockets = [reservations.enter_context(socket.socket()) for _ in range(count)]
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return [str(sock.getsockname()[1]) for sock in sockets]


class Postgres:
    """A fresh, CPU-pinned PostgreSQL 16 container with the suite's settings verified.

    It uses the network of the host. A published port sends each round trip through a proxy process that is not pinned.
    """

    def __init__(self, engine: str, store_cpus: str, out: Path, wal_segment_mb: int = 16, warm_wal: bool = False,
                 reserve_segments: int = 24, reserve_mb: int = 512, image: str | None = None, memory_gb: int = BASELINE_MEMORY_GB) -> None:
        if warm_wal and (wal_segment_mb != 16 or not 1 <= reserve_segments <= 512 or
                         not 16 * reserve_segments <= reserve_mb <= 8192):
            raise ValueError("The requested reserve must fit in min_wal_size on a disposable 16 MiB cluster")
        self.engine = engine
        self.password = secrets.token_hex(20)
        [self.port] = free_ports(1)
        tail = ["--network", "host", "-e", f"PGPORT={self.port}", "-e", f"PGDATA={POSTGRES_DATA}", "-e", f"POSTGRES_PASSWORD={self.password}", image or POSTGRES_IMAGE,
                "-c", "listen_addresses=127.0.0.1", "-c", f"port={self.port}"]
        if wal_segment_mb != 16:
            tail[:0] = ["-e", f"POSTGRES_INITDB_ARGS=--wal-segsize={wal_segment_mb}"]
        for key, value in POSTGRES_SETTINGS.items():
            tail += ["-c", f"{key}={value}"]
        if warm_wal:
            tail += ["-c", f"min_wal_size={reserve_mb}MB"]
        self.cid, _, self.data_dir = start_store(engine, store_cpus, tail, memory_gb=memory_gb)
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
            version = self.psql("SELECT version()").strip()
            self.major = str(int(self.psql("SHOW server_version_num")) // 10000)
            config = [version, f"wal_segment_size={segment}",
                      f"min_wal_size={self.psql('SHOW min_wal_size').strip()}", f"initial_wal_segments={segments}",
                      f"initial_wal_lsn={self.psql('SELECT pg_current_wal_insert_lsn()').strip()}"]
            if warm_wal:
                config += [f"verified_wal_segments={usable}", f"reserve_seconds={time.monotonic() - reserve_start:.4f}",
                           f"reserve_bytes={self.psql('SELECT sum(size) FROM pg_ls_waldir()').strip()}"]
            config += [f"{k}={v}" for k, v in zip(ASSERTED_SETTINGS, settings)]
            (out / "postgres.txt").write_text("\n".join(config) + "\n", encoding="utf-8")
        except BaseException:
            self.close()
            raise
        self.conn = f"Host=127.0.0.1;Port={self.port};Username=postgres;Password={self.password}"
        self.url = f"postgres://postgres:{self.password}@127.0.0.1:{self.port}"

    def exec_psql(self) -> list[str]:
        return [self.engine, "exec", "-e", f"PGPASSWORD={self.password}", self.cid, "psql", "-h", "127.0.0.1", "-p", self.port, "-U", "postgres", "-XAtq", "-v", "ON_ERROR_STOP=1"]

    def psql(self, sql: str) -> str:
        return subprocess.check_output([*self.exec_psql(), "-c", sql], text=True)

    def killed_backends(self) -> int:
        """The number of server processes that SIGKILL ended. PostgreSQL restarts after one, so the container itself still runs."""
        logs = subprocess.run([self.engine, "logs", self.cid], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace").stdout
        return logs.count("was terminated by signal 9")

    def close(self) -> None:
        stop_store(self.engine, self.cid, self.data_dir)


def verify_restate_durability(engine: str, dotnet: str, external_dll: Path, modes: str, out: Path) -> None:
    """Dumps the effective configuration for each Restate server environment the run uses and checks durability.

    The dump runs with the environment of the measured containers, which the runner prints itself, except the listen addresses, because each
    container gets its own free ports. The log server must fsync its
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


def inngest_server_flags(contract: dict[str, object], cell: dict[str, object], action: str) -> tuple[str, ...]:
    """The server options of CONTRACT.md section 4. A stock arm gets none of the tuned options."""
    flags = {} if cell["arm"].startswith("inngest-stock-") else {
        "--queue-workers": contract["inngest_queue_workers"], "--tick": contract["client_poll_ms"],
        "--postgres-max-open-conns": contract["worker_db_connections"], "--postgres-max-idle-conns": contract["worker_db_connections"]}
    if action == "suite-run" and cell["entry"] in WORKER_KILL_ENTRIES:
        flags["--retry-interval"] = contract["inngest_retry_interval_s"]
    return tuple(str(part) for flag in flags.items() for part in flag)


@contextlib.contextmanager
def inngest_services(engine: str, store_cpus: str, database: str, images: tuple[str, str] = (INNGEST_IMAGE, REDIS_IMAGE),
                     server_flags: tuple[str, ...] = (), redis_flags: tuple[str, ...] = (), memory_gb: int = BASELINE_MEMORY_GB):
    """A fresh self-hosted Inngest server and its Redis queue against DATABASE. Yields the `inngest` section of store.json."""
    with contextlib.ExitStack() as stack:
        [redis_port] = free_ports(1)
        redis, _, directory = start_store(engine, store_cpus, [
            "--network", "host", images[1], "redis-server", "--bind", "127.0.0.1", "--port", redis_port, "--appendonly", "yes", "--appendfsync", "always", "--save", "", *redis_flags], "/data", memory_gb)
        stack.callback(stop_store, engine, redis, directory)
        for _ in range(50):
            if subprocess.run([engine, "exec", redis, "redis-cli", "-p", redis_port, "ping"], capture_output=True, text=True).stdout.strip() == "PONG":
                break
            time.sleep(0.1)
        else:
            raise RuntimeError("The Redis of Inngest did not start")
        port, gateway, executor_rpc, gateway_rpc = free_ports(4)
        base_url, redis_url = f"http://127.0.0.1:{port}", f"redis://127.0.0.1:{redis_port}"
        event_key, signing_key = secrets.token_hex(32), secrets.token_hex(32)
        server, _ = start_pinned_container(engine, store_cpus, [
            "--network", "host", images[0], "inngest", "start", "--no-ui",
            "--host", "127.0.0.1", "--port", port, "--connect-gateway-port", gateway,
            "--connect-executor-grpc-port", executor_rpc, "--connect-gateway-grpc-port", gateway_rpc,
            "--postgres-uri", database, "--redis-uri", redis_url,
            "--event-key", event_key, "--signing-key", signing_key, *server_flags], memory_gb=memory_gb)
        stack.callback(subprocess.run, [engine, "rm", "-fv", server], stdout=subprocess.DEVNULL)
        for _ in range(150):
            try:
                with urllib.request.urlopen(base_url + "/health", timeout=1) as response:
                    if response.status == 200:
                        break
            except OSError:
                time.sleep(0.2)
        else:
            raise RuntimeError("Inngest did not become healthy")
        yield {"base_url": base_url, "event_key": event_key, "signing_key": signing_key, "postgres_url": database,
               "containers": {"server": server, "redis": redis}}


def inngest_env(services: dict[str, object]) -> dict[str, str]:
    """The variables of the baseline Inngest modes."""
    env = driver_environment()
    env.update(INNGEST_BASE_URL=services["base_url"], INNGEST_EVENT_KEY=services["event_key"], INNGEST_SIGNING_KEY=services["signing_key"],
               INNGEST_DEV="0", BENCH_DATABASE_URL=services["postgres_url"])
    return env


def run_inngest_barrier_probe(args, pg: Postgres, pin: list[str], directory: Path) -> dict[str, object]:
    """Run InngestBench's durability barrier probe against an isolated Inngest server."""
    db_name = f"inngest_probe_{secrets.token_hex(4)}"
    pg.psql(f"CREATE DATABASE {db_name}")
    with inngest_services(args.engine, args.store_cpus, f"{pg.url}/{db_name}?sslmode=disable") as services:
        output = run_driver([*pin, "node", "bench.mjs", "barrier-probe"], cwd=directory, env=inngest_env(services), capture_output=True)
    return json.loads(output.strip().splitlines()[-1])


def run_parity_preflight(
    args,
    out: Path,
    host: dict[str, object],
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
) -> dict[str, object]:
    """Fail-closed parity preflight across all selected workflow engines and Restate endpoints."""
    arms: dict[str, dict[str, object]] = {}
    failures: list[str] = []

    if run_restate:
        cmd = [*pin, dotnet, str(external_dll), "--restate-preflight", args.engine, RESTATE_IMAGE, args.restate_modes, args.store_cpus]
        if args.allow_unverified_barrier:
            cmd.append("--allow-unverified-barrier")
        restate_verdict = json.loads(run_driver(cmd, env=env, capture_output=True).strip().splitlines()[-1])
        arms.update(restate_verdict.get("arms", {}))
        failures.extend(restate_verdict.get("failures", []))

    if run_bifrost_workflow or run_bifrost_server_workflow or run_dbos_workflow or run_inngest_workflow:
        pg = Postgres(args.engine, args.store_cpus, out, args.wal_segment_mb, args.warm_wal)
        try:
            probes: list[tuple[str, list[str]]] = []
            if run_bifrost_workflow:
                probes.append(("bifrost-workflow", [*pin, dotnet, str(bifrost_workflow_dll), pg.conn, "--barrier-probe"]))
            if run_bifrost_server_workflow:
                probes.append(("bifrost-server-workflow", [*pin, dotnet, str(bifrost_server_dll), pg.conn, "barrier-probe"]))
            if run_dbos_workflow:
                probes.append(("dbos-workflow", [*pin, str(dbos_bin), "--barrier-probe", pg.url]))
            verdicts = [(arm, json.loads(run_driver(cmd, env=env, capture_output=True).strip().splitlines()[-1])) for arm, cmd in probes]
            if run_inngest_workflow:
                verdicts.append(("inngest-workflow", run_inngest_barrier_probe(args, pg, pin, out / DRIVERS / INNGEST_DIR.name)))
            for arm, verdict in verdicts:
                verified = bool(verdict.get("step_barrier_verified", verdict.get("passed")))
                arms[arm] = {**verdict, "passed": verified}
                if not verified and not args.allow_unverified_barrier:
                    failures.append(f"{arm}: step durability barrier probe FAILED ({verdict.get('detail')})")
        finally:
            pg.close()

    result: dict[str, object] = {
        "passed": len(failures) == 0,
        "http2_max_streams": DEFAULT_HTTP2_MAX_STREAMS,
        "worker_cpus": worker_count,
        "arms": arms,
        "failures": failures,
    }
    host["parity_preflight"] = result
    save_host_json(out, host)
    if failures:
        raise RuntimeError("Benchmark parity preflight failed: " + "; ".join(failures))
    return result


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
    with inngest_services(args.engine, args.store_cpus, pg.url + "/postgres?sslmode=disable") as services:
        env = inngest_env(services)
        if mode == "inngest-latency":
            env.update(BENCH_LATENCY_DIR=str(output.parent.resolve() / "latency"), BENCH_ROUND=str(rnd),
                       BENCH_LATENCY_RATES=args.latency_rates, BENCH_LATENCY_SECONDS=args.latency_seconds)
        result = run_driver([*pin, "node", "bench.mjs", mode, args.depths], cwd=output.parent / DRIVERS / INNGEST_DIR.name, env=env, capture_output=True)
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
            write_inngest(output, mode, rows, list(map(int, args.depths.split(","))))


def write_inngest(output: Path, mode: str, rows: list[dict], depths: list[int]) -> None:
    if [r["jobs"] for r in rows] != depths or any(
        r["completed"] != r["jobs"] or not math.isfinite(r["seconds"]) or r["seconds"] <= 0 for r in rows
    ):
        raise ValueError(f"{mode}: missing or invalid measurement")
    workflow = mode == "inngest-workflow"
    with output.open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow("engine,mode,jobs,drain_s,drain_per_s,handler_per_s,commits_per_job,stmts_per_job,wal_b_per_job,db_ms_per_job,completed_workflows".split(","))
        for row in rows:
            jobs, seconds = row["jobs"], row["seconds"]
            rate = jobs / seconds
            writer.writerow([
                "Inngest 1.57.0 (live)", mode, jobs, seconds, rate, rate * (WORKFLOW_STEPS if workflow else 1),
                "", "", "", "", row["completed"] if workflow else "",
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
        selected.update({"baseline", *suite_schema.SUITES})
    return selected


def file_hashes(directory: Path) -> dict[str, str]:
    """The SHA-256 of every file below DIRECTORY."""
    hashes = {}
    for path in sorted(directory.rglob("*")):
        if path.is_file():
            with path.open("rb") as stream:
                hashes[path.relative_to(directory).as_posix()] = hashlib.file_digest(stream, "sha256").hexdigest()
    return hashes


def verify_prebuilt(directory: Path) -> dict:
    """Verify every binary and dependency, including unexpected files, before starting a store."""
    manifest = json.loads((directory / "build.json").read_text(encoding="utf-8"))
    actual = file_hashes(directory)
    del actual["build.json"]
    if not actual or actual != manifest["sha256"]:
        raise ValueError("Prebuilt files differ from the build manifest")
    return manifest


def driver_digests(out: Path) -> dict[str, str]:
    """One SHA-256 for each driver of the session, over the paths and the hashes of its files."""
    lines: dict[str, list[str]] = {}
    for path, digest in file_hashes(out / DRIVERS).items():
        lines.setdefault(path.split("/", 1)[0], []).append(f"{digest}  {path}\n")
    return {name: suite_schema.sha256("".join(files).encode()) for name, files in lines.items()}


def check_drivers(out: Path, host: dict[str, object]) -> None:
    """Stop when a program of the session changed, because its rounds then measured two builds."""
    recorded, found = host.get("drivers") or {}, driver_digests(out)
    if changed := sorted(name for name in recorded.keys() | found.keys() if recorded.get(name) != found.get(name)):
        raise RuntimeError(f"These drivers in {out / DRIVERS} changed: {', '.join(changed)}")


def build_warp(dotnet: str, warp_dir: Path, target: Path, log_path: Path, env: dict[str, str]) -> None:
    subprocess.run(["git", "clone", "--quiet", "https://github.com/moberghr/warp.git", str(warp_dir)], check=True)
    subprocess.run(["git", "checkout", "--quiet", "--detach", WARP_COMMIT], cwd=warp_dir, check=True)
    for proj in ("Warp.Core", "Warp.Worker", "providers/Warp.Provider.PostgreSql"):
        name = Path(proj).name + ".csproj"
        cs = warp_dir / "src/core" / proj / name
        cs.write_text(cs.read_text(encoding="utf-8").replace("net10.0;net11.0", "net10.0"), encoding="utf-8")
    run_build(dotnet, WARP_PROJ, warp_dir, target, log_path, env)


def verify_keyed_server_output(path):
    # Older servers silently interpret an unknown mode as an ordinary FIFO drain.
    with path.open(newline="") as stream:
        rows = list(csv.DictReader(stream))
    if not rows or any(row.get("mode") != "bifrost-server-keyed" for row in rows):
        raise ValueError("The HTTP/2 driver did not produce keyed results")


def block_samples(out: Path, rnd: int) -> set[Path]:
    return {*out.glob(f"*.r{rnd}.csv"), *(out / "latency").glob(f"*__r{rnd}.csv"), *(out / "warp").glob(f"*_r{rnd}.*"),
            *(out / "suites").glob(f"*.r{rnd}"), *(out / "suites").glob(f"*.r{rnd}.csv")}


def quarantine(out: Path, folder: str, rnd: int, block: str, prior: set[Path]) -> Path:
    """Move everything that a block wrote out of the way of the reports."""
    invalid = out / folder / f"{block}.r{rnd}.{time.time_ns()}"
    invalid.mkdir(parents=True)
    for sample in block_samples(out, rnd) - prior:
        target = invalid / sample.relative_to(out)
        target.parent.mkdir(exist_ok=True)
        sample.rename(target)
    return invalid


def supersede(out: Path, host: dict[str, object], rnd: int) -> None:
    """Keep the record and the files of an earlier attempt of a round, outside the reports."""
    old = [r for r in host["rounds"] if r["round"] == rnd]
    if not old and not block_samples(out, rnd):
        return
    unfit = unfit_rounds(host).get(rnd)
    folder = quarantine(out, "superseded", rnd, "round", set())
    host.setdefault("superseded", []).extend(dict(r, files=str(folder.relative_to(out)), **({"host_errors": unfit} if unfit else {})) for r in old)
    host["rounds"] = [r for r in host["rounds"] if r["round"] != rnd]


def in_round_order(seed: int, rnd: int, shuffle) -> list:
    """Rounds come in pairs: SHUFFLE gives the random order of the first one, and the second one runs it in reverse."""
    order = shuffle(random.Random(f"{seed}:{(rnd + 1) // 2}"))
    return order if rnd % 2 else order[::-1]


def check_block_clock(out: Path, rnd: int, block: str, before: float, prior: set[Path]) -> None:
    """Exclude clock jumps including suspend. A block may write several latency and drain files."""
    if abs(time.time() - time.monotonic() - before) <= 1:
        return
    invalid = quarantine(out, "interrupted", rnd, block, prior)
    raise RuntimeError(f"Clock changed during {block} in round {rnd}. Preserved samples in {invalid}.")


@contextlib.contextmanager
def suite_store(engine: str, store_cpus: str, driver: str, images: dict[str, dict[str, str]], pg: Postgres | None):
    """Yield store.json for one driver call. Its containers and data directory are gone afterwards. PG belongs to the caller."""
    data_dir = session_directory("driver")
    try:
        store: dict[str, object] = {
            "container_engine": engine, "session": SESSION, "store_cpus": store_cpus, "data_dir": str(data_dir),
            "images": {name: images[name]["pinned"] for name in DRIVER_IMAGES.get(driver, ())},
        }
        if pg is not None:
            store["postgres"] = {"npgsql": pg.conn, "url": pg.url, "container": pg.cid}
        yield store
    finally:
        try:
            remove_session_containers(engine, () if pg is None else (pg.cid,))
        finally:
            remove_store_mount(engine, data_dir)


def call_suite_driver(action: str, command: list[str], cells: list[dict], store: dict[str, object], stem: Path, env: dict[str, str], timeout: float) -> Path:
    """Run `suite-probe` or `suite-run`. STEM names the cells, the log and the output, which stay as evidence."""
    cells_path, store_path, log_path = (stem.with_name(f"{stem.name}.{kind}") for kind in ("cells.json", "store.json", "log"))
    output = stem.with_name(f"{stem.name}.{'rows.csv' if action == 'suite-run' else 'verdicts.json'}")
    cells_path.write_text(suite_schema.cells_json(cells), encoding="utf-8")
    # The store passwords are only needed during the call.
    store_path.touch(mode=0o600)
    store_path.write_text(json.dumps(store, indent=2) + "\n", encoding="utf-8")
    try:
        with log_path.open("w", encoding="utf-8") as log:
            run_driver([*command, action, "--store", str(store_path), "--cells", str(cells_path), "--out", str(output)], env=env, timeout=timeout, log=log)
    finally:
        store_path.unlink()
    return output


class SuiteRunner:
    """Runs the cells of Suites A to D. A block is one workload, one engine and one driver. Each cell of it gets a fresh store."""

    def __init__(self, args, out: Path, cells: list[dict], commands: dict[str, list[str]], images: dict[str, dict[str, str]], env: dict[str, str]) -> None:
        self.args, self.out, self.cells, self.commands, self.images = args, out, cells, commands, images
        self.env = dict(env)
        self.matrix = json.loads((out / "matrix.json").read_bytes())
        raw = (out / "profile.json").read_bytes()
        self.profile, self.digest = json.loads(raw), suite_schema.sha256(raw)
        self.timeout = self.profile["session"]["cell_timeout_s"] + 30

    def call(self, action: str, cells: list[dict], directory: Path) -> tuple[list[Path], str | None]:
        """The driver calls of a block. Each measured cell gets a new driver process and a new store, so that every engine starts it equally cold.

        The probes of a driver share one PostgreSQL container. One call can probe many arms, but not for Inngest, because its server binds to one database.
        """
        driver, args = cells[0]["driver"], self.args
        needs_postgres, memory_gb = driver != "external", self.profile["contract"]["store_memory_gb"]
        image = self.images["pgvector" if cells[0]["vector_store"] else "postgres"]["pinned"] if needs_postgres else None
        directory.mkdir(parents=True)
        pg, major, outputs = None, None, []
        try:
            for index, batch in enumerate([[c] for c in cells] if action == "suite-run" or driver == "inngest" else [cells], 1):
                if pg and action == "suite-run":
                    pg.close()
                    pg = None
                if needs_postgres and pg is None:
                    pg = Postgres(args.engine, args.store_cpus, directory, args.wal_segment_mb, args.warm_wal, image=image, memory_gb=memory_gb)
                    (directory / "postgres.txt").rename(directory / f"{index}.postgres.txt")
                    major = pg.major
                with suite_store(args.engine, args.store_cpus, driver, self.images, pg) as store, contextlib.ExitStack() as stack:
                    if driver == "inngest":
                        pg.psql(f"CREATE DATABASE inngest_{index}")
                        # An append-only file that Redis rewrites hides the bytes that it wrote.
                        store["inngest"] = stack.enter_context(inngest_services(
                            args.engine, args.store_cpus, f"{pg.url}/inngest_{index}?sslmode=disable", (self.images["inngest"]["pinned"], self.images["redis"]["pinned"]),
                            inngest_server_flags(self.profile["contract"], batch[0], action), ("--auto-aof-rewrite-percentage", "0"), memory_gb))
                        store["inngest"]["containers"]["postgres"] = pg.cid
                    outputs.append(call_suite_driver(action, self.commands[driver], batch, store, directory / str(index), self.env, self.timeout * len(batch)))
            return outputs, major
        except (subprocess.SubprocessError, OSError, ValueError, RuntimeError) as error:
            if pg and (killed := pg.killed_backends()):
                raise RuntimeError(f"{failure_text(error)}. SIGKILL ended {killed} PostgreSQL process(es), so the store probably reached its memory limit of {memory_gb} GB") from error
            raise
        finally:
            if pg:
                pg.close()

    def preflight(self) -> dict[str, object]:
        """Probe each arm once on its own store image. Record every verdict before the caller decides.

        An arm with several cells is probed with the most turns, because a replay cell without turns has no step to prove.
        """
        arms, effective, failures, majors = {}, {}, [], set()
        groups: dict[tuple[str, bool], dict[str, dict]] = {}
        for cell in sorted(self.cells, key=lambda c: -c["params"].get("turns", 0)):
            groups.setdefault((cell["driver"], cell["vector_store"]), {}).setdefault(cell["arm"], cell)
        shutil.rmtree(self.out / "suite-probes", ignore_errors=True)
        for (driver, vector), group in groups.items():
            name = driver + ("-vector" if vector else "")
            directory = self.out / "suite-probes" / name
            try:
                _, major = self.call("suite-probe", list(group.values()), directory)
                majors |= {major} - {None}
            except (subprocess.SubprocessError, OSError, ValueError, RuntimeError) as error:
                failures.append(f"{name}: suite-probe failed ({failure_text(error)}; see {directory})")
            probed: list[str] = []
            for path in sorted(directory.glob("*.verdicts.json")):
                try:
                    verdicts = json.loads(path.read_text(encoding="utf-8"))
                    asked = [c["arm"] for c in json.loads(path.with_name(path.name.replace("verdicts", "cells")).read_text(encoding="utf-8"))]
                    failures += [f"{name}: {e}" for e in suite_schema.check_verdicts(verdicts, asked, self.profile, self.digest, suite_schema.has_retry_delay(self.matrix, driver))]
                    effective[name] = verdicts["effective"]
                    arms.update({arm: verdicts["arms"][arm] for arm in asked})
                    probed += asked
                except (ValueError, KeyError, TypeError, AttributeError) as error:
                    failures.append(f"{name}: malformed {path.name} ({type(error).__name__}: {error})")
            if missing := sorted(set(group) - set(probed)):
                failures.append(f"{name}: no verdict for {', '.join(missing)}")
        if len(majors) > 1:
            failures.append(f"--pg-image and --vector-image have different PostgreSQL majors: {sorted(majors)}")
        return {"passed": not failures, "pg_major": "/".join(sorted(majors)), "arms": arms, "effective": effective, "failures": failures}

    def order(self, seed: int, rnd: int) -> list[tuple[str, list[dict]]]:
        """Shuffle the workloads, the engines of each workload and the cells of each engine. An even round reverses the round before it."""
        entries: dict[str, dict[str, list[dict]]] = {}
        for cell in self.cells:
            entries.setdefault(cell["entry"], {}).setdefault(suite_schema.block_name(cell), []).append(cell)

        def shuffle(rng: random.Random) -> list[tuple[str, dict]]:
            blocks = [(name, cells) for entry in rng.sample(list(entries.values()), len(entries)) for name, cells in rng.sample(list(entry.items()), len(entry))]
            return [(name, cell) for name, cells in blocks for cell in rng.sample(cells, len(cells))]

        order: dict[str, list[dict]] = {}
        for name, cell in in_round_order(seed, rnd, shuffle):
            order.setdefault(name, []).append(cell)
        return list(order.items())

    def run(self, name: str, cells: list[dict], rnd: int) -> str:
        """Write suites/<block>.r<round>.csv only after every row passed the contract checks. Returns its SHA-256."""
        self.env["BENCH_ROUND"] = str(rnd)
        outputs, _ = self.call("suite-run", cells, self.out / "suites" / f"{name}.r{rnd}")
        rows = [row for path in outputs for row in suite_schema.read_rows(path)]
        suite_schema.check_block(rows, cells, self.profile, self.digest)
        path = self.out / "suites" / f"{name}.r{rnd}.csv"
        suite_schema.write_csv(path, suite_schema.ROW_COLUMNS, rows)
        return suite_schema.sha256(path.read_bytes())

    def report(self, exclusions: list[dict], preflight: dict[str, object]) -> None:
        rows = suite_schema.session_rows(self.out, self.cells, preflight)
        print(suite_schema.write_reports(self.out, rows, self.cells, exclusions, self.profile, preflight["pg_major"]), flush=True)


def main() -> int:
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
    parser.add_argument("--worker-cpus", default="2-5", help="CPU set for every worker, driver and SDK endpoint process. It must share no physical core with --store-cpus.")
    parser.add_argument("--seed", type=int, default=None, help="Seed for the per-round engine order (recorded in host.json).")
    parser.add_argument("--bifrost-workflow-depths", default="64,2048,20000", help="Runs per Bifrost workflow cell (or 'none' to skip the arm).")
    parser.add_argument("--latency-rates", default="100,1000,4000", help="Offered jobs/s for the paced-latency workload (or 'none' to skip it).")
    parser.add_argument("--resume-from-round", type=int, default=None, help="Continue a session in OUT from this round. Each round with no failed block and no broken limit of the host stays, and a repeated one goes to OUT/superseded (reuses the recorded seed and drivers).")
    parser.add_argument("--latency-seconds", default="20", help="Measured seconds per latency cell, after a 3 s ramp.")
    parser.add_argument("--store-data-dir", type=Path, help="Parent directory for fresh stores and pg_test_fsync. Suites A to D need it, so that every engine's store is on one disk.")
    parser.add_argument("--wal-compression", choices=("off", "lz4", "pglz", "zstd"), default="off",
                        help="Set wal_compression on every PostgreSQL store in this session.")
    parser.add_argument("--wal-segment-mb", type=int, choices=(16, 32, 64, 128, 256), default=16,
                        help="PostgreSQL initdb WAL segment size in MiB. Record larger segments as a separate storage experiment.")
    parser.add_argument("--warm-wal", action="store_true",
                        help="Measure a separately labelled warm store with recycled 16 MiB WAL segments and min_wal_size=512MB.")
    parser.add_argument("--block-cooldown-seconds", type=float, default=0.0, help="Idle seconds before each block, so that the disk and the CPU recover equally for every engine. The pause ends with a 2 s sample of the load, so it is never shorter. The README recommends 10 for Suites A to D.")
    parser.add_argument("--allow-unverified-barrier", action="store_true",
                        help="Diagnostic only: allow workflow arms that fail the sequential step durability barrier probe.")
    parser.add_argument("--suites", default="baseline",
                        help="Comma-separated benchmark suites to run (baseline, suite-a, suite-b, suite-c, suite-d, all; default baseline).")
    parser.add_argument("--profile", choices=("standard", "smoke"), default="standard",
                        help="Settings of Suites A to D (profile.json). Only standard sessions can qualify; smoke is a functional check.")
    parser.add_argument("--workloads", default=None, help="Comma-separated matrix.json entries to run from the selected suites (default all).")
    parser.add_argument("--suite-engines", default=None, help="Comma-separated matrix.json engines to run in Suites A to D (default all).")
    parser.add_argument("--vector-image", default=VECTOR_IMAGE,
                        help=f"PostgreSQL image with pgvector for the vector workloads (default {VECTOR_IMAGE}; same major as --pg-image).")
    global POSTGRES_IMAGE, RESTATE_IMAGE, SESSION
    parser.add_argument("--pg-image", default=POSTGRES_IMAGE,
                        help=f"PostgreSQL container image (default {POSTGRES_IMAGE}; supports PostgreSQL 16–19).")
    args = parser.parse_args()
    unwind_on_signals()
    try:
        selected_suites = parse_suites(args.suites)
        run_baseline = "baseline" in selected_suites
        suites = selected_suites - {"baseline"}
        profile = suite_schema.resolve(args.profile)
        suite_cells, exclusions = suite_schema.expected(
            json.loads(profile), json.loads(suite_schema.MATRIX.read_bytes()), suites,
            args.workloads and args.workloads.split(","), args.suite_engines and args.suite_engines.split(","))
        if suites and not suite_cells:
            raise ValueError("The selected workloads have no arm for the selected engines")
    except ValueError as exc:
        parser.error(str(exc))
    suite_drivers = {cell["driver"] for cell in suite_cells}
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
    if (inngest_modes or "inngest" in suite_drivers) and args.prebuilt:
        parser.error("Inngest requires a source checkout")
    global STORE_DATA_DIR
    STORE_DATA_DIR = args.store_data_dir.resolve() if args.store_data_dir else None
    if STORE_DATA_DIR is not None and not STORE_DATA_DIR.is_dir():
        parser.error("--store-data-dir must be an existing directory")
    if suites and STORE_DATA_DIR is None:
        parser.error("Suites A to D need --store-data-dir, so that every engine's store is on one disk")
    POSTGRES_SETTINGS["wal_compression"] = args.wal_compression
    if args.warm_wal and args.wal_segment_mb != 16:
        parser.error("--warm-wal requires 16 MiB WAL segments")
    resuming = args.resume_from_round is not None
    if resuming:
        # The per-round engine order comes from the seed, so a resumed session replays the orders the original drew.
        host = json.loads((args.out / "host.json").read_text(encoding="utf-8"))
        if args.seed not in (None, host["order_seed"]):
            parser.error(f"Resumed rounds must use the original --seed setting: {host['order_seed']}")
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
        **driver_environment(),
        "DOTNET_CLI_TELEMETRY_OPTOUT": "1",
        "DOTNET_PROCESSOR_COUNT": str(worker_count),
        "GOMAXPROCS": str(worker_count),
        "BENCH_HTTP2_MAX_STREAMS": str(DEFAULT_HTTP2_MAX_STREAMS),
        # `go env -w` keeps flags in the home directory, and they change only the drivers in Go.
        "GOENV": "off",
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
    dirty = source_is_dirty(prebuilt, bifrost_describe)

    run_bifrost = run_baseline and args.bifrost_modes.lower() != "none"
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
    run_restate = run_baseline and args.restate_modes.lower() != "none"
    run_dbos = run_baseline and args.dbos_modes.lower() != "none"
    run_warp = run_baseline and not args.skip_warp

    need_dbos = run_dbos or "dbos" in suite_drivers
    need_restate = run_restate or "external" in suite_drivers
    need_inngest = run_baseline and bool(inngest_modes) or "inngest" in suite_drivers

    # The server driver looks for this script above its own directory. It imports the SDK by a path in the checkout.
    env.setdefault("BIFROST_BENCH_ARMS_SCRIPT", str(BIFROST_SERVER_PROJ.parent / "portable-arms.mjs"))

    references = {"postgres": args.pg_image}
    if need_restate:
        references["restate"] = RESTATE_IMAGE
    if need_inngest:
        references |= {"inngest": INNGEST_IMAGE, "redis": REDIS_IMAGE}
    if any(cell["vector_store"] for cell in suite_cells):
        references["pgvector"] = args.vector_image
    if "wolverine" in suite_drivers:
        references["rabbitmq"] = RABBITMQ_IMAGE
    # A tag can move during a session, so resumed rounds take the recorded digests.
    recorded_images = host.get("images", {}) if resuming else {}
    images = {name: resolve_image(args.engine, recorded_images.get(name, {}).get("pinned", reference)) for name, reference in references.items()}
    POSTGRES_IMAGE = images["postgres"]["pinned"]
    RESTATE_IMAGE = images.get("restate", {}).get("pinned", RESTATE_IMAGE)
    matrix_bytes = suite_schema.MATRIX.read_bytes()
    suite_hashes = {"profile_sha256": suite_schema.sha256(profile), "matrix_sha256": suite_schema.sha256(matrix_bytes)} if suites else {}
    host_machine = machine(args.engine, dotnet)
    lock = session_lock(args, bifrost_commit, dirty, images, suite_hashes, host_machine)
    if resuming:
        try:
            check_resume(host, lock, args.resume_from_round)
        except ValueError as exc:
            parser.error(str(exc))
        SESSION = host["session"]
        remove_session_containers(args.engine)
        remove_session_directories(args.engine)
        host.pop("finished_utc", None)
        host.setdefault("resumed", []).append({"utc": utc_now(), "from_round": args.resume_from_round, "argv": sys.argv[1:]})
        check_drivers(out, host)

    tools = {"dotnet": capture([dotnet, "--list-runtimes" if prebuilt else "--version"])}
    # Every driver runs from a copy in OUT, so a build or an edit in the checkout cannot change a session. Resumed rounds use the same copy.
    drivers = out / DRIVERS

    if need_inngest:
        node = str(host_machine["node"])
        if not node or int(node.lstrip("v").split(".")[0]) < 20 or not shutil.which("npm"):
            parser.error("Inngest requires Node.js 20+ and npm")
        sdk = json.loads((INNGEST_DIR / "package.json").read_text())["dependencies"]["inngest"]
        tools.update(node=node, inngest=INNGEST_IMAGE, inngest_sdk=sdk, redis=REDIS_IMAGE)
        if not resuming:
            shutil.copytree(INNGEST_DIR, drivers / INNGEST_DIR.name, ignore=shutil.ignore_patterns("node_modules"))
            shutil.copytree(HERE / "testdata", drivers / "testdata")
            subprocess.run(["npm", "ci", "--ignore-scripts", "--no-audit", "--no-fund"], cwd=drivers / INNGEST_DIR.name, env=env, check=True)

    def executable(project: Path, label: str, cwd: Path) -> Path:
        target = drivers / project.stem
        if prebuilt and not resuming:
            shutil.copytree(prebuilt / project.stem, target, symlinks=True)
        elif not resuming:
            run_build(dotnet, project, cwd, target, out / f"{label}-build.log", env)
        return target / (project.stem + ".dll")

    run_bifrost_workflow = run_bifrost and args.bifrost_workflow_depths.lower() != "none"
    bifrost_dll = executable(BIFROST_PROJ, "bifrost", ROOT) if run_bifrost else None
    bifrost_workflow_dll = executable(BIFROST_WORKFLOW_PROJ, "bifrost-workflow", ROOT) if run_bifrost_workflow or "workflow" in suite_drivers else None
    bifrost_server_dll = None
    if run_bifrost_server_drain or run_bifrost_server_keyed or run_bifrost_server_workflow or portable_arm_blocks or "server" in suite_drivers:
        bifrost_server_dll = executable(BIFROST_SERVER_PROJ, "bifrost-server", ROOT)
    external_dll = executable(EXTERNAL_PROJ, "external", EXTERNAL_PROJ.parent) if run_external or need_restate else None
    suite_dlls = {"workflow": bifrost_workflow_dll, "server": bifrost_server_dll, "external": external_dll}
    for driver, project in (("wolverine", BIFROST_WOLVERINE_PROJ), ("subsystems", BIFROST_SUBSYSTEMS_PROJ)):
        if driver in suite_drivers:
            suite_dlls[driver] = executable(project, f"bifrost-{driver}", ROOT)

    go = shutil.which(args.go)
    if (need_dbos or need_restate) and not go and not prebuilt and not resuming:
        raise RuntimeError("Go 1.26+ is required for the DBOS arm and the official-SDK Restate arm (or skip both)")
    for needed, directory, label in ((need_dbos, DBOS_DIR, "dbos"), (need_restate, RESTATE_GO_DIR, "restate-go")):
        if not needed or resuming:
            continue
        drivers.mkdir(exist_ok=True)
        if prebuilt:
            shutil.copy2(prebuilt / directory.name, drivers)
            continue
        with (out / f"{label}-build.log").open("w", encoding="utf-8") as log:
            subprocess.run([go, "build", "-trimpath", "-o", str(drivers / directory.name), "."], cwd=directory, stdout=log, stderr=subprocess.STDOUT, check=True, env=env)
    dbos_bin = drivers / DBOS_DIR.name
    env["RESTATE_GO_BENCH_BIN"] = str(drivers / RESTATE_GO_DIR.name)
    if prebuilt and (need_dbos or need_restate):
        tools["go"] = manifest["go"]
    elif go and not prebuilt:
        # The modules pin go 1.26; with GOTOOLCHAIN=auto the go command may run a newer toolchain than its own.
        tools["go"] = capture([go, "env", "GOVERSION"], cwd=DBOS_DIR, env=env)

    warp_dll = drivers / "Warp.Comparison" / WARP_DLL.name
    if run_warp and prebuilt and manifest["warp"] != WARP_COMMIT:
        raise ValueError("Prebuilt Warp revision differs from the pinned comparison")
    if run_warp and prebuilt and not resuming:
        shutil.copytree(prebuilt / "warp" / WARP_DLL.parent, warp_dll.parent, symlinks=True)
    elif run_warp and not resuming:
        with tempfile.TemporaryDirectory() as tmp:
            build_warp(dotnet, Path(tmp) / "warp", warp_dll.parent, out / "warp-build.log", env)

    if not resuming:
        lock["dirty"] = dirty = dirty or source_is_dirty(prebuilt, bifrost_describe)
        host = new_host_json(out, args, tools, host_machine, bifrost_commit, bifrost_describe)
        host.update(dirty=dirty, diagnostic=args.allow_unverified_barrier, images=images, locked=lock, drivers=driver_digests(out),
                    go_builds={name: go_build_settings(go, drivers / name) for name in (DBOS_DIR.name, RESTATE_GO_DIR.name) if go and (drivers / name).exists()})
    save_host_json(out, host)
    if suites:
        (out / "suites").mkdir(exist_ok=True)
        (out / "profile.json").write_bytes(profile)
        (out / "matrix.json").write_bytes(matrix_bytes)
        env["BENCH_PROFILE"] = str(out / "profile.json")
        commands = {name: [*pin, dotnet, str(dll)] for name, dll in suite_dlls.items() if dll}
        commands |= {"dbos": [*pin, str(dbos_bin)], "inngest": [*pin, "node", str(drivers / INNGEST_DIR.name / "bench.mjs")]}
        runner = SuiteRunner(args, out, suite_cells, commands, images, env)
    fixed = fixed_host_errors(host, runner.profile["contract"]["store_memory_gb"]) if waits_for_host(lock) else []
    for error in fixed:
        print(f"warning: this session cannot qualify: {error}", flush=True)
    with contextlib.ExitStack() as stack:
        stack.callback(remove_session_containers, args.engine)
        (out / "commits.txt").write_text(
            f"Bifrost {bifrost_commit}\nWarp {WARP_COMMIT if run_warp else 'skipped'}\n"
            "TickerQ 10.3.0\nHangfire 1.8.25 (Hangfire.PostgreSql 1.21.1)\n"
            f"Restate {RESTATE_IMAGE + ' (Restate.Sdk 0.5.0 community .NET SDK; ' + RESTATE_GO_SDK + ' official Go SDK)' if need_restate else 'skipped'}\n"
            f"DBOS {DBOS_SDK if need_dbos else 'skipped'}\n"
            f"PostgreSQL {POSTGRES_IMAGE}\n",
            encoding="utf-8",
        )
        if run_restate:
            verify_restate_durability(args.engine, dotnet, external_dll, args.restate_modes, out)
        run_parity_preflight(
            args,
            out,
            host,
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
        )
        if suites:
            host["suite_preflight"] = runner.preflight()
            save_host_json(out, host)
            if host["suite_preflight"]["failures"] and not args.allow_unverified_barrier:
                raise RuntimeError("Suite preflight failed: " + "; ".join(host["suite_preflight"]["failures"]))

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

        def drive(*cmd: object) -> None:
            run_driver([*pin, *map(str, cmd)], env=env)

        def run_block(block: str, rnd: int) -> None:
            target = out / f"{block}.r{rnd}.csv"
            if block in ("restate", "restate-latency"):
                modes, depths = (args.restate_modes, args.depths) if block == "restate" else (LATENCY_RESTATE_MODES, "64")
                drive(dotnet, external_dll, "--restate", args.engine, RESTATE_IMAGE, modes, depths, target, "1", args.store_cpus)
                return
            pg = Postgres(args.engine, args.store_cpus, out, args.wal_segment_mb, args.warm_wal)
            try:
                if block == "bifrost":
                    drive(dotnet, bifrost_dll, pg.conn, args.bifrost_modes, args.bifrost_policies, args.depths, target, "1")
                elif block == "bifrost-workflow":
                    drive(dotnet, bifrost_workflow_dll, pg.conn, args.bifrost_workflow_depths, target)
                elif block == "bifrost-server":
                    drive(dotnet, bifrost_server_dll, pg.conn, "drain", args.depths, target)
                elif block == "bifrost-server-keyed":
                    drive(dotnet, bifrost_server_dll, pg.conn, "keyed", args.depths, target)
                    verify_keyed_server_output(target)
                elif block == "bifrost-server-latency":
                    drive(dotnet, bifrost_server_dll, pg.conn, "latency", "64", target)
                elif block == "bifrost-server-workflow" or block in portable_arm_blocks:
                    drive(dotnet, bifrost_server_dll, pg.conn, block.removeprefix("bifrost-server-"), args.bifrost_server_workflow_depths, target)
                elif block == "external":
                    drive(dotnet, external_dll, pg.conn, args.external_modes, args.depths, target)
                elif block in inngest_modes:
                    run_inngest(args, pg, block, pin, target, rnd)
                elif block == "dbos":
                    # DBOS runs as a Go process (no official .NET SDK); fresh database per cell.
                    drive(dbos_bin, pg.url, args.dbos_modes, args.depths, target)
                elif block == "warp":
                    run_warp_round(pg, dotnet, warp_dll, out, args.depths, rnd, pin, env)
                elif block == "bifrost-latency":
                    drive(dotnet, bifrost_dll, pg.conn, "latency", LATENCY_BIFROST_POLICIES, "64", target, "1")
                elif block == "external-latency":
                    drive(dotnet, external_dll, pg.conn, LATENCY_EXTERNAL_MODES, "64", target)
                elif block == "dbos-latency":
                    drive(dbos_bin, pg.url, LATENCY_DBOS_MODES, "64", target)
            finally:
                pg.close()

        strict = waits_for_host(lock)
        patience = MAX_SETTLE_S if strict else 0.0
        for rnd in range(1, args.repeats + 1):
            if any(r["round"] == rnd and (rnd < (args.resume_from_round or 1) or is_clean(r) and rnd not in unfit_rounds(host)) for r in host["rounds"]):
                continue
            supersede(out, host, rnd)
            order = in_round_order(args.seed, rnd, lambda rng: rng.sample(blocks, len(blocks)))
            suite_order = runner.order(args.seed, rnd) if suites else []
            PIN_MODES.clear()
            record = {"round": rnd, "order": order, "suite_order": [name for name, _ in suite_order], "started_utc": utc_now(),
                      "host_fit": host_fit(args.block_cooldown_seconds, patience, [r for r in host["rounds"] if r.get("finished_utc")]),
                      "busy_cpus": {}, "block_sha256": {}, "failed_blocks": [], "failures": {}}
            host["rounds"] = sorted([*host["rounds"], record], key=lambda r: r["round"])
            save_host_json(out, host)
            if strict:
                for error in host_fit_errors(record["host_fit"], args.store_cpus, args.worker_cpus):
                    print(f"warning: this round cannot qualify: {error}", flush=True)
                if drifted := drifted_rounds([r for r in host["rounds"] if r is record or r.get("finished_utc")]):
                    print(f"warning: the fsync times of the rounds {drifted} and of the others differ by more than the factor {MAX_FSYNC_RATIO}, so the session cannot qualify with both", flush=True)
            print(f"=== round {rnd}/{args.repeats}: {' -> '.join([*order, *record['suite_order']])}", flush=True)
            env["BENCH_ROUND"] = str(rnd)
            for block, run in [*((b, lambda b=b: run_block(b, rnd)) for b in order), *((b, lambda b=b, c=c: runner.run(b, c, rnd)) for b, c in suite_order)]:
                busy = record["busy_cpus"][block] = settle(args.block_cooldown_seconds, patience)
                if strict and (error := "".join(busy_errors(busy))):
                    print(f"warning: this round cannot qualify: {error} before the block {block}", flush=True)
                prior = block_samples(out, rnd)
                before = time.time() - time.monotonic()
                try:
                    if digest := run():
                        record["block_sha256"][block] = digest
                except (subprocess.SubprocessError, OSError, ValueError, RuntimeError) as error:
                    # One failed block costs its own cells, not the session; the round log records it.
                    record["failed_blocks"].append(block)
                    record["failures"][block] = failure_text(error)
                    folder = quarantine(out, "failed", rnd, block, prior)
                    print(f"block {block} failed in round {rnd}: {failure_text(error)} (files in {folder})", flush=True)
                finally:
                    remove_session_containers(args.engine)
                    try:
                        check_block_clock(out, rnd, block, before, prior)
                    except BaseException:
                        record["block_sha256"].pop(block, None)
                        raise
                    finally:
                        save_host_json(out, host)
            check_drivers(out, host)
            record.update(finished_utc=utc_now(), pin_modes=sorted(PIN_MODES))
            save_host_json(out, host)

    host["finished_utc"] = utc_now()
    host["loadavg_end"] = Path("/proc/loadavg").read_text().strip()
    save_host_json(out, host)
    if suites:
        runner.report(exclusions, host["suite_preflight"])
    if run_baseline:
        for name in ("bifrost", "bifrost-workflow", "bifrost-server", "bifrost-server-keyed", "bifrost-server-workflow",
                     *(f"bifrost-server-{arm}" for arm in PORTABLE_SERVER_ARMS), "external",
                     *(mode for mode in inngest_modes if mode != "inngest-latency"), "dbos", "restate"):
            merge_rounds(out, name, args.repeats)
        write_unified_csv(out)
        write_summary_csv(out)
        write_latency_csv(out)
    failed = [f"{block} (round {r['round']})" for r in host["rounds"] for block in r["failed_blocks"]]
    if failed:
        print(f"{len(failed)} failed block(s): {', '.join(failed)}", flush=True)
    unfit = unfit_rounds(host)
    for rnd, errors in unfit.items():
        print(f"round {rnd} cannot qualify because of its host, and it can run again with --resume-from-round {rnd}: {'; '.join(errors)}", flush=True)
    for error in fixed:
        print(f"this session cannot qualify: {error}", flush=True)
    return 3 if failed else 4 if unfit or fixed else 0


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
        return int(pg.psql("SELECT coalesce(sum(fsyncs), 0)::bigint FROM pg_stat_io WHERE object = 'wal' AND context = 'normal'").strip())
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


def run_warp_round(pg: Postgres, dotnet: str, warp_dll: Path, out: Path, depths_csv: str, rnd: int, pin: list[str], env: dict[str, str]) -> None:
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
                    str(warp_dll),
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
                run_driver(cmd, env=env)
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


if __name__ == "__main__":
    raise SystemExit(main())
