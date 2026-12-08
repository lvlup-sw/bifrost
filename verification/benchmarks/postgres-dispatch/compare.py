#!/usr/bin/env python3
"""Run matched durable dispatch benchmarks across Bifrost, Warp, TickerQ, Hangfire, Restate, and DBOS."""
import argparse
import csv
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import tempfile
import time

WARP_COMMIT = "128ac1bbc9cf67f121446175766ab0557001d1e7"
RESTATE_IMAGE = "docker.io/restatedev/restate:1.8.1"
HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
BIFROST_PROJ = HERE / "BifrostBench/BifrostBench.csproj"
EXTERNAL_PROJ = HERE / "ExternalSchedulersBench/ExternalSchedulersBench.csproj"
DBOS_DIR = HERE / "DbosBench"
DBOS_SDK = "dbos-transact-golang v1.10.0"
WARP_PROJ = Path("src/benchmarks/Warp.Comparison/Warp.Comparison.csproj")
WARP_DLL = Path("src/benchmarks/Warp.Comparison/bin/Release/net10.0/Warp.Comparison.dll")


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


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path, help="New directory for benchmark CSVs, JSONs, and logs.")
    parser.add_argument("--depths", default="64,2048,20000", help="Comma-separated backlog sizes.")
    parser.add_argument("--bifrost-modes", default="default,strict4", help="Bifrost dispatcher modes (or 'none' to skip).")
    parser.add_argument("--external-modes", default="all", help="TickerQ / Hangfire modes (or 'none' to skip).")
    parser.add_argument("--restate-modes", default="all", help="Restate modes (or 'none' to skip).")
    parser.add_argument("--dbos-modes", default="all", help="DBOS modes (or 'none' to skip). Needs Go 1.26+.")
    parser.add_argument("--go", default="go")
    parser.add_argument("--skip-warp", action="store_true", help="Skip cloning and running upstream Warp.Comparison.")
    parser.add_argument("--dotnet", default="dotnet")
    parser.add_argument("--engine", default="podman", help="Container runtime (podman or docker).")
    parser.add_argument(
        "--repeats",
        type=int,
        default=5,
        help="Runs per Bifrost, Restate, and DBOS cell; summary.csv reports the median drain and its range.",
    )
    args = parser.parse_args()

    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=False)
    dotnet = shutil.which(args.dotnet)
    if not dotnet:
        raise RuntimeError(".NET 10 SDK is required")

    env = {**os.environ, "DOTNET_PROCESSOR_COUNT": "4"}
    bifrost_commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()

    bifrost_dll = None
    if args.bifrost_modes.lower() != "none":
        run_build(dotnet, BIFROST_PROJ, ROOT, out / "bifrost-build.log", env)
        bifrost_dll = HERE / "BifrostBench/bin/Release/net10.0/BifrostBench.dll"

    external_dll = None
    if args.external_modes.lower() != "none" or args.restate_modes.lower() != "none":
        run_build(dotnet, EXTERNAL_PROJ, HERE / "ExternalSchedulersBench", out / "external-build.log", env)
        external_dll = HERE / "ExternalSchedulersBench/bin/Release/net10.0/ExternalSchedulersBench.dll"

    dbos_bin = None
    if args.dbos_modes.lower() != "none":
        go = shutil.which(args.go)
        if not go:
            raise RuntimeError("Go 1.26+ is required for the DBOS arm (or pass --dbos-modes none)")
        dbos_bin = out / "dbosbench"
        with (out / "dbos-build.log").open("w", encoding="utf-8") as log:
            subprocess.run([go, "build", "-trimpath", "-o", str(dbos_bin), "."], cwd=DBOS_DIR, stdout=log, stderr=subprocess.STDOUT, check=True)
        go_version = subprocess.check_output([go, "version"], text=True).strip()

    with tempfile.TemporaryDirectory() as tmp:
        warp_dir = Path(tmp) / "warp"
        if not args.skip_warp:
            subprocess.run(["git", "clone", "--quiet", "https://github.com/moberghr/warp.git", str(warp_dir)], check=True)
            subprocess.run(["git", "checkout", "--quiet", "--detach", WARP_COMMIT], cwd=warp_dir, check=True)
            for proj in ("Warp.Core", "Warp.Worker", "providers/Warp.Provider.PostgreSql"):
                name = Path(proj).name + ".csproj"
                cs = warp_dir / "src/core" / proj / name
                cs.write_text(cs.read_text(encoding="utf-8").replace("net10.0;net11.0", "net10.0"), encoding="utf-8")
            run_build(dotnet, WARP_PROJ, warp_dir, out / "warp-build.log", env)

        (out / "commits.txt").write_text(
            f"Bifrost {bifrost_commit}\nWarp {WARP_COMMIT if not args.skip_warp else 'skipped'}\n"
            "TickerQ 10.3.0\nHangfire 1.8.25 (Hangfire.PostgreSql 1.21.1)\n"
            f"Restate {RESTATE_IMAGE if args.restate_modes.lower() != 'none' else 'skipped'} (Restate.Sdk 0.5.0)\n"
            f"DBOS {DBOS_SDK + ' (' + go_version + ')' if dbos_bin is not None else 'skipped'}\n",
            encoding="utf-8",
        )

        need_pg = bifrost_dll is not None or args.external_modes.lower() != "none" or not args.skip_warp or dbos_bin is not None
        cid = None
        if need_pg:
            password = secrets.token_hex(20)
            cid = subprocess.check_output(
                [
                    args.engine,
                    "run",
                    "-d",
                    "--cpus=2",
                    "--memory=4g",
                    "-p",
                    "127.0.0.1::5432",
                    "-e",
                    f"POSTGRES_PASSWORD={password}",
                    "docker.io/library/postgres:16",
                    "-c",
                    "max_connections=300",
                    "-c",
                    "fsync=on",
                    "-c",
                    "synchronous_commit=on",
                    "-c",
                    "full_page_writes=on",
                    "-c",
                    "shared_preload_libraries=pg_stat_statements",
                    "-c",
                    "pg_stat_statements.track=all",
                    "-c",
                    "pg_stat_statements.track_planning=on",
                ],
                text=True,
                env=env,
            ).strip()

        try:
            if cid is not None:
                psql = [args.engine, "exec", cid, "psql", "-U", "postgres", "-XAtq", "-v", "ON_ERROR_STOP=1", "-c"]
                for _ in range(150):
                    ready = subprocess.run(
                        [args.engine, "exec", cid, "psql", "-U", "postgres", "-q", "-c", "CREATE EXTENSION IF NOT EXISTS pg_stat_statements"],
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                    )
                    if ready.returncode == 0:
                        break
                    time.sleep(0.25)
                else:
                    raise RuntimeError("PostgreSQL 16 container did not initialize in time.")

                settings = subprocess.check_output(
                    [*psql, "SELECT version(),current_setting('fsync'),current_setting('synchronous_commit'),current_setting('full_page_writes')"],
                    text=True,
                )
                if not settings.strip().endswith("|on|on|on"):
                    raise RuntimeError(f"Unexpected PostgreSQL durability settings: {settings}")
                (out / "postgres.txt").write_text(settings, encoding="utf-8")

                port = subprocess.check_output([args.engine, "port", cid, "5432/tcp"], text=True).strip().rsplit(":", 1)[1]
                host_conn = f"Host=127.0.0.1;Port={port};Username=postgres;Password={password}"

                bifrost_csv = out / "bifrost.csv"
                if bifrost_dll is not None:
                    subprocess.run(
                        [dotnet, str(bifrost_dll), host_conn, args.bifrost_modes, "all", args.depths, str(bifrost_csv), str(args.repeats)],
                        check=True,
                        env=env,
                    )

                external_csv = out / "external.csv"
                if external_dll is not None and args.external_modes.lower() != "none":
                    subprocess.run(
                        [dotnet, str(external_dll), host_conn, args.external_modes, args.depths, str(external_csv)],
                        check=True,
                        env=env,
                    )

                if dbos_bin is not None:
                    # DBOS runs as a Go process (no official .NET SDK); same container, fresh database per cell.
                    subprocess.run(
                        [str(dbos_bin), f"postgres://postgres:{password}@127.0.0.1:{port}", args.dbos_modes, args.depths, str(out / "dbos.csv"), str(args.repeats)],
                        check=True,
                        env={**env, "GOMAXPROCS": "4"},
                    )

                warp_out = out / "warp"
                if not args.skip_warp:
                    warp_out.mkdir(exist_ok=True)
                    depths = [int(x) for x in args.depths.split(",") if x.strip()]
                    for arm in ("warp-dispatcher", "warp-dispatcher-prefetch"):
                        for size in depths:
                            db_name = f"cmp_{arm.replace('-', '_')}_w4_{size}"
                            subprocess.run([*psql, f"DROP DATABASE IF EXISTS {db_name}", "-c", f"CREATE DATABASE {db_name}"], check=True)
                            subprocess.run(
                                [
                                    dotnet,
                                    str(warp_dir / WARP_DLL),
                                    "run",
                                    f"--engine={arm}",
                                    "--job=noop",
                                    f"--jobs={size}",
                                    "--servers=1",
                                    "--workers=4",
                                    f"--conn={host_conn};Database={db_name}",
                                    f"--out={warp_out / f'{arm}_w4_{size}.json'}",
                                ],
                                check=True,
                                env=env,
                            )
                            subprocess.run(
                                [
                                    *psql,
                                    f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname='{db_name}' AND pid <> pg_backend_pid()",
                                    "-c",
                                    f"DROP DATABASE IF EXISTS {db_name}",
                                ],
                                check=True,
                            )
                        if 20000 in depths:
                            db_name = f"cmp_{arm.replace('-', '_')}_w10_20000"
                            subprocess.run([*psql, f"DROP DATABASE IF EXISTS {db_name}", "-c", f"CREATE DATABASE {db_name}"], check=True)
                            subprocess.run(
                                [
                                    dotnet,
                                    str(warp_dir / WARP_DLL),
                                    "run",
                                    f"--engine={arm}",
                                    "--job=noop",
                                    "--jobs=20000",
                                    "--servers=1",
                                    "--workers=10",
                                    f"--conn={host_conn};Database={db_name}",
                                    f"--out={warp_out / f'{arm}_w10_20000.json'}",
                                ],
                                check=True,
                                env=env,
                            )
                            subprocess.run(
                                [
                                    *psql,
                                    f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname='{db_name}' AND pid <> pg_backend_pid()",
                                    "-c",
                                    f"DROP DATABASE IF EXISTS {db_name}",
                                ],
                                check=True,
                            )
        finally:
            if cid is not None:
                subprocess.run([args.engine, "rm", "-f", cid], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)

    if external_dll is not None and args.restate_modes.lower() != "none":
        restate_cfg = subprocess.check_output(
            [args.engine, "run", "--rm", "-e", "RESTATE_WORKER__RULE_BOOK_POLL_INTERVAL=5ms", RESTATE_IMAGE, "--dump-config"],
            text=True,
            env=env,
        )
        if "rocksdb-disable-wal-fsync = false" not in restate_cfg or "rocksdb-disable-wal = false" not in restate_cfg:
            raise RuntimeError("Unexpected Restate WAL durability configuration.")
        (out / "restate.txt").write_text(restate_cfg, encoding="utf-8")
        restate_csv = out / "restate.csv"
        subprocess.run(
            [
                dotnet,
                str(external_dll),
                "--restate",
                args.engine,
                RESTATE_IMAGE,
                args.restate_modes,
                args.depths,
                str(restate_csv),
                str(args.repeats),
            ],
            check=True,
            env=env,
        )

    write_unified_csv(out)
    write_summary_csv(out)


def write_summary_csv(out: Path) -> None:
    """Collapse repeated runs into one row per cell: median drain, its range, and the median run's other columns."""
    unified = out / "unified.csv"
    if not unified.exists():
        return
    groups: dict[tuple[str, str, str, str], list[dict[str, str]]] = {}
    with unified.open(encoding="utf-8") as f:
        for r in csv.DictReader(f):
            groups.setdefault((r["family"], r["arm"], r["mode"], r["jobs"]), []).append(r)
    fieldnames = [
        "family",
        "arm",
        "mode",
        "jobs",
        "runs",
        "drain_s_median",
        "drain_s_min",
        "drain_s_max",
        "drain_per_s_median",
        "event_per_s",
        "first_handler_s",
        "commits_per_job",
        "stmts_per_job",
        "wal_b_per_job",
        "db_ms_per_job",
    ]
    with (out / "summary.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        for (family, arm, mode, jobs), runs in groups.items():
            ordered = sorted(runs, key=lambda r: float(r["drain_s"]))
            median = ordered[(len(ordered) - 1) // 2]
            drain = float(median["drain_s"])
            w.writerow(
                {
                    "family": family,
                    "arm": arm,
                    "mode": mode,
                    "jobs": jobs,
                    "runs": len(ordered),
                    "drain_s_median": f"{drain:.4f}",
                    "drain_s_min": ordered[0]["drain_s"],
                    "drain_s_max": ordered[-1]["drain_s"],
                    "drain_per_s_median": f"{int(jobs) / drain:.1f}",
                    "event_per_s": median["event_per_s"],
                    "first_handler_s": median.get("first_handler_s", ""),
                    "commits_per_job": median["commits_per_job"],
                    "stmts_per_job": median["stmts_per_job"],
                    "wal_b_per_job": median["wal_b_per_job"],
                    "db_ms_per_job": median["db_ms_per_job"],
                }
            )


def write_unified_csv(out: Path) -> None:
    unified = out / "unified.csv"
    fieldnames = [
        "family",
        "arm",
        "mode",
        "jobs",
        "drain_s",
        "drain_per_s",
        "event_per_s",
        "commits_per_job",
        "stmts_per_job",
        "wal_b_per_job",
        "db_ms_per_job",
        "first_handler_s",
        "run",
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
                        "mode": r["mode"],
                        "jobs": r["jobs"],
                        "drain_s": r["drain_s"],
                        "drain_per_s": r["drain_per_s"],
                        "event_per_s": r["event_per_s"],
                        "commits_per_job": r["commits_per_job"],
                        "stmts_per_job": r["stmts_per_job"],
                        "wal_b_per_job": r["wal_b_per_job"],
                        "db_ms_per_job": r["db_ms_per_job"],
                        "first_handler_s": r.get("first_handler_s", ""),
                        "run": r.get("run", "1"),
                    }
                )
    for ext_path in (out / "external.csv", out / "restate.csv", out / "dbos.csv"):
        if ext_path.exists():
            with ext_path.open(encoding="utf-8") as f:
                for r in csv.DictReader(f):
                    if r["engine"].startswith("Hangfire"):
                        family = "Hangfire"
                    elif r["engine"].startswith("Restate"):
                        family = "Restate"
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
                            "drain_s": r["drain_s"],
                            "drain_per_s": r["drain_per_s"],
                            "event_per_s": r["handler_per_s"],
                            "commits_per_job": r["commits_per_job"],
                            "stmts_per_job": r["stmts_per_job"],
                            "wal_b_per_job": r["wal_b_per_job"],
                            "db_ms_per_job": r["db_ms_per_job"],
                            "first_handler_s": "",
                            "run": r.get("run", "1"),
                        }
                    )
    warp_dir = out / "warp"
    if warp_dir.exists():
        for p in sorted(warp_dir.glob("*.json")):
            d = json.loads(p.read_text(encoding="utf-8"))
            drain_rate = d["jobs"] / d["drainSeconds"]
            rows.append(
                {
                    "family": "Warp",
                    "arm": f"{d['engine']}-w{d['workers']}",
                    "mode": f"w{d['workers']}",
                    "jobs": d["jobs"],
                    "drain_s": f"{d['drainSeconds']:.4f}",
                    "drain_per_s": f"{drain_rate:.1f}",
                    "event_per_s": f"{d['jobsPerSecondFirstToLast']:.1f}",
                    "commits_per_job": f"{d['commitsPerJob']:.4f}",
                    "stmts_per_job": f"{d['statementsPerJob']:.3f}",
                    "wal_b_per_job": f"{d['walBytesPerJob']:.1f}",
                    "db_ms_per_job": f"{d['dbMsPerJob']:.3f}",
                    "first_handler_s": "",
                    "run": "1",
                }
            )
    with unified.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)


if __name__ == "__main__":
    main()
