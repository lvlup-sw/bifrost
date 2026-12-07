#!/usr/bin/env python3
"""Run matched PostgreSQL 16 dispatch benchmarks across Strategos, Warp, TickerQ, and Hangfire."""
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
HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
STRATEGOS_PROJ = HERE / "StrategosBench/StrategosBench.csproj"
EXTERNAL_PROJ = HERE / "ExternalSchedulersBench/ExternalSchedulersBench.csproj"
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
    parser.add_argument("--strategos-modes", default="default,strict4", help="Strategos dispatcher modes.")
    parser.add_argument("--external-modes", default="all", help="TickerQ / Hangfire modes (or 'none' to skip).")
    parser.add_argument("--skip-warp", action="store_true", help="Skip cloning and running upstream Warp.Comparison.")
    parser.add_argument("--dotnet", default="dotnet")
    parser.add_argument("--engine", default="podman", help="Container runtime (podman or docker).")
    args = parser.parse_args()

    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=False)
    dotnet = shutil.which(args.dotnet)
    if not dotnet:
        raise RuntimeError(".NET 10 SDK is required")

    env = {**os.environ, "DOTNET_PROCESSOR_COUNT": "4"}
    strategos_commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()

    run_build(dotnet, STRATEGOS_PROJ, ROOT, out / "strategos-build.log", env)
    strategos_dll = HERE / "StrategosBench/bin/Release/net10.0/StrategosBench.dll"

    external_dll = None
    if args.external_modes.lower() != "none":
        run_build(dotnet, EXTERNAL_PROJ, HERE / "ExternalSchedulersBench", out / "external-build.log", env)
        external_dll = HERE / "ExternalSchedulersBench/bin/Release/net10.0/ExternalSchedulersBench.dll"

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
            f"Strategos {strategos_commit}\nWarp {WARP_COMMIT if not args.skip_warp else 'skipped'}\n"
            "TickerQ 10.3.0\nHangfire 1.8.25 (Hangfire.PostgreSql 1.21.1)\n",
            encoding="utf-8",
        )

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

            strategos_csv = out / "strategos.csv"
            subprocess.run(
                [dotnet, str(strategos_dll), host_conn, args.strategos_modes, "all", args.depths, str(strategos_csv)],
                check=True,
                env=env,
            )

            external_csv = out / "external.csv"
            if external_dll is not None:
                subprocess.run(
                    [dotnet, str(external_dll), host_conn, args.external_modes, args.depths, str(external_csv)],
                    check=True,
                    env=env,
                )

            warp_out = out / "warp"
            if not args.skip_warp:
                warp_out.mkdir(exist_ok=True)
                depths = [int(x) for x in args.depths.split(",") if x.strip()]
                for arm in ("warp-dispatcher", "warp-dispatcher-prefetch"):
                    for size in depths:
                        db_name = f"cmp_{arm.replace('-', '_')}_w4_{size}"
                        subprocess.run([*psql, f"DROP DATABASE IF EXISTS {db_name}; CREATE DATABASE {db_name};"], check=True)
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
                                f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname='{db_name}' AND pid <> pg_backend_pid();"
                                f" DROP DATABASE IF EXISTS {db_name};",
                            ],
                            check=True,
                        )
                    if 20000 in depths:
                        db_name = f"cmp_{arm.replace('-', '_')}_w10_20000"
                        subprocess.run([*psql, f"DROP DATABASE IF EXISTS {db_name}; CREATE DATABASE {db_name};"], check=True)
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
                                f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname='{db_name}' AND pid <> pg_backend_pid();"
                                f" DROP DATABASE IF EXISTS {db_name};",
                            ],
                            check=True,
                        )
        finally:
            subprocess.run([args.engine, "rm", "-f", cid], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)

    write_unified_csv(out)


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
    ]
    rows: list[dict[str, object]] = []
    strategos_csv = out / "strategos.csv"
    if strategos_csv.exists():
        with strategos_csv.open(encoding="utf-8") as f:
            for r in csv.DictReader(f):
                rows.append(
                    {
                        "family": "Strategos",
                        "arm": f"Strategos {r['policy']}",
                        "mode": r["mode"],
                        "jobs": r["jobs"],
                        "drain_s": r["drain_s"],
                        "drain_per_s": r["drain_per_s"],
                        "event_per_s": r["event_per_s"],
                        "commits_per_job": r["commits_per_job"],
                        "stmts_per_job": r["stmts_per_job"],
                        "wal_b_per_job": r["wal_b_per_job"],
                        "db_ms_per_job": r["db_ms_per_job"],
                    }
                )
    external_csv = out / "external.csv"
    if external_csv.exists():
        with external_csv.open(encoding="utf-8") as f:
            for r in csv.DictReader(f):
                family = "Hangfire" if r["engine"].startswith("Hangfire") else "TickerQ"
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
                }
            )
    with unified.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)


if __name__ == "__main__":
    main()
