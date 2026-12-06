"""Run on a local Linux host with .NET 10, Git and Podman. Pass a new results directory."""
import argparse
import os
import re
from pathlib import Path
import secrets
import shutil
import subprocess
import tempfile
import time

WARP = "128ac1bbc9cf67f121446175766ab0557001d1e7"
HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
TEST_PROJECT = Path("tests/Bifrost.Durable.Tests")
TEST_DLL = TEST_PROJECT / "bin/Release/net10.0/Strategos.Durable.Tests.dll"
WARP_PROJECT = Path("src/benchmarks/Warp.Comparison")
WARP_DLL = WARP_PROJECT / "bin/Release/net10.0/Warp.Comparison.dll"


def build(dotnet, repo, project, log):
    with log.open("w") as output:
        subprocess.run([dotnet, "build", project, "-c", "Release", "-m:1", "--nologo"],
                       cwd=repo, stdout=output, stderr=subprocess.STDOUT, check=True)


def require_passes(log, count):
    summary = log.read_text()
    if not re.search(rf"^\s*succeeded:\s*{count}\s*$", summary, re.MULTILINE):
        raise RuntimeError(f"Expected {count} passing tests in {log}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("--dotnet", default="dotnet")
    parser.add_argument("--engine", default="podman")
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir()
    dotnet = shutil.which(args.dotnet)
    if not dotnet:
        raise RuntimeError(".NET SDK is required")
    env = {**os.environ, "DOTNET_PROCESSOR_COUNT": "4"}
    with tempfile.TemporaryDirectory() as tmp:
        bifrost, warp = Path(tmp) / "bifrost", Path(tmp) / "warp"
        subprocess.run(["git", "clone", "--quiet", "--local", ROOT, bifrost], check=True)
        bifrost_commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=bifrost, text=True).strip()
        (out / "commits.txt").write_text(f"Bifrost {bifrost_commit}\nWarp {WARP}\n")
        subprocess.run(["git", "apply", HERE / "indexed.patch", HERE / "indexed-tests.patch"], cwd=bifrost, check=True)
        shutil.copy(HERE / "GrantDepthExperiment.cs", bifrost / TEST_PROJECT)
        shutil.copy(HERE / "GrantBatchRecovery.cs", bifrost / TEST_PROJECT)
        shutil.copy(HERE / "HostedGrantExperiment.cs", bifrost / TEST_PROJECT)
        build(dotnet, bifrost, TEST_PROJECT, out / "bifrost-build.log")
        with (out / "batch-crash.log").open("w") as log:
            subprocess.run(["bash", "scripts/benchmarks/verify-postgresql-grant-recovery.sh",
                            "IndexedGrantAndCompletionBatchesRecoverTogether"], cwd=bifrost, check=True,
                           stdout=log, stderr=subprocess.STDOUT, env={**env, "BENCH_SCHEMA": str(HERE / "indexed.sql"),
                           "CONTAINER_ENGINE": args.engine, "PATH": str(Path(dotnet).parent) + os.pathsep + env["PATH"]})
        require_passes(out / "batch-crash.log", 1)
        subprocess.run(["git", "clone", "--quiet", "https://github.com/moberghr/warp.git", warp], check=True)
        subprocess.run(["git", "checkout", "--quiet", "--detach", WARP], cwd=warp, check=True)
        for project in ("Warp.Core", "Warp.Worker", "providers/Warp.Provider.PostgreSql"):
            name = Path(project).name + ".csproj"
            path = warp / "src/core" / project / name
            path.write_text(path.read_text().replace("net10.0;net11.0", "net10.0"))
        build(dotnet, warp, WARP_PROJECT / "Warp.Comparison.csproj", out / "warp-build.log")
        password = secrets.token_hex(24)
        engine = args.engine
        cid = subprocess.check_output(
            [engine, "run", "-d", "--cpus=2", "--memory=4g", "-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD",
             "docker.io/library/postgres:16", "-c", "shared_preload_libraries=pg_stat_statements",
             "-c", "pg_stat_statements.track_planning=on"],
            text=True, env={**env, "POSTGRES_PASSWORD": password}).strip()
        try:
            for _ in range(150):
                if subprocess.run([engine, "exec", cid, "pg_isready", "-h", "127.0.0.1", "-U", "postgres"],
                                  stdout=subprocess.DEVNULL).returncode == 0:
                    break
                time.sleep(.2)
            psql = [engine, "exec", cid, "psql", "-U", "postgres", "-XAtq", "-v", "ON_ERROR_STOP=1", "-c"]
            subprocess.run([*psql, "CREATE EXTENSION pg_stat_statements"], check=True)
            settings = subprocess.check_output([*psql, "SELECT version(),current_setting('fsync'),"
                                                "current_setting('synchronous_commit'),current_setting('full_page_writes')"], text=True)
            if not settings.strip().endswith("|on|on|on"):
                raise RuntimeError("Unexpected durability settings")
            (out / "postgres.txt").write_text(settings)
            port = subprocess.check_output([engine, "port", cid, "5432/tcp"], text=True).strip().rsplit(":", 1)[1]
            def create(db):
                subprocess.run([engine, "exec", cid, "createdb", "-U", "postgres", db], check=True)
                return f"Host=127.0.0.1;Port={port};Database={db};Username=postgres;Password={password}"

            filters = ("ColdKeyJoinsAfterAnOpenGrantBatch|IndexedTurnSkipsExpiredKeyAndStripeHeads|GrantNextHonorsTenantAndKeyTurnsBusyFencesAndCapacity|"
                       "ConcurrentNextGrantsRespectEachActiveCap|DeferredOwnerAndExpiredExternalCutoffDoNotMintAReceipt")
            with (out / "index-fairness.log").open("w") as log:
                subprocess.run([dotnet, bifrost / TEST_DLL, "--maximum-parallel-tests", "1", "--treenode-filter",
                                "/*/*/PostgresAllocatorTests/(" + filters + ")"], stdout=log, stderr=subprocess.STDOUT,
                               check=True, env={**env, "STRATEGOS_ALLOCATION_TEST_CONN": create("index_tests"),
                               "BIFROST_TEST_INDEXED_TURNS": "1", "BENCH_SCHEMA": str(HERE / "indexed.sql"),
                               "BIFROST_PG_DISPATCH_CSV": str(out / "index-test")})
            require_passes(out / "index-fairness.log", 8)
            for size in (64, 2048, 20000):
                for arm in ("warp-dispatcher", "warp-single-worker", "warp-dispatcher-prefetch"):
                    name = "w" + str(size) + arm.replace("-", "")
                    with (out / (name + ".log")).open("w") as log:
                        result = subprocess.run([dotnet, warp / WARP_DLL, "run", "--engine=" + arm, "--job=noop",
                                                 f"--jobs={size}", "--workers=4", "--servers=1", "--conn=" + create(name),
                                                 "--out=" + str(out / (name + ".json"))],
                                                env=env, stdout=log, stderr=subprocess.STDOUT)
                    if result.returncode:
                        raise RuntimeError(f"{name} failed; see its log")
            with (out / "hosted64.log").open("w") as log:
                subprocess.run([dotnet, bifrost / TEST_DLL, "--treenode-filter", "/*/*/WorkflowCoordinatorTests/DrainHostedGrantNext"],
                               stdout=log, stderr=subprocess.STDOUT, check=True, env={**env,
                               "STRATEGOS_ALLOCATION_TEST_CONN": create("hosted64"), "BENCH_JOBS": "64",
                               "BIFROST_PG_DISPATCH_CSV": str(out / "hosted64.csv")})
            require_passes(out / "hosted64.log", 1)
            with (out / "bifrost.csv").open("w") as results:
                results.write("jobs,indexed,grant_batch,completion_batch,grant_tx,completion_tx,drain_s,"
                              "drain_per_s,commit_window_per_s,persisted_window_per_s\n")
                for size in (64, 2048, 20000):
                    for idx, grant, finish in ((1, 4, 4), (1, 1, 1), (1, 4, 1), (1, 1, 4), (0, 1, 1)):
                        name = f"b{size}i{idx}g{grant}f{finish}"
                        conn = create(name)
                        create(name + "_warm")
                        output = out / (name + ".csv")
                        config = {**env, "STRATEGOS_ALLOCATION_TEST_CONN": conn, "BENCH_INDEX": str(idx),
                                  "BENCH_GRANTS": str(grant), "BENCH_COMPLETIONS": str(finish), "BENCH_JOBS": str(size),
                                  "BIFROST_PG_DISPATCH_CSV": str(output), "BENCH_SCHEMA": str(HERE / "indexed.sql")}
                        with (out / (name + ".log")).open("w") as log:
                            subprocess.run([dotnet, bifrost / TEST_DLL, "--treenode-filter", "/*/*/GrantDepthExperiment/Drain"],
                                           env=config, stdout=log, stderr=subprocess.STDOUT, check=True)
                        results.write(output.read_text())
                        results.flush()
        finally:
            subprocess.run([engine, "rm", "-fv", cid], check=True)


if __name__ == "__main__":
    main()
