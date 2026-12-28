"""Run on a local Linux host with .NET 10, Git and Podman. Pass a new results directory."""
import argparse
import os
import re
from pathlib import Path
import secrets
import sys
import shutil
import subprocess
import tempfile
import time

WARP = "128ac1bbc9cf67f121446175766ab0557001d1e7"
PROTOTYPE = "465bf23f3599fa9af901556f65b185e1767b39ea"
HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
TEST_PROJECT = Path("tests/Bifrost.Durable.Tests")
HOSTED_DLL = TEST_PROJECT / "bin/Release/net10.0/Bifrost.Durable.Tests.dll"
PROTOTYPE_DLL = TEST_PROJECT / "bin/Release/net10.0/Strategos.Durable.Tests.dll"
PROTOTYPE_CONNECTION = "STRATEGOS_ALLOCATION_TEST_CONN"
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


def stage_prototype(dotnet, repo):
    """The pin has Bifrost paths but still uses Strategos assemblies, namespaces and schema."""
    project = repo / TEST_PROJECT

    def source(name):
        return (HERE / name).read_text(encoding="utf-8").replace("bifrost_allocation", "strategos_allocation")

    patch = source("indexed.patch") + source("indexed-tests.patch")
    subprocess.run(["git", "apply", "-"], cwd=repo, input=patch, text=True, check=True)
    for name in ("indexed.sql", "batches.sql"):
        (project / name).write_text(source(name), encoding="utf-8")
    for name in ("GrantDepthExperiment.cs", "GrantDepthExperiment.Refill.cs", "GrantBatchRecovery.cs",
                 "SqlBatchRecovery.cs"):
        overlay = (source(name).replace("Bifrost.Durable.", "Strategos.Durable.")
                   .replace("Bifrost.Execution.", "Strategos.Execution.")
                   .replace("BIFROST_ALLOCATION_TEST_CONN", PROTOTYPE_CONNECTION))
        (project / name).write_text(overlay, encoding="utf-8")
    subprocess.run([dotnet, "msbuild", "eng/packaging/StagePostgresConsumer.targets", "-nologo",
                    f"-p:ConsumerDirectory={project}"], cwd=ROOT, check=True)
    return project / "indexed.sql"


def add_warp_observer(repo):
    project = repo / WARP_PROJECT
    shutil.copy(HERE / "WarpWorkerTimes.cs", project)
    entry = project / "Program.cs"
    source = entry.read_text()
    start = "using var claimSizes = new ClaimSizes();"
    stop = "var claims = claimSizes.Stop();"
    if source.count(start) != 1 or source.count(stop) != 1:
        raise RuntimeError("Pinned Warp comparison measurement window changed")
    entry.write_text(source.replace(start, start + '\nusing var workerTimes = Environment.GetEnvironmentVariable("WARP_WORKER_TIMES") == "1" ? new WarpWorkerTimes() : null;')
                     .replace(stop, stop + '\nworkerTimes?.Write(Option("out", "result.json") + ".workers.json");'))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("--refill", action="store_true", help="Run continuous refill, combined leases and SQL batches against Warp default")
    parser.add_argument("--hosted-depths", action="store_true", help="Also run the full Wolverine/Marten host at 2048 and 20000 jobs")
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
        hosted = Path(tmp) / "hosted"
        subprocess.run(["git", "clone", "--quiet", "--local", bifrost, hosted], check=True)
        build(dotnet, hosted, TEST_PROJECT, out / "hosted-build.log")
        subprocess.run(["git", "checkout", "--quiet", "--detach", PROTOTYPE], cwd=bifrost, check=True)
        (out / "commits.txt").write_text(f"Bifrost hosted {bifrost_commit}\nBifrost prototype {PROTOTYPE}\nWarp {WARP}\n")
        schema = stage_prototype(dotnet, bifrost)
        prototype_env = {**env, "BENCH_SCHEMA": str(schema)}
        build(dotnet, bifrost, TEST_PROJECT, out / "bifrost-build.log")
        cases = ["IndexedGrantAndCompletionBatchesRecoverTogether"]
        if args.refill:
            cases += ["NativeFusedGrantAndLeaseRecoverTogether", "SqlBatchSurvivesDatabaseCrash", "SqlIndexedFrontSurvivesDatabaseCrash"]
        for case in cases:
            crash_log = out / (case + ".log")
            with crash_log.open("w") as log:
                subprocess.run(["bash", "scripts/benchmarks/verify-postgresql-grant-recovery.sh", case], cwd=bifrost,
                               check=True, stdout=log, stderr=subprocess.STDOUT, env={**prototype_env,
                               "CONTAINER_ENGINE": args.engine,
                               "PATH": str(Path(dotnet).parent) + os.pathsep + env["PATH"]})
            require_passes(crash_log, 1)
        subprocess.run(["git", "clone", "--quiet", "https://github.com/moberghr/warp.git", warp], check=True)
        subprocess.run(["git", "checkout", "--quiet", "--detach", WARP], cwd=warp, check=True)
        for project in ("Warp.Core", "Warp.Worker", "providers/Warp.Provider.PostgreSql"):
            name = Path(project).name + ".csproj"
            path = warp / "src/core" / project / name
            path.write_text(path.read_text().replace("net10.0;net11.0", "net10.0"))
        if args.refill:
            add_warp_observer(warp)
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
            if args.refill:
                filters += "|SqlBatchMatchesFairRotationAndFences|ConcurrentSqlBatchesHonorLimitsAndExpiredLeases|ConcurrentHandoffsReplaceOnlyAcceptedCompletions"
            with (out / "index-fairness.log").open("w") as log:
                subprocess.run([dotnet, bifrost / PROTOTYPE_DLL, "--maximum-parallel-tests", "1", "--treenode-filter",
                                "/*/*/PostgresAllocatorTests/(" + filters + ")"], stdout=log, stderr=subprocess.STDOUT,
                               check=True, env={**prototype_env, PROTOTYPE_CONNECTION: create("index_tests"),
                               "BIFROST_TEST_INDEXED_TURNS": "1",
                               "BIFROST_PG_DISPATCH_CSV": str(out / "index-test")})
            require_passes(out / "index-fairness.log", 14 if args.refill else 8)
            warp_arms = ("warp-dispatcher",) if args.refill else ("warp-dispatcher", "warp-single-worker", "warp-dispatcher-prefetch")
            for size in (64, 2048, 20000):
                for arm in warp_arms:
                    name = "w" + str(size) + arm.replace("-", "")
                    with (out / (name + ".log")).open("w") as log:
                        result = subprocess.run([dotnet, warp / WARP_DLL, "run", "--engine=" + arm, "--job=noop",
                                                 f"--jobs={size}", "--workers=4", "--servers=1", "--conn=" + create(name),
                                                 "--out=" + str(out / (name + ".json"))],
                                                env=env, stdout=log, stderr=subprocess.STDOUT)
                    if result.returncode:
                        raise RuntimeError(f"{name} failed; see its log")
                if args.refill:
                    name = f"warp_timing{size}"
                    with (out / (name + ".log")).open("w") as log:
                        subprocess.run([dotnet, warp / WARP_DLL, "run", "--engine=warp-dispatcher", "--job=noop", f"--jobs={size}",
                                        "--workers=4", "--servers=1", "--conn=" + create(name), "--out=" + str(out / (name + ".json"))],
                                       env={**env, "WARP_WORKER_TIMES": "1"}, stdout=log, stderr=subprocess.STDOUT, check=True)
            for size in ((64, 2048, 20000) if args.hosted_depths else (64,)):
                name = f"hosted{size}"
                config = {**env, "BIFROST_ALLOCATION_TEST_CONN": create(name), "BENCH_JOBS": str(size),
                          "BIFROST_PG_DISPATCH_CSV": str(out / (name + ".csv"))}
                for stage in (("seed", "drain") if size > 64 else (None,)):
                    log_path = out / (name + (".seed.log" if stage == "seed" else ".log"))
                    with log_path.open("w") as log:
                        subprocess.run([dotnet, hosted / HOSTED_DLL, "--treenode-filter", "/*/*/WorkflowCoordinatorTests/DrainHostedGrantNext"],
                                       stdout=log, stderr=subprocess.STDOUT, check=True,
                                       env={**config, "BENCH_HOST_STAGE": stage} if stage else config)
                    require_passes(log_path, 1)
            if args.refill:
                with (out / "hosted-gaps.csv").open("w") as log:
                    subprocess.run([sys.executable, HERE / "release_trace.py", out / "hosted64.csv"], stdout=log, check=True)
                run_refill(dotnet, bifrost, out, prototype_env, create)
                return
            with (out / "bifrost.csv").open("w") as results:
                results.write("jobs,indexed,grant_batch,completion_batch,grant_tx,completion_tx,drain_s,"
                              "drain_per_s,commit_window_per_s,persisted_window_per_s\n")
                for size in (64, 2048, 20000):
                    for idx, grant, finish in ((1, 4, 4), (1, 1, 1), (1, 4, 1), (1, 1, 4), (0, 1, 1)):
                        name = f"b{size}i{idx}g{grant}f{finish}"
                        conn = create(name)
                        create(name + "_warm")
                        output = out / (name + ".csv")
                        config = {**prototype_env, PROTOTYPE_CONNECTION: conn, "BENCH_INDEX": str(idx),
                                  "BENCH_GRANTS": str(grant), "BENCH_COMPLETIONS": str(finish), "BENCH_JOBS": str(size),
                                  "BIFROST_PG_DISPATCH_CSV": str(output)}
                        with (out / (name + ".log")).open("w") as log:
                            subprocess.run([dotnet, bifrost / PROTOTYPE_DLL, "--treenode-filter", "/*/*/GrantDepthExperiment/Drain"],
                                           env=config, stdout=log, stderr=subprocess.STDOUT, check=True)
                        results.write(output.read_text())
                        results.flush()
        finally:
            subprocess.run([engine, "rm", "-fv", cid], check=True)


def run_refill(dotnet, bifrost, out, env, create):
    with (out / "refill.csv").open("w") as results:
        results.write("jobs,arm,drain_seconds,drain_per_s,persisted_per_s,idle_slot_seconds,idle_slot_percent,"
                      "grant_commits,separate_lease_commits,completion_or_handoff_commits,short_grant_visits\n")
        for size in (64, 2048, 20000):
            for arm in ("wave", "refill", "fused", "sql", "handoff", "front", "fronthandoff"):
                name = f"{arm}{size}"
                conn = create(name)
                create(name + "_warm")
                output = out / (name + ".csv")
                log_path = out / (name + ".log")
                with log_path.open("w") as log:
                    subprocess.run([dotnet, bifrost / PROTOTYPE_DLL, "--treenode-filter", "/*/*/GrantDepthExperiment/Drain"],
                                   env={**env, PROTOTYPE_CONNECTION: conn, "BENCH_MODE": arm,
                                        "BENCH_INDEX": "1", "BENCH_GRANTS": "1", "BENCH_COMPLETIONS": "1",
                                        "BENCH_JOBS": str(size), "BIFROST_PG_DISPATCH_CSV": str(output)},
                                   stdout=log, stderr=subprocess.STDOUT, check=True)
                require_passes(log_path, 1)
                results.write(output.read_text())
                results.flush()


if __name__ == "__main__":
    main()
