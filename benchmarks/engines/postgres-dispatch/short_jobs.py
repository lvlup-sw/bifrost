"""Measure #127, #140 and #415 with a single probe and isolated product builds in counterbalanced order."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import statistics
import subprocess
import time

from compare import Postgres, ROOT, HERE, parse_cpuset

BASE = "a45368c4682d205726dcb38779f5c51992fe96ee"


def git(root, *args):
    return subprocess.check_output(["git", *args], cwd=root, text=True).strip()


def build(root, binaries, out, variant):
    harness = root / HERE.relative_to(ROOT)
    # The baseline commit is older than the move to benchmarks/engines.
    if not harness.is_dir():
        harness = root / "verification/benchmarks/postgres-dispatch"
    project = harness / "BifrostBench"
    with (out / f"build-{variant}.log").open("w") as log:
        subprocess.run(["dotnet", "build", str(project), "-c", "Release", "-m:1"], cwd=root,
                       check=True, stdout=log, stderr=subprocess.STDOUT)
    source = project / "bin/Release/net10.0"
    shutil.copytree(source, binaries)


def measured(command, **kwargs):
    before = time.time() - time.monotonic()
    subprocess.run(command, check=True, **kwargs)
    if abs(time.time() - time.monotonic() - before) > 1:
        raise RuntimeError("Wall and monotonic clocks diverged during trial. Preserve output and repeat the pair.")


def resume_pairs(source, out, old):
    pairs = []
    for index, pair in enumerate(old["pairs"]):
        if "A" not in pair or "B" not in pair:
            break
        if index >= 6 or pair["order"] != ("AB", "BA")[index % 2]:
            raise ValueError("Invalid prior pairing")
        for label in pair["order"]:
            row = pair[label]
            if row.get("screen") is not False:
                raise ValueError("Expected a full measurement")
            if "samples" in row and isinstance(row["samples"], str):
                samples = Path(row["samples"])
                if samples.name != str(samples) or hashlib.sha256((source / samples).read_bytes()).hexdigest() != row["sha256"]:
                    raise ValueError("Changed prior samples")
                shutil.copy2(source / samples, out / samples)
        pairs.append(pair)
    return pairs


def hashes(a, b):
    return {label: {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in folder.glob("Bifrost*.dll")}
            for label, folder in (("A", a), ("B", b))}


def endurance(args, out, a, b, metadata, env):
    env["BIFROST_ENDURANCE_CONN"] = env.pop("BIFROST_SHORT_JOB_CONN")
    cell = dict(pairs=[])
    metadata["cells"].append(cell)
    if args.resume:
        prior = json.loads((args.resume / "progress.json").read_text())
        if any(metadata[key] != prior[key] for key in ("id", "baseline", "revision", "store", "worker", "binaries", "postgresImage")):
            raise ValueError("Prior build, store or CPU allocation differs")
        cell["pairs"] = resume_pairs(args.resume, out, prior["cells"][0])
        metadata["resumedPairs"] = len(cell["pairs"])
    for index, order in enumerate(["AB", "BA"] * 3):
        if index < len(cell["pairs"]):
            continue
        pair = dict(order=order)
        cell["pairs"].append(pair)
        for label in order:
            output = out / f"{args.case}-{index}-{label}.json"
            binary = (a if label == "A" else b) / "BifrostBench.dll"
            measured(["taskset", "-c", args.worker_cpus, "dotnet", str(binary), "endurance",
                            args.case, "screen" if args.screen else "full", str(output)],
                           env=env, timeout=2280)
            row = json.loads(output.read_text())
            row["sha256"] = hashlib.sha256((out / row["samples"]).read_bytes()).hexdigest()
            pair[label] = row
            print(output.name, row["settled"], row["p95"], flush=True)
            (out / "progress.json").write_text(json.dumps(metadata, indent=2))
        if args.screen:
            return
    cell["summary"] = []
    for index, phase in enumerate(cell["pairs"][0]["A"]["phases"]):
        summary = {"idle": phase["idle"]}
        for key in ("seconds", "storeCpuNs", "workerCpuNs", "sql", "wal", "p95"):
            if phase["idle"] and key == "p95":
                continue
            def value(row):
                return row[key] if key == "p95" else row["phases"][index][key]
            ratios = [value(p["B"]) / max(1e-9, value(p["A"])) for p in cell["pairs"]]
            summary[key] = dict(median=statistics.median(ratios), minimum=min(ratios), maximum=max(ratios),
                                AB=statistics.median(ratios[::2]), BA=statistics.median(ratios[1::2]))
        cell["summary"].append(summary)
    (out / f"{args.case}.json").write_text(json.dumps(metadata, indent=2))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("baseline", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--store-cpus", required=True)
    parser.add_argument("--worker-cpus", required=True)
    parser.add_argument("--engine", default="podman")
    parser.add_argument("--screen", action="store_true", help="Smoke cell only. Produces no acceptance report.")
    parser.add_argument("--case", choices=("415", "127", "140"), default="415")
    parser.add_argument("--resume", type=Path, help="Reuse complete endurance pairs and their frozen builds in a new output directory.")
    args = parser.parse_args()
    if args.resume and (args.screen or args.case == "415"):
        parser.error("Only full endurance pairs support resumption")
    if parse_cpuset(args.store_cpus) & parse_cpuset(args.worker_cpus):
        parser.error("Worker and store must be disjoint")
    base = args.baseline.resolve()
    if git(base, "rev-parse", "HEAD") != BASE:
        parser.error("Baseline product differs from stack #587")
    revision = git(ROOT, "rev-parse", "HEAD")
    if not args.screen and any(git(r, "status", "--porcelain", "--", ".", ":(exclude).codex") for r in (base, ROOT)):
        parser.error("Qualification requires clean checkouts")
    out = args.out.resolve()
    out.mkdir()
    b = out / "candidate"
    a = out / "baseline"
    if args.resume:
        metadata = json.loads((args.resume / "host.json").read_text())
        if (args.case, args.worker_cpus, args.store_cpus, BASE) != tuple(metadata[k] for k in ("id", "worker", "store", "baseline")):
            parser.error("Expected the same trial settings")
        shutil.copytree(args.resume / "baseline", a)
        shutil.copytree(args.resume / "candidate", b)
        if hashes(a, b) != metadata["binaries"]:
            parser.error("Frozen binaries have changed")
        metadata["resumedBy"] = revision
    else:
        build(ROOT, b, out, "B")
        build(base, a, out, "A")
        if git(ROOT, "rev-parse", "HEAD") != revision or git(base, "rev-parse", "HEAD") != BASE:
            parser.error("Revision changed while building")
        # The exact same instrumentation must drive each build.
        shutil.copy2(b / "BifrostBench.dll", a / "BifrostBench.dll")
        metadata = dict(id=args.case, revision=revision, baseline=BASE, binaries=hashes(a, b), store=args.store_cpus,
                        worker=args.worker_cpus, cpu=subprocess.check_output(["lscpu"], text=True), cells=[])
    (out / "host.json").write_text(json.dumps(metadata, indent=2))
    pg = Postgres(args.engine, args.store_cpus, out)
    try:
        metadata["postgresImage"] = subprocess.check_output(
            [args.engine, "inspect", "--format", "{{.Image}}", pg.cid], text=True).strip()
        env = dict(os.environ, DOTNET_PROCESSOR_COUNT=str(len(parse_cpuset(args.worker_cpus))),
                   BIFROST_SHORT_JOB_CONN=pg.conn + ";Database=postgres")
        if args.case != "415":
            endurance(args, out, a, b, metadata, env)
            return
        for jobs in (10000, 50000):
            for delay in (5, 20, 50):
                cell = dict(jobs=jobs, delay=delay, pairs=[])
                metadata["cells"].append(cell)
                for index, order in enumerate(["AB", "BA"] * 3):
                    pair = dict(order=order)
                    cell["pairs"].append(pair)
                    for label in order:
                        output = out / f"{jobs}-{delay}-{index}-{label}.json"
                        binary = (a if label == "A" else b) / "BifrostBench.dll"
                        measured(["taskset", "-c", args.worker_cpus, "dotnet", str(binary), "short-jobs",
                                        str(jobs), str(delay), str(output)], env=env, timeout=360)
                        row = json.loads(output.read_text())
                        row["sha256"] = hashlib.sha256((out / row["samples"]).read_bytes()).hexdigest()
                        pair[label] = row
                        print(output.name, row["rate"], row["p95"], flush=True)
                    if args.screen:
                        return
                for key in ("rate", "p95", "sql", "wal"):
                    ratios = [p["B"][key] / p["A"][key] for p in cell["pairs"]]
                    cell[key] = dict(median=statistics.median(ratios), minimum=min(ratios), maximum=max(ratios),
                                     AB=statistics.median(ratios[::2]), BA=statistics.median(ratios[1::2]))
        (out / "415.json").write_text(json.dumps(metadata, indent=2))
    finally:
        pg.close()


if __name__ == "__main__":
    main()
