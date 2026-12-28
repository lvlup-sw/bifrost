"""Measure #132 and #420 on isolated PostgreSQL clusters with identical dispatcher binaries."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import subprocess
import shutil

from compare import Postgres, ROOT, parse_cpuset
from short_jobs import build, git, measured, resume_pairs, hashes


def measure(args, count, store, worker):
    folder = args.out / str(count)
    folder.mkdir()
    pg = Postgres(args.engine, store, folder)
    try:
        cell = dict(count=count, store=store, worker=worker, pairs=[],
                    postgres=(folder / "postgres.txt").read_text(),
                    image=subprocess.check_output([args.engine, "inspect", "--format", "{{.Image}}", pg.cid], text=True).strip())
        env = dict(os.environ, DOTNET_PROCESSOR_COUNT=str(len(parse_cpuset(worker))),
                   BIFROST_IDLE_CONN=pg.conn + ";Database=postgres")
        if args.resume:
            source = args.resume / str(count)
            prior = json.loads((source / "progress.json").read_text())
            if any(cell[k] != prior[k] for k in ("count", "store", "worker", "image", "postgres")):
                raise ValueError("Prior settings differ")
            cell["pairs"] = resume_pairs(source, folder, prior)
            cell["resumedPairs"] = len(cell["pairs"])
        for i, order in enumerate(["AB", "BA"] * (1 if args.screen else 3)):
            if i < len(cell["pairs"]):
                continue
            pair = dict(order=order)
            for mode in order:
                file = folder / f"{i}-{mode}.json"
                measured(["taskset", "-c", worker, "dotnet", str(args.out / "bin/BifrostBench.dll"),
                                "idle", str(count), mode, "screen" if args.screen else "full", str(file)],
                               env=env, timeout=960)
                row = json.loads(file.read_text())
                pair[mode] = row
                print(count, i, mode, sum(s["sql"] for s in row["samples"]),
                      max(s["wake"] for s in row["samples"]), max(s["dropped"] for s in row["samples"]), flush=True)
            cell["pairs"].append(pair)
            (folder / "progress.json").write_text(json.dumps(cell, indent=2))
        return cell
    finally:
        pg.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("out", type=Path)
    parser.add_argument("--engine", default="podman")
    parser.add_argument("--screen", action="store_true")
    parser.add_argument("--cpus", nargs=4, required=True, metavar=("STORE1", "WORKER1", "STORE20", "WORKER20"))
    parser.add_argument("--resume", type=Path, help="Reuse full pairs from the last run with frozen binaries.")
    args = parser.parse_args()
    if args.screen and args.resume:
        parser.error("Cannot resume a screen")
    sets = [parse_cpuset(cpu) for cpu in args.cpus]
    if len(set.union(*sets)) != sum(map(len, sets)):
        parser.error("Both stores and workers must have disjoint CPU sets")
    args.out = args.out.resolve()
    args.out.mkdir()
    revision = git(ROOT, "rev-parse", "HEAD")
    if args.resume:
        metadata = json.loads((args.resume / "host.json").read_text())
        if metadata.get("screen"):
            parser.error("Cannot resume a screen")
        shutil.copytree(args.resume / "bin", args.out / "bin")
        metadata["resumedBy"] = revision
    else:
        build(ROOT, args.out / "bin", args.out, "idle")
        metadata = dict(revision=revision, cpu=subprocess.check_output(["lscpu"], text=True), screen=args.screen)
    fingerprint = hashes(args.out / "bin", args.out / "bin")["A"]
    if metadata.setdefault("binaries", fingerprint) != fingerprint:
        parser.error("Frozen binaries have changed")
    if not args.screen and (git(ROOT, "status", "--porcelain", "--", ".", ":(exclude).codex")
                            or git(ROOT, "rev-parse", "HEAD") != revision):
        parser.error("Qualification requires a clean, stable checkout")
    (args.out / "host.json").write_text(json.dumps(metadata, indent=2))
    with ThreadPoolExecutor(max_workers=2) as pool:
        trials = [pool.submit(measure, args, count, *args.cpus[i:i + 2]) for i, count in [(0, 1), (2, 20)]]
        metadata["cells"] = [trial.result() for trial in trials]
    if not args.screen:
        for code in ("132", "420"):
            (args.out / (code + ".json")).write_text(json.dumps(dict(metadata, id=code), indent=2))


if __name__ == "__main__":
    main()
