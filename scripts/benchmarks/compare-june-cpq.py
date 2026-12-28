"""Run June's throughput harness on two CPQs and check paired medians on this host."""

import argparse
import csv
import os
from pathlib import Path
import shutil
from statistics import median
import subprocess
import tempfile

JUNE = "d34535187b6724e851e5e4fee8bf48305b989f5f"
ROOT = Path(__file__).resolve().parents[2]
PROJECT = """<Project Sdk="Microsoft.NET.Sdk"><PropertyGroup>
<OutputType>Exe</OutputType><TargetFramework>net10.0</TargetFramework>
<ImplicitUsings>enable</ImplicitUsings><Nullable>enable</Nullable>
<AllowUnsafeBlocks>true</AllowUnsafeBlocks></PropertyGroup></Project>"""
PROGRAM = """
using Bifrost.Benchmarks.Concurrency;
var runner = new ThroughputRunner();
ThroughputWorkload[] workloads = [ThroughputWorkload.UniformMixed5050, ThroughputWorkload.Drain,
    ThroughputWorkload.NarrowKeyRange, ThroughputWorkload.SplitProducerConsumer];
int[] threadCounts = [4, 16, 32];
if (args[0] == "down") { Array.Reverse(workloads); Array.Reverse(threadCounts); }
foreach (var workload in workloads)
foreach (int threads in threadCounts)
{
    var result = runner.Run(ThroughputTarget.MultiQueueRelaxed, workload, threads, TimeSpan.FromSeconds(3));
    Console.WriteLine($"{workload},{threads},{result.TotalOps},{result.OpsPerSecond:F2}");
}
"""


def prepare(folder, legacy, variant, dotnet):
    def legacy_file(name):
        return subprocess.check_output(["git", "-C", legacy, "show", f"{JUNE}:{name}"])

    folder.mkdir()
    for name in ["IThroughputQueue", "ThroughputModel", "ThroughputRunner"]:
        source = legacy_file(f"src/Bifrost.Benchmarks/Concurrency/{name}.cs")
        if variant == "pr" and name == "IThroughputQueue":
            # The archived harness declares an unused strict adapter. Only the relaxed adapter runs.
            source = source.replace(b"_queue.TryDequeueMin(out _, out _)", b"throw new NotSupportedException()")
        (folder / f"{name}.cs").write_bytes(source)

    legacy_dir = "src/Bifrost.Concurrency"
    if variant == "june":
        names = subprocess.check_output(["git", "-C", legacy, "ls-tree", "--name-only",
                                         f"{JUNE}:{legacy_dir}"], text=True).splitlines()
        for name in names:
            if name.endswith(".cs"):
                (folder / name).write_bytes(legacy_file(f"{legacy_dir}/{name}"))
    else:
        for source in (ROOT / "src/Bifrost/Concurrency").glob("*.cs"):
            shutil.copyfile(source, folder / source.name)
        (folder / "LockingPriorityQueue.cs").write_bytes(legacy_file(f"{legacy_dir}/LockingPriorityQueue.cs"))

    (folder / "run.csproj").write_text(PROJECT)
    (folder / "Program.cs").write_text(PROGRAM)
    subprocess.run([dotnet, "build", "-c", "Release", "-p:NuGetAudit=false"], cwd=folder, check=True)


def qualify(path):
    rates = {}
    with path.open() as data:
        for row in csv.DictReader(data):
            key = row["workload"], int(row["threads"]), int(row["block"]), row["revision"]
            if key in rates:
                raise ValueError(f"Duplicate measurement {key}")
            rates[key] = float(row["per_second"])
    passed = True
    for workload in ("UniformMixed5050", "Drain", "NarrowKeyRange", "SplitProducerConsumer"):
        for threads in (4, 16, 32):
            ratios = [rates[workload, threads, i, "pr"] / rates[workload, threads, i, "june"] for i in (1, 2, 3)]
            ratio = median(ratios)
            print(f"{workload:22} {threads:2d} threads   {ratio:.5f}x   {'PASS' if ratio >= 1 else 'BELOW JUNE'}")
            passed = passed and ratio >= 1
    return 0 if passed else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="raw CSV to create, or an existing CSV with --check")
    parser.add_argument("--legacy", type=Path, help="local Git checkout containing the June commit")
    parser.add_argument("--dotnet", default="dotnet", help="path to a .NET 10 SDK")
    parser.add_argument("--check", action="store_true", help="evaluate an existing raw CSV")
    args = parser.parse_args()
    if args.check:
        return qualify(args.output)
    if not args.legacy:
        parser.error("supply --legacy to run the benchmark")
    with tempfile.TemporaryDirectory() as scratch:
        root = Path(scratch)
        for variant in ("june", "pr"):
            prepare(root / variant, args.legacy, variant, args.dotnet)
        env = os.environ | {"DOTNET_PROCESSOR_COUNT": "64", "LANG": "C"}
        with args.output.open("x") as data:
            output = csv.writer(data, lineterminator="\n")
            output.writerow(["block", "revision", "workload", "threads", "operations", "per_second"])
            for i in (1, 2, 3):
                for variant in (("pr", "june") if i == 2 else ("june", "pr")):
                    run = subprocess.check_output([args.dotnet, root / variant / "bin/Release/net10.0/run.dll",
                                                   "down" if i == 2 else "up"], env=env, text=True)
                    for row in csv.reader(run.splitlines()):
                        output.writerow([i, variant, *row])
                    data.flush()
    return qualify(args.output)


if __name__ == "__main__":
    raise SystemExit(main())
