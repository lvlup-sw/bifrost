"""Account for every test project, including examples and installed consumers."""
from collections import Counter
from pathlib import Path
import subprocess
import sys
import xml.etree.ElementTree as ET


SEPARATE = {
    "tests/Bifrost.Benchmarks.Tests/Bifrost.Benchmarks.Tests.csproj":
        ("scripts/ci/durable-validation.sh", "dotnet tests/Bifrost.Benchmarks.Tests/bin/Release/net10.0/Bifrost.Benchmarks.Tests.dll"),
    "tests/Bifrost.DispatchBenchmarks.Tests/Bifrost.DispatchBenchmarks.Tests.csproj":
        ("scripts/ci/durable-validation.sh", "dotnet tests/Bifrost.DispatchBenchmarks.Tests/bin/Release/net10.0/Bifrost.DispatchBenchmarks.Tests.dll"),
    "tests/Bifrost.Contracts.Tests/Bifrost.Contracts.Tests.csproj":
        ("scripts/ci/contracts.sh", "dotnet run -c Release --project tests/Bifrost.Contracts.Tests/Bifrost.Contracts.Tests.csproj"),
    "tests/Bifrost.Platform.Contracts.Tests/Bifrost.Platform.Contracts.Tests.csproj":
        ("scripts/ci/contracts.sh", "dotnet run -c Release --project tests/Bifrost.Platform.Contracts.Tests/Bifrost.Platform.Contracts.Tests.csproj"),
    "tests/bifrost-primitive-roles/Consumer.csproj":
        ("scripts/ci/durable-validation.sh", "bash scripts/verify-bifrost-primitive-roles.sh"),
    "tests/basileus-smoke/Basileus.Smoke.Tests/Basileus.Smoke.Tests.csproj":
        ("scripts/ci/package-consumers.sh", "bash scripts/verify-basileus-smoke.sh"),
}

REQUIRED = {
    "BothTransactionModesResumeInAFreshHost",
    "InvoiceExampleCoversBothTransactionModesAndReconnect",
    "EveryMarkedReadmeBlockMatchesItsScenario",
    "EveryPackageReadmeQuotesACompiledScenario",
}


ALLOWED_SOLO = {
    "Bifrost.Concurrency.Tests",
    "Bifrost.Transport.Tests",
    "Bifrost.Durable.Redis.Tests",
}

PARALLEL_HEAVY_SUITES = (
    "Bifrost.Durable.Tests",
    "Bifrost.Server.Tests",
    "Bifrost.Generators.Tests",
)


def test_project(project):
    tree = ET.parse(project)
    return (any((node.text or "").strip().lower() == "true" for node in tree.findall(".//{*}IsTestProject"))
            or any(node.get("Include") in {"TUnit", "Microsoft.NET.Test.Sdk"}
                   for node in tree.findall(".//{*}PackageReference")))


def check(root, paths, coverage, separate):
    discovered = {path for path in paths if test_project(root / path)}
    scheduled = Counter([*coverage, *separate])
    mismatched = [path for path in sorted(discovered | scheduled.keys())
                  if scheduled[path] != int(path in discovered)]
    if mismatched:
        raise ValueError("Each test project needs exactly one CI owner. Check " + ", ".join(mismatched))
    for path, (script, invocation) in separate.items():
        commands = (line.strip() for line in (root / script).read_text().splitlines())
        if not any(line == invocation or line.startswith(invocation + " ") for line in commands):
            raise ValueError(f"Missing separate test command for {path} in {script}")


def check_schedule(projects, solo, lanes):
    expected = {Path(path).stem for path in projects}
    all_scheduled = [*solo, *(name for members in lanes.values() for name in members)]
    counts = Counter(all_scheduled)
    mismatched = [name for name in sorted(expected | counts.keys()) if counts[name] != int(name in expected)]
    if mismatched:
        raise ValueError("Coverage lanes must schedule every roster project exactly once. Check " + ", ".join(mismatched))

    disallowed_solo = sorted(name for name in solo if name not in ALLOWED_SOLO)
    if disallowed_solo:
        raise ValueError(
            "SOLO is restricted to short deadline-sensitive suites; move out of SOLO: "
            + ", ".join(disallowed_solo)
        )

    heavy_lanes = {}
    for suite in PARALLEL_HEAVY_SUITES:
        owners = [lane for lane, members in lanes.items() if suite in members]
        if len(owners) != 1:
            raise ValueError(f"Heavy suite {suite} must run in a parallel lane, not SOLO.")
        heavy_lanes[suite] = owners[0]

    if len(set(heavy_lanes.values())) != len(PARALLEL_HEAVY_SUITES):
        raise ValueError(f"Heavy suites must run in distinct parallel lanes; got {heavy_lanes}.")


def parse_schedule_args(args):
    parsed = {}
    for item in args:
        if "=" not in item:
            raise ValueError(f"Invalid schedule argument '{item}': expected KEY=value1,value2")
        key, raw = item.split("=", 1)
        parsed[key] = [part for part in raw.split(",") if part]
    projects = parsed.pop("PROJECTS", None)
    solo = parsed.pop("SOLO", None)
    if projects is None or solo is None or not parsed:
        raise ValueError("Schedule validation requires PROJECTS, SOLO, and at least one LANE_* group.")
    return projects, solo, parsed


def scenarios(trx):
    results = ET.parse(trx).findall(".//{*}UnitTestResult")
    counts = Counter(row.get("testName") for row in results if row.get("outcome") == "Passed")
    missing = sorted(name for name in REQUIRED if counts[name] != 1)
    if missing or any(count != 1 for count in counts.values()) or sum(counts.values()) != len(results):
        raise ValueError(f"Scenarios must all pass once, including PostgreSQL and README checks. Missing or repeated {missing}")
    return len(results)


if __name__ == "__main__":
    if sys.argv[1:2] == ["--scenarios"]:
        total = scenarios(sys.argv[2])
        print(f"Verified {total} Bifrost.Scenarios cases including PostgreSQL reconnect and README snippets.")
    elif sys.argv[1:2] == ["--schedule"]:
        projects, solo, lanes = parse_schedule_args(sys.argv[2:])
        check_schedule(projects, solo, lanes)
    else:
        files = subprocess.check_output(["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard",
                                         "--", "tests/**/*.csproj"], text=True)
        check(Path.cwd(), filter(None, files.split("\0")), sys.argv[1:], SEPARATE)
        print(f"Verified {len(sys.argv)-1} coverage projects and {len(SEPARATE)} separate test projects.")
