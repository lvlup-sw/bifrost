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
    else:
        files = subprocess.check_output(["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard",
                                         "--", "tests/**/*.csproj"], text=True)
        check(Path.cwd(), filter(None, files.split("\0")), sys.argv[1:], SEPARATE)
        print(f"Verified {len(sys.argv)-1} coverage projects and {len(SEPARATE)} separate test projects.")
