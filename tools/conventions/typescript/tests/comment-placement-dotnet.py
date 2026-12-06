"""Qualify the real lvlup-policy C# and TypeScript parsers against the fleet contract."""

import json
import subprocess
import sys
import tempfile
from collections import Counter
from pathlib import Path


def qualify(command, contract):
    with tempfile.TemporaryDirectory(prefix="comment-placement-") as temp:
        root = Path(temp)
        policy = {"schemaVersion": 1, "profile": "strict", "languages": ["csharp", "typescript"], "exclusions": []}
        (root / "policy.json").write_text(json.dumps(policy))
        expected = {}
        for index, case in enumerate(contract["cases"]):
            for language, extension in (("csharp", "cs"), ("typescript", "ts")):
                name = f"{index}.{extension}"
                (root / name).write_text(case[language], encoding="utf-8")
                expected[name] = (case["id"], case["expected"])
        if not any(count for _, count in expected.values()) or not any(count == 0 for _, count in expected.values()):
            raise ValueError("Placement corpus needs both clean and violating cases")

        git = ["git", "-C", temp]
        subprocess.run([*git, "init", "--quiet"], check=True)
        subprocess.run([*git, "add", "."], check=True)
        subprocess.run([*git, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid",
                        "-c", "commit.gpgsign=false", "commit", "--quiet", "-m", "Placement corpus"], check=True)
        args = ["--root", temp, "--policy", "policy.json"]
        subprocess.run([*command, "prepare", *args], check=True)
        report = root / "report.json"
        subprocess.run([*command, "inventory", *args, "--at", "HEAD", "--report", str(report)], check=True)
        inventory = json.loads(report.read_text())
        if inventory["analyzedFiles"] != len(expected) or inventory["errors"] or inventory["violations"]:
            raise ValueError("Incomplete placement corpus inventory")

        baseline = root / "observations.json"
        subprocess.run([*command, "baseline", "propose", *args, "--at", "HEAD", "--output", str(baseline)], check=True)
        observed = Counter()
        for entry in json.loads(baseline.read_text())["entries"]:
            if (entry["rule"], entry["semantics"]) != (contract["ruleId"], contract["policyVersion"]):
                raise ValueError(f"Unexpected rule identity for {entry['path']}")
            observed[entry["path"]] += entry["count"]
        for name, (case_id, count) in expected.items():
            if observed[name] != count:
                raise ValueError(f"{case_id} ({name}): expected {count} findings, observed {observed[name]}")
        if observed.keys() - expected.keys():
            raise ValueError("Unexpected files in placement corpus observations")
        print(f"Verified {len(expected)} C# and TypeScript examples with {contract['ruleId']}")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit("Pass the installed lvlup-policy command or dotnet and the source-built DLL")
    contract_file = Path(__file__).resolve().parents[1] / "comment-placement.json"
    qualify(sys.argv[1:], json.loads(contract_file.read_text()))
