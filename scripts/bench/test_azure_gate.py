"""azure-gate.sh against stubs of az, ssh, curl and ssh-keygen. Nothing here reaches Azure."""
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time
import unittest

SCRIPT = Path(__file__).with_name("azure-gate.sh")
README = SCRIPT.parents[2] / "verification/benchmarks/postgres-dispatch/README.md"
STUBS = {
    "az": """echo "az $*" >> "$STUB_LOG"; case "$*" in *publicIpAddress*|*publicIps*) echo 203.0.113.7;; esac""",
    "ssh": """for command; do :; done; echo "ssh $command" >> "$STUB_LOG"; [ -z "$STUB_RUN" ] || HOME=$STUB_HOME bash -c "$command" """,
    "curl": "echo 198.51.100.9",
    "ssh-keygen": """for file; do :; done; touch "$file" "$file.pub" """,
}


class AzureGate(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.state, self.log = self.root / "state", self.root / "log"
        self.state.mkdir()
        self.log.touch()
        (self.root / "bin").mkdir()
        for name, body in STUBS.items():
            (self.root / "bin" / name).write_text(f"#!/bin/sh\n{body}\n")
            (self.root / "bin" / name).chmod(0o755)

    def gate(self, *arguments, **env):
        self.log.write_text("")
        result = subprocess.run(["bash", str(SCRIPT), *arguments], capture_output=True, text=True, cwd=self.root, env={
            "PATH": f"{self.root / 'bin'}:/usr/bin:/bin", "HOME": str(self.root), "STUB_LOG": str(self.log), "STUB_RUN": "", "STUB_HOME": str(self.root / "vm"),
            "AZ_GATE_STATE": str(self.state), "AZ_GATE_SUBSCRIPTION": "sub", **env})
        return result.returncode, result.stdout + result.stderr, self.log.read_text()

    def create(self, **env):
        (self.state / "subscription").write_text("sub\n")
        return self.gate("create", "Standard_D8ds_v5", "centralus", **env)

    def test_the_shutdown_is_1_to_23_hours_away(self):
        for hours in ("0", "24", "36", "-1", "1.5", "x"):
            with self.subTest(hours):
                code, text, calls = self.create(AZ_GATE_HOURS=hours)
                self.assertEqual((code, calls), (1, ""))
                self.assertIn("AZ_GATE_HOURS must be 1 to 23", text)
        for hours in ("1", "08", "23"):
            code, text, calls = self.create(AZ_GATE_HOURS=hours)
            self.assertEqual(code, 0, text)
            at = int((self.state / "shutdown_epoch").read_text())
            self.assertAlmostEqual(at, time.time() + int(hours) * 3600, delta=60)
            self.assertIn(f"--time {time.strftime('%H%M', time.gmtime(at))} ", calls)

    def test_the_readme_plans_sessions_that_fit_into_the_time_limit(self):
        text = README.read_text(encoding="utf-8")
        azure = text.split("## Run on an Azure VM")[1].split("\n## ")[0]
        [plan] = re.findall(r"Plan about (\d+) hours for five rounds of Suite A, (\d+) for B, (\d+) for C and (\d+) for D", text)
        hours = sorted(map(int, plan))
        [default] = re.findall(r"AZ_GATE_HOURS:-(\d+)", SCRIPT.read_text())
        self.assertIn(f"default {default})", azure)
        self.assertIn("One suite fits into the default time. For two suites, set `AZ_GATE_HOURS=23`", azure)
        self.assertLess(hours[-1] + 1, int(default))
        self.assertGreater(hours[-1] + hours[-2], int(default))
        self.assertLess(hours[-1] + hours[-2] + 2, 23)
        self.assertNotRegex(azure, r"Suite [A-D] \d", "only step 4 has the estimates")

    def test_compare_prints_the_time_that_is_left(self):
        self.create()
        code, text, calls = self.gate("compare", "gate", "--suites", "suite-a")
        self.assertEqual(code, 0, text)
        self.assertRegex(text, "the VM stops in 1[12] h")
        self.assertIn("compare.py results/gate", calls)
        (self.state / "shutdown_epoch").write_text(str(int(time.time()) - 600))
        code, text, calls = self.gate("compare", "gate")
        self.assertEqual((code, calls), (1, ""))
        self.assertIn("run start and prepare", text)

    def test_start_reads_the_address_and_sets_a_new_shutdown(self):
        self.create()
        (self.state / "ip").write_text("old")
        code, text, calls = self.gate("start", AZ_GATE_HOURS="5")
        self.assertEqual(code, 0, text)
        self.assertRegex(calls, "(?s)az vm start .*az vm show .*nsg rule create .*198.51.100.9/32.*auto-shutdown")
        self.assertEqual((self.state / "ip").read_text().strip(), "203.0.113.7")
        self.assertAlmostEqual(int((self.state / "shutdown_epoch").read_text()), time.time() + 5 * 3600, delta=60)

    def test_collect_leaves_out_the_drivers(self):
        self.create()
        results = self.root / "vm/bench/results"
        for name in ("gate/host.json", "gate/drivers/DbosBench", "gate/suites/a.r1.csv", "other/x"):
            (results / name).parent.mkdir(parents=True, exist_ok=True)
            (results / name).touch()
        code, text, _ = self.gate("collect", "gate", "copy", STUB_RUN="1")
        self.assertEqual(code, 0, text)
        self.assertEqual(sorted(str(p.relative_to(self.root / "copy")) for p in (self.root / "copy").rglob("*") if p.is_file()), ["gate/host.json", "gate/suites/a.r1.csv"])

    def test_prepare_never_upgrades_a_tool(self):
        """compare.py refuses to continue a session on another .NET or container runtime, and prepare runs again after each shutdown."""
        mount = self.root / "nvme"
        mount.mkdir()
        # sudo changes nothing here. It gives only the answer that the script checks.
        for name, body in {"sudo": f"""echo "$*" >> "$STUB_LOG"; case "$1" in docker) echo {mount}/docker;; tee) cat > /dev/null;; esac""",
                           "stat": 'echo "$3"', "sha256sum": "cat > /dev/null", "dotnet": "echo 10.0.100", "node": "echo v22", "lscpu": "echo 0"}.items():
            (self.root / "bin" / name).write_text(f"#!/bin/sh\n{body}\n")
            (self.root / "bin" / name).chmod(0o755)
        result = subprocess.run(["bash", str(SCRIPT.with_name("azure-prepare.sh")), str(mount)], capture_output=True, text=True,
                                env={"PATH": f"{self.root / 'bin'}:/usr/bin:/bin", "HOME": str(self.root), "STUB_LOG": str(self.log)})
        self.assertEqual(result.returncode, 0, result.stderr)
        calls = self.log.read_text().splitlines()
        [install] = [n for n, call in enumerate(calls) if " install " in call]
        self.assertRegex(calls[install], "--no-upgrade .*dotnet-sdk-10.0 docker.io ")
        self.assertIn("systemctl disable --now apt-daily.timer apt-daily-upgrade.timer", calls[:install])

    def test_the_usage_names_each_command(self):
        code, text, _ = self.gate("help")
        self.assertEqual(code, 2)
        for command in ("create", "start", "prepare", "push", "harness", "source", "compare", "ab", "wait", "collect", "run", "delete", "status"):
            self.assertIn(f"azure-gate.sh {command} ", text)
        self.assertIn("AZ_GATE_SUBSCRIPTION", text)
        self.assertNotIn("pipefail", text)


if __name__ == "__main__":
    unittest.main()
