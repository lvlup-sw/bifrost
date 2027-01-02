"""Negative controls for project ownership and mandatory PostgreSQL scenarios."""
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import coverage_roster as roster  # noqa: E402


class TestCoverageRoster(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        (self.root / "Examples.csproj").write_text(
            "<Project><PropertyGroup><IsTestProject>true</IsTestProject></PropertyGroup></Project>")

    def test_omitted_test_project_without_tests_suffix(self):
        with self.assertRaisesRegex(ValueError, "Examples.csproj"):
            roster.check(self.root, ["Examples.csproj"], [], {})
        roster.check(self.root, ["Examples.csproj"], ["Examples.csproj"], {})

    def test_repeated_or_comment_only_owner(self):
        (self.root / "ci.sh").write_text("# dotnet run Examples")
        with self.assertRaisesRegex(ValueError, "exactly one"):
            roster.check(self.root, ["Examples.csproj"], ["Examples.csproj"] * 2, {})
        with self.assertRaisesRegex(ValueError, "Missing separate"):
            roster.check(self.root, ["Examples.csproj"], [], {"Examples.csproj": ("ci.sh", "dotnet run Examples")})

    def test_skipped_or_missing_reconnect_fails(self):
        path = self.root / "scenarios.trx"
        rows = [f'<UnitTestResult testName="{name}" outcome="Passed"/>' for name in roster.REQUIRED]
        for broken in (rows[:-1], rows + rows, [rows[0].replace("Passed", "NotExecuted"), *rows[1:]]):
            path.write_text("<Results>" + "".join(broken) + "</Results>")
            with self.assertRaisesRegex(ValueError, "Scenarios"):
                roster.scenarios(path)
        path.write_text("<Results>" + "".join(rows) + "</Results>")
        roster.scenarios(path)

    def test_schedule_rejects_heavy_or_unallowlisted_solo_and_colocated_heavy_suites(self):
        projects = [
            "tests/Bifrost.Concurrency.Tests/Bifrost.Concurrency.Tests.csproj",
            "tests/Bifrost.Transport.Tests/Bifrost.Transport.Tests.csproj",
            "tests/Bifrost.Durable.Redis.Tests/Bifrost.Durable.Redis.Tests.csproj",
            "tests/Bifrost.Scenarios/Bifrost.Scenarios.csproj",
            "tests/Bifrost.Durable.Tests/Bifrost.Durable.Tests.csproj",
            "tests/Bifrost.Generators.Tests/Bifrost.Generators.Tests.csproj",
            "tests/Bifrost.Server.Tests/Bifrost.Server.Tests.csproj",
        ]
        valid_solo = ["Bifrost.Concurrency.Tests", "Bifrost.Transport.Tests", "Bifrost.Durable.Redis.Tests"]
        valid_lanes = {
            "LANE_DURABLE": ["Bifrost.Scenarios", "Bifrost.Durable.Tests"],
            "LANE_ROSLYN": ["Bifrost.Generators.Tests"],
            "LANE_CORE": ["Bifrost.Server.Tests"],
        }
        roster.check_schedule(projects, valid_solo, valid_lanes)

        with self.assertRaisesRegex(ValueError, "SOLO"):
            roster.check_schedule(
                projects,
                [*valid_solo, "Bifrost.Durable.Tests"],
                {"LANE_DURABLE": ["Bifrost.Scenarios"], "LANE_ROSLYN": ["Bifrost.Generators.Tests"], "LANE_CORE": ["Bifrost.Server.Tests"]},
            )

        with self.assertRaisesRegex(ValueError, "SOLO"):
            roster.check_schedule(
                projects,
                [*valid_solo, "Bifrost.Scenarios"],
                {"LANE_DURABLE": ["Bifrost.Durable.Tests"], "LANE_ROSLYN": ["Bifrost.Generators.Tests"], "LANE_CORE": ["Bifrost.Server.Tests"]},
            )

        with self.assertRaisesRegex(ValueError, "distinct parallel lanes"):
            roster.check_schedule(
                projects,
                valid_solo,
                {
                    "LANE_DURABLE": ["Bifrost.Scenarios", "Bifrost.Durable.Tests", "Bifrost.Server.Tests"],
                    "LANE_ROSLYN": ["Bifrost.Generators.Tests"],
                    "LANE_CORE": [],
                },
            )

        with self.assertRaisesRegex(ValueError, "exactly once"):
            roster.check_schedule(
                projects,
                valid_solo,
                {"LANE_DURABLE": ["Bifrost.Durable.Tests"], "LANE_ROSLYN": ["Bifrost.Generators.Tests"], "LANE_CORE": ["Bifrost.Server.Tests"]},
            )


if __name__ == "__main__":
    unittest.main()
