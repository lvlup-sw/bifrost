#!/usr/bin/env python3
"""Tests of suite-site-data.py. The session comes from compare.py with the stub tools of the harness tests."""
import contextlib
import csv
import io
import json
from pathlib import Path
import runpy
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
HARNESS = ROOT / "verification/benchmarks/postgres-dispatch"
sys.path.insert(0, str(HARNESS))
import qualify  # noqa: E402
import suite_schema  # noqa: E402
from test_suites import Harness  # noqa: E402

SCRIPT = ROOT / "scripts/benchmarks/suite-site-data.py"
site = runpy.run_path(str(SCRIPT))


class SuiteSiteData(unittest.TestCase):
    """Only a qualified session reaches suites.json, and it arrives complete."""

    @classmethod
    def setUpClass(cls):
        directory = tempfile.TemporaryDirectory()
        cls.addClassCleanup(directory.cleanup)
        cls.root = Path(directory.name)
        cls.session = cls.root / "session"
        Harness(cls.root / "harness").session(cls.session, "--suites", "suite-d", "--repeats", "5")
        cls.host = json.loads((cls.session / "host.json").read_text())

    def setUp(self):
        self.data = self.root / "suites.json"
        self.data.unlink(missing_ok=True)
        self.assertEqual(self.publish("--plan"), 0)

    def publish(self, *arguments):
        """Run the script. The checkout can be dirty while a change is written, so the working files stand for the committed ones."""
        self.errors = io.StringIO()
        with (patch.object(qualify, "committed", lambda _, name: (HARNESS / name).read_bytes()), contextlib.redirect_stdout(io.StringIO()),
              contextlib.redirect_stderr(self.errors), patch("sys.argv", [str(SCRIPT), *map(str, arguments), "--data", str(self.data)])):
            return site["main"]()

    def published(self):
        return json.loads(self.data.read_text())

    def test_the_committed_file_has_the_current_plan(self):
        committed = json.loads((ROOT / "benchmarks/site/src/data/suites.json").read_text())
        self.assertEqual(committed["plan"], self.published()["plan"], "Run scripts/benchmarks/suite-site-data.py --plan")

    def test_the_plan_names_each_cell_and_each_exclusion(self):
        entries = self.published()["plan"]["entries"]
        cells, exclusions = suite_schema.expected(json.loads(suite_schema.resolve("standard")), json.loads(suite_schema.MATRIX.read_bytes()), suite_schema.SUITES)
        self.assertEqual({(e["entry"], a["arm"], c["depth"], c["variant"]) for e in entries for a in e["arms"] for c in e["cells"]},
                         {(c["entry"], c["arm"], c["depth"], c["variant"]) for c in cells})
        self.assertEqual([(e["entry"], x["engine"], x["reason"]) for e in entries for x in e["exclusions"]],
                         [(x["entry"], x["engine"], x["reason"]) for x in exclusions])
        self.assertEqual(self.published()["sessions"], [])
        self.assertEqual(self.published()["plan"]["floors"], dict(suite_schema.FLOORS, samples=suite_schema.SAMPLE_FLOORS))

    def test_a_qualified_session_is_published_complete(self):
        self.assertEqual(self.publish(self.session, self.host["bifrost_commit"]), 0, self.errors.getvalue())
        [session] = self.published()["sessions"]
        self.assertEqual(session["suites"], ["suite-d"])
        for key, name in (("rows", "suite-cells.csv"), ("summaries", "suite-summary.csv"), ("comparisons", "suite-comparisons.csv")):
            self.assertEqual(len(session[key]), len((self.session / name).read_text().splitlines()) - 1, name)
        self.assertTrue(all(isinstance(row["metric_median"], (int, float)) for row in session["summaries"]))
        self.assertTrue(all("ratio" not in row or isinstance(row["ratio"], (int, float)) for row in session["comparisons"]))
        self.assertEqual({row["topology_bucket"] for row in session["summaries"]}, set(suite_schema.TOPOLOGY_BUCKETS))
        self.assertTrue(any(entry["exclusions"] for entry in session["entries"]))
        self.assertTrue(any(entry["notes"] for entry in session["entries"]))
        provenance = session["provenance"]
        self.assertEqual((provenance["revision"], provenance["profileSha256"]), (self.host["bifrost_commit"], self.host["locked"]["profile_sha256"]))
        self.assertTrue(provenance["images"])
        self.assertTrue(all(image["digest"].startswith("sha256:") for image in provenance["images"].values()))
        self.assertNotIn(str(self.root), self.data.read_text())
        self.assertEqual(session["verdicts"], dict(verdicts=sum("ratio" in row for row in session["comparisons"]), coverage=0.9375,
                                                   wrong_by_chance=0.0625 * sum("ratio" in row for row in session["comparisons"])))
        self.assertEqual(([r["round"] for r in provenance["roundStarts"]], provenance["drivers"]), ([1, 2, 3, 4, 5], self.host["drivers"]))
        self.assertEqual((provenance["resumes"], provenance["superseded"]), ([], []))
        self.assertEqual(({r["maxBlockBusyCpus"] for r in provenance["roundStarts"]}, provenance["tools"]["dotnetRuntimes"], provenance["tools"]["goBuilds"]["DbosBench"]["-trimpath"]),
                         ({0.1}, ["Microsoft.NETCore.App 10.0.1"], "true"))

    def test_a_resumed_session_publishes_its_history(self):
        old = dict(self.host["rounds"][1], failed_blocks=["memo-write.dbos.dbos"], failures={"memo-write.dbos.dbos": "exit code 7"}, files="superseded/round.r2.1")
        busy = dict(self.host["rounds"][1], host_errors=["other programs used 0.7 CPUs"], files="superseded/round.r2.2")
        history = dict(resumed=[dict(utc="2026-12-27T10:00:00+00:00", from_round=2, argv=["secret"])], superseded=[old, busy])
        session = self.copy(lambda changed: (changed / "host.json").write_text(json.dumps({**self.host, **history})))
        self.assertEqual(self.publish(session, self.host["bifrost_commit"]), 0, self.errors.getvalue())
        provenance = self.published()["sessions"][0]["provenance"]
        self.assertEqual(provenance["resumes"], [dict(utc="2026-12-27T10:00:00+00:00", fromRound=2)])
        self.assertEqual(provenance["superseded"], [
            dict(round=2, started=old["started_utc"], finished=True, failedBlocks=["memo-write.dbos.dbos"], hostErrors=[]),
            dict(round=2, started=old["started_utc"], finished=True, failedBlocks=[], hostErrors=["other programs used 0.7 CPUs"])])

    def test_a_session_replaces_only_its_own_suites(self):
        other = dict(suites=["suite-c", "suite-d"], provenance={}, entries=[dict(suite="suite-c", entry="schedules"), dict(suite="suite-d", entry="memo-write")],
                     summaries=[dict(entry="schedules"), dict(entry="memo-write")], comparisons=[], rows=[])
        self.data.write_text(json.dumps(dict(self.published(), sessions=[other, dict(other, suites=["suite-d"], entries=other["entries"][1:])])))
        self.assertEqual(self.publish(self.session, self.host["bifrost_commit"]), 0, self.errors.getvalue())
        kept, new = self.published()["sessions"]
        self.assertEqual((kept["suites"], kept["summaries"]), (["suite-c"], [dict(entry="schedules")]))
        self.assertEqual(new["suites"], ["suite-d"])

    def refused(self, session, message):
        before = self.data.read_bytes()
        self.assertEqual(self.publish(session, self.host["bifrost_commit"]), 1)
        self.assertIn(message, self.errors.getvalue())
        self.assertEqual(self.data.read_bytes(), before)

    def test_a_complete_session_with_other_options_does_not_qualify(self):
        for number, (options, message) in enumerate((
            (("--profile", "smoke", "--repeats", "1"), "the profile is 'smoke'"),
            (("--repeats", "1"), "1 rounds"),
        )):
            with self.subTest(options=options):
                session = self.root / f"other{number}"
                Harness(self.root / f"harness{number}").session(session, "--suites", "suite-d", *options)
                self.refused(session, message)

    def test_reports_that_agree_with_changed_raw_rows_do_not_qualify(self):
        def row(name, column, value):
            def change(session):
                path = session / "suites" / name
                rows = suite_schema.read_rows(path)
                rows[0][column] = value
                suite_schema.write_csv(path, suite_schema.ROW_COLUMNS, rows)
            return change

        def barrier(session):
            host = json.loads((session / "host.json").read_text())
            host["suite_preflight"]["arms"]["bifrost-wf-memo-write"]["step_barrier_verified"] = False
            (session / "host.json").write_text(json.dumps(host))

        block = "memo-write.bifrost.workflow.r1.csv"
        for change, message in (
            (row(block, "census_verified", "false"), "census_verified='false'"),
            (row(block, "work_verified", "false"), "work_verified='false'"),
            (lambda session: (session / "suites" / block).unlink(), "r1: missing"),
            (barrier, "barrier_verified='false'"),
        ):
            with self.subTest(message=message):
                changed = self.copy(change)
                host, profile, matrix = (json.loads((changed / name).read_text()) for name in ("host.json", "profile.json", "matrix.json"))
                cells, exclusions = suite_schema.expected(profile, matrix, ["suite-d"])
                rows = suite_schema.session_rows(changed, cells, host["suite_preflight"])
                suite_schema.write_reports(changed, rows, cells, exclusions, profile, host["suite_preflight"]["pg_major"])
                self.refused(changed, message)

    def copy(self, change):
        changed = self.root / "changed"
        shutil.rmtree(changed, ignore_errors=True)
        shutil.copytree(self.session, changed, ignore=shutil.ignore_patterns("drivers"))
        change(changed)
        return changed

    def test_a_session_that_does_not_qualify_changes_nothing(self):
        def host(**changes):
            return lambda session: (session / "host.json").write_text(json.dumps({**self.host, **changes}))

        def edit(name, column, value):
            def change(session):
                with (session / name).open(newline="") as stream:
                    rows = list(csv.DictReader(stream))
                self.assertNotEqual(rows[0][column], value)
                rows[0][column] = value
                suite_schema.write_csv(session / name, tuple(rows[0]), rows)
            return change

        before = self.data.read_bytes()
        for change, message in (
            (host(dirty=True), "dirty=True"),
            (host(diagnostic=True), "unverified barriers"),
            (host(locked={**self.host["locked"], "--profile": "smoke"}), "the profile is 'smoke'"),
            (host(repeats=1), "rounds"),
            (edit("suite-comparisons.csv", "verdict", "worse"), "do not reproduce suite-comparisons.csv"),
            (edit("suite-comparisons.csv", "topology_bucket", "multi-cell-distributed"), "do not reproduce suite-comparisons.csv"),
            (edit("suite-summary.csv", "topology_bucket", "multi-cell-distributed"), "do not reproduce suite-summary.csv"),
            (edit("suite-cells.csv", "barrier_verified", "false"), "do not reproduce suite-cells.csv"),
            (lambda session: (session / "suite-summary.csv").unlink(), "do not reproduce suite-summary.csv"),
            (lambda session: (session / "host.json").unlink(), "not readable"),
            (lambda session: (session / "host.json").write_text("{}"), "not readable"),
        ):
            with self.subTest(message=message):
                self.refused(self.copy(change), message)
        self.assertEqual(self.publish(self.session, "0" * 40), 1)
        self.assertEqual(self.data.read_bytes(), before)

    def test_the_arguments_must_name_one_action(self):
        for arguments in ((), (self.session,), ("--plan", self.session, "0" * 40)):
            with self.subTest(arguments=arguments), self.assertRaises(SystemExit):
                self.publish(*arguments)


if __name__ == "__main__":
    unittest.main()
