"""A focused result only proves the exact selected variants at the recorded revision."""
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import current


class CurrentTests(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        (self.root / "revision.txt").write_text("abc\n")
        self.folder = self.root / "Bifrost.Durable.Tests"
        self.folder.mkdir()
        build = dict(revision="abc", files={name: "d" * 64 for name in current.runtime_files(self.folder.name)})
        (self.folder / "binaries.json").write_text(json.dumps(build))
        self.rows = [dict(id="A", project=self.folder.name, test="One", variants="True|False"),
                     dict(id="B", project=self.folder.name, test="Other", variants="default")]
        self.names = ["One(True)", "One(False)"]
        (self.folder / "discovery.txt").write_text("\n".join(self.names))
        (self.folder / "run.log").write_text("tests passed\n")
        self.results(self.names)
        where = patch("current.ledger.location", side_effect=lambda row, _: row["test"])
        self.locate = where.start()
        self.addCleanup(where.stop)
        cases = patch("current.ledger.read_csv", return_value=self.rows)
        cases.start()
        self.addCleanup(cases.stop)

    def results(self, names, outcome="Passed"):
        items = "".join(f'<UnitTestResult testName="{name}" outcome="{outcome}"/>' for name in names)
        (self.folder / "matrix.trx").write_text("<TestRun>" + items + "</TestRun>")

    def test_focused_report_only_resolves_selected_sources(self):
        result = current.assemble(self.root, "abc", ["A"])
        self.locate.assert_called_once_with(self.rows[0], "abc")
        self.assertFalse(result["catalogue_certified"])
        self.assertEqual(self.names, result["variants"])
        with self.assertRaises(ValueError):
            current.assemble(self.root, "abc", None)

    def test_skipped_failed_duplicate_missing_or_extra_results_never_pass(self):
        for names, outcome in [(self.names, "NotExecuted"), (self.names, "Failed"),
                               (self.names[:1], "Passed"), (self.names * 2, "Passed"),
                               (self.names + ["Other"], "Passed")]:
            self.results(names, outcome)
            with self.assertRaises(ValueError):
                current.assemble(self.root, "abc", ["A"])

    def test_missing_artifacts_and_stale_sources_fail(self):
        with self.assertRaises(ValueError):
            current.assemble(self.root, "old", ["A"])
        (self.folder / "discovery.txt").write_text("One(True)\n")
        with self.assertRaises(ValueError):
            current.assemble(self.root, "abc", ["A"])
        (self.folder / "matrix.trx").unlink()
        with self.assertRaises(ValueError):
            current.assemble(self.root, "abc", ["A"])

    def test_prebuilt_assemblies_must_match_the_candidate(self):
        with patch("current.p1.ROOT", self.root):
            project = self.folder.name
            folder = self.root / "tests" / project / "bin" / "Release" / "net10.0"
            folder.mkdir(parents=True)
            for name in current.runtime_files(project):
                (folder / name).write_bytes(b"4.2.0-rc.2+abc")
            build = current.runtime_build(project, "abc")
            self.assertEqual(current.runtime_files(project), set(build["files"]))
            (folder / "Bifrost.Durable.dll").write_bytes(b"4.2.0-rc.2+def")
            with self.assertRaisesRegex(ValueError, "Stale"):
                current.runtime_build(project, "abc")
            build["files"].pop("Bifrost.Durable.dll")
            (self.folder / "binaries.json").write_text(json.dumps(build))
            with self.assertRaisesRegex(ValueError, "identity"):
                current.assemble(self.root, "abc", ["A"])

    def test_unknown_empty_and_duplicated_selections_fail(self):
        for selection in [["A", "A"], [], ["C"]]:
            with self.assertRaises(ValueError):
                current.select(self.rows, selection)
