import csv
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

import ledger
import p1
import ratings


class CatalogueTests(unittest.TestCase):
    def test_snapshots_match_archived_dispositions(self):
        digests = {
            "P1": "bad62ad1283d8e7a78e2dafe651930d86a62365f9f7e99c5d2f8587f4beb6440",
            "P2": "0d24867418004069bcf6ef512cac78b8fea8d0016d258c6c11ebcc70b0213e0a",
            "Follow-up": "c1d8551ad2d17d65464e51e3b15e955002f1c7ab03be61ebd78d6eccded25c9a",
        }
        for stage, expected in digests.items():
            with self.subTest(stage=stage):
                data = ratings.encoded(ratings.before(stage))
                self.assertEqual(hashlib.sha256(data).hexdigest(), expected)


class EvidenceTests(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        self.revision = p1.revision()
        self.manifest = {row["id"]: row for row in p1.cases()}
        self.row = self.manifest["416"].copy()
        self.folder = self.root / self.row["project"]
        self.folder.mkdir()
        self.trx = self.folder / "matrix.trx"
        self.trx.write_text(f'<Results><UnitTestResult testName="{self.row["test"]}" outcome="Passed"/></Results>')
        self.samples = self.folder / "416.json"
        pairs = [dict(order=o, A=[1], B=[2]) for o in ["AB", "BA"] * 3]
        self.samples.write_text(json.dumps(dict(id="416", revision=self.revision, cells=[dict(pairs=pairs)])))
        self.row["sha256"] = hashlib.sha256(self.samples.read_bytes()).hexdigest()
        (self.root / "revision.txt").write_text(self.revision)
        (self.root / "passed.json").write_text(json.dumps(dict(revision=self.revision, cases=[self.row])))

    def test_missing_or_duplicate_cases_never_make_a_complete_ledger(self):
        for runs in [[self.root], [self.root, self.root]]:
            with self.assertRaises(ValueError):
                ledger.build(self.root / "out", self.revision, runs)

    def test_stale_or_modified_evidence_is_refused(self):
        with self.assertRaises(ValueError):
            ledger.evidence(self.root, self.manifest, "0" * 40)
        original = self.trx.read_text()
        self.trx.write_text(original.replace("Passed", "NotExecuted"))
        with self.assertRaises(ValueError):
            ledger.evidence(self.root, self.manifest, self.revision)
        self.trx.write_text(original)
        self.samples.write_text(self.samples.read_text() + " ")
        with self.assertRaises(ValueError):
            ledger.evidence(self.root, self.manifest, self.revision)

    def test_partial_report_preserves_every_unverified_decision(self):
        output = self.root / "out"
        ledger.build(output, self.revision, [self.root], partial=True)
        original = ratings.before("P1")
        updated = ledger.read_csv(output / "disposition.csv")
        self.assertEqual([a["ID"] for a, b in zip(original, updated, strict=True) if a != b], ["416"])
        with (output / "p1-ledger.csv").open() as source:
            rows = list(csv.DictReader(source))
        self.assertEqual(len(rows), 68)
        self.assertEqual([r["id"] for r in rows if r["outcome"] == "Passed"], ["416"])
        self.assertTrue(all(not row["file"] and not row["artifact"] for row in rows if row["id"] != "416"))

    def test_partial_report_still_requires_selected_source(self):
        with self.assertRaisesRegex(ValueError, "Expected one source"):
            ledger.location(dict(self.row, test="MissingSelectedVariant"), self.revision)

    def test_partial_report_rejects_empty_selection_and_missing_artifacts(self):
        self.samples.unlink()
        with self.assertRaises(FileNotFoundError):
            ledger.build(self.root / "out", self.revision, [self.root], partial=True)
        (self.root / "passed.json").write_text(json.dumps(dict(revision=self.revision, cases=[])))
        with self.assertRaisesRegex(ValueError, "Empty verification"):
            ledger.build(self.root / "out", self.revision, [self.root], partial=True)

    def test_portable_report_keeps_verified_outcomes_without_host_output(self):
        self.trx.write_text(self.trx.read_text().replace('/>', ' computerName="private"><Output>private</Output></UnitTestResult>'))
        output = self.root / "portable"
        ledger.build(output, self.revision, [self.root], partial=True, portable=True)
        row = next(r for r in ledger.read_csv(output / "p1-ledger.csv") if r["id"] == "416")
        results = output / row["artifact"]
        p1.results(results, [self.row["test"]])
        self.assertNotIn("private", results.read_text())
        self.assertEqual(row["original_trx_sha256"], hashlib.sha256(self.trx.read_bytes()).hexdigest())
        self.assertEqual(row["trx_sha256"], hashlib.sha256(results.read_bytes()).hexdigest())
        self.assertEqual(self.samples.read_bytes(), (output / row["samples"]).read_bytes())
