import hashlib
import json
from pathlib import Path
import tempfile
import unittest

import p1


class P1Tests(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.folder = Path(work.name)

    def test_manifest(self):
        self.assertEqual(68, len(p1.cases()))
        manifest = self.folder / "cases.csv"
        data = (p1.HERE / "p1.csv").read_text().splitlines()
        for change in [data[:-1], data[:-1] + [data[1]], data[:-1] + [data[-1].replace("github", "other")]]:
            manifest.write_text("\n".join(change))
            with self.assertRaises(ValueError):
                p1.cases(manifest)

    def test_results_require_each_variant_once(self):
        path = self.folder / "matrix.trx"
        names = p1.names([dict(test="Start", variants="a|b")])
        for outcomes in [["Passed"], ["Passed", "NotExecuted"], ["Failed", "Passed"], ["Passed"] * 3, ["Passed"] * 2]:
            path.write_text("<Results>" + "".join(
                f'<UnitTestResult testName="{names[i % 2]}" outcome="{outcome}"/>'
                for i, outcome in enumerate(outcomes)) + "</Results>")
            if outcomes == ["Passed"] * 2:
                p1.results(path, names)
            else:
                with self.assertRaises(ValueError):
                    p1.results(path, names)

    def test_samples_require_current_balanced_pairs(self):
        row = dict(id="415")
        path = self.folder / "415.json"
        pairs = [dict(order=o, A=[1], B=[2]) for o in ["AB", "BA"] * 3]
        for revision, trials in [("old", pairs), ("new", pairs[:-1]), ("new", pairs[::-1])]:
            path.write_text(json.dumps(dict(id="415", revision=revision, cells=[dict(pairs=trials)])))
            with self.assertRaises(ValueError):
                p1.check_samples(self.folder, row, "new")

    def test_dispatch_samples_are_bound_to_the_report(self):
        sample = self.folder / "140-0-A.json.gz"
        sample.write_bytes(b"original")
        run = dict(samples=sample.name, sha256=hashlib.sha256(sample.read_bytes()).hexdigest())
        pairs = [dict(order=o, A=run, B=run) for o in ["AB", "BA"] * 3]
        report = dict(id="140", revision="new", cells=[dict(pairs=pairs)])
        (self.folder / "140.json").write_text(json.dumps(report))
        p1.check_samples(self.folder, dict(id="140"), "new")
        sample.write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "changed dispatch"):
            p1.check_samples(self.folder, dict(id="140"), "new")
