import tempfile
import unittest
from pathlib import Path

import ledger
import p2


class AcceptanceTests(unittest.TestCase):
    def test_freeze(self):
        rows = p2.cases()
        self.assertEqual(50, len(rows))
        for field in ("id", "account", "source", "test"):
            self.assertEqual(50, len({row[field] for row in rows}))
        self.assertEqual(30, sum(row["fit"] == "Partial" for row in rows))

    def test_changed_join_is_rejected(self):
        for field in ("source", "account", "need", "test", "criterion", "id"):
            with self.subTest(field=field), tempfile.TemporaryDirectory() as temp:
                path = Path(temp) / "manifest.csv"
                rows = p2.cases()
                rows[0][field] = rows[1][field]
                ledger.write_csv(path, rows)
                with self.assertRaises(ValueError):
                    p2.cases(path)

    def test_discovery_requires_every_variant_once(self):
        rows = [dict(test="Case", variants="one|two")]
        p2.discover(" Case(one)\n Case(two)", rows)
        for listing in ("Case(one)", "Case(two)\nCase(two)", "Case(one)\nCase(two)\nCase(three)"):
            with self.assertRaises(ValueError):
                p2.discover(listing, rows)

    def test_backlog_includes_exactly_the_feed_and_one_warmup(self):
        import json
        import p2ledger
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "115.json"
            sent = list(map(str, range(200)))
            data = dict(id="115", revision="test", pausedMs=5000, resumeMs=100, clearMs=7000, backlog=100,
                        produced=sent, received=dict.fromkeys([*sent, "warmup"], "00:00:02"))
            path.write_text(json.dumps(data))
            p2ledger.measurements(path, "test")
            for update in [dict(clearMs=15001), dict(revision="stale"), dict(produced=sent[:-1]),
                           dict(received={}), dict(resumeMs=5001), dict(backlog=1)]:
                path.write_text(json.dumps(data | update))
                with self.assertRaises(ValueError):
                    p2ledger.measurements(path, "test")

    def test_comparison_checks_each_order_and_all_arms(self):
        import json
        import p2ledger
        import p1
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "313.json"
            revision = p1.revision()
            samples = [dict(Scale=scale, Pair=i, Arm=arm, Order="AB" if i % 2 == 0 else "BA",
                            Render=[1] * 5, Refresh=[1] * 100, Search=[1] * 105, Completed=100, Seconds=1)
                       for scale in [70, 700] for i in range(6) for arm in "AB"]
            data = dict(id="313", revision=revision, baseline=p2.CONTROL, results=samples,
                        hash=p2.digest(p1.ROOT / "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.BenchmarkArm.cs"))
            path.write_text(json.dumps(data))
            self.assertEqual(len(p2ledger.measurements(path, revision)), 6)
            for rows in [samples[:-1], samples + samples[:1],
                         [s | dict(Completed=92) if s["Arm"] == "B" and s["Order"] == "BA" else s for s in samples],
                         [samples[0] | dict(Search=[1]), *samples[1:]]]:
                path.write_text(json.dumps(data | dict(results=rows)))
                with self.assertRaises(ValueError):
                    p2ledger.measurements(path, revision)

    def test_retained_companion_requires_exact_pass_and_revision(self):
        import json
        import p2ledger
        with tempfile.TemporaryDirectory() as temp:
            folder = Path(temp)
            trx = folder / "matrix.trx"
            for outcome in ("Passed", "Skipped", "Failed"):
                trx.write_text(f'<Results><UnitTestResult testName="PackagedTaskLogFollowsCursorAcrossOriginRestart" outcome="{outcome}" /></Results>')
                metadata = dict(revision="candidate", original="a" * 64, extract=p2.digest(trx))
                (folder / "source.json").write_text(json.dumps(metadata))
                if outcome == "Passed":
                    self.assertEqual(p2ledger.cli_proof(folder, "candidate"), metadata["extract"])
                else:
                    with self.assertRaises(ValueError):
                        p2ledger.cli_proof(folder, "candidate")
                with self.assertRaises(ValueError):
                    p2ledger.cli_proof(folder, "old")
                trx.write_text("<Results/>")
                with self.assertRaises(ValueError):
                    p2ledger.cli_proof(folder, "candidate")
