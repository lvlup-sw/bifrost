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
