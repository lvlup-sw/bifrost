import csv
from pathlib import Path
import tempfile
import unittest

from compact_report import ROOT, load, screen


class CompactEvidence(unittest.TestCase):
    def test_thresholds(self):
        for key, value in (("perSecond", 97), ("p99", 110), ("clientUs", 110), ("backendUs", 110)):
            self.assertEqual(screen(key, [100, 100], [value] * 2)[2], "inside")
            outside = value + (-1 if key == "perSecond" else 1)
            self.assertEqual(screen(key, [100, 100], [outside] * 2)[2], "outside")
            self.assertEqual(screen(key, [94, 106], [100, 100])[2], "no signal")

    def test_fail_closed(self):
        for name, mode in (("compact", "compare"), ("isolate", "isolate"),
                           ("low-spin", "low-spin"), ("timers", "timers"), ("sweep", "sweep")):
            path = ROOT / (name + ".csv")
            load(path, mode, 2)
            with path.open() as source:
                rows = list(csv.DictReader(source))
            with tempfile.TemporaryDirectory() as work:
                target = Path(work) / "changed.csv"
                mutations = [(1, "version", "-1"), (1, "clientCpuMs", "nan"),
                             (0, "backendCpuMs", ""), (0, "policy", "no-fill")]
                if mode == "low-spin":
                    mutations.append((1, "spinLimit", "1"))
                if mode in ("timers", "sweep"):
                    mutations.append((1, "roundUp", "False"))
                if mode == "compare":
                    mutations.extend([(17, "retries", "0"), (25, "reconciled", "0")])
                for i, key, value in mutations:
                    bad = rows.copy()
                    bad[i] = {**bad[i], key: value}
                    with target.open("w") as output:
                        writer = csv.DictWriter(output, fieldnames=rows[0])
                        writer.writeheader()
                        writer.writerows(bad)
                    with self.subTest(mode=mode, key=key), self.assertRaises(ValueError):
                        load(target, mode, 2)


if __name__ == "__main__":
    unittest.main()
