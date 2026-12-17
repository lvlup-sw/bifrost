import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from short_jobs import measured, resume_pairs


class ResumeTests(unittest.TestCase):
    def test_excludes_incomplete_pair(self):
        with tempfile.TemporaryDirectory() as tmp:
            old = Path(tmp)
            new = old / "new"
            new.mkdir()
            raw = old / "trial.gz"
            raw.write_bytes(b"sample")
            row = dict(screen=False, samples=raw.name, sha256=hashlib.sha256(raw.read_bytes()).hexdigest())
            pair = dict(order="AB", A=row, B=dict(screen=False, samples=[]))
            self.assertEqual([pair], resume_pairs(old, new, dict(pairs=[pair, dict(order="BA", B=row)])))
            self.assertEqual(raw.read_bytes(), (new / raw.name).read_bytes())
            for bad in (dict(pair, order="BA"), dict(pair, A=dict(row, screen=True)), dict(pair, A=dict(row, sha256=""))):
                with self.assertRaises(ValueError):
                    resume_pairs(old, new, dict(pairs=[bad]))

    def test_excludes_suspend(self):
        with patch("short_jobs.subprocess.run"), patch("short_jobs.time.time", side_effect=[0, 600]):
            with self.assertRaises(RuntimeError):
                measured(["probe"])
