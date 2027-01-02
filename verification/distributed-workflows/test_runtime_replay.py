"""Fail-closed controls for the runtime replay inputs."""
import tempfile
import unittest
from pathlib import Path

from runtime_replay import _binaries, _check_tests


class RuntimeReplayTests(unittest.TestCase):
    def test_stale_missing_or_replaced_library(self):
        with tempfile.TemporaryDirectory() as temp:
            folder = Path(temp)
            suite = "Bifrost.Server.Tests"
            revision = "a" * 40
            for binary in ("Bifrost.dll", "Bifrost.Durable.dll", suite + ".dll"):
                (folder / binary).write_text("+" + revision)
            with self.assertRaisesRegex(ValueError, "Incomplete"):
                _binaries(folder, suite, revision)
            server = folder / "Bifrost.Server.dll"
            server.write_text("+" + "b" * 40)
            with self.assertRaisesRegex(ValueError, "Stale"):
                _binaries(folder, suite, revision)
            server.write_text("+" + revision)
            identity = _binaries(folder, suite, revision)
            server.write_text("different+" + revision)
            self.assertNotEqual(identity, _binaries(folder, suite, revision))

    def test_missing_skipped_or_failed_observations(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "capture.trx"
            good = (
                '<TestRun xmlns="urn:test"><Counters total="2" executed="2" passed="2"/>'
                '<UnitTestResult testName="First" outcome="Passed"/>'
                '<UnitTestResult testName="Second(arg)" outcome="Passed"/></TestRun>'
            )
            methods = ("First", "Second")
            path.write_text(good)
            _check_tests(path, methods)
            for bad in (
                good.replace("Second", "First"),
                good.replace('executed="2"', 'executed="1"'),
                good.replace("Passed", "NotExecuted", 1),
                good.replace("Passed", "Failed", 1),
            ):
                path.write_text(bad)
                with self.assertRaisesRegex(ValueError, "Incomplete"):
                    _check_tests(path, methods)
