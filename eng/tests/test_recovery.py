"""Regression tests for fail-closed deployment recovery controls."""

from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "recovery"))

from restore_point import validate_lineage, validate_restore
from writer_control import GateError, WriterControl, profile_from


class RecoveryControls(unittest.TestCase):
    def test_restore_requires_pause_identity_timeline_source_isolation_and_target(self):
        current = {"system_identifier": "42", "instance": "restored", "in_recovery": True, "read_only": True,
                   "paused": True, "target_action": "pause", "primary_disconnected": True, "receivers": 0,
                   "target_timeline": "2", "replay_lsn": "0/A", "target_name": "point", "target_lsn": ""}
        validate_restore(current, "42", 2, "0/A", "point", "restored")
        for field, invalid in (("system_identifier", "43"), ("target_timeline", "1"), ("replay_lsn", "0/B"),
                               ("receivers", 1), ("primary_disconnected", False), ("paused", False),
                               ("target_name", "another"), ("instance", "primary")):
            with self.subTest(field=field), self.assertRaises(GateError):
                validate_restore({**current, field: invalid}, "42", 2, "0/A", "point", "restored")

    def test_child_timeline_rejects_ancestor_stop_and_wrong_backup_lineage(self):
        history = b"1\t0/300\tthe original timeline\n2\t0/500\tpromotion after a second fork\n"
        digest = hashlib.sha256(history).hexdigest()
        backup = {"Timeline": 2, "Start-LSN": "0/350", "End-LSN": "0/455"}
        self.assertEqual(validate_lineage(4, "0/700", history.hex(), digest, [backup]), digest)
        with self.assertRaisesRegex(GateError, "parent timeline or at the fork boundary"):
            validate_lineage(4, "0/500", history.hex(), digest)
        with self.assertRaisesRegex(GateError, "outside the recovered ancestry"):
            validate_lineage(4, "0/700", history.hex(), digest, [{**backup, "Timeline": 3}])
        with self.assertRaisesRegex(GateError, "differs from the archived witness"):
            validate_lineage(4, "0/700", history.hex(), "0" * 64)

if __name__ == "__main__":
    unittest.main()
