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

from archive_wal import publish, restore
from recovery_health import latest_point
from restore_point import validate_lineage, validate_restore
from writer_control import GateError, WriterControl, profile_from


class RecoveryControls(unittest.TestCase):
    def test_archive_retry_accepts_exact_bytes_and_rejects_name_collision(self):
        with tempfile.TemporaryDirectory() as temporary:
            work = Path(temporary)
            store = work / "archive"
            store.mkdir()
            source = work / "payload"
            target = work / "recovery"
            segment = "000000010000000000000004"
            source.write_bytes(b"original")
            publish(store, segment, source)
            publish(store, segment, source)
            source.write_bytes(b"modified")
            with self.assertRaisesRegex(ValueError, "different bytes"):
                publish(store, segment, source)
            restore(store, segment, target)
            self.assertEqual(target.read_bytes(), b"original")
            with self.assertRaisesRegex(ValueError, "absent"):
                restore(store, "000000010000000000000005", target)
            self.assertEqual(target.read_bytes(), b"original")
            self.assertEqual([entry.name for entry in store.iterdir()], [segment])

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

    def test_catalog_alarm_rejects_stale_points_and_retention_on_another_timeline(self):
        profile = {"installation": "test", "system_identifier": "42", "controller": ["/fixture/controller"]}
        now = datetime.now(timezone.utc)
        point = {"installation": "test", "system_identifier": "42", "timeline": 3,
                 "recorded_at": (now - timedelta(seconds=5)).isoformat(),
                 "retained_through": (now + timedelta(seconds=900)).isoformat(), "lsn": "0/A",
                 "independent": True, "archive_continuous": True, "inventory_verified": True, "backup_id": "base"}
        with patch("recovery_health.json_command", return_value=point):
            self.assertEqual(latest_point(profile, 3, 90, 300)["backup_id"], "base")
            with self.assertRaisesRegex(GateError, "matching verified recovery point"):
                latest_point(profile, 4, 90, 300)
            with self.assertRaisesRegex(GateError, "freshness objective"):
                latest_point(profile, 3, 3, 300)
            with self.assertRaisesRegex(GateError, "retention ends too soon"):
                latest_point(profile, 3, 90, 1200)

    def test_topology_rejects_writer_and_standby_in_same_domain(self):
        profile = {"installation": "test", "system_identifier": "42", "writer_service": "route",
                   "controller": ["/fixture/controller"], "nodes": [
                       {"id": node, "failure_domain": domain, "service": f"db_{node}"}
                       for node, domain in (("writer", "a"), ("standby", "a"), ("repair", "b"))]}
        with tempfile.TemporaryDirectory() as temporary:
            config = Path(temporary) / "profile.json"
            config.write_text(json.dumps(profile))
            control = WriterControl(profile_from(config))
            with self.assertRaisesRegex(GateError, "share a failure domain"):
                control.protected("writer", "standby")
            profile["nodes"][0]["service"] = "route"
            config.write_text(json.dumps(profile))
            with self.assertRaisesRegex(GateError, "must be unique"):
                profile_from(config)


if __name__ == "__main__":
    unittest.main()
