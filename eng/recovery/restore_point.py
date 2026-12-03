#!/usr/bin/env python3
"""Verify a physical base copy and an isolated paused PostgreSQL restore point."""

import argparse
import hashlib
import json
from pathlib import Path
import re
import sys

from backup_snapshot import verify_retained_backup
from writer_control import GateError, demand, identity, json_command, lsn_value, profile_from, valid_system_id


RESTORE_CHECK = """
SELECT json_build_object(
    'system_identifier', (pg_control_system()).system_identifier::text,
    'instance', current_setting('cluster_name'),
    'paused', CASE WHEN pg_is_in_recovery() THEN pg_get_wal_replay_pause_state() = 'paused' ELSE false END,
    'read_only', current_setting('transaction_read_only') = 'on',
    'in_recovery', pg_is_in_recovery(),
    'replay_lsn', pg_last_wal_replay_lsn(),
    'target_name', current_setting('recovery_target_name'),
    'target_lsn', current_setting('recovery_target_lsn'),
    'target_timeline', current_setting('recovery_target_timeline'),
    'target_action', current_setting('recovery_target_action'),
    'primary_disconnected', current_setting('primary_conninfo') = '',
    'receivers', (SELECT count(*) FROM pg_stat_wal_receiver));
"""


def restore_query(timeline):
    demand(type(timeline) is int and 0 < timeline <= 0xFFFFFFFF, "The recovery timeline is invalid")
    if timeline == 1:
        return RESTORE_CHECK
    # PostgreSQL keeps the timeline history it used for recovery in pg_wal.
    return RESTORE_CHECK.replace("    'receivers',", f"    'history', encode(pg_read_binary_file('pg_wal/{timeline:08X}.history', 0, 1048577, true), 'hex'),\n"
                                  "    'receivers',")


def validate_lineage(timeline, target_lsn, history, expected_digest=None, backup_ranges=()):
    target = lsn_value(target_lsn)
    intervals = {}
    previous_timeline = 0
    previous_fork = 0
    if timeline > 1:
        demand(isinstance(history, str) and 0 < len(history) <= 2097152 and len(history) % 2 == 0
               and re.fullmatch(r"[0-9a-f]+", history) and isinstance(expected_digest, str)
               and re.fullmatch(r"[0-9a-f]{64}", expected_digest), "The recovered timeline history or certified digest is missing")
        payload = bytes.fromhex(history)
        demand(hashlib.sha256(payload).hexdigest() == expected_digest, "The recovered timeline history differs from the archived witness")
        for raw in payload.decode("ascii", errors="replace").splitlines():
            line = raw.lstrip()
            if not line or line.startswith("#"):
                continue
            columns = line.split(maxsplit=2)
            demand(len(columns) >= 2 and re.fullmatch(r"[0-9]{1,10}", columns[0]), "A recovered timeline history entry is invalid")
            ancestor = int(columns[0])
            fork = lsn_value(columns[1].upper())
            demand(previous_timeline < ancestor < timeline and previous_fork <= fork and fork > 0,
                   "The recovered timeline history did not establish ordered ancestry")
            intervals[ancestor] = (previous_fork, fork)
            previous_timeline, previous_fork = ancestor, fork
        demand(1 in intervals, "The recovered timeline history did not reach the original timeline")
    else:
        demand(history is None and expected_digest is None, "The original timeline cannot have a fork history")
    demand(target > previous_fork, "Replay paused on the parent timeline or at the fork boundary")
    intervals[timeline] = (previous_fork, target)
    for wal in backup_ranges:
        span = intervals.get(wal["Timeline"])
        demand(span is not None and span[0] <= lsn_value(wal["Start-LSN"]) < lsn_value(wal["End-LSN"]) <= span[1],
               "The verified backup WAL range is outside the recovered ancestry")
    return None if timeline == 1 else expected_digest


def validate_restore(status, system_id, timeline, target_lsn, target_name=None, instance=None):
    demand(valid_system_id(system_id) and type(timeline) is int and timeline > 0,
           "The backup system identifier or target timeline is invalid")
    demand(status.get("system_identifier") == system_id and (instance is None or status.get("instance") == instance),
           "The restored instance or backup system identifier does not match the recovery point")
    demand(status.get("in_recovery") is True and status.get("paused") is True and status.get("read_only") is True
           and status.get("target_action") == "pause", "PostgreSQL is not read-only and paused in recovery")
    demand(status.get("primary_disconnected") is True and status.get("receivers") == 0,
           "The restored instance can still stream from a primary")
    demand(status.get("target_timeline") == str(timeline), "Recovery did not use the declared numeric timeline")
    demand(lsn_value(status.get("replay_lsn")) == lsn_value(target_lsn), "Replay did not pause at the exact required LSN")
    if target_name is None:
        demand(status.get("target_name") == "" and lsn_value(status.get("target_lsn")) == lsn_value(target_lsn),
               "PostgreSQL is configured for a different recovery target")
    else:
        demand(status.get("target_name") == target_name and status.get("target_lsn") == "",
               "PostgreSQL is configured for a different named recovery target")


def verify_restore(profile, service, instance, base, backup_id, manifest_sha256, timeline, target_lsn,
                   target_name=None, timeline_history_sha256=None):
    demand(identity(service) and identity(instance) and service != profile["writer_service"]
           and all(service != node["service"] for node in profile["nodes"].values()),
           "Use a separate restore instance and PostgreSQL service name")
    target = {"installation": profile["installation"], "restore_instance": instance,
              "system_identifier": profile["system_identifier"], "timeline": timeline, "target_lsn": target_lsn,
              "target_name": target_name, "backup_id": backup_id, "backup_manifest_sha256": manifest_sha256,
              "timeline_history_sha256": timeline_history_sha256}
    evidence = json_command([*profile["controller"], "observe-restore"], "Isolated restore observation",
                            input_data=json.dumps(target))
    demand(all(evidence.get(key) == value for key, value in target.items())
           and evidence.get("writer_route_closed") is True and evidence.get("source_denied") is True
           and evidence.get("independent_read_only_media") is True and type(evidence.get("evidence")) is str
           and bool(evidence["evidence"]), "The restore controller did not verify the exact isolated recovery point")
    backup = verify_retained_backup(base, profile["system_identifier"], backup_id, manifest_sha256)
    restored = json_command(["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-d", f"service={service}", "-c", restore_query(timeline)],
                            "Paused PostgreSQL restore probe", timeout=12)
    validate_restore(restored, profile["system_identifier"], timeline, target_lsn, target_name, instance)
    history_digest = validate_lineage(timeline, target_lsn, restored.get("history"), timeline_history_sha256, backup["walRanges"])
    return {"installation": profile["installation"], "restore_instance": instance, "system_identifier": profile["system_identifier"],
            "timeline": timeline, "target_lsn": target_lsn, "target_name": target_name,
            "backup_id": backup_id, "backup_manifest_sha256": manifest_sha256, "timeline_history_sha256": history_digest,
            "base_verified": True,
            "paused_read_only": True, "isolation_evidence": evidence["evidence"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", type=Path, required=True)
    parser.add_argument("--service", required=True)
    parser.add_argument("--instance", required=True)
    parser.add_argument("--base", type=Path, required=True)
    parser.add_argument("--backup-id", required=True)
    parser.add_argument("--backup-manifest-sha256", required=True)
    parser.add_argument("--timeline", type=int, required=True)
    parser.add_argument("--target-lsn", required=True)
    parser.add_argument("--target-name")
    parser.add_argument("--timeline-history-sha256", help="Certified archive history digest for a child timeline")
    args = parser.parse_args()
    try:
        print(json.dumps(verify_restore(profile_from(args.profile), args.service, args.instance, args.base,
                                        args.backup_id, args.backup_manifest_sha256, args.timeline, args.target_lsn, args.target_name,
                                        args.timeline_history_sha256), indent=2))
    except GateError as error:
        print(str(error), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
