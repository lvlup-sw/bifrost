#!/usr/bin/env python3
"""Create and verify a physical base backup on an independent PostgreSQL backup mount."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys

from writer_control import GateError, demand, identity, lsn_value, valid_system_id


def fsync_directory(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def verify_base(base, tool="pg_verifybackup"):
    demand(base.is_dir() and (base / "backup_manifest").is_file(), "The physical backup manifest is missing")
    try:
        result = subprocess.run([tool, str(base.resolve())], check=False, capture_output=True, text=True, timeout=900)
    except (OSError, subprocess.TimeoutExpired):
        raise GateError("Physical backup verification did not finish") from None
    demand(result.returncode == 0, "Physical backup content or required WAL failed verification")


def base_receipt(directory, backup_id):
    base = directory / "base"
    verify_base(base)
    try:
        result = subprocess.run(["pg_controldata", str(base)], text=True, capture_output=True, check=False, timeout=45,
                                env={"LC_ALL": "C", "PATH": os.environ.get("PATH", os.defpath)})
        demand(result.returncode == 0, "The backup cluster identity could not be read")
        match = re.search(r"^Database system identifier:\s+([0-9]+)$", result.stdout, re.MULTILINE)
        demand(match and valid_system_id(match[1]), "The backup does not declare a valid cluster identity")
        manifest = base / "backup_manifest"
        with manifest.open("rb") as stream:
            checksum = hashlib.file_digest(stream, "sha256").hexdigest()
        with manifest.open() as stream:
            ranges = json.load(stream)["WAL-Ranges"]
        demand(type(ranges) is list and bool(ranges), "The backup has no WAL lineage")
        for span in ranges:
            demand(type(span["Timeline"]) is int and span["Timeline"] > 0
                   and lsn_value(span["Start-LSN"]) < lsn_value(span["End-LSN"]), "The backup WAL range is invalid")
    except (OSError, ValueError, KeyError, TypeError, subprocess.TimeoutExpired):
        raise GateError("The backup manifest or PostgreSQL control data is invalid") from None
    return {"backupId": backup_id, "systemIdentifier": match[1], "manifestSha256": checksum, "walRanges": ranges}


def create_backup(store, backup_id, service, expected_system_id):
    demand(identity(backup_id) and identity(service), "Backup ID or libpq service name is invalid")
    demand(valid_system_id(expected_system_id), "The expected PostgreSQL system identifier is invalid")
    directory = store / backup_id
    try:
        directory.mkdir(mode=0o700)
    except OSError:
        raise GateError("Could not reserve an unused directory on the backup mount") from None
    try:
        result = subprocess.run(["pg_basebackup", "--no-password", "--format=plain", "--wal-method=stream",
                                 "--manifest-checksums=SHA256", "--dbname", f"service={service}",
                                 "--pgdata", str(directory / "base")],
                                text=True, capture_output=True, check=False, timeout=3600)
        demand(result.returncode == 0, "Physical backup failed")
        receipt = base_receipt(directory, backup_id)
        demand(receipt["systemIdentifier"] == expected_system_id, "The backup came from a different cluster")
        receipt["verifiedAt"] = datetime.now(timezone.utc).isoformat()
        staged_receipt = directory / ".verified.tmp"
        with staged_receipt.open("x") as stream:
            json.dump(receipt, stream, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        staged_receipt.replace(directory / "verified.json")
        fsync_directory(directory)
        fsync_directory(store)
    except (OSError, subprocess.TimeoutExpired):
        raise GateError("The physical backup was not certified") from None
    return receipt


def verify_retained_backup(base, expected_system_id, backup_id, manifest_sha256):
    demand(identity(backup_id) and re.fullmatch(r"[0-9a-f]{64}", manifest_sha256), "The certified backup identity is invalid")
    demand(base.name == "base" and base.parent.name == backup_id, "The isolated copy does not match the backup ID directory")
    receipt = base_receipt(base.parent, backup_id)
    demand(receipt["systemIdentifier"] == expected_system_id and receipt["manifestSha256"] == manifest_sha256,
           "The isolated backup does not match the certified cluster and manifest digest")
    return receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--store", type=Path, required=True)
    parser.add_argument("--backup-id", required=True)
    parser.add_argument("--service", required=True)
    parser.add_argument("--system-identifier", required=True)
    args = parser.parse_args()
    try:
        print(json.dumps(create_backup(args.store, args.backup_id, args.service, args.system_identifier), indent=2))
    except GateError as error:
        print(str(error), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
