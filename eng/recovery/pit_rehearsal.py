#!/usr/bin/env python3
"""Exercise a clean PostgreSQL PITR with owned disposable volumes and an independent effect ledger."""
import argparse
import hashlib
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import secrets
import sqlite3
import subprocess
import time

from restore_point import RESTORE_CHECK, restore_query, validate_lineage, validate_restore
from verify_restore_artifacts import metadata, seal, verify
from writer_control import GateError


POINT = "before_fixture_external_ack_loss"
ORIGINAL = "order-export:fixture-001"
UNKNOWN = "order-export:fixture-unconfirmed"
EFFECT = "effect:order-export:001"
UNKNOWN_EFFECT = "effect:order-export:002"
CHILD_POINT = "after_fixture_timeline_fork"


def now():
    return datetime.now(timezone.utc).isoformat()


def podman(*args):
    result = subprocess.run(["podman", *args], check=False, text=True, capture_output=True, timeout=45)
    if result.returncode:
        raise RuntimeError(f"podman {args[0]} failed: {result.stderr.strip() or result.stdout.strip()}")
    return result.stdout.strip()


def container_log(name):
    result = subprocess.run(["podman", "logs", name], text=True, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, timeout=15, check=False)
    return result.stdout


def await_result(read, accepted, context, timeout=35):
    expires = time.monotonic() + timeout
    last = None
    while time.monotonic() < expires:
        try:
            last = read()
            if accepted(last):
                return last
        except RuntimeError as error:
            last = error
        time.sleep(.2)
    raise RuntimeError(f"Timed out waiting for {context}: {last}")


def sql_statement(connection, statement, writable=False):
    settings = ["-c", "SET default_transaction_read_only=off"] if writable else []
    return podman("exec", "--user", "postgres", connection, "psql", "-qAXt",
                  "--no-password", "--set", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "postgres", "-d", "postgres",
                  *settings, "-c", statement)


def pg_shell(name, body, user="postgres"):
    return podman("exec", "--user", user, name, "sh", "-euc", body)


def quote(value):
    return "'" + value.replace("'", "''") + "'"


def assert_read_only(name):
    try:
        sql_statement(name, "INSERT INTO fixture.operation VALUES ('forbidden','none','pending',0)")
    except RuntimeError as error:
        if "read-only transaction" in str(error) or "during recovery" in str(error):
            return
        raise
    raise RuntimeError("The restored server accepted a write with the gate closed")


def reference_sql(reference):
    return ", ".join(str(value) if type(value) is int else quote(value) for value in reference.values())


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def rehearse(image, output):
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    run = "strategos-dr-" + secrets.token_hex(5)
    primary, restored, missing_wal, fork_source, child, ancestor = [
        run + "-" + name for name in ("source", "restored", "missing-wal", "fork-source", "child", "ancestor")
    ]
    source_data, backup, archive, restore_data, missing_data, child_data, ancestor_data = [
        run + "-" + name for name in ("source-data", "base", "wal", "restored-data", "missing-wal-data", "child-data", "ancestor-data")
    ]
    owned_containers, owned_volumes = [], []
    evidence = dict(run=run, image=image, started_at=now(), mode="isolated fixture", gate="closed")
    objects, keys = output / "objects", output / "keys"
    objects.mkdir(mode=0o700)
    keys.mkdir(mode=0o700)
    for key_id in ("fixture-key-1", "fixture-key-2"):
        key = keys / key_id
        with os.fdopen(os.open(key, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as stream:
            stream.write(secrets.token_bytes(32))
    # Keep each exact version recoverable before creating its database reference.
    payloads = (b"export attempt one\n", b"export result version two\n", b"unreferenced object\n")
    references = [metadata("fixture-export", f"v{index}", f"fixture-key-{min(index, 2)}", payload)
                  for index, payload in enumerate(payloads, 1)]
    versions = [seal(ref, payload, objects, keys) for ref, payload in zip(references, payloads)]
    try:
        for volume in (source_data, backup, archive, restore_data, missing_data, child_data, ancestor_data):
            podman("volume", "create", volume)
            owned_volumes.append(volume)
        podman("run", "-d", "--pull=never", "--network=none", "--name", primary,
               "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
               "-v", f"{source_data}:/var/lib/postgresql/data",
               "-v", f"{backup}:/backup", "-v", f"{archive}:/wal", image, "postgres",
               "-c", "archive_mode=on", "-c",
               "archive_command=if test -e /wal/%f; then cmp -s %p /wal/%f; else cp %p /wal/%f.tmp && mv /wal/%f.tmp /wal/%f; fi")
        owned_containers.append(primary)
        await_result(lambda: sql_statement(primary, "SELECT pg_postmaster_start_time()"), bool, "source PostgreSQL")
        evidence["postgres"] = sql_statement(primary, "SHOW server_version")
        pg_shell(primary, "chown postgres:postgres /backup /wal", user="root")
        sql_statement(primary, """
            CREATE SCHEMA fixture;
            CREATE TABLE fixture.reference (
                object_id text, version text, key_id text, length bigint, sha256 text,
                PRIMARY KEY (object_id,version)
            );
            CREATE TABLE fixture.operation (
                operation_id text PRIMARY KEY, effect_id text NOT NULL UNIQUE,
                disposition text NOT NULL, advances integer NOT NULL
            );
        """)
        # Take the base copy before the references are inserted, so seeing them after restore proves WAL replay.
        pg_shell(primary,
                 "pg_basebackup -h /var/run/postgresql -U postgres -D /backup/base -X stream && pg_verifybackup /backup/base")
        evidence["physical_backup_verified"] = True
        pg_shell(primary, "cp /backup/base/backup_manifest /backup/original && printf corrupt > /backup/base/backup_manifest")
        try:
            pg_shell(primary, "pg_verifybackup /backup/base")
        except RuntimeError:
            evidence["corrupt_base_denied"] = True
        else:
            raise RuntimeError("Invalid physical backup manifest was accepted")
        finally:
            pg_shell(primary, "mv /backup/original /backup/base/backup_manifest")
        for reference in references[:2]:
            sql_statement(primary, f"INSERT INTO fixture.reference VALUES ({reference_sql(reference)})")
        sql_statement(primary,
                      f"INSERT INTO fixture.operation VALUES ({quote(ORIGINAL)},{quote(EFFECT)},'pending',0)")
        with sqlite3.connect(output / "independent-ledger.sqlite3") as external:
            external.execute("CREATE TABLE ingress_ack (operation TEXT PRIMARY KEY, effect TEXT, acknowledged_at TEXT)")
            external.execute("CREATE TABLE destination (effect TEXT PRIMARY KEY, operation TEXT, observed_at TEXT)")
            external.execute("INSERT INTO ingress_ack VALUES (?,?,?)", (ORIGINAL, EFFECT, now()))
            external.commit()

            # Retain a common target only once independently stored artifacts and keys exist.
            target_lsn = sql_statement(primary, f"SELECT pg_create_restore_point({quote(POINT)})")
            target_segment = sql_statement(primary, f"SELECT pg_walfile_name({quote(target_lsn)}::pg_lsn)")
            system_id = sql_statement(primary, "SELECT (pg_control_system()).system_identifier")
            timeline = int(target_segment[:8], 16)
            target_at = now()
            external.execute("INSERT INTO destination VALUES (?,?,?)", (EFFECT, ORIGINAL, now()))
            # The destination committed the effect, but no acknowledgment reached the producer.
            external.execute("INSERT INTO ingress_ack VALUES (?,?,?)", (UNKNOWN, UNKNOWN_EFFECT, now()))
            external.commit()
            sql_statement(primary,
                          f"INSERT INTO fixture.operation VALUES ({quote(UNKNOWN)},{quote(UNKNOWN_EFFECT)},'pending',0)")
            sql_statement(primary, "SELECT pg_switch_wal()")
            await_result(lambda: pg_shell(primary, f"test -s /wal/{target_segment} && echo archived"),
                         lambda value: value == "archived", "target WAL archive")
            evidence["common_point"] = dict(name=POINT, lsn=target_lsn, archived_segment=target_segment,
                                            observed_at=target_at, system_identifier=system_id, timeline=timeline)
            evidence["fault_started_at"] = now()
            interrupted = time.monotonic()
            podman("kill", primary)
            podman("rm", primary)
            owned_containers.remove(primary)
            podman("volume", "rm", source_data)
            owned_volumes.remove(source_data)
            evidence["source_container_removed"] = True
            evidence["source_data_volume_removed"] = True

            # Both destinations are isolated from the source and start from an empty data volume.
            def start_restore(instance, volume, restore_command, target_timeline=timeline, target_point=POINT):
                podman("run", "-d", "--pull=never", "--network=none", "--name", instance,
                       "-v", f"{backup}:/backup:ro", "-v", f"{archive}:/wal:ro",
                       "-v", f"{volume}:/var/lib/postgresql/data",
                       "--entrypoint", "sh", image, "-euc",
                       """
                       cp -a /backup/base/. "$PGDATA"
                       touch "$PGDATA/recovery.signal"
                       exec docker-entrypoint.sh postgres -c archive_mode=off -c hot_standby=on \
                         -c default_transaction_read_only=on -c cluster_name=local_restore \
                         -c "restore_command=$1" \
                         -c "recovery_target_name=$3" -c recovery_target_action=pause \
                         -c "recovery_target_timeline=$2"
                       """, "--", restore_command, str(target_timeline), target_point)
                owned_containers.append(instance)

            start_restore(missing_wal, missing_data, f"test '%f' != {quote(target_segment)} && cp /wal/%f %p")
            await_result(lambda: container_log(missing_wal),
                         lambda log: "recovery ended before configured recovery target was reached" in log,
                         "missing required archived WAL to block recovery")
            evidence["missing_archived_wal_denied"] = True
            start_restore(restored, restore_data, "cp /wal/%f %p")
            await_result(lambda: sql_statement(restored, "SELECT pg_is_in_recovery() AND pg_is_wal_replay_paused()"),
                         lambda value: value == "t", "read-only pause at the exact PITR point")
            restore_status = json.loads(sql_statement(restored, RESTORE_CHECK))
            validate_restore(restore_status, system_id, timeline, target_lsn, POINT, "local_restore")
            evidence["isolated_replay_lsn"] = restore_status["replay_lsn"]
            try:
                validate_restore(restore_status, system_id, timeline + 1, target_lsn, POINT, "local_restore")
            except GateError:
                evidence["wrong_timeline_denied"] = True
            else:
                raise RuntimeError("Restore proof accepted a different timeline")
            assert_read_only(restored)
            check(sql_statement(restored, "SELECT count(*) FROM fixture.operation") == "1",
                  "Expected the original operation without the post-point receipt")
            inventory = json.loads(sql_statement(restored, """
                SELECT json_agg(r ORDER BY version) FROM fixture.reference r
            """))
            inventory_file = output / "restored-inventory.json"
            inventory_file.write_text(json.dumps(inventory, indent=2) + "\n")
            check(inventory == references[:2], "The restored references differ from the selected point")

            expected_path = versions[1]
            expected_ciphertext = expected_path.read_bytes()
            expected_path.unlink()
            evidence["missing_object"] = verify(inventory, objects, keys)
            check(not evidence["missing_object"]["integrity_passed"], "Missing version passed the integrity gate")
            assert_read_only(restored)

            # Install an authenticated replacement with the expected size but the wrong digest.
            seal(references[1], b"z" * references[1]["length"], objects, keys)
            evidence["corrupt_object"] = verify(inventory, objects, keys)
            check(evidence["corrupt_object"]["failures"] == [
                {"reference": 1, "reason": "object digest differs from restored reference"}
            ], "Corrupt version did not trigger the digest gate")
            assert_read_only(restored)

            expected_path.write_bytes(expected_ciphertext)
            key_path = keys / references[1]["key_id"]
            key_bytes = key_path.read_bytes()
            key_path.unlink()
            evidence["missing_key"] = verify(inventory, objects, keys)
            check(not evidence["missing_key"]["integrity_passed"], "Missing decryption key passed the integrity gate")
            assert_read_only(restored)
            key_path.write_bytes(key_bytes)
            evidence["repaired_inventory"] = verify(inventory, objects, keys)
            check(evidence["repaired_inventory"]["integrity_passed"], "Object recovery did not pass the integrity gate")

            approved = reconcile(external, restored)
            check(approved == [(ORIGINAL, EFFECT)], "Unexpected effect eligibility after recovery")
            quarantine = external.execute("SELECT operation FROM quarantine ORDER BY operation").fetchall()
            check(quarantine == [(UNKNOWN,)], "The unconfirmed post-point operation was not quarantined")
            evidence["quarantined"] = [entry[0] for entry in quarantine]
            # Advance the verified operation only after all external evidence and reference checks passed.
            sql_statement(restored, "SELECT pg_wal_replay_resume()")
            await_result(lambda: sql_statement(restored, "SELECT pg_is_in_recovery()"),
                         lambda value: value == "f", "restored database promotion")
            assert_read_only(restored)
            operation, effect = approved[0]
            advance = f"""
                UPDATE fixture.operation SET disposition='continued', advances=advances+1
                WHERE operation_id={quote(operation)} AND effect_id={quote(effect)} AND disposition='pending'
                RETURNING advances
            """
            check(sql_statement(restored, advance, writable=True) == "1", "First continuation did not advance once")
            check(sql_statement(restored, advance, writable=True) == "", "Replayed continuation advanced again")
            evidence["destination_effects"] = external.execute("SELECT count(*) FROM destination").fetchone()[0]
            check(evidence["destination_effects"] == 1, "Destination has an ineligible effect")
            evidence.update(gate="passed for fixture", safe_at=now(),
                            fixture_recovery_seconds=round(time.monotonic() - interrupted, 3),
                            acknowledged_operations=external.execute("SELECT count(*) FROM ingress_ack").fetchone()[0],
                            eligible_continuations=1, eligible_effect=effect,
                            unreferenced_objects_excluded=len(versions) - len(inventory))
            # Reuse the promoted sandbox as a writer on a real child timeline and archive its independent history.
            podman("stop", restored)
            podman("rm", restored)
            owned_containers.remove(restored)
            podman("run", "-d", "--pull=never", "--network=none", "--name", fork_source,
                   "-v", f"{restore_data}:/var/lib/postgresql/data", "-v", f"{archive}:/wal",
                   image, "postgres", "-c", "archive_mode=on", "-c",
                   "archive_command=if test -e /wal/%f; then cmp -s %p /wal/%f; else cp %p /wal/%f.tmp && mv /wal/%f.tmp /wal/%f; fi")
            owned_containers.append(fork_source)
            await_result(lambda: sql_statement(fork_source, "SELECT NOT pg_is_in_recovery()"), lambda value: value == "t", "child writer")
            child_lsn = sql_statement(fork_source, f"SELECT pg_create_restore_point({quote(CHILD_POINT)})")
            child_segment = sql_statement(fork_source, f"SELECT pg_walfile_name({quote(child_lsn)}::pg_lsn)")
            child_timeline = int(child_segment[:8], 16)
            check(child_timeline > timeline, "Promotion did not create a child timeline")
            history_name = f"{child_timeline:08X}.history"
            # Timeline history was created during an archive-disabled first restore.
            pg_shell(fork_source, f'cp -n "$PGDATA/pg_wal/{history_name}" /wal/{history_name}')
            history_digest = pg_shell(fork_source, f"sha256sum /wal/{history_name}").split()[0]
            sql_statement(fork_source, "SELECT pg_switch_wal()")
            await_result(lambda: pg_shell(fork_source, f"test -s /wal/{child_segment} && echo archived"),
                         lambda value: value == "archived", "child timeline WAL archive")
            podman("kill", fork_source)
            podman("rm", fork_source)
            owned_containers.remove(fork_source)

            start_restore(child, child_data, "cp /wal/%f %p", child_timeline, CHILD_POINT)
            await_result(lambda: sql_statement(child, "SELECT pg_is_in_recovery() AND pg_is_wal_replay_paused()"),
                         lambda value: value == "t", "isolated child timeline replay")
            child_status = json.loads(sql_statement(child, restore_query(child_timeline)))
            validate_restore(child_status, system_id, child_timeline, child_lsn, CHILD_POINT, "local_restore")
            validate_lineage(child_timeline, child_lsn, child_status["history"], history_digest)
            evidence["checked_child_timeline"] = {"timeline": child_timeline, "lsn": child_lsn, "history_sha256": history_digest}
            start_restore(ancestor, ancestor_data, "cp /wal/%f %p", child_timeline, POINT)
            await_result(lambda: sql_statement(ancestor, "SELECT pg_is_in_recovery() AND pg_is_wal_replay_paused()"),
                         lambda value: value == "t", "ancestor stop with child configured")
            ancestor_status = json.loads(sql_statement(ancestor, restore_query(child_timeline)))
            validate_restore(ancestor_status, system_id, child_timeline, target_lsn, POINT, "local_restore")
            try:
                validate_lineage(child_timeline, target_lsn, ancestor_status["history"], history_digest)
            except GateError:
                evidence["ancestor_target_denied_with_child_configured"] = True
            else:
                raise RuntimeError("The child timeline proof accepted a stop on its ancestor")
    except Exception:
        for container in owned_containers:
            try:
                (output / f"{container}.log").write_text(container_log(container) + "\n")
            except RuntimeError:
                pass
        raise
    finally:
        evidence["finished_at"] = now()
        (output / "evidence.json").write_text(json.dumps(evidence, indent=2) + "\n")
        for container in reversed(owned_containers):
            podman("rm", "--force", container)
        for volume in reversed(owned_volumes):
            podman("volume", "rm", volume)
    return evidence


def reconcile(external, restored):
    restored_rows = json.loads(sql_statement(restored, "SELECT json_agg(o) FROM fixture.operation o"))
    known = {row["operation_id"]: row for row in restored_rows}
    external.execute("CREATE TABLE quarantine (operation TEXT PRIMARY KEY, reason TEXT NOT NULL)")
    allowed = []
    records = external.execute("SELECT operation,effect FROM ingress_ack ORDER BY operation").fetchall()
    for operation, effect in records:
        destination = external.execute("SELECT operation FROM destination WHERE effect=?", (effect,)).fetchone()
        row = known.get(operation)
        if row and row["effect_id"] == effect and destination == (operation,):
            allowed.append((operation, effect))
        else:
            external.execute("INSERT INTO quarantine VALUES (?,?)", (operation, "missing matching restored row or destination record"))
    external.commit()
    return allowed


def main():
    arguments = argparse.ArgumentParser(description=__doc__)
    arguments.add_argument("--image", required=True, help="Cached PostgreSQL 16 image ID")
    arguments.add_argument("--output", type=Path, required=True, help="New directory for outputs")
    options = arguments.parse_args()
    print(json.dumps(rehearse(options.image, options.output), indent=2))


if __name__ == "__main__":
    main()
