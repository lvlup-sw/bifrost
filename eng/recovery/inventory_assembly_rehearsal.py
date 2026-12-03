#!/usr/bin/env python3
"""Verify the assembled inventory against a physical PostgreSQL restore and an independent catalog."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import uuid

from pit_rehearsal import await_result, check, now, pg_shell, podman, quote, sql_statement


POINT = "inventory_fixture_point"


def encoded(value):
    return json.dumps(value, separators=(",", ":"))


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


def pg_port(container):
    return podman("port", container, "5432/tcp").split(":")[-1]


def seed(primary, catalog):
    system = sql_statement(primary, "SELECT (pg_control_system()).system_identifier")
    activation = encoded({"formatVersion": 1, "service": "fixture", "graphDigest": digest("graph"),
                          "coordinatorArtifact": digest("fixture coordinator"),
                          "coordinatorBindings": {"reduce": digest("fixture binding")},
                          "coordinatorReaders": {"fixture.result.v1": digest("fixture reader")},
                          "workers": [{"job": "fixture_job", "version": 1, "handler": "fixture_handler",
                                       "artifactDigest": digest("fixture worker"), "handlerDigest": digest("fixture handler"),
                                       "inputReaderDigest": digest("fixture reader"), "resultReaderDigest": digest("fixture reader")}],
                          "settings": {}})
    work = str(uuid.uuid4())
    address = {"Tenant": "tenant", "Scope": "fixture-scope", "Generation": 1, "InvocationId": str(uuid.uuid4())}
    visit = encoded({"Visit": {"WorkId": work, "Intent": {"Run": {"Tenant": address["Tenant"], "Scope": address["Scope"],
                                           "Generation": address["Generation"], "ActivationId": digest(activation)},
                                           "InvocationId": address["InvocationId"],
                                           "Job": {"Name": "fixture_job", "Version": 1},
                                           "ResultSchema": "fixture.result.v1",
                                           "Executable": {"Handler": "fixture_handler", "ArtifactDigest": digest("fixture worker"),
                                                          "HandlerDigest": digest("fixture handler"),
                                                          "InputReaderDigest": digest("fixture reader"),
                                                          "ResultReaderDigest": digest("fixture reader")}}}})
    result_json = "42"
    result_digest = digest(result_json)
    result = encoded({"Id": work.replace("-", "") + ":1", "Address": address, "Schema": "fixture.result.v1",
                      "ActivationId": digest(activation), "Json": result_json, "Digest": result_digest})
    document = encoded({"Run": {"Tenant": "tenant", "ActivationId": digest(activation), "GraphDigest": digest("graph")},
                        "ActivationManifest": activation})
    reference = {"Scope": "tenant", "Kind": 6, "Location": "fixture_location", "Version": "object_version_1",
                 "Size": len("fixture artifact"), "Sha256": digest("fixture artifact"), "KeyVersion": "key_version_1"}
    identity = {"SystemIdentifier": system, **{key: reference[key] for key in ("Scope", "Kind", "Location", "Version")}}
    receipt_id = digest(encoded(identity))
    receipt_times = sql_statement(catalog, """
        SELECT json_build_object('RegisteredAt', now(), 'RetainUntil', now() + interval '30 minutes')
    """)
    receipt = {"Id": receipt_id, "Reference": reference, **json.loads(receipt_times)}
    sql_statement(catalog, f"""
        CREATE SCHEMA strategos_recovery;
        CREATE TABLE strategos_recovery.artifact_registration (
            id text PRIMARY KEY, reference bytea NOT NULL, retain_until timestamptz NOT NULL, registered_at timestamptz NOT NULL
        );
        INSERT INTO strategos_recovery.artifact_registration VALUES ({quote(receipt_id)},
            convert_to({quote(encoded(reference))}, 'UTF8'), {quote(receipt['RetainUntil'])}, {quote(receipt['RegisteredAt'])});
    """)
    launch_id = str(uuid.uuid4())
    launch = encoded({"Id": launch_id, "WorkId": work, "Request": {"Address": address},
                      "Artifact": {"ObjectVersion": reference["Version"],
                                   "Reference": {"SchemaVersion": 1, "Location": reference["Location"],
                                                 "Sha256": reference["Sha256"], "MediaType": "text/plain",
                                                 "Length": reference["Size"]}},
                      "ArtifactRegistration": receipt})
    sql_statement(primary, f"""
        CREATE SCHEMA fixture_documents;
        CREATE SCHEMA fixture_bus;
        CREATE SCHEMA strategos_allocation;
        CREATE TABLE fixture_documents.mt_doc_workflowrundocument (data jsonb NOT NULL);
        CREATE TABLE fixture_documents.mt_doc_workflowresultdocument (data jsonb NOT NULL);
        CREATE TABLE fixture_documents.mt_doc_workflowvisitdocument (data jsonb NOT NULL);
        CREATE TABLE fixture_documents.mt_doc_workflowsupervisorlaunch (id uuid PRIMARY KEY, data jsonb NOT NULL);
        CREATE TABLE fixture_bus.messages (id uuid PRIMARY KEY, body jsonb);
        CREATE TABLE strategos_allocation.migration (version integer PRIMARY KEY);
        CREATE TABLE strategos_allocation.intent (
            tenant text NOT NULL, work_id uuid NOT NULL, scope text NOT NULL, generation bigint NOT NULL,
            invocation_id uuid NOT NULL, PRIMARY KEY (tenant, work_id)
        );
        CREATE TABLE strategos_allocation.outcome (
            tenant text NOT NULL, work_id uuid NOT NULL, revision bigint NOT NULL, result_reference text,
            outcome_kind smallint NOT NULL, PRIMARY KEY (tenant, work_id, revision)
        );
        CREATE TABLE fixture_bus.artifacts (id text PRIMARY KEY, registration jsonb NOT NULL);
        INSERT INTO fixture_documents.mt_doc_workflowrundocument VALUES ({quote(document)});
        INSERT INTO fixture_documents.mt_doc_workflowresultdocument VALUES ({quote(result)});
        INSERT INTO fixture_documents.mt_doc_workflowvisitdocument VALUES ({quote(visit)});
        INSERT INTO strategos_allocation.migration VALUES (3);
        INSERT INTO strategos_allocation.intent VALUES
            ({quote(address['Tenant'])}, {quote(work)}, {quote(address['Scope'])}, {address['Generation']}, {quote(address['InvocationId'])});
        INSERT INTO strategos_allocation.outcome VALUES ({quote(address['Tenant'])}, {quote(work)}, 1, {quote(result_digest)}, 1);
        INSERT INTO fixture_documents.mt_doc_workflowsupervisorlaunch VALUES ({quote(launch_id)}, {quote(launch)});
    """)
    return system


def rehearse(image, output):
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    run = f"strategos-inventory-{uuid.uuid4().hex[:10]}"
    primary, isolated, catalog = [f"{run}-{suffix}" for suffix in ("source", "isolated", "catalog")]
    mounts = {name: f"{run}-{name}" for name in ("base", "wal", "source-data", "isolated-data", "catalog-data")}
    nodes, volumes = [], []
    try:
        for volume in mounts.values():
            podman("volume", "create", volume)
            volumes.append(volume)
        for node, volume, settings in ((primary, "source-data", ["-v", f"{mounts['base']}:/backup", "-v", f"{mounts['wal']}:/wal"]),
                                       (catalog, "catalog-data", [])):
            postgres = ["-c", "cluster_name=protected_fixture", "-c", "archive_mode=on", "-c",
                        "archive_command=cp -n %p /wal/%f"] if node == primary else []
            podman("run", "-d", "--pull=never", "--name", node, "--publish", "127.0.0.1::5432",
                   "-e", "POSTGRES_HOST_AUTH_METHOD=trust", "-v", f"{mounts[volume]}:/var/lib/postgresql/data",
                   *settings, image, "postgres", *postgres)
            nodes.append(node)
            await_result(lambda: sql_statement(node, "SELECT pg_is_in_recovery()"), lambda value: value == "f", f"{node} readiness")
        pg_shell(primary, "chown postgres:postgres /backup /wal", user="root")
        pg_shell(primary, "pg_basebackup -h /var/run/postgresql -U postgres -D /backup/base -X stream && pg_verifybackup /backup/base")
        manifest = pg_shell(primary, "sha256sum /backup/base/backup_manifest").split()[0]
        system = seed(primary, catalog)
        target = sql_statement(primary, f"SELECT pg_create_restore_point({quote(POINT)})")
        segment = sql_statement(primary, f"SELECT pg_walfile_name({quote(target)}::pg_lsn)")
        timeline = int(segment[:8], 16)
        observed = now()
        sql_statement(primary, "SELECT pg_switch_wal()")
        await_result(lambda: pg_shell(primary, f"test -s /wal/{segment} && echo archived"),
                     lambda value: value == "archived", "required archived WAL")
        podman("run", "-d", "--pull=never", "--name", isolated, "--publish", "127.0.0.1::5432",
               "-v", f"{mounts['base']}:/backup:ro", "-v", f"{mounts['wal']}:/wal:ro",
               "-v", f"{mounts['isolated-data']}:/var/lib/postgresql/data", "--entrypoint", "sh", image, "-euc", """
               cp -a /backup/base/. "$PGDATA"
               touch "$PGDATA/recovery.signal"
               exec docker-entrypoint.sh postgres -c cluster_name=isolated_fixture -c archive_mode=off -c hot_standby=on \
                 -c default_transaction_read_only=on -c 'restore_command=cp /wal/%f %p' -c recovery_target_action=pause \
                 -c "recovery_target_timeline=$1" -c "recovery_target_name=$2"
               """, "--", str(timeline), POINT)
        nodes.append(isolated)
        await_result(lambda: sql_statement(isolated, "SELECT pg_is_in_recovery() AND pg_is_wal_replay_paused()"),
                     lambda value: value == "t", "isolated PITR target")
        check(sql_statement(isolated, "SELECT pg_last_wal_replay_lsn()") == target, "Physical restore paused at the wrong position")
        env = os.environ | {f"STRATEGOS_INVENTORY_{role}": f"Host=127.0.0.1;Port={pg_port(container)};Username=postgres;Database=postgres"
                            for role, container in (("PROTECTED", primary), ("ISOLATED", isolated), ("CATALOG", catalog))}
        env["STRATEGOS_INVENTORY_RECOVERY_TARGET"] = f"{system}|{timeline}|{target}|{manifest}|{observed}"
        root = Path(__file__).resolve().parents[2]
        run_test = subprocess.run(["dotnet", "run", "--project", "tests/Strategos.Durable.Tests", "-c", "Release",
                                   "--no-restore", "--no-build", "--", "--treenode-filter", "/*/*/RecoveryInventoryAssemblyTests/*"],
                                  cwd=root, env=env, capture_output=True, text=True, timeout=90, check=False)
        (output / "tests.log").write_text(run_test.stdout + run_test.stderr)
        check(run_test.returncode == 0 and "succeeded: 1" in run_test.stdout, "Integrated recovery assembly proof failed")
        (output / "evidence.json").write_text(json.dumps({"pg_version": sql_statement(primary, "SHOW server_version"),
            "system_identifier": system, "timeline": timeline, "restored_lsn": target, "base_manifest_sha256": manifest,
            "independent_catalog": True, "test": "passed"}, indent=2) + "\n")
    finally:
        for node in reversed(nodes):
            podman("rm", "--force", node)
        for volume in reversed(volumes):
            podman("volume", "rm", volume)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    rehearse(args.image, args.output)


if __name__ == "__main__":
    main()
