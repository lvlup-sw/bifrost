#!/usr/bin/env python3
"""Exercise synchronous acknowledgment and a fenced writer change in an isolated Podman pod."""
import argparse
import json
from pathlib import Path
import secrets
import subprocess
import time

from pit_rehearsal import await_result, check, now, podman, quote, sql_statement
from writer_control import GateError, STATUS, WriterControl


def configure_replica(name, pod, image, data, origin, instance, port, repair=None):
    arguments = ["-c", f"synchronous_standby_names=FIRST 1 ({repair})"] if repair else []
    podman("run", "-d", "--pull=never", "--pod", pod, "--name", name,
           "-v", f"{data}:/var/lib/postgresql/data", "--entrypoint", "sh", image, "-euc",
           """
           if ! test -s "$PGDATA/PG_VERSION"; then
             chown postgres:postgres "$PGDATA"
             chmod 700 "$PGDATA"
             gosu postgres pg_basebackup -D "$PGDATA" -X stream \
                 -d "host=127.0.0.1 port=$1 user=postgres application_name=bootstrap_$2"
             gosu postgres touch "$PGDATA/standby.signal"
             printf "primary_conninfo = 'host=127.0.0.1 port=%s user=postgres application_name=%s'\n" \
                 "$1" "$2" >> "$PGDATA/postgresql.auto.conf"
           fi
           port="$3"
           shift 3
           exec docker-entrypoint.sh postgres -c "port=$port" "$@"
           """, "--", str(origin), instance, str(port), "-c", f"cluster_name={instance}", *arguments)


def peer_query(node, port, statement):
    return podman("exec", "--user", "postgres", node, "psql", "-qAXt", "--no-password",
                  "--set", "ON_ERROR_STOP=1", "-U", "postgres", "-d", "postgres",
                  "-h", "127.0.0.1", "-p", str(port), "-c", statement)


def pending_write(node, port, application, operation):
    return subprocess.Popen(
        ["podman", "exec", "--user", "postgres", "--env", f"PGAPPNAME={application}", node, "psql",
         "-qAXt", "--no-password", "--set", "ON_ERROR_STOP=1", "-U", "postgres", "-d", "postgres",
         "-h", "127.0.0.1", "-p", str(port),
         "-c", f"INSERT INTO public.fixture_receipt VALUES ({quote(operation)}) ON CONFLICT DO NOTHING"],
        text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)


def wait_for_synchronous_ack(node, port, application, client):
    await_result(lambda: peer_query(node, port, f"""
            SELECT count(*) FROM pg_stat_activity
            WHERE application_name={quote(application)} AND wait_event='SyncRep'
        """), lambda count: count == "1", f"{application} to wait on synchronous standbys")
    check(client.poll() is None, "A write acknowledged without synchronous protection")


def validate_sync_peer(node, port, standby):
    await_result(lambda: peer_query(node, port, f"""
            SELECT count(*) FROM pg_stat_replication
            WHERE application_name={quote(standby)} AND state='streaming' AND sync_state='sync'
        """), lambda count: count == "1", f"{standby} synchronous replication")
    check(peer_query(node, port, "SHOW synchronous_commit") == "on", "Writer acknowledgments are not synchronous")


def signal_terminated(process):
    if process and process.poll() is None:
        process.terminate()
        try:
            process.communicate(timeout=4)
        except subprocess.TimeoutExpired:
            process.kill()
            process.communicate(timeout=4)


class FixtureController(WriterControl):
    """Run the operational verifier against the fixture database and local route callback."""

    def __init__(self, system_id, query, transition):
        super().__init__({"installation": "local_fixture", "system_identifier": system_id,
                         "writer_service": "route", "nodes": {
                             node: {"failure_domain": domain, "service": node}
                             for node, domain in (("writer", "fixture_a"), ("protected_standby", "fixture_b"),
                                                  ("repair_standby", "fixture_c"))}}, wait=6)
        self.query_fixture = query
        self.transition = transition

    def query(self, service, sql=STATUS):
        return json.loads(self.query_fixture(service, sql))

    def control(self, verb, **fields):
        return self.transition(verb, fields)


def simulate(image, output):
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    run = "strategos-ha-" + secrets.token_hex(5)
    pod = run + "-pod"
    primary, standby, replacement = [run + "-" + name for name in ("primary", "standby", "repair")]
    primary_data, standby_data, replacement_data = [node + "-data" for node in (primary, standby, replacement)]
    owned_volumes, nodes = [], []
    pod_created = False
    clients = []
    evidence = dict(run=run, image=image, started_at=now(), fixture="single-host synchronous physical replication",
                    writer_route="closed")
    try:
        podman("pod", "create", "--network", "none", "--name", pod)
        pod_created = True
        for storage in (primary_data, standby_data, replacement_data):
            podman("volume", "create", storage)
            owned_volumes.append(storage)
        podman("run", "-d", "--pull=never", "--pod", pod, "--name", primary,
               "-e", "POSTGRES_HOST_AUTH_METHOD=trust", "-v", f"{primary_data}:/var/lib/postgresql/data", image,
               "postgres", "-c", "cluster_name=writer")
        nodes.append(primary)
        await_result(lambda: peer_query(primary, 5432, "SELECT NOT pg_is_in_recovery()"),
                     lambda active: active == "t", "original writer")
        evidence["postgres"] = sql_statement(primary, "SHOW server_version")
        configure_replica(standby, pod, image, standby_data, 5432, "protected_standby", 5433, "repair_standby")
        nodes.append(standby)
        await_result(lambda: peer_query(standby, 5433, "SELECT pg_is_in_recovery()"),
                     lambda active: active == "t", "protected standby")
        sql_statement(primary, "ALTER SYSTEM SET synchronous_standby_names = 'FIRST 1 (protected_standby)'")
        sql_statement(primary, "SELECT pg_reload_conf()")
        validate_sync_peer(primary, 5432, "protected_standby")
        peer_query(primary, 5432, "CREATE TABLE public.fixture_receipt (operation text PRIMARY KEY)")
        acknowledgments = []
        for index in range(3):
            operation = f"protected-{index}"
            peer_query(primary, 5432, f"INSERT INTO public.fixture_receipt VALUES ({quote(operation)})")
            acknowledgments.append(dict(operation=operation, observed_at=now()))
        (output / "acks.json").write_text(json.dumps(acknowledgments, indent=2) + "\n")

        system_id = peer_query(primary, 5432, "SELECT (pg_control_system()).system_identifier")
        required_timeline = int(peer_query(primary, 5432, "SELECT (pg_control_checkpoint()).timeline_id"))
        required_lsn = peer_query(primary, 5432, "SELECT flush_lsn FROM pg_stat_replication WHERE application_name='protected_standby'")
        podman("kill", standby)
        old_client = pending_write(primary, 5432, "uncertain_producer", "uncertain-operation")
        clients.append(old_client)
        wait_for_synchronous_ack(primary, 5432, "uncertain_producer", old_client)
        evidence["ack_paused_after_standby_loss"] = True

        evidence["primary_loss_at"] = now()
        interrupted = time.monotonic()
        podman("kill", primary)
        old_client.communicate(timeout=15)
        evidence["interrupted_producer_exit"] = old_client.returncode
        check(old_client.returncode != 0, "Interrupted producer unexpectedly acknowledged")
        state = dict(epoch=0, route="writer", sole_writer="writer", former_fenced=False, old_sessions_revoked=False)
        events = []
        ports = {"writer": (primary, 5432), "protected_standby": (standby, 5433), "repair_standby": (replacement, 5434)}
        fault = {"deny_fence": True}

        def query(service, sql):
            resolved = state["route"] if service == "route" else service
            if resolved is None:
                raise GateError("Fixture writer route is closed")
            node, port = ports[resolved]
            return peer_query(node, port, sql)

        def transition(verb, fields):
            if "expected_epoch" in fields and fields["expected_epoch"] != state["epoch"]:
                raise GateError("Fixture controller rejected a stale operation epoch")
            events.append(verb)
            if verb == "close":
                state.update(route=None, old_sessions_revoked=True)
            elif verb == "fence" and not fault["deny_fence"]:
                podman("rm", primary)
                nodes.remove(primary)
                podman("start", standby)
                await_result(lambda: peer_query(standby, 5433, "SELECT pg_is_in_recovery()"),
                             lambda active: active == "t", "protected standby restart")
                try:
                    peer_query(standby, 5432, "SELECT NOT pg_is_in_recovery()")
                except RuntimeError as error:
                    check("Connection refused" in str(error), "Old writer probe failed for an unexpected reason")
                else:
                    raise RuntimeError("Former primary is still reachable")
                state.update(epoch=1, sole_writer=None, former_fenced=True)
                evidence["former_writer_fenced"] = True
                await_result(lambda: peer_query(standby, 5433, "SELECT pg_last_wal_replay_lsn() >= " + quote(required_lsn)),
                             lambda active: active == "t", "acknowledgment watermark replay")
            elif verb == "promote":
                check(state["former_fenced"] and state["route"] is None, "Promotion began before fencing and route closure")
                check(peer_query(standby, 5433, "SELECT pg_promote(true, 20)") == "t", "Standby promotion failed")
                state["sole_writer"] = "protected_standby"
                present = peer_query(standby, 5433, "SELECT operation FROM public.fixture_receipt ORDER BY operation").splitlines()
                lost = [ack["operation"] for ack in acknowledgments if ack["operation"] not in present]
                evidence.update(lost_acknowledged=lost, uncertain_present_at_promotion="uncertain-operation" in present)
                check(not lost, "Promoted writer did not recover every acknowledged commit")
            elif verb == "repair":
                retry = pending_write(standby, 5433, "replay_producer", "uncertain-operation")
                clients.append(retry)
                if evidence["uncertain_present_at_promotion"]:
                    retry.communicate(timeout=10)
                    check(retry.returncode == 0, "Existing operation could not be reconciled")
                    retry = pending_write(standby, 5433, "replay_producer", "protected-reconnect-probe")
                    clients.append(retry)
                wait_for_synchronous_ack(standby, 5433, "replay_producer", retry)
                evidence["ack_paused_until_repair"] = True
                configure_replica(replacement, pod, image, replacement_data, 5433, "repair_standby", 5434)
                nodes.append(replacement)
                await_result(lambda: peer_query(replacement, 5434,
                                               "SELECT pg_is_in_recovery() AND EXISTS (SELECT FROM pg_stat_wal_receiver WHERE status='streaming')"),
                             lambda value: value == "t", "read-only replacement standby replay")
                _, error = retry.communicate(timeout=20)
                check(retry.returncode == 0, f"Protected retry did not finish: {error}")
            elif verb == "open":
                check(state["former_fenced"], "Route opened before fencing")
                state["route"] = "protected_standby"
            return {**state, "evidence": f"local-fixture/{len(events)}/{verb}"}

        control = FixtureController(system_id, query, transition)
        try:
            control.handover("writer", "protected_standby", "repair_standby", "local_upgrade", 0, required_timeline, required_lsn)
        except GateError:
            check(events == ["close", "fence"] and state["route"] is None, "Fence failure allowed promotion or routing")
            evidence["unproved_fence_denied"] = True
        else:
            raise RuntimeError("Recovery accepted an unproved external fence")
        fault["deny_fence"] = False
        evidence["controlled_handover"] = control.handover("writer", "protected_standby", "repair_standby",
                                                            "local_upgrade", 0, required_timeline, required_lsn)
        evidence["controller_events"] = events
        evidence["required_ack_lsn"] = required_lsn
        check(peer_query(standby, 5433, "SELECT count(*) FROM public.fixture_receipt WHERE operation='uncertain-operation'") == "1",
              "Uncertain operation was not resolved to one stable receipt")
        evidence.update(writer_route="local probe routed to protected promoted writer on port 5433",
                        safe_at=now(), fixture_recovery_seconds=round(time.monotonic() - interrupted, 3),
                        protected_acknowledged=len(acknowledgments), recovered_operation="uncertain-operation")
    except Exception:
        for node in nodes:
            try:
                (output / f"{node}.log").write_text(podman("logs", node) + "\n")
            except RuntimeError:
                pass
        raise
    finally:
        for client in clients:
            signal_terminated(client)
        evidence["finished_at"] = now()
        (output / "evidence.json").write_text(json.dumps(evidence, indent=2) + "\n")
        if pod_created:
            podman("pod", "rm", "--force", pod)
        for volume in reversed(owned_volumes):
            podman("volume", "rm", volume)
    return evidence


def main():
    arguments = argparse.ArgumentParser(description=__doc__)
    arguments.add_argument("--image", required=True, help="Cached PostgreSQL 16 image ID")
    arguments.add_argument("--output", type=Path, required=True, help="New directory for outputs")
    options = arguments.parse_args()
    print(json.dumps(simulate(options.image, options.output), indent=2))


if __name__ == "__main__":
    main()
