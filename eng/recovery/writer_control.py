#!/usr/bin/env python3
"""Validate a PostgreSQL writer topology and gate an operator-directed handover."""

import argparse
import json
from pathlib import Path
import re
import subprocess
import sys
import time


IDENTITY = re.compile(r"[a-z][a-z0-9_]{0,62}\Z")
SYSTEM_ID = re.compile(r"[1-9][0-9]{0,19}\Z")
LSN = re.compile(r"([0-9A-F]{1,8})/([0-9A-F]{1,8})\Z")

PROFILE_FIELDS = {"installation", "system_identifier", "writer_service", "nodes", "controller"}
NODE_FIELDS = {"id", "failure_domain", "service"}
STATUS = """
SELECT json_build_object(
    'system_identifier', (pg_control_system()).system_identifier::text,
    'instance', current_setting('cluster_name'),
    'timeline', (pg_control_checkpoint()).timeline_id,
    'in_recovery', pg_is_in_recovery(),
    'read_only', current_setting('transaction_read_only') = 'on',
    'synchronous_commit', current_setting('synchronous_commit'),
    'fsync', current_setting('fsync') = 'on',
    'synchronous_standby_names', current_setting('synchronous_standby_names'),
    'receivers', (SELECT coalesce(json_agg(status), '[]'::json) FROM pg_stat_wal_receiver),
    'standbys', (SELECT coalesce(json_agg(json_build_object('id', application_name,
                        'state', state, 'sync_state', sync_state, 'flush_lsn', flush_lsn)), '[]'::json)
                 FROM pg_stat_replication));
"""


class GateError(RuntimeError):
    """An operation could not establish a required recovery control."""


def demand(condition, message):
    if not condition:
        raise GateError(message)


def identity(value):
    return isinstance(value, str) and IDENTITY.fullmatch(value)


def valid_system_id(value):
    return isinstance(value, str) and SYSTEM_ID.fullmatch(value) and int(value) < 2**64


def lsn_value(value):
    match = LSN.fullmatch(value) if isinstance(value, str) else None
    demand(match, "A PostgreSQL WAL LSN is invalid")
    return (int(match[1], 16) << 32) + int(match[2], 16)


def profile_from(path):
    try:
        profile = json.loads(path.read_text())
    except (OSError, ValueError):
        raise GateError("The recovery profile could not be read") from None
    demand(type(profile) is dict and profile.keys() == PROFILE_FIELDS, "The recovery profile fields are invalid")
    demand(identity(profile["installation"]), "The installation ID is invalid")
    demand(valid_system_id(profile["system_identifier"]), "The PostgreSQL system identifier is invalid")
    demand(identity(profile["writer_service"]), "The writer service name is invalid")
    controller = profile["controller"]
    demand(isinstance(controller, list) and controller and all(type(value) is str and value for value in controller)
           and Path(controller[0]).is_absolute(), "The controller must be an absolute executable command")
    records = profile["nodes"]
    demand(isinstance(records, list) and len(records) >= 3, "Declare a writer, successor and repair standby")
    nodes = {}
    services = {profile["writer_service"]}
    for entry in records:
        demand(type(entry) is dict and entry.keys() == NODE_FIELDS and all(identity(value) for value in entry.values()),
               "A recovery node entry is invalid")
        demand(entry["id"] not in nodes and entry["service"] not in services,
               "Recovery node IDs and PostgreSQL service names must be unique")
        nodes[entry["id"]] = entry
        services.add(entry["service"])
    profile["nodes"] = nodes
    return profile


def json_command(command, purpose, *, input_data=None, timeout=45):
    try:
        result = subprocess.run(command, input=input_data, text=True, capture_output=True, timeout=timeout)
        demand(result.returncode == 0, f"{purpose} failed")
        value = json.loads(result.stdout)
    except (OSError, ValueError, subprocess.TimeoutExpired):
        raise GateError(f"{purpose} did not supply valid evidence") from None
    demand(type(value) is dict, f"{purpose} did not supply a JSON object")
    return value


class WriterControl:
    """Coordinate independently attested fences with direct database probes."""

    def __init__(self, profile, psql="psql", wait=60):
        self.profile = profile
        self.psql = psql
        self.wait = wait

    def control(self, verb, **fields):
        request = {"installation": self.profile["installation"], **fields}
        reply = json_command([*self.profile["controller"], verb], f"Controller {verb}", input_data=json.dumps(request))
        demand(reply.get("installation") == request["installation"], f"Controller {verb} returned a different installation")
        demand(type(reply.get("epoch")) is int and reply["epoch"] >= 0 and type(reply.get("evidence")) is str
               and bool(reply["evidence"]), f"Controller {verb} returned no validated epoch or evidence reference")
        if "operation" in fields:
            demand(reply.get("operation") == fields["operation"], f"Controller {verb} returned a different operation")
        return reply

    def query(self, service, sql=STATUS):
        return json_command([self.psql, "-XqAtw", "-v", "ON_ERROR_STOP=1", "-d", f"service={service}", "-c", sql],
                            f"PostgreSQL service {service}", timeout=12)

    def postgres(self, instance, service=None):
        status = self.query(service or self.profile["nodes"][instance]["service"])
        demand(status.get("system_identifier") == self.profile["system_identifier"],
               f"PostgreSQL node {instance} belongs to a different cluster")
        demand(status.get("instance") == instance, f"PostgreSQL probe reached a different node than {instance}")
        return status

    def validate_pair(self, writer, standby):
        nodes = self.profile["nodes"]
        demand(writer in nodes and standby in nodes and writer != standby, "The writer/standby pair is invalid")
        demand(nodes[writer]["failure_domain"] != nodes[standby]["failure_domain"],
               "The writer and standby share a failure domain")

    def protected(self, writer, standby, through_lsn=None):
        self.validate_pair(writer, standby)
        active = self.postgres(writer)
        passive = self.postgres(standby)
        demand(active.get("in_recovery") is False and active.get("read_only") is False, "The selected writer cannot write")
        demand(passive.get("in_recovery") is True and passive.get("read_only") is True
               and passive.get("receivers") == ["streaming"], "The selected standby is not a streaming replica")
        demand(active.get("fsync") is True and passive.get("fsync") is True,
               "The primary or standby has disabled durable WAL flush")
        demand(active.get("synchronous_commit") in ("on", "remote_apply")
               and active.get("synchronous_standby_names") == f"FIRST 1 ({standby})",
               "The writer permits an acknowledgment without the designated standby")
        matching = [entry for entry in active["standbys"] if entry.get("id") == standby]
        demand(len(matching) == 1 and matching[0].get("state") == "streaming" and matching[0].get("sync_state") == "sync",
               "The designated standby is not the writer's streaming synchronous peer")
        flush = matching[0].get("flush_lsn")
        lsn_value(flush)
        if through_lsn is not None:
            demand(lsn_value(flush) >= lsn_value(through_lsn), "The synchronous standby has not flushed the required WAL")
        return flush

    def routed(self, writer, epoch):
        state = self.control("observe")
        demand(state.get("route") == writer and state["epoch"] == epoch and state.get("sole_writer") == writer,
               "The controller did not verify one writable node on the selected route")
        active = self.postgres(writer, self.profile["writer_service"])
        demand(active.get("in_recovery") is False and active.get("read_only") is False
               and active.get("synchronous_commit") in ("on", "remote_apply"),
               "The client writer route does not enforce protected acknowledgment")
        return state["evidence"]

    def wait_for_protection(self, writer, standby, required_lsn):
        deadline = time.monotonic() + self.wait
        while True:
            try:
                return self.protected(writer, standby, required_lsn)
            except GateError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.5)

    def reconnect(self, former, writer, repair, operation, epoch, required_timeline, required_lsn):
        self.validate_pair(former, writer)
        self.validate_pair(writer, repair)
        demand(former != repair, "The fenced writer cannot act as the immediate repair standby")
        demand(identity(operation) and type(epoch) is int and epoch > 0, "The operation ID or fenced epoch is invalid")
        demand(type(required_timeline) is int and required_timeline > 0, "The acknowledgment timeline is invalid")
        lsn_value(required_lsn)
        args = {"operation": operation, "expected_epoch": epoch, "former": former, "writer": writer, "repair": repair,
                "required_lsn": required_lsn, "required_timeline": required_timeline}
        staged = self.control("observe-handover", **args)
        demand(staged["epoch"] == epoch and staged.get("sole_writer") == writer and staged.get("route") is None
               and staged.get("former_fenced") is True, "Reconnect requires a fenced writer and closed route")
        repaired = self.control("repair", **args)
        demand(repaired["epoch"] == epoch and repaired.get("route") is None,
               "Standby repair did not keep client routing closed")
        flush = self.wait_for_protection(writer, repair, required_lsn)
        timeline = self.postgres(writer).get("timeline")
        demand(type(timeline) is int and timeline > required_timeline, "The promoted writer has no proven new timeline")
        try:
            opened = self.control("open", **args)
            demand(opened["epoch"] == epoch and opened.get("route") == writer
                   and opened.get("former_fenced") is True and opened.get("sole_writer") == writer,
                   "The controller did not publish the protected writer at the fenced epoch")
            route_evidence = self.routed(writer, epoch)
        except GateError:
            closed = self.control("close", **args)
            demand(closed["epoch"] == epoch and closed.get("route") is None and closed.get("old_sessions_revoked") is True,
                   "Reconnect failed and route closure could not be verified")
            raise
        return {"installation": self.profile["installation"], "writer": writer, "epoch": epoch,
                "synchronous_standby": repair, "standby_flush_lsn": flush, "route_evidence": route_evidence,
                "fence_evidence": staged["evidence"], "operation": operation, "timeline": timeline,
                "system_identifier": self.profile["system_identifier"]}

    def handover(self, former, writer, repair, operation, epoch, required_timeline, required_lsn):
        self.validate_pair(former, writer)
        self.validate_pair(writer, repair)
        demand(former != repair, "The fenced writer cannot act as the immediate repair standby")
        demand(identity(operation) and type(epoch) is int and epoch >= 0, "The operation ID or expected epoch is invalid")
        demand(type(required_timeline) is int and required_timeline > 0, "The acknowledgment timeline is invalid")
        lsn_value(required_lsn)
        args = {"operation": operation, "expected_epoch": epoch, "former": former, "writer": writer, "repair": repair,
                "required_lsn": required_lsn, "required_timeline": required_timeline}
        closed = self.control("close", **args)
        demand(closed["epoch"] == epoch and closed.get("route") is None and closed.get("old_sessions_revoked") is True,
               "Client routing and former writer sessions are still open")
        fenced = self.control("fence", **args)
        demand(fenced["epoch"] == epoch + 1 and fenced.get("route") is None and fenced.get("former_fenced") is True,
               "The former writer's external fence has not been verified")
        args["expected_epoch"] = fenced["epoch"]
        successor = self.postgres(writer)
        demand(successor.get("in_recovery") is True and successor.get("read_only") is True,
               "The nominated successor must still be read-only")
        demand(successor.get("timeline") == required_timeline, "The successor has not recovered the acknowledgment timeline")
        replay = self.query(self.profile["nodes"][writer]["service"],
                            "SELECT json_build_object('replayed', pg_last_wal_replay_lsn());")["replayed"]
        demand(lsn_value(replay) >= lsn_value(required_lsn), "The successor has not replayed the required acknowledged WAL")
        promoted = self.control("promote", **args)
        demand(promoted["epoch"] == args["expected_epoch"] and promoted.get("route") is None
               and promoted.get("sole_writer") == writer and promoted.get("former_fenced") is True,
               "The promotion did not keep the client route closed and former writer fenced")
        return self.reconnect(former, writer, repair, operation, args["expected_epoch"], required_timeline, required_lsn)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", type=Path, required=True)
    commands = parser.add_subparsers(dest="action", required=True)
    check = commands.add_parser("check", help="Observe a designated active writer and standby")
    check.add_argument("writer")
    check.add_argument("standby")
    check.add_argument("--epoch", type=int, required=True)
    check.add_argument("--required-lsn")
    for name, description in (("handover", "Close, fence, promote, repair, then reconnect"),
                              ("reconnect", "Resume after promotion with an already fenced epoch")):
        command = commands.add_parser(name, help=description)
        command.add_argument("former")
        command.add_argument("writer")
        command.add_argument("repair")
        command.add_argument("--operation", required=True)
        command.add_argument("--epoch", type=int, required=True)
        command.add_argument("--required-lsn", required=True)
        command.add_argument("--required-timeline", type=int, required=True)
    args = parser.parse_args()
    try:
        control = WriterControl(profile_from(args.profile))
        if args.action == "handover":
            evidence = control.handover(args.former, args.writer, args.repair, args.operation, args.epoch,
                                        args.required_timeline, args.required_lsn)
        elif args.action == "reconnect":
            evidence = control.reconnect(args.former, args.writer, args.repair, args.operation, args.epoch,
                                        args.required_timeline, args.required_lsn)
        else:
            evidence = {"writer": args.writer, "standby": args.standby,
                        "standby_flush_lsn": control.protected(args.writer, args.standby, args.required_lsn),
                        "route_evidence": control.routed(args.writer, args.epoch)}
        print(json.dumps(evidence, indent=2))
    except GateError as error:
        print(str(error), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
