"""Suites A to D without an engine: the contract checks, the runner and the gate, against test_stub_driver.py."""
import contextlib
import copy
import csv
import io
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

import ab
import compare
import qualify
import suite_schema as schema
import test_stub_driver as stub

HERE = Path(__file__).resolve().parent
MATRIX = json.loads(schema.MATRIX.read_text())
CPU = str(min(os.sched_getaffinity(0)))
OTHER_CPU = str(max(os.sched_getaffinity(0)))
# Variables of a caller that can change what an engine does.
FOREIGN = dict(NODE_OPTIONS="--no-warnings", PGOPTIONS="-c jit=off", ASPNETCORE_URLS="x", Logging__LogLevel__Default="Trace", OTEL_SDK_DISABLED="true",
               LD_LIBRARY_PATH="/nowhere", MALLOC_ARENA_MAX="1", DOTNET_gcServer="1", GOGC="50", INNGEST_DEV="1", DBOS_APP="x")
INNGEST_FLAGS = ("--queue-workers", "512", "--tick", "10", "--postgres-max-open-conns", "128", "--postgres-max-idle-conns", "128")
DOCKER = """#!/bin/sh
# A container engine whose containers are files.
command=$1; shift
case $command in
  run) id=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \\n'); echo "$*" | tee -a "$STUB_STATE/runs" > "$STUB_STATE/containers/$id"; echo "$id" ;;
  ps) for last; do :; done; grep -ls -- "${last#label=}" "$STUB_STATE"/containers/* | sed 's|.*/||' ;;
  rm) for id; do case $id in -*) ;; *) rm -f "$STUB_STATE/containers/$id" ;; esac; done ;;
  logs) cat "$STUB_STATE/log" 2>/dev/null ;;
  image) for last; do :; done; name=${last%%@*}; printf 'sha256:id ["%s@sha256:%064d"]\\n' "${name%:*}" 1 ;;
  *) echo stub ;;
esac
"""


def profile(name="standard"):
    raw = schema.resolve(name)
    return json.loads(raw), schema.sha256(raw)


def cells_of(suite="suite-a", name="standard", **selection):
    return schema.expected(profile(name)[0], MATRIX, [suite], **selection)[0]


def gone(pid):
    """A killed orphan can stay a zombie when nothing reaps it, so look at its state."""
    for _ in range(100):
        try:
            if Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0] == "Z":
                return True
        except (FileNotFoundError, ProcessLookupError):
            return True
        time.sleep(0.02)
    return False


class Contract(unittest.TestCase):
    """profile.json, matrix.json and the rules for one row."""

    def overlay(self, **workloads):
        raw = json.loads(schema.PROFILE.read_text())
        raw["overlays"] = {"smoke": {"workloads": workloads}}
        return json.dumps(raw).encode()

    def test_an_overlay_only_changes_what_exists(self):
        self.assertEqual(json.loads(schema.resolve("smoke", self.overlay(**{"*": {"trials": 1}})))["workloads"]["crash-takeover"]["trials"], 1)
        self.assertNotIn("trials", json.loads(schema.resolve("smoke", self.overlay(**{"*": {"trials": 1}})))["workloads"]["fork4"])
        smoke = json.loads(schema.resolve("smoke", self.overlay(fork4={"cells": [{"depth": 8}]})))
        self.assertEqual(smoke["workloads"]["fork4"]["cells"], [{"depth": 8}])
        self.assertNotIn("overlays", smoke)
        for bad, message in (
            ({"*": {"trails": 1}}, "no workload has that key"),
            ({"fork5": {"ramp_s": 1}}, "unknown key profile.workloads.fork5"),
            ({"fork4": {"ramps": 1}}, "unknown key profile.workloads.fork4.ramps"),
            ({"fork4": {"ramp_s": "1"}}, "changes the type"),
            ({"fork4": {"cells": [{"depth": 8, "turns": 1}]}}, "exactly the keys"),
            ({"memo-write": {"cells": [{"depth": 8}]}}, "exactly the keys"),
        ):
            with self.subTest(message), self.assertRaisesRegex(ValueError, message):
                schema.resolve("smoke", self.overlay(**bad))
        with self.assertRaisesRegex(ValueError, "Unknown profile"):
            schema.resolve("fast")

    def test_both_profiles_give_every_engine_a_cell_or_an_exclusion(self):
        for name in ("standard", "smoke"):
            cells, exclusions = schema.expected(profile(name)[0], MATRIX, schema.SUITES)
            covered = {(c["entry"], c["engine"]) for c in cells} | {(x["entry"], x["engine"]) for x in exclusions}
            self.assertEqual(covered, {(entry, engine) for entry in MATRIX["entries"] for engine in MATRIX["engines"]})
            self.assertEqual(len({schema.key_of(c) for c in cells}), len(cells))

    def test_a_cell_has_the_resolved_settings_and_only_its_axes_in_the_variant(self):
        sleep = [c for c in cells_of("suite-b") if c["arm"] == "bifrost-wf-sleep-timers"]
        self.assertEqual([c["variant"] for c in sleep], ["release_per_s=200", "release_per_s=2000", "release_per_s=500"])
        self.assertEqual((sleep[0]["depth"], sleep[0]["load"], sleep[0]["params"]["lead_s"], sleep[0]["params"]["producers"]), (2048, "parked", 30, 64))
        crash = next(c for c in cells_of("suite-c") if c["entry"] == "crash-takeover")
        self.assertEqual(crash["params"]["lease_s"], 5, "a workload setting wins over the contract section")
        written = json.loads(schema.cells_json(sleep))[0]
        self.assertEqual(list(written), ["arm", "entry", "code", "load", "depth", "variant", "params"])
        drivers = {c["arm"]: c["driver"] for c in cells_of("suite-b")}
        self.assertEqual((drivers["bifrost-wolverine-tx-admit-emit"], drivers["bifrost-wf-tx-admit-emit"]), ("wolverine", "workflow"))

    def test_an_incomplete_matrix_or_selection_is_refused(self):
        def broken(change):
            matrix = copy.deepcopy(MATRIX)
            change(matrix)
            return matrix
        standard = profile()[0]
        fork4 = lambda m: m["entries"]["fork4"]  # noqa: E731
        for change, message in (
            (lambda m: fork4(m)["arms"].pop("dbos"), "need an arm or an exclusion"),
            (lambda m: fork4(m)["arms"].update(dbos={}), "no arm and no exclusion"),
            (lambda m: fork4(m)["arms"].update(dbos={"excluded": ""}), "one reason"),
            (lambda m: fork4(m)["arms"].update(dbos={"dbos-wf-fork4": "best"}), "unknown role"),
            (lambda m: fork4(m)["arms"].update(dbos={"dbos-wf-fork8": "ranked"}), "two entries"),
            (lambda m: fork4(m)["arms"].update(dbos={"mystery-fork4": "ranked"}), "no topology bucket"),
            (lambda m: fork4(m).update(metric="speed"), "invalid suite, load, metric"),
            (lambda m: m["entries"].pop("fork4"), "different workloads"),
            (lambda m: m["entries"]["memo-write"].pop("axes"), "same depth and variant"),
            (lambda m: m["entries"]["fork4"].update(axes=["turns"]), "lack the axes"),
            (lambda m: m["drivers"]["arms"].update(nobody="server"), "unknown arms"),
            (lambda m: m["drivers"]["defaults"].pop("dbos"), "one default driver"),
        ):
            with self.subTest(message), self.assertRaisesRegex(ValueError, message):
                schema.expected(standard, broken(change), ["suite-a"])
        for selection, message in ((dict(suites=["suite-z"]), "Unknown suite"), (dict(suites=["suite-a"], workloads=["fork9"]), "Unknown workload"),
                                   (dict(suites=["suite-a"], engines=["temporal"]), "Unknown engine"), (dict(suites=["suite-a"], workloads=["approval"]), "do not have: approval")):
            with self.subTest(message), self.assertRaisesRegex(ValueError, message):
                schema.expected(standard, MATRIX, **selection)

    def test_the_suites_option(self):
        self.assertEqual(compare.parse_suites("suite-b, baseline"), {"suite-b", "baseline"})
        self.assertEqual(compare.parse_suites("all"), {"baseline", *schema.SUITES})
        with self.assertRaises(ValueError):
            compare.parse_suites("suite-z")

    def test_the_cells_of_a_workload_have_one_shape(self):
        for cells in ([], [{"depth": 8}, {"depth": 9, "turns": 1}]):
            raw = json.loads(schema.PROFILE.read_text())
            raw["workloads"]["fork4"]["cells"] = cells
            with self.assertRaisesRegex(ValueError, "cells of fork4 need the same keys"):
                schema.resolve("standard", json.dumps(raw).encode())

    def test_the_reader_needs_the_exact_header_and_full_rows(self):
        header = ",".join(schema.ROW_COLUMNS)
        full = "x" + "," * (len(schema.ROW_COLUMNS) - 1)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "rows.csv"
            path.write_text(f"{header}\n{full}\n")
            self.assertEqual(schema.read_rows(path)[0]["arm"], "x")
            for text in ("", f"{header},extra\n", header.replace("arm,entry", "entry,arm") + "\n", f"{header}\nx,y\n", f"{header}\n{full},\n"):
                path.write_text(text)
                with self.subTest(text[-20:]), self.assertRaises(ValueError):
                    schema.read_rows(path)

    def test_topology_buckets(self):
        for arm, bucket in {
            "bifrost-wf-fork4": schema.TOPOLOGY_EMBEDDED, "bifrost-wolverine-tx-admit-emit": schema.TOPOLOGY_EMBEDDED, "dbos-wf-fork4": schema.TOPOLOGY_EMBEDDED,
            "npgsql-d2-vector-search": schema.TOPOLOGY_EMBEDDED, "bifrost-server-wf-fork4": schema.TOPOLOGY_HTTP2_SERVER,
            "restate-go-wf-fork4": schema.TOPOLOGY_HTTP2_SERVER, "inngest-wf-fork4": schema.TOPOLOGY_EVENT_BROKER,
            "bifrost-rabbitmq-tx-admit-emit": schema.TOPOLOGY_EVENT_BROKER, "bifrost-multicell-cell-crash": schema.TOPOLOGY_MULTI_CELL,
        }.items():
            self.assertEqual(schema.topology_bucket_for(arm), bucket, arm)
        with self.assertRaises(ValueError):
            schema.topology_bucket_for("mystery-engine-fork4")

    def test_the_run_indexes_imply_the_counts(self):
        cell = {"entry": "saga-retry", "depth": 25, "load": "open", "params": {"ramp_s": 3, "window_s": 40, "retry": {"fault_every": 10}}}
        self.assertEqual(schema.planned_runs(cell), 1075)
        # The faults of 1,075 runs are 0, 10, ..., 1070.
        self.assertEqual(schema.implied_counts(cell, 1075), {"retries": 108, "re_executions": 108, "compensations": 0, "children": 0})
        self.assertEqual(schema.implied_counts(dict(cell, entry="saga-compensate"), 1001), {"retries": 0, "re_executions": 0, "compensations": 101, "children": 0})
        # 107 full tens with 3 escalated runs each, and none in 1070 to 1074.
        self.assertEqual(schema.implied_counts(dict(cell, entry="branch-loop-paced"), 1075)["children"], 321)
        self.assertEqual(schema.implied_counts(dict(cell, entry="branch-loop"), 9)["children"], 2)
        # Each run loses its one open dispatch with the worker.
        for entry, retries, repeated in (("crash-takeover", 320, 320), ("memo-replay", 320, 0), ("cell-crash", 160, 160)):
            self.assertEqual(schema.implied_counts(dict(cell, entry=entry), 320), {"retries": retries, "re_executions": repeated, "compensations": 0, "children": 0})
        planned = {c["arm"]: schema.planned_runs(c) for suite in ("suite-c", "suite-d") for c in cells_of(suite, engines=["dbos"])}
        self.assertEqual((planned["dbos-c3-supervised-restart-crash-takeover"], planned["dbos-c1-global-partition-noisy-neighbor"], planned["dbos-wf-memo-replay"]), (320, 5000, 64))
        self.assertIsNone(planned["dbos-wf-memo-write"])
        planned = {c["entry"]: schema.planned_runs(c) for c in cells_of("suite-d", engines=["bifrost-server"])}
        # 5 trials with 64 held and 64 later runs; 20 moves in 20 s with 25 other runs each second and 2 * 8 runs for each move.
        self.assertEqual((planned["cell-crash"], planned["drained-cutover"], planned["escrow-transfer"]), (640, 820, 1000))

    def errors(self, suite, workload, on, **changes):
        standard, digest = profile()
        cell = next(c for c in cells_of(suite) if c["entry"] == workload and c["engine"] == on)
        values = {k: str(v) for k, v in {**stub.row(cell, standard, digest), **changes}.items()}
        return schema.check_row(values, cell, standard, digest)

    def test_each_row_rule_fails_a_row(self):
        for suite, entry, changes, message in (
            ("suite-a", "fork4", dict(profile_sha256="0"), "another profile"),
            ("suite-a", "fork4", dict(census_verified=""), "census_verified=''"),
            ("suite-a", "fork4", dict(work_verified="false"), "work_verified='false'"),
            ("suite-a", "fork4", dict(engine="Bifrost"), "matrix says 'bifrost'"),
            ("suite-a", "fork4", dict(store=" "), "store=' '"),
            ("suite-a", "fork4", dict(store="redis+postgres"), "PostgreSQL alone"),
            ("suite-a", "fork4", dict(on="inngest", store="postgres+redis"), "PostgreSQL alone"),
            ("suite-a", "fork4", dict(on="restate", store="postgres"), "PostgreSQL alone"),
            ("suite-a", "fork4", dict(entry="fork8"), "another workload"),
            ("suite-a", "fork4", dict(wal_b_per_unit="nan"), "not a finite number"),
            ("suite-a", "fork4", dict(window_s=9), "below 10"),
            ("suite-a", "fork4", dict(window_s=""), "below 10"),
            ("suite-a", "fork4", dict(runs_per_s=900), "not units / window_s"),
            ("suite-a", "fork4", dict(runs_per_s=""), "metric runs_per_s"),
            ("suite-a", "fork4", dict(units=0), "not a positive count"),
            ("suite-a", "fork4", dict(saturated="true"), "saturated='true'"),
            ("suite-a", "fork4", dict(saturated="false"), "saturated='false'"),
            ("suite-a", "fork4", dict(samples=1000), "samples must be blank for a closed load"),
            ("suite-a", "fork4", dict(p50_ms=1), "p50_ms must be blank for a closed load"),
            ("suite-a", "fork4", dict(quiet_p50_ms=1), "quiet_p50_ms must be blank for fork4"),
            ("suite-a", "fork4", dict(started=999), "below units"),
            ("suite-a", "fork4", dict(started=""), "started='' is not a positive count"),
            ("suite-a", "fork4", dict(window_s=11, runs_per_s=round(1000 / 11, 3)), "profile says 12"),
            ("suite-a", "fork4", dict(peak_handlers=129), "peak_handlers='129'"),
            ("suite-a", "fork4", dict(peak_handlers=""), "peak_handlers=''"),
            ("suite-a", "fork4", dict(wal_b_per_unit=""), "wal_b_per_unit='': the store"),
            ("suite-a", "fork4", dict(on="inngest", commits_per_unit=""), "commits_per_unit='': the store"),
            ("suite-a", "fork4", dict(on="restate", store_cpu_ms_per_unit=-1), "store_cpu_ms_per_unit='-1': the store"),
            ("suite-a", "fork4-paced", dict(samples=1048), "1050 runs are due"),
            ("suite-a", "fork4-paced", dict(units=1049), "is one sample"),
            ("suite-a", "fork4-paced", dict(started=1124), "implies 1125"),
            ("suite-a", "fork4-paced", dict(runs_per_s=""), "runs_per_s='' in an open cell"),
            ("suite-a", "fork4-paced", dict(p50_ms=-3), "p50_ms=-3: a run ended"),
            ("suite-a", "fork4-paced", dict(max_ms=""), "max_ms must have a value"),
            ("suite-b", "approval", dict(runs_per_s=100), "must be blank for a parked load"),
            ("suite-b", "approval", dict(window_s=12), "profile says 20.48"),
            ("suite-b", "approval", dict(wake_lag_p99_ms=""), "wake_lag_p99_ms must have a value"),
            ("suite-b", "sleep-timers", dict(wake_lag_p50_ms=-2.5), "a timer fired before"),
            ("suite-b", "approval", dict(samples=2000), "2048 runs are due"),
            ("suite-c", "noisy-neighbor", dict(samples=3998), "4000 runs are due"),
            ("suite-c", "noisy-neighbor", dict(started=9999), "below the 5000 quiet runs and the backlog of 5000"),
            ("suite-c", "noisy-neighbor", dict(jain=0.05), "outside 1/n"),
            ("suite-c", "noisy-neighbor", dict(jain=1.1), "outside 1/n"),
            ("suite-c", "crash-takeover", dict(retries=0), "imply 320"),
            ("suite-c", "crash-takeover", dict(started=64), "implies 320"),
            ("suite-c", "crash-takeover", dict(re_executions=""), "re_executions='', and the run indexes imply 320"),
            ("suite-c", "run-search", dict(retries=1), "retries='1', and the run indexes imply 0"),
            ("suite-c", "schedules", dict(children=1), "children='1', and the run indexes imply 0"),
            ("suite-c", "crash-takeover", dict(units=6, samples=6), "has 5 trials"),
            ("suite-c", "crash-takeover", dict(p99_ms=9), "a p99 needs 1000 samples"),
            ("suite-c", "crash-takeover", dict(runs_per_s=1), "must be blank for a fixed load"),
            ("suite-c", "payload-io-matrix", dict(retries=1), "imply 0"),
            ("suite-a", "fork4-paced", dict(p95_ms=900), "not in order"),
            ("suite-a", "fork4", dict(retries=1), "imply 0"),
            ("suite-a", "fork4", dict(on="restate", commits_per_unit=1), "commits_per_unit must be blank"),
            ("suite-a", "saga-retry", dict(retries=99), "imply 100"),
            ("suite-a", "saga-retry", dict(retries=""), "imply 100"),
            ("suite-a", "saga-retry", dict(re_executions=99), "imply 100"),
            ("suite-a", "saga-compensate", dict(compensations=99), "imply 100"),
            ("suite-a", "branch-loop", dict(children=299), "imply 300"),
            ("suite-a", "branch-loop-paced", dict(children=322), "imply 336"),
            ("suite-a", "fork4-paced", dict(p99_ms="", p95_ms=""), "metric p99_ms"),
            ("suite-a", "fork4-paced", dict(saturated=""), "saturated=''"),
            ("suite-b", "approval", dict(parked_peak=2047), "must park"),
            ("suite-b", "approval", dict(parked_slots=1), "must park"),
            ("suite-b", "approval", dict(parked_slots=""), "must park"),
            ("suite-b", "approval", dict(units=2047), "must park"),
            ("suite-b", "approval", dict(delivery_lag_p50_ms=1), "delivery_lag_p50_ms must be blank for approval"),
            ("suite-b", "approval", dict(wake_lag_p50_ms="", wake_lag_p99_ms=""), "wake_lag_p50_ms='' in a ranked arm"),
            ("suite-b", "sleep-timers", dict(on="restate", wake_lag_p50_ms=""), "wake_lag_p50_ms='' in a ranked arm"),
            ("suite-c", "noisy-neighbor", dict(quiet_p50_ms=18.9), "one handler takes 20 ms"),
            ("suite-d", "agent-stream", dict(units=11520, started=11520, runs_per_s=960), "the delays of 128 runs permit"),
            ("suite-b", "signal-early", dict(delivery_lag_p99_ms=1), "delivery_lag_p99_ms must be blank for signal-early"),
            ("suite-b", "tx-admit-emit-paced", dict(delivery_lag_p99_ms=""), "delivery_lag_p99_ms must have a value for"),
            ("suite-d", "memo-write", dict(units=999), "below min_samples 1000"),
            ("suite-d", "memo-write", dict(overhead_ms=0), "metric overhead_ms"),
            ("suite-d", "memo-write", dict(started=1001), "each run gives one sample"),
            ("suite-d", "memo-replay", dict(started=65), "implies 64"),
            ("suite-d", "memo-replay", dict(re_executions=64), "imply 0"),
            ("suite-d", "memo-replay", dict(re_executions=""), "re_executions='', and the run indexes imply 0"),
            ("suite-d", "vector-search", dict(retries=1), "imply 0"),
            ("suite-d", "forward-reply", dict(on="bifrost-server", compensations=1), "imply 0"),
            ("suite-d", "escrow-transfer", dict(on="bifrost-server", retries=1), "imply 0"),
            ("suite-d", "escrow-transfer", dict(on="bifrost-server", started=1001), "implies 1000"),
            ("suite-d", "escrow-transfer", dict(on="bifrost-server", units=1001, samples=1001), "each run gives one sample"),
            ("suite-d", "drained-cutover", dict(on="bifrost-server", retries=1), "imply 0"),
            ("suite-d", "drained-cutover", dict(on="bifrost-server", started=500), "implies 820"),
            ("suite-d", "drained-cutover", dict(on="bifrost-server", units=21, samples=21), "moves 20 buckets"),
            ("suite-d", "cell-crash", dict(on="bifrost-server", started=320), "implies 640"),
            ("suite-d", "cell-crash", dict(on="bifrost-server", retries=640), "imply 320"),
            ("suite-d", "cell-crash", dict(on="bifrost-server", re_executions=0), "imply 320"),
        ):
            with self.subTest(entry=entry, changes=str(changes)):
                on = changes.pop("on", "bifrost")
                self.assertEqual(self.errors(suite, entry, on), [])
                self.assertRegex("; ".join(self.errors(suite, entry, on, **changes)), message)

    def test_a_row_cannot_be_faster_than_its_delays(self):
        standard, digest = profile()
        for delay, units, message in ((10, 60000, "the delays of 128 runs permit 4751.41"), (10, 51000, None), (50, 11000, "permit 881.4"), (0, 900000, None)):
            cell = next(c for c in cells_of("suite-c") if c["arm"] == "bifrost-wf-payload-io-matrix" and c["params"]["handler_delay_ms"] == delay)
            row = {**stub.row(cell, standard, digest), "units": units, "started": units, "runs_per_s": units / 12}
            errors = schema.check_row({k: str(v) for k, v in row.items()}, cell, standard, digest)
            with self.subTest(delay=delay, units=units):
                self.assertIn(message, errors[0]) if message else self.assertEqual(errors, [])

    def test_a_correct_row_of_every_cell_passes(self):
        for name in ("standard", "smoke"):
            resolved, digest = profile(name)
            for cell in schema.expected(resolved, MATRIX, schema.SUITES)[0]:
                values = {k: str(v) for k, v in stub.row(cell, resolved, digest).items()}
                self.assertEqual(schema.check_row(values, cell, resolved, digest), [], schema.label(cell))

    def test_a_store_beside_postgresql_has_its_own_name(self):
        alone = {c["arm"]: schema.only_postgres(c) for c in schema.expected(profile()[0], MATRIX, schema.SUITES)[0]}
        self.assertEqual({arm for arm, only in alone.items() if not only},
                         {arm for arm in alone if arm.startswith(("restate-", "inngest-", "bifrost-rabbitmq-"))})

    def test_a_probe_needs_the_profile_the_effective_values_and_each_arm(self):
        standard, digest = profile()
        good = dict(profile_sha256=digest, effective={k: standard["contract"][k] for k in schema.EFFECTIVE},
                    arms={"a": dict(step_barrier_verified=True, evidence="commit 1 before start 2")})
        self.assertEqual(schema.check_verdicts(good, ["a"], standard, digest, True), [])
        short = {**good["effective"], "retry": {k: v for k, v in good["effective"]["retry"].items() if k != "fault_every"}}
        self.assertEqual(schema.check_verdicts({**good, "effective": short}, ["a"], standard, digest, True), [])
        self.assertEqual([d for d in MATRIX["drivers"]["defaults"].values() if not schema.has_retry_delay(MATRIX, d)], ["inngest"], "it has no saga-retry arm")
        for retry, errors in ((dict(max_attempts=3, delay_ms="server default"), 0), (dict(max_attempts=4, delay_ms="server default"), 1)):
            self.assertEqual(len(schema.check_verdicts({**good, "effective": {**good["effective"], "retry": retry}}, ["a"], standard, digest, False)), errors)
        for change, message in (
            (dict(profile_sha256="0"), "another profile"),
            (dict(effective={k: v for k, v in good["effective"].items() if k != "client_poll_ms"}), "does not report the effective client_poll_ms"),
            (dict(effective={**good["effective"], "producers": 16}), "effective producers is 16"),
            (dict(effective={**good["effective"], "retry": {"max_attempts": 3}}), "effective retry"),
            (dict(effective={**good["effective"], "retry": dict(max_attempts=3, delay_ms="server default")}), "effective retry"),
            (dict(effective={**good["effective"], "http2_max_streams": 100}), "effective http2_max_streams"),
            (dict(arms={}), "other arms"),
            (dict(arms={"a": dict(step_barrier_verified="true", evidence="x")}), "not proven"),
            (dict(arms={"a": dict(step_barrier_verified=True, evidence="")}), "not proven"),
        ):
            with self.subTest(message):
                self.assertRegex("; ".join(schema.check_verdicts({**good, **change}, ["a"], standard, digest, True)), message)

    def test_paired_verdicts(self):
        def verdict(ratios, better="higher"):
            return schema.paired(dict(enumerate(ratios)), dict.fromkeys(range(len(ratios)), 1.0), better, 0.05)
        self.assertEqual(verdict([2, 2, 2]), dict(rounds=3, verdict="not enough rounds"))
        five = verdict([1.2, 1.1, 1.3, 1.4, 1.5])
        self.assertEqual((five["verdict"], five["low"], five["ratio"], five["high"], five["coverage"]), ("better", 1.1, 1.3, 1.5, 0.9375))
        self.assertEqual(verdict([1.2, 1.1, 0.99, 1.4, 1.5])["verdict"], "no difference shown", "five rounds must all agree")
        seven = verdict([1.2, 1.1, 0.99, 1.4, 1.5, 1.5, 1.5])
        self.assertEqual((seven["low"], seven["verdict"]), (0.99, "no difference shown"), "seven rounds must all agree")
        nine = verdict([0.5, 1.1, 1.2, 1.3, 1.4, 1.5, 1.6, 1.7, 9])
        self.assertEqual((nine["low"], nine["high"], nine["verdict"]), (1.1, 1.7, "better"), "nine rounds drop one at each end")
        self.assertAlmostEqual(nine["coverage"], 0.9609375)
        self.assertEqual(verdict([1.01, 1.02, 1.03, 1.04, 1.04])["verdict"], "no difference shown", "the effect is below 5%")
        self.assertEqual(verdict([0.99, 0.98, 0.97, 0.96, 0.96])["verdict"], "no difference shown", "the loss is below 5%")
        self.assertEqual(verdict([2, 2, 2, 2, 2], "lower")["verdict"], "worse")
        with self.assertRaisesRegex(ValueError, "different rounds"):
            schema.paired({1: 1.0}, {2: 1.0}, "higher", 0.05)

    def test_a_saturated_pair_has_no_ratio_and_each_verdict_counts(self):
        standard, digest = profile()
        cells = [c for c in cells_of("suite-a", workloads=["fork4-paced"]) if c["role"] == "ranked"]
        rows = [dict({k: str(v) for k, v in stub.row(c, standard, digest).items()}, run=run) for c in cells for run in range(1, 6)]
        ours, theirs = "bifrost-wf-fork4-paced", "dbos-wf-fork4-paced"

        def verdict(*late):
            changed = [dict(r, saturated="true") if (r["arm"], r["run"]) in late else r for r in rows]
            compared = schema.comparisons(changed, cells, standard)
            return next(r for r in compared if r["arm"] == ours), schema.count_verdicts(compared)
        good, count = verdict()
        self.assertIn(good["verdict"], ("better", "worse", "no difference shown"))
        self.assertEqual(count, dict(verdicts=2, coverage=0.9375, wrong_by_chance="0.125"), "Inngest is alone in its bucket")
        for late, text in (([(theirs, 3)], f"no ratio: {theirs} did not sustain the load"), ([(ours, 1), (theirs, 5)], f"no ratio: {ours} and {theirs} did not sustain the load")):
            row, count = verdict(*late)
            self.assertEqual((row["verdict"], "ratio" in row, row["rounds"], count["verdicts"]), (text, False, 5, 1))
        for late, text in (((), "no comparison in this bucket"), ([("inngest-wf-fork4-paced", 2)], "no ratio: inngest-wf-fork4-paced did not sustain the load")):
            changed = [dict(r, saturated="true") if (r["arm"], r["run"]) in late else r for r in rows]
            alone = next(r for r in schema.comparisons(changed, cells, standard) if r["arm"].startswith("inngest"))
            self.assertEqual((alone["against"], alone["verdict"], "ratio" in alone), ("", text, False), "a ranked arm never disappears")

    def test_a_verdict_that_depends_on_the_store_size_is_withheld(self):
        standard, digest = profile()
        cells = [c for c in cells_of("suite-a", workloads=["fork4"]) if c["arm"] in ("bifrost-server-wf-fork4", "restate-go-wf-fork4", "restate-go-wf-fork4-partitions4")]
        self.assertEqual(len({c["arm"] for c in cells}), 3)

        def verdict(ours, default, tuned):
            rate = {"bifrost-server-wf-fork4": ours, "restate-go-wf-fork4": default, "restate-go-wf-fork4-partitions4": tuned}
            rows = [dict({k: str(v) for k, v in stub.row(c, standard, digest).items()}, run=run, runs_per_s=str(rate[c["arm"]])) for c in cells for run in range(1, 6)]
            compared = schema.comparisons(rows, cells, standard)
            self.assertEqual({(r["arm"], r["against"]) for r in compared}, {("bifrost-server-wf-fork4", "restate-go-wf-fork4")})
            return {(r["verdict"], float(r["ratio"])) for r in compared}, schema.count_verdicts(compared)["verdicts"] // len(compared)
        self.assertEqual(verdict(200, 100, 120), ({("better", 2.0)}, 1), "both arms agree")
        self.assertEqual(verdict(200, 100, 300), ({("no verdict: restate-go-wf-fork4-partitions4 gives a different one", 2.0)}, 0))

    def test_an_arm_that_does_not_sustain_the_load_does_not_fail_its_block(self):
        standard, digest = profile()
        for cell in cells_of("suite-c", workloads=["noisy-neighbor"], engines=["bifrost"]):
            row = {k: str(v) for k, v in stub.row(cell, standard, digest).items()}
            self.assertEqual(schema.check_row(dict(row, saturated="true"), cell, standard, digest), [], cell["arm"])
            self.assertTrue(schema.check_row(dict(row, work_verified="false"), cell, standard, digest), "a backlog that is too small still fails")

    @unittest.skipUnless(shutil.which("node"), "needs Node.js")
    def test_inngest_has_the_rule_of_the_other_drivers_for_a_load_that_is_not_sustained(self):
        for on_time, still_open, want in ((99, 5, "false"), (98, 0, "true"), (100, 6, "true")):
            script = f"import {{ isSaturated }} from '{(HERE / 'InngestBench/contract.mjs').as_uri()}'; console.log(isSaturated({{ onTime: {on_time}, calls: 100, open: {still_open}, due: 100 }}))"
            result = subprocess.run(["node", "--input-type=module", "-e", script], capture_output=True, text=True, check=True)
            self.assertEqual(result.stdout.strip(), want)

    def test_each_driver_with_postgresql_refreshes_the_statistics_after_the_warm_up(self):
        for name, warm_up, first_read in (
            ("Shared/SuiteCounters.cs", 'profile.Int("contract.settle_ms")', "SELECT pg_stat_statements_reset()"),
            ("DbosBench/suite_run.go", "func (c *cell) settle(", None),
            ("InngestBench/suite.mjs", "sleep(contract.settle_ms)", "SELECT pg_stat_statements_reset()"),
        ):
            source = (HERE / name).read_text()
            self.assertEqual(source.count('"ANALYZE"'), 1, name)
            self.assertLess(source.index(warm_up), source.index('"ANALYZE"'), name)
            if first_read:
                self.assertLess(source.index('"ANALYZE"'), source.index(first_read), name)

    def test_the_warm_up_is_the_same_for_all_engines_and_short_in_the_smoke_profile(self):
        smaller = {**dict.fromkeys(("sleep-timers", "signal-late", "approval", "payload-io-matrix", "noisy-neighbor"), 256),
                   **dict.fromkeys(("crash-takeover", "memo-replay", "cell-crash"), 64)}
        for name in ("standard", "smoke"):
            for cell in schema.expected(profile(name)[0], MATRIX, schema.SUITES)[0]:
                self.assertEqual(cell["params"]["warmup_runs"], 4 if name == "smoke" else smaller.get(cell["entry"], 1024), schema.key_of(cell))


class Process(unittest.TestCase):
    """The driver process, the image digests and the resume lock."""

    def test_no_grandchild_survives_a_time_limit_or_a_normal_exit(self):
        with tempfile.TemporaryDirectory() as tmp:
            pid = Path(tmp) / "pid"
            for tail, limit, expected in (("wait", 0.5, subprocess.TimeoutExpired), ("exit 3", None, subprocess.CalledProcessError), ("exit 0", None, None)):
                with self.subTest(tail), self.assertRaises(expected) if expected else contextlib.nullcontext():
                    compare.run_driver(["sh", "-c", f"sleep 300 & echo $! > {pid}; {tail}"], env=dict(os.environ), timeout=limit)
                self.assertTrue(gone(pid.read_text().strip()))

    def test_a_server_of_a_driver_leaves_with_it_and_can_use_the_store_cpus(self):
        with tempfile.TemporaryDirectory() as tmp:
            pid, seen = Path(tmp) / "pid", Path(tmp) / "affinity"
            server = f"echo $$ > {pid}; taskset -pc $$ > {seen}; exec sleep 300"
            driver = f"setsid taskset -c {OTHER_CPU} sh -c '{server}' & while ! grep -q list {seen} 2>/dev/null; do sleep 0.02; done; "
            for tail, expected in (("exit 0", None), ("kill -9 $$", subprocess.CalledProcessError), ("wait", subprocess.TimeoutExpired)):
                seen.unlink(missing_ok=True)
                with self.subTest(tail), self.assertRaises(expected) if expected else contextlib.nullcontext():
                    compare.run_driver(["taskset", "-c", CPU, "sh", "-c", driver + tail], env=dict(os.environ), timeout=2)
                self.assertTrue(gone(pid.read_text().strip()))
                self.assertEqual(seen.read_text().split()[-1], OTHER_CPU)

    def test_a_time_limit_reports_the_given_limit(self):
        with self.assertRaises(subprocess.TimeoutExpired) as raised:
            compare.run_driver(["sleep", "300"], env=dict(os.environ), timeout=0.25)
        self.assertEqual(raised.exception.timeout, 0.25)

    def test_a_signal_ends_with_a_whole_clean_up_and_nohup_keeps_the_session(self):
        program = ("import sys, time; sys.path.insert(0, sys.argv[1]); import compare; compare.unwind_on_signals()\n"
                   "try: print('ready', flush=True); time.sleep(60)\n"
                   "finally: print('cleaning', flush=True); time.sleep(0.5); print('clean', flush=True)")
        # The program that runs the tests can ignore SIGHUP itself.
        normal = ("env", "--default-signal=HUP")
        for prefix, signals, code in ((normal, (signal.SIGHUP, signal.SIGHUP, signal.SIGTERM), 129), (normal, (signal.SIGTERM, signal.SIGTERM), 143),
                                      (("nohup",), (signal.SIGHUP, signal.SIGTERM), 143)):
            with self.subTest(prefix=prefix, signals=signals), \
                    subprocess.Popen([*prefix, sys.executable, "-c", program, str(HERE)], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True) as process:
                self.assertEqual(process.stdout.readline(), "ready\n")
                process.send_signal(signals[0])
                if prefix == ("nohup",):
                    time.sleep(0.2)
                    self.assertIsNone(process.poll())
                    process.send_signal(signals[1])
                self.assertEqual(process.stdout.readline(), "cleaning\n")
                for number in signals[1:]:
                    process.send_signal(number)
                self.assertEqual((process.stdout.read(), process.wait()), ("clean\n", code))

    def test_a_resume_finds_the_directories_of_its_own_session_only(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(compare, "STORE_DATA_DIR", Path(tmp)):
            for session in ("a1", "b2"):
                with patch.object(compare, "SESSION", session):
                    left = [compare.session_directory(kind) for kind in ("store", "driver")]
            with patch.object(compare, "SESSION", "a1"):
                compare.remove_session_directories("docker")
            self.assertEqual(sorted(Path(tmp).iterdir()), sorted(left))
        with patch.object(compare, "STORE_DATA_DIR", None):
            compare.remove_session_directories("docker")

    def test_the_pause_before_a_block_waits_for_a_quiet_host(self):
        def pause(cooldown, patience, *loads):
            clock, slept, left = [0.0], [], list(loads)

            def sample():
                clock[0] += compare.BUSY_SAMPLE_S
                return left.pop(0)
            with patch.object(compare, "busy_cpus", sample), patch.object(compare.time, "sleep", slept.append), patch.object(compare.time, "monotonic", lambda: clock[0]):
                return compare.settle(cooldown, patience), slept, len(left)
        self.assertEqual(pause(10, 60, 0.1, 9), (0.1, [8], 1), "the sample is a part of the pause")
        self.assertEqual(pause(0, 60, 0.1, 9), (0.1, [0], 1))
        self.assertEqual(pause(10, 60, 3, 2, 0.5, 9), (0.5, [8], 1))
        self.assertEqual(pause(10, 4, 3, 2, 1, 0.1), (1, [8], 1), "a busy host cannot hold the session for ever")
        self.assertEqual(pause(10, 0, 3, 0.1), (3, [8], 1), "a session that cannot qualify does not wait")

    def test_the_machine_has_each_value_that_the_gate_needs(self):
        found = compare.machine("docker", shutil.which("true"))
        self.assertEqual(tuple(found), compare.MACHINE)
        self.assertEqual((found["kernel"], found["nproc"]), (os.uname().release, os.cpu_count()))
        self.assertGreater(found["memory_gib"], 0)

    def test_the_fit_of_a_host(self):
        def errors(cpus, store="0,1", worker="2,3", busy=0.1):
            return "; ".join(compare.host_fit_errors(dict(cpus=cpus, busy_cpus=busy), store, worker))
        four = [[n, n, 0] for n in range(4)]
        self.assertEqual(errors(four), "")
        self.assertEqual(errors([[n, n // 2, 0] for n in range(8)], "0-3", "4-7"), "")
        self.assertEqual(errors([[n, n % 2, n // 2] for n in range(4)]), "", "the core numbers can repeat in the next socket")
        for arguments, message in (
            ((four, "0"), "--store-cpus has 1 physical core"), ((four, "0,1", "2,7"), r"--worker-cpus names CPUs that the host does not have: \[7\]"),
            (([[n, n // 2, 0] for n in range(4)],), "--store-cpus has 1 physical core.*--worker-cpus has 1"),
            (([[n, n % 4, 0] for n in range(8)], "0,1", "4-7"), r"share the physical cores \[0, 1\]"), ((four, "0,1", "1-3"), r"share the physical cores \[1\]"),
            ((four, "0,1", "2,3", 0.6), "other programs used 0.6 CPUs"), ((four, "0,1", "2,3", None), "used None CPUs"), (([], "", ""), "0 physical core"),
        ):
            with self.subTest(message):
                self.assertRegex(errors(*arguments), message)
        with tempfile.TemporaryDirectory() as tmp, patch.object(compare, "STORE_DATA_DIR", Path(tmp)):
            fit = compare.host_fit(0, 0, [])
            self.assertEqual({cpu for cpu, _, _ in fit["cpus"]} >= os.sched_getaffinity(0), True)
            self.assertGreater(fit["fsync_usecs"], 0)
            self.assertEqual((len(fit["loadavg"]), fit["busy_cpus"] >= 0, list(Path(tmp).iterdir())), (3, True, []))

    def test_a_round_starts_after_the_pause_and_probes_a_slow_disk_twice(self):
        def fit(patience, *times):
            left = list(times)
            with patch.object(compare, "settle", lambda *pause: pause), patch.object(compare, "fsync_usecs", lambda _: left.pop(0)), patch.object(compare, "STORE_DATA_DIR", Path("/")):
                found = compare.host_fit(10, patience, self.rounds(100, 110))
            return found["busy_cpus"], found["fsync_usecs"], found.get("first_fsync_usecs"), left
        self.assertEqual(fit(60, 120, 9), ((10, 60), 120, None, [9]))
        self.assertEqual(fit(60, 155, 105, 9), ((10, 60), 105, 155, [9]))
        self.assertEqual(fit(60, 155, 170, 9), ((10, 60), 170, 155, [9]), "the second result counts, also if it is worse")
        self.assertEqual(fit(0, 155, 9), ((10, 0), 155, None, [9]), "a session that cannot qualify does not repeat it")

    @staticmethod
    def rounds(*times):
        return [dict(round=n, host_fit=dict(fsync_usecs=usecs)) for n, usecs in enumerate(times, 1)]

    def test_the_rounds_that_differ_from_the_others(self):
        for times, drifted in (((100, 150, 120), []), ((100, 100, 155), [3]), ((100, 155), [2]), ((155, 100, 100), [1]), ((100, 155, 155), [1]),
                               ((100, 155, 100, 240, 60), [2, 4, 5]), ((100, None, 100), [2]), ((), [])):
            with self.subTest(times):
                self.assertEqual(compare.drifted_rounds(self.rounds(*times)), drifted)

    def test_the_memory_of_the_host_holds_two_stores_and_a_reserve(self):
        disk = dict(device=5, filesystem="ext4")
        self.assertEqual(compare.fixed_host_errors(dict(store_disk=disk, memory_gib=24), 8), [])
        self.assertEqual(compare.fixed_host_errors(dict(store_disk=disk, memory_gib=23), 8),
                         ["the host has 23 GiB of memory, and two stores of 8 GB with a reserve of 8 GB need 24"])
        self.assertRegex("".join(compare.fixed_host_errors(dict(store_disk=disk), 8)), "the host has 0 GiB")

    def test_the_lock_names_the_store_disk_and_not_its_device(self):
        def locked(source, tree, filesystem="ext4"):
            answers = {"findmnt": f"{source} {filesystem}", "lsblk": json.dumps(dict(blockdevices=tree)) if tree else ""}
            arguments = compare.argparse.Namespace(suites="suite-a")
            with patch.object(compare, "capture", lambda command: answers.get(command[0], "")), patch.object(compare, "STORE_DATA_DIR", Path("/")):
                return compare.session_lock(arguments, "a", False, {}, {}, {})["store_disk"]
        def partition(model="Fast SSD ", size=1000):
            return [dict(type="part", model=None, size=10, children=[dict(type="disk", model=model, size=size)])]
        first = locked("/dev/sdb1", partition())
        self.assertEqual(first, [["Fast SSD, 1000 bytes"], "ext4"])
        self.assertEqual(locked("/dev/sdc1", partition()), first)
        for other in (locked("/dev/sdb1", partition(model="Slow SSD")), locked("/dev/sdb1", partition(size=2000)), locked("/dev/sdb1", partition(), "xfs")):
            self.assertNotEqual(other, first)
        mirror = [dict(type="raid1", model=None, size=9, children=[*partition("B"), *partition("A")])]
        self.assertEqual(locked("/dev/md0", mirror), [["A, 1000 bytes", "B, 1000 bytes"], "ext4"])
        self.assertEqual(locked("/dev/vda", [dict(type="disk", model=None, size=7)]), [["no model, 7 bytes"], "ext4"])
        self.assertEqual(locked("tank/bench", None, "zfs"), ["tank/bench", "zfs"], "a source without a disk stays in the lock")

    def test_a_failure_text_never_holds_the_command_line(self):
        for error in (subprocess.CalledProcessError(7, ["x", "Password=secret"]), subprocess.TimeoutExpired(["x", "Password=secret"], 5)):
            self.assertNotIn("secret", compare.failure_text(error))

    def test_an_image_resolves_to_its_registry_digest(self):
        def inspect(digests):
            return patch.object(compare.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, f"sha256:id {json.dumps(digests)}\n"))
        with inspect(["mirror/postgres@sha256:bad", "postgres@sha256:good"]):
            image = compare.resolve_image("docker", "docker.io/library/postgres:16")
            self.assertEqual((image["pinned"], image["digest"], image["id"]), ("docker.io/library/postgres@sha256:good", "sha256:good", "sha256:id"))
            self.assertEqual(compare.resolve_image("docker", compare.REDIS_IMAGE)["pinned"], compare.REDIS_IMAGE)
        with inspect([]), self.assertRaisesRegex(RuntimeError, "no registry digest"):
            compare.resolve_image("docker", "local:1")

    def test_a_resume_is_refused_for_each_changed_lock_value(self):
        rounds = [dict(round=1, finished_utc="x", failed_blocks=["fork4.dbos.dbos"]), dict(round=2), dict(round=3, finished_utc="x", failed_blocks=[])]
        lock = {"--repeats": "5", "--suites": "suite-a", "--worker-cpus": "2,3", "commit": "a", "dirty": False, "cpu_model": "Xeon", "images": {"postgres": "p@1"},
                "postgres_settings": {"fsync": "on"}, "store_disk": ["/dev/a", "ext4"], "environment": {}, "profile_sha256": "p", "matrix_sha256": "m"}
        compare.check_resume(dict(locked=lock, rounds=rounds), lock, 2)
        for key in lock:
            with self.subTest(key), self.assertRaisesRegex(ValueError, f"original {key} setting"):
                compare.check_resume(dict(locked=lock, rounds=rounds), {**lock, key: "other"}, 2)
        with self.assertRaisesRegex(ValueError, "original new setting"):
            compare.check_resume(dict(locked=lock, rounds=rounds), {**lock, "new": 1}, 2)
        with self.assertRaisesRegex(ValueError, "must be finished"):
            compare.check_resume(dict(locked=lock, rounds=rounds), lock, 3)
        with self.assertRaisesRegex(ValueError, "Round 2 finished with no failed block and no broken limit of the host"):
            compare.check_resume(dict(locked=lock, rounds=[rounds[0], dict(rounds[2], round=2)]), lock, 2)
        with self.assertRaisesRegex(ValueError, "clean checkout"):
            compare.check_resume(dict(locked={**lock, "dirty": True}, rounds=rounds), {**lock, "dirty": True}, 2)
        with self.assertRaisesRegex(ValueError, "no lock record"):
            compare.check_resume(dict(rounds=rounds), lock, 2)

    def test_the_clean_up_waits_for_a_container_that_is_already_going(self):
        listed, removed = iter(["a b\n", "b\n"]), []
        def run(command, **_):
            removed.append(command[4:])
            return subprocess.CompletedProcess(command, len(removed) == 1)
        with patch.object(compare.subprocess, "check_output", lambda *_, **__: next(listed)), patch.object(compare.subprocess, "run", run), patch.object(compare.time, "sleep"):
            compare.remove_session_containers("docker", ("a",))
        self.assertEqual(removed, [["b"], ["b"]])
        with patch.object(compare.subprocess, "check_output", return_value="b\n"), patch.object(compare.subprocess, "run", return_value=subprocess.CompletedProcess([], 1)), \
                patch.object(compare.time, "sleep"), self.assertRaisesRegex(RuntimeError, "stay after rm: b"):
            compare.remove_session_containers("docker")

    def test_root_owned_files_of_a_driver_container_are_removed(self):
        with patch.object(compare.shutil, "rmtree", side_effect=PermissionError), patch.object(compare.subprocess, "run") as run:
            compare.remove_store_mount("docker", Path("/mnt/stores/driver-1"))
        self.assertEqual((run.call_args.args[0][-3:], "/mnt/stores:/stores" in run.call_args.args[0]), (["-rf", "--", "/stores/driver-1"], True))


class FakePostgres:
    """The container of compare.Postgres without a server in it."""
    major = "16"
    conn, url = "Host=127.0.0.1;Port=1;Password=secret", "postgres://postgres:secret@127.0.0.1:1"

    killed_backends = compare.Postgres.killed_backends

    def __init__(self, engine, store_cpus, out, *_, image=None, memory_gb):
        self.engine = engine
        if "pgvector" in (image or "") and os.environ.get("STUB_VECTOR_MAJOR"):
            self.major = os.environ["STUB_VECTOR_MAJOR"]
        self.cid, _, self.directory = compare.start_store(engine, store_cpus, [image or compare.POSTGRES_IMAGE], memory_gb=memory_gb)
        (out / "postgres.txt").write_text("PostgreSQL stub\ninitial_wal_segments=1\n")

    def psql(self, _):
        return ""

    def close(self):
        compare.stop_store(self.engine, self.cid, self.directory)


@contextlib.contextmanager
def fake_inngest(engine, store_cpus, database, images=(), server_flags=(), redis_flags=(), memory_gb=None):
    cid, _, directory = compare.start_store(engine, store_cpus, ["redis"], "/data", memory_gb)
    try:
        yield dict(base_url="http://127.0.0.1:1", postgres_url=database, containers=dict(server="server", redis=cid), flags=(server_flags, redis_flags))
    finally:
        compare.stop_store(engine, cid, directory)


def fake_build(dotnet, project, cwd, target, *_):
    target.mkdir(parents=True)
    (target / f"{project.stem}.dll").write_text("stub")


def call_in_process(command, *, env, **_):
    """The stub driver without a new Python process for each call. The sessions with a fault use real processes."""
    with patch.dict(os.environ, env, clear=True):
        stub.call(command)


class Harness:
    """compare.py and ab.py with stub tools in PATH and a container engine that keeps files."""
    # Two physical cores for each side. Only the first worker CPU has to exist.
    CPUS = ("--store-cpus", "998,999", "--worker-cpus", f"{CPU},997")
    TOPOLOGY = [[int(CPU), 0, 0], [997, 1, 0], [998, 2, 0], [999, 3, 0]]

    def __init__(self, root):
        # The samples of the host. A test can change them.
        self.busy, self.fsync, self.memory = lambda: 0.1, lambda: 100.0, 32
        self.root, self.state, self.disk, self.bin = root, root / "state", root / "disk", root / "bin"
        for directory in (self.state / "containers", self.disk, self.bin):
            directory.mkdir(parents=True)
        for tool in ("dotnet", "go", "node", "npm"):
            (self.bin / tool).symlink_to(HERE / "test_stub_driver.py")
        (self.bin / "docker").write_text(DOCKER)
        (self.bin / "docker").chmod(0o755)

    def patched(self, faults=None, **env):
        stack = contextlib.ExitStack()
        clean = {k: v for k, v in os.environ.items() if not k.startswith(compare.RECORDED_VARIABLES)}
        clean.update(PATH=f"{self.bin}:{os.environ['PATH']}", STUB_STATE=str(self.state), STUB_HARNESS=str(HERE), STUB_FAULTS=json.dumps(faults or {}), STUB_SERVER_CPU=OTHER_CPU, **env)
        stack.enter_context(patch.dict(os.environ, clean, clear=True))
        for name, value in dict(Postgres=FakePostgres, inngest_services=fake_inngest, run_build=fake_build, PIN_MODES=set(), cpu_topology=lambda: copy.deepcopy(self.TOPOLOGY),
                                busy_cpus=lambda *_: self.busy(), fsync_usecs=lambda *_: self.fsync(), memory_gib=lambda: self.memory, MAX_SETTLE_S=0.01,
                                PASSED_PREFIXES=(*compare.PASSED_PREFIXES, "STUB_"),
                                calibrate_fsync=lambda *_: dict(single_8kb_write=dict(fdatasync=dict(usecs_per_op=100.0))), source_is_dirty=lambda *_: False,
                                STORE_DATA_DIR=None, SESSION="0123456789ab", POSTGRES_IMAGE=compare.POSTGRES_IMAGE, RESTATE_IMAGE=compare.RESTATE_IMAGE,
                                store_disk=lambda: dict(directory="/mnt", device=5, source="/dev/nvme0n1", filesystem="ext4", disks=["Stub, 1000 bytes"])).items():
            stack.enter_context(patch.object(compare, name, value))
        stack.enter_context(patch.dict(compare.POSTGRES_SETTINGS))
        self.printed = stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
        self.errors = stack.enter_context(contextlib.redirect_stderr(io.StringIO()))
        return stack

    def compare(self, out, *arguments, faults=None, **env):
        with self.patched(faults, **env), patch("sys.argv", ["compare.py", str(out), "--engine", "docker", *self.CPUS, "--store-data-dir", str(self.disk), *arguments]):
            return compare.main()

    def session(self, out, *arguments):
        """A quick session without a fault."""
        with patch.object(compare, "run_driver", call_in_process):
            assert self.compare(out, *arguments) == 0

    def leftovers(self):
        return [p.name for p in [*(self.state / "containers").iterdir(), *self.disk.iterdir()]]


class Sessions(unittest.TestCase):
    """Whole sessions of compare.py and ab.py."""
    SMOKE = ("--profile", "smoke", "--suites", "suite-a", "--workloads", "fork4", "--seed", "1")

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.harness = Harness(Path(directory.name))
        self.out = Path(directory.name) / "out"

    def host(self):
        return json.loads((self.out / "host.json").read_text())

    def rows(self, name):
        with (self.out / name).open() as stream:
            return list(csv.DictReader(stream))

    def test_a_failed_block_costs_its_own_cells_and_the_exit_code(self):
        faults = {"bifrost-wf-fork4": "crash@2", "bifrost-server-wf-fork4": "extra@1", "dbos-wf-fork4": "hash@1",
                  "restate-go-wf-fork4": "census@1", "inngest-wf-fork4": "missing@2"}
        self.assertEqual(self.harness.compare(self.out, *self.SMOKE, "--repeats", "3", faults=faults), 3)
        rounds = self.host()["rounds"]
        self.assertEqual([sorted(r["failed_blocks"]) for r in rounds], [
            ["fork4.bifrost-server.server", "fork4.dbos.dbos", "fork4.restate.external"], ["fork4.bifrost.workflow", "fork4.inngest.inngest"], []])
        reasons = {k: v for r in rounds for k, v in r["failures"].items()}
        self.assertEqual(reasons["fork4.bifrost.workflow"], "exit code 7")
        self.assertRegex(reasons["fork4.bifrost-server.server"], "expected the rows .*depth=999")
        self.assertRegex(reasons["fork4.dbos.dbos"], "another profile")
        self.assertRegex(reasons["fork4.restate.external"], "census_verified=''")
        self.assertRegex(reasons["fork4.inngest.inngest"], r"got \[\]")
        self.assertEqual(len(list((self.out / "failed").glob("*/suites/*/*.log"))), 9, "the evidence of a failed block is kept: the server and Restate have two arms and DBOS three")
        runs = {}
        for row in self.rows("suite-cells.csv"):
            runs.setdefault(row["arm"], []).append(row["run"])
        self.assertEqual(runs["bifrost-wf-fork4"], ["1", "3"])
        self.assertEqual(runs["dbos-wf-fork4"], ["2", "3"])
        self.assertEqual(self.harness.leftovers(), [])

    def test_each_store_has_the_memory_limit_of_the_profile(self):
        self.harness.session(self.out, *self.SMOKE, "--repeats", "1")
        runs = (self.harness.state / "runs").read_text().splitlines()
        limits = {limit for run in runs for limit in re.findall(r"--memory=\S+", run)}
        self.assertEqual(limits, {f"--memory={profile()[0]['contract']['store_memory_gb']}g"})
        self.assertEqual([run for run in runs if "--memory-swap=8g" not in run], [], "a container with a larger value can swap")
        self.assertEqual([run for run in runs if "--shm-size=1g" not in run], [], "a parallel worker of PostgreSQL needs more than the 64 MB of Docker")

    def test_a_failure_names_a_store_that_lost_a_process(self):
        (self.harness.state / "log").write_text("LOG:  client backend (PID 71) was terminated by signal 9: Killed\n")
        self.assertEqual(self.harness.compare(self.out, *self.SMOKE, "--repeats", "1", faults={"bifrost-wf-fork4": "crash"}), 3)
        [record] = self.host()["rounds"]
        self.assertEqual(list(record["failures"]), ["fork4.bifrost.workflow"], "a cell that passes has no such check")
        self.assertRegex(record["failures"]["fork4.bifrost.workflow"], "^RuntimeError: exit code 7. SIGKILL ended 1 PostgreSQL .* memory limit of 8 GB$")

    def test_the_drivers_run_from_a_copy_that_must_not_change(self):
        commands, real = [], compare.run_driver

        def record(command, **options):
            commands.append(command)
            if touch and "suite-run" in command:
                (self.out / touch).write_text("another build")
            return real(command, **options)
        for touch in (None, "drivers/BifrostWorkflowBench/BifrostWorkflowBench.dll", "drivers/InngestBench/new.mjs"):
            shutil.rmtree(self.out, ignore_errors=True)
            with self.subTest(touch), patch.object(compare, "run_driver", record), \
                    self.assertRaisesRegex(RuntimeError, touch.split("/")[1]) if touch else contextlib.nullcontext():
                self.assertEqual(self.harness.compare(self.out, *self.SMOKE, "--repeats", "2"), 0)
            host = self.host()
            self.assertEqual(set(host["drivers"]), {"BifrostWorkflowBench", "BifrostServerBench", "ExternalSchedulersBench", "DbosBench", "RestateGoBench", "InngestBench", "testdata"})
            self.assertEqual([bool(r.get("finished_utc")) for r in host["rounds"]], [False] if touch else [True, True])
        programs = {next(part for part in command[3:] if "/" in part and part != shutil.which("dotnet")) for command in commands}
        self.assertTrue(all(program.startswith((str(self.out / "drivers"), str(self.harness.bin))) for program in programs), programs)
        self.assertFalse((compare.INNGEST_DIR / "drivers").exists())
        with self.assertRaisesRegex(RuntimeError, "InngestBench"):
            self.harness.compare(self.out, *self.SMOKE, "--repeats", "2", "--resume-from-round", "1")

    def test_a_hang_and_a_leak_leave_nothing_behind(self):
        for fault, code in (("leak", 0), ("hang", 3)):
            out = self.out / fault
            real = compare.run_driver
            with patch.object(compare, "run_driver", lambda *a, **k: real(*a, **{**k, "timeout": k.get("timeout") and 1.5})):
                self.assertEqual(self.harness.compare(out, *self.SMOKE, "--suite-engines", "restate", "--repeats", "1",
                                                      faults={"restate-go-wf-fork4": f"{fault}@1"}), code)
            self.assertTrue(gone((self.harness.state / "grandchild").read_text()))
            self.assertEqual(self.harness.leftovers(), [])
        self.assertEqual(json.loads((out / "host.json").read_text())["rounds"][0]["failures"], {"fork4.restate.external": "no result after 1.5 s"})

    def test_a_memo_arm_is_probed_with_the_most_turns(self):
        probed = []
        real = compare.call_suite_driver
        with patch.object(compare, "call_suite_driver", lambda action, command, cells, *rest: probed.extend(cells if action == "suite-probe" else ()) or real(action, command, cells, *rest)):
            self.assertEqual(self.harness.compare(self.out, "--profile", "smoke", "--suites", "suite-d", "--workloads", "memo-replay", "--suite-engines", "dbos", "--repeats", "1"), 0)
        self.assertEqual([c["params"]["turns"] for c in probed], [5], "a cell without turns has no step to prove")

    def test_a_driver_gets_one_store_description_without_a_lasting_password(self):
        seen = []
        real = compare.call_suite_driver
        with patch.object(compare, "call_suite_driver", lambda action, command, cells, store, *rest: seen.append((action, cells, copy.deepcopy(store))) or real(action, command, cells, store, *rest)):
            self.harness.compare(self.out, "--profile", "smoke", "--suites", "suite-b,suite-c", "--workloads", "tx-admit-emit,payload-io-matrix", "--repeats", "1",
                                 **FOREIGN, STUB_FORBIDDEN=",".join(FOREIGN))
        self.assertTrue(self.host()["suite_preflight"]["passed"])
        stores = {cells[0]["driver"]: store for action, cells, store in seen if action == "suite-run"}
        self.assertEqual(set(stores), {"workflow", "wolverine", "server", "dbos", "external", "inngest"})
        self.assertEqual(set(stores["external"]), {"container_engine", "session", "store_cpus", "data_dir", "images"})
        self.assertRegex(stores["external"]["images"]["restate"], "restate@sha256:")
        self.assertRegex(stores["wolverine"]["images"]["rabbitmq"], "rabbitmq@sha256:")
        self.assertEqual(set(stores["dbos"]["postgres"]), {"npgsql", "url", "container"})
        inngest = [(cells, store) for action, cells, store in seen if action == "suite-run" and cells[0]["driver"] == "inngest"]
        self.assertEqual(len({store["inngest"]["postgres_url"] for _, store in inngest}), 2)
        self.assertEqual(set(inngest[0][1]["inngest"]["containers"]), {"server", "postgres", "redis"})
        self.assertEqual(inngest[0][1]["inngest"]["flags"], (INNGEST_FLAGS, ("--auto-aof-rewrite-percentage", "0")))
        self.assertEqual({len(cells) for action, cells, _ in seen if action == "suite-run"}, {1}, "each cell of each engine gets a new driver process")
        for action, fresh in (("suite-run", True), ("suite-probe", False)):
            stores = [store["postgres"]["container"] for a, cells, store in seen if a == action and cells[0]["driver"] == "inngest"]
            self.assertEqual((len(stores), len(set(stores))), (len(stores), len(stores) if fresh else 1), "each measured cell gets a new PostgreSQL store")
        self.assertEqual(len(list(self.out.glob("suites/*.r1/*.postgres.txt"))), sum(a == "suite-run" and "postgres" in s for a, _, s in seen))
        self.assertGreater(max(len(cells) for action, cells, _ in seen if action == "suite-probe"), 1)
        self.assertFalse(list(self.out.rglob("*store.json")))
        self.assertNotIn("secret", "".join(p.read_text(errors="replace") for p in self.out.rglob("*") if p.is_file()))
        self.assertEqual([r["arm"] for r in self.rows("suite-comparisons.csv") if r["against"] == ""],
                         ["bifrost-server-wf-tx-admit-emit", *["inngest-wf-payload-io-matrix"] * 2], "an arm alone in its bucket has no rival")

    def test_each_inngest_cell_gets_the_server_options_of_its_arm(self):
        flags = {}
        real = compare.call_suite_driver

        def record(action, command, cells, store, *rest):
            flags[action, cells[0]["arm"]] = store["inngest"]["flags"][0]
            return real(action, command, cells, store, *rest)
        with patch.object(compare, "call_suite_driver", record):
            self.assertEqual(self.harness.compare(self.out, "--profile", "smoke", "--suites", "suite-a,suite-d", "--workloads", "saga-0,memo-write,memo-replay", "--suite-engines", "inngest", "--repeats", "1"), 0)
        tuned = {"inngest-wf-saga-0", "inngest-wf-memo-write", "inngest-wf-memo-replay"}
        self.assertEqual(flags, {
            **{(action, arm): INNGEST_FLAGS for action in ("suite-probe", "suite-run") for arm in tuned},
            **{(action, "inngest-stock-wf-saga-0"): () for action in ("suite-probe", "suite-run")},
            ("suite-run", "inngest-wf-memo-replay"): (*INNGEST_FLAGS, "--retry-interval", "1")})

    def test_the_preflight_fails_closed_and_keeps_every_verdict(self):
        for fault, message in (("probe-crash", "exit code 5"), ("probe-barrier", "not proven"), ("probe-missing", "other arms"),
                               ("probe-effective", "effective producers is 16"), ("probe-hash", "another profile")):
            with self.subTest(fault):
                out = self.out / fault
                with self.assertRaisesRegex(RuntimeError, message):
                    self.harness.compare(out, *self.SMOKE, "--repeats", "1", faults={"dbos-wf-fork4": fault})
                recorded = json.loads((out / "host.json").read_text())["suite_preflight"]
                self.assertFalse(recorded["passed"])
                self.assertIn("bifrost-wf-fork4", recorded["arms"], "the other verdicts are recorded")
                self.assertEqual(self.harness.leftovers(), [])
        with self.assertRaisesRegex(RuntimeError, "different PostgreSQL majors"):
            self.harness.compare(self.out / "major", "--profile", "smoke", "--suites", "suite-d", "--workloads", "vector-search,agent-stream",
                                 "--repeats", "1", STUB_VECTOR_MAJOR="17")

    def test_an_unverified_barrier_is_diagnostic(self):
        code = self.harness.compare(self.out, *self.SMOKE, "--repeats", "1", "--allow-unverified-barrier", faults={"dbos-wf-fork4": "probe-barrier"})
        self.assertEqual((code, self.host()["diagnostic"]), (0, True))
        self.assertEqual({r["arm"]: r["barrier_verified"] for r in self.rows("suite-cells.csv")}["dbos-wf-fork4"], "false")

    def test_a_resume_keeps_the_first_rounds_and_repeats_the_order(self):
        arguments = (*self.SMOKE[:-2], "--repeats", "3")
        self.harness.compare(self.out, *arguments, "--seed", "4", faults={"dbos-wf-fork4": "crash@1", "bifrost-wf-fork4": "crash@3"})
        first = self.host()
        others = [self.harness.disk / name for name in ("store-ffffffffffff-1", "driver-ffffffffffff-1", "store-", "data")]
        for directory in (*others, self.harness.disk / "store-0123456789ab-1", self.harness.disk / "driver-0123456789ab-1"):
            (directory / "pg_wal").mkdir(parents=True)
        self.assertEqual(self.harness.compare(self.out, *arguments, "--resume-from-round", "3"), 3, "the failure of round 1 stays")
        self.assertEqual(sorted(self.harness.leftovers()), sorted(d.name for d in others), "a resume removes only what its own session left")
        second = self.host()
        self.assertEqual(second["rounds"][0], first["rounds"][0])
        self.assertEqual(second["rounds"][1], first["rounds"][1], "a later round with no failed block stays")
        self.assertEqual([r["suite_order"] for r in second["rounds"]], [r["suite_order"] for r in first["rounds"]])
        self.assertEqual([r["failed_blocks"] for r in second["rounds"]], [["fork4.dbos.dbos"], [], []])
        self.assertEqual((second["session"], [r["from_round"] for r in second["resumed"]]), (first["session"], [3]))
        [old] = second["superseded"]
        self.assertEqual({k: v for k, v in old.items() if k != "files"}, first["rounds"][2])
        self.assertEqual({p.name.rsplit(".r", 1)[0] for p in (self.out / old["files"] / "suites").glob("*.csv")}, set(first["rounds"][2]["suite_order"]) - {"fork4.bifrost.workflow"})
        self.assertRegex("\n".join(qualify.resumes(second)), "(?s)resumed at .* from round 3.*superseded round 3 .*failed blocks fork4.bifrost.workflow")
        with self.assertRaises(SystemExit):
            self.harness.compare(self.out, *arguments, "--resume-from-round", "2")
        self.assertIn("Round 2 finished with no failed block", self.harness.errors.getvalue())
        for change in (("--repeats", "5"), ("--seed", "5"), ("--worker-cpus", f"{CPU},999"), ("--suites", "suite-a,suite-b"), ("--profile", "standard"),
                       ("--wal-compression", "lz4"), ("--store-data-dir", str(self.harness.root))):
            with self.subTest(change), self.assertRaises(SystemExit):
                self.harness.compare(self.out, *arguments, *change, "--resume-from-round", "2")
            self.assertRegex(self.harness.errors.getvalue(), f"original {change[0]} setting")
        with self.assertRaises(SystemExit):
            self.harness.compare(self.out, *arguments, "--resume-from-round", "1", STUB_RUNTIMES="Microsoft.NETCore.App 10.0.2 [/usr/lib/dotnet]")
        self.assertRegex(self.harness.errors.getvalue(), r"original dotnet_runtimes setting: .*10\.0\.1 .*, not .*10\.0\.2 ")
        real = compare.machine
        for name in compare.MACHINE:
            with self.subTest(name), patch.object(compare, "machine", lambda *a: {**real(*a), name: "another"}), self.assertRaises(SystemExit):
                self.harness.compare(self.out, *arguments, "--resume-from-round", "1")
            self.assertRegex(self.harness.errors.getvalue(), f"original {name} setting: .*, not 'another'")
        self.assertEqual(self.host(), second, "a refused resume changes nothing")

    def standard(self, *arguments, workloads=("--workloads", "memo-write"), faults=None):
        """A session that only its host, or its selection of workloads, keeps from a qualification."""
        with patch.object(compare, "run_driver", call_in_process):
            return self.harness.compare(self.out, "--suites", "suite-d", *workloads, "--repeats", "5", "--seed", "1", *arguments, faults=faults)

    def during(self, rnd, blocks, value, usual):
        """A sample of the host that has VALUE only in round RND, when BLOCKS of its blocks have a sample, or None for the start of the round."""
        def sample():
            rounds = self.host()["rounds"]
            now = (len(rounds) + 1, None) if not rounds or rounds[-1].get("finished_utc") else (rounds[-1]["round"], len(rounds[-1]["busy_cpus"]))
            return value if now == (rnd, blocks) else usual
        return sample

    def test_a_round_on_an_unfit_host_can_run_again(self):
        """The first two sessions of the review: another program at the start of a round or before a block."""
        for blocks, message in ((None, "other programs used 0.7 CPUs"), (0, "other programs used 0.7 CPUs, .* before the block")):
            with self.subTest(blocks):
                shutil.rmtree(self.out, ignore_errors=True)
                self.harness.busy = self.during(3, blocks, 0.7, 0.1)
                self.assertEqual(self.standard(), 4)
                self.assertRegex(self.harness.printed.getvalue(), f"(?s)warning: this round cannot qualify: {message}.*round 3 cannot qualify because of its host, .*--resume-from-round 3: {message}")
                first = self.host()
                self.assertEqual(sorted(compare.unfit_rounds(first)), [3])
                for clean in ("2", "4"):
                    with self.assertRaises(SystemExit):
                        self.standard("--resume-from-round", clean)
                    self.assertIn(f"Round {clean} finished with no failed block and no broken limit", self.harness.errors.getvalue())
                self.harness.busy = lambda: 0.1
                self.assertEqual(self.standard("--resume-from-round", "3"), 0)
                second = self.host()
                self.assertEqual([r for r in second["rounds"] if r["round"] != 3], [r for r in first["rounds"] if r["round"] != 3])
                [old] = second["superseded"]
                self.assertEqual({k: v for k, v in old.items() if k not in ("files", "host_errors")}, first["rounds"][2])
                self.assertRegex("\n".join(qualify.resumes(second)), f"superseded round 3 of .*: {message}")

    def test_a_slow_disk_gives_a_warning_and_a_round_that_can_run_again(self):
        """The third session of the review. The whole suite runs, so the gate can judge the repaired session."""
        times = iter([100.0, 100.0, 155.0, 160.0, 100.0, 100.0])
        self.harness.fsync = lambda: next(times)
        self.assertEqual(self.standard(workloads=()), 4)
        self.assertEqual(list(times), [], "only the slow probe runs twice")
        self.assertRegex(self.harness.printed.getvalue(), r"(?s)warning: the fsync times of the rounds \[3\] and of the others differ.*round 3 cannot qualify .*its fsync time of 160.0 us")
        self.assertEqual({k: v for k, v in self.host()["rounds"][2]["host_fit"].items() if "fsync" in k}, dict(first_fsync_usecs=155.0, fsync_usecs=160.0))
        revision = self.host()["bifrost_commit"]
        with patch.object(qualify, "committed", lambda _, name: (HERE / name).read_bytes()):
            self.assertRegex("\n".join(qualify.qualify_suites(self.out, revision)), "^the fsync times .* differ by more than the factor 1.5$")
            self.harness.fsync = lambda: 100.0
            self.assertEqual(self.standard("--resume-from-round", "3", workloads=()), 0)
            self.assertEqual(qualify.qualify_suites(self.out, revision), [])
        self.assertEqual([r["round"] for r in self.host()["superseded"]], [3])

    def test_a_small_host_gives_a_warning_before_the_first_round(self):
        self.harness.memory = 15
        self.assertEqual(self.standard(), 4)
        message = "this session cannot qualify: the host has 15 GiB of memory"
        self.assertRegex(self.harness.printed.getvalue(), f"(?s)^warning: {message}.*=== round 1/5.*\n{message}")
        shutil.rmtree(self.out)
        self.assertEqual(self.standard(faults={"dbos-wf-memo-write": "missing@2"}), 3, "a failed block comes first")

    def test_a_session_that_cannot_qualify_ignores_the_host(self):
        self.harness.busy, self.harness.memory = lambda: 3.0, 4
        self.assertEqual(self.harness.compare(self.out, *self.SMOKE, "--repeats", "1"), 0)
        self.assertNotIn("cannot qualify", self.harness.printed.getvalue())
        with self.assertRaises(SystemExit):
            self.harness.compare(self.out, *self.SMOKE, "--repeats", "1", "--resume-from-round", "1")
        self.assertIn("Round 1 finished with no failed block", self.harness.errors.getvalue())

    def test_the_order_changes_between_rounds_and_follows_the_seed(self):
        with self.harness.patched():
            self.out.mkdir()
            (self.out / "profile.json").write_bytes(schema.resolve("standard"))
            (self.out / "matrix.json").write_bytes(schema.MATRIX.read_bytes())
            cells = cells_of("suite-c")
            runner = compare.SuiteRunner(None, self.out, cells, {}, {}, {})
        orders = [[(name, [schema.key_of(c) for c in block]) for name, block in runner.order(7, rnd)] for rnd in (1, 1, 3, 2)]
        self.assertEqual(orders[0], orders[1])
        self.assertEqual([(name, keys[::-1]) for name, keys in orders[3][::-1]], orders[0], "an even round reverses the round before it")
        self.assertNotEqual([n for n, _ in orders[0]], [n for n, _ in orders[2]])
        self.assertNotEqual(dict(orders[0])["payload-io-matrix.dbos.dbos"], dict(orders[2])["payload-io-matrix.dbos.dbos"])
        self.assertEqual(sorted(k for _, keys in orders[2] for k in keys), sorted(schema.key_of(c) for c in cells))
        names = [n.split(".")[0] for n, _ in orders[0]]
        self.assertEqual(len([1 for a, b in zip(names, names[1:]) if a != b]) + 1, len(set(names)), "the engines of one workload run together")

    def test_invalid_selections_stop_before_a_store_starts(self):
        for arguments, message in ((("--suites", "suite-a", "--workloads", "approval"), "do not have: approval"), (("--suites", "suite-a", "--workloads", "fork5"), "Unknown workload"),
                                   (("--suites", "suite-b", "--workloads", "signal-early", "--suite-engines", "inngest"), "no arm for the selected engines")):
            with self.subTest(message), self.assertRaises(SystemExit) as stop:
                self.harness.compare(self.out, *arguments)
            self.assertEqual(stop.exception.code, 2)
            self.assertIn(message, self.harness.errors.getvalue())
        with self.harness.patched(), patch("sys.argv", ["compare.py", str(self.out), "--suites", "suite-a"]), self.assertRaises(SystemExit):
            compare.main()
        self.assertIn("need --store-data-dir", self.harness.errors.getvalue())
        self.assertFalse(self.out.exists())

    def ab(self, *arguments, faults=None):
        self.stores, fake = [], FakePostgres
        def record(*rest, image=None, memory_gb):
            self.stores.append((compare.POSTGRES_SETTINGS["wal_compression"], image or compare.POSTGRES_IMAGE))
            return fake(*rest, image=image, memory_gb=memory_gb)
        for arm in ("base", "cand"):
            for bench in ("BifrostWorkflowBench", "BifrostSubsystemsBench", "BifrostServerBench"):
                (self.harness.root / arm / bench).mkdir(parents=True, exist_ok=True)
                (self.harness.root / arm / bench / f"{bench}.dll").touch()
        with self.harness.patched(faults), patch("sys.argv", ["ab.py", "--arm", f"base={self.harness.root / 'base'}", "--arm", f"cand={self.harness.root / 'cand'}", "--engine", "docker",
                                                              "--store-cpus", CPU, "--worker-cpus", CPU, "--store-data-dir", str(self.harness.disk), "--profile", "smoke", "--out", str(self.out), *arguments]), \
                patch.object(compare, "Postgres", record):
            return ab.main()

    def test_ab_reports_every_cell_of_a_suite_selector(self):
        self.assertEqual(self.ab("--cells", "emb-payload-io-matrix,sub-vector-search", "--rounds", "5"), 0)
        rows = self.rows("ab.csv")
        labels = {r["cell"] for r in rows}
        self.assertEqual(len(labels), 6, "two payload cells and four vector arms")
        self.assertIn("bifrost-wf-payload-io-matrix depth=8 payload_kind=random;payload_bytes=32768;handler_delay_ms=0", labels)
        self.assertEqual({r["arm"] for r in rows}, {"base", "cand"})
        self.assertEqual(len(rows), 6 * 2 * 5)
        summary = json.loads((self.out / "session.json").read_text())["summary"]
        self.assertEqual({r["decision"] for r in summary}, {"baseline", "no difference shown"})
        self.assertEqual(len(self.stores), len(rows), "each cell of each arm gets a new store")
        self.assertEqual({setting for setting, _ in self.stores}, {"off"}, "the contract sets wal_compression=off for the suite cells")
        self.assertTrue(all("@sha256:" in image for _, image in self.stores))
        order = [[(r["cell"], r["arm"]) for r in rows if r["round"] == str(rnd)] for rnd in range(1, 6)]
        self.assertEqual((order[1], order[3]), (order[0][::-1], order[2][::-1]))
        self.assertNotEqual(order[0], order[2])
        self.assertEqual(self.harness.leftovers(), [])

    def test_ab_rejects_a_failed_cell(self):
        self.assertEqual(self.ab("--cells", "emb-fork4:8", "--rounds", "1", faults={"bifrost-wf-fork4": "census"}), 2)
        self.assertEqual({(r["qualified"], r["exit"]) for r in self.rows("ab.csv")}, {("False", "1")})

    def test_ab_selectors_come_from_the_matrix(self):
        cells = schema.expected(profile()[0], MATRIX, schema.SUITES)[0]
        parsed = ab.parse_cells("suite-a,srv:64", cells)
        self.assertEqual([c.label for c in parsed][-1], "srv:64")
        self.assertEqual(sum(len(c.suite) for c in parsed), sum(c["suite"] == "suite-a" and c["driver"] in ("workflow", "server") for c in cells))
        self.assertEqual([c["depth"] for c in ab.parse_cells("emb-fork4:1024", cells)[0].suite], [1024])
        self.assertEqual({c["arm"] for c in ab.parse_cells("wlv-tx-admit-emit", cells)[0].suite}, {"bifrost-wolverine-tx-admit-emit", "bifrost-rabbitmq-tx-admit-emit"})
        for bad in ("emb-fork4:7", "sub-fork4", "emb-nothing", "emb-fork4,emb-fork4:128"):
            with self.subTest(bad), self.assertRaises(ab.argparse.ArgumentTypeError):
                ab.parse_cells(bad, cells)


class Readme(unittest.TestCase):
    """The commands that an operator copies."""
    TEXT = (HERE / "README.md").read_text(encoding="utf-8")
    AZURE = TEXT.split("## Run on an Azure VM")[1].split("\n## ")[0]

    def test_both_pages_run_the_same_risky_cells(self):
        lists = [set(found.split(",")) for found in re.findall(r"--workloads (sleep-timers\S+)", self.TEXT)]
        self.assertEqual(len(lists), 2, "step 3 and the Azure section")
        self.assertEqual(lists[0], lists[1])
        table = self.TEXT.split("| Workload | What can fail |")[1].split("\n\n")[0]
        self.assertEqual({name for line in table.splitlines()[2:] for name in re.findall("`([a-z0-9-]+)`", line.split("|")[1])}, lists[0])
        self.assertEqual(lists[0] - set(MATRIX["entries"]), set())

    def test_a_session_on_azure_qualifies_before_the_vm_goes(self):
        steps = [self.AZURE.index(f"azure-gate.sh {step}") for step in ("wait suite-a", "run python3", "collect suite-a", "delete\n")]
        self.assertEqual(steps, sorted(steps))
        commands = self.AZURE.split("```")
        self.assertIn("qualify.py --suites bench/results/suite-a", commands[1])
        self.assertNotIn("azure-gate.sh delete", commands[1], "a copied block must not delete a session that the gate refused")


class Checkout(unittest.TestCase):
    def test_only_the_collected_results_leave_the_source_clean(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            shutil.copy(compare.ROOT / ".gitignore", root)
            for command in (("init", "-q"), ("add", "."), ("-c", "user.name=test", "-c", "user.email=test@example.com", "commit", "-q", "-m", "test")):
                subprocess.run(["git", *command], cwd=root, check=True)
            with patch.object(compare, "ROOT", root):
                for name in ("results/gate/host.json", "bench-results/gate/suite-cells.csv", "src/results/new.cs"):
                    (root / name).parent.mkdir(parents=True)
                    (root / name).touch()
                    self.assertEqual(compare.source_is_dirty(None, ""), name.startswith("src"), name)


class Gate(unittest.TestCase):
    """qualify.py --suites accepts one full session and rejects it after each single fault."""

    @classmethod
    def setUpClass(cls):
        directory = tempfile.TemporaryDirectory()
        cls.addClassCleanup(directory.cleanup)
        cls.root = Path(directory.name)
        cls.good = cls.root / "good"
        Harness(cls.root / "harness").session(cls.good, "--suites", "suite-d", "--repeats", "5")
        cls.revision = json.loads((cls.good / "host.json").read_text())["bifrost_commit"]

    def verdict(self, session, revision=None):
        # The checkout can be dirty while a change is written, so read the working files as the committed ones.
        with patch.object(qualify, "committed", lambda _, name: (HERE / name).read_bytes()):
            return "\n".join(qualify.qualify_suites(session, revision or self.revision))

    def changed(self, change):
        session = self.root / "changed"
        shutil.rmtree(session, ignore_errors=True)
        shutil.copytree(self.good, session, ignore=shutil.ignore_patterns("drivers"))
        host = json.loads((session / "host.json").read_text())
        change(session, host)
        (session / "host.json").write_text(json.dumps(host))
        return self.verdict(session)

    def test_the_good_session_qualifies(self):
        self.assertEqual(self.verdict(self.good), "")
        with (self.good / "suite-comparisons.csv").open() as stream:
            rows = [r for r in csv.DictReader(stream) if r["entry"] == "memo-write"]
        self.assertEqual({(r["topology_bucket"], r["arm"], r["against"]) for r in rows}, {
            (schema.TOPOLOGY_EMBEDDED, "bifrost-wf-memo-write", "dbos-wf-memo-write"), (schema.TOPOLOGY_HTTP2_SERVER, "bifrost-server-wf-memo-write", "restate-go-wf-memo-write"),
            (schema.TOPOLOGY_EVENT_BROKER, "inngest-wf-memo-write", "")})
        self.assertTrue(all(r["verdict"] in ("better", "worse", "no difference shown") for r in rows if r["against"]))
        self.assertEqual(len((self.good / "suite-exclusions.csv").read_text().splitlines()), 1 + 24)

    def test_committed_reads_the_file_of_a_revision(self):
        self.assertIn(b"overlays", qualify.committed("HEAD", "profile.json"))

    def test_the_gate_reads_the_plan_of_a_session_that_is_older_than_the_move(self):
        with tempfile.TemporaryDirectory() as temp:
            old = Path(temp) / "verification/benchmarks/postgres-dispatch/profile.json"
            old.parent.mkdir(parents=True)
            old.write_text("old plan")
            for command in (("init", "-q"), ("add", "."), ("-c", "user.name=test", "-c", "user.email=test@example.com", "commit", "-q", "-m", "test")):
                subprocess.run(["git", *command], cwd=temp, check=True)
            with patch.object(compare, "ROOT", Path(temp)), patch.object(compare, "HERE", Path(temp) / "benchmarks/engines/postgres-dispatch"):
                self.assertEqual(qualify.committed("HEAD", "profile.json"), b"old plan")

    def test_each_host_rule_rejects(self):
        self.assertIn("the session ran", self.verdict(self.good, "0" * 40))
        for change, message in (
            (lambda h: h.pop("finished_utc"), "not finished"),
            (lambda h: h.update(dirty=True), "dirty=True"),
            (lambda h: h.pop("dirty"), "dirty=None"),
            (lambda h: h.update(diagnostic=True), "unverified barriers"),
            (lambda h: h["locked"].update({"--profile": "smoke"}), "the profile is 'smoke'"),
            (lambda h: h["locked"].update(profile_sha256="0"), "profile_sha256 differs"),
            (lambda h: h["locked"].update(matrix_sha256="0"), "matrix_sha256 differs"),
            (lambda h: h["locked"].update({"--workloads": "memo-write"}), "leaves out a part"),
            (lambda h: h["locked"].update({"--suite-engines": "dbos"}), "leaves out a part"),
            (lambda h: h["locked"].update(environment={"DOTNET_GCgen0size": "1"}), "DOTNET_GCgen0size"),
            (lambda h: h["locked"].pop("environment"), "not recorded"),
            (lambda h: h["locked"].update({"--wal-compression": "lz4"}), "--wal-compression is 'lz4'"),
            (lambda h: h["locked"].update({"--wal-segment-mb": "64"}), "--wal-segment-mb is '64'"),
            (lambda h: h["locked"].update({"--warm-wal": "True"}), "--warm-wal is 'True'"),
            (lambda h: h["locked"].update({"--worker-cpus": f"{CPU},999"}), "round 1: the stores and the workers share the physical cores [3]"),
            (lambda h: h["locked"].pop("--store-cpus"), "round 1: --store-cpus has 0 physical core(s)"),
            (lambda h: h["rounds"][3].pop("host_fit"), "round 4: --store-cpus names CPUs that the host does not have"),
            (lambda h: h["rounds"][3]["host_fit"].update(busy_cpus=2.5), "round 4: other programs used 2.5 CPUs"),
            (lambda h: h["rounds"][3]["host_fit"].update(fsync_usecs=151.0), "differ by more than the factor 1.5"),
            (lambda h: h["rounds"][3]["host_fit"].update(fsync_usecs=None), "differ by more than the factor 1.5"),
            (lambda h: h["rounds"][3].update(pin_modes=["host-taskset+cpus-quota"]), "round 4: the containers were held on their CPUs by"),
            (lambda h: h["rounds"][3]["suite_order"].reverse(), "round 4 does not have the reverse order"),
            (lambda h: h["rounds"][3]["busy_cpus"].update({"memo-write.dbos.dbos": 0.6}), "round 4: other programs used 0.6 CPUs, and the limit is 0.5 before the block memo-write.dbos.dbos"),
            (lambda h: h["rounds"][3]["busy_cpus"].pop("memo-write.dbos.dbos"), "round 4: other programs used None CPUs"),
            (lambda h: h["rounds"][3].pop("busy_cpus"), "round 4: other programs used None CPUs"),
            (lambda h: h["rounds"][2]["block_sha256"].pop("memo-write.dbos.dbos"), "memo-write.dbos.dbos.r3.csv differs from the SHA-256"),
            (lambda h: h["rounds"][2].pop("block_sha256"), "memo-write.dbos.dbos.r3.csv differs from the SHA-256"),
            *((lambda h, name=name: h["locked"].pop(name), f"did not record its {name}") for name in compare.MACHINE),
            (lambda h: h["locked"].update(node=""), "did not record its node"),
            (lambda h: h.pop("go_builds"), "the Go settings of RestateGoBench are not recorded"),
            (lambda h: h["go_builds"].pop("DbosBench"), "the Go settings of DbosBench are not recorded"),
            (lambda h: h["go_builds"]["DbosBench"].update({"-gcflags": "all=-N"}), "DbosBench was built with -gcflags=all=-N"),
            (lambda h: h["go_builds"]["RestateGoBench"].update(GOAMD64="v3"), "RestateGoBench was built with GOAMD64=v3"),
            (lambda h: h["go_builds"]["RestateGoBench"].update(GOEXPERIMENT="greenteagc"), "RestateGoBench was built with GOEXPERIMENT=greenteagc"),
            (lambda h: h.pop("drivers"), "a recorded copy"),
            (lambda h: h.update(repeats=4), "an odd number"),
            (lambda h: h["rounds"].pop(2), "the recorded rounds are"),
            (lambda h: h["rounds"][1].update(failed_blocks=["x"]), "round 2: unfinished, or failed blocks"),
            (lambda h: h["rounds"][1].pop("failed_blocks"), "round 2: unfinished, or failed blocks"),
            (lambda h: h["rounds"][1].pop("finished_utc"), "round 2: unfinished"),
            (lambda h: h.update(store_disk=None), "one recorded disk"),
            (lambda h: h["store_disk"].update(filesystem="tmpfs"), "one recorded disk"),
            (lambda h: h.update(memory_gib=4), "the host has 4 GiB of memory, and two stores of 8 GB with a reserve of 8 GB need 24"),
            (lambda h: h["images"]["postgres"].update(digest=""), "image postgres has no digest"),
            (lambda h: h.update(images={}), "image postgres has no digest"),
            (lambda h: h["images"].pop("restate"), "image restate has no digest"),
            (lambda h: h["images"].pop("pgvector"), "image pgvector has no digest"),
            (lambda h: h["suite_preflight"].update(passed=False), "suite preflight failed"),
            (lambda h: h["suite_preflight"]["effective"].pop("dbos"), "no effective values of dbos"),
            (lambda h: h["suite_preflight"]["effective"]["dbos"].update(producers=16), "dbos: the effective producers is 16"),
            (lambda h: h["suite_preflight"]["arms"].pop("dbos-wf-memo-write"), "barrier_verified='false'"),
            (lambda h: h.update(suites="baseline"), "no suite"),
        ):
            with self.subTest(message):
                self.assertIn(message, self.changed(lambda _, host: change(host)))

    def test_a_commit_that_lowers_the_profile_does_not_qualify(self):
        def lowered(change):
            profile = json.loads(schema.PROFILE.read_bytes())
            change(profile)
            path = self.root / "lowered.json"
            path.write_text(json.dumps(profile))
            return path

        # A whole session of such a commit, which its own profile accepts.
        path = lowered(lambda p: p["session"].update(min_rounds=1))
        session = self.root / "one-round"
        with patch.object(schema, "PROFILE", path):
            Harness(self.root / "lowered").session(session, "--suites", "suite-d", "--repeats", "1")
        revision = json.loads((session / "host.json").read_text())["bifrost_commit"]
        with patch.object(qualify, "committed", lambda _, name: (path if name == "profile.json" else HERE / name).read_bytes()):
            self.assertEqual(qualify.qualify_suites(session, revision), ["the profile sets min_rounds to 1, and a qualified session needs at least 5"])

        for change, message in (
            (lambda p: p["session"].update(min_window_s=9), "sets min_window_s to 9"),
            (lambda p: p["session"].update(min_effect=0.04), "sets min_effect to 0.04"),
            (lambda p: p["session"].update(min_p99_samples=999), "sets min_p99_samples to 999"),
            (lambda p: p["workloads"]["fork4"].update(min_window_s=0), "sets the min_window_s of fork4 to 0"),
            (lambda p: p["workloads"]["memo-write"].update(min_samples=999), "sets the samples of memo-write to 999"),
            (lambda p: p["workloads"]["cell-crash"].update(trials=4), "sets the samples of cell-crash to 4"),
        ):
            with self.subTest(message):
                resolved = json.loads(schema.resolve("standard", lowered(change).read_bytes()))
                self.assertIn(message, "\n".join(schema.floor_errors(resolved, schema.expected(resolved, MATRIX, schema.SUITES)[0])))
        self.assertEqual(schema.floor_errors(profile()[0], cells_of("suite-a") + cells_of("suite-d")), [])

    def test_each_file_rule_rejects(self):
        raw, calls = "suites/memo-write.dbos.dbos.r3.csv", "suites/memo-write.dbos.dbos.r3"

        def edit(path, old, new):
            def change(session, _):
                text = (session / path).read_text()
                self.assertIn(old, text)
                (session / path).write_text(text.replace(old, new, 1))
            return change
        line = (self.good / raw).read_text().splitlines()[1]
        for change, message in (
            (lambda s, _: (s / raw).unlink(), "r3: missing"),
            (edit(raw, line + "\n", ""), "r3: missing"),
            (edit(raw, line, line + "\n" + line), "duplicate row"),
            (edit(raw, line, line.replace(",128,", ",129,", 1)), "unexpected cell"),
            (edit(raw, ",true,true,", ",true,,"), "census_verified=''"),
            (edit(raw, "postgres-16,", "postgres-17,"), "engine or store text changes"),
            (lambda s, _: (s / raw).rename(s / raw.replace("r3", "r6")), "r6: unexpected cell"),
            (lambda s, _: shutil.copy(s / raw, s / "suites/fork4.dbos.dbos.r1.csv"), "unexpected file"),
            (lambda s, _: (s / "suites/memo-write.dbos.dbos.r3/1.postgres.txt").unlink(), "PostgreSQL cells have a record of their new store"),
            (edit("suites/memo-write.dbos.dbos.r3/1.postgres.txt", "segments=1", "segments=43"), "initial_wal_segments=43"),
            (edit(f"{calls}/1.rows.csv", ",memo-write,", ",memo-wrote,"), "differs from the rows that the driver wrote in memo-write.dbos.dbos.r3"),
            (lambda s, _: (s / calls / "1.rows.csv").unlink(), "differs from the rows that the driver wrote in memo-write.dbos.dbos.r3"),
            (lambda s, _: (s / calls / "1.rows.csv").write_text("arm\n"), "memo-write.dbos.dbos.r3 are not readable"),
            (lambda s, _: (s / calls / "1.cells.json").unlink(), "memo-write.dbos.dbos.r3 are not readable"),
            (edit(f"{calls}/1.cells.json", '"producers": 64', '"producers": 65'), "the cells that the driver got in memo-write.dbos.dbos.r3 differ"),
            (edit(f"{calls}/1.cells.json", '"arm": "dbos-wf-memo-write"', '"arm": "dbos-wf-other"'), "the cells that the driver got in memo-write.dbos.dbos.r3 differ"),
            (edit("suite-verdicts.csv", "0.9375", "0.99"), "do not reproduce suite-verdicts.csv"),
            (edit("profile.json", '"producers": 64', '"producers": 65'), "profile.json differs"),
            (edit("matrix.json", '"schema": 1', '"schema": 2'), "matrix.json differs"),
            (edit("suite-comparisons.csv", ",memo-write,", ",memo-wrote,"), "do not reproduce suite-comparisons.csv"),
            (edit("suite-summary.csv", ",memo-write,", ",memo-wrote,"), "do not reproduce suite-summary.csv"),
            (lambda s, _: (s / "suite-exclusions.csv").unlink(), "do not reproduce suite-exclusions.csv"),
        ):
            with self.subTest(message):
                self.assertIn(message, self.changed(change))

    def test_an_edited_result_with_new_reports_does_not_qualify(self):
        """The reports follow from the raw rows, so only the rows of the driver and the hash show the edit."""
        def slower(session, host, hashed):
            for path in sorted((session / "suites").glob("memo-write.dbos.dbos.r*.csv")):
                rows = schema.read_rows(path)
                for row in rows:
                    row["overhead_ms"] = str(10 * float(row["overhead_ms"]))
                schema.write_csv(path, schema.ROW_COLUMNS, rows)
                if hashed:
                    next(r for r in host["rounds"] if path.name.endswith(f".r{r['round']}.csv"))["block_sha256"]["memo-write.dbos.dbos"] = schema.sha256(path.read_bytes())
            resolved, _ = profile()
            cells, exclusions = schema.expected(resolved, MATRIX, ["suite-d"])
            schema.write_reports(session, schema.session_rows(session, cells, host["suite_preflight"]), cells, exclusions, resolved, host["suite_preflight"]["pg_major"])
        found = self.changed(lambda s, h: slower(s, h, False)).splitlines()
        self.assertEqual((len(found), sum("SHA-256" in e for e in found), sum("the rows that the driver wrote" in e for e in found)), (10, 5, 5), found)
        found = self.changed(lambda s, h: slower(s, h, True)).splitlines()
        self.assertEqual((len(found), all("the rows that the driver wrote" in e for e in found)), (5, True), found)


if __name__ == "__main__":
    unittest.main()
