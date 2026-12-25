"""File-only checks for the dispatch and workflow reports."""
import csv
import hashlib
import json
from pathlib import Path
import re
import runpy
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import compare
import qualify


class Reports(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.out = Path(directory.name)

    def test_qualification_requires_all_modes_and_successful_rounds_at_one_commit(self):
        preflight = {
            "passed": True,
            "arms": {
                wf: {"step_barrier_verified": True}
                for wf in ("bifrost-workflow", "bifrost-server-workflow", "dbos-workflow", "restate-go-workflow", "inngest-workflow")
            },
        }
        host = dict(bifrost_commit="abc", finished_utc="today", repeats=5,
                    inngest_modes=",".join(qualify.MODES),
                    parity_preflight=preflight,
                    rounds=[dict(round=n, order=list(qualify.MODES)) for n in range(1, 6)])
        self.assertEqual(qualify.check_session(host, "abc"), 5)
        with self.assertRaises(ValueError):
            qualify.check_session(host, "old")
        with self.assertRaises(ValueError):
            qualify.check_session(dict(host, inngest_modes="inngest-live"), "abc")
        with self.assertRaises(ValueError):
            qualify.check_session(dict(host, parity_preflight={"passed": False, "arms": preflight["arms"]}), "abc")
        broken_arms = dict(preflight["arms"], **{"restate-go-workflow": {"step_barrier_verified": False}})
        with self.assertRaises(ValueError):
            qualify.check_session(dict(host, parity_preflight={"passed": True, "arms": broken_arms}), "abc")
        host["rounds"][2]["failed_blocks"] = ["external"]
        with self.assertRaises(ValueError):
            qualify.check_session(host, "abc")

    def test_paced_census_rejects_missing_duplicate_and_invalid_arrivals(self):
        path = self.out / "paced.csv"
        header = "job,handler_ms,complete_ms\n"
        rows = [f"{i},15,5020\n" for i in range(3, 23)]
        path.write_text(header + "".join(rows))
        qualify.check_arrivals(path, 1)
        for broken in (rows[:-1], rows[:-1] + rows[:1], rows[:-1] + ["22,15,nan\n"]):
            path.write_text(header + "".join(broken))
            with self.assertRaises(ValueError):
                qualify.check_arrivals(path, 1)

    def test_suspend_quarantines_only_the_interrupted_block(self):
        previous = self.out / "external.r2.csv"
        previous.touch()
        prior = compare.block_samples(self.out, 2)
        latency = self.out / "latency"
        latency.mkdir()
        current = [self.out / "inngest-latency.r2.csv", latency / "inngest__100__r2.csv"]
        for path in current:
            path.write_text("partial")
        with patch.object(compare.time, "time", return_value=102), patch.object(compare.time, "monotonic", return_value=2):
            compare.check_block_clock(self.out, 2, "inngest-latency", 100, prior)
            with self.assertRaisesRegex(RuntimeError, "Clock changed"):
                compare.check_block_clock(self.out, 2, "inngest-latency", 0, prior)
        self.assertEqual(compare.block_samples(self.out, 2), {previous})
        preserved = list((self.out / "interrupted").rglob("*.csv"))
        self.assertEqual(sorted(f.name for f in preserved), sorted(f.name for f in current))
        self.assertTrue(all(f.read_text() == "partial" for f in preserved))

    def test_store_directories_are_isolated_and_cleaned(self):
        existing = self.out / "existing"
        existing.touch()
        with patch.object(compare, "STORE_DATA_DIR", self.out), patch.object(
            compare, "start_pinned_container", return_value=("cid", "pinned")
        ) as start, patch.object(compare.subprocess, "run"):
            first = compare.start_store("docker", "0,1", [])[2]
            second = compare.start_store("docker", "0,1", [])[2]
            self.assertNotEqual(first, second)
            self.assertIn(f"{second}:/var/lib/postgresql/data:Z", start.call_args.args[3])
            compare.stop_store("docker", "cid", first)
            self.assertFalse(first.exists())
            self.assertTrue(second.exists())
            compare.stop_store("docker", "cid", second)
            start.side_effect = RuntimeError("cannot start")
            with self.assertRaises(RuntimeError):
                compare.start_store("docker", "0,1", [])
        self.assertEqual([existing], list(self.out.iterdir()))

    def test_resume_rejects_changed_mount_or_wal_compression_before_starting(self):
        (self.out / "host.json").write_text(json.dumps({"postgres_settings": {"wal_compression": "off"}}))
        for option, value in (("--wal-compression", "lz4"), ("--store-data-dir", str(self.out))):
            with patch("sys.argv", ["compare.py", str(self.out), "--resume-from-round", "2", option, value]), \
                    patch.object(compare, "STORE_DATA_DIR", None), patch.dict(compare.POSTGRES_SETTINGS), \
                    patch("sys.stderr") as err, self.assertRaises(SystemExit) as failure:
                compare.main()
            self.assertEqual(2, failure.exception.code)
            self.assertIn("original " + option, str(err.write.call_args))

    def test_reserve_requires_consecutive_files_from_the_insert_position(self):
        self.assertEqual(24, compare.verify_wal_reserve(lambda _: "24\n", 24))
        with self.assertRaisesRegex(RuntimeError, "24 consecutive WAL segments.*got 23"):
            compare.verify_wal_reserve(lambda _: "23\n", 24)

    def test_keyed_arm_rejects_legacy_fifo_fallback(self):
        path = self.out / "server.csv"
        for rows in ("", "bifrost-server", "bifrost-server-keyed\nbifrost-server"):
            path.write_text("mode\n" + rows)
            with self.assertRaises(ValueError):
                compare.verify_keyed_server_output(path)
        path.write_text("mode\nbifrost-server-keyed\n")
        compare.verify_keyed_server_output(path)

    def summary(self, counts, *, arm="bifrost-workflow", mode="workflow", windows=None):
        with (self.out / "unified.csv").open("w", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow("family,arm,mode,jobs,drain_s,completed_workflows,inflight,run".split(","))
            for i, count in enumerate(counts):
                writer.writerow(["Bifrost", arm, mode, 100, i + 1, count, windows[i] if windows else 128, i + 1])
        compare.write_summary_csv(self.out)
        with (self.out / "summary.csv").open() as stream:
            return next(csv.DictReader(stream))

    def test_steps_and_completed_workflows_have_distinct_units(self):
        row = self.summary([100] * 3)
        self.assertEqual("50.0", row["completed_workflows_per_s_median"])
        self.assertEqual("150.0", row["steps_per_s_median"])
        self.assertEqual("33.3", row["completed_workflows_per_s_min"])
        self.assertEqual("100.0", row["completed_workflows_per_s_max"])

    def test_historical_step_counts_remain_unverified(self):
        self.assertEqual("", self.summary(["", "", ""])["completed_workflows_per_s_median"])

    def test_portable_workflows_count_completions_and_dispatched_steps(self):
        for name in compare.PORTABLE_SERVER_ARMS:
            with self.subTest(name=name):
                arm = f"bifrost-server-{name}"
                mode = f"Bifrost-server-{name}"
                row = self.summary([100] * 3, arm=arm, mode=mode)
                self.assertEqual("50.0", row["completed_workflows_per_s_median"])
                expected = "150.0" if name in ("portable", "tsworker", "mtls") else "100.0"
                self.assertEqual(expected, row["steps_per_s_median"])
                with self.assertRaises(ValueError):
                    self.summary([100, 99], arm=arm, mode=mode)

    def test_rejects_missing_excess_partial_and_mislabelled_terminal_counts(self):
        for counts in ([100, ""], [100, 101], [100, 99], [0]):
            with self.subTest(counts=counts), self.assertRaises(ValueError):
                self.summary(counts)
        with self.assertRaises(ValueError):
            self.summary([100], arm="bifrost-server")

    def test_no_mixed_configurations(self):
        with self.assertRaises(ValueError):
            self.summary([100, 100], windows=[64, 128])

    def test_percentiles_and_incomplete_latency(self):
        folder = self.out / "latency"
        folder.mkdir()
        for rnd, offset in [(1, 0), (2, 2)]:
            path = folder / f"Bifrost__Relaxed__10__r{rnd}.csv"
            with path.open("w") as stream:
                stream.write("job,handler_ms,complete_ms\n")
                for i in range(100):
                    stream.write(f"{i},{i},{i + 100 + offset}\n")
                if rnd == 2:
                    stream.write("100,,\n")
        compare.write_latency_csv(self.out)
        with (self.out / "latency-summary.csv").open() as stream:
            row = next(csv.DictReader(stream))
        self.assertEqual("89.000", row["handler_p90_ms_median"])
        self.assertEqual("99.000", row["handler_p999_ms_median"])
        self.assertEqual("200.000", row["complete_p99_ms_worst"])
        self.assertEqual("1", row["saturated_runs"])

    def test_inngest_live_and_workflow_reports(self):
        modes = ["inngest-live", "inngest-workflow"]
        for mode in modes:
            for rnd in (1, 2, 3):
                compare.write_inngest(self.out / f"{mode}.r{rnd}.csv", mode,
                                      [{"jobs": 100, "completed": 100, "seconds": rnd}], [100])
            compare.merge_rounds(self.out, mode, 3)
        compare.write_unified_csv(self.out)
        compare.write_summary_csv(self.out)
        with (self.out / "summary.csv").open() as stream:
            rows = {r["arm"]: r for r in csv.DictReader(stream)}
        live, workflow = (rows[m] for m in modes)
        for row in rows.values():
            self.assertEqual("Inngest", row["family"])
            self.assertEqual("", row["wal_b_per_job_median"])
            self.assertEqual("50.0", row["drain_per_s_median"])
        self.assertEqual("", live["completed_workflows_per_s_median"])
        self.assertEqual("50.0", workflow["completed_workflows_per_s_median"])
        self.assertEqual("150.0", workflow["steps_per_s_median"])

        validate = runpy.run_path(str(compare.ROOT / "scripts/benchmarks/postgres-dispatch-site-data.py"))["validate_cells"]
        with patch.dict(validate.__globals__, DRAINS=set(), WORKFLOWS=set(), DEPTHS=("100",)):
            validate(self.out, list(rows.values()), 3, paced=False, inngest_modes=",".join(modes))
            with self.assertRaisesRegex(ValueError, "Unexpected matrix"):
                validate(self.out, list(rows.values()), 3, paced=False)

    def test_inngest_rejects_partial_or_invalid_measurements_before_writing(self):
        path = self.out / "inngest.r1.csv"
        for rows in ([], [{"jobs": 10, "completed": 9, "seconds": 1}],
                     [{"jobs": 10, "completed": 10, "seconds": 0}]):
            with self.assertRaises(ValueError):
                compare.write_inngest(path, "inngest-live", rows, [10])
            self.assertFalse(path.exists())

    def test_verify_dependencies_as_well_as_entry_points(self):
        path = self.out / "dependency.dll"
        path.write_bytes(b"original")
        manifest = {"sha256": {path.name: hashlib.sha256(path.read_bytes()).hexdigest()}}
        (self.out / "build.json").write_text(json.dumps(manifest))
        self.assertEqual(manifest, compare.verify_prebuilt(self.out))
        path.write_bytes(b"different")
        with self.assertRaises(ValueError):
            compare.verify_prebuilt(self.out)

    def test_site_checks_individual_rounds_and_terminal_counts(self):
        validate = runpy.run_path(str(compare.ROOT / "scripts/benchmarks/postgres-dispatch-site-data.py"))["validate_cells"]
        row = self.summary([100] * 5)
        with patch.dict(validate.__globals__, DRAINS=set(), WORKFLOWS={"bifrost-workflow"}, DEPTHS=("100",)):
            validate(self.out, [row], 5, paced=False)
            with self.assertRaises(ValueError):
                validate(self.out, [], 5, paced=False)
            with self.assertRaises(ValueError):
                validate(self.out, [dict(row, completed_workflows_per_s_median="999")], 5, paced=False)
            with self.assertRaisesRegex(ValueError, "Missing raw wal_b_per_job"):
                validate(self.out, [dict(row, wal_b_per_job_median="1")], 5, paced=False)
            with self.assertRaisesRegex(ValueError, "Inconsistent inflight"):
                validate(self.out, [dict(row, inflight="64")], 5, paced=False)
            path = self.out / "unified.csv"
            original = path.read_text()
            raw = original.splitlines()
            path.write_text(raw[0] + ",store_cpu_ms_per_job\n" + "".join(f"{r},{i}.25\n" for i, r in enumerate(raw[1:])))
            validate(self.out, [dict(row, store_cpu_ms_per_job_median="2.25")], 5, paced=False)
            with self.assertRaisesRegex(ValueError, "Summary does not match"):
                validate(self.out, [dict(row, store_cpu_ms_per_job_median="2250")], 5, paced=False)
            for fault in ("100,128,4", "99,128,5"):
                path.write_text(original.replace("100,128,5", fault))
                with self.assertRaises(ValueError):
                    validate(self.out, [row], 5, paced=False)

    def test_inngest_latency_is_required_only_when_selected(self):
        validate = runpy.run_path(str(compare.ROOT / "scripts/benchmarks/postgres-dispatch-site-data.py"))["validate_cells"]
        rows = []
        with (self.out / "latency.csv").open("w") as stream:
            stream.write("arm,offered_per_s,run,jobs,completed,saturated,complete_p50_ms,complete_p99_ms\n")
            for rate in (100, 1000, 4000):
                stream.write(f"inngest-latency,{rate},1,{rate*20},{rate*20},True,15,110\n")
                rows.append(dict(arm="inngest-latency", offered_per_s=str(rate), saturated_runs="1",
                                 complete_p50_ms_median="15", complete_p99_ms_median="110", complete_p99_ms_worst="110"))
        with patch.dict(validate.__globals__, PACED=set()):
            validate(self.out, rows, 1, paced=True, inngest_modes="inngest-live,inngest-workflow,inngest-latency")
            with self.assertRaises(ValueError):
                validate(self.out, rows, 1, paced=True, inngest_modes="inngest-live")
            with self.assertRaises(ValueError):
                validate(self.out, rows[:-1], 1, paced=True, inngest_modes="inngest-latency")

    def test_site_requires_all_paced_rates_and_preserves_saturation(self):
        validate = runpy.run_path(str(compare.ROOT / "scripts/benchmarks/postgres-dispatch-site-data.py"))["validate_cells"]
        summaries = []
        with (self.out / "latency.csv").open("w") as stream:
            stream.write("arm,offered_per_s,run,jobs,completed,saturated,complete_p50_ms,complete_p99_ms\n")
            for rate in (100, 1000, 4000):
                for rnd in range(1, 6):
                    stream.write(f"test,{rate},{rnd},{rate * 20},{rate * 20 - (rnd == 5)},{rnd == 5},2,{rnd + 2}\n")
                summaries.append(dict(arm="test", offered_per_s=str(rate), saturated_runs="1", complete_p50_ms_median="2",
                                      complete_p99_ms_median="5", complete_p99_ms_worst="7"))
        with patch.dict(validate.__globals__, PACED={"test"}):
            validate(self.out, summaries, 5, paced=True)
            with self.assertRaises(ValueError):
                validate(self.out, summaries[:-1], 5, paced=True)
            summaries[0]["saturated_runs"] = "0"
            with self.assertRaises(ValueError):
                validate(self.out, summaries, 5, paced=True)


class PortableArms(unittest.TestCase):
    """The portable arms of the server bench (task 5.14): the driver, the orchestrator and the README name the same six arms."""

    ARMS = ("portable", "approval", "signal", "crosspool", "tsworker", "mtls")
    HERE = Path(__file__).parent

    def test_the_orchestrator_names_the_six_arms(self):
        self.assertEqual(compare.PORTABLE_SERVER_ARMS, self.ARMS)

    def test_the_bench_serves_the_same_arms(self):
        source = (self.HERE / "BifrostServerBench" / "PortableArms.cs").read_text(encoding="utf-8")
        names = re.search(r"PortableArmNames = \[(.*?)\];", source).group(1)
        self.assertEqual(tuple(re.findall(r'"(\w+)"', names)), self.ARMS)

    def test_the_readme_describes_each_arm(self):
        readme = (self.HERE / "README.md").read_text(encoding="utf-8")
        for arm in self.ARMS:
            self.assertIn(f"`bifrost-server-{arm}`", readme)

    def test_the_tokens_select_an_arm_and_portable_all_selects_every_arm(self):
        for tokens, expected in (({"approval"}, ["approval"]), ({"portable-all"}, list(self.ARMS)), ({"default", "workflow"}, [])):
            chosen = [arm for arm in compare.PORTABLE_SERVER_ARMS if arm in tokens or "portable-all" in tokens]
            self.assertEqual(chosen, expected)


class ParityInvariants(unittest.TestCase):
    """Structural parity guards across all postgres-dispatch arms, preflight probes, and publication gates."""

    HERE = Path(__file__).parent

    def test_all_endpoints_suppress_steady_state_logging(self):
        checks = {
            "BifrostBench/Program.cs": ("ClearProviders()",),
            "BifrostWorkflowBench/Program.cs": ("ClearProviders()",),
            "BifrostServerBench/Program.cs": ("ClearProviders()",),
            "ExternalSchedulersBench/Program.cs": ("ClearProviders()",),
            "ExternalSchedulersBench/RestateBenchRunner.cs": ("ClearProviders()",),
            "RestateGoBench/main.go": ("slog.DiscardHandler",),
            "DbosBench/main.go": ("slog.LevelError",),
        }
        for rel, tokens in checks.items():
            text = (self.HERE / rel).read_text(encoding="utf-8")
            self.assertTrue(any(t in text for t in tokens), f"{rel} must suppress steady-state logging ({tokens})")

    def test_restate_dotnet_and_go_share_http2_stream_limit_contract(self):
        self.assertEqual(compare.DEFAULT_HTTP2_MAX_STREAMS, 1024)
        for rel in ("ExternalSchedulersBench/RestateBenchRunner.cs", "RestateGoBench/main.go"):
            text = (self.HERE / rel).read_text(encoding="utf-8")
            self.assertIn("BENCH_HTTP2_MAX_STREAMS", text, f"{rel} must read BENCH_HTTP2_MAX_STREAMS")
            self.assertIn("1024", text, f"{rel} must default BENCH_HTTP2_MAX_STREAMS to 1024")
        go_text = (self.HERE / "RestateGoBench/main.go").read_text(encoding="utf-8")
        self.assertIn("MaxConcurrentStreams", go_text)

    def test_all_workflow_engines_expose_barrier_probe(self):
        probes = {
            "RestateGoBench/main.go": "BarrierProbe",
            "ExternalSchedulersBench/RestateBenchJobs.cs": "BarrierProbe",
            "DbosBench/main.go": "--barrier-probe",
            "BifrostWorkflowBench/Program.cs": "--barrier-probe",
            "BifrostServerBench/Program.cs": "barrier-probe",
            "InngestBench/bench.mjs": "barrier-probe",
        }
        for rel, marker in probes.items():
            text = (self.HERE / rel).read_text(encoding="utf-8")
            self.assertIn(marker, text, f"{rel} must implement sequential step durability barrier probe ({marker})")

    def test_non_barrier_restate_dotnet_workflow_is_excluded_from_defaults_and_site(self):
        default_modes = {m.strip() for m in compare.DEFAULT_RESTATE_MODES.split(",") if m.strip()}
        self.assertNotIn("restate-workflow", default_modes)
        self.assertIn("restate-go-workflow", default_modes)
        site_globals = runpy.run_path(str(compare.ROOT / "scripts/benchmarks/postgres-dispatch-site-data.py"))
        self.assertNotIn("restate-workflow", site_globals["WORKFLOWS"])
        self.assertIn("restate-go-workflow", site_globals["WORKFLOWS"])
        report_ts = (compare.ROOT / "benchmarks/src/lib/report.ts").read_text(encoding="utf-8")
        wf_section = report_ts.split("id: 'workflows'")[1].split("id: 'jobs'")[0]
        self.assertNotIn("'restate-workflow'", wf_section)
        self.assertIn("'restate-go-workflow'", wf_section)

    def test_cross_sdk_work_equivalence_rejects_divergence(self):
        matching = [
            {"arm": "restate-default", "jobs": "20000", "stmts_per_job_median": "3.100", "wal_b_per_job_median": "800.0"},
            {"arm": "restate-go-default", "jobs": "20000", "stmts_per_job_median": "3.050", "wal_b_per_job_median": "781.0"},
        ]
        compare.verify_cross_sdk_work_equivalence(matching)
        divergent = [
            {"arm": "restate-default", "jobs": "20000", "stmts_per_job_median": "3.100", "wal_b_per_job_median": "800.0"},
            {"arm": "restate-go-default", "jobs": "20000", "stmts_per_job_median": "4.500", "wal_b_per_job_median": "800.0"},
        ]
        with self.assertRaisesRegex(ValueError, "Cross-SDK work divergence"):
            compare.verify_cross_sdk_work_equivalence(divergent)

    def test_publication_gate_requires_passing_parity_preflight_and_step_barriers(self):
        site_globals = runpy.run_path(str(compare.ROOT / "scripts/benchmarks/postgres-dispatch-site-data.py"))
        validate_parity = site_globals["validate_parity_preflight"]
        with TemporaryDirectory() as tmp:
            session = Path(tmp)
            (session / "host.json").write_text(json.dumps({"parity_preflight": {"passed": True, "arms": {"bifrost-workflow": {"step_barrier_verified": True}}}}))
            validate_parity(session, {"bifrost-workflow"})
            (session / "host.json").write_text(json.dumps({"parity_preflight": {"passed": True, "arms": {"bifrost-workflow": {"step_barrier_verified": False}}}}))
            with self.assertRaisesRegex(ValueError, "step_barrier_verified"):
                validate_parity(session, {"bifrost-workflow"})
            (session / "host.json").write_text(json.dumps({}))
            with self.assertRaisesRegex(ValueError, "parity_preflight"):
                validate_parity(session, {"bifrost-workflow"})

    def test_report_separates_embedded_and_server_topologies(self):
        report_ts = (compare.ROOT / "benchmarks/src/lib/report.ts").read_text(encoding="utf-8")
        embedded = {
            "Bifrost Fifo", "Bifrost Relaxed", "Bifrost KeyedRelaxed", "bifrost-workflow",
            "dbos-default", "dbos-keyed-local", "dbos-keyed-poll10", "dbos-workflow", "dbos-latency",
            "warp-dispatcher-default", "warp-dispatcher-prefetch-default", "warp-dispatcher-prefetch-w10",
            "tickerq-default", "tickerq-live", "tickerq-latency",
            "hangfire-default", "hangfire-w32", "hangfire-latency",
        }
        server = {
            "bifrost-server", "bifrost-server-keyed", "bifrost-server-workflow",
            "restate-default", "restate-go-default", "restate-keyed-rules", "restate-go-keyed-rules",
            "restate-go-workflow", "restate-latency", "restate-go-latency",
            "inngest-live", "inngest-workflow", "inngest-latency",
        }
        groups = re.findall(r"arms:\s*\[([^\]]+)\]", report_ts)
        self.assertGreaterEqual(len(groups), 6)
        for block in groups:
            arms = set(re.findall(r"'([^']+)'", block))
            unknown = arms - (embedded | server)
            self.assertFalse(unknown, f"Unclassified benchmark arm(s) in report.ts: {sorted(unknown)}")
            self.assertFalse(arms & embedded and arms & server, f"Comparison group mixes embedded and HTTP/2 server arms: {sorted(arms)}")

    def test_all_workflow_engines_use_live_submission(self):
        restate_src = (self.HERE / "ExternalSchedulersBench/RestateBenchRunner.cs").read_text(encoding="utf-8")
        self.assertIn('mode.EndsWith("-workflow", StringComparison.Ordinal)', restate_src)
        self.assertRegex(restate_src, r'isLiveSend\s*=\s*mode\s*==\s*"restate-live-send"\s*\|\|\s*mode\.EndsWith\("-workflow"')
        dbos_src = (self.HERE / "DbosBench/main.go").read_text(encoding="utf-8")
        self.assertIn('liveWorkflow := mode == "dbos-workflow"', dbos_src)
        self.assertIn('live workflow submit', dbos_src)
        inngest_src = (self.HERE / "InngestBench/bench.mjs").read_text(encoding="utf-8")
        self.assertIn("client.send(", inngest_src)

    def test_postgres_runners_support_pg18_plus_wal_sync(self):
        for rel in (
            "BifrostBench/Program.cs",
            "BifrostWorkflowBench/Program.cs",
            "BifrostServerBench/Program.cs",
            "ExternalSchedulersBench/Program.cs",
            "DbosBench/main.go",
            "compare.py",
        ):
            text = (self.HERE / rel).read_text(encoding="utf-8")
            self.assertIn("pg_stat_io", text, f"{rel} must fall back to pg_stat_io on PostgreSQL 18+")

    def test_postgres_runners_disable_pg_stat_statements_on_harness(self):
        for rel in (
            "BifrostBench/Program.cs",
            "BifrostBench/Latency.cs",
            "BifrostWorkflowBench/Program.cs",
            "BifrostServerBench/Program.cs",
            "ExternalSchedulersBench/Program.cs",
            "DbosBench/main.go",
        ):
            text = (self.HERE / rel).read_text(encoding="utf-8")
            self.assertIn(
                "pg_stat_statements.track",
                text,
                f"{rel} must disable pg_stat_statements.track on harness connections so PG 18+ comment stripping does not leak harness queries",
            )

    def test_suite_a_runners_implement_barrier_probe_and_all_workloads(self):
        checks = {
            "BifrostWorkflowBench/Program.cs": ("--barrier-probe-suite-a", "RunBarrierProbeAsync"),
            "BifrostWorkflowBench/SuiteARunner.cs": ("fork4", "branch-loop", "saga-0", "saga-retry", "saga-compensate"),
            "BifrostServerBench/Program.cs": ("suite-a-barrier-probe", "RunBarrierProbeAsync"),
            "BifrostServerBench/SuiteAServer.cs": ("fork4", "branch-loop", "saga-0", "saga-retry", "saga-compensate"),
            "DbosBench/suite_a.go": ("runSuiteABarrierProbe", "dbos-wf-fork4", "dbos-wf-branch-loop", "dbos-wf-saga-0", "dbos-wf-saga-retry", "dbos-wf-saga-compensate"),
            "RestateGoBench/suite_a.go": ("SuiteABarrierProbe", "Fork4", "BranchLoop", "Saga"),
            "InngestBench/bench.mjs": ("checkpointing: false", "suite-a-barrier-probe", "inngest-wf-fork4", "inngest-wf-branch-loop", "inngest-wf-saga-0", "inngest-wf-saga-retry", "inngest-wf-saga-compensate"),
        }
        for rel, tokens in checks.items():
            text = (self.HERE / rel).read_text(encoding="utf-8")
            for token in tokens:
                self.assertIn(token, text, f"{rel} must implement Suite A contract token {token!r}")

    def test_suite_schema_topology_buckets_and_fail_closed_validation(self):
        import ab
        import suite_schema

        self.assertEqual(suite_schema.topology_bucket_for("bifrost-wf-fork4"), suite_schema.TOPOLOGY_EMBEDDED)
        self.assertEqual(suite_schema.topology_bucket_for("dbos-wf-saga-compensate"), suite_schema.TOPOLOGY_EMBEDDED)
        self.assertEqual(suite_schema.topology_bucket_for("bifrost-server-wf-fork4"), suite_schema.TOPOLOGY_HTTP2_SERVER)
        self.assertEqual(suite_schema.topology_bucket_for("restate-go-wf-branch-loop"), suite_schema.TOPOLOGY_HTTP2_SERVER)
        self.assertEqual(suite_schema.topology_bucket_for("inngest-wf-saga-retry"), suite_schema.TOPOLOGY_EVENT_BROKER)
        self.assertEqual(suite_schema.topology_bucket_for("bifrost-multicell-r14"), suite_schema.TOPOLOGY_MULTI_CELL)
        with self.assertRaises(ValueError):
            suite_schema.topology_bucket_for("mystery-engine-fork4")

        self.assertEqual(compare.parse_suites("baseline"), {"baseline"})
        self.assertEqual(compare.parse_suites("suite-a"), {"suite-a"})
        self.assertEqual(compare.parse_suites("all"), {"baseline", "suite-a", "suite-b", "suite-c", "suite-d"})
        with self.assertRaises(ValueError):
            compare.parse_suites("unknown-suite")

        preset_cells = ab.parse_cells("suite-a")
        self.assertEqual(len(preset_cells), len(ab.SUITE_A_CELLS))
        self.assertEqual(preset_cells[0].args, ["--mode", "fork4", "64"])

        with TemporaryDirectory() as tmp:
            out = Path(tmp)
            raw_rows = [
                {
                    "engine": "Bifrost.Durable (embedded)",
                    "mode": "bifrost-wf-fork4",
                    "jobs": "64",
                    "drain_per_s": "120.0",
                    "commits_per_job": "6.0",
                    "stmts_per_job": "12.0",
                    "wal_b_per_job": "4096.0",
                    "db_ms_per_job": "1.5",
                },
                {
                    "engine": "Bifrost.Server (HTTP/2)",
                    "mode": "bifrost-server-wf-saga-compensate",
                    "jobs": "64",
                    "drain_per_s": "80.0",
                    "commits_per_job": "5.0",
                    "stmts_per_job": "10.0",
                    "wal_b_per_job": "3500.0",
                    "db_ms_per_job": "2.0",
                },
            ]
            preflight = {
                "passed": True,
                "arms": {
                    "bifrost-wf-fork4": {"step_barrier_verified": True},
                    "bifrost-server-wf-saga-compensate": {"step_barrier_verified": True},
                },
            }
            summary = suite_schema.write_suite_summary_csv(out / "suite-summary.csv", raw_rows, "19", preflight)
            self.assertEqual(len(summary), 2)
            self.assertEqual(qualify.check_suite_summary(out), 2)
            suite_schema.validate_suite_rows(summary)
            embedded_row = next(r for r in summary if r["arm"] == "bifrost-wf-fork4")
            with self.assertRaisesRegex(ValueError, "durability barrier"):
                suite_schema.validate_suite_rows([{**embedded_row, "barrier_verified": "false"}])
            with self.assertRaisesRegex(ValueError, "deterministic census"):
                suite_schema.validate_suite_rows([{**embedded_row, "census_verified": "false"}])
            with self.assertRaisesRegex(ValueError, "Mismatched topology_bucket"):
                suite_schema.validate_suite_rows([{**embedded_row, "topology_bucket": suite_schema.TOPOLOGY_HTTP2_SERVER}])

    def test_suite_b_parsing_presets_and_u1_isolation(self) -> None:
        import ab  # noqa: PLC0415
        import suite_schema  # noqa: PLC0415

        self.assertEqual(compare.parse_suites("suite-b"), {"suite-b"})
        self.assertIn("suite-b", compare.parse_suites("all"))
        self.assertEqual(suite_schema.topology_bucket_for("bifrost-wolverine-tx-admit-emit"), suite_schema.TOPOLOGY_EMBEDDED)
        self.assertEqual(suite_schema.topology_bucket_for("bifrost-wf-sleep-timers"), suite_schema.TOPOLOGY_EMBEDDED)
        self.assertEqual(suite_schema.topology_bucket_for("bifrost-server-wf-signal-late"), suite_schema.TOPOLOGY_HTTP2_SERVER)
        self.assertEqual(suite_schema.topology_bucket_for("restate-go-wf-signal-late"), suite_schema.TOPOLOGY_HTTP2_SERVER)
        self.assertEqual(suite_schema.topology_bucket_for("inngest-wf-sleep-timers"), suite_schema.TOPOLOGY_EVENT_BROKER)
        self.assertEqual(suite_schema.workload_from_arm("bifrost-wolverine-tx-admit-emit"), "tx-admit-emit")
        self.assertEqual(suite_schema.workload_from_arm("bifrost-wf-approval"), "approval")
        self.assertEqual(suite_schema.SUITE_CODE_FOR_WORKLOAD["sleep-timers"], "B1")
        self.assertEqual(suite_schema.SUITE_CODE_FOR_WORKLOAD["signal-late"], "B2")
        self.assertEqual(suite_schema.SUITE_CODE_FOR_WORKLOAD["tx-admit-emit"], "B3")
        # U-1 invariant: core BifrostWorkflowBench must NOT reference Wolverine or Marten.
        core_csproj = (compare.HERE / "BifrostWorkflowBench/BifrostWorkflowBench.csproj").read_text(encoding="utf-8")
        self.assertNotIn("Wolverine", core_csproj)
        self.assertNotIn("Marten", core_csproj)
        # Opt-in Wolverine bench project exists separately.
        wlv_csproj = (compare.HERE / "BifrostWolverineBench/BifrostWolverineBench.csproj").read_text(encoding="utf-8")
        self.assertIn("Bifrost.Durable.Wolverine", wlv_csproj)
        # Static parity check: every Suite B runner implements barrier probes and rollback/orphan assertions.
        suite_b_sources = {
            "BifrostWorkflowBench/SuiteBRunner.cs": ("sleep-timers", "signal-late", "signal-early", "approval", "tx-admit-emit"),
            "BifrostWolverineBench/Program.cs": ("--barrier-probe-suite-b", "WolverineTerminalOutboxEmitter", "RollbackAsync"),
            "BifrostServerBench/SuiteBServer.cs": ("sleep-timers", "signal-late", "signal-early", "tx-admit-emit"),
            "DbosBench/suite_b.go": ("dbos-wf-sleep-timers", "dbos-wf-signal-late", "dbos-wf-signal-early", "dbos-wf-tx-admit-emit"),
            "RestateGoBench/suite_b.go": ("SleepTimer", "SignalAwakeable", "SuiteBBarrierProbe"),
            "InngestBench/bench.mjs": ("suite-b-barrier-probe", "inngest-wf-sleep-timers", "inngest-wf-signal-late"),
        }
        for rel, tokens in suite_b_sources.items():
            src = (compare.HERE / rel).read_text(encoding="utf-8")
            for tok in tokens:
                self.assertIn(tok, src, f"{rel} missing required Suite B token {tok!r}")
        # ab.py Suite B preset & selectors parse cleanly.
        self.assertIn("suite-b", ab.CELL_PRESETS)
        cells = ab.parse_cells("suite-b")
        self.assertTrue(any(c.label == "emb-sleep-timers:64" for c in cells))
        self.assertTrue(any(c.label == "srv-tx-admit-emit:64" for c in cells))

    def test_suite_c_parsing_matrix_schema_and_static_parity(self) -> None:
        import ab  # noqa: PLC0415
        import suite_schema  # noqa: PLC0415

        self.assertEqual(compare.parse_suites("suite-c"), {"suite-c"})
        self.assertIn("suite-c", compare.parse_suites("all"))
        self.assertEqual(suite_schema.topology_bucket_for("bifrost-c1-per-tenant-noisy-neighbor"), suite_schema.TOPOLOGY_EMBEDDED)
        self.assertEqual(suite_schema.topology_bucket_for("bifrost-c3-sigkill-recovery-mixed-ops-crash"), suite_schema.TOPOLOGY_EMBEDDED)
        self.assertEqual(suite_schema.topology_bucket_for("dbos-c1-partitioned-noisy-neighbor"), suite_schema.TOPOLOGY_EMBEDDED)
        self.assertEqual(suite_schema.topology_bucket_for("bifrost-server-c1-keyed-noisy-neighbor"), suite_schema.TOPOLOGY_HTTP2_SERVER)
        self.assertEqual(suite_schema.topology_bucket_for("restate-go-c1-keyed-noisy-neighbor"), suite_schema.TOPOLOGY_HTTP2_SERVER)
        self.assertEqual(suite_schema.topology_bucket_for("inngest-wf-payload-io-matrix"), suite_schema.TOPOLOGY_EVENT_BROKER)
        self.assertEqual(suite_schema.workload_from_arm("bifrost-c1-per-tenant-noisy-neighbor"), "noisy-neighbor")
        self.assertEqual(suite_schema.workload_from_arm("bifrost-wf-payload-io-matrix"), "payload-io-matrix")
        self.assertEqual(suite_schema.workload_from_arm("bifrost-c3-bloat-search-mixed-ops-crash"), "mixed-ops-crash")
        self.assertEqual(suite_schema.SUITE_CODE_FOR_WORKLOAD["noisy-neighbor"], "C1")
        self.assertEqual(suite_schema.SUITE_CODE_FOR_WORKLOAD["payload-io-matrix"], "C2")
        self.assertEqual(suite_schema.SUITE_CODE_FOR_WORKLOAD["mixed-ops-crash"], "C3")

        # C2 matrix cells with distinct (payload_bytes, handler_delay_ms) must stay distinct in suite-summary.csv.
        with TemporaryDirectory() as tmp:
            out = Path(tmp)
            raw_rows = [
                {
                    "engine": "Bifrost.Durable (embedded)",
                    "mode": "bifrost-wf-payload-io-matrix",
                    "jobs": "32",
                    "payload_bytes": "64",
                    "handler_delay_ms": "0",
                    "drain_per_s": "150.0",
                },
                {
                    "engine": "Bifrost.Durable (embedded)",
                    "mode": "bifrost-wf-payload-io-matrix",
                    "jobs": "32",
                    "payload_bytes": "32768",
                    "handler_delay_ms": "50",
                    "drain_per_s": "40.0",
                },
                {
                    "engine": "Bifrost.Durable (embedded)",
                    "mode": "bifrost-c1-per-tenant-noisy-neighbor",
                    "jobs": "1200",
                    "payload_bytes": "64",
                    "handler_delay_ms": "2",
                    "drain_per_s": "200.0",
                    "quiet_tenant_p99_ms": "12.500",
                },
                {
                    "engine": "Bifrost.Durable (embedded)",
                    "mode": "bifrost-c3-sigkill-recovery-mixed-ops-crash",
                    "jobs": "32",
                    "payload_bytes": "64",
                    "handler_delay_ms": "0",
                    "drain_per_s": "15.0",
                    "recovery_takeover_ms": "1250.0",
                },
            ]
            preflight = {
                "passed": True,
                "arms": {
                    "bifrost-wf-payload-io-matrix": {"step_barrier_verified": True},
                    "bifrost-c1-per-tenant-noisy-neighbor": {"step_barrier_verified": True},
                    "bifrost-c3-sigkill-recovery-mixed-ops-crash": {"step_barrier_verified": True},
                },
            }
            summary = suite_schema.write_suite_summary_csv(out / "suite-summary.csv", raw_rows, "19", preflight)
            self.assertEqual(len(summary), 4)
            self.assertEqual(qualify.check_suite_summary(out), 4)
            c2_rows = [r for r in summary if r["workload"] == "payload-io-matrix"]
            self.assertEqual({(r["payload_bytes"], r["handler_delay_ms"]) for r in c2_rows}, {("64", "0"), ("32768", "50")})
            c1_row = next(r for r in summary if r["workload"] == "noisy-neighbor")
            self.assertEqual(c1_row["quiet_tenant_p99_ms"], "12.500")
            c3_row = next(r for r in summary if r["workload"] == "mixed-ops-crash")
            self.assertEqual(c3_row["recovery_takeover_ms"], "1250.0")

        # Static parity check: every Suite C runner implements barrier probes and C1/C2/C3 contracts.
        suite_c_sources = {
            "BifrostWorkflowBench/SuiteCRunner.cs": (
                "bifrost-c1-fifo-noisy-neighbor",
                "bifrost-c1-per-tenant-noisy-neighbor",
                "bifrost-wf-payload-io-matrix",
                "bifrost-c3-bloat-search-mixed-ops-crash",
                "bifrost-c3-schedules-mixed-ops-crash",
                "bifrost-c3-sigkill-recovery-mixed-ops-crash",
                "Seq Scan",
                "Process.Start",
            ),
            "BifrostServerBench/SuiteCServer.cs": (
                "bifrost-server-c1-keyed-noisy-neighbor",
                "bifrost-server-wf-payload-io-matrix",
            ),
            "DbosBench/suite_c.go": (
                "runSuiteCBarrierProbe",
                "dbos-c1-partitioned-noisy-neighbor",
                "dbos-wf-payload-io-matrix",
            ),
            "RestateGoBench/suite_c.go": (
                "C1TenantObject",
                "C2PayloadIo",
                "SuiteCBarrierProbe",
            ),
            "ExternalSchedulersBench/RestateBenchRunner.cs": (
                "restate-go-c1-keyed-noisy-neighbor",
                "restate-go-wf-payload-io-matrix",
                "SuiteCBarrierProbe",
            ),
            "InngestBench/bench.mjs": (
                "suite-c-barrier-probe",
                "inngest-wf-payload-io-matrix",
            ),
        }
        for rel, tokens in suite_c_sources.items():
            src = (compare.HERE / rel).read_text(encoding="utf-8")
            for tok in tokens:
                self.assertIn(tok, src, f"{rel} missing required Suite C token {tok!r}")

        # ab.py Suite C preset & selectors parse cleanly.
        self.assertIn("suite-c", ab.CELL_PRESETS)
        cells = ab.parse_cells("suite-c")
        self.assertTrue(any(c.label == "emb-noisy-neighbor:64" for c in cells))
        self.assertTrue(any(c.label == "emb-mixed-ops-crash:64" for c in cells))
        self.assertTrue(any(c.label == "srv-payload-io-matrix:64" for c in cells))

    def test_suite_d_parsing_multicell_and_site_topology_buckets(self) -> None:
        import ab  # noqa: PLC0415
        import suite_schema  # noqa: PLC0415

        self.assertEqual(compare.parse_suites("suite-d"), {"suite-d"})
        self.assertIn("suite-d", compare.parse_suites("all"))
        self.assertEqual(suite_schema.topology_bucket_for("bifrost-d1-agent-streaming-agents-memo"), suite_schema.TOPOLOGY_EMBEDDED)
        self.assertEqual(suite_schema.topology_bucket_for("bifrost-d2-ontology-hybrid-ontology-guardrails"), suite_schema.TOPOLOGY_EMBEDDED)
        self.assertEqual(suite_schema.topology_bucket_for("bifrost-multicell-forward-reply-multicell-r14"), suite_schema.TOPOLOGY_MULTI_CELL)
        self.assertEqual(suite_schema.topology_bucket_for("bifrost-multicell-escrow-borrow-multicell-r14"), suite_schema.TOPOLOGY_MULTI_CELL)
        self.assertEqual(suite_schema.topology_bucket_for("bifrost-multicell-bucket-cutover-multicell-r14"), suite_schema.TOPOLOGY_MULTI_CELL)
        self.assertEqual(suite_schema.workload_from_arm("bifrost-d1-step-memo-replay-agents-memo"), "agents-memo")
        self.assertEqual(suite_schema.workload_from_arm("bifrost-d2-guardrails-ledgers-ontology-guardrails"), "ontology-guardrails")
        self.assertEqual(suite_schema.workload_from_arm("bifrost-multicell-bucket-cutover-multicell-r14"), "multicell-r14")
        self.assertEqual(suite_schema.SUITE_CODE_FOR_WORKLOAD["agents-memo"], "D1")
        self.assertEqual(suite_schema.SUITE_CODE_FOR_WORKLOAD["ontology-guardrails"], "D2")
        self.assertEqual(suite_schema.SUITE_CODE_FOR_WORKLOAD["multicell-r14"], "D3")

        # U-1 invariant: BifrostSubsystemsBench must NOT reference Wolverine or Marten.
        sub_csproj = (compare.HERE / "BifrostSubsystemsBench/BifrostSubsystemsBench.csproj").read_text(encoding="utf-8")
        self.assertNotIn("Wolverine", sub_csproj)
        self.assertNotIn("Marten", sub_csproj)

        # Static parity check: Suite D runner enforces PG 16-19 WAL sync fallback, pg_stat_statements.track=none,
        # zero steady-state logging, and all D1/D2/D3 arms.
        suite_d_sources = {
            "BifrostSubsystemsBench/Program.cs": (
                "--barrier-probe-suite-d",
                "pg_stat_statements.track=none",
                "pg_stat_io",
            ),
            "BifrostSubsystemsBench/SuiteD1AgentsMemo.cs": (
                "AgentStepBuilder",
                "PostgresAttemptStepMemoizer",
                "bifrost-d1-agent-streaming-agents-memo",
                "bifrost-d1-step-memo-write-agents-memo",
                "bifrost-d1-step-memo-replay-agents-memo",
            ),
            "BifrostSubsystemsBench/SuiteD2OntologyGuardrails.cs": (
                "PgVectorObjectSetProvider",
                "PgVectorIndexType.Hnsw",
                "RankFusion.Reciprocal",
                "ContextualAgentSelector",
                "TaskLedger",
                "ProgressLedger",
            ),
            "BifrostSubsystemsBench/SuiteD3MultiCellR14.cs": (
                "BENCH_HTTP2_MAX_STREAMS",
                "ClearProviders",
                "IntentStatus.Superseded",
                "bifrost-multicell-forward-reply-multicell-r14",
                "bifrost-multicell-escrow-borrow-multicell-r14",
                "bifrost-multicell-bucket-cutover-multicell-r14",
            ),
        }
        for rel, tokens in suite_d_sources.items():
            src = (compare.HERE / rel).read_text(encoding="utf-8")
            for tok in tokens:
                self.assertIn(tok, src, f"{rel} missing required Suite D token {tok!r}")

        # ab.py Suite D preset & sub-* selectors parse cleanly.
        self.assertIn("suite-d", ab.CELL_PRESETS)
        cells = ab.parse_cells("suite-d")
        self.assertTrue(any(c.label == "sub-agents-memo:32" for c in cells))
        self.assertTrue(any(c.label == "sub-ontology-guardrails:32" for c in cells))
        self.assertTrue(any(c.label == "sub-multicell-r14:32" for c in cells))

        # U-20 site guard: benchmarks/src/lib/suites.ts must enforce fail-closed verification and all 4 topology buckets.
        suites_ts = (compare.ROOT / "benchmarks/src/lib/suites.ts").read_text(encoding="utf-8")
        for token in (
            "embedded-in-process",
            "http2-server",
            "event-driven-broker",
            "multi-cell-distributed",
            "barrier_verified !== 'true'",
            "census_verified !== 'true'",
        ):
            self.assertIn(token, suites_ts, f"benchmarks/src/lib/suites.ts missing U-20 guard {token!r}")


if __name__ == "__main__":
    unittest.main()
