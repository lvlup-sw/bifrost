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
        host = dict(bifrost_commit="abc", finished_utc="today", repeats=5,
                    inngest_modes=",".join(qualify.MODES),
                    rounds=[dict(round=n, order=list(qualify.MODES)) for n in range(1, 6)])
        self.assertEqual(qualify.check_session(host, "abc"), 5)
        with self.assertRaises(ValueError):
            qualify.check_session(host, "old")
        with self.assertRaises(ValueError):
            qualify.check_session(dict(host, inngest_modes="inngest-live"), "abc")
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

    def summary(self, counts, *, arm="bifrost-workflow", windows=None):
        with (self.out / "unified.csv").open("w", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow("family,arm,mode,jobs,drain_s,completed_workflows,inflight,run".split(","))
            for i, count in enumerate(counts):
                writer.writerow(["Bifrost", arm, "workflow", 100, i + 1, count, windows[i] if windows else 128, i + 1])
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


if __name__ == "__main__":
    unittest.main()
