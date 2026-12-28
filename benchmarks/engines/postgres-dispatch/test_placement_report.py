"""The comparison rejects missing trials and keeps the pilot's unit of replication."""
import unittest

import placement_report
import suspension


def screen():
    cells = []
    for block, order in enumerate(("ABBA", "BAAB")):
        for arm in order:
            cells.append(dict(block=block, arm=arm, runs=2, durations=[2, 3], p99=3,
                              confirmed=2, checkpoints=8, retries=0, decisionFailures=0, queued=0, slots=0,
                              throughput=100, storeMs=1, clientMs=1))
    return {"verifiedStoreCpus": [0], "storeCpu": "isolated-cgroup",
            "settings": dict(smoke=False, blocks=2, arms=["A", "B"], runs=2), "cells": cells}


class PlacementReportTests(unittest.TestCase):
    def test_cpu_includes_the_store_and_a_regression_in_either_arm_counts(self):
        data = screen()
        for cell in data["cells"]:
            if cell["arm"] == "B":
                cell.update(storeMs=2, throughput=95)
        summary = placement_report.summarize(data, "A")
        self.assertEqual(16, summary["completed"])
        result = summary["comparisons"]["B"]
        self.assertEqual(1.5, result["cpu"]["low95"])
        self.assertEqual("outside-screen-budget", result["cpu"]["verdict"])
        self.assertEqual("outside-screen-budget", result["throughput"]["verdict"])
        self.assertEqual("within-screen-budget", result["p99"]["verdict"])

    def test_each_mirrored_block_uses_the_ratio_of_its_medians(self):
        data = screen()
        for i in (0, 5):
            data["cells"][i]["clientMs"] = 3
        metrics = placement_report.summarize(data, "A")["comparisons"]["B"]
        self.assertEqual(.5, metrics["clientMs"]["ratio"])
        self.assertEqual(1, metrics["storeMs"]["ratio"])
        self.assertAlmostEqual(2 / 3, metrics["cpu"]["ratio"])

    def test_shared_cpu_counters_cannot_pass_as_database_cpu(self):
        data = screen()
        del data["storeCpu"]
        with self.assertRaises(ValueError):
            placement_report.summarize(data, "A")
        data["storeCpu"] = "linux-processes-100hz"
        for cell in data["cells"]:
            cell.update(storeTicks=[123, 125], storeMs=10)
        placement_report.summarize(data, "A")
        data["cells"][0]["storeMs"] += 1
        with self.assertRaises(ValueError):
            placement_report.summarize(data, "A")

    def test_control_noise_prevents_qualification(self):
        data = screen()
        data["cells"][0].update(p99=6, durations=[6, 2])
        result = placement_report.summarize(data, "A")["comparisons"]["B"]
        self.assertEqual("inconclusive-variance", result["p99"]["verdict"])
        self.assertLess(result["p99"]["low95"], result["p99"]["high95"])

    def test_replacing_a_slow_tail_without_changing_the_census_is_rejected(self):
        data = screen()
        data["cells"][1]["p99"] = 2
        with self.assertRaisesRegex(ValueError, "Tail latency"):
            placement_report.summarize(data, "A")

    def test_terminal_failures_replays_and_backlogs_cannot_improve_the_result(self):
        for name in ("confirmed", "checkpoints", "retries", "decisionFailures", "queued", "slots"):
            data = screen()
            data["cells"][1][name] = 1
            with self.assertRaisesRegex(ValueError, "outcome"):
                placement_report.summarize(data, "A")

    def test_malformed_and_incomplete_sessions_are_rejected(self):
        for mutate in (lambda x: x.pop(), lambda x: x[0].update(arm="B"),
                       lambda x: x[0].update(durations=[2]), lambda x: x[0].update(storeMs=None),
                       lambda x: x[0].update(throughput=float("nan"))):
            data = screen()
            mutate(data["cells"])
            with self.assertRaises(ValueError):
                placement_report.summarize(data, "A")


class ProjectionCostTests(unittest.TestCase):
    def test_projections_use_whole_mirrored_blocks(self):
        windows = {op + "_" + arm: [{"median_us": value, "wal_bytes_per_call": value} for value in times]
                   for op in ("read", "write")
                   for arm, times in (("direct", [1, 3, 5, 3]), ("projected", [7, 1, 4, 12]))}
        result = suspension.projection_costs(windows, 2)
        for item in result.values():
            self.assertEqual(item["ratio"], 2)
            self.assertEqual(item["ci95"], (2, 2))
        windows["read_direct"].pop()
        with self.assertRaisesRegex(ValueError, "Incomplete projection"):
            suspension.projection_costs(windows, 2)
        windows["read_direct"].append({"median_us": float("nan")})
        with self.assertRaisesRegex(ValueError, "Invalid projection"):
            suspension.projection_costs(windows, 2)
