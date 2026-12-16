"""Grade ten paired trials and emit a Markdown table. Pass a directory of raw JSON files."""

import json
import math
from pathlib import Path
from statistics import median
import sys


def p95(values):
    ordered = sorted(values)
    return ordered[math.ceil(len(ordered) * 0.95) - 1]


def load(prefix, name):
    return json.loads(Path(f"{prefix}-{name}.json").read_text())


def trial(prefix, scale, pair, enabled):
    data = load(prefix, "read" if enabled else "baseline")
    rows = data["samples"]
    if (data["Scale"], data["Pair"], data["enabled"]) != (scale, pair, enabled):
        raise ValueError(f"Mismatched trial {prefix}")
    if (len(rows) != 600 or data["duration"] < 600 or data["completed"] <= 0
            or any(abs(row["At"] - i) > 1 for i, row in enumerate(rows))
            or any((row["Age"] is not None) != enabled for row in rows)
            or not math.isclose(data["throughput"], data["completed"] / data["duration"])):
        raise ValueError(f"Incomplete trial {prefix}")
    return data


def grade(folder):
    passed = True
    for scale in (70, 700):
        losses = []
        print(f"\n### {scale} definitions and {scale // 7 * 1000:,} runs\n")
        print("| Pair | Dispatch/s off → on | Loss | SQL calls off → on | CPU seconds off → on | Warm p95 ms | Poll p95 ms | Age p95 ms |")
        print("| --- | --- | --- | --- | --- | --- | --- | --- |")
        for pair in range(5):
            prefix = folder / f"scale-{scale}-pair-{pair}"
            warm = load(prefix, "search")
            if len(warm) != 160 or not all(load(prefix, f"plan-{i}")[0]["Plan"] for i in range(4)):
                raise ValueError(f"Incomplete search evidence {prefix}")
            off = trial(prefix, scale, pair, False)
            on = trial(prefix, scale, pair, True)
            loss = 100 * (1 - on["throughput"] / off["throughput"])
            losses.append(loss)
            poll = p95(row["Milliseconds"] for row in on["samples"])
            age = p95(row["Age"] for row in on["samples"])
            passed &= max(p95(warm), poll) < 250
            print(f'| {pair} | {off["throughput"]:.2f} → {on["throughput"]:.2f} | {loss:.2f}% '
                  f'| {off["statements"]:,} → {on["statements"]:,} | {off["cpu"]:.2f} → {on["cpu"]:.2f} '
                  f'| {p95(warm):.2f} | {poll:.2f} | {age:.2f} |')
        passed &= median(losses) <= 5
        print(f"\nMedian paired dispatch loss was {median(losses):.2f}%.")
    return passed


if __name__ == "__main__":
    sys.exit(0 if grade(Path(sys.argv[1])) else 1)
