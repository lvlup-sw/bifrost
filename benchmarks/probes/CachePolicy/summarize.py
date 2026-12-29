"""Validate one run and publish medians. Pass the directory with the three raw CSVs."""

import csv
import sys
from collections import defaultdict
from pathlib import Path
from statistics import median

KEYS = ("site", "policy", "capacity", "working_set", "case", "threads")
METRICS = {
    "hit_pct": ("hits", median),
    "wall_ns_per_op": ("wall_ns", median),
    "worker_ns_per_op": ("worker_ns", median),
    "bytes_per_op": ("allocated_bytes", median),
    "loads_per_trial": ("loads", median),
    "min_worker_ns_per_op": ("worker_ns", min),
    "max_worker_ns_per_op": ("worker_ns", max),
}


def sample(row, field):
    if field == "loads":
        return int(row[field])
    scale = 100 if field == "hits" else 1
    return scale * int(row[field]) / int(row["operations"])


def summarize(directory, name, trials, expected):
    groups = defaultdict(list)
    with (directory / f"{name}.csv").open(newline="") as source:
        for row in csv.DictReader(source):
            key = tuple(row[column] for column in KEYS)
            count = int(row["operations"])
            if row["hits"]:
                hits = int(row["hits"])
                if not 0 <= hits <= count:
                    raise ValueError(row)
                if row["case"] == "hit" and hits != count:
                    raise ValueError(row)
                if row["case"] in ("miss", "fill", "expired") and hits:
                    raise ValueError(row)
            groups[key].append(row)

    if len(groups) != expected:
        raise ValueError(f"Expected {expected} {name} groups, got {len(groups)}")
    with (directory / f"{name}-summary.csv").open("w", newline="") as output:
        writer = csv.writer(output, lineterminator="\n")
        writer.writerow([*KEYS, *METRICS])
        for key, group in groups.items():
            if sorted(int(row["trial"]) for row in group) != list(range(1, trials + 1)):
                raise ValueError(f"Incomplete or duplicated trials for {key}")
            values = []
            for field, aggregate in METRICS.values():
                if group[0][field]:
                    values.append(round(aggregate(sample(row, field) for row in group), 3))
                else:
                    values.append("")
            writer.writerow([*key, *values])
    print(f"{name} checked {len(groups) * trials} observations")


def main(directory):
    with (directory / "timing.csv").open(newline="") as source:
        counts = {int(row["threads"]) for row in csv.DictReader(source)}
    if counts not in ({1, 4}, {1, 4, 16}):
        raise ValueError(f"Unexpected worker counts {counts}")
    summarize(directory, "traces", 3, 26 * 9)
    summarize(directory, "timing", 7, 27 * (1 + 3 * len(counts)))
    summarize(directory, "scheduler", 7, 3 * (1 + 3 * len(counts)))
    summarize(directory, "extras", 7, 6 + 6 * len(counts))


if __name__ == "__main__":
    main(Path(sys.argv[1]))
