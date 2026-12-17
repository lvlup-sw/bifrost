"""Reconstruct the frozen pre-run catalogues without storing three more full copies."""
import csv
import io
from pathlib import Path

RESEARCH = Path(__file__).resolve().parents[2] / "docs/research"
CURRENT = RESEARCH / "2026-12-17-consumer-needs.csv"
HISTORY = RESEARCH / "2026-12-17-prior-ratings.csv"
STAGES = ("P1", "P2", "Follow-up")


def before(stage):
    with CURRENT.open(encoding="utf-8", newline="") as source:
        rows = list(csv.DictReader(source))
    by_id = {row["ID"]: row for row in rows}
    if len(rows) != 500 or len(by_id) != 500:
        raise ValueError("Expected 500 distinct consumer IDs")
    with HISTORY.open(encoding="utf-8", newline="") as source:
        changes = list(csv.DictReader(source))
    seen = set()
    for change in reversed(changes):
        label = change.pop("Before")
        key = change.pop("ID")
        if key not in by_id or (label, key) in seen:
            raise ValueError(f"Unknown or duplicate rating for {key} before {label}")
        seen.add((label, key))
        if STAGES.index(label) >= STAGES.index(stage):
            by_id[key].update(change)
    return rows


def encoded(rows):
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return output.getvalue().encode("utf-8")
