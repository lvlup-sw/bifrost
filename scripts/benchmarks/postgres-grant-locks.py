"""Summarize PostgreSQL 16 JSON statement logs for a single dispatch benchmark per database."""
import csv
import json
import re
import sys
from pathlib import Path
from collections import defaultdict
from datetime import datetime
from math import ceil
from statistics import mean

statement = re.compile(r"duration: [\d.]+ ms\s+(?:statement|execute [^:]+):\s*(.*)", re.S)
transactions = {}
samples = defaultdict(list)
for line in sys.stdin:
    event = json.loads(line)
    if event.get("application_name") != "bifrost-dispatch-client":
        continue
    match = statement.fullmatch(event["message"].strip())
    if not match:
        continue
    sql = " ".join(match.group(1).split())
    session = event["session_id"]
    if sql.startswith("BEGIN"):
        transactions[session] = {}
        continue
    tx = transactions.get(session)
    if tx is None:
        continue
    at = datetime.fromisoformat(event["timestamp"].replace(" UTC", "+00:00"))
    if sql.startswith("SELECT generation FROM strategos_allocation.generation") and "FOR UPDATE" in sql:
        tx.setdefault("generation", at)
    elif sql.startswith("SELECT pool FROM strategos_allocation.pool") and "FOR UPDATE" in sql:
        tx.setdefault("pool", at)
    elif sql.startswith("SELECT last_workflow_position") and "FOR UPDATE" in sql:
        tx.update(phase="admission", pool=at)
    elif "FOR UPDATE OF g, p SKIP LOCKED" in sql:
        tx["try_generation"] = at
    elif sql.startswith("SELECT count(*) <"):
        tx["phase"] = "admission"
        if "try_generation" in tx:
            # Only a successful fence acquisition reaches the capacity check in this workload.
            tx["generation"] = tx["try_generation"]
    elif sql.startswith("WITH timing AS MATERIALIZED") and "attempt_event" in sql and "eligible AS MATERIALIZED" in sql:
        tx["phase"] = "finish"
    elif sql == "COMMIT":
        if "phase" in tx:
            for lock in ("pool", "generation"):
                if lock in tx:
                    ms = (at - tx[lock]).total_seconds() * 1000
                    samples[event["dbname"], tx["phase"], lock].append(ms)
        del transactions[session]

# Each profile uses one fresh database. Cross-check the identified transactions against client totals.
if len(sys.argv) == 2:
    directory = Path(sys.argv[1])
    for file in sorted(directory.glob("r[45]c*.csv")):
        with file.open() as stream:
            row, = csv.DictReader(stream)
        jobs = int(row["jobs"])
        attempts = round(float(row["polls_per_grant"]) * jobs)
        database = file.stem
        if len(samples[database, "admission", "pool"]) != attempts or len(samples[database, "finish", "generation"]) != jobs:
            raise ValueError(f"Incomplete transaction log for {database}")
        if not samples[database, "admission", "generation"]:
            raise ValueError(f"Missing admission generation locks for {database}")

writer = csv.writer(sys.stdout, lineterminator="\n")
writer.writerow(("database", "phase", "lock", "acquisitions", "mean_ms", "p95_ms", "sum_ms"))
for (database, phase, lock), times in sorted(samples.items()):
    writer.writerow((database, phase, lock, len(times), f"{mean(times):.3f}",
                     f"{sorted(times)[ceil(.95 * len(times)) - 1]:.3f}", f"{sum(times):.3f}"))
