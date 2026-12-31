# Verify the P0, P1 and P2 consumer needs

The [catalogue](../../docs/research/2026-12-17-consumer-needs.md) contains the latest assessment of each account. The verifier restores earlier ratings from [the changes](../../docs/research/2026-12-17-prior-ratings.csv) in reverse order. Fresh runs need no archived data.

## P1 acceptance

Use a clean checkout of the runtime under test. The [plan](../../docs/plans/2026-12-15-stack-587-p1.md) links each consumer to a named test. The [manifest](p1.csv) records the project and exact variants. The [scope table](p1-scope.csv) describes the boundary of each claim. Keep the P0 assessment immutable. Build the new 500-row report from passing tests.

## Infrastructure

Use disposable infrastructure on Linux. Provide separate workload and recovery PostgreSQL clusters, a local RabbitMQ broker, Podman with its Compose provider, the .NET SDK and Python. The tests create databases, terminate their own database sessions, start local processes, inject failures and exercise broker delivery. Never use a shared production connection. The PostgreSQL role needs database creation rights and the workload server needs `pg_stat_statements` preloaded. Configure the following locally.

- `BIFROST_ALLOCATION_TEST_CONN` is the workload Npgsql connection string.
- `BIFROST_RECOVERY_CONTROL_TEST_CONN` must point to an independent PostgreSQL cluster.
- `BIFROST_RABBITMQ_TEST_URI` selects the disposable AMQP broker.
- `BIFROST_P1_PROBES=1` enables isolated timings and container fixtures in direct TUnit runs. The verifier sets this flag. Skips fail verification.

## Collect long measurements

Set `control` to a clean checkout of [a45368c4](https://github.com/lvlup-sw/bifrost/commit/a45368c4682d205726dcb38779f5c51992fe96ee). Set `out` to an empty absolute directory outside both checkouts. Run the commands from the candidate repository root. Choose disjoint worker and database CPUs available on the host. The commands below reuse CPUs sequentially.

```sh
bench=benchmarks/engines/postgres-dispatch
for id in 127 140 415; do
    python3 "$bench/short_jobs.py" "$control" "$out/$id" --case "$id" \
      --store-cpus 0,1 --worker-cpus 2,3 || exit 1
done
python3 "$bench/idle.py" "$out/idle" --cpus 0 1 2,3 4,5
export BIFROST_COST_127="$out/127"
export BIFROST_COST_140="$out/140"
export BIFROST_SHORT_JOB_RESULTS="$out/415"
export BIFROST_IDLE="$out/idle"
```

The control and candidate run identical instrumentation. Each comparison has six pairs in alternating orders. Keep raw samples with their hashes and preserve failures. A screening run never earns execution credit. After clock discontinuity, use a new output directory. For the endurance and idle studies, `--resume PREVIOUS_DIRECTORY` can reuse complete pairs with their frozen binaries. Repeat interrupted short-job studies in full.

## Verify and report

```sh
python3 verification/consumer-needs/verify.py --p1 "$out/matrix"
python3 verification/consumer-needs/ledger.py "$out/report" "$(git rev-parse HEAD)" "$out/matrix"
```

For independent jobs, add `--ids 75,76` or another comma-separated subset to the verifier. Pass each resulting directory to the ledger command. Do not run two jobs against the same build outputs or time competing work on the same resources. The ledger checks the revision, unique case assignment, exact TRX variants, outcomes and hashes of the paired reports. Keep artifact directories beside the report directory. Use `--partial` only for interim reports. Missing cases then remain unverified with their previous fit. A passing case is evidence for the scope in its row. Check first failures, repeated trials, deployment assumptions and any remaining differences with the original request before publishing.

Use [the operations commands](https://github.com/lvlup-sw/bifrost/blob/07a9c9982d63350d1c7085e4cbf26463e776f612/docs/research/2026-12-15-stack-579-p0-results.md#reproduce-the-acceptance-run) to check P0 separately. The [engine comparison](../../benchmarks/engines/postgres-dispatch/README.md#inngest) is independent of both acceptance matrices. Select all three Inngest modes on the same invocation as the existing engines to include live, workflow and paced measurements.

Add `--portable` to the ledger command for a shareable directory. This copies the paired JSON reports and an XML extract of the test outcomes, times and durations. The ledger records separate hashes for the original TRX and the extract. Keep the unedited test outputs separately. IDs 127, 140 and 415 also require the compressed per-job samples during verification. Retain those large files with the original runs. The paired reports contain their filenames and SHA-256 hashes.

## Revised P2

The [P2 matrix](p2.csv) freezes the 50 criteria against the [P1 catalog](https://github.com/lvlup-sw/bifrost/blob/07a9c9982d63350d1c7085e4cbf26463e776f612/docs/testing/evidence/p1-587/disposition.csv). Use a clean commit. Run a subset with `python3 verification/consumer-needs/p2.py /tmp/p2-run --ids 98,107` or omit the selection for all 50. Use a new output directory for every run. The runner checks the source join, test discovery and TRX results before recording hashes. A focused run only covers the named cases.

The [control extract](https://github.com/lvlup-sw/bifrost/blob/07a9c9982d63350d1c7085e4cbf26463e776f612/docs/testing/evidence/p2-587/control.trx) comes from a source archive of 59a77dda with only ProducerTests.Checkpoint.cs and ScheduleJournalTests.ProcessRecovery.cs copied into the durable test project. PostgreSQL 17.12, RabbitMQ 4, .NET 10 and Chromium were used. IDs 98 and 107 were direct acceptance probes in that run. Later [control runs](https://github.com/lvlup-sw/bifrost/tree/07a9c9982d63350d1c7085e4cbf26463e776f612/docs/testing/evidence/p2-587/control-probes/) covered 105, 112, 233 and 240 on the same baseline with a fresh database, using the corresponding test methods from the candidate. The other four results are controls for prior watchdog, publisher, commit and Inspector behavior. They do not demonstrate subscription recovery.

Build the [incident sample](../../samples/Bifrost.IncidentMcp/README.md) in Release and set BIFROST_INCIDENT_MCP to its DLL. Set BIFROST_RECOVERY_TOOL to the installed CLI, BIFROST_REDIS_TEST_CONN to a disposable Redis instance and configure the PostgreSQL, recovery, RabbitMQ, ElasticMQ and Playwright variables as for P1. Use a fresh workload database with CREATEDB permission for the tests. Never target a production store.

For 313 run `bash benchmarks/engines/operations/prepare-p2-control.sh /tmp/control-614` in a clean checkout and set BIFROST_BROWSER_CONTROL to that new directory. The script adds the same child process fixture to an archive of #614. The benchmark seeds each scale using the old allocator, clones the populated database, upgrades the clone and alternates the actual hosts in both orders. Run 313 separately on an idle machine. It measures DOM readiness after layout and fetch time to response headers. Keep the measurements even on a failed threshold. Repeat with BIFROST_COMPARE_DIAGNOSTICS=1 and a separate output directory to include the admission counter and post-commit duration receipt in the candidate dispatch loop. The control always runs without these optional hooks.

Use `python3 verification/consumer-needs/p2ledger.py OUTPUT SHA FUNCTIONAL BROWSER` for a passing set. Each input directory must have a distinct basename. For a measured browser failure, replace the final argument with `--partial --failed-browser BROWSER`. Keep the comparison with diagnostics enabled separately. The scope review in [p2-scope.csv](p2-scope.csv) records the remaining gaps even when a test passes. Run `python3 verification/consumer-needs/p2ledger.py OUTPUT SHA --verify` to check a portable report against the catalog, scope, candidate test definitions, discovery, TRX extracts and measurements.

The archived report uses an additional CLI restart test for 239. For a new run, run `PackagedTaskLogFollowsCursorAcrossOriginRestart` on the same clean product with the packaged tool. Place its portable results in `supplement/cli` beside OUTPUT. The following commands prepare that directory. Set ROOT to a new absolute evidence directory, REVISION to the full commit and RAW to the resulting original TRX.

```sh
dotnet run --project tests/Bifrost.Durable.Tests -c Release -- \
  --treenode-filter '/*/*/*/PackagedTaskLogFollowsCursorAcrossOriginRestart' \
  --report-trx --results-directory "$ROOT/cli-run" --report-trx-filename matrix.trx
RAW="$ROOT/cli-run/matrix.trx"
PYTHONPATH=verification/consumer-needs python3 - "$ROOT" "$REVISION" "$RAW" <<'PY'
import json
import sys
from pathlib import Path
import ledger, p1, p2
root, revision, raw = sys.argv[1:]
assert p1.clean() and p1.revision() == revision
dest = Path(root) / "supplement/cli"
dest.mkdir(parents=True)
source = Path(raw)
trx = dest / "matrix.trx"
trx.write_bytes(ledger.portable_results(source))
metadata = dict(revision=revision, original=p2.digest(source), extract=p2.digest(trx))
(dest / "source.json").write_text(json.dumps(metadata, indent=2) + "\n")
PY
```

The retained performance directory contains each measured run and its digest, control revision, fixture hash, timings, order summaries and portable outcome. The checker recomputes each budget and requires both modes when this directory is present. Keep comparable runs together and keep unsuccessful runs. The per-ID ledger uses the isolated diagnostics run as the final gate for 313. The performance folder preserves the default-mode result and the earlier concurrent comparisons.

## Replay the archived P2 results

Use a full clone with the original test commits. Fetch the archive branch if needed. Extract the evidence outside the checkout and run both checks from the repository root.

```sh
git fetch origin codex/p2/followup-evidence
archive=07a9c9982d63350d1c7085e4cbf26463e776f612
out=$(mktemp -d)
git archive "$archive" docs/testing/evidence/p2-587 docs/testing/evidence/p2-followup | tar -x -C "$out"
evidence="$out/docs/testing/evidence"
python3 verification/consumer-needs/p2ledger.py "$evidence/p2-587/candidate" e9e6250c363bc18299100506a43c7bdb9332324d --verify
python3 verification/consumer-needs/p2followup.py "$evidence/p2-followup"
cmp "$evidence/p2-followup/disposition.csv" docs/research/2026-12-17-consumer-needs.csv
```

## Current kernel safety cases

Use a clean candidate and a disposable PostgreSQL installation. Set the test database variables as in the
Durable and Server suites. Each invocation takes a new output directory. Keep unsuccessful runs too.

```sh
python3 verification/consumer-needs/current.py /tmp/p0-smoke --ids 109,111,277 --serial
python3 verification/consumer-needs/current.py /tmp/p0-smoke --ids 109,111,277 --check
python3 verification/consumer-needs/current.py /tmp/p0-matrix
python3 verification/consumer-needs/current.py /tmp/p0-matrix --check
```

The manifest groups companion tests under each criterion. A focused run must include every selected
variant. Rechecking requires the same selection, discovery, test reports, logs, manifest and revision.
The report covers current kernel cases only. It cannot change a historical rating or certify the catalogue.

The current verifier records SHA-256 hashes of the test, runtime and Durable assemblies, plus Server for the server cases.
Each local build must carry the source revision in its informational version. A stale prebuilt assembly, a binary changed
during the run, or an incomplete build record fails verification. Archive the matching build and package manifest alongside
the report. Use a new output directory for every attempt.
