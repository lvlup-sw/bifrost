# Durable workload verification

15 December 2026 · [Execution plan](../plans/2026-12-15-durable-workload-features.md) · [Research and baseline](2026-12-14-bifrost-main-consumer-fit.md)

All four opt-in behaviors have runnable examples and PostgreSQL tests. The [combined importer](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Workloads.cs) recovered eight receipts from five supplier requests after a dispatcher crash. It also exercised the four behaviors together. Treat this as local engineering evidence. Production rollout still needs an isolated canary and a rollback rehearsal.

## Supported hosts and boundaries

| Feature | Authoring and local example | Durable execution | Limits and recovery |
| --- | --- | --- | --- |
| A · Inline operations | [OperationConsumerTests](../../tests/Bifrost.Scenarios/OperationConsumerTests.cs) · explicit operation plus stable step key | Supervised PostgreSQL worker or signed HTTP/2 handler using the matching SDK | One grant per callback. Disable hidden HTTP retries and redirects. Use a new step for a confirmed retry. [Reconcile an uncertain send](../src/content/docs/guide/dispatch-policy.md#recover-a-supplier-operation) before returning its permit. |
| B · Keyed batches | [BatchConsumerTests](../../tests/Bifrost.Scenarios/BatchConsumerTests.cs) · count, age and payload limits | Local or remote producer, supervised in-process PostgreSQL batch handler | Standalone jobs only. The handler returns one outcome per member ID. Retry definitive rejections only. [Keep unresolved items for review](../src/content/docs/guide/dispatch-policy.md#batch-independent-submissions-by-key). |
| C · Tenant floors | [CapacityConsumerTests](../../tests/Bifrost.Scenarios/CapacityConsumerTests.cs) · exact tenant rotation | PostgreSQL pool admission and worker claims with one policy revision per pool | Protected reservations preserve idle capacity. Elastic loans end at a release. No live preemption. [Drain before replacing the revision](../src/content/docs/guide/dispatch-policy.md#inspect-and-change-a-policy). |
| D · First child | [FirstChildConsumerTests](../../tests/Bifrost.Scenarios/FirstChildConsumerTests.cs) · one child definition per selection node, 1–128 outstanding calls | Local runner or durable parent with coordinator and supported kernel inbox delivery | First eligible terminal receipt at the parent wins, including a failure or cancellation. [Stop refills and drain on parent cancellation](../src/content/docs/guide/workflow-routes.md#recover-a-waiting-parent). |

Local state lasts for the life of its host. Use the durable paths to recover after process loss. Local quotas do not coordinate independent processes. A supplier must provide its own idempotency or reconciliation mechanism for a lost reply after dispatch.

## Recovery and isolation

| Boundary | Authoritative record and check | Observed result |
| --- | --- | --- |
| A | Lock the tenant and effect step identity before the physical dependency. Check the launch, lease, activation, supplier and schema. Commit the send permission before entering external code. | [Process cuts](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.OperationCrashes.cs) covered loss before the reservation reply, after the send and after the memo. A completed memo caused no extra call. An uncertain send required a scoped decision. [Two workers](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Operations.cs) shared a two-slot, burst-one bucket at two starts per second. Six calls used the shared supplier and one used an independent supplier. The seven grant-to-send intervals were 24–65 ms in the solution run. |
| B | Authorize tenant and actor. Lock the partition before the pending budget. Freeze the member IDs at execution. Commit per-item results and retry membership together. | [Standard and optimized paths](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Batches.cs) each accepted five distinct items, suppressed concurrent duplicates, made one full and two age-triggered requests and retried one member. Last timed send came 5.32–5.34 s after buffering. This includes scheduling. A five-second age seals the batch and does not promise handler start by that instant. |
| C | Serialize allocation decisions under the pool lock. Track admitted work separately from running leases. Recheck policy at claim time. | [Ten-slot tests](../../tests/Bifrost.Durable.Tests/PostgresAllocatorTests.Capacity.cs) admitted eight borrowers with two protected slots or ten elastic users. The returning owner won the next two releases. Larger cases included 550 slots and 401 surplus requests. An earlier combined run waited 3,975 ms for the returning owner. Replacing the retry timer with refill on release reduced that observation to 177 ms. |
| D | Serialize receipt sequencing and wait registration by parent. Pin membership, wait occurrence and activation. Commit consumption, parent transition and successor intents together. | [Restart and race tests](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.FirstChild.cs) lost B's wake and finished A before recovery. B remained first and C started once. The local example starts C at virtual second five while A runs to second 60. Duplicate wakes, stale epochs, foreign callers and superseded parents cannot choose another winner. |

The first solution run killed the importer before the flush committed and replayed the six original submissions. The hot tenant used both slots. The returning tenant received the first free slot after 158.5 ms. Four full pairs and one single retry used five distinct grants for nine member attempts, or **90% fill**. Repeating every metered step still produced just five sends. The first two recovered sends were visible at 4.06 s including process startup and failure. Eight receipts completed in 4.60 s, about 1.74 receipts/s and 1.09 supplier calls/s at a peak of two worker slots. The two receipt-linked follow-up workflows took 63.8 and 29.0 ms from observing the terminal receipt to finding C. The final solution rerun recovered the same eight receipts and five grants in 4.54 s. The returning owner started 172 ms after release and the two successor measurements were 44.9 and 23.2 ms. These are small fault-injection observations with deliberately blocked callbacks.

## Performance with the features disabled

The baseline is `763c0ca6978d3efb1f493cd95ac38c18ce56c99e`. The probes ran in Release on a 32-logical-CPU Intel Core i9-13900K, Linux x64, SDK 11.0.100 and runtime .NET 10.0.11. Each pair alternated run order. Percent changes compare medians for each variant. Some runs shared the host with other verification work.

The [local probe](../../scripts/benchmarks/WorkloadControls/Program.cs) used CPUs 0–3, eight worker slots, seed 123419, two warm-ups and 262,144 measured submissions per cell. Empty means one outstanding submission. The other cells submit windows of 1,024. Latency runs from just before submission to handler entry. Allocation uses the process-wide managed byte counter. The [raw data](2026-12-15-workload-controls.csv) includes p50 and p99 as well as p95.

| Workload | Main items/s | Candidate items/s | Change | Main p95 µs | Candidate p95 µs | Main → candidate bytes/item |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Empty | 783,179 | 773,747 | −1.2% | 1.24 | 1.23 | 703.6 → 703.6 |
| Saturated, 32 tenants | 1,478,550 | 1,438,434 | −2.7% | 169.18 | 158.50 | 735.1 → 711.6 |
| One hot tenant | 1,861,395 | 1,858,617 | −0.1% | 149.89 | 96.35 | 502.7 → 498.0 |
| 256 tenants | 1,515,687 | 1,453,406 | −4.1% | 243.03 | 233.20 | 916.1 → 951.8 |

The first probe exposed an extra eight bytes per ordinary attempt. Sharing the existing memoizer reference with the optional operation authority eliminated that difference. In an [earlier seven-pair run](2026-12-15-workload-controls-repeat.csv) after this change, hot p95 rose from 66.34 to 124.97 µs (+88%). In the table above at `57c88b48` it fell by 36%. Hot latency remains variable. The later SQL-only adjustment does not affect the local dispatcher.

A [seven-pair paced run](2026-12-15-workload-paced.csv) limited the hot producer to one submission every two microseconds, skipping missed slots. Main sustained 495,465 items/s with 1.37 µs p95. The branch sustained 493,810 items/s with 1.41 µs p95 (−0.3% throughput and +2.9% p95). This stayed inside the investigation thresholds under steady traffic. The burst results still vary too much to promise a latency improvement.

### PostgreSQL dispatch

The [database probe](../../scripts/benchmarks/WorkloadControls/postgres.sh) ran PostgreSQL 16.16 with fsync and synchronous commit enabled. It used four clients, four workers, eight keys, 64 jobs, relaxed keyed dispatch, `GrantNext` and the allocator schema at migration 42. Each arm started with an empty database. [All three series](2026-12-15-workload-postgres.csv) include the warm-up round zero. Medians exclude round zero. The fixture seeds cell order with `31 * round + clients`.

| Series | Main → branch grants/s | Main → branch p95 ms | Main → branch completions/s | Main → branch lock samples |
| --- | ---: | ---: | ---: | ---: |
| 1 · Before query adjustment | 82.36 → 78.54 | 735 → 778 | 81.82 → 77.93 | 325 → 337 |
| 2 · Repeat before adjustment | 64.22 → 60.94 | 954 → 990 | 63.71 → 60.66 | 420 → 428 |
| 3 · `339f2b7d`, other suites idle | 83.16 → 83.45 | 730 → 725 | 82.63 → 82.89 | 312 → 300 |

Series two showed 5.1% lower grant throughput. Review found that the capacity policy join also ran during completion, stop and receipt cleanup. Only the lease claim needs it. [The allocator](../../src/Bifrost.Durable/Allocation/PostgresAllocator.Outcomes.cs) now uses the original scope query elsewhere. The final series stayed within both thresholds. Host load differed across series, so the query change alone cannot explain the difference.

Both arms recorded a median 833 statements per 64 jobs and 1,966,080 bytes of database growth including setup. Median WAL in series three was 351,520 bytes on main and 351,280 on the branch. Lock counts are samples of active backends every five milliseconds. Several observations can describe the same wait. The observer excludes its own queries.

A separate cold importer run on the branch recorded 4,823 statements, 4,276,704 bytes of WAL and 4,898,816 bytes of database growth. Those totals include schema setup, worker polling, a killed process, recovery, producer reads, child workflows and cleanup. They cannot establish steady-state write cost per item. The two metered sends after restart were visible at 5.15 s, the returning owner started 196 ms after release, and all eight receipts completed in 5.62 s.
## Verification and reproduction

- The solution built for .NET 10 and 11 without warnings or errors. Two .NET 10 solution runs, before and after the allocator query change at `339f2b7d`, each passed 7,007 of 7,048 cases, with zero failures and 41 skips across 35 test modules. Neither run reported an unobserved exception. Repository fast gates passed. The durable module passed 855 cases and skipped 11. The architecture checks passed after correcting cancellation parameter names and using named batch bounds.
- Of the 41 skips, 29 require Docker Engine. The others cover separate benchmarks and crash drivers, historical or isolated stores, a child process, schema fixtures and an ontology case requiring four inputs. The separate database benchmark, two [PostgreSQL restart tests](../../scripts/benchmarks/verify-postgresql-grant-recovery.sh), two EF14 upgrade tests and restricted-role host test passed. These do not change the solution totals.
- The [wire tests](../../contracts/tests/wire.test.mjs) covered six JavaScript cases and twelve .NET contract tests. The [installed worker](../../scripts/ci/installed-durable-worker.sh) passed with both local builds. The final private package `4.1.0-rc.8.workloads339` passed 14 checks including the five-item importer and three metered sends, plus four calendar tests.
- [Schema ownership](../../scripts/ci/schema-ownership.sh) and [migration tests](../../scripts/ci/schema-migrations.sh) passed. They covered fresh stores, legacy data, upgrade through allocator migration `20261204000042_RemoteAdmissionCapacityLock`, repeated and interrupted application, concurrent writers and DML-only access. New workflow records use the [Marten document mappings](../../src/Bifrost.Durable/Workflow/DurableWorkflowDocuments.cs). Apply these mappings as well as the versioned stores.
- The [managed recovery fence](../../src/Bifrost.Durable/Workflow/Recovery/ManagedRecoveryRuntimeGate.cs) compares PostgreSQL system identifiers when readable. The two-cluster regression test and the restricted-role test passed. Roles unable to read the identifier rely on address, port and timeline.

Run the following from the candidate checkout using a separate clean checkout of the baseline. The database comparison creates its own local containers. Use disposable services for the solution tests. The scripts expect a Linux shell and an available container engine.

```bash
set -euo pipefail
base=/path/to/main-checkout
test "$(git -C "$base" rev-parse HEAD)" = 763c0ca6978d3efb1f493cd95ac38c18ce56c99e
export CONTAINER_ENGINE=podman DOTNET_PROCESSOR_COUNT=4
dotnet build bifrost.slnx
BASE_SHA=$(git -C "$base" rev-parse HEAD) bash scripts/ci/fast-gates.sh
bash scripts/ci/schema-ownership.sh
bash scripts/benchmarks/WorkloadControls/compare.sh "$base" > /tmp/workload-local.csv
PACED_HOT=1 bash scripts/benchmarks/WorkloadControls/compare.sh "$base" > /tmp/workload-paced.csv
(cd "$base" && dotnet build tests/Bifrost.Durable.Tests -c Release)
dotnet build tests/Bifrost.Durable.Tests -c Release
results=$(mktemp -d)
bash scripts/benchmarks/WorkloadControls/postgres.sh "$base" "$results/postgres"
connections=$(bash scripts/ci/test-services.sh)
trap 'bash scripts/ci/test-services.sh down' EXIT
eval "$connections"
dotnet test --solution bifrost.slnx --no-build --max-parallel-test-modules 3 \
  --report-trx --results-directory "$results/tests"
```

## Rollout decisions

1. Keep each feature in its own review and deployment unit. Install readers and the additive document mappings before admitting new jobs. Pin the selector, handler policy, result schemas and activation. Isolate the capacity pool and require matching support from every participating host.
2. Canary a single route, compare supplier receipts to grants and retained memos, reconcile item IDs to batch outcomes, and compare owner deficits with free slots. Check child history for one consumption per call before expanding the tenant roster.
3. To roll back, stop admissions. Keep compatible dispatchers and workers until operations are reconciled, open groups and selective retries settle, leases drain and outstanding children finish. Confirm the activation census before retiring a definition. Do not delete unresolved evidence.
4. A production-scale supplier failover, sustained load and retention soak, a full matrix of older deployed binaries and a live rollback rehearsal remain release work. No customer was contacted and no deployment was performed.
