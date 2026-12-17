# Stack 587 P2 follow-up

All 50 P2 cases passed on `54e454eb` with no skips. The 16 previously partial cases include both modes of the paired benchmark. The resulting catalogue has **260 supported, 125 partial and 115 missing**. The [other 34 cases](../testing/evidence/p2-followup/regression/) passed again without changing their dispositions.

This review covers the [16 remaining criteria](../testing/evidence/p2-followup/ledger.csv) from the [P2 plan](../plans/2026-12-17-stack-587-p2.md). The [updated catalogue](../testing/evidence/p2-followup/disposition.csv) preserves the other 484 records. The [original evidence](../testing/evidence/p2-587/candidate/ledger.csv) remains a separate snapshot. Each sample represents one independent GitHub account.

## Recovery

- **111, 114 and 120.** Use one `RecoveryPartition` per tenant and independently replaceable unit. Keep a stable visit or immutable definition revision across process restarts. Reserve the attempt with `WaitForLeaseAsync` before starting fallible work. Use a cancellation deadline and the same ceiling on every replica. Run the compiler in the isolated loader through `LoadDefinitionAsync`. A stale promotion fails. Readers retain the previous compiled JSON during failure and quarantine.
- On a stuck visit, the host submits a review hold through the coordinator. A trusted operator supplies the failed lease, identity and reason to `ReleaseQuarantineAsync`. Releasing the retry budget and deciding the held business outcome are separate actions. A budget reset alone cannot complete a visit.
- **113.** Use `CompleteReconciledAsync` when an external write may have happened. Only a positive safe-to-retry decision admits the supplied transition. Unknown and already-observed effects require review. The writer retries the fenced storage operation without invoking a handler.

## Diagnostics

- **199 and 204.** Register `FailureCodePolicy` to restrict codes at supervisor ingestion. Attach `ExecutionDiagnostics.ReportLocalAsync` to `LocalWorkflowJobs.FailureObserver` and register the same diagnostics service with the durable host. Call `InstallAsync` before traffic and drain `ReplayPendingAsync` in bounded batches after restart. A thrown observer exception is isolated and counts as delivery. An exit after the callback but before acknowledgment can redeliver. Deduplicate external actions by tenant and launch ID. A crash before a diagnostic receipt is created still requires reconciliation from the durable launch record.
- **233 and 240.** The tests use the OpenTelemetry in-memory exporter, 1,000 consecutive PostgreSQL schedule deliveries, an export processor and an independent worker logger. No exporter dependency is added to the product.
- **234 and 245.** The recovery CLI accepts `run-bundle <origin> <new-directory> <run-uuid>` with the diagnostics grant and `BIFROST_OPERATOR_TOKEN`. Run `verify-bundle <directory>` offline. Exit 4 denotes incomplete logs. The manifest records inclusive zero-based missing ranges and byte offsets in the retained file. An unsealed tail may have unknown length. The tool rejects a truncated trace or mismatched run and requires a log identity per failed launch. SHA-256 detects damage. Authenticate the manifest separately if the storage medium is untrusted.
- **249 and 313.** Use committed start and finish timestamps and a stable logical ID across retries. For standalone jobs on the same database, `CompleteAndCommitWithDurationAsync` commits an applied outcome and duration receipt together. Dispose the transaction on stale or duplicate results. Metric publication follows commit and remains best effort.

## Inspection and intervention

- **304.** Tag the host's durable health registration and required checks with `bifrost.worker`. Use authenticated JSON POST to `/bifrost/v1/operations/ready`. A healthy nonempty set returns 204. An absent, degraded or unhealthy set returns 503. Register worker dependencies with the worker drain. The probe reports the host where it is served.
- **316.** Trace reads include tenant-scoped descendant calls, fork and join names, arm labels and individual attempts. The browser scenario calls a child workflow twice. Each child contains an all-terminal fork and join. The existing 200-visit display limit still applies.
- **320.** Register dedicated operator queues before starting embedded dispatchers. Pause fences claims and launch admission, while accepted handlers may finish. Unstarted prefetched work returns through lease expiry. On resume, reclaim expired work by ID and grant pending arrivals through the batch path. PostgreSQL owns admission across processes.
- **326.** Request `?lang=zh-CN` or `?lang=zh-Hans`. Unsupported languages fall back to English. Identifiers, notes, template input and host-supplied data stay in their original form.

## Verification

The repository fast gates passed. Five test projects passed with zero skips. Core (435), Architecture (60) and Transport (68) ran on `54e454eb`. Inspector (27) and Server (81) ran on `23592fd5`. Durable coverage was targeted to the P2 cases and related allocator and recovery regressions.

Run `python3 verification/consumer-needs/p2followup.py docs/testing/evidence/p2-followup` from the repository root. The verifier checks the original set of 16 IDs, the 34 regression cases, exact test names and variants, source locations, retained result digests, both performance modes and all 500 dispositions. The compact TRX extracts omit console output and host identifiers. See the [benchmark protocol](../plans/2026-12-17-stack-587-p2.md#verification-and-exit-criteria) for the original thresholds.

To repeat this run, use a clean checkout with the evidence layer, a disposable PostgreSQL workload database, the packaged recovery CLI and the Inspector Playwright CLI. For the regression cases, also provide a separate PostgreSQL recovery database, RabbitMQ, Redis, ElasticMQ and the built incident MCP sample. Run these commands from the repository root with the test connections and tool paths exported. The benchmark runner creates and removes its own database. Adjust the CPU IDs to your host with `POSTGRES_CPU` and `CLIENT_CPUS`.

```bash
bash verification/benchmarks/operations/prepare-p2-control.sh /tmp/p2-control
export BIFROST_BROWSER_CONTROL=/tmp/p2-control
bash verification/benchmarks/operations/run-p2-followup.sh /tmp/p2-proof
python3 verification/consumer-needs/p2.py /tmp/p2-proof/functional --ids 111,113,114,120,199,204,233,234,240,245,249,304,316,320,326
ids=$(PYTHONPATH=verification/consumer-needs python3 -c 'import p2,p2followup;print(",".join(r["id"] for r in p2.cases() if r["id"] not in p2followup.SCOPE))')
python3 verification/consumer-needs/p2.py /tmp/p2-proof/regression --ids "$ids"
python3 verification/consumer-needs/p2followup.py /tmp/p2-report --build /tmp/p2-proof
```

The runner and follow-up checker are in the evidence layer. For a fresh run at the top of that layer the ledger will use the new checkout revision.

### Performance history

The control is the [P1 head](https://github.com/lvlup-sw/bifrost/commit/59a77dda88ace8598725d3982db8a4a3fe16f641). Both arms run the same browser workload on copies of the populated store. The candidate verifies the cumulative duration receipt count after each measured interval when capture is enabled. Timing excludes that verification query.

The first nine follow-up comparisons are retained in [performance](../testing/evidence/p2-followup/performance/). Each folder includes the raw timings, result extract and computed summary. The trial numbers below follow execution order.

| Trial | Revision | Capture | Observed behavior |
| --- | --- | --- | --- |
| 1 | `c523dc56` | On | Combining the outcome and receipt removed a separate commit. Both scales still missed budgets in a run that overlapped other builds. |
| 2–3 | `b6ce3f62` | On, off | Reusing unchanged search rows reduced refresh time. Dispatch throughput still fell below 95% of control. |
| 4–5 | `4fe18ee3` | On, off | Direct admissions avoided a duplicate capacity scan. Dispatch still missed the floor in one order per mode. |
| 6–7 | `23592fd5` | On, off | One of the diagnostics throughput groups reached 92.8%. The unpinned database could run on any of 32 logical CPUs. |
| 8–9 | `23592fd5` | On, off | Both pinned modes passed all groups before local observer registration moved to the job bindings. |

Revision `23592fd5` combines row locking and the first ordinary worker completion in one database statement. It preserves separate reconciliation for virtual outcomes, retries and operator decisions. The two-connection race test requires one applied outcome, one duplicate, one recorded outcome and one duration receipt.

Trials 8–9 used the same candidate and driver as trials 6–7. The table below shows the repeat on `54e454eb`. Following the [operations benchmark](../../verification/benchmarks/operations/run.sh), PostgreSQL 17.12 runs on logical CPU 16 with 256 MB shared buffers and pg_stat_statements. The browser and .NET processes share CPUs 21–24. Previously PostgreSQL could migrate between different core types with 128 MB shared buffers while the client used CPUs 4–7. Results are specific to these local conditions.

Ratios are candidate divided by control. Lower render and refresh ratios are better. Higher dispatch ratios are better. Each row uses the median of paired ratios and the highest candidate search p95. AB runs the control first. BA runs the candidate first.

| Capture | Scale | Order | Render p95 | Refresh p95 | Dispatch | Search p95 | Gate |
| --- | ---: | --- | ---: | ---: | ---: | ---: | --- |
| On | 70 | AB | 0.991× | 0.490× | 1.096× | 5.2 ms | Pass |
| On | 70 | BA | 1.044× | 0.429× | 1.103× | 4.9 ms | Pass |
| On | 70 | both | 1.014× | 0.470× | 1.099× | 5.2 ms | Pass |
| On | 700 | AB | 0.954× | 0.522× | 1.443× | 5.3 ms | Pass |
| On | 700 | BA | 1.062× | 0.451× | 1.533× | 4.4 ms | Pass |
| On | 700 | both | 1.052× | 0.502× | 1.488× | 5.3 ms | Pass |
| Off | 70 | AB | 0.972× | 0.440× | 1.514× | 4.7 ms | Pass |
| Off | 70 | BA | 0.995× | 0.551× | 1.652× | 4.5 ms | Pass |
| Off | 70 | both | 0.983× | 0.533× | 1.560× | 4.7 ms | Pass |
| Off | 700 | AB | 1.021× | 0.478× | 1.467× | 4.5 ms | Pass |
| Off | 700 | BA | 1.027× | 0.500× | 1.593× | 4.4 ms | Pass |
| Off | 700 | both | 1.024× | 0.486× | 1.530× | 4.5 ms | Pass |
