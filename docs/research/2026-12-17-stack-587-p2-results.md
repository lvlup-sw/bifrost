# P2 results for stack 587

17 December 2026 · [Epic #581](https://github.com/lvlup-sw/bifrost/issues/581) · [Plan and original requests](../plans/2026-12-17-stack-587-p2.md) · [50 results](../testing/evidence/p2-587/candidate/ledger.csv) · [500 accounts](../testing/evidence/p2-587/candidate/disposition.csv)

**34 of 50 needs demonstrated, 16 still partial.** The combined incident rehearsal passed. All 50 primary tests passed with diagnostics off in the benchmark. The additional diagnostics-enabled run for 313 missed its performance gate. Keep queue control and diagnostic capture opt-in. Resolve the performance regression before recommending a broad rollout.

The local stack builds on [#614](https://github.com/lvlup-sw/bifrost/pull/614) at `59a77dda`. The frozen product revision is `e9e6250c363bc18299100506a43c7bdb9332324d`. Follow-up changes cover test fixtures, a moved source comment, evidence checks and reporting. No PR in the existing stack was rewritten. Retest after reconciling with main.

| Capability | Independent accounts | Passed all test modes | Fully demonstrated | Partial |
| --- | ---: | ---: | ---: | ---: |
| Recovery and failover | 18 | 18 | 14 | 4 |
| Traces and diagnostics | 15 | 15 | 8 | 7 |
| Inspection and intervention | 17 | 16 | 12 | 5 |
| Total | 50 | 49 | 34 | 16 |

The P1 catalog had 210 supported, 155 partial and 135 missing. The updated catalog has **244 supported, 141 partial and 115 missing**. Each account counts once. The other 450 rows are byte-identical. For 313 the ledger records the isolated diagnostics result. Both modes must pass. A green primary test can establish only part of a request. The [scope review](../../verification/consumer-needs/p2-scope.csv) records these limits. The [control](../testing/evidence/p2-587/control.trx) directly demonstrated 98 and 107 on #614. Four [additional control probes](../testing/evidence/p2-587/control-probes/) passed for 105, 112, 233 and 240. Every browser trial measured the control for 313. The remaining baseline classifications are source assessments. A compatibility test is evidence for the stated behavior. It does not certify a provider or a deployment environment.

## What ran

- Recovery used separate PostgreSQL workload and recovery stores, RabbitMQ, Redis and ElasticMQ. In [115](../testing/evidence/p2-587/candidate/functional/Bifrost.Durable.Tests/115.json), a 5.002 s pause accumulated 101 messages. The first committed effect appeared 56 ms after restoration. All 200 measured IDs were present by 6.225 s, with one additional warm-up effect. The sender continued during recovery.
- The primary bulk tests cleared 10,000 failures and resumed a separate 10,000-item retry after the client exited midway. The final decisions were 5,000 issued, 2,000 denied, 1,000 stale and 2,000 unsafe. A concurrent run exposed a lock upgrade deadlock. The fix orders work by scope and acquires the generation write lock before inserting successors. The two-pool regression and the crash test both passed.
- The [incident rehearsal](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.IncidentRehearsal.cs) connected a paused RabbitMQ route, an isolated-worker canary, an independent tenant claim, Chromium, a packaged CLI and a separate MCP process. A controlled runner supplied the failure. The redacted export correlated the delivery key and failed launch. One grant was revoked after preview and another revision changed. The client died after the first page. A peer resumed, reconciled 100 distinct committed business effects and left exactly the denied and stale jobs visible. The MCP client saw the same run and rejected a foreign ID. The downstream effect was a transactional SQL write.
- The [companion for 239](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.CliRestart.cs) used a stable proxy and a fresh operations host on each of five pages. The exported Unicode bytes matched. The [supplement](../testing/evidence/p2-587/supplement/) was built from an archive of the same product revision with test changes only.

## Remaining work, in priority order

1. **Recovery safety (111, 113, 114, 120) and queue coverage (320).** Exercise automatic coordinator replacement and operator release with a live stalled owner. Keep corrupt outcomes and uncertain effects under review. Integrate revision quarantine with a real definition loader. Cover every embedded dispatch path across worker processes.
2. **Upgrade performance (313).** Profile generation checks on unmanaged pools, the snapshot query under write load and the extra receipt commit. Measure separate, bounded post-commit processing before considering any change to receipt durability.
3. **Diagnostics (199, 204, 233, 234, 240, 245, 249).** Enforce a host code vocabulary, integrate local observation and verify loss behavior after receipt. Exercise recurring jobs, expanded branches, an actual filtering exporter and a complete timed lifecycle. Discover all failed launches and include missing ranges in bundles.
4. **Inspector (304, 316, 326).** Show actual dependency readiness, exercise a live nested fork and join, and finish Simplified Chinese coverage outside the incident panel.

## Performance

The control and upgraded clone started with identical PostgreSQL data. Each scale used six pairs alternating control first (AB) and candidate first (BA). Each arm used five Chromium loads and 100 refreshes. Render and refresh are candidate/control p95 ratios. The maximum allowed ratio was 1.10. Dispatch is the completed jobs per second ratio with a minimum of 0.95. Search is the highest candidate p95 in milliseconds with a limit below 250. Each order must pass separately.

| Candidate mode | Scale | Order | Render | Refresh | Dispatch | Search ms |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| default | 70 | AB | 0.895 | 0.866 | 0.789 | 3.4 |
| default | 70 | BA | 0.947 | 0.899 | 0.746 | 3.8 |
| default | 70 | both | 0.927 | 0.882 | 0.767 | 3.8 |
| default | 700 | AB | 0.934 | 1.127 | 0.966 | 3.6 |
| default | 700 | BA | 1.070 | 1.175 | 0.939 | 15.3 |
| default | 700 | both | 1.008 | 1.151 | 0.952 | 15.3 |
| diagnostics | 70 | AB | 0.946 | 0.835 | 0.523 | 6.0 |
| diagnostics | 70 | BA | 1.104 | 0.838 | 0.525 | 3.3 |
| diagnostics | 70 | both | 1.025 | 0.837 | 0.524 | 6.0 |
| diagnostics | 700 | AB | 1.115 | 0.503 | 0.653 | 3.7 |
| diagnostics | 700 | BA | 1.413 | 0.838 | 0.771 | 11.7 |
| diagnostics | 700 | both | 1.264 | 0.670 | 0.670 | 11.7 |
| idle-default | 70 | AB | 1.098 | 0.937 | 0.970 | 4.7 |
| idle-default | 70 | BA | 1.035 | 0.957 | 0.953 | 3.4 |
| idle-default | 70 | both | 1.067 | 0.947 | 0.961 | 4.7 |
| idle-default | 700 | AB | 1.095 | 1.029 | 1.896 | 3.3 |
| idle-default | 700 | BA | 1.074 | 1.052 | 1.550 | 3.0 |
| idle-default | 700 | both | 1.085 | 1.041 | 1.640 | 3.3 |
| idle-diagnostics | 70 | AB | 0.993 | 0.986 | 0.600 | 3.2 |
| idle-diagnostics | 70 | BA | 0.967 | 0.938 | 0.569 | 3.1 |
| idle-diagnostics | 70 | both | 0.980 | 0.947 | 0.585 | 3.2 |
| idle-diagnostics | 700 | AB | 1.013 | 1.000 | 0.632 | 3.8 |
| idle-diagnostics | 700 | BA | 1.104 | 1.211 | 0.682 | 3.3 |
| idle-diagnostics | 700 | both | 1.015 | 1.166 | 0.659 | 3.8 |

[All trials](../testing/evidence/p2-587/performance/) include unsuccessful iterations. The first implementation exceeded the refresh budget. Combining count and page selection helped. Combining the generation lock and insert passed both scales on `df100a2b`. The first two comparisons on the final candidate overlapped the durable suite on a separate CPU set. Both are retained. The last two ran sequentially after the suite finished, with the browser driver and both arms pinned to CPUs 4–7. The enabled mode records an admission counter and a durable duration receipt per dispatch. It does not measure high-volume task log ingestion.

## Qualification and reproduction

The dual-target Release solution built without warnings or errors. The native fast gates, allocator migrations, populated upgrade, package license checks, generator and template probes, role package checks, release profiles and six isolated Basileus fixtures per target passed. The local CI container could not read its mounted checkout. Its scanner could not clone the mounted Git repository. Those container steps remain unverified.

The [suite summary](../testing/evidence/p2-587/regression/suites.csv) records 528 passes across Architecture, Inspector, Platform Contracts, Contracts, Transport, Server and Durable Redis. Durable recorded 1,025 passes, 30 conditional skips and three failures. The [exceptions](../testing/evidence/p2-587/regression/durable-exceptions.json) identify them. Two wire simulators expected separate generation and insert statements. A migration fixture stopped at schema 40. All three passed after updating the fixtures to model the current statement and upgrade to schema 48. The full suite was not repeated after the fixture changes.

- P0 passed all 40 functional cases plus companion tests. The two long operations benchmarks, 254 and 303, remain unverified on this revision.
- P1 passed all 55 functional cases. Four additional paired cases passed (129, 137, 416, 424). Registration under load (418) exceeded the 1.20 limit at 1.61 in the first run. The isolated rerun passed all six pairs, giving 60 passes out of 68 P1 cases. The first failure remains in the evidence.
- P1 cases 127, 128, 132, 140, 415, 417, 420 and 422 still need dedicated timing runs. No P1 or P0 performance results from previous revisions were carried forward.
- The [remote sample](../../samples/Bifrost.IncidentMcp/README.md) ran over stdio against a loopback HTTP deployment with fixture credentials. The CLI was installed from a locally packed tool. These tests do not establish production identity-provider behavior. A separate upgrade rehearsal seeded an allocation intent on #614 at schema 47, saved a PostgreSQL custom-format backup, applied migration 48 with no operator queues enabled and restored the backup to a fresh database. The whole intent row matched at every stage. Each schema tool reported its own store as current. This covers the allocator database only.

Use [the verifier instructions](../../verification/consumer-needs/README.md#revised-p2) to collect fresh evidence. To replay the portable decisions from the repository root, run

```sh
python3 verification/consumer-needs/p2ledger.py docs/testing/evidence/p2-587/candidate e9e6250c363bc18299100506a43c7bdb9332324d --verify
```

The ledger records separate hashes for the original test results and the portable extracts. The extracts omit console output and machine identifiers. Follow the rollout and rollback notes for [recovery](../operations/p2-recovery.md), [diagnostics](../operations/p2-diagnostics.md) and [queues](../operations/p2-queues.md). Apply allocator migration 48 before loading the new dispatcher. Rehearse restoration from backup before upgrading. Older binaries reject a newer allocator fingerprint.
