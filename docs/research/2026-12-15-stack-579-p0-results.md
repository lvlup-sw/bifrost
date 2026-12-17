# Stack 579 P0 verification

> See the [follow-up on the ten partial needs](2026-12-15-stack-579-p0-followup.md) for the latest implementation and evidence. The results below describe the initial run.

[Acceptance criteria](../plans/2026-12-15-stack-579-p0.md) · [Prior assessment](2026-12-15-stack-579-assessment.md)

The [import and packaged client](../../samples/operations-capacity/README.md) and [deployment guide](../operations/p0-workflow-rollout.md) describe the supported setup. The [original roadmap](2026-12-15-stack-579-roadmap.csv) remains the demand baseline. Each row below represents one independent account. Parameterized cases and repeated trials add no votes.

**All 42 proposed acceptance criteria passed.** The reassessment rates 32 original needs supported and ten partial. Both scales passed the proposed median dispatch threshold. All ten pairs ran faster in the first leg regardless of mode, and four individual pairs exceeded 5% loss. The large order effect makes the measured overhead uncertain. Repeat on isolated storage with balanced order before using a throughput figure in marketing.

## Scope of the result

The functional run at `277a9688` includes [#580 at 845a3f0a](https://github.com/lvlup-sw/bifrost/commit/845a3f0abd5feb3a58922ba247f2fc6ee3c5f083). It passed the 40 functional criteria and both modes of the combined scenario. The 46 executions comprise one core test and 45 durable cases including parameterized variants. The [execution ledger](../testing/evidence/p0-579/executions.csv) records the revision, start time, outcome and elapsed time for each case.

The [individual reassessment](2026-12-15-stack-579-p0-reassessment.csv) separates evidence for the proposed test from coverage of the original question. Of 42 accounts, five had missing features and 37 had partial support in the original assessment. The 458 other rows were not reassessed. Treat a test as a basis for a targeted feedback question. It cannot establish that an entire application can migrate.

## Producer tests

Local commit `b5525923374664301de6e3a51374f44157cffbc7` on `codex/p0-ordered-delivery`. The Release run used .NET SDK 11.0.100, net10.0, PostgreSQL 17.12 and RabbitMQ 4.4.2 on Linux x64. The 15 named tests below and ten existing CallerOwned tests passed together with zero skips. Both adapter projects built for net10.0 and net11.0 during development. The repository fast gates passed on both layers. The original assessment remains unchanged.

The HTTP race uses the Marten stream version before starting the workflow, then checks one run and one job. The lost-confirm test intercepts a real broker acknowledgment, kills the publisher, and verifies one receiver effect from two deliveries. ID 430 also relies on this test for broker delivery of the generated key. ID 443 covers a single enlisted PostgreSQL connection and rejects a second producer session. Ambient callers stage an intent for later delivery. ID 433 simulates the lost client response after commit, separate from the real database deadlock.

Run the following with BIFROST_ALLOCATION_TEST_CONN, BIFROST_RECOVERY_CONTROL_TEST_CONN and BIFROST_RABBITMQ_TEST_URI set to disposable services. The application and recovery clusters must be independent. See the [broker fixture requirements](../../src/Bifrost.Durable.RabbitMQ/README.md).

```bash
dotnet run --project tests/Bifrost.Durable.Tests -c Release -- --treenode-filter '/*/*/*/(StaleVersionRollsBack|StreamConflictIsVisible|TenantStoreIsPinned|DomainEventsFollowSave|GeneratedKeyReachesHandler|SharedConnectionIsRequired|ModuleWritesAreAtomic|OutboxOwnerIsExplicit|AmbientScopeEnlists|CompletionUsesIssuingStore|CallerOwned*|ApiCrashDoesNotLosePublish|OutboxWorksWithoutInbox|WriterDoesNotDrain|PoisonDeliveryIsIsolated|ContendedWritesReconcile)' --report-trx --report-trx-filename p2-b5525923.trx
```

## Calendar tests

The S1 run passed 68 PostgreSQL journal tests plus the independent calendar calculation test. The S2 run passed 73 journal tests and 17 local scheduler tests. A separate filtered run included all four S2 criteria, both policies for ID 50 and a calendar replacement regression. The parked workflow used a JSON null seed and two journal instances attached to the same coordinator host. The job restart tests recreated the journal against the same database. These checks do not establish process-level failover. The scheduler EF snapshot later advanced to migration 14 and both target frameworks built successfully.

## Operations and recovery

The HTTP tests compare tenant-scoped search pages with known runs, verify tied sort keys and reject cursor reuse by a different actor or filter. One server process was killed while blocked on a table lock. The other served the rest of the original snapshot. Chromium exercised the application path prefix and checked queued, running and terminal states with per-key counts. The capacity test invoked a separate executable restored against the packed client. Outbox aggregation required a fleet grant. Event receipts cover individual destinations. A deferred disposition does not imply delivery.

The combined example ran twice with production fast starts on and off. Both tenants held an active calendar lease through the next tick. Only red emitted an audit message. The test withheld a broker confirmation, terminated the publisher and recreated the journal. Two copies of one delivery produced a single downstream write. Two supervised worker claims used a shared supplier limit. The second worker retried at the recorded eligibility time. The fixture connects those phases with the committed purchase IDs. It does not demonstrate a separately deployed, continuously running import service.

## Compatibility and regression evidence

The original #580 tip was `54b73f96`. At `83a66ee9`, 65 selected baseline cases passed on an empty database. The later `845a3f0a` baseline passed 82 selected cases, including updated capacity and cancellation behavior. There is no complete pre-implementation failing run for all 42 cases. Several new tests rely on APIs absent at the baseline. The pre-upgrade journal produced a two-generation calendar. The installed schema path advances allocator 44 to 45 and scheduler 11 through 12, 13 and 14. Both reported current after migration. The old reader retrieved both generations of the original and a new default calendar. Old host initialization refused the upgraded allocator fingerprint. The installed migration suite also passed adoption, interrupted migration, populated lease handover and restricted-role checks.

The project runs passed 60 architecture, 12 contracts, 267 platform contracts, 259 services, 27 Inspector, 79 server, 10 SDK, 66 transport, 32 scenarios and 435 core tests. These totals include reruns after correcting the release inventory, compiling the adapter README examples and separating packing from the SDK test build. Each full durable run passed 911 cases and skipped 14 dedicated fixtures. The password-authenticated case and three schema cases passed separately. Other opt-in infrastructure, child-process and unrelated benchmark cases did not count toward acceptance.

The package checks covered the license inventory, basileus, generator and step-plan consumers, the delivery template, package roles and release verification. The delivery template ran 13 tests and skipped 13 conditional cases. The product archive used the local prerelease version override. No production packages were published.

## Benchmark method

The [raw measurements and plans](../testing/evidence/p0-579/) came from the fixed Release binary at `4cc6d561`, before the later upstream capacity changes. The search code and benchmark harness did not change. This is a measurement of that binary. The final integration build received the functional and durable regression runs.

The Linux host used an Intel i9-13900K with 62 GiB of memory, five PostgreSQL 17 containers pinned to CPUs 16–20 with 256 MiB shared buffers each, and five single-processor .NET runners pinned to CPUs 21–25. Pairs ran concurrently on shared storage. Other builds and regression jobs ran during parts of the trial. Each leg used a fresh database. Pairs 0, 2 and 4 monitored first. Pairs 1 and 3 monitored second.

Queries covered exact definition, status, tag and combined filters. Each query walked all pages and compared IDs in order to the seed table before 40 warm first-page reads. The fixture populated Marten-shaped documents through the indexing trigger. It did not execute 100,000 workflow handlers. The 40 plans capture representative first-page SQL. The 700-definition runs had warm p95 between 3.32 and 4.04 ms across the five trials.

Each dispatch iteration recorded, admitted, claimed and completed one item in a single transaction. Polling fetched a 50-row failure page once per second for ten minutes. SQL calls are database statement deltas. CPU seconds cover the client and server test process, excluding PostgreSQL. Age measures elapsed time since the server's observation timestamp. It does not measure replication lag. Negative loss means more dispatches per second in the monitored leg. The median threshold is at most 5% loss per scale. The warm and polling p95 target is below 250 ms.

### 70 definitions and 10,000 runs

| Pair | Dispatch/s off → on | Loss | SQL calls off → on | CPU seconds off → on | Warm p95 ms | Poll p95 ms | Age p95 ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | 85.35 → 95.28 | -11.63% | 665,757 → 749,768 | 73.18 → 88.70 | 3.50 | 6.67 | 4.44 |
| 1 | 95.59 → 85.87 | 10.17% | 745,642 → 676,376 | 85.73 → 76.24 | 3.39 | 7.89 | 6.27 |
| 2 | 86.49 → 98.22 | -13.57% | 674,597 → 772,687 | 73.41 → 90.48 | 3.44 | 6.06 | 3.90 |
| 3 | 98.39 → 86.11 | 12.47% | 767,430 → 678,261 | 84.78 → 74.79 | 3.36 | 7.35 | 5.78 |
| 4 | 89.35 → 101.24 | -13.31% | 696,918 → 796,243 | 72.56 → 90.41 | 3.52 | 7.25 | 5.43 |

Median paired dispatch loss was -11.63%.

### 700 definitions and 100,000 runs

| Pair | Dispatch/s off → on | Loss | SQL calls off → on | CPU seconds off → on | Warm p95 ms | Poll p95 ms | Age p95 ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | 92.04 → 97.46 | -5.88% | 717,952 → 766,708 | 74.83 → 91.20 | 3.47 | 6.11 | 4.10 |
| 1 | 98.53 → 92.97 | 5.65% | 768,574 → 731,738 | 87.72 → 76.57 | 3.94 | 3.87 | 2.59 |
| 2 | 90.95 → 98.33 | -8.12% | 709,411 → 773,533 | 72.95 → 89.04 | 3.32 | 5.56 | 3.96 |
| 3 | 97.83 → 71.56 | 26.85% | 763,062 → 564,740 | 86.65 → 66.13 | 4.04 | 11.44 | 8.95 |
| 4 | 76.16 → 104.03 | -36.58% | 594,101 → 817,967 | 60.61 → 93.76 | 3.70 | 6.26 | 4.37 |

Median paired dispatch loss was -5.88%.

## Reproduce the acceptance run

Set the three service variables from the sample, `BIFROST_INSPECTOR_PLAYWRIGHT` to the Playwright CLI with Chromium installed, and `BIFROST_CAPACITY_CLIENT` to the standalone DLL. Use fresh output paths. The first command runs the benchmark and needs ten dedicated logical CPUs. The second runs the functional cases and checks the benchmark reports and JSON measurements. Omitting the benchmark directory runs the 40 functional criteria alone.

```bash
FIRST_CPU=16 bash verification/benchmarks/operations/run.sh /tmp/p0-performance
python3 verification/consumer-needs/verify.py /tmp/p0-functional /tmp/p0-performance
```

## Individual results

| ID | Layer | Test | Result |
| --- | --- | --- | --- |
| [363](https://github.com/JasperFx/wolverine/discussions/1852) | P1 | [StaleVersionRollsBack](../../tests/Bifrost.Durable.Tests/ProducerTests.Concurrency.cs#L10) | Passed at `277a9688` |
| [364](https://github.com/JasperFx/wolverine/discussions/2033) | P1 | [StreamConflictIsVisible](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.ProducerConflict.cs#L21) | Passed at `277a9688` |
| [392](https://github.com/JasperFx/wolverine/issues/556#issuecomment-2868990222) | P1 | [TenantStoreIsPinned](../../tests/Bifrost.Durable.Tests/ProducerTests.Hosting.cs#L15) | Passed at `277a9688` |
| [429](https://github.com/JasperFx/wolverine/discussions/2562) | P1 | [DomainEventsFollowSave](../../tests/Bifrost.Durable.Tests/ProducerTests.cs#L55) | Passed at `277a9688` |
| [430](https://github.com/JasperFx/wolverine/discussions/2039) | P1 | [GeneratedKeyReachesHandler](../../tests/Bifrost.Durable.Tests/ProducerTests.Concurrency.cs#L44) | Passed at `277a9688` |
| [431](https://github.com/JasperFx/wolverine/discussions/2519#discussioncomment-18487690) | P1 | [SharedConnectionIsRequired](../../tests/Bifrost.Durable.Tests/ProducerTests.cs#L85) | Passed at `277a9688` |
| [436](https://github.com/JasperFx/wolverine/discussions/2519) | P1 | [ModuleWritesAreAtomic](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Producers.cs#L18) | Passed at `277a9688` |
| [439](https://github.com/MassTransit/MassTransit/discussions/5480#discussioncomment-15399036) | P1 | [OutboxOwnerIsExplicit](../../tests/Bifrost.Durable.Tests/ProducerTests.Concurrency.cs#L74) | Passed at `277a9688` |
| [443](https://github.com/JasperFx/wolverine/discussions/2673#discussioncomment-16811093) | P1 | [AmbientScopeEnlists](../../tests/Bifrost.Durable.Tests/ProducerTests.cs#L13) | Passed at `277a9688` |
| [444](https://github.com/riverqueue/river/issues/1364) | P1 | [CompletionUsesIssuingStore](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Producers.cs#L65) | Passed at `277a9688` |
| [182](https://github.com/MassTransit/MassTransit/discussions/6269) | P2 | [PoisonDeliveryIsIsolated](../../tests/Bifrost.Durable.Tests/ProducerTests.Delivery.cs#L19) | Passed at `277a9688` |
| [433](https://github.com/MassTransit/MassTransit/discussions/6220#discussioncomment-16824673) | P2 | [ContendedWritesReconcile](../../tests/Bifrost.Durable.Tests/ProducerTests.Contention.cs#L10) | Passed at `277a9688` |
| [435](https://github.com/JasperFx/wolverine/discussions/4236) | P2 | [ApiCrashDoesNotLosePublish](../../tests/Bifrost.Durable.Tests/ProducerTests.Crash.cs#L25) | Passed at `277a9688` |
| [437](https://github.com/MassTransit/MassTransit/discussions/6208) | P2 | [OutboxWorksWithoutInbox](../../tests/Bifrost.Durable.Tests/ProducerTests.Inbox.cs#L14) | Passed at `277a9688` |
| [438](https://github.com/JasperFx/wolverine/discussions/5681) | P2 | [WriterDoesNotDrain](../../tests/Bifrost.Durable.Tests/ProducerTests.Delivery.cs#L64) | Passed at `277a9688` |
| [44](https://github.com/timgit/pg-boss/discussions/703) | S1 | [ReminderInstancesAreIndependent](../../tests/Bifrost.Durable.Tests/ScheduleJournalTests.Runtime.cs#L13) | Passed at `277a9688` |
| [51](https://github.com/restatedev/restate/issues/12#issuecomment-2331695243) | S1 | [WeeklyExceptionsRespectZone](../../tests/Bifrost.Tests/Scheduling/RuntimeCalendarTests.cs#L8) | Passed at `277a9688` |
| [65](https://github.com/apache/airflow/issues/79035) | S1 | [FirstTickRespectsActivation](../../tests/Bifrost.Durable.Tests/ScheduleJournalTests.Runtime.cs#L41) | Passed at `277a9688` |
| [71](https://github.com/restatedev/restate/issues/12#issuecomment-2845055550) | S1 | [RuntimeCronIsVersioned](../../tests/Bifrost.Durable.Tests/ScheduleJournalTests.RuntimeApi.cs#L19) | Passed at `277a9688` |
| [72](https://github.com/Arcenox-co/TickerQ/issues/860) | S1 | [ConfigurationReloadIsAtomic](../../tests/Bifrost.Durable.Tests/ScheduleJournalTests.RuntimeApi.cs#L78) | Passed at `277a9688` |
| [74](https://github.com/taskforcesh/bullmq/discussions/3541) | S1 | [ImmediateStartOccursOnce](../../tests/Bifrost.Durable.Tests/ScheduleJournalTests.Runtime.cs#L64) | Passed at `277a9688` |
| [440](https://github.com/Arcenox-co/TickerQ/issues/881) | S1 | [ScheduledInsertFollowsCommit](../../tests/Bifrost.Durable.Tests/ScheduleJournalTests.RuntimeInsert.cs#L21) | Passed at `277a9688` |
| [46](https://github.com/Arcenox-co/TickerQ/discussions/235) | S2 | [BusyMinuteIsSkipped](../../tests/Bifrost.Durable.Tests/ScheduleJournalTests.Overlap.cs#L12) | Passed at `277a9688` |
| [48](https://github.com/dbos-inc/dbos-transact-py/issues/718) | S2 | [OverlapHonorsSharedCap](../../tests/Bifrost.Durable.Tests/ScheduleJournalTests.Overlap.cs#L96) | Passed at `277a9688` |
| [50](https://github.com/Arcenox-co/TickerQ/issues/458#issuecomment-4148694758) | S2 | [PollDoesNotAccumulate](../../tests/Bifrost.Durable.Tests/ScheduleJournalTests.Overlap.cs#L17) | Passed at `277a9688` |
| [89](https://github.com/hatchet-dev/hatchet/discussions/1779) | S2 | [SingletonSurvivesParking](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.ScheduleOverlap.cs#L20) | Passed at `277a9688` |
| [14](https://github.com/danielgerlag/workflow-core/issues/1475) | O1 | [RunOrderIsStable](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.RunSearch.cs#L30) | Passed at `277a9688` |
| [56](https://github.com/riverqueue/river/issues/827#issuecomment-2776752814) | O1 | [PodTimingIsTraceable](../../tests/Bifrost.Durable.Tests/ScheduleJournalTests.Observations.cs#L15) | Passed at `277a9688` |
| [250](https://github.com/restatedev/restate/issues/4454#issuecomment-6289301679) | O1 | [ThrottlingIsTenantScoped](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.ProviderReads.cs#L13) | Passed at `277a9688` |
| [252](https://github.com/temporalio/sdk-dotnet/issues/634) | O1 | [ClientCountsMatchLedger](../../tests/Bifrost.Durable.Tests/PostgresAllocatorTests.Operations.cs#L43) | Passed at `277a9688` |
| [269](https://github.com/restatedev/restate/issues/3291) | O1 | [ProviderReasonsAreDistinct](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.ProviderReads.cs#L42) | Passed at `277a9688` |
| [270](https://github.com/inngest/inngest-js/issues/1729) | O1 | [EndpointsShareOneBudget](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.ProviderReads.cs#L87) | Passed at `277a9688` |
| [306](https://github.com/inngest/inngest/issues/2226) | O1 | [FanoutHasDisposition](../../tests/Bifrost.Durable.Tests/PostgresAllocatorTests.Operations.cs#L107) | Passed at `277a9688` |
| [309](https://github.com/elsa-workflows/elsa-core/discussions/8551) | O1 | [DrainIsObservable](../../tests/Bifrost.Durable.Tests/ProducerTests.Observations.cs#L17) | Passed at `277a9688` |
| [312](https://github.com/celery/celery/discussions/9785#discussioncomment-18635875) | O1 | [PendingIsNotUnknown](../../tests/Bifrost.Durable.Tests/PostgresAllocatorTests.Operations.cs#L14) | Passed at `277a9688` |
| [310](https://github.com/Arcenox-co/TickerQ/discussions/109#discussioncomment-14149369) | O1 | [TagsFilterWithinScope](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.RunSearch.cs#L71) | Passed at `277a9688` |
| [322](https://github.com/PrefectHQ/prefect/issues/24331) | O1 | [OriginSurvivesRetry](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.RunSearch.cs#L127) | Passed at `277a9688` |
| [325](https://github.com/dagster-io/dagster/issues/34458) | O1 | [NegativeFilterPagesCorrectly](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.RunSearch.cs#L99) | Passed at `277a9688` |
| [254](https://github.com/sidekiq/sidekiq/discussions/7120#discussioncomment-19403814) | O2 | [FrequentReadsAreBounded](../../tests/Bifrost.Durable.Tests/OperationsPerformanceTests.cs#L88) | Passed at `4cc6d561` |
| [303](https://github.com/apache/airflow/discussions/57933#discussioncomment-19130374) | O2 | [SearchScalesToSevenHundred](../../tests/Bifrost.Durable.Tests/OperationsPerformanceTests.cs#L31) | Passed at `4cc6d561` |
| [305](https://github.com/quartznet/quartznet/discussions/4043) | O2 | [ReplicasShareReadState](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.ReplicaSearch.cs#L18) | Passed at `277a9688` |
| [319](https://github.com/inngest/inngest/issues/3186) | O2 | [InspectorShowsActualState](../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Inspector.cs#L27) | Passed at `277a9688` |
