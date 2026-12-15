# Bifrost fit and feature priorities for GitHub stack 579

15 December 2026 · [500 individual assessments](2026-12-15-stack-579-fit.csv) · [38 capability totals](2026-12-15-stack-579-capabilities.csv) · [Roadmap with assessment IDs and acceptance tests](2026-12-15-stack-579-roadmap.csv)

**Start with PostgreSQL transaction integration, a view explaining blocked work and schedule overlap controls.** The three areas cover 42 distinct accounts, including 29 explicit requests. They build on code already in the stack. Run reliability and database measurements alongside them before making adoption claims.

The assessment covers stack #579 through [PR #577 at fcaf8733](https://github.com/lvlup-sw/bifrost/tree/fcaf8733fe4151f359362d780ff9d6bf8a74f513). Its lower layers are [#573](https://github.com/lvlup-sw/bifrost/pull/573), [#574](https://github.com/lvlup-sw/bifrost/pull/574) and [#576](https://github.com/lvlup-sw/bifrost/pull/576). The assessment excludes the subsequent changes in [PR #580](https://github.com/lvlup-sw/bifrost/pull/580). See the [P0 implementation proposal](../plans/2026-12-15-stack-579-p0.md) for the updated starting point. The fit CSV links each author’s evidence and the relevant file at the assessed commit.

## Coverage

| Evidence | Supported | Partial | Missing | Total |
| --- | ---: | ---: | ---: | ---: |
| Explicit request | 53 | 117 | 58 | 228 |
| Need inferred from a report | 47 | 141 | 84 | 272 |
| **All accounts** | **100** | **258** | **142** | **500** |

**Supported** means an existing public path addresses the cataloged behavior in the stated scope. **Partial** means a narrower mechanism exists, the application must supply integration or a requested guarantee still needs validation. **Missing** means I found no matching public path for the core requirement. For missing entries, the source link shows the closest boundary I reviewed. It cannot prove absence.

This is a source and test review. I did not execute the 500 workloads. Named integrations, runtime versions and operating constraints count when material to the request. A PostgreSQL engine cannot by itself resolve a Redis broker failure or migrate an Elsa database. The 142 missing rows include such ecosystem-specific requests. The 20% direct fit describes this deliberately friction-heavy sample. It is not a market coverage estimate.

## What the stack already delivers

| Developer need | Answer at the stack tip |
| --- | --- |
| [Meter an inline call](https://github.com/restatedev/restate/issues/5060) | [Operation grants](https://github.com/lvlup-sw/bifrost/blob/fcaf8733fe4151f359362d780ff9d6bf8a74f513/tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Operations.cs) charge explicit calls and reuse completed results. A hidden transport retry can still issue a second request. |
| [Group events without an extra service](https://github.com/restatedev/restate/issues/3291#issuecomment-3661654280) | [Keyed batch tests](https://github.com/lvlup-sw/bifrost/blob/fcaf8733fe4151f359362d780ff9d6bf8a74f513/tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Batches.cs) cover bounded standalone batches with individual member outcomes. Age seals a batch without guaranteeing its start time. |
| [Reserve capacity and borrow idle slots](https://github.com/inngest/inngest/issues/4345) | [Exact rotation](https://github.com/lvlup-sw/bifrost/blob/fcaf8733fe4151f359362d780ff9d6bf8a74f513/docs/src/content/docs/guide/dispatch-policy.md) supports tenant and nested key floors and ceilings. Loans return on release without preempting running jobs. |
| [Start the next eligible child immediately](https://github.com/dbos-inc/dbos-transact-golang/issues/580) | [First-child recovery tests](https://github.com/lvlup-sw/bifrost/blob/fcaf8733fe4151f359362d780ff9d6bf8a74f513/tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.FirstChild.cs) cover commit-ordered completion and refill. Use one child definition per selection node and up to 128 outstanding calls. |
| [Catch nondeterministic orchestration code](https://github.com/Azure/durabletask/issues/1301) | [Imperative compiler checks](https://github.com/lvlup-sw/bifrost/blob/fcaf8733fe4151f359362d780ff9d6bf8a74f513/src/Bifrost.Generators/Services/Imperative/ImperativeDeterminism.cs) reject prohibited operations inside supported durable bodies. External handlers are outside that check. |
| [Commit work with business data](https://github.com/hangfire-postgres/Hangfire.PostgreSql/issues/400#issuecomment-2812452707) | [Caller-owned admission](https://github.com/lvlup-sw/bifrost/blob/fcaf8733fe4151f359362d780ff9d6bf8a74f513/tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.CallerTransaction.cs) supports explicit PostgreSQL transactions. EF event extraction, bus routing and ambient enlistment are separate concerns. |

The [stack verification report](https://github.com/lvlup-sw/bifrost/blob/fcaf8733fe4151f359362d780ff9d6bf8a74f513/docs/research/2026-12-15-workload-verification.md) records a combined crash exercise with eight receipts and five supplier calls. Its measurements are specific to that fixture.

## Roadmap

I grouped related partial and missing rows by the change worth investigating. I ranked the build candidates by distinct explicit requests, using adoption fit, breadth and the size of the remaining change to break ties. A direct request for a commercial SDK or unrelated storage engine goes to discovery. Operational incidents can justify immediate testing even when the author did not propose a feature.

Each row belongs to at most one area. These groups cover 181 accounts with unmet needs, including 99 explicit requests and all ten adoption candidates with gaps. The remaining 219 are marked Unscheduled. The capability totals retain all 500 accounts. A proposed test addresses one part of each area and does not close every associated row.

| Sequence | Area | Accounts | Requests | Adoption candidates | First test or decision |
| --- | --- | ---: | ---: | ---: | --- |
| Build now | PostgreSQL and EF transaction integration | 16 | 10 | 6 | Stage a workflow in an EF-owned PostgreSQL transaction. Prove rollback, replay after lost commit acknowledgment and generated ID propagation. |
| Build now | Search and explain blocked work | 16 | 10 | 0 | Join receipt, grant and capacity reads behind a scoped client API. Show queue reason, oldest wait and earliest known retry. |
| Build now | Runtime calendars and overlap controls | 10 | 9 | 0 | Add per-schedule skip-if-active and keep-one-pending modes. Preserve the decision across restart and deployment. |
| Next | Deadlines and retry policy | 12 | 8 | 0 | Carry an absolute deadline across retries and child starts. Reject impossible budgets before dispatch and expose the terminal reason. |
| Next | Graceful drain and operator recovery | 15 | 7 | 1 | Stop new claims, finish eligible attempts to a cutoff, then reconcile or return leases. Test a blocked handler and a lost callback. |
| Next | Shared provider limits and ordering | 9 | 6 | 0 | Test joint user and supplier budgets and a shared cooldown. Evaluate ordered delivery separately from priority. |
| Later | Run traces and failure details | 15 | 6 | 0 | Export one run with correlated step errors, attempt IDs and redacted trace context. Test terminal failure and retry. |
| Later | Retention and export | 11 | 6 | 0 | Preview eligible archival records by tenant, retain review evidence and protect active runs. Test cleanup at volume. |
| Later | Upgrade checks and compatible routing | 10 | 6 | 0 | Compare candidate definitions with retained runs before rollout. Block an incompatible removal and rehearse rollback. |
| Later | Placement and scaling | 6 | 3 | 0 | Expose a scaling example using runnable demand. Test mixed worker capabilities before adding placement rules. |
| Later | Resumable results and progress | 5 | 3 | 0 | Resume from a cursor across reconnects. Ask whether workflow transitions suffice before persisting model deltas. |
| Validate now | Database and latency validation | 21 | 2 | 3 | Measure pool exhaustion, idle traffic, WAL and first-start latency. Compare 10k and 50k backlogs with identical worker counts. |
| Validate now | Delivery and effect reconciliation | 11 | 2 | 0 | Kill a worker after the receiver commits. Count unique writes, retries and uncertain outcomes with and without receiver deduplication. |
| Discovery | Cross-language and SDK discovery | 12 | 11 | 0 | Test one non-.NET submission and result round trip. Separate demand for clients from demand for native workers. |
| Discovery | Storage portability discovery | 12 | 10 | 0 | Interview teams about local SQLite, payload offload and managed PostgreSQL restrictions separately before choosing a backend. |

### First three deliverables

1. **Transaction integration.** Six adoption candidates fall in this area. Start with the seven rows about EF or module enlistment (429–431, 436, 439, 440, 443). [One application](https://github.com/JasperFx/wolverine/discussions/2562) expects domain events to follow an EF commit. [Another](https://github.com/JasperFx/wolverine/discussions/2039) needs generated fields. Publish a minimal adapter and test commit, rollback and host loss. Keep [poison-message ordering](https://github.com/MassTransit/MassTransit/discussions/6269) and [per-tenant database routing](https://github.com/JasperFx/wolverine/issues/556#issuecomment-2868990222) as separate design decisions.
2. **Blocked work.** Seven rows address the inspection path directly (250, 252, 254, 269, 270, 306, 309). Six are explicit requests. Combine [tenant and key capacity reads](https://github.com/lvlup-sw/bifrost/blob/fcaf8733fe4151f359362d780ff9d6bf8a74f513/src/Bifrost.Durable/Allocation/PostgresAllocator.CapacityAdministration.cs) with [individual operation status](https://github.com/lvlup-sw/bifrost/blob/fcaf8733fe4151f359362d780ff9d6bf8a74f513/src/Bifrost.Durable/Workflow/Supervisor/DurableOperationAdministration.cs). Distinguish saturation, provider throttling, delayed retries and absent workers. A caller must never see another tenant’s backlog. Only show a start estimate when the constraint has a known expiry.
3. **Overlapping schedules.** Four independent requests ask specifically for overlap or singleton behavior ([46](https://github.com/Arcenox-co/TickerQ/discussions/235), [48](https://github.com/dbos-inc/dbos-transact-py/issues/718), [50](https://github.com/Arcenox-co/TickerQ/issues/458#issuecomment-4148694758), [89](https://github.com/hatchet-dev/hatchet/discussions/1779)). Existing [missed-tick policies](https://github.com/lvlup-sw/bifrost/blob/fcaf8733fe4151f359362d780ff9d6bf8a74f513/src/Bifrost/Services/ScheduleDefinition.cs) handle downtime. A concurrency limit can still leave queued ticks. Hold one run across twenty ticks and a restart. Assert the exact skipped count and ensure the keep-one mode releases one successor.

### Adoption conversations

Of 14 provisional .NET and PostgreSQL candidates, four have direct matches, eight have partial matches and two have missing requirements. Start by showing the working path to the first four. For everyone else, lead with the constraint and ask what would establish fit.

| ID | Account | Fit | Boundary |
| --- | --- | --- | --- |
| 1 | [OlegUfaev](https://github.com/JasperFx/wolverine/discussions/4961) | Supported | [Supplied data source factory shares the DI instance with Wolverine](https://github.com/lvlup-sw/bifrost/blob/fcaf8733fe4151f359362d780ff9d6bf8a74f513/tests/Bifrost.Durable.Tests/DurableDataSourceFactoryTests.cs) |
| 96 | [Cfun1](https://github.com/hangfire-postgres/Hangfire.PostgreSql/issues/414#issuecomment-3686664322) | Partial | [Health reports storage failure but startup may require a current store](https://github.com/lvlup-sw/bifrost/blob/fcaf8733fe4151f359362d780ff9d6bf8a74f513/src/Bifrost.Durable/README.md) |
| 124 | [alefcarlos](https://github.com/hangfire-postgres/Hangfire.PostgreSql/issues/372#issuecomment-2957359814) | Partial | [Configure pools but investigate GCP timeouts externally](https://github.com/lvlup-sw/bifrost/blob/fcaf8733fe4151f359362d780ff9d6bf8a74f513/tests/Bifrost.Durable.Tests/DurableDataSourceFactoryTests.cs) |
| 125 | [ivan-m-aspion](https://github.com/hangfire-postgres/Hangfire.PostgreSql/issues/431#issuecomment-7033552525) | Partial | [Pool settings exist without concurrent submission exhaustion guarantees](https://github.com/lvlup-sw/bifrost/blob/fcaf8733fe4151f359362d780ff9d6bf8a74f513/tests/Bifrost.Durable.Tests/DurableDataSourceFactoryTests.cs) |
| 157 | [bealtis](https://github.com/HangfireIO/Hangfire/issues/1025#issuecomment-3743580555) | Supported | [Inspect actual grants and expirations by work identity](https://github.com/lvlup-sw/bifrost/blob/fcaf8733fe4151f359362d780ff9d6bf8a74f513/tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.AttemptHistory.cs) |
| 158 | [farisdzafic](https://github.com/Arcenox-co/TickerQ/discussions/145#discussioncomment-14043309) | Supported | [Re-registering an identical scoped calendar returns Duplicate](https://github.com/lvlup-sw/bifrost/blob/fcaf8733fe4151f359362d780ff9d6bf8a74f513/tests/Bifrost.Durable.Tests/ScheduleJournalTests.cs) |
| 182 | [pentest30](https://github.com/MassTransit/MassTransit/discussions/6269) | Missing | [Caller transaction support does not prescribe broker poison-message ordering](https://github.com/lvlup-sw/bifrost/blob/fcaf8733fe4151f359362d780ff9d6bf8a74f513/src/Bifrost.Durable/Workflow/WorkflowTransactions.CallerOwned.cs) |
| 329 | [gimmickj](https://github.com/restatedev/restate/issues/4763) | Supported | [First-party .NET host, client and Aspire on PostgreSQL within current target frameworks](https://github.com/lvlup-sw/bifrost/blob/fcaf8733fe4151f359362d780ff9d6bf8a74f513/docs/src/content/docs/guide/server.md) |
| 363 | [Ermesx](https://github.com/JasperFx/wolverine/discussions/1852) | Missing | [No EF saga row-version mapping](https://github.com/lvlup-sw/bifrost/blob/fcaf8733fe4151f359362d780ff9d6bf8a74f513/src/Bifrost.Durable/Workflow/WorkflowTransactions.CallerOwned.cs) |
| 364 | [KorzhovAlexander](https://github.com/JasperFx/wolverine/discussions/2033) | Partial | [Caller transaction exists but application resolves Marten stream conflicts](https://github.com/lvlup-sw/bifrost/blob/fcaf8733fe4151f359362d780ff9d6bf8a74f513/src/Bifrost.Durable/Workflow/WorkflowTransactions.CallerOwned.cs) |
| 392 | [davidlahuta](https://github.com/JasperFx/wolverine/issues/556#issuecomment-2868990222) | Partial | [Resolve a host data source but route tenant databases externally](https://github.com/lvlup-sw/bifrost/blob/fcaf8733fe4151f359362d780ff9d6bf8a74f513/tests/Bifrost.Durable.Tests/DurableDataSourceFactoryTests.cs) |
| 415 | [vadim-kupovykh](https://github.com/hangfire-postgres/Hangfire.PostgreSql/issues/348#issuecomment-1973014252) | Partial | [Published profiles differ from the requested backlog and job duration](https://github.com/lvlup-sw/bifrost/blob/fcaf8733fe4151f359362d780ff9d6bf8a74f513/docs/research/2026-12-15-workload-verification.md) |
| 429 | [azamat-kholturaev](https://github.com/JasperFx/wolverine/discussions/2562) | Partial | [Explicit PostgreSQL admission exists without automatic EF domain-event capture](https://github.com/lvlup-sw/bifrost/blob/fcaf8733fe4151f359362d780ff9d6bf8a74f513/tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.CallerTransaction.cs) |
| 430 | [b564518128](https://github.com/JasperFx/wolverine/discussions/2039) | Partial | [Pass generated values explicitly before commit rather than automatic EF side effects](https://github.com/lvlup-sw/bifrost/blob/fcaf8733fe4151f359362d780ff9d6bf8a74f513/tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.CallerTransaction.cs) |

## Counting rules

The [source catalog](2026-12-15-github-consumer-catalog.md) uses one primary need per GitHub account. Its 500 distinct account IDs are a proxy for independent developers. The method cannot establish independent employers or rule out multiple accounts per person. Each fit row preserves its original classification, signal and permalink. Row IDs identify this assessment only.

For any capability, unmet accounts equal partial plus missing. Unmet requests count just those unmet rows whose signal is Request. For example, recovery has 27 unmet accounts but only two explicit unmet requests. Inspection has 26 unmet accounts and twelve explicit unmet requests. Use both measures and inspect the linked rows before deciding what to ship. The roadmap crosses capability boundaries, so adding roadmap totals to capability totals would count accounts twice.
