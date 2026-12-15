# What 500 GitHub accounts tell us about durable workflows

15 December 2026 · [Filter the 500 accounts](2026-12-15-github-consumer-catalog.csv) · [Compare 38 capabilities](2026-12-15-github-capability-counts.csv) · [Earlier issue study](2026-12-15-github-consumer-needs.md)

**Start with a scheduled import that runs longer than its interval.** A [TickerQ user polling SQS](https://github.com/Arcenox-co/TickerQ/issues/458#issuecomment-4148694758) describes a poll that can occupy twenty scheduled intervals. [Another user](https://github.com/Arcenox-co/TickerQ/discussions/235) asks to skip minute ticks while a previous execution is busy. A [DBOS user](https://github.com/dbos-inc/dbos-transact-py/issues/718) combines overlap prevention with a shared queue limit. This is a specific behavior we can demonstrate, test and ask about across products.

The sample covers **500 distinct GitHub account IDs, 473 threads and 41 repositories**. The new pass added **326 accounts**, all from issue comments or Discussions. The remaining 174 come from the [original 30](https://github.com/lvlup-sw/bifrost/blob/abc6892a8dd036a691963dd8332efb68fadb98b9/docs/research/2026-12-14-bifrost-interview-candidates.csv) and [the next 144](2026-12-15-github-consumer-needs.csv). Use the combined catalog on its own to avoid counting the previous lists twice.

## What to build or test first

| Experiment | Evidence from developers | What to measure |
| --- | --- | --- |
| 1. Make overlap policy visible | The scheduling examples above and a [request for limits per tenant and import type](https://github.com/Arcenox-co/TickerQ/issues/99#issuecomment-3146506528) | Hold an import open for twenty ticks. Compare skipping, retaining one pending occurrence and queueing all. Restart halfway through. Show the disposition of every tick and how long a second tenant waits. Start with the [schedule tests](../../tests/Bifrost.Durable.Tests/ScheduleJournalTests.Fairness.cs). |
| 2. Explain why work is waiting | A [Temporal operator](https://github.com/temporalio/temporal/issues/1507#issuecomment-2449447767) shares workers between interactive and bulk work. A [Restate user](https://github.com/restatedev/restate/issues/4454#issuecomment-6289301679) wants to expose throttling to users. [BullMQ test jobs](https://github.com/taskforcesh/bullmq/discussions/2995) require compatible machines. | Distinguish an unavailable worker, an exhausted quota and a priority decision. Show the blocking key and time waiting without disclosing another tenant’s data. Compare with [dispatch policy](../src/content/docs/guide/dispatch-policy.md). |
| 3. Demonstrate a safe handoff from a web request | A [Wolverine application](https://github.com/JasperFx/wolverine/discussions/5681) needs write-only API nodes. A [DBOS commerce team](https://github.com/dbos-inc/dbos-transact-ts/issues/1436#issuecomment-6590831111) relies on commit order. A [MassTransit discussion](https://github.com/MassTransit/MassTransit/discussions/6269) asks what a rejected message blocks. | Roll back the business write, then commit a second request and kill the API before delivery. Count committed jobs, downstream writes and blocked ordering keys. Ask whether ordering is per entity or global. |
| 4. Exercise shutdown and recovery under load | An [Inngest operator](https://github.com/inngest/inngest/discussions/3718#discussioncomment-19140465) reports new steps starting after termination begins. A [DBOS user](https://github.com/dbos-inc/dbos-transact-py/issues/785#issuecomment-5031556074) wants to stop claims while work drains. An [Elsa evaluator](https://github.com/elsa-workflows/elsa-core/discussions/8551) describes work invisible before pickup. | Track accepted, claimed and completed work separately through graceful termination and abrupt death. Capture duplicate effects at the receiver. Recovery has 25 problem reports alongside three direct requests. A ranking by requests alone would miss it. |

These experiments are proposals. The reports describe particular environments and versions. Reproduce the behavior on Bifrost before making a product claim.

## Who to learn from

Each account has one classification. It describes the most useful next step based on the public post.

| Classification | Accounts | Selection rule |
| --- | ---: | --- |
| Adoption candidate | 14 | A .NET workload or evaluation with PostgreSQL, Npgsql or Marten evidence and a relevant integration decision. Stack fit is provisional. |
| Interview candidate | 147 | A concrete workload, constraint, workaround or evaluation that supports a focused follow-up. |
| Product evidence | 339 | A specific failure, integration question or proposed behavior useful for product design. Includes examples with limited deployment context. |

**First conversations.** Start with these adoption candidates. Each link opens the author’s own evidence. The CSV includes profiles and suggested questions for all three groups.

| Account | Context | Question |
| --- | --- | --- |
| [OlegUfaev](https://github.com/JasperFx/wolverine/discussions/4961) | Reusing a registered PostgreSQL data source | Which connection settings must carry over from the application host? |
| [davidlahuta](https://github.com/JasperFx/wolverine/issues/556#issuecomment-2868990222) | Separate tenant databases in ASP.NET Core | What would you need to remove the host per tenant? |
| [bealtis](https://github.com/HangfireIO/Hangfire/issues/1025#issuecomment-3743580555) | A second job start visible in logs only | What proof would help reconcile the dashboard with the receiver? |
| [azamat-kholturaev](https://github.com/JasperFx/wolverine/discussions/2562) | EF Core, PostgreSQL and RabbitMQ | How do you verify that rolling back a business write also prevents publication? |

Ten of the fourteen adoption candidates reported a problem without asking for a capability directly. Check current versions, later replies, stack fit and preferred contact channels before approaching anyone. The labels do not imply interest, permission to promote, or endorsement. No outreach was sent.

## Independent accounts by primary capability

**Request** includes a stated desired behavior, a proposal or a question asking how to achieve it. **Reported need** covers failures, workarounds and operating constraints where we inferred the capability. The two columns are exclusive. Each author contributes to one primary capability even when they mention several. The counts therefore understate secondary needs. The last column counts repositories represented by direct requests.

| Capability | Requesters | Reported need only | Total accounts | Repositories with requests |
| --- | ---: | ---: | ---: | ---: |
| Calendar scheduling | 15 | 18 | 33 | 8 |
| Worker routing and capacity | 14 | 10 | 24 | 11 |
| SDK and transport interoperability | 14 | 5 | 19 | 11 |
| Run inspection and intervention | 12 | 14 | 26 | 8 |
| Rate limits and backpressure | 11 | 2 | 13 | 6 |
| Storage backends | 10 | 5 | 15 | 8 |
| Versioning and upgrades | 9 | 13 | 22 | 8 |
| Transactional dispatch | 9 | 7 | 16 | 5 |
| Fair dispatch and priority | 9 | 2 | 11 | 6 |
| Deadlines and timers | 8 | 7 | 15 | 7 |
| Workflow composition | 8 | 2 | 10 | 6 |
| History retention and cleanup | 7 | 9 | 16 | 6 |
| Authorization and identity | 7 | 5 | 12 | 6 |
| Dynamic definitions and configuration | 7 | 3 | 10 | 5 |
| Event delivery and ordering | 6 | 8 | 14 | 6 |
| Concurrency limits | 6 | 6 | 12 | 6 |
| Logs and tracing | 5 | 11 | 16 | 5 |
| Retry policy | 5 | 9 | 14 | 5 |
| Cancellation and shutdown | 5 | 4 | 9 | 5 |
| Failure handling and propagation | 5 | 4 | 9 | 5 |
| State and persistence | 5 | 4 | 9 | 3 |
| Metrics and alerts | 5 | 3 | 8 | 5 |
| Batching and coalescing | 5 | 2 | 7 | 5 |
| APIs and client controls | 5 | 1 | 6 | 5 |
| .NET hosting and dependency injection | 4 | 7 | 11 | 4 |
| Tenant isolation | 4 | 3 | 7 | 4 |
| Streaming and progress | 4 | 1 | 5 | 4 |
| Crash recovery and failover | 3 | 25 | 28 | 2 |
| Testing and local development | 3 | 13 | 16 | 3 |
| Payloads and serialization | 3 | 5 | 8 | 3 |
| Replay and determinism | 3 | 3 | 6 | 2 |
| Signals and waits | 3 | 3 | 6 | 3 |
| Agent tools and sessions | 3 | 2 | 5 | 1 |
| Deduplication and effect safety | 2 | 13 | 15 | 2 |
| Throughput and latency | 2 | 12 | 14 | 2 |
| Database efficiency | 1 | 17 | 18 | 1 |
| Self-hosting and deployment | 1 | 8 | 9 | 1 |
| Resource usage | 0 | 6 | 6 | 0 |
| **Total** | **228** | **272** | **500** | **—** |

## How to interpret and refresh this catalog

The full set includes 162 issue openers, 116 issue comments, 152 Discussion openers and 70 Discussion replies. Of the 326 additions, 104 came from issue comments and 222 from Discussions. The public posts span January 2023 through December 2026. Post date refers to the linked primary evidence. Some earlier accounts have additional links in Related evidence.

1. Start with the previous studies and the [benchmark inventory](../architecture/benchmarks/postgres-dispatch-comparison.md). Expand to adjacent queues, workflow engines, agents and data orchestrators. For the new pass, use the GitHub GraphQL repository connections. Take up to 45 issues by descending comment count updated since January 2024 and the last 25 comments on each. Take up to 50 recently updated Discussions, the first six comments and first three replies per comment. Keep organization Discussion links intact and use the backing repository for grouping.
2. Screen public contributions dated 2023 onward. Exclude owners, members, collaborators and obvious automated accounts. Allow contributors describing their own use cases. First-person language and operating details help find candidates. Select a concrete constraint, failure or behavior from the author’s own post. Exclude generic votes, promotional pitches and offers to fix an issue without a use case. A reply can come from the thread opener. Its permalink identifies the evidence used.
3. Resolve handles to GitHub account IDs before merging. Count a person’s strongest example once and keep corroborating links on that row. The snapshot returned 500 unique IDs. One account is a proxy for one developer. Multiple accounts per person, people on the same team and unrelated users describing the same bug can all affect independence. The selection favors English-language, recent, actively discussed problems. These counts measure this sample only.
4. For each update, recheck the linked evidence, classify the primary need and review changes to the shortlist. Questions are suggested prompts, with shared questions for common capabilities. Keep unresolved status, adoption interest and willingness to pay separate from the evidence. This pass did not check the latest resolution of every thread.

### Recalculate in a spreadsheet

Import the catalog CSV and create a pivot table with **Capability** as rows, **Signal** as columns and **distinct count of GitHub handle** as values. Use **Classification** for a second breakdown. Filter to Request and count distinct Repository values to measure breadth. Before publishing, verify that the number of unique handles equals the number of rows and reconcile account IDs again if any handles changed.
