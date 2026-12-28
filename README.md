<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/brand/bifrost-lockup-dark.svg">
  <img src="docs/brand/bifrost-lockup-light.svg" alt="Bifrost" width="300">
</picture>

# Durable jobs and workflows on PostgreSQL

[![NuGet](https://badgen.net/nuget/v/LevelUp.Bifrost)](https://www.nuget.org/packages/LevelUp.Bifrost)
[![Publish NuGet](https://img.shields.io/github/actions/workflow/status/lvlup-sw/bifrost/publish.yml?label=publish)](https://github.com/lvlup-sw/bifrost/actions/workflows/publish.yml)
[![License: BSL 1.1 / Apache-2.0](https://img.shields.io/badge/License-BSL%201.1%20%2F%20Apache--2.0-007ec6)](LICENSE)

**Bifrost lets you run durable jobs and workflows with just your .NET app and PostgreSQL.** You write the steps in C#. Bifrost queues the work, handles retries, and saves progress so a workflow can pick up where it left off after a crash or a deployment.

- **[Queue background jobs](#cap-concurrent-work-with-a-bounded-pool)** and limit how many each customer can run at once.
- **[Pause a workflow](docs/src/content/docs/guide/workflow-routes.md)** for a payment, a deadline, or a human decision without tying up a worker.
- **[Run AI agents](samples/Bifrost.AgentFramework/README.md)** across many conversations in parallel while keeping each session's messages in order.

For example, the [order export workflow](samples/OrderExport/ExportWorkflows.cs) gives a reviewer 24 hours to approve a preview. If the reviewer declines or time runs out, the workflow closes without writing the CSV.

```csharp
flow.From(Preview).Then(PreviewApproval);
flow.From(PreviewApproval).IfRejectedOrTimedOut(Closed).Then(Write);
flow.From(Write).FinishWith(Closed);
```

Bifrost [checks these routes at build time](docs/src/content/docs/reference/diagnostics/agwf-agsr.md) and saves the [pending approval](docs/src/content/docs/guide/approvals.md) in PostgreSQL. Restart the app 23 hours later and the reviewer still has one hour left.

[Install Bifrost](#install) | [Try it without a database](#example) | [Documentation](https://lvlup-sw.github.io/bifrost/) | [Benchmarks](https://bifrost.lvlup.software/)

<a href="https://bifrost.lvlup.software/">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/workflow-throughput-dark.svg">
  <img src="docs/images/workflow-throughput.svg" alt="Three-step workflows/s at 2,048 and 20,000 runs respectively. Bifrost embedded 5,371.1 and 5,813.8. Bifrost.Server 4,615.7 and 5,166.4. Restate .NET 3,692.1 and 3,483.9. Restate Go 2,060.4 and 1,967.1. DBOS Go 918.0 and 1,529.5." width="960">
</picture>
</a>

[How we measured throughput and latency in v4.1.0](#benchmarks)

## Cap concurrent work with a bounded pool

Suppose 100 users request a PDF just as the nightly batch starts. Your renderer handles **10 jobs at a time**. Put both kinds of work in the same pool and set two limits.

- **Concurrency** limits the renderer to 10 active jobs across all tenants.
- **Queue capacity** lets another 50 jobs wait. Once the queue fills, callers can retry later.

With [keyed priority](#choose-a-dispatch-policy), tenants take turns. On each tenant's turn, a PDF someone is waiting for can go ahead of that tenant's queued batch work.

Use an in-memory pool for work you can afford to lose on exit. For work that must survive a restart, use PostgreSQL. If the connection drops after acceptance, retry with the same delivery key to [recover the original receipt](tests/bifrost-one-job-smoke/Program.cs).

## Choose a durable host

Both hosts store progress in PostgreSQL. Choose based on where you want your code to run.

- **[Embed Bifrost in your application](docs/src/content/docs/reference/configuration.md)** to run handlers in process. You can [commit an invoice and start its workflow in one transaction](docs/src/content/docs/guide/workflow-consumption.md#commit-with-an-invoice).
- **[Deploy Bifrost.Server](docs/src/content/docs/guide/server.md)** to let one service own the database. Teams can deploy stateless HTTP/2 workers independently, without giving them database credentials.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/execution-ownership-dark.svg">
  <img src="docs/images/execution-ownership.svg" alt="Embedded Bifrost admits on-demand and scheduled jobs to a bounded pool. A leased handler commits state and outbox messages together. The workflow can wait for approval or dispatch another job." width="960">
</picture>

**What's coming in [4.2.0](CHANGELOG.md#unreleased)**

Both hosts use the same PostgreSQL workflow engine on `main`. You can [define a portable workflow](docs/src/content/docs/guide/server.md#publish-and-run-a-portable-workflow) in C# or with the [TypeScript SDK in this checkout](contracts/sdk/README.md). A running workflow keeps its original definition when you publish a new version.

Hosts stay running by default. With [on-demand hosting](docs/operations/on-demand-hosting.md), an external controller can stop an idle host and wake it when work is due.

## Install

For a single process on .NET 10 or .NET 11, start with `LevelUp.Bifrost`.

```sh
dotnet add package LevelUp.Bifrost
```

[Declare, bind and submit a job](eng/packaging/Bifrost/README.md#declare-bind-and-submit) or [start a workflow and reconnect after a restart](docs/src/content/docs/examples/invoice-payment.md).

Add packages as the service grows.

| Package | Use it when… |
| --- | --- |
| `LevelUp.Bifrost` | You define jobs or workflows and run bounded pools in your .NET 10 or .NET 11 app. |
| `LevelUp.Bifrost.Durable` | Accepted work or paused workflows must survive restarts in an embedded .NET host. |
| `LevelUp.Bifrost.Server` | You run a stateless HTTP/2 durable coordinator and dispatcher over PostgreSQL 16+. |
| `LevelUp.Bifrost.Server.Sdk` | Your stateless worker hosts HTTP/2 job handlers, sub-step memos, and state upcasters. |
| `LevelUp.Bifrost.Quartz` | You run scheduled work alongside on-demand pools. |
| `LevelUp.Bifrost.AspNetCore` | You host an embedded job or workflow service over HTTP. |
| `LevelUp.Bifrost.Client` | Your app calls a Bifrost service in another process. |
| `LevelUp.Bifrost.Agents` | Workflows call LLMs and need reproducible audit trails. |

The [package reference](docs/src/content/docs/reference/packages.md) covers Aspire, the Inspector, knowledge and MCP tools, contracts, and the schema and recovery tools.

**Planning an upgrade from 4.1.0 to 4.2.0?** Finish or cancel runs stored in Marten documents before the [database migration](docs/operations/service-release.md#cut-over-from-410-to-420). The two host versions cannot share a database. Pair `LevelUp.Bifrost` 4.2.0 with `LevelUp.Bifrost.Contracts` 0.32.0. The [upgrade notes](docs/handoffs/2026-12-27-package-contents-consumer-upgrade.md) cover the priority queue move and the removal of `Bifrost.Rag`.

## Choose a dispatch policy

When a worker becomes available, the pool's [dispatch policy](docs/src/content/docs/guide/dispatch-policy.md) decides which job runs next.

| If you want to… | Choose |
| --- | --- |
| Start the oldest eligible job first | FIFO |
| Pick the highest-ranked job across the whole pool | Exact priority |
| Trade precise ordering for throughput by sampling a few queues | Relaxed priority |
| Give tenants or chat sessions fair turns and limit concurrency for each | Keyed |
| Give each tenant a turn and prioritize interactive requests within that turn | Keyed priority |

## Schedules

Use [Quartz](src/Bifrost.Quartz/README.md#schedule-behavior) to run a job once, at regular intervals, or on a cron schedule. Scheduled jobs share the same pool limits as work your users submit. You decide what happens if a run is missed or the queue is full. [Try the scheduling sample](samples/Bifrost.RuntimeParity/README.md).

## Example

Run the [invoice example](samples/Bifrost.SleepAndSignals/README.md) from a source checkout. It uses a simulated clock and an in-memory test harness, so you need neither a database nor a mail account.

```sh
dotnet run --project samples/Bifrost.SleepAndSignals
```

The first invoice shows why it helps to save progress. The reminder email goes out, then the ledger write fails. On retry, the [handler](samples/Bifrost.SleepAndSignals/SendReminder.cs) reads the email receipt it saved with `context.RunAsync` and retries the write. Look for `1 e-mail, 2 ledger attempts` and a final `PASS`.

The [walkthrough](docs/src/content/docs/guide/first-workflow.md) covers a duplicate payment and an overdue invoice. To test recovery across processes, [reopen a saved run with PostgreSQL](docs/src/content/docs/examples/invoice-payment.md).

The [Agent Framework sample](samples/Bifrost.AgentFramework/README.md) runs one turn per chat session at a time while other sessions keep moving. It also runs offline.

```sh
dotnet run -c Release --project samples/Bifrost.AgentFramework
```

See the [agents guide](docs/src/content/docs/guide/agents.md) for model selection and session management.

## Benchmarks

These charts show the **v4.1.0 baseline**. The workflow test timed Bifrost from submission through completion. Restate and DBOS started with queued work. The [current benchmark harness](benchmarks/engines/postgres-dispatch/) adds [checks for comparable test conditions](docs/architecture/invariants/U-20-benchmark-parity.md), including a durable checkpoint after each workflow step.

### Workflow throughput

At 20,000 three-step workflows, **Bifrost.Server completed 5,166.4 workflows/s** over HTTP/2 (`5,046.8` to `5,215.0/s` across the five rounds). Restate .NET completed **3,483.9/s**, Restate Go **1,967.1/s** and DBOS Go **1,529.5/s**.

At 2,048 workflows, **Bifrost.Server led Restate .NET by 4,615.7 to 3,692.1 workflows/s**. Embedded Bifrost led both sizes (`5,371.1/s` and `5,813.8/s`) with the [shared kernel](docs/src/content/docs/reference/configuration.md) enabled. [Workflow results](docs/architecture/benchmarks/postgres-dispatch-2026-12-16-v4.1.0-summary.csv)

### Job throughput

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/benchmark-snapshot-dark.svg">
  <img src="docs/images/benchmark-snapshot.svg" alt="Median durable jobs per second across five rounds. Bifrost FIFO (Embedded, PostgreSQL 16) 25,833, Bifrost Relaxed (Embedded, PostgreSQL 16) 15,123, Bifrost.Server (HTTP/2, PostgreSQL 16) 14,144, Bifrost KeyedRelaxed (Embedded, per-key limits) 12,725, Restate 1.8.1 (Go SDK, RocksDB) 5,697, Restate 1.8.1 (.NET SDK, RocksDB) 5,224, DBOS 1.10.0 (Go SDK, PostgreSQL 16) 4,069." width="960">
</picture>

In the [20,000-job comparison](docs/architecture/benchmarks/postgres-dispatch-2026-12-16-v4.1.0-summary.csv), embedded FIFO drained **25,833 jobs/s**. Over HTTP/2, Bifrost.Server drained **14,144 jobs/s**, 2.71× the throughput of Restate’s .NET worker and 2.48× its Go worker.

### Job latency

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/job-latency-dark.svg">
  <img src="docs/images/job-latency.svg" alt="Job p99 in milliseconds at 100, 1,000 and 4,000 jobs/s. Bifrost.Server 6.57, 8.95, 42.89. Restate .NET 6.89, 10.85, 130.33. DBOS Go 1,012.55, 1,089.51, 1,576.58." width="960">
</picture>

At [1,000 jobs/s](docs/architecture/benchmarks/postgres-dispatch-2026-12-16-v4.1.0-latency-summary.csv), p99 latency was **8.95 ms for Bifrost.Server**, **10.85 ms for Restate .NET** and **1,089.51 ms for DBOS Go**. Bifrost.Server had the lowest p99 at all three arrival rates (100, 1,000 and 4,000 jobs/s).

### Test conditions

The [baseline report](docs/architecture/benchmarks/2026-12-16-v4.1.0-t2-baseline.md) gives the median of five rounds on December 16, 2026. The harness randomized engine order on one Azure `Standard_FX8mds_v2` host with two CPUs for storage and two for workers. Bifrost v4.1.0 (`09885fca`) and DBOS Go 1.10.0 used PostgreSQL 16. Restate 1.8.1 used RocksDB.

Download the individual [throughput](docs/architecture/benchmarks/postgres-dispatch-2026-12-16-v4.1.0-unified.csv) and [latency](docs/architecture/benchmarks/postgres-dispatch-2026-12-16-v4.1.0-latency.csv) results as CSV files.

## Licensing

You can run Bifrost in your own internal or customer-facing applications at any scale without a license key or fee.

- **[Apache-2.0](LICENSE-APACHE)** covers the wire contracts, the TypeScript SDK, `LevelUp.Bifrost.Client`, `LevelUp.Bifrost.Server.Sdk`, `LevelUp.Bifrost.Templates`, and `LevelUp.Bifrost.Aspire`.
- **[BSL 1.1](LICENSE)** covers the core runtime, `LevelUp.Bifrost.Server`, the Inspector, and the other packages listed in the license. You can self-host the server. The license restricts redistribution as a framework and offering Bifrost to third parties as a managed service or deployment platform. Each version converts to Apache-2.0 four years after publication.
- **Third-party components** keep their own licenses, listed in [THIRD-PARTY-NOTICES.txt](THIRD-PARTY-NOTICES.txt). New dependencies must pass `scripts/check-licenses.py`.

See [NOTICE](NOTICE), [TRADEMARKS.md](TRADEMARKS.md) and [CONTRIBUTING.md](CONTRIBUTING.md).

## Build and contribute

Install a .NET SDK that matches [global.json](global.json). From the repository root, build and test the solution.

```sh
dotnet build bifrost.slnx -c Release
dotnet test --solution bifrost.slnx -c Release
```

See the [execution mode comparison](docs/src/content/docs/learn/comparison.md), [local CI guide](docs/operations/local-ci.md), and [releases](https://github.com/lvlup-sw/bifrost/releases).
