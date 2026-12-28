<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/brand/bifrost-lockup-dark.svg">
  <img src="docs/brand/bifrost-lockup-light.svg" alt="Bifrost" width="300">
</picture>

# Durable jobs and workflows on PostgreSQL

[![NuGet](https://badgen.net/nuget/v/LevelUp.Bifrost)](https://www.nuget.org/packages/LevelUp.Bifrost)
[![Publish NuGet](https://img.shields.io/github/actions/workflow/status/lvlup-sw/bifrost/publish.yml?label=publish)](https://github.com/lvlup-sw/bifrost/actions/workflows/publish.yml)
[![License: BSL 1.1 / Apache-2.0](https://img.shields.io/badge/License-BSL%201.1%20%2F%20Apache--2.0-007ec6)](LICENSE)

**Bifrost is a .NET library for jobs and workflows that need to outlive the process that started them.** You set limits on how much work runs at once. Bifrost saves progress in PostgreSQL so your application can pick up where it left off after a restart.

Suppose your app sends an invoice reminder, but the ledger times out before it records the reminder. In the example below, the job reuses the saved email receipt and retries the write. **Two ledger attempts, one email.** The workflow can then wait days for payment without tying up a worker.

[Run the invoice example](#example) · [Read the docs](https://lvlup-sw.github.io/bifrost/) · [Explore the benchmarks](https://bifrost.lvlup.software/)

<a href="https://bifrost.lvlup.software/">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/workflow-throughput-dark.svg">
  <img src="docs/images/workflow-throughput.svg" alt="Three-step workflows/s at 2,048 and 20,000 runs respectively. Bifrost embedded 5,371.1 and 5,813.8. Bifrost.Server 4,615.7 and 5,166.4. Restate .NET 3,692.1 and 3,483.9. Restate Go 2,060.4 and 1,967.1. DBOS Go 918.0 and 1,529.5." width="960">
</picture>
</a>

[How we measured throughput and latency in v4.1.0](#benchmarks)

## Cap concurrent work with a bounded pool

Say 100 users request a PDF as the nightly batch starts, and your renderer handles **10 jobs at a time**. If every request calls `await RenderAsync()`, all 100 hit it at once.

Send both kinds of work to one bounded pool.

- Run up to **10 jobs**, queue **50 more**, and ask later callers to retry.
- With **keyed priority**, tenants take turns. Within each tenant, a PDF someone is waiting for can go ahead of queued batch work.

Start in memory. When accepted work must survive a restart, add PostgreSQL. You can run the queue and store workflow progress in the same database without a separate message broker. If the connection drops after acceptance, retry with the same delivery key to [recover the original receipt](tests/bifrost-one-job-smoke/Program.cs).

## Choose a durable host

Both hosts store progress in PostgreSQL. Choose based on where you want your code to run.

- **[Embed Bifrost in your application](docs/src/content/docs/reference/configuration.md)** to run handlers in process. You can [commit an invoice and start its workflow in one transaction](docs/src/content/docs/guide/workflow-consumption.md#commit-with-an-invoice).
- **[Deploy Bifrost.Server](docs/src/content/docs/guide/server.md)** to let one service own the database. Teams can deploy stateless HTTP/2 workers independently, without giving them database credentials.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/execution-ownership-dark.svg">
  <img src="docs/images/execution-ownership.svg" alt="Embedded Bifrost admits on-demand and scheduled jobs to a bounded pool. A leased handler commits state and outbox messages together. The workflow can wait for approval or dispatch another job." width="960">
</picture>

When a job grows into a workflow, you can keep the same handlers.

- **Wait for a decision.** Pause an export until a reviewer approves it, or close it when the deadline passes. [Export approval walkthrough](docs/src/content/docs/guide/approvals.md)
- **Catch mistakes at build time.** Declare pools, jobs, and [workflow routes](docs/src/content/docs/guide/workflow-routes.md) in C#. The source generator [checks how they fit together](docs/src/content/docs/reference/diagnostics/agwf-agsr.md).
- **Run AI agents.** Set a budget for model calls, route low-confidence results to review, and keep a record of each decision. [Agents guide](docs/src/content/docs/guide/agents.md)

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

Each pool has one policy. **FIFO** starts the oldest eligible job. **Exact priority** ranks ready jobs across the pool, and **relaxed priority** samples striped queue heads for throughput. **Keyed** gives tenants or chat sessions fair turns and per-key caps, and **keyed priority** puts interactive work ahead of batch work within each key. [Dispatch policy guide](docs/src/content/docs/guide/dispatch-policy.md)

## Schedules

Quartz wakes cron, interval, and one-shot schedules, and due occurrences enter the same bounded pools as on-demand jobs. You choose how missed fires and full queues behave. The [Quartz README](src/Bifrost.Quartz/README.md#schedule-behavior) covers schedule behavior, and the [scheduling sample](samples/Bifrost.RuntimeParity/README.md) runs one end to end.

## Example

Run the [invoice example](samples/Bifrost.SleepAndSignals/README.md) from a source checkout. It uses a simulated clock and an in-memory test harness, so you need neither a database nor a mail account.

```sh
dotnet run --project samples/Bifrost.SleepAndSignals
```

Look for `1 e-mail, 2 ledger attempts` and a final `PASS`. The [reminder handler](samples/Bifrost.SleepAndSignals/SendReminder.cs) records the email receipt with `context.RunAsync`. The [walkthrough](docs/src/content/docs/guide/first-workflow.md) also shows how the workflow handles a duplicate payment and an overdue invoice. To try recovery across processes, [reopen a saved run with PostgreSQL](docs/src/content/docs/examples/invoice-payment.md).

The [Agent Framework sample](samples/Bifrost.AgentFramework/README.md) runs one turn per chat session at a time while other sessions keep moving. It also runs offline.

```sh
dotnet run -c Release --project samples/Bifrost.AgentFramework
```

Switch the pool to keyed priority to put interactive turns ahead of background summarization.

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

All three comparisons use five-round medians from December 16, 2026. The harness randomized engine order on one Azure `Standard_FX8mds_v2` host with two CPUs for storage and two for workers. Bifrost v4.1.0 (`09885fca`) and DBOS Go 1.10.0 used PostgreSQL 16. Restate 1.8.1 used RocksDB. [Baseline report](docs/architecture/benchmarks/2026-12-16-v4.1.0-t2-baseline.md) · [Throughput rounds](docs/architecture/benchmarks/postgres-dispatch-2026-12-16-v4.1.0-unified.csv) · [Latency rounds](docs/architecture/benchmarks/postgres-dispatch-2026-12-16-v4.1.0-latency.csv)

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
