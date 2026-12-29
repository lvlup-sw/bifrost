<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/brand/bifrost-lockup-dark.svg">
  <img src="docs/brand/bifrost-lockup-light.svg" alt="Bifrost" width="300">
</picture>

# Durable jobs and workflows for .NET on PostgreSQL

[![NuGet](https://badgen.net/nuget/v/LevelUp.Bifrost)](https://www.nuget.org/packages/LevelUp.Bifrost)
[![Publish NuGet](https://img.shields.io/github/actions/workflow/status/lvlup-sw/bifrost/publish.yml?label=publish)](https://github.com/lvlup-sw/bifrost/actions/workflows/publish.yml)
[![License: BSL 1.1 / Apache-2.0](https://img.shields.io/badge/License-BSL%201.1%20%2F%20Apache--2.0-007ec6)](LICENSE)

**Bifrost lets you run durable jobs and workflows with just your .NET app and PostgreSQL.** You write the steps in C#. Bifrost queues the work, handles retries, and saves progress so a workflow can pick up where it left off after a crash or a deployment.

Run Bifrost as a library inside your .NET app or deploy Bifrost.Server as a managed service with independent workers.

- **Queue background jobs** and limit how many each customer can run at once.
- **Pause a workflow** for a payment, a deadline, or a human decision without tying up a worker.
- **Run AI agents** across many conversations in parallel while keeping each session's messages in order.

Suppose a reviewer has 24 hours to approve an order export. If your app restarts 23 hours later, the reviewer still has one hour left.

[Install](#install) | [Try it without a database](#example) | [Documentation](https://lvlup-sw.github.io/bifrost/) | [Benchmarks](#benchmarks)

## Cap concurrent work with a bounded pool

Suppose 100 users request a PDF just as the nightly batch starts. Your renderer handles **10 jobs at a time**. Put both kinds of work in the same pool and set two limits.

- **Concurrency** limits the renderer to 10 active jobs across all tenants.
- **Queue capacity** lets another 50 jobs wait. Once the queue fills, callers can retry later.

With keyed priority, tenants take turns. On each tenant's turn, a PDF someone is waiting for can go ahead of that tenant's queued batch work.

Use an in-memory pool for work you can afford to lose on exit. For work that must survive a restart, use PostgreSQL. If the connection drops after acceptance, retry with the same delivery key to recover the original receipt.

## Choose a durable host

Both hosts use the same PostgreSQL workflow engine. Choose based on where you want your code to run.

- **Embed Bifrost** to run handlers in your application. You can commit an invoice and start its workflow in one transaction.
- **Deploy Bifrost.Server** to let one service own the database. Teams can deploy stateless HTTP/2 workers independently, without giving them database credentials.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/execution-ownership-dark.svg">
  <img src="docs/images/execution-ownership.svg" alt="Embedded Bifrost admits on-demand and scheduled jobs to a bounded pool. A leased handler commits state and outbox messages together. The workflow can wait for approval or dispatch another job." width="960">
</picture>

Define a portable workflow in C# or TypeScript and run it on either host. Bifrost checks C# workflow routes at build time. New runs use the latest definition. Runs in progress keep the definition they started with.

Hosts stay running by default. With on-demand hosting, an external controller can stop an idle host and wake it when work is due.

## Install

For a single process on .NET 10 or .NET 11, start with `LevelUp.Bifrost`.

```sh
dotnet add package LevelUp.Bifrost
```

[Submit your first job](eng/packaging/Bifrost/README.md#declare-bind-and-submit), then add packages as the service grows.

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

**Upgrading from 4.1 to 4.2?** Finish or cancel Marten document runs before migrating. Update the runtime and contracts together. Review the [upgrade notes](CHANGELOG.md#unreleased) for changes to package dependencies and serialization.

## Choose a dispatch policy

When a worker becomes available, the pool's dispatch policy decides which job runs next.

| If you want to… | Choose |
| --- | --- |
| Start the oldest eligible job first | FIFO |
| Pick the highest-ranked job across the whole pool | Exact priority |
| Trade precise ordering for throughput by sampling a few queues | Relaxed priority |
| Give tenants or chat sessions fair turns and limit concurrency for each | Keyed |
| Give each tenant a turn and prioritize interactive requests within that turn | Keyed priority |

## Schedules

Use Quartz to run a job once, at regular intervals, or on a cron schedule. Scheduled jobs share the same pool limits as work your users submit. You decide what happens if a run is missed or the queue is full. [Try the scheduling sample](samples/Bifrost.RuntimeParity/README.md).

## Example

Run the invoice example from a source checkout. It uses a simulated clock and an in-memory test harness, so you need neither a database nor a mail account.

```sh
dotnet run --project samples/Bifrost.SleepAndSignals
```

The reminder email goes out, then the ledger write fails. On retry, the handler reads the saved receipt and retries only the write. Look for `1 e-mail, 2 ledger attempts` and a final `PASS`.

To test recovery across processes, [reopen a saved run with PostgreSQL](docs/src/content/docs/examples/invoice-payment.md). For an offline example of per-session limits, try the [Agent Framework sample](samples/Bifrost.AgentFramework/README.md).

## Benchmarks

These charts show the **v4.1.0 baseline** from December 16, 2026. The [baseline report](docs/architecture/benchmarks/2026-12-16-v4.1.0-t2-baseline.md) includes the raw data and test conditions. The [benchmark site](https://bifrost.lvlup.software/) lets you explore the results.

### Workflow throughput

The test timed Bifrost from submission through completion. Restate and DBOS started with queued work. At 20,000 three-step workflows, embedded Bifrost completed **5,813.8 workflows/s** and Bifrost.Server completed **5,166.4 workflows/s** over HTTP/2.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/workflow-throughput-dark.svg">
  <img src="docs/images/workflow-throughput.svg" alt="Bifrost v4.1.0 baseline. Three-step workflows/s at 2,048 and 20,000 runs respectively. Bifrost embedded 5,371.1 and 5,813.8. Bifrost.Server 4,615.7 and 5,166.4. Restate .NET 3,692.1 and 3,483.9. Restate Go 2,060.4 and 1,967.1. DBOS Go 918.0 and 1,529.5." width="960">
</picture>

### Job throughput

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/benchmark-snapshot-dark.svg">
  <img src="docs/images/benchmark-snapshot.svg" alt="Bifrost v4.1.0 baseline. Median durable jobs per second across five rounds. Bifrost FIFO (Embedded, PostgreSQL 16) 25,833, Bifrost Relaxed (Embedded, PostgreSQL 16) 15,123, Bifrost.Server (HTTP/2, PostgreSQL 16) 14,144, Bifrost KeyedRelaxed (Embedded, per-key limits) 12,725, Restate 1.8.1 (Go SDK, RocksDB) 5,697, Restate 1.8.1 (.NET SDK, RocksDB) 5,224, DBOS 1.10.0 (Go SDK, PostgreSQL 16) 4,069." width="960">
</picture>

In a batch of 20,000 jobs, embedded FIFO processed **25,833 jobs/s** and Bifrost.Server processed **14,144 jobs/s**.

### Job latency

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/job-latency-dark.svg">
  <img src="docs/images/job-latency.svg" alt="Bifrost v4.1.0 baseline. Job p99 in milliseconds at 100, 1,000 and 4,000 jobs/s. Bifrost.Server 6.57, 8.95, 42.89. Restate .NET 6.89, 10.85, 130.33. DBOS Go 1,012.56, 1,089.51, 1,576.58." width="960">
</picture>

At 1,000 jobs/s, p99 latency was **8.95 ms for Bifrost.Server**, **10.85 ms for Restate .NET** and **1,089.51 ms for DBOS Go**.

### Test conditions

The charts show medians from five rounds with randomized engine order on one Azure `Standard_FX8mds_v2` host. Storage and workers each used two pinned vCPUs. Bifrost v4.1.0 and DBOS Go 1.10.0 used PostgreSQL 16. Restate 1.8.1 used RocksDB.

## Licensing

You can run Bifrost in your own internal or customer-facing applications at any scale without a license key or fee.

- **[Apache-2.0](LICENSE-APACHE)** covers the wire contracts, the TypeScript SDK, `LevelUp.Bifrost.Client`, `LevelUp.Bifrost.Server.Sdk`, `LevelUp.Bifrost.Templates`, and `LevelUp.Bifrost.Aspire`.
- **[BSL 1.1](LICENSE)** covers the core runtime, `LevelUp.Bifrost.Server`, the Inspector, and the other packages listed in the license. You can self-host the server. The license restricts redistribution as a framework and offering Bifrost to third parties as a managed service or deployment platform. Each version converts to Apache-2.0 four years after publication.
- **Third-party components** keep their own licenses, listed in [THIRD-PARTY-NOTICES.txt](THIRD-PARTY-NOTICES.txt). New dependencies must pass `scripts/check-licenses.py`.

See [NOTICE](NOTICE) and [TRADEMARKS.md](TRADEMARKS.md).

## Build and contribute

Install a .NET SDK that matches [global.json](global.json). From the repository root, build and test the solution.

```sh
dotnet build bifrost.slnx -c Release
dotnet test --solution bifrost.slnx -c Release
```

See the [contributing guide](CONTRIBUTING.md) and [local CI guide](docs/operations/local-ci.md).
