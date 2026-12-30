<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/brand/bifrost-lockup-dark.svg">
  <img src="docs/brand/bifrost-lockup-light.svg" alt="Bifrost" width="300">
</picture>

# High-performance durable execution for .NET

[![NuGet](https://badgen.net/nuget/v/LevelUp.Bifrost)](https://www.nuget.org/packages/LevelUp.Bifrost)
[![Publish NuGet](https://img.shields.io/github/actions/workflow/status/lvlup-sw/bifrost/publish.yml?label=publish)](https://github.com/lvlup-sw/bifrost/actions/workflows/publish.yml)
[![License: BSL 1.1 / Apache-2.0](https://img.shields.io/badge/License-BSL%201.1%20%2F%20Apache--2.0-007ec6)](LICENSE)

**Bifrost is a durable execution runtime for background jobs, long-running workflows, and AI agents.** Write portable workflows in [C#](docs/src/content/docs/guide/workflow-routes.md) or [TypeScript](contracts/sdk/README.md) and run them with just your .NET app and PostgreSQL.

[Install](#install) | [Examples](#examples) | [Documentation and benchmarks](https://bifrost.lvlup.software/)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/overview-dark.svg">
  <img src="docs/images/overview.svg" alt="Bifrost by Level Up Software brings durable execution to background jobs, long-running workflows, AI agents and event-driven applications." width="960">
</picture>

## Why Bifrost?

- **[Durable workflows](#examples).** Wait days for an event or approval without losing progress when your app restarts.
- **[Background jobs](#choose-a-dispatch-policy).** Schedule work, prioritize urgent requests, and set concurrency limits per customer.
- **[Agent integration](docs/src/content/docs/reference/api/agents.md).** Combine AI models, tools, and [human approvals](docs/src/content/docs/guide/approvals.md) in durable workflows.
- **[Type-safe authoring](docs/src/content/docs/guide/server.md#publish-and-run-a-portable-workflow).** Define workflows in [C#](docs/src/content/docs/guide/workflow-routes.md) or [TypeScript](contracts/sdk/README.md) and catch errors before deployment.
- **[Performance](#benchmarks).** In our benchmarks, Bifrost outperformed DBOS and Restate on job throughput, workflow throughput, and p99 job latency.

## Choose a durable host

- **Embed Bifrost in your .NET app** to run jobs and workflows without a separate service.
- **Run [Bifrost.Server](docs/src/content/docs/guide/server.md)** to deploy and scale **stateless HTTP/2 workers** independently.

With [on-demand hosting](docs/operations/on-demand-hosting.md), Bifrost.Server can **scale to zero** while your app stays online. Embedded Bifrost scales to zero only when the entire app does.

On either host, you can [roll out a new workflow version](docs/src/content/docs/guide/change-a-workflow.md) while existing runs finish on their original version.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/deployment-dark.svg">
  <img src="docs/images/deployment.svg" alt="Embedded Bifrost runs inside your .NET app. With Bifrost.Server, your app calls a separate service that connects to stateless workers over HTTP/2. Both hosts use PostgreSQL." width="960">
</picture>

## Install

For a single process on .NET 10 or .NET 11, start with `LevelUp.Bifrost`.

```sh
dotnet add package LevelUp.Bifrost
```

[Submit your first job](eng/packaging/Bifrost/README.md#declare-bind-and-submit) in memory. Add PostgreSQL when queued work must survive restarts or you need to [recover a lost receipt](docs/src/content/docs/guide/dispatch-policy.md#commit-application-records-with-a-postgresql-job).

| Package | What you can do |
| --- | --- |
| `LevelUp.Bifrost` | Run jobs and workflows in memory and limit how many jobs run at once. |
| `LevelUp.Bifrost.Durable` | Keep queued jobs and resume paused workflows after your app restarts. |
| `LevelUp.Bifrost.Server` | Coordinate work across independently deployed workers using PostgreSQL 16+. |
| `LevelUp.Bifrost.Server.Sdk` | Build a worker that runs jobs for Bifrost.Server. |
| `LevelUp.Bifrost.Quartz` | Schedule one-time or recurring jobs with [Quartz.NET](https://github.com/quartznet/quartznet). |
| `LevelUp.Bifrost.AspNetCore` | Let other apps submit jobs and check their status over HTTP. |
| `LevelUp.Bifrost.Client` | Submit jobs to a remote Bifrost service and retrieve results. |
| `LevelUp.Bifrost.Agents` | Call language models from workflows and audit their decisions. |

The [package reference](docs/src/content/docs/reference/packages.md) covers Aspire, the Inspector, knowledge and MCP tools, contracts, and the schema and recovery tools.

## Choose a dispatch policy

When a worker becomes available, the pool's [dispatch policy](docs/src/content/docs/guide/dispatch-policy.md) decides which job runs next.

| If you want to… | Choose |
| --- | --- |
| Start the oldest eligible job first | FIFO |
| Pick the highest-ranked job across the whole pool | Exact priority |
| Favor throughput when approximate priority is enough | Relaxed priority |
| Give each group a turn and select its oldest eligible job | Keyed |
| Give each group a turn and select its next job by priority | Keyed priority |

With either keyed policy, you choose how to group jobs and can limit concurrency per group.

## Schedules

Use [Quartz.NET](https://github.com/quartznet/quartznet) to run a job once, at regular intervals, or on a cron schedule. Scheduled jobs share the same pool limits as work your users submit. You decide what happens if a run is missed or the queue is full. [Try the scheduling sample](samples/Bifrost.RuntimeParity/README.md).

## Examples

The [invoice reminder](samples/Bifrost.SleepAndSignals/README.md) retries a failed ledger update without sending a second email. No database required.

```sh
dotnet run --project samples/Bifrost.SleepAndSignals
```

- **Workflows.** [Record a payment after a restart](docs/src/content/docs/examples/invoice-payment.md) or [preview orders before exporting a CSV](samples/OrderExport/README.md).
- **AI agents.** [Resume a conversation](samples/Bifrost.AgentFramework/README.md), [select a model using feedback](samples/MultiModelRouter/README.md), or [refine code with test results](samples/AgenticCoder/README.md).
- **Approvals.** [Review a draft before publishing](samples/ContentPipeline/README.md) or [approve a pull request fix](samples/Bifrost.PrAssurance/README.md).
- **Background jobs.** [Schedule a job](samples/Bifrost.RuntimeParity/README.md), [compare dispatch policies](samples/Bifrost.RelaxedDispatch/README.md), or [index documents with EF Core](samples/Bifrost.EntityFrameworkCore/README.md).
- **Recovery.** [Resume document processing](samples/Bifrost.ManagedWork/README.md), [recover an ordered batch](samples/provider-recovery/README.md), or [retry delivery with Wolverine](samples/Bifrost.Wolverine/README.md).
- **Operations.** [Check pool capacity](samples/operations-capacity/README.md) or [investigate failed runs with MCP](samples/Bifrost.IncidentMcp/README.md).

## Benchmarks

These charts show the **v4.1.0 baseline** from December 16, 2026. The [baseline report](docs/architecture/benchmarks/2026-12-16-v4.1.0-t2-baseline.md) includes the raw data and test conditions.

### Workflow throughput

The test timed Bifrost from submission through completion. Restate and DBOS started with queued work. At 20,000 three-step workflows, embedded Bifrost completed **5,813.8 workflows/s** and Bifrost.Server completed **5,166.4 workflows/s** over HTTP/2.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/workflow-throughput-dark.svg">
  <img src="docs/images/workflow-throughput.svg" alt="Bifrost v4.1.0 baseline. Three-step workflows/s at 2,048 and 20,000 runs respectively. Bifrost embedded 5,371.1 and 5,813.8. Bifrost.Server 4,615.7 and 5,166.4. Restate .NET 3,692.1 and 3,483.9. Restate Go 2,060.4 and 1,967.1. DBOS Go 918.0 and 1,529.5. At 20,000 workflows, Bifrost.Server delivered 1.48× the throughput of Restate .NET, 2.63× the throughput of Restate Go, and 3.38× the throughput of DBOS Go." width="960">
</picture>

### Job throughput

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/benchmark-snapshot-dark.svg">
  <img src="docs/images/benchmark-snapshot.svg" alt="Bifrost v4.1.0 baseline. Durable jobs/s for a batch of 20,000. FIFO, Relaxed and KeyedRelaxed are embedded policies. Bifrost FIFO 25,833. Bifrost Relaxed 15,123. Bifrost.Server 14,144. Bifrost KeyedRelaxed 12,725. Restate Go 5,697. Restate .NET 5,224. DBOS Go 4,069. At 20,000 jobs, Bifrost.Server delivered 2.71× the throughput of Restate .NET, 2.48× the throughput of Restate Go, and 3.48× the throughput of DBOS Go." width="960">
</picture>

In a batch of 20,000 jobs, embedded FIFO processed **25,833 jobs/s** and Bifrost.Server processed **14,144 jobs/s**.

### Job latency

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/job-latency-dark.svg">
  <img src="docs/images/job-latency.svg" alt="Bifrost v4.1.0 baseline. Job latency in milliseconds at 100, 1,000 and 4,000 jobs/s, respectively. Bifrost embedded FIFO p50 3.43, 3.96, 5.34, p99 5.94, 6.80, 29.80. Bifrost.Server p50 3.75, 5.05, 7.89, p99 6.57, 8.95, 42.89. Restate .NET p50 3.89, 5.85, 47.33, p99 6.89, 10.85, 130.33. DBOS Go p50 509.56, 636.83, 1,179.63, p99 1,012.56, 1,089.51, 1,576.58." width="960">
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
