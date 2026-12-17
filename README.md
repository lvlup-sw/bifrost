<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/brand/bifrost-lockup-dark.svg">
  <img src="docs/brand/bifrost-lockup-light.svg" alt="Bifrost" width="300">
</picture>

# Durable jobs and workflows on PostgreSQL

[![NuGet](https://badgen.net/nuget/v/LevelUp.Bifrost)](https://www.nuget.org/packages/LevelUp.Bifrost)
[![Publish NuGet](https://img.shields.io/github/actions/workflow/status/lvlup-sw/bifrost/publish.yml?label=publish)](https://github.com/lvlup-sw/bifrost/actions/workflows/publish.yml)
[![License: BSL 1.1 / Apache-2.0](https://img.shields.io/badge/License-BSL%201.1%20%2F%20Apache--2.0-007ec6)](LICENSE)

**Run durable jobs and workflows in .NET 10 or .NET 11 with PostgreSQL.** Limit how much work each tenant can run, pause for a decision, and reconnect after a restart using the saved run ID.

[Run the invoice example](docs/src/content/docs/guide/first-workflow.md) · [Read the docs](https://lvlup-sw.github.io/bifrost/) · [Explore the benchmarks](https://bifrost.lvlup.software/)

<a href="https://bifrost.lvlup.software/">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/workflow-throughput-dark.svg">
  <img src="docs/images/workflow-throughput.svg" alt="Three-step workflows/s at 2,048 and 20,000 runs respectively. Bifrost embedded 5,371.1 and 5,813.8. Bifrost.Server 4,615.7 and 5,166.4. Restate .NET 3,692.1 and 3,483.9. Restate Go 2,060.4 and 1,967.1. DBOS Go 918.0 and 1,529.5." width="960">
</picture>
</a>

[How we measured throughput and latency](#benchmarks)

## Cap concurrent work with a bounded pool

Say 100 users request a PDF as the nightly batch starts, and your renderer handles **10 jobs at a time**. If every request calls `await RenderAsync()`, all 100 hit it at once.

Send both kinds of work to one bounded pool:
- Run up to **10 jobs**, queue **50 more**, and ask later callers to retry.
- With **keyed priority**, tenants take turns, and a PDF someone is waiting for goes ahead of the batch.

Start in memory, then switch to PostgreSQL when accepted work must survive a restart, without Redis, RabbitMQ, or an orchestrator cluster. If the connection drops after acceptance, the caller resubmits with the same delivery key to recover the original receipt. [Receipt recovery example](tests/bifrost-one-job-smoke/Program.cs)

## Choose a durable host

Run handlers in your application with [embedded PostgreSQL](docs/src/content/docs/reference/configuration.md), or deploy [Bifrost.Server and stateless SDK workers](docs/src/content/docs/guide/server.md) separately. Both keep durable state in PostgreSQL.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/execution-ownership-dark.svg">
  <img src="docs/images/execution-ownership.svg" alt="Embedded Bifrost admits on-demand and scheduled jobs to a bounded pool. A leased handler commits state and outbox messages together. The workflow can wait for approval or dispatch another job." width="960">
</picture>

When a single job grows into a multi-step business process, keep the same runtime:
- **Durable workflows & human approvals.** A workflow can pause for reviewer sign-off and resume from PostgreSQL after a restart. [Export approval walkthrough](docs/src/content/docs/guide/approvals.md)
- **Compile-time verified C# declarations.** Declare job pools, approval gates, and routes as a typed `Workflow<TState>`, checked at build time by the service generator ([diagnostics](docs/src/content/docs/reference/diagnostics/agwf-agsr.md)). [Workflow routes](docs/src/content/docs/guide/workflow-routes.md)
- **Governed AI agents.** Confidence routing, Thompson Sampling selection, event-sourced decision audits, typed ontologies (`AONT*`), and Model Context Protocol tools. [Agents guide](docs/src/content/docs/guide/agents.md)

## Install

Start with `LevelUp.Bifrost` in a single process:

```sh
dotnet add package LevelUp.Bifrost
```

[Declare, bind and submit a job](eng/packaging/Bifrost/README.md#declare-bind-and-submit) or [start a workflow and reconnect after a restart](docs/src/content/docs/examples/invoice-payment.md).

Add packages as the service grows:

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

The [package reference](docs/src/content/docs/reference/packages.md) lists every package, including Aspire, the Inspector, the knowledge ontology, MCP, contracts, and the schema and recovery tools.

## Choose a dispatch policy

Each pool has one policy. **FIFO** starts the oldest eligible job. **Exact priority** ranks ready jobs across the pool, and **relaxed priority** samples striped queue heads for throughput. **Keyed** gives tenants or chat sessions fair turns and per-key caps, and **keyed priority** puts interactive work ahead of batch work within each key. [Dispatch policy guide](docs/src/content/docs/guide/dispatch-policy.md)

## Schedules

Quartz wakes cron, interval, and one-shot schedules, and due occurrences enter the same bounded pools as on-demand jobs. You choose how missed fires and full queues behave. The [Quartz README](src/Bifrost.Quartz/README.md#schedule-behavior) covers schedule behavior, and the [scheduling sample](samples/Bifrost.RuntimeParity/README.md) runs one end to end.

## Example

The [Agent Framework sample](samples/Bifrost.AgentFramework/README.md) runs one turn per chat session at a time while other sessions keep moving. It runs offline from a source checkout:

```sh
dotnet run -c Release --project samples/Bifrost.AgentFramework
```

Switch the pool to keyed priority to put interactive turns ahead of background summarization.

## Benchmarks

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

Application teams never face runtime license keys or execution gates:

- **[Apache-2.0](LICENSE-APACHE):** the wire contracts, `LevelUp.Bifrost.Client`, `LevelUp.Bifrost.Server.Sdk`, and `LevelUp.Bifrost.Aspire`.
- **[BSL 1.1](LICENSE):** every other `LevelUp.Bifrost` package, including the core runtime, `LevelUp.Bifrost.Server`, and the Inspector, free in production inside your own internal or customer-facing applications at any scale (including self-hosting `LevelUp.Bifrost.Server` on your own PostgreSQL infrastructure), converting to Apache-2.0 four years after each release. A commercial license is needed only to redistribute Bifrost as a framework, or to offer it to third parties as a hosted or managed workflow, job scheduling or agent orchestration service, or as a multi-tenant platform where third parties register or run deployments.
- **Third-party components:** the few that packages redistribute keep their own licenses, listed in [THIRD-PARTY-NOTICES.txt](THIRD-PARTY-NOTICES.txt). New dependencies must pass `scripts/check-licenses.py`.

See [NOTICE](NOTICE), [TRADEMARKS.md](TRADEMARKS.md) and [CONTRIBUTING.md](CONTRIBUTING.md).

## Build and contribute

Install the .NET SDK pinned in [global.json](global.json), then:

```sh
dotnet build bifrost.slnx -c Release
dotnet test --solution bifrost.slnx -c Release
```

See the [framework comparison](docs/src/content/docs/learn/comparison.md) and [releases](https://github.com/lvlup-sw/bifrost/releases).
