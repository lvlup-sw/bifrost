<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/brand/bifrost-lockup-dark.svg">
  <img src="docs/brand/bifrost-lockup-light.svg" alt="Bifrost" width="300">
</picture>

# Durable jobs and workflows on PostgreSQL

[![NuGet](https://badgen.net/nuget/v/LevelUp.Bifrost)](https://www.nuget.org/packages/LevelUp.Bifrost)
[![Publish NuGet](https://img.shields.io/github/actions/workflow/status/lvlup-sw/bifrost/publish.yml?label=publish)](https://github.com/lvlup-sw/bifrost/actions/workflows/publish.yml)
[![License: BSL 1.1 / Apache-2.0](https://img.shields.io/badge/License-BSL%201.1%20%2F%20Apache--2.0-007ec6)](LICENSE)
[![Benchmarks: 2.1× Restate's durable throughput](https://img.shields.io/badge/benchmarks-2.1%C3%97%20Restate%27s%20throughput-DF752C)](https://bifrost.lvlup.software/)

**Bifrost runs durable background jobs and workflows for .NET 10 on the PostgreSQL you already have.** Start with bounded, tenant-fair job pools, then grow into compile-time-checked workflows, human approvals and governed AI agents without adding servers.

<a href="https://bifrost.lvlup.software/">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/images/benchmark-snapshot-dark.svg">
    <img src="docs/images/benchmark-snapshot.svg" alt="Durable completions per second when each engine drains 20,000 jobs, median of five interleaved rounds on one host: Bifrost Relaxed 12,576, Warp prefetch 9,114, Bifrost KeyedRelaxed with 8 capped keys 7,362, Restate 4,785, DBOS 4,112, TickerQ 2,972, Hangfire 276. Bifrost Relaxed is 2.6 times Restate and 46 times Hangfire, at 0.032 WAL syncs per job against Restate's 0.091." width="960">
  </picture>
</a>

[Read the Bifrost docs](https://lvlup-sw.github.io/bifrost/) · [Explore the live benchmarks](https://bifrost.lvlup.software/)

## Cap concurrent work with a bounded pool

Say 100 users request a PDF as the nightly batch starts, and your renderer handles **10 jobs at a time**. If every request calls `await RenderAsync()`, all 100 hit it at once.

Send both kinds of work to one bounded pool:
- Run up to **10 jobs**, queue **50 more**, and ask later callers to retry.
- With **keyed priority**, tenants take turns, and a PDF someone is waiting for goes ahead of the batch.

Start in memory, then switch to PostgreSQL when accepted work must survive a restart, without Redis, RabbitMQ, or an orchestrator cluster. If the connection drops after acceptance, the caller resubmits with the same delivery key to recover the original receipt. [Receipt recovery example](tests/bifrost-one-job-smoke/Program.cs)

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/execution-ownership-dark.svg">
  <img src="docs/images/execution-ownership.svg" alt="On-demand calls and Quartz schedules enter one bounded pool. Admission runs, queues or refuses each job and returns a receipt. A PostgreSQL wake lets the dispatch policy pick the next job, and your typed handler runs it under a lease. Run state and outbox messages commit in one transaction, and the outbox resumes durable workflows, whose steps re-enter the same pool." width="960">
</picture>

When a single job grows into a multi-step business process, keep the same runtime:
- **Durable workflows & human approvals.** Rendering becomes one step in a workflow that pauses for reviewer sign-off and resumes from PostgreSQL after a restart. [Document approval walkthrough](docs/src/content/docs/guide/approvals.md)
- **Compile-time verified C# declarations.** Declare job pools, approval gates, and routes as a typed `Workflow<TState>`, checked at build time by Roslyn analyzers (`AGWF*`). [Workflow routes](docs/src/content/docs/guide/workflow-routes.md)
- **Governed AI agents.** Confidence routing, Thompson Sampling selection, event-sourced decision audits, typed ontologies (`AONT*`), and Model Context Protocol tools. [Agents guide](docs/src/content/docs/guide/agents.md)

## Install

Start with `LevelUp.Bifrost` in a single process:

```sh
dotnet add package LevelUp.Bifrost
```

Declare a job once and bind a handler to it. The generator emits the typed handle `Documents.Jobs.RenderV1`, so callers and handlers can't drift apart. The wire schemas and handler key default from the job's key and version, and `Use<T>()` registers the handler. [Declare, bind and submit](eng/packaging/Bifrost/README.md#declare-bind-and-submit)

<!-- snippet: local-declare, local-register -->
```csharp
[Service("documents")]
public static partial class Documents
{
    public static Pool Renders { get; } = new("renders");

    public static Job<RenderRequest, Pdf> Render { get; } = new("render", 1) { Pool = Renders };
}

public sealed class PdfRenderer(IRenderer renderer) : IJobHandler<RenderRequest, Pdf>
{
    public ValueTask<Pdf> HandleAsync(RenderRequest request, JobAttemptContext context, CancellationToken cancellationToken) =>
        renderer.RenderAsync(request, cancellationToken);
}

builder.Services.AddBifrost(Documents.CompiledService, AppJson.Default)
    .UseLocalExecution()
    .For(Documents.Jobs.RenderV1).Use<PdfRenderer>();
```

Add packages as the service grows:

| Package | Use it when… |
| --- | --- |
| `LevelUp.Bifrost` | You define jobs or workflows and run bounded pools in your .NET 10 app. |
| `LevelUp.Bifrost.Durable` | Accepted work or paused workflows must survive restarts. |
| `LevelUp.Bifrost.Quartz` | You run scheduled work alongside on-demand pools. |
| `LevelUp.Bifrost.AspNetCore` | You host a job or workflow service over HTTP. |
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

This table backs the chart at the top. Every cell drained 20,000 durable jobs; each number is the median of five interleaved rounds in one session (2026-12-09, 4-vCPU Xeon, store and workers on separate pinned CPUs, `fsync=on`).

| Engine & arm | 20k drain (jobs/s) | WAL syncs / job | CPU ms / job (store + worker) |
| --- | ---: | ---: | ---: |
| **Bifrost Relaxed** (PostgreSQL 16) | **12,576** | **0.032** | **0.152** |
| Warp `prefetch`, 20 workers (PostgreSQL 16) | 9,114 | 0.072 | 0.163 (store only) |
| **Bifrost KeyedRelaxed**, 8 keys capped (PostgreSQL 16) | **7,362** | **0.033** | **0.260** |
| Restate 1.8.1 `default` (replicated loglet + RocksDB) | 4,785 | 0.091 | 0.316 |
| DBOS 1.10.0 `default` (PostgreSQL 16, Go SDK) | 4,112 | 0.128 | 0.557 |
| TickerQ 10.3.0 `live`, `AddBatchAsync` (PostgreSQL 16) | 2,972 | 0.220 | 0.841 |
| Hangfire 1.8.25 `w128`, 128 workers (PostgreSQL 16) | 276 | 0.852 | 9.490 |

With eight keys capped, Bifrost KeyedRelaxed drains 3.2× Restate's keyed rules and 2.6× DBOS's globally capped keyed queue. Bifrost claims and completes up to 128 jobs per SQL handoff. Under 4,000 jobs/s of live arrivals, Bifrost Relaxed keeps up at p99 67 ms, against p99 409 ms for Restate. Durable multi-step workflows are where Bifrost trails today: 23 three-step runs/s against Restate's 3,750. [Methodology, every arm and depth, latency, workflows, where Bifrost has headroom, and reproduction](docs/architecture/benchmarks/postgres-dispatch-comparison.md)

## Licensing

Application teams never face runtime license keys or execution gates:

- **[Apache-2.0](LICENSE-APACHE):** the wire contracts, `LevelUp.Bifrost.Client`, and `LevelUp.Bifrost.Aspire`.
- **[BSL 1.1](LICENSE):** every other `LevelUp.Bifrost` package, including the core runtime and the Inspector, free in production inside your own applications at any scale, converting to Apache-2.0 four years after each release. A commercial license is needed only to redistribute Bifrost as a framework or offer it as a hosted service.
- **Third-party components:** the few that packages redistribute keep their own licenses, listed in [THIRD-PARTY-NOTICES.txt](THIRD-PARTY-NOTICES.txt). New dependencies must pass `scripts/check-licenses.py`.

See [NOTICE](NOTICE), [TRADEMARKS.md](TRADEMARKS.md) and [CONTRIBUTING.md](CONTRIBUTING.md).

## Build and contribute

Install the .NET SDK pinned in [global.json](global.json), then:

```sh
dotnet build bifrost.slnx -c Release
dotnet test --solution bifrost.slnx -c Release
```

See the [framework comparison](docs/src/content/docs/learn/comparison.md) and [releases](https://github.com/lvlup-sw/bifrost/releases).
