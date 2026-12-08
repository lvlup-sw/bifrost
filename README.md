<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/brand/bifrost-lockup-dark.svg">
  <img src="docs/brand/bifrost-lockup-light.svg" alt="Bifrost" width="300">
</picture>

# Durable jobs and workflows on the PostgreSQL you already run

[![NuGet](https://badgen.net/nuget/v/LevelUp.Bifrost)](https://www.nuget.org/packages/LevelUp.Bifrost)
[![Publish NuGet](https://img.shields.io/github/actions/workflow/status/lvlup-sw/bifrost/publish.yml?label=publish)](https://github.com/lvlup-sw/bifrost/actions/workflows/publish.yml)
[![License: BSL 1.1 / Apache-2.0](https://img.shields.io/badge/License-BSL%201.1%20%2F%20Apache--2.0-007ec6)](LICENSE)

Bifrost is a durable execution and workload pacing engine for .NET 10. It takes an app from backpressure-safe, tenant-fair background jobs to compile-time verified workflows, human approvals, and governed AI agents, with no servers beyond PostgreSQL.

[Read the Bifrost docs](https://lvlup-sw.github.io/bifrost/)

## Why bounded pools beat `await RenderAsync()`

Say 100 users request a PDF just as the nightly batch starts, and the renderer handles 10 jobs at a time. If every request awaits the renderer directly, all 100 hit it at once.

- **Bound the work.** Send both kinds of work to one pool that runs 10 jobs, queues 50 more, and asks later callers to retry.
- **Share it fairly.** With keyed priority, tenants or chat sessions take turns, and a waiting user's PDF goes ahead of the batch.
- **Keep every receipt.** Start in memory, then switch to PostgreSQL when accepted work must survive a restart. A caller that loses its connection resubmits with the same delivery key and gets the original receipt back.

## How it works

![Bifrost dispatches on-demand and scheduled jobs to typed handlers in bounded worker pools. Callers track work by receipt. Durable workflows coordinate steps and resume from PostgreSQL after a restart.](docs/images/execution-ownership.svg)

When one job grows into a business process, the same runtime carries it:

- **Durable workflows and approvals.** Rendering becomes a step that pauses for reviewer sign-off and resumes from PostgreSQL after a restart. [Approval walkthrough](docs/src/content/docs/guide/approvals.md)
- **Compile-time verification.** Typed C# workflow declarations are checked at build time by Roslyn analyzers with stable `AGWF*` diagnostics. [Workflow routes](docs/src/content/docs/guide/workflow-routes.md)
- **Schedules.** Quartz wakes cron, interval, and one-shot schedules, and due occurrences enter the same bounded pools. [Scheduling sample](samples/Bifrost.RuntimeParity/README.md)
- **Governed agents.** Confidence routing, Thompson Sampling selection, audited decisions, typed ontologies (`AONT*`), and Model Context Protocol tools. [Agents guide](docs/src/content/docs/guide/agents.md)

Each pool picks one dispatch policy: `Fifo`, `Exact` or `Relaxed` priority, or a `Keyed` variant with per-key caps. [Dispatch policy guide](docs/src/content/docs/guide/dispatch-policy.md)

## Install

Start with the core package in a single process, and add PostgreSQL durability when you need it:

```sh
dotnet add package LevelUp.Bifrost
dotnet add package LevelUp.Bifrost.Durable
```

A caller in another process uses `LevelUp.Bifrost.Client`. The [package reference](docs/src/content/docs/reference/packages.md) lists every package, its license, and when to use it.

## Example

The [Agent Framework sample](samples/Bifrost.AgentFramework/README.md) runs one turn per chat session at a time while other sessions keep moving. It runs offline from a source checkout:

```sh
dotnet run -c Release --project samples/Bifrost.AgentFramework
```

## Benchmarks

Under matched 2-vCPU limits with `fsync` on, Bifrost drained 20,000 durable jobs at **14,086 jobs/sec** on PostgreSQL 16. That is 2.1× Restate 1.8.1 and well ahead of Warp, TickerQ, and Hangfire on the same database. Batched claims cut commits to 0.008–0.017 per job. [Methodology and full results](docs/architecture/benchmarks/postgres-dispatch-comparison.md)

## Licensing

- **[Apache-2.0](LICENSE-APACHE):** the wire contracts, `LevelUp.Bifrost.Client`, and `LevelUp.Bifrost.Aspire`.
- **[BSL 1.1](LICENSE):** the core runtime. It is free in production inside your own applications, with no keys or fees, and each version converts to Apache-2.0 after four years.
- **[Enterprise](LICENSE-ENTERPRISE):** modules under `/enterprise`, such as the Inspector. They are free for local development and CI.

See [TRADEMARKS.md](TRADEMARKS.md) for brand rules.

## Build and contribute

Install the .NET SDK pinned in [global.json](global.json):

```sh
dotnet build bifrost.slnx -c Release
dotnet test --solution bifrost.slnx -c Release
```

See [CONTRIBUTING.md](CONTRIBUTING.md) and the [framework comparison](docs/src/content/docs/learn/comparison.md).
