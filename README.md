<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/brand/bifrost-lockup-dark.svg">
    <img src="docs/brand/bifrost-lockup-light.svg" alt="Bifrost" width="300">
  </picture>
</h1>

[![NuGet](https://badgen.net/nuget/v/LevelUp.Bifrost)](https://www.nuget.org/packages/LevelUp.Bifrost)
[![Publish NuGet](https://img.shields.io/github/actions/workflow/status/lvlup-sw/bifrost/publish.yml?label=publish)](https://github.com/lvlup-sw/bifrost/actions/workflows/publish.yml)
[![License: BSL 1.1 / Apache-2.0](https://img.shields.io/badge/License-BSL%201.1%20%2F%20Apache--2.0-007ec6)](LICENSE.md)

**Bifrost is a Postgres-native durable execution and workload pacing engine for .NET 10**—taking apps from backpressure-safe, tenant-fair background jobs (**14,000+ durable jobs/sec** on 2-vCPU PostgreSQL 16) to compile-time verified workflows, human approvals, and governed AI agents with **zero extra servers**.

## Why Bifrost

Say 100 users request a PDF just as the nightly batch starts. Your renderer can handle **10 jobs at a time**. If every request calls `await RenderAsync()`, all 100 hit the renderer at once.

Register a typed render handler and send both kinds of work to the same bounded pool:
- Run up to **10 jobs** and queue up to **50 more**. Ask later callers to try again when the queue is full.
- With **keyed priority**, tenants or chat sessions take turns. Within each tenant, give a PDF someone is waiting for priority over the nightly batch.

Start in your app's memory, then switch to PostgreSQL when accepted work must survive a restart—without standing up Redis, RabbitMQ, or an external orchestrator cluster. If the connection drops after Bifrost accepts a request, the caller submits the same input with the same delivery key to recover the original receipt, then checks the result by work ID. [Receipt recovery example](tests/bifrost-one-job-smoke/Program.cs)

When a single job grows into a multi-step business process, keep the same runtime:
- **Durable workflows & human approvals.** Make rendering one step in a workflow that pauses for reviewer sign-off. Approval routes the PDF to publication; rejection sends it back for revision. If the host restarts while the reviewer is away, execution resumes from PostgreSQL. [Document approval walkthrough](docs/src/content/docs/guide/approvals.md)
- **Compile-time verified C# declarations.** Declare portable job pools, approval gates, and routes as C# properties, or author a typed Wolverine saga with `StepPlan<TState>` checked at build time by Roslyn analyzers (`AGWF*`). Version 4.0 removes both legacy fluent workflow builders; migrate fluent declarations before upgrading. [Portable workflow routes](docs/src/content/docs/guide/workflow-routes.md) · [Typed step plans](docs/src/content/docs/guide/typed-step-plans.md)
- **Governed AI agents.** Add confidence-based routing, Thompson Sampling agent selection, event-sourced prompt/decision audit trails, typed domain ontologies (`AONT*`), and Model Context Protocol (`2026-07-28`) tools when workflows call models.

## Design

![Bifrost dispatches on-demand and scheduled jobs to typed handlers in bounded worker pools. Callers track work by receipt. Durable workflows coordinate steps and resume from PostgreSQL after a restart.](docs/images/execution-ownership.svg)

<a name="core-concepts"></a>
<a name="priority-dispatch"></a>

## 5-Engine Postgres Dispatch Benchmark

Every cell drained **20,000 durable jobs** under matched container limits (`--cpus=2 --memory=4g` storage/server container, 4-core .NET 10 worker host). PostgreSQL 16.16 engines ran with `fsync=on`, `synchronous_commit=on`, and `full_page_writes=on`; Restate 1.8.1 ran with synchronous Bifrost Raft log and RocksDB WAL `fsync` enabled.

| Engine & Policy | Storage / Server | 20k Drain (jobs/s) | Commits (Syncs) / Job | vs. Restate `default` |
| --- | --- | ---: | ---: | ---: |
| **Bifrost `Relaxed`** (default, 4w, 2 shards) | PostgreSQL 16.16 | **14,086.5** | **0.0168** | **2.10×** |
| **Bifrost `KeyedRelaxed`** (8 keys + per-key cap) | PostgreSQL 16.16 | **13,038.2** | **0.0167** | **5.32×** vs. `keyed-rules` |
| **Bifrost `Exact` / `Fifo`** (default, 4w) | PostgreSQL 16.16 | **9,113.2 / 7,736.9** | **0.0082 / 0.0083** | **1.36× / 1.16×** |
| **Restate 1.8.1** (`default` / `keyed-rules` 8 keys) | Dedicated Rust Raft + RocksDB | 6,693.4 / 2,452.7 | 0.0641 / 0.1524 | 1.00× / 0.37× |
| **Warp `prefetch`** (4w / 10w) | PostgreSQL 16.16 | 5,060.3 / 11,972.3 | 0.2009 | 0.76× / 1.79× |
| **TickerQ 10.3.0** (`strict4` / `default` 32w / `unpaced64` live) | PostgreSQL 16.16 | 591.9 / 312.9 / 4,973.1 | 6.2799 / 6.5321 / 2.1665 | 0.09× / 0.05× / 0.74× |
| **Hangfire 1.8.25** (`w32` / `strict4`) | PostgreSQL 16.16 | 423.6 / 68.0 | 21.0988 / 23.2617 | 0.06× / 0.01× |

Bifrost claims and completes batches of up to 128 jobs per single-CTE SQL handoff, cutting `XLogFlush` commits to `0.008–0.017` per job while enforcing tenant fairness directly in PostgreSQL. Full methodology, WAL byte profiles, and reproduction commands: [5-Engine Postgres Dispatch Benchmark](docs/architecture/benchmarks/postgres-dispatch-comparison.md).

## Choose a dispatch policy

Choose one dispatch policy per pool. `Fifo` starts the oldest eligible job. `Exact` Priority ranks ready jobs across the pool, while `Relaxed` Priority samples stripe-sharded queue heads for high throughput. Use `Keyed` dispatch when tenants or chat sessions need fair turns and per-key concurrency caps. `KeyedExact` and `KeyedRelaxed` rank interactive work ahead of batch work within each selected key. [Dispatch policy guide](docs/src/content/docs/guide/dispatch-policy.md)

<a name="scheduling"></a>

## From schedule to outcome

In-memory and PostgreSQL modes share one scheduling API. Quartz wakes the scheduler, and Bifrost admits due occurrences into the same bounded pools as on-demand jobs. Apps without schedules can skip Quartz.

- **Cadence.** Five-field cron (UTC by default), intervals, or one-shots.
- **Missed fires.** After missing 09:01–09:03, skip all three, coalesce to 09:03, or replay each in order (up to 100).
- **Full queues.** Delivery retries until its admission deadline by default, or rejects immediately when configured.
- **Tracking.** A manual trigger returns an occurrence ID; once admitted, the work ID tracks execution and receipt recovery.

The [scheduling sample](samples/Bifrost.RuntimeParity/README.md) exercises admission, replay, and full-pool rejection in memory and PostgreSQL.

## Packages (Progressive Adoption)

Adopt only the tier your service needs. Start with `LevelUp.Bifrost` in a single process, or `LevelUp.Bifrost.Client` in an HTTP caller.

### Tier 1: Core Pacing & Durable Workflows

| NuGet package | License | What it does | Use it when… |
| --- | --- | --- | --- |
| `LevelUp.Bifrost` | BSL 1.1 | Generates typed job handles and step plans, validates workflows at build time, and runs bounded pools in memory. | You define jobs or workflows and run them in your .NET 10 app. |
| `LevelUp.Bifrost.Durable` | BSL 1.1 | Persists work, receipts, leases, and workflow state in PostgreSQL. | Accepted work or paused workflows must survive restarts. |
| `LevelUp.Bifrost.Quartz` | BSL 1.1 | Wakes cron, interval, and one-shot schedules and delivers due occurrences. | Your service runs scheduled work alongside on-demand pools. |
| `LevelUp.Bifrost.Testing` | BSL 1.1 | Controls virtual time, transaction boundaries, and redelivery deterministically. | You test retries, lease expiry, or schedule recovery. |

### Tier 2: Distributed HTTP Host, Client & Aspire UX

| Package / Module | License | What it does | Use it when… |
| --- | --- | --- | --- |
| `LevelUp.Bifrost.AspNetCore` | BSL 1.1 | Maps authenticated HTTP endpoints for job submission, status, lineage, and operator actions. | You host a Bifrost job or workflow service over HTTP. |
| `LevelUp.Bifrost.Client` | **Apache-2.0** | Submits jobs, recovers receipts, and reads status and results over HTTP. | Your .NET app calls a Bifrost service in another process. |
| `LevelUp.Bifrost.Aspire` | BSL 1.1 | Wires Bifrost hosts, OTLP meters/traces, and HTTP operator commands into `.NET Aspire` ([starter template](templates/Bifrost.Templates/content/bifrost-aspire/README.md)). | You orchestrate Bifrost services locally with `.NET Aspire`. |
| `LevelUp.Bifrost.Inspector` | Enterprise (free in local dev / CI) | Renders an Aspire-matched Fluent v5 workflow SVG state graph, keyed pool matrix, and approval console ([`/enterprise`](enterprise/Bifrost.Inspector/README.md)). | You inspect queues, leases, and approvals locally or in production. |

### Tier 3: Verified AI Agents, Knowledge Ontology & MCP

| NuGet package | License | What it does | Use it when… |
| --- | --- | --- | --- |
| `LevelUp.Bifrost.Agents` | BSL 1.1 | Runs inference workers with confidence routing, budgets, Thompson Sampling selection, and decision events. | Workflows call LLMs and require reproducible audit trails. |
| `LevelUp.Bifrost.Knowledge` | BSL 1.1 | Provides scoped domain queries, action preconditions, and compile-time ontology analyzers (`AONT*`). | Agents or workflows query and mutate a typed domain model. |
| `LevelUp.Bifrost.Knowledge.Npgsql` | BSL 1.1 | Stores ontology objects and vector indexes in PostgreSQL with `pgvector`. | Domain queries need persistent storage and hybrid vector search. |
| `LevelUp.Bifrost.Knowledge.Embeddings` | BSL 1.1 | Generates vectors through an OpenAI-compatible embeddings endpoint. | Domain or RAG queries compute embeddings from that provider. |
| `LevelUp.Bifrost.Mcp` | BSL 1.1 | Exposes and calls typed tools over the Model Context Protocol (`2026-07-28`). | Your app serves MCP tools or workers call external MCP servers. |

### Wire Contracts & Operations CLI Tools

| Package | License | What it provides | Use it when… |
| --- | --- | --- | --- |
| `LevelUp.Bifrost.Contracts` (NuGet) | **Apache-2.0** | Portable C# records and JSON Schemas for jobs, workflows, SDLC events, and domain models. | Your .NET integration exchanges or validates Bifrost wire documents. |
| `@lvlup-sw/bifrost-contracts` (npm) | **Apache-2.0** | TypeScript types, Ajv/Zod validators, and JSON Schemas (`/` and `/platform`). | Your JavaScript or TypeScript app exchanges Bifrost wire documents. |
| `LevelUp.Bifrost.Schema` | BSL 1.1 | Versioned PostgreSQL migrations for Bifrost runtime stores. | Your .NET migration host manages database upgrades in code. |
| `LevelUp.Bifrost.Schema.Tool` | BSL 1.1 | CLI tool (`dotnet tool`) to inspect, plan, and apply Bifrost PostgreSQL migrations. | You apply schema migrations from CI/CD or a terminal. |
| `LevelUp.Bifrost.Recovery.Tool` | BSL 1.1 | CLI tool to archive and restore PostgreSQL write-ahead logs (WAL). | You operate backups or rehearse point-in-time recovery. |

## Example

The [Agent Framework sample](samples/Bifrost.AgentFramework/README.md) runs one turn per chat session at a time while other sessions keep moving. It runs offline from a source checkout:

```sh
dotnet run -c Release --project samples/Bifrost.AgentFramework
```

The sample uses `Keyed` dispatch with one running turn per session. To give interactive turns priority over background summarization within each session, select `KeyedExact` or `KeyedRelaxed` for the pool and classify turns by priority.

## Licensing

Bifrost uses a three-ring licensing structure designed so application teams never face runtime license keys or execution gates:

- **Wire Contracts & HTTP Client — [Apache-2.0](LICENSE-APACHE.md):** `LevelUp.Bifrost.Contracts`, `@lvlup-sw/bifrost-contracts`, and `LevelUp.Bifrost.Client` are permissively licensed under Apache-2.0 so any caller, SDK, or third-party integration can adopt the wire protocol freely.
- **Core Runtime, Compiler, Durable Dispatcher, Agents, Knowledge & MCP — [BSL 1.1](LICENSE.md):** Free in production forever inside your internal or commercial customer-facing applications, at any scale, with **no license keys** and **no fees**. Each version automatically converts to **Apache-2.0** four (4) years after first publication. A commercial license from Levelup Software is required only if you redistribute Bifrost as a standalone library/SDK/framework or offer it to third parties as a hosted workflow, scheduling, or agent service.
- **Enterprise Operational Modules — [Levelup Software Enterprise License](LICENSE-ENTERPRISE.md):** Packages under `/enterprise` (such as `LevelUp.Bifrost.Inspector`) are free for local development (`Development` environment and local `.NET Aspire`), testing, and CI. Deployed multi-user production hosting requires an Enterprise subscription, enforced contractually with zero runtime interruption to job or workflow execution.

See [TRADEMARKS.md](TRADEMARKS.md) for brand and namespace rules and [CONTRIBUTING.md](CONTRIBUTING.md) for build guidelines and the Contributor License Agreement.

## Build and contribute

Install the .NET 10 SDK specified in [global.json](global.json). From a source checkout, build and run the test suite:

```sh
dotnet build bifrost.slnx -c Release
dotnet test --solution bifrost.slnx -c Release
```

See the [documentation home](docs/src/content/docs/index.md), [framework comparison](docs/src/content/docs/learn/comparison.md), and [releases](https://github.com/lvlup-sw/bifrost/releases).
