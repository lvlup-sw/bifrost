<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/brand/bifrost-lockup-dark.svg">
    <img src="docs/brand/bifrost-lockup-light.svg" alt="Bifrost" width="300">
  </picture>
</h1>

[![NuGet](https://badgen.net/nuget/v/LevelUp.Bifrost)](https://www.nuget.org/packages/LevelUp.Bifrost)
[![Publish NuGet](https://img.shields.io/github/actions/workflow/status/lvlup-sw/bifrost/publish.yml?label=publish)](https://github.com/lvlup-sw/bifrost/actions/workflows/publish.yml)
[![License](https://img.shields.io/github/license/lvlup-sw/bifrost?label=License&color=007ec6)](LICENSE)

Bifrost is a .NET library for running background jobs at a pace your app and its dependencies can handle.

Say 100 users request a PDF just as the nightly batch starts. Your renderer can handle **10 jobs at a time**. If every request calls `await RenderAsync()`, all 100 can reach the renderer.

Register a typed render handler and send both kinds of work to the same pool.
- Run up to **10 jobs** and queue up to **50 more**. Ask later callers to try again when the queue is full.
- With **keyed priority**, tenants take turns. Within each tenant, give a PDF someone is waiting for priority over the nightly batch.

The default queue runs in your app’s memory. Use the PostgreSQL-backed service when accepted work must survive a restart. If the connection drops after Bifrost accepts a request, the caller can submit the same input with the same delivery key to recover the original receipt. The caller can then use the work ID to check the result. [Receipt recovery example](tests/bifrost-one-job-smoke/Program.cs)

If the PDF needs sign-off, make rendering one step in a durable workflow. After rendering, the workflow waits for a reviewer. Approval sends the PDF to publication. Rejection sends it back for revision. If the host restarts while the reviewer is away, the workflow resumes from its saved state. [Document approval walkthrough](docs/src/content/docs/guide/approvals.md)

## Design

![Bifrost dispatches on-demand and scheduled jobs to typed handlers in bounded worker pools. Callers track work by receipt. Durable workflows coordinate steps and resume from PostgreSQL after a restart.](docs/images/execution-ownership.svg)

<a name="core-concepts"></a>
<a name="priority-dispatch"></a>

## Choose a dispatch policy

Choose a policy for each pool based on who should get the next free worker. FIFO serves ready jobs in arrival order. If a busy tenant could monopolize the pool, use keyed dispatch and cap how many of its jobs can run at once. Other tenants can then use a free slot while that tenant waits. Add priority when an interactive request should move ahead of batch work within the same key.

A policy chooses among jobs that can start now. A delayed job becomes eligible when its delay expires. A job waiting on a dependency becomes eligible when that dependency is available. Cancelling a queued job takes it out of contention.

Admission happens before dispatch. When the pending queue fills, an immediate submission gets a full-pool response. In-process callers can use `LocalDispatcher.DispatchAsync` to wait for space until their deadline or cancellation. That wait is bounded, and pools with explicit priority admission return immediately. For a scheduled occurrence, you can choose whether delivery retries until its deadline or records a rejection. [Dispatch sample](samples/Bifrost.RelaxedDispatch/README.md) · [Scheduled admission sample](samples/Bifrost.RuntimeParity/README.md)

| Dispatch | How it chooses the next job |
| --- | --- |
| **FIFO** | Start the oldest eligible job in the pool. |
| **Keyed** | Rotate among ready keys. Within the selected key, start the oldest eligible job. Set per-key concurrency limits. |
| **Exact Priority** | Rank across the pool by acceptance time adjusted for work class. Break ties by admission order. |
| **Relaxed Priority** | Approximate class priority by sampling queue heads. Use automatic stripe sizing or set the count explicitly. |
| **Keyed Priority** | Rotate among ready keys, then apply exact priority within the selected key. Interactive work can jump ahead within its key while other keys still get a turn. |

<a name="scheduling"></a>

## From schedule to outcome

Both modes share one scheduling API. Quartz wakes the scheduler, and Bifrost admits scheduled work to the same pools as on-demand jobs. Apps without schedules can skip Quartz.

- **Cadence.** Five-field cron with UTC by default, intervals, or one-shots.
- **Missed fires.** After missing 09:01–09:03, skip all three, coalesce to 09:03, or replay each in order, up to 100.
- **Full queues.** Delivery retries until its admission deadline by default. You can configure immediate rejection.
- **Tracking.** A manual trigger returns an occurrence ID. After admission, the work ID tracks execution.

PostgreSQL recovers committed schedules and pending deliveries. Retrying an already admitted occurrence returns its original work ID. In-memory state ends on restart. Start durable deployments in a fresh namespace or empty store.

The [scheduling sample](samples/Bifrost.RuntimeParity/README.md) exercises admission, replay, and full-pool rejection in memory and PostgreSQL.

## Packages

For a .NET 10 service, start with `LevelUp.Bifrost`. If your app only calls a remote service, start with `LevelUp.Bifrost.Client`.

| NuGet package | What it does | Use it when… |
| --- | --- | --- |
| `LevelUp.Bifrost` | Generates typed job handles, binds handlers, and runs jobs in memory. | You define a service or run jobs in your app. |
| `LevelUp.Bifrost.Durable` | Stores work and workflow state in PostgreSQL. | Accepted work or a paused workflow must survive a restart. |
| `LevelUp.Bifrost.AspNetCore` | Exposes authenticated job endpoints. | You host the service over HTTP. |
| `LevelUp.Bifrost.Client` | Submits jobs and reads their status and results over HTTP. | Your .NET app calls a service in another process. |
| `LevelUp.Bifrost.Quartz` | Wakes the scheduler and delivers due occurrences. | Your durable service runs scheduled work with Quartz. |
| `LevelUp.Bifrost.Agents` | Provides inference workers and typed evidence from their runs. | A job needs to call a model and record its output. |
| `LevelUp.Bifrost.Knowledge` | Provides scoped queries and actions over a domain model. | Your app needs to look up domain objects or act on them. |
| `LevelUp.Bifrost.Mcp` | Exposes and calls tools through the Model Context Protocol. | Your app serves MCP tools or your workers call an MCP server. |
| `LevelUp.Bifrost.Testing` | Controls time, transaction boundaries, and redelivery in tests. | You test retries, timing, or recovery deterministically. |
| `LevelUp.Bifrost.Schema` | Provides versioned EF Core migrations for Bifrost stores. | Your .NET migration host manages the PostgreSQL schema. |
| `LevelUp.Bifrost.Schema.Tool` | Inspects, plans, and applies schema migrations from the command line. | You manage the schema from a terminal or deployment script. |
| `LevelUp.Bifrost.Recovery.Tool` | Archives and restores PostgreSQL write-ahead logs. | You operate backups or rehearse a restore. |

**Wire contracts** let other applications read and validate the same messages.

| Package | What it provides | Use it when… |
| --- | --- | --- |
| `LevelUp.Bifrost.Contracts` (NuGet) | C# records and JSON schemas for job requests, receipts, and results. | Your .NET integration reads or writes job messages directly. |
| `@lvlup-sw/bifrost-contracts` (npm) | TypeScript types, validators, and JSON schemas for the same messages. | Your JavaScript or TypeScript integration handles job messages. |
| `LevelUp.Strategos.Contracts` (NuGet) | C# records and schemas for workflow definitions, SDLC events, and invariants. | Your .NET tooling exchanges these documents. |
| `@lvlup-sw/strategos-contracts` (npm) | TypeScript types and validators for those documents. | Your JavaScript or TypeScript tooling validates workflow or platform documents. |

**Packages with Strategos names.** The v4.0.0 Bifrost packages pull in eight of these NuGet packages. Four are optional direct installs. One is deprecated. The two Strategos wire contracts above have a separate release cycle. [Release roster](eng/release/roster.json) · [Consumer projects used to verify the packages](eng/Bifrost.PackageConsumers/Program.cs)

| Included package | What it supplies | What to reference |
| --- | --- | --- |
| `LevelUp.Strategos` | Workflow steps, branches, and approvals | `LevelUp.Bifrost` |
| `LevelUp.Strategos.Identity.Abstractions` | Workflow and agent identity interfaces | `LevelUp.Bifrost` includes these through the workflow runtime. An identity-only integration can reference the smaller package directly. |
| `LevelUp.Strategos.Generators` | Build-time generation of saga handlers, commands, and events | `LevelUp.Bifrost` brings in the analyzer. Reference the generator directly if you rely on its MSBuild props to expose custom service roles or module metadata to the compiler. |
| `LevelUp.Strategos.Agents` | Microsoft Agent Framework workflow steps and streaming | `LevelUp.Bifrost.Agents` |
| `LevelUp.Strategos.Ontology` | Domain objects, links, actions, and queries | `LevelUp.Bifrost.Knowledge` |
| `LevelUp.Strategos.Agents.Mcp` | MCP client tools for agents | `LevelUp.Bifrost.Mcp` |
| `LevelUp.Strategos.Ontology.MCP` | MCP tools for domain queries and actions | `LevelUp.Bifrost.Mcp` |
| `LevelUp.Strategos.Ontology.MCP.Hosting` | Registration of ontology tools on an MCP server | `LevelUp.Bifrost.Mcp` |

| Direct install | When you need it |
| --- | --- |
| `LevelUp.Strategos.Infrastructure` | Your host uses the supplied agent selection, loop detection, or budget policies. |
| `LevelUp.Strategos.Ontology.Generators` | You want compile-time diagnostics for domain model declarations. |
| `LevelUp.Strategos.Ontology.Npgsql` | Your host stores or queries domain objects using PostgreSQL and pgvector. |
| `LevelUp.Strategos.Ontology.Embeddings` | Your host generates vectors with an OpenAI-compatible embeddings endpoint. |
| `LevelUp.Strategos.Rag` (deprecated) | You maintain an integration with its vector-store adapter. For new code, use the ontology object-provider API in `LevelUp.Bifrost.Knowledge`. |

## Example

The [Agent Framework sample](samples/Bifrost.AgentFramework.Sample/README.md) runs one turn per chat session at a time while other sessions keep moving. It runs offline from a source checkout.

```sh
dotnet run -c Release --project samples/Bifrost.AgentFramework.Sample
```

The sample uses Keyed dispatch with one running turn per session. To give interactive turns priority over batch work within each session, select Keyed Priority for the pool and classify the turns by work class.

## Build and contribute

Install the .NET 10 SDK specified in [global.json](global.json). From a source checkout, build and run the tests.

```sh
dotnet build src/Bifrost.sln -c Release
dotnet test --solution src/Bifrost.sln -c Release
```

See the [documentation index](docs/README.md), [releases](https://github.com/lvlup-sw/bifrost/releases), and [Apache 2.0 license](LICENSE).
