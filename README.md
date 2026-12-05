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

![On-demand and scheduled PDFs share a bounded render pool. A caller can recover its receipt and check the result. A durable workflow can wait for approval, return the PDF for revision, or publish it once approved.](docs/images/execution-ownership.svg)

<a name="core-concepts"></a>
<a name="priority-dispatch"></a>

## Choose a dispatch policy

Each in-memory or PostgreSQL pool uses one policy. Delayed or blocked jobs wait. Cancelled jobs are skipped. Full queues reject immediate submissions unless you configure a cancellable wait.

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

For the release candidate, see the [dispatch and scheduling guide](docs/runtime-parity.md) and its shared memory and PostgreSQL sample.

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

**Workflow and domain packages** ship under their existing NuGet names. Reference one directly when you use the API or provider it supplies.

| NuGet package | What it does | Use it when… |
| --- | --- | --- |
| `LevelUp.Strategos` | Defines typed workflow steps, branches, and approval gates in C#. | You author a workflow with the fluent API. |
| `LevelUp.Strategos.Generators` | Generates saga handlers, commands, and events at build time. | Your workflow project needs the generator as a direct analyzer reference. |
| `LevelUp.Strategos.Infrastructure` | Implements agent selection, loop detection, and budget enforcement. | Your host needs these runtime policies. |
| `LevelUp.Strategos.Identity.Abstractions` | Defines workflow and agent identities and their propagation interfaces. | You provide or read identities across workflow messages. |
| `LevelUp.Strategos.Agents` | Integrates Microsoft Agent Framework with workflow steps. | Your steps use agent conversations or streamed responses. |
| `LevelUp.Strategos.Agents.Mcp` | Adapts an MCP client into an agent tool source. | Your Agent Framework integration consumes tools from an MCP server. |
| `LevelUp.Strategos.Ontology` | Defines domain objects, links, actions, and object queries. | You model a domain or implement an object provider. |
| `LevelUp.Strategos.Ontology.Generators` | Checks ontology declarations at compile time. | You want build diagnostics for your domain model. |
| `LevelUp.Strategos.Ontology.Npgsql` | Stores and queries domain objects with PostgreSQL and pgvector. | Your ontology needs a persistent object store with vector search. |
| `LevelUp.Strategos.Ontology.Embeddings` | Generates embeddings through an OpenAI-compatible endpoint. | Your domain queries need vectors from that provider. |
| `LevelUp.Strategos.Ontology.MCP` | Defines MCP tools for exploring, querying, and acting on domain objects. | You need the ontology tool definitions. |
| `LevelUp.Strategos.Ontology.MCP.Hosting` | Registers ontology tools with an MCP server. | Your host serves those tools over MCP. |
| `LevelUp.Strategos.Rag` | Provides deprecated vector-store adapters. | You maintain an existing adapter. For new integrations, use an ontology object provider. |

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
