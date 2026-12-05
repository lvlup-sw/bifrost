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

Say 100 users request a PDF at once, and your renderer can handle 10 jobs at a time. If every request calls `await RenderAsync()`, all 100 can reach the renderer. With Bifrost, we can easily setup the following capabilities:

- Run up to **10 jobs** at a time.
- Queue up to **50 more**.
- Ask later callers to try again when the queue is full.

Register a typed handler and set your limits. Bifrost runs the jobs and lets you choose how to share worker capacity. You can give interactive jobs priority over batch work or keep one busy tenant from taking all the worker slots.

The default queue runs in your app’s memory. If accepted jobs need to survive a restart, use the optional PostgreSQL-backed service. Your app can confirm that a job is queued and let callers check its status later. On-demand and scheduled jobs can share the same worker pool.

A job can also be one step in a larger workflow. Use the Strategos packages to describe the steps in C#, wait for approval, or compensate for a step that already ran. Workflow and ontology definitions can be shared with TypeScript tools.

## Run a job

Add Bifrost to a .NET 10 application.

```bash
dotnet add package LevelUp.Bifrost --version 4.0.0
```

Declare the job’s input and result, give it a version, and bind its handler. In the [one-job application](tests/bifrost-one-job-smoke/Echo.cs), the handler returns the text it receives. The [caller](tests/bifrost-one-job-smoke/Program.cs) starts the job with a delivery key. If the caller loses the response, it can use that key to recover the original receipt. The work ID on the receipt lets it check the status and read the result.

<a name="core-concepts"></a>
<a name="priority-dispatch"></a>

## Choose a dispatch policy

Each in-memory or PostgreSQL pool uses one policy. FIFO starts the oldest eligible job. Pool-wide priority lets interactive work move ahead of batch work. Tenant rotation gives other tenants a turn, even when one tenant has a backlog. Within a tenant’s turn, relaxed priority samples queue heads to select the next job. [Pool policies](src/Bifrost/Services/ServiceDefinition.cs) · [Relaxed dispatch sample](samples/Bifrost.RelaxedDispatch/)

The [Agent Framework sample](samples/Bifrost.AgentFramework/README.md) runs one turn per chat session at a time while other sessions keep moving. It runs offline from a source checkout.

<a name="scheduling"></a>

## From schedule to outcome

Both modes share one scheduling API. A schedule can fire once, at an interval, or on a five-field cron expression. If the scheduler misses 09:01 through 09:03, you can skip all three fires, coalesce them into the 09:03 occurrence, or replay them in order up to a configured limit.

Run the scheduling sample from the repository root. The first command triggers a schedule twice with the same request ID and recovers the original work ID. The second fills the pool and shows what happens when the admission deadline expires.

```bash
dotnet run --project samples/Bifrost.RuntimeParity -- memory
dotnet run --project samples/Bifrost.RuntimeParity -- memory full
```

PostgreSQL recovers committed schedules and pending deliveries. In-memory state ends on restart. The [scheduling sample](samples/Bifrost.RuntimeParity/) shows how to run the same declaration against a disposable PostgreSQL database.

## Build a workflow

The [content publishing sample](samples/ContentPipeline/ContentWorkflow.cs) has four steps. A draft goes through review and approval before it can be published.

```csharp
var workflow = Workflow<ContentState>
    .Create("content-pipeline")
    .StartWith<GenerateDraft>()
    .Then<AiReviewContent>()
    .Then<AwaitHumanApproval>()
    .Finally<PublishContent>();
```

Run `dotnet run --project samples/ContentPipeline` to try it with mock services. In your own project, install `LevelUp.Strategos` and `LevelUp.Strategos.Generators`. The source generator checks the workflow and emits its handlers. A durable workflow host uses Wolverine for sagas and Marten for event storage in PostgreSQL. [First workflow](docs/src/content/docs/guide/first-workflow.md) · [Parallel steps](docs/src/content/docs/guide/parallel.md) · [Approvals](docs/src/content/docs/guide/approvals.md)

## Packages

| What you are building | Start here |
| --- | --- |
| An app that runs jobs locally | `LevelUp.Bifrost` |
| A service that recovers accepted work after a restart | [`LevelUp.Bifrost.Durable`](src/Bifrost.Durable/README.md) |
| An HTTP producer or a host that serves it | [`LevelUp.Bifrost.Client`](src/Bifrost.Client/README.md) and [`LevelUp.Bifrost.AspNetCore`](src/Bifrost.AspNetCore/README.md) |
| A schedule host with clustered Quartz wakeups | [`LevelUp.Bifrost.Quartz`](src/Bifrost.Quartz/README.md) |
| A workflow with typed steps, branches, or compensation | `LevelUp.Strategos` and `LevelUp.Strategos.Generators` |
| A model of domain objects, links, and actions | [`LevelUp.Strategos.Ontology`](docs/src/content/docs/guide/ontology/index.md) |

### Share contracts with TypeScript

Use the same contracts version on both sides of an exchange. The contracts have their own releases.

| Documents you exchange | NuGet | npm |
| --- | --- | --- |
| Job requests, receipts, status, and results | [`LevelUp.Bifrost.Contracts` 0.1.0](https://www.nuget.org/packages/LevelUp.Bifrost.Contracts/0.1.0) | [`@lvlup-sw/bifrost-contracts` 0.1.0](https://www.npmjs.com/package/@lvlup-sw/bifrost-contracts/v/0.1.0) |
| Workflow and ontology definitions | [`LevelUp.Strategos.Contracts` 0.19.1](https://www.nuget.org/packages/LevelUp.Strategos.Contracts/0.19.1) | [`@lvlup-sw/strategos-contracts` 0.19.1](https://www.npmjs.com/package/@lvlup-sw/strategos-contracts/v/0.19.1) |

The [Bifrost contracts guide](contracts/README.md) shows how to validate job messages in .NET and TypeScript. The [Strategos contracts reference](src/Bifrost.Platform.Contracts/README.md) covers workflow schemas, Zod validators, and compatibility.

## Build and contribute

Install the .NET SDK specified in [global.json](global.json). From the repository root, run `dotnet build bifrost.slnx -c Release`. See the [contributing guide](CONTRIBUTING.md), [releases](https://github.com/lvlup-sw/bifrost/releases), and [Apache 2.0 license](LICENSE).
