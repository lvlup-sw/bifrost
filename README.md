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

Register a typed render handler and send both kinds of work to the same pool. Run up to **10 jobs**, queue up to **50 more**, and ask later callers to try again when the queue is full. With keyed priority, tenants take turns. Within each tenant, give a PDF someone is waiting for priority over the nightly batch.

The default queue runs in your app’s memory. Use the PostgreSQL-backed service when accepted work must survive a restart. If the connection drops after Bifrost accepts a request, the caller can submit the same input with the same delivery key to recover the original receipt. The caller can then use the work ID to check the result. [Receipt recovery example](tests/bifrost-one-job-smoke/Program.cs)

If the PDF needs sign-off, make rendering one step in a durable workflow. After rendering, the workflow waits for a reviewer. Approval sends the PDF to publication. Rejection sends it back for revision. If the host restarts while the reviewer is away, the workflow resumes from its saved state. [Document approval walkthrough](docs/src/content/docs/guide/approvals.md)

## Design

![With a .NET channel and BackgroundService, your app implements worker coordination and dispatch rules. With Bifrost, your app chooses a policy and supplies the typed handler. Bifrost manages the pool.](docs/images/execution-ownership.svg)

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

Bifrost targets .NET 10. Start with [`LevelUp.Bifrost`](https://www.nuget.org/packages/LevelUp.Bifrost) and add the integrations you need.

| Package | Purpose |
| --- | --- |
| `LevelUp.Bifrost` | In-process queues, worker pools, dispatch, and typed handlers |
| `LevelUp.Bifrost.Core` | Orchestrator abstractions and options |
| `LevelUp.Bifrost.Concurrency` | Standalone concurrent priority queues |
| `LevelUp.Bifrost.Resilience` | Polly policies for submission and handler execution |
| `LevelUp.Bifrost.HealthChecks` | .NET health check integration |
| `LevelUp.Bifrost.OpenTelemetry` | Queue, worker, and handler metrics |
| `LevelUp.Bifrost.Scheduling` | Shared scheduling API and Quartz integration for in-memory and durable pools |
| `LevelUp.Bifrost.Scheduling.Core` | Shared schedule, cadence, and occurrence contracts |
| `LevelUp.Bifrost.Scheduling.Testing` | Fake-clock tools for testing schedule and delivery behavior |
| `LevelUp.Bifrost.Durable` | Durable work admission, execution contracts, and worker dispatch |
| `LevelUp.Bifrost.Durable.PostgreSql` | PostgreSQL storage for accepted work, execution attempts, and result references |
| `LevelUp.Bifrost.Durable.Quartz` | Clustered Quartz wakeups and durable occurrence delivery |
| `LevelUp.Bifrost.Durable.Http` | ASP.NET Core endpoints and hosting for durable execution |
| `LevelUp.Bifrost.Durable.Client` | Typed HTTP client for submitting work, checking status, and managing schedules |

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
