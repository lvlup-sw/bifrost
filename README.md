<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/brand/bifrost-lockup-dark.svg">
  <img src="docs/brand/bifrost-lockup-light.svg" alt="Bifrost" width="300">
</picture>

# Durable jobs and workflows on PostgreSQL

[![NuGet](https://badgen.net/nuget/v/LevelUp.Bifrost)](https://www.nuget.org/packages/LevelUp.Bifrost)
[![Publish NuGet](https://img.shields.io/github/actions/workflow/status/lvlup-sw/bifrost/publish.yml?label=publish)](https://github.com/lvlup-sw/bifrost/actions/workflows/publish.yml)
[![License: BSL 1.1 / Apache-2.0](https://img.shields.io/badge/License-BSL%201.1%20%2F%20Apache--2.0-007ec6)](LICENSE)
[![Benchmarks: 2.3× Restate's HTTP/2 throughput](https://img.shields.io/badge/benchmarks-2.3%C3%97%20Restate%27s%20HTTP%2F2%20throughput-DF752C)](https://bifrost.lvlup.software/)

**Bifrost runs durable background jobs and workflows for .NET 10 on the PostgreSQL you already have.** Start embedded in-process with bounded, tenant-fair job pools, or deploy `LevelUp.Bifrost.Server` over HTTP/2 alongside stateless `LevelUp.Bifrost.Server.Sdk` workers without operating a second storage engine beyond PostgreSQL.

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
| `LevelUp.Bifrost.Durable` | Accepted work or paused workflows must survive restarts in an embedded .NET host. |
| `LevelUp.Bifrost.Server` | You run a stateless HTTP/2 durable coordinator and dispatcher over PostgreSQL 16+. |
| `LevelUp.Bifrost.Server.Sdk` | Your stateless worker hosts HTTP/2 job handlers, sub-step memos, and state upcasters. |
| `LevelUp.Bifrost.Quartz` | You run scheduled work alongside on-demand pools. |
| `LevelUp.Bifrost.AspNetCore` | You host an embedded job or workflow service over HTTP. |
| `LevelUp.Bifrost.Client` | Your app calls a Bifrost service in another process. |
| `LevelUp.Bifrost.Agents` | Workflows call LLMs and need reproducible audit trails. |

The [package reference](docs/src/content/docs/reference/packages.md) lists every package, including Aspire, the Inspector, the knowledge ontology, MCP, contracts, and the schema and recovery tools.


## Resume a workflow after a restart

A customer may pay days after you issue an invoice. Declare one typed signal for both the workflow and the code that records payment.

<!-- snippet: payments-declare -->
```csharp
public sealed record Invoice(string Id, string? PaidBy = null);

public sealed record Payment(string Reference);

[Service("payments")]
[IncludesWorkflow<CollectPayment>]
public static partial class Payments
{
    public static MessageContract<Payment> Contract { get; } = new("payment.v1", 1);
    public static WorkflowSignal<Payment> Received { get; } = new("payment-received", Contract);
}

[Workflow("collect", 1, "invoice.v1")]
public sealed class CollectPayment : Workflow<Invoice>
{
    public override WorkflowPlan<Invoice> Flow =>
    [
        AwaitSignal("wait", Payments.Received, static (s, payment) => s with { PaidBy = payment.Reference }),
        Finish("paid"),
    ];
}
```

Configure a [PostgreSQL host](docs/src/content/docs/guide/workflow-consumption.md) with an authenticated principal, admission and run access policies, and `AddWorkflowHistory()`. Resolve `IWorkflowRunClient` in the caller's scope. Bifrost commits the start and handles delivery. Keep the invoice ID stable on retries and save the accepted run ID.

<!-- snippet: payments-start -->
```csharp
internal static async Task<WorkflowRunId> StartAsync(
    IWorkflowRunClient workflows, Invoice invoice, CancellationToken ct)
{
    var start = await workflows.StartAsync(Payments.Workflows.CollectV1, invoice, deliveryKey: invoice.Id, cancellationToken: ct);
    return start switch
    {
        WorkflowStartResult<Invoice>.Accepted accepted => accepted.Run.Id,
        WorkflowStartResult<Invoice>.Rejected rejected => throw new InvalidOperationException(rejected.Reason.ToString()),
        _ => throw new InvalidOperationException(),
    };
}
```

After a restart, pass the saved ID to a fresh client. Each operation checks authorization. Use the same payment reference when retrying a signal. The watch reads committed updates through completion. Cancelling the watch stops the observer and leaves the workflow running.

<!-- snippet: payments-resume -->
```csharp
internal static async Task<WorkflowSnapshot<Invoice>> RecordPaymentAsync(
    IWorkflowRunClient workflows, WorkflowRunId id, Payment payment, Action<WorkflowUpdate> report, CancellationToken ct)
{
    var run = await workflows.GetRunAsync(Payments.Workflows.CollectV1, id, ct)
        ?? throw new InvalidOperationException("Invoice unavailable.");
    var delivery = await run.SignalAsync(Payments.Received, payment, deliveryKey: payment.Reference, cancellationToken: ct);
    if (delivery is WorkflowSignalDisposition.Conflict or WorkflowSignalDisposition.Ignored)
    {
        throw new InvalidOperationException(delivery.ToString());
    }

    await foreach (var update in run.WatchAsync(cancellationToken: ct))
    {
        report(update);
    }

    return await run.GetSnapshotAsync(ct);
}
```

<details>
<summary>Commit a new invoice and its workflow together</summary>

If you own the transaction, resolve `DurableWorkflowClient` and use an open connection to the same PostgreSQL database. This example assumes a new invoice with a unique ID. The run ID stays provisional until commit. Disposing an uncommitted transaction rolls it back.

<!-- snippet: payments-stage -->
```csharp
internal static async Task<WorkflowRunId> SaveAndStartAsync(
    DurableWorkflowClient client, NpgsqlConnection connection, Invoice invoice, CancellationToken ct)
{
    await using var transaction = await connection.BeginTransactionAsync(ct);
    var start = await client.StageStartAsync(Payments.Workflows.CollectV1, invoice, invoice.Id, transaction, ct);
    if (start is not StagedWorkflowStart<Invoice>.Accepted accepted)
    {
        throw new InvalidOperationException("Invoice admission failed.");
    }

    await using var insert = new NpgsqlCommand(
        "INSERT INTO invoices (id, run_id) VALUES ($1, $2)", connection, transaction);
    insert.Parameters.AddWithValue(invoice.Id);
    insert.Parameters.AddWithValue(accepted.Id.Value);
    await insert.ExecuteNonQueryAsync(ct);
    await transaction.CommitAsync(ct);
    await accepted.AfterCommitAsync();
    return accepted.Id;
}
```

Call `AfterCommitAsync()` only after confirmed commit. If the connection drops during commit, check the invoice row before retrying. Reuse the original input and delivery key to recover an authorized start.

</details>

The [compiled scenario](tests/Bifrost.Scenarios/GettingStarted/WorkflowConsumption.cs) and [PostgreSQL test](tests/Bifrost.Scenarios/WorkflowConsumptionTests.cs) exercise both paths and verify the paid invoice in a fresh host.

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

Every number below is the median of five interleaved rounds on a pinned 4-vCPU Linux host (`--store-cpus 0,1` with 4 GiB RAM for PostgreSQL 16 or `restate-server`; `--worker-cpus 2,3` for all workers and drivers; `fsync=on`, `synchronous_commit=on`, `full_page_writes=on`), recorded at commit `e9d5dd90f9150188a48677b206b167391c530c72` (`v4.1.0-rc.7-27-ge9d5dd90`) against the calibrated `v4.1.0-rc.7` baseline (`0617cf5e44ddee2bfa64f4076528824f9d00b6f6`). Every row states its exact transport arm so embedded in-process `.NET` numbers are never conflated with symmetric HTTP/2 loopback calls.

| Engine & arm | Transport arm | 20k drain (jobs/s) | WAL syncs / job | WAL bytes / job | CPU ms / job (store + worker) |
| --- | --- | ---: | ---: | ---: | ---: |
| **Bifrost `Fifo`** (`hosted`, PostgreSQL 16) | Embedded in-process .NET | **24,065** | **0.0160** | 969 | **0.037** |
| **Bifrost `Relaxed`** (`hosted`, PostgreSQL 16) | Embedded in-process .NET | **20,268** | **0.0316** | 1,288 | **0.081** |
| **Bifrost `KeyedRelaxed`** (`hosted`, 8 capped keys, PostgreSQL 16) | Embedded in-process .NET | **17,209** | **0.0316** | 1,315 | **0.100** |
| **`LevelUp.Bifrost.Server`** (`bifrost-server`, PostgreSQL 16) | **HTTP/2 loopback** | **14,347** | **0.0069** | 1,525 | **0.086** |
| Restate 1.8.1 `restate-default` (Raft loglet + RocksDB) | HTTP/2 loopback | 6,225 | 0.0563 | **801** | 0.235 |
| DBOS 1.10.0 `dbos-default` (PostgreSQL 16) | In-process Go SDK | 4,459 | 0.0242 | 1,657 | 0.381 |
| Restate 1.8.1 `restate-keyed-rules` (8 capped keys) | HTTP/2 loopback | 1,935 | 0.1450 | **834** | 0.344 |

- **Symmetric HTTP/2 server comparison (Gate G3, [summary CSV](docs/architecture/benchmarks/postgres-dispatch-2026-12-10-g3-summary.csv), [latency CSV](docs/architecture/benchmarks/postgres-dispatch-2026-12-10-g3-latency-summary.csv)):** Over identical HTTP/2 loopback dispatch, `LevelUp.Bifrost.Server` drains 20,000 jobs at **14,347 jobs/s** (**2.30×** Restate `6,225/s` and **3.22×** DBOS `4,459/s`). Under live open-loop arrivals, `Bifrost.Server` keeps up in `5/5` rounds at `100/s` (**p50 5.68 ms**, p99 9.51 ms vs Restate p50 8.84 ms, p99 43.14 ms) and `4,000/s` (**p50 15.15 ms**, **p99 24.06 ms** vs Restate p50 44.08 ms, p99 83.69 ms). At `1,000/s`, Restate leads on median latency (**p50 8.05 ms** vs `Bifrost.Server` 11.56 ms), while `Bifrost.Server` leads on tail latency (**p99 23.81 ms** vs Restate 56.05 ms).
- **Durable three-step workflows (Gates G1 & G3, 2,048 runs):** `LevelUp.Bifrost.Server` over HTTP/2 loopback completes **1,590 runs/s (4,771 steps/s)** on PostgreSQL 16 (**1.29×** DBOS `1,231 runs/s` / `3,693 steps/s`), and embedded `Bifrost` completes **1,004 runs/s (3,012 steps/s)** ([Phase 1 CSV](docs/architecture/benchmarks/postgres-dispatch-2026-12-10-phase1-summary.csv), **51.9×** the `v4.1.0-rc.7` supervised baseline). Restate leads raw three-step workflow throughput at **5,683 runs/s (17,048 steps/s)** and writes fewer bytes per job (**801 B** vs `969–1,525 B`) because its embedded RocksDB loglet avoids 8 KiB SQL page images, at the cost of operating and backing up a separate non-relational storage cluster outside PostgreSQL PITR.

[Methodology, calibrated host records, every arm and depth, and reproduction](docs/architecture/benchmarks/postgres-dispatch-comparison.md)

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
