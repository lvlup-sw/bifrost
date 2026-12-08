---
title: "Framework Comparison"
outline: deep
---

# Framework Comparison

:::caution[Written for the retired typed step plans]
This page shows typed step plans (`StepPlan<TState>`) or generated Wolverine sagas, which have been removed. Workflows are now `[Service]` catalogs compiled into service graphs that run on `LocalWorkflowRunner` or `DurableCoordinator`. See [workflow routes](/bifrost/guide/workflow-routes/) for the current declaration.
:::

Bifrost spans three categories that teams usually stitch together from separate tools: **tenant-fair background job pacing**, **durable multi-step workflow execution**, and **governed AI agent orchestration**. This guide compares Bifrost honestly against durable execution engines (**Restate.dev**, **DBOS**, **Temporal**), .NET background schedulers (**TickerQ**), and AI agent workflow frameworks (**Microsoft Agent Framework Workflows**, **LangGraph**).

## Quick Comparison

| Capability | Bifrost | Restate 1.8.1 | DBOS | TickerQ (10.3 / 10.5+) | Temporal | MAF Workflows | LangGraph |
| --- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **.NET 10 / 11 native** | :white_check_mark: Core | Community SDK (`0.5`) | Community alpha | :white_check_mark: Core | :white_check_mark: Official SDK (`1.22`) | :white_check_mark: Azure / Temporal | |
| **Python / TS native** | TS contracts | :white_check_mark: | :white_check_mark: | | :white_check_mark: | :white_check_mark: (Python) | :white_check_mark: |
| **Extra servers beyond Postgres** | **0** (Postgres or RAM) | `restate-server` (Rust Raft + RocksDB) | **0** (Postgres / SQLite) | **0** (Postgres / EF Core) | Temporal cluster | Azure Functions + DTS (or Temporal) | Python host + Postgres/Redis |
| **20k single-job drain (2-vCPU store, 4w)**[^bench] | **14,086.5/s** (`Relaxed`) | 6,693.4/s (`default`) | — | 591.9/s (`strict4`) / 312.9/s (`default` 32w) | — | — | — |
| **20k 8-tenant keyed fairness**[^bench] | **13,038.2/s** (`KeyedRelaxed`) | 2,452.7/s (`keyed-rules`) / 668.0/s (`virtual-object`) | — | Not supported | — | — | — |
| **Durable execution model** | Cursor + visit checkpoints & set-based SQL leases | Journaled RPC over Raft + RocksDB | Decorator step checkpoints in Postgres | Row status updates (`Idle → DueDone`) | Deterministic event-history replay | BSP superstep checkpoints | Graph state checkpoints |
| **Tenant-fair pacing & backpressure** | :white_check_mark: Bounded pools, quotas & keyed turns | VQueues concurrency / single-writer actors | Queue concurrency & rate limits | Worker cap + job priority | Multi-queue priority & fairness keys | Superstep barriers | |
| **Compile-time verification** | :white_check_mark: Roslyn (`BF*`, `AGWF*`, `AONT*`) | | | Source-gen job registration | | | |
| **Saga compensation** | :white_check_mark: Declarative inverse compensation | Manual list in handler | Manual step logic | | :white_check_mark: `Saga` | Manual edges | Manual catch |
| **Human-in-the-loop approvals** | :white_check_mark: | :white_check_mark: Awakeables | :white_check_mark: `recv` | | :white_check_mark: Signals / Updates | :white_check_mark: | :white_check_mark: Interrupts |
| **AI audit trail, confidence routing & Thompson Sampling** | :white_check_mark: Built-in | `@restatedev/harness` (TS) | Agent SDK wrappers | | Official MAF / OpenAI / LangGraph integrations | Multi-agent patterns | Multi-agent graphs |
| **License & runtime key policy** | **BSL 1.1** core and `Inspector` + **Apache-2.0** (`Contracts`, `Client`, `Aspire`) (**no keys**) | **BSL 1.1** server + **Apache-2.0** official SDKs (**no keys**) | **MIT** core + paid Conductor | `10.3`: MIT; **`10.4` / `10.5+`: mandatory `.tqlicense` runtime gate** | **MIT** Server & SDKs | **MIT** SDK (proprietary Azure DTS) | **MIT** library + commercial platform |

[^bench]: Empirical single-job dispatch numbers come from the [5-Engine Postgres Dispatch Benchmark](https://github.com/lvlup-sw/bifrost/blob/main/docs/architecture/benchmarks/postgres-dispatch-comparison.md) draining 20,000 preloaded durable jobs on Linux x64 (`--cpus=2 --memory=4g` single-node storage/server container, `DOTNET_PROCESSOR_COUNT=4` .NET 10 worker host, `fsync=on` / synchronous WAL). Note scope and transport differences: Bifrost exercises `PostgresWorkDispatcher` in-process (`CompletionBatchSize = 128`), whereas Restate dispatches over loopback HTTP/2 to an ASP.NET Core worker using community `Restate.Sdk 0.5.0`; multi-step durable workflow latency and throughput are not measured by this single-job drain harness. Cells marked `—` were not part of the harness.

---

## Empirical 20,000-Job Durable Dispatch Summary

Before comparing APIs, consider what happens under `fsync=on` and `synchronous_commit=on` when a 20,000-job backlog hits a 2-vCPU storage container:

| Engine & Mode | 64 jobs (/s) | 2,048 jobs (/s) | 20,000 jobs (/s) | Commits (Syncs) / Job | WAL KB / Job |
| --- | ---: | ---: | ---: | ---: | ---: |
| **Bifrost `Relaxed`** (`default`, 4w, 2 shards) | 2,287.5 | 11,490.3 | **14,086.5** | **0.0168** | 5.68 |
| **Bifrost `KeyedRelaxed`** (8 keys + per-key cap) | 1,337.9 | 13,149.9 | **13,038.2** | **0.0167** | 5.95 |
| **Bifrost `Exact`** (`default`, 4w) | 1,154.8 | 10,216.9 | **9,113.2** | **0.0082** | 7.93 |
| **Bifrost `Fifo`** (`default`, 4w) | 2,155.5 | 7,392.9 | **7,736.9** | **0.0083** | 8.37 |
| **Restate 1.8.1 `default`** (preloaded drain) | 2,673.6 | **13,415.6** | 6,693.4 | 0.0641 | **0.79** |
| **TickerQ 10.3.0 `unpaced64`** (live `AddBatchAsync(500)`) | 251.5 | 2,200.8 | 4,973.1 | 2.1665 | 1.41 |
| **Restate 1.8.1 `live-send`** (HTTP/2 send + drain) | 773.7 | 3,873.3 | 3,358.9 | 0.0673 | 1.84 |
| **Restate 1.8.1 `keyed-rules`** (8 keys, `128` pool / `32` key) | **6,208.1** | 12,446.6 | 2,452.7 | 0.1524 | 0.81 |
| **Restate 1.8.1 `virtual-object`** (8 single-writer actor keys) | 1,721.2 | 1,290.6 | 668.0 | 1.1260 | 0.88 |
| **TickerQ 10.3.0 `strict4`** (preload drain, 4w) | 187.6 | 542.8 | 591.9 | 6.2799 | 1.40 |
| **Hangfire 1.8.25 `w32`** (preload drain, 32w) | 222.1 | 343.4 | 423.6 | 21.0988 | 4.57 |
| **TickerQ 10.3.0 `default`** (out-of-the-box, 32w) | 217.6 | 494.6 | 312.9 | 6.5321 | 1.41 |

Under synchronous durability, `XLogFlush` / WAL sync frequency dominates wall-clock throughput. Bifrost claims and completes up to 128 jobs per single-CTE SQL statement (`0.008–0.017` commits/job), sustaining **14,086.5 jobs/s** on stock PostgreSQL 16 without a sidecar server.

---

## Detailed Comparison

### Restate.dev (1.8.1)

[Restate](https://restate.dev/) is a durable execution engine written in Rust that journals RPC invocations, promises ("awakeables"), and keyed Virtual Object state in its own Raft log and RocksDB storage engine, calling polyglot worker services over HTTP/2 (official SDKs for TypeScript, Java/Kotlin, Go, Python, and Rust; .NET support is provided via the third-party community `Restate.Sdk` package).

**Strengths:**
- **Compact storage engine & strong burst throughput:** Because Restate writes to an embedded Rust Raft log + RocksDB LSM-tree without 8 KB SQL B-tree full-page images, it writes only **`0.79 KB/job`** on drain (`1.84 KB/job` full send + drain) and leads at moderate preloaded depths (`6,208.1/s` at 64 jobs; **`13,415.6/s`** at 2,048 jobs).
- **Polyglot RPC model:** One `restate-server` cluster can coordinate TypeScript, Java, Go, Python, Rust, and C# handlers.
- **Clean BSL 1.1 licensing:** Like Bifrost, Restate licenses its server under **BSL 1.1** (converting to Apache-2.0 after 4 years, no runtime license keys for internal/embedded use) and its SDKs under **Apache-2.0**.

**Limitations:**
- **Requires operating a separate stateful distributed system:** If your .NET application already runs on PostgreSQL, Restate adds a stateful Rust Raft + RocksDB cluster to deploy, back up, monitor, and reconcile alongside your relational transactions.
- **Deep-backlog & flow-control overhead:** Every Restate invocation runs over its own HTTP/2 stream and partition state machine. At **20,000** preloaded jobs on 2 vCPUs, RocksDB L0 flushes and partition scheduling settle Restate `default` to **`6,693.4/s`** (`3,358.9/s` `live-send`). Turning on Restate 1.8's scoped concurrency/keyed fairness rules (`keyed-rules`, 8 keys) doubles WAL syncs/job (`0.064 → 0.152`) and drops throughput to **`2,452.7/s`**—whereas **Bifrost `KeyedRelaxed` reaches `13,038.2/s` (`5.32×`)** on PostgreSQL 16. Restate Virtual Objects serialize one active writer per key (`668.0/s` across 8 keys).
- **No compile-time workflow verification or AI governance:** Workflow structure is imperative C# code checked only at runtime, with no Roslyn `AGWF*`/`AONT*` diagnostics, Thompson Sampling bandit selection, or typed ontology MCP server.

**Choose Restate when:**
- You run polyglot microservices that share durable RPCs across TypeScript, Rust, Java, and .NET
- Sub-kilobyte WAL amplification and `< 2,048`-job burst latency matter more than avoiding a second stateful server

**Choose Bifrost when:**
- You want **zero extra servers** beyond the PostgreSQL 16 database your .NET 10 app already runs
- You need high-throughput tenant-fair queues under deep backlogs (`13,038.2/s` `KeyedRelaxed`)
- You want compile-time verified `StepPlan<TState>` workflows, ontology analyzers, and AI agent governance

---

### DBOS

[DBOS](https://www.dbos.dev/) (Database-Oriented Operating System) provides open-source (`MIT`) durable execution libraries for TypeScript, Python, and Go that checkpoint workflow and step completions directly inside PostgreSQL—sharing Bifrost's core conviction that **PostgreSQL alone is enough for durable execution**.

**Strengths:**
- **Zero extra infrastructure:** Like Bifrost, DBOS runs inside your application process against standard PostgreSQL with no external coordinator cluster.
- **Low-friction decorator API:** Annotating Python or TypeScript functions with `@DBOS.workflow()` and `@DBOS.step()` persists step outputs for replay on crash recovery.
- **Permissive MIT core:** Core libraries are MIT-licensed (commercialized via DBOS Cloud / DBOS Pro operational tooling).

**Limitations:**
- **No native .NET 10 runtime:** DBOS targets Python, TypeScript, and Go. .NET 10 services would have to bridge out of process over HTTP.
- **Per-step checkpoint model vs. set-based pacing & event-sourced sagas:** DBOS records step checkpoints for crash recovery, rather than combining stripe-sharded set-based batch pacing (`128` jobs/CTE), keyed tenant turn-taking with per-key concurrency caps, and immutable event-sourced agent audit streams.
- **No compile-time graph or ontology analysis:** Decorator wiring is validated at runtime, with no Roslyn analyzer equivalent (`AGWF*`/`AONT*`), declarative LIFO `StepCompensation`, or Thompson Sampling agent selection.

**Choose DBOS when:**
- Your stack is Python, TypeScript, or Go and you want lightweight Postgres-backed durable functions under an MIT license

**Choose Bifrost when:**
- You build on **.NET 10** and want Postgres-native durable execution, high-throughput tenant-fair workload pacing, compile-time verified workflows, and governed AI agents in one cohesive runtime

---

### TickerQ (10.3 / 10.5+)

[TickerQ](https://tickerq.net/) is a .NET background job and cron scheduler that uses C# source generators to avoid runtime reflection and persists time/cron tickers via EF Core (including PostgreSQL).

**Strengths:**
- **Familiar .NET job ergonomics:** Simple `[TickerFunction]` attributes for fire-and-forget time tickers and cron jobs, plus an optional dashboard package.
- **Reflection-free dispatch:** Source-generated delegate registration keeps startup fast for basic scheduled tasks.

**Technical & Licensing Comparison:**
- **Job scheduler vs. unified durable workflow & agent engine:** TickerQ schedules individual jobs and parent-child triggers. It does not provide durable multi-step sagas with declarative LIFO compensation, durable human-in-the-loop approval gates, compile-time workflow/ontology verification (`AGWF*`/`AONT*`), event-sourced LLM decision histories, or tenant-keyed fair queuing.
- **20,000-job PostgreSQL throughput (`23.8×` gap on 4-worker preload drain):** Under PostgreSQL 16 with `fsync=on`, TickerQ's preloaded backlog path executes multiple per-row status updates (`Idle → Queued/LockHolder → InProgress → DueDone`, **`6.28–6.53` commits/job**). At 20,000 jobs on 2 PostgreSQL vCPUs, TickerQ `10.3.0` drains **`591.9/s`** at 4 workers and *degrades* under lock/commit contention at higher concurrency (**`312.9/s`** at its out-of-the-box 32-worker default; **`240.8/s`** at 64 workers; **`4,973.1/s`** in unpaced live `AddBatchAsync(500)` mode). Bifrost's set-based batch handoff commits **`0.008–0.017` times/job** and drains **`14,086.5/s`** (`Relaxed`) on the identical 4-worker, 2-vCPU hardware.
- **Critical 10.3 → 10.4 / 10.5+ licensing shift (runtime license-key gate):** TickerQ `10.3.0` was the final MIT-licensed release. Starting in `10.4.0` and continuing in `10.5+`, TickerQ switched to a commercial/restricted license enforced at runtime by `TickerQLicenseHostedService`, which checks for a cryptographically signed `tickerq.tqlicense` file and **disables job execution** when the license file is absent or invalid. By contrast, Bifrost's `BSL 1.1` core is **free in production forever inside your commercial or internal apps with zero license keys and zero runtime kill switches**, and converts automatically to `Apache-2.0` after 4 years.

**Choose TickerQ when:**
- You only need low-rate cron/time tickers (`< 500/s`), accept managing `.tqlicense` files in `10.5+` (or pinning `10.3.0`), and do not need tenant fairness or durable multi-step workflows

**Choose Bifrost when:**
- You refuse runtime license-key gates in your production execution path
- You need bounded backpressure, tenant-keyed fairness, receipt recovery, and `10,000+` durable jobs/s on PostgreSQL
- Your roadmap grows from background jobs into human approvals, sagas, and AI agents

---

### LangGraph

[LangGraph](https://www.langchain.com/langgraph) is part of the LangChain ecosystem, providing a graph-based approach to building agent workflows in Python (and JavaScript).

**Strengths:**
- Rich ecosystem of LangChain integrations
- Active community and comprehensive documentation
- Flexible graph-based composition
- Three checkpointing modes (`exit`, `async`, `sync`) for different durability trade-offs
- `MIT`-licensed open-source library

**Technical Details:**

| Mode | Behavior | Trade-off |
| --- | --- | --- |
| `exit` | Persist only on completion/error/interrupt | Best performance, no mid-execution recovery |
| `async` | Persist asynchronously while next step runs | Good balance, small crash-during-write risk |
| `sync` | Persist synchronously before each step | Highest durability, per-step write latency |

**Limitations:**
- **No .NET support** — Python and JavaScript/TypeScript only
- **No compensation/rollback** — Must implement manually in exception handlers
- **State checkpoints, not decision event sourcing** — Checkpoints capture current state, not full immutable prompt/decision provenance
- **No tenant-paced work pools or Thompson Sampling** — Manual routing or static model selection only

**Definition Style:**
```python
from langgraph.graph import StateGraph, END

builder = StateGraph(AgentState)
builder.add_node("agent", call_model)
builder.add_conditional_edges("agent", should_continue, {
    "continue": "agent",
    "end": END,
})
graph = builder.compile(checkpointer=PostgresSaver(...))
```

**Choose LangGraph when:**
- Your team is Python-native and standardized on LangChain
- Rapid agent prototyping matters more than compile-time safety or regulated audit trails

**Choose Bifrost when:**
- You are building in .NET 10
- You need complete event-sourced audit trails ("what exact context did the agent see?")
- You want compile-time validation, declarative compensation, and Thompson Sampling agent selection

---

### Microsoft Agent Framework Workflows

[Microsoft Agent Framework Workflows](https://learn.microsoft.com/en-us/agent-framework/user-guide/workflows/overview) is Microsoft's graph-based orchestration system for AI agent applications, running on Azure Functions with the Durable Task Scheduler (DTS).

**Strengths:**
- **5 built-in multi-agent patterns:** Sequential, Concurrent, Group Chat, Handoff, Magentic
- **DTS Dashboard:** Visual debugging UI showing agent interactions, conversation history, and tool calls
- **Serverless economics:** Scale-to-zero during long human-in-the-loop waits on Azure Functions
- **BSP execution model:** Bulk Synchronous Parallel superstep barriers (`Superstep N → BARRIER → Checkpoint → Superstep N+1`)

**Limitations:**
- **Azure DTS coupling for native MAF Workflows** — Out-of-the-box Azure serverless durability relies on Azure Functions + proprietary Azure Durable Task Scheduler (though MAF agents can also run on Temporal via Temporal's official MAF integration or on Bifrost's PostgreSQL runtime)
- **Slowest-branch barrier** — BSP supersteps block until all parallel executors in the superstep finish
- **No declarative compensation, compile-time graph checks, or Thompson Sampling**

**Definition Style:**
```csharp
var builder = new WorkflowBuilder();
builder.AddNode<TriageExecutor>("triage");
builder.AddNode<BillingExecutor>("billing");
builder.AddConditionalEdge("triage", "billing", msg => msg.Type == "billing");
var workflow = builder.Build();
```

::: tip Deep Dive
For a comprehensive architectural walkthrough, see [MAF Workflows Deep Dive](/learn/maf-deep-dive).
:::

**Choose MAF Workflows when:**
- You are all-in on Azure Functions + DTS and want pre-built Group Chat / Handoff patterns with serverless scale-to-zero

**Choose Bifrost when:**
- You need cloud-agnostic portability on any PostgreSQL 16 host
- You need bounded workload pacing, event-sourced audit trails, compile-time validation, and DSL compensation

---

### Temporal

[Temporal](https://temporal.io/) is a battle-tested distributed workflow orchestration platform (`MIT`-licensed Server and SDKs) used at massive scale for mission-critical microservice orchestration.

**Strengths:**
- **Proven multi-language maturity** — Production-hardened across Go, Java, TypeScript, Python, and .NET (`Temporalio` 1.22), including official integrations for Microsoft Agent Framework (.NET and Python), OpenAI Agents SDK, and LangGraph
- **First-class saga compensation** — `Saga` helper with LIFO execution
- **Deterministic event-history replay**, Worker Versioning, Data Converter payload encryption, and built-in Web UI

**Limitations:**
- **Operational footprint** — Self-hosting requires operating a multi-service Temporal cluster (Frontend, History, Matching, Worker services + persistence/visibility stores) or paying per-action for Temporal Cloud, versus pointing Bifrost at your existing PostgreSQL database
- **Determinism pitfalls in workflow code** — Replay rules forbid non-deterministic calls directly in workflow methods
- **No built-in tenant-fair priority pools or AI-native primitives** — Confidence routing, prompt/decision audit events, domain ontology MCP tools, and Thompson Sampling must be hand-built

**Definition Style:**
```csharp
public class OrderWorkflow : IOrderWorkflow
{
    public async Task<OrderResult> ProcessOrder(OrderInput input)
    {
        await activities.ValidateOrder(input);
        await activities.ProcessPayment(input);
        return await activities.FulfillOrder(input);
    }
}
```

**Choose Temporal when:**
- You already operate Temporal Server or Temporal Cloud across polyglot teams for general microservice sagas

**Choose Bifrost when:**
- You want Postgres-only deployment simplicity in .NET 10 with `14k+/s` paced job dispatch, compile-time verified `StepPlan<TState>` sagas, and first-class AI agent governance

---

## Compensation & Licensing Summary

### Saga Compensation

| System | Compensation Support | Mechanism |
| --- | --- | --- |
| **Bifrost** | `StepCompensation<TState, TStep>` | Declarative property in `StepPlan<TState>`, compile-time checked, automatic reverse-order (LIFO) rollback |
| **Temporal** | `Saga.addCompensation()` | Imperative runtime registration, LIFO execution |
| **Restate 1.8.1** | Manual list of undo actions | User code appends lambdas and iterates in `catch` |
| **DBOS** | Manual compensation steps | User code catches errors and invokes `@DBOS.step()` undo functions |
| **TickerQ** | None | Single-job / trigger scheduler |
| **MAF Workflows / LangGraph** | None | Manual rollback via conditional edges or exception handlers |

```csharp
[Workflow("process-order")]
public static partial class ProcessOrderWorkflow
{
    public static StepPlan<OrderState> Plan => new()
    {
        Steps =
        [
            new RunStep<OrderState, ValidateOrder>(),
            new RunStep<OrderState, ChargePayment> { Options = new() { Compensation = new StepCompensation<OrderState, RefundPayment>() } },
            new RunStep<OrderState, ReserveInventory> { Options = new() { Compensation = new StepCompensation<OrderState, ReleaseInventory>() } },
            new RunStep<OrderState, ShipOrder>(),
            new RunStep<OrderState, Confirm>(),
        ],
    };
}
```

### Licensing Comparison

| System | Core License | Wire / Client / Tooling License | Runtime License Key Required? | Production Embedded App Cost |
| --- | --- | --- | :---: | --- |
| **Bifrost (4.0+)** | **BSL 1.1** → Apache-2.0 after 4 yrs | **Apache-2.0** (`Contracts`, `Client`, `Aspire`) | **Never** | **$0 forever** for embedded apps & internal NuGet consumption (commercial license required only for standalone redistribution, or offering Bifrost to third parties as a hosted or managed workflow, scheduling, or agent orchestration service) |
| **Restate 1.8.1** | **BSL 1.1** → Apache-2.0 after 4 yrs | **Apache-2.0** (official non-.NET SDKs; community `Restate.Sdk` for .NET) | **Never** | **$0** (prohibits competing managed service) |
| **DBOS** | **MIT** | **MIT** | No | **$0** self-hosted |
| **TickerQ 10.3 / 10.5+** | `10.3`: MIT · **`10.4` / `10.5+`: Proprietary/Restricted** | Same as core | **Yes in `10.4+` / `10.5+`** (`tickerq.tqlicense`) | Execution disabled at startup in `10.4+` without valid signed license file |
| **Temporal** | **MIT** | **MIT** | No | **$0** self-hosted (or Temporal Cloud usage pricing) |
| **MAF Workflows** | **MIT** SDK | **MIT** | Azure subscription | Azure Functions + Durable Task Scheduler consumption billing |
| **LangGraph** | **MIT** library | **MIT** | No (self-hosted) | **$0** self-hosted (commercial LangGraph Platform for managed hosting) |

---

## Unique Bifrost Capabilities

### Event-Sourced Decision Audit Trail

Unlike row-status schedulers or state-only checkpointers, Bifrost records every agent decision as an immutable event:

```csharp
AgentDecisionEvent {
    WorkflowId = "order-123",
    StepName = "AssessClaim",
    InputContext = "Full prompt sent to model...",
    OutputDecision = "Claim approved with conditions...",
    ModelVersion = "gpt-4o-2024-05-13",
    Confidence = 0.87m,
    TokensUsed = 1247,
    Timestamp = "2026-04-15T10:30:00Z"
}
```

### Thompson Sampling Agent Selection

[Thompson Sampling](https://en.wikipedia.org/wiki/Thompson_sampling) is a contextual multi-armed bandit algorithm built into `LevelUp.Bifrost.Agents` that balances **exploitation** (routing to proven models/agents) and **exploration** (evaluating alternatives) automatically per task category:

```csharp
var selector = services.GetRequiredService<IAgentSelector>();
var selection = await selector.SelectAgentAsync(new AgentSelectionContext
{
    AvailableAgentIds = ["analyst-a", "analyst-b", "analyst-c"],
    TaskDescription = "Analyze the quarterly sales data"
});

await selector.RecordOutcomeAsync(
    selection.SelectedAgentId,
    selection.TaskCategory,
    AgentOutcome.Succeeded(confidenceScore: 0.92));
```

### Compile-Time Validation (`AGWF*` & `AONT*`)

Roslyn source generators and analyzers validate workflow definitions and domain ontologies during `dotnet build`—turning missing terminal steps, unmatched `Fork`/`Join` pairs, duplicate step names, or invalid ontology preconditions into immediate build diagnostics (`AGWF001`–`AGWF014+`, `AONT*`) rather than production exceptions.

### Confidence-Based Routing

Low-confidence model outputs route to human review declaratively without custom branching boilerplate:

```csharp
new RunStep<DocumentState, ClassifyDocument>
{
    Options = new()
    {
        RequiredConfidence = 0.9,
        OnLowConfidence = [new RunStep<DocumentState, RequestManualClassification>()],
    },
}
```

---

## Decision Guide

**Choose Bifrost when:**
- :white_check_mark: You build on **.NET 10** and want **PostgreSQL-native** durable execution and workload pacing with **zero extra servers**
- :white_check_mark: You need **10,000+ durable jobs/sec** with bounded backpressure and tenant-keyed fairness (`KeyedRelaxed` / `KeyedExact`)
- :white_check_mark: You refuse runtime license-key kill switches in your job or workflow engine
- :white_check_mark: You want compile-time verified workflows (`AGWF*`), declarative compensation, human approvals, and governed AI agents (`LevelUp.Bifrost.Agents`, `Knowledge`, `Mcp`) on one foundation

**Consider alternatives when:**
- You coordinate polyglot non-.NET RPC services and accept running a dedicated Rust cluster → **Restate.dev**
- Your stack is Python, TypeScript, or Go and you want Postgres-only durable decorators → **DBOS**
- You already operate a multi-team **Temporal** cluster for non-AI microservice sagas → **Temporal**
- You are Python-only and prototyping inside the LangChain ecosystem → **LangGraph**
- You are standardized on Azure Functions + Azure Durable Task Scheduler → **MAF Workflows**

---

## What's Next

Ready to get started? Head to the [installation guide](/guide/installation) to add Bifrost to your project, or explore [complete examples](/examples/) of jobs, workflows, and agents in action.
