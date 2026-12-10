---
title: "Framework Comparison"
outline: deep
---

# Framework Comparison

Bifrost spans three categories that teams often assemble from separate tools: **tenant-fair background job pacing**, **durable multi-step workflow execution**, and **governed AI agent orchestration**. It ships two deployment modes over the same compiled `[Service]` catalog (`U-1`) and the same PostgreSQL 16+ database:

- **Embedded .NET (`LevelUp.Bifrost.Durable`)** — in-process `PostgresWorkDispatcher` and supervisor-free workflow execution with zero extra processes.
- **Stateless HTTP/2 server (`LevelUp.Bifrost.Server` + `LevelUp.Bifrost.Server.Sdk`)** — push HTTP/2 NDJSON handler streaming, lease-token-fenced sub-step memos, external-effect permits, versioned shared-database transactional admission (`admit_remote_v1`), and operator lifecycle controls (`pause`, `resume`, `cancel`, `restart`, `migrate`).

This guide compares Bifrost against durable execution engines (**Restate.dev**, **DBOS**, **Temporal**), .NET background schedulers (**TickerQ**), and AI agent workflow frameworks (**Microsoft Agent Framework Workflows**, **LangGraph**).

## Quick Comparison

| Capability | Bifrost (Embedded & Server) | Restate 1.8.1 | DBOS 1.10.0 | TickerQ (10.3 / 10.5+) | Temporal | MAF Workflows | LangGraph |
| --- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **.NET 10 / 11 native** | :white_check_mark: Core + HTTP/2 SDK | Community SDK (`0.5`) | Community alpha | :white_check_mark: Core | :white_check_mark: Official SDK (`1.22`) | :white_check_mark: Azure / Temporal | |
| **Python / TS / Go native** | TS contracts + HTTP/2 protocol | :white_check_mark: | :white_check_mark: | | :white_check_mark: | :white_check_mark: (Python) | :white_check_mark: |
| **Stateful stores beyond Postgres** | **0** (PostgreSQL 16+ or RAM) | `restate-server` (Rust Raft + RocksDB) | **0** (PostgreSQL / SQLite) | **0** (PostgreSQL / EF Core) | Temporal cluster + DB | Azure Functions + DTS (or Temporal) | Python host + Postgres/Redis |
| **20k drain — HTTP/2 loopback**[^g3] | **14,347.2/s** (`Bifrost.Server`) | 6,224.7/s (`restate-default`) | 4,458.7/s (in-process Go) | — | — | — | — |
| **20k drain — embedded .NET**[^p1] | **24,064.5/s** (`Fifo`) / **20,267.5/s** (`Relaxed`) | — | — | 2,972/s (`live`) / 948/s (`strict4`)[^breadth] | — | — | — |
| **20k 8-key capped fairness**[^p1][^g3] | **17,208.7/s** (embedded `KeyedRelaxed`) | 1,934.7/s (HTTP/2 `keyed-rules`) | 2,849/s (`keyed-poll10`)[^breadth] | Not supported | — | — | — |
| **3-step workflow (2,048 runs)**[^g3][^p1] | **1,590.2 runs/s** (`4,770.6 steps/s`, HTTP/2 `Bifrost.Server`) · **1,004.0 runs/s** (`3,011.9 steps/s`, embedded .NET) | **5,682.6 runs/s** (**17,047.7 steps/s**, HTTP/2 RocksDB) | 1,231.0 runs/s (3,693.0 steps/s, in-process Go) | Not supported | — | — | — |
| **Single-store Postgres PITR & atomic business tx handoff** | :white_check_mark: Physical PITR + `admit_remote_v1` | Separate Raft/RocksDB snapshot boundary | :white_check_mark: Postgres | :white_check_mark: Postgres | Separate cluster store | Separate DTS store | App-managed |
| **Compile-time verification** | :white_check_mark: Roslyn (`AGWF*`, `AONT*`) | | | Source-gen job registration | | | |
| **Human-in-the-loop approvals & awakeables** | :white_check_mark: Typed gates + awakeables | :white_check_mark: Awakeables | :white_check_mark: `recv` | | :white_check_mark: Signals / Updates | :white_check_mark: | :white_check_mark: Interrupts |
| **AI audit trail, confidence routing & Thompson Sampling** | :white_check_mark: Built-in + Postgres session store | `@restatedev/harness` (TS) | Agent SDK wrappers | | Official MAF / OpenAI / LangGraph integrations | Multi-agent patterns | Multi-agent graphs |
| **License & runtime key policy** | **BSL 1.1** core, `Server` (self-host grant) & `Inspector` + **Apache-2.0** (`Contracts`, `Client`, `Server.Sdk`, `Aspire`) (**no keys**) | **BSL 1.1** server + **Apache-2.0** official SDKs (**no keys**) | **MIT** core + paid Conductor | `10.3`: MIT; **`10.4` / `10.5+`: mandatory `.tqlicense` runtime gate** | **MIT** Server & SDKs | **MIT** SDK (proprietary Azure DTS) | **MIT** library + commercial platform |

[^g3]: Symmetric HTTP/2 server session recorded on 2026-12-10 at commit `e9d5dd90f9150188a48677b206b167391c530c72` (`v4.1.0-rc.7-27-ge9d5dd90`), median of five interleaved rounds on a pinned 4-vCPU Linux host (`--store-cpus 0,1` with 4 GiB RAM, `--worker-cpus 2,3` with `DOTNET_PROCESSOR_COUNT=2` / `GOMAXPROCS=2`, PostgreSQL 16 `fsync=on`, `synchronous_commit=on`, `full_page_writes=on`, `pg_test_fsync` `fdatasync = 538 µs`). Raw tables: [`postgres-dispatch-2026-12-10-g3-summary.csv`](https://github.com/lvlup-sw/bifrost/blob/main/docs/architecture/benchmarks/postgres-dispatch-2026-12-10-g3-summary.csv) and [`postgres-dispatch-2026-12-10-g3-latency-summary.csv`](https://github.com/lvlup-sw/bifrost/blob/main/docs/architecture/benchmarks/postgres-dispatch-2026-12-10-g3-latency-summary.csv).
[^p1]: Phase 1 embedded `.NET` session recorded on 2026-12-10 at the same commit `e9d5dd90f9150188a48677b206b167391c530c72` (`v4.1.0-rc.7-27-ge9d5dd90`), median of five interleaved rounds under the same 4-vCPU pinning (`pg_test_fsync` `fdatasync = 447 µs`), against the calibrated `v4.1.0-rc.7` baseline at commit `0617cf5e44ddee2bfa64f4076528824f9d00b6f6`. Raw tables: [`postgres-dispatch-2026-12-10-phase1-summary.csv`](https://github.com/lvlup-sw/bifrost/blob/main/docs/architecture/benchmarks/postgres-dispatch-2026-12-10-phase1-summary.csv) and [`postgres-dispatch-2026-12-10-phase1-latency-summary.csv`](https://github.com/lvlup-sw/bifrost/blob/main/docs/architecture/benchmarks/postgres-dispatch-2026-12-10-phase1-latency-summary.csv).
[^breadth]: Six-engine breadth session recorded on 2026-12-09 at merge commit `6abf46f528e460a4192a2e6e23365b9c3af27c6b` (4-vCPU Xeon, `--store-cpus 0,1`, `--worker-cpus 2,3`, `fsync=on`). Full tables: [Postgres Dispatch Comparison](https://github.com/lvlup-sw/bifrost/blob/main/docs/architecture/benchmarks/postgres-dispatch-comparison.md).

---

## Verified Benchmark Summary (Commit `e9d5dd90f9150188a48677b206b167391c530c72`)

Every claim below separates **symmetric HTTP/2 loopback** (`LevelUp.Bifrost.Server` vs `Restate 1.8.1`) from **embedded in-process execution** (`LevelUp.Bifrost.Durable` in-process .NET and `DBOS 1.10.0` in-process Go), measured across five interleaved rounds per cell with `fsync=on`:

### 1. Symmetric HTTP/2 Server & Postgres Engines (Gate G3)

| Workload | Engine & arm | Transport arm | Median throughput / latency | WAL syncs | WAL bytes | Store + worker CPU |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| 20k job drain | **`LevelUp.Bifrost.Server`** (`bifrost-server`) | HTTP/2 loopback | **14,347.2 jobs/s** | **0.0069 / job** | 1,525.4 / job | **0.046 + 0.039 ms** |
| 20k job drain | Restate 1.8.1 (`restate-default`) | HTTP/2 loopback | 6,224.7 jobs/s | 0.0563 / job | **800.9 / job** | 0.142 + 0.093 ms |
| 20k job drain | DBOS 1.10.0 (`dbos-default`) | In-process Go | 4,458.7 jobs/s | 0.0242 / job | 1,656.7 / job | 0.335 + 0.046 ms |
| 3-step workflow (2,048 runs) | Restate 1.8.1 (`restate-workflow`) | HTTP/2 loopback | **5,682.6 runs/s (17,047.7 steps/s)** | 0.0444 / run | **2,813.4 / run** | **0.283 + 0.068 ms** |
| 3-step workflow (2,048 runs) | **`LevelUp.Bifrost.Server`** (`bifrost-server-workflow`) | HTTP/2 loopback | **1,590.2 runs/s (4,770.6 steps/s)** | 0.3945 / run | 12,992.6 / run | 0.836 + 0.703 ms |
| 3-step workflow (2,048 runs) | DBOS 1.10.0 (`dbos-workflow`) | In-process Go | 1,231.0 runs/s (3,693.0 steps/s) | 0.1279 / run | 3,251.4 / run | 0.790 + 0.202 ms |
| Open-loop latency `100/s` | **`LevelUp.Bifrost.Server`** (`bifrost-server`) | HTTP/2 loopback | **p50 5.68 ms · p99 9.51 ms** (`0/5` sat.) | — | — | — |
| Open-loop latency `100/s` | Restate 1.8.1 (`restate-latency`) | HTTP/2 loopback | p50 8.84 ms · p99 43.14 ms (`0/5` sat.) | — | — | — |
| Open-loop latency `1,000/s` | Restate 1.8.1 (`restate-latency`) | HTTP/2 loopback | **p50 8.05 ms** · p99 56.05 ms (`0/5` sat.) | — | — | — |
| Open-loop latency `1,000/s` | **`LevelUp.Bifrost.Server`** (`bifrost-server`) | HTTP/2 loopback | p50 11.56 ms · **p99 23.81 ms** (`0/5` sat.) | — | — | — |
| Open-loop latency `4,000/s` | **`LevelUp.Bifrost.Server`** (`bifrost-server`) | HTTP/2 loopback | **p50 15.15 ms · p99 24.06 ms** (`0/5` sat.) | — | — | — |
| Open-loop latency `4,000/s` | Restate 1.8.1 (`restate-latency`) | HTTP/2 loopback | p50 44.08 ms · p99 83.69 ms (`0/5` sat.) | — | — | — |

### 2. Embedded In-Process .NET (`LevelUp.Bifrost.Durable`, Gates G1, W4, D1–D6)

| Workload | Bifrost arm (embedded in-process .NET) | Baseline `v4.1.0-rc.7` (`0617cf5e`) | Verified `e9d5dd90` | Gain / result |
| --- | --- | ---: | ---: | --- |
| 3-step workflow (2,048 runs, `G1`) | `bifrost-workflow` | 19.3 runs/s (58.0 steps/s) | **1,004.0 runs/s (3,011.9 steps/s)** | **51.9×** throughput; `0.111` commits/step |
| 20k job drain (`D2`, `D5`) | `Bifrost Fifo` (`hosted`) | 10,837.3 jobs/s (`default`) | **24,064.5 jobs/s** | `969.3 B` WAL/job; `0.0162` commits/job |
| 20k job drain (`D2`, `D5`) | `Bifrost Relaxed` (`hosted` / `default`) | 14,050.9 / 12,990.4 jobs/s | **20,267.5 / 19,323.7 jobs/s** | Non-bimodal (`spread 1.37`); `1,288 / 1,690 B` WAL/job |
| 20k 8-key capped drain (`D4`) | `Bifrost KeyedRelaxed` (`hosted`) | 7,890.5 jobs/s (`default`) | **17,208.7 jobs/s** | **0.0954 ms** store CPU/job (resident key turns) |
| 20k strict 4-slot cap (`D3`) | `Bifrost Fifo` (`strict4`) | 1,180.8 jobs/s | **1,715.3 jobs/s** | Inline 1-round-trip claim-on-complete |
| Cold first-handler latency (`D6`) | `Bifrost Relaxed` (`cold`, 64 jobs) | ~38 ms (2026-12-09) | **5.9 ms** | Pre-warmed connections and prepared plans |
| Open-loop `100/s` & `4,000/s` (`W4`, `D1`) | `Bifrost Fifo` (`hosted`) | Saturated `5/5` at `4,000/s` | **p50 5.28 ms** (`100/s`) · **p99 10.33 ms** (`4,000/s`, `0/5` sat.) | Direct listen wake + micro-batched claim |

---

## Detailed Comparison

### Restate.dev (1.8.1)

[Restate](https://restate.dev/) is a durable execution engine written in Rust that journals RPC invocations, awakeables, and keyed Virtual Object state in its own Raft log and RocksDB storage engine, calling worker services over HTTP/2 (official SDKs for TypeScript, Java/Kotlin, Go, Python, and Rust; .NET support via community `Restate.Sdk`).

**Where Restate leads:**
- **Sub-kilobyte per-job write volume:** Restate writes to an embedded Rust Raft log + RocksDB LSM-tree without 8 KiB SQL page images, recording **`800.9 B/job`** on 20k single-job drain (vs `969.3–1,690.3 B/job` for embedded Bifrost and `1,525.4 B/job` for `Bifrost.Server` on PostgreSQL 16).
- **Raw HTTP/2 multi-step workflow rate:** Because Restate journals all three steps of a sequential workflow inside one local RocksDB partition log, `restate-workflow` reaches **`5,682.6 runs/s` (`17,047.7 steps/s`)** at 2,048 runs versus **`1,590.2 runs/s` (`4,770.6 steps/s`)** for `LevelUp.Bifrost.Server` over PostgreSQL 16.
- **`1,000/s` median HTTP/2 latency & official polyglot SDKs:** At `1,000/s` offered HTTP/2 load, Restate leads on `p50` (`8.05 ms` vs `Bifrost.Server` `11.56 ms`), and ships official SDKs across TypeScript, Java/Kotlin, Go, Python, and Rust.

**Where Bifrost leads:**
- **Single-store PostgreSQL ownership, PITR, and atomic business handoff:** Bifrost stores jobs, workflow cursors, sub-step memos, external-effect permits, and agent sessions in PostgreSQL alone. One physical PostgreSQL base backup + WAL archive (`pg_create_restore_point` / `pg_promote`) recovers business tables and workflow state to the exact same LSN, and `bifrost_allocation.admit_remote_v1` admits workflows inside the caller's own `NpgsqlTransaction`. Restate requires operating and backing up a separate stateful Raft + RocksDB cluster whose snapshots sit outside PostgreSQL PITR.
- **Higher HTTP/2 drain throughput, keyed fairness, and `4,000/s` tail latency:** Over symmetric HTTP/2 loopback (`e9d5dd90f9150188a48677b206b167391c530c72`), `LevelUp.Bifrost.Server` drains 20,000 jobs at **`14,347.2/s`** (**2.30×** Restate `6,224.7/s`), leads `100/s` latency (**p50 `5.68 ms`, p99 `9.51 ms`** vs Restate `8.84 ms` / `43.14 ms`), leads `1,000/s` `p99` (**`23.81 ms`** vs `56.05 ms`), and sustains `4,000/s` at **p50 `15.15 ms`, p99 `24.06 ms`** (**3.48× lower `p99`** than Restate's `44.08 ms` / `83.69 ms`). Under 8 capped tenant keys, embedded `Bifrost KeyedRelaxed` drains **`17,208.7/s`** versus **`1,934.7/s`** for Restate `keyed-rules`.
- **Compile-time graph verification and AI governance:** Bifrost validates `[Service]` workflow graphs, handler purity (`AGWF053`), and domain ontologies (`AONT*`) during `dotnet build`, and includes event-sourced LLM audit trails and Thompson Sampling agent selection.

**Choose Restate when:**
- You coordinate polyglot microservices across TypeScript, Rust, Java, Go, and Python and accept operating a dedicated Raft + RocksDB cluster alongside your database
- Sub-kilobyte log volume or `> 5,000 steps/s` single-partition workflow journaling matters more than unified PostgreSQL PITR

**Choose Bifrost when:**
- You want **PostgreSQL as your sole system of record**—either embedded in-process (`LevelUp.Bifrost.Durable`) or as a stateless HTTP/2 coordinator (`LevelUp.Bifrost.Server` + Apache-2.0 `LevelUp.Bifrost.Server.Sdk`)
- You need atomic SQL transaction-to-workflow handoff (`admit_remote_v1`), unified physical PITR, high-throughput tenant-keyed fairness, compile-time Roslyn verification, and governed .NET AI agents

---

### DBOS (1.10.0)

[DBOS](https://www.dbos.dev/) provides `MIT`-licensed durable execution libraries for TypeScript, Python, and Go that checkpoint workflow and step state directly inside PostgreSQL—sharing Bifrost's conviction that **PostgreSQL alone is enough for durable execution**.

**Strengths:**
- **Zero extra infrastructure:** Runs directly against standard PostgreSQL with no external coordinator cluster.
- **Low-friction decorator API & MIT license:** `@DBOS.workflow()` and `@DBOS.step()` decorators in Python/TypeScript (and Go functions) persist step outputs under an MIT core license.

**Limitations:**
- **No production .NET 10 runtime or HTTP/2 server coordinator:** DBOS targets Python, TypeScript, and Go.
- **Throughput and queue-polling latency floor:** On the identical 4-vCPU PostgreSQL 16 host (`e9d5dd90f9150188a48677b206b167391c530c72`), DBOS Go drains 20,000 jobs at `4,458.7/s` (vs `14,347.2/s` for HTTP/2 `Bifrost.Server` and `20,267.5–24,064.5/s` for embedded Bifrost), completes 2,048 three-step workflows at `1,231.0 runs/s` (`3,693.0 steps/s` vs `1,590.2 runs/s` / `4,770.6 steps/s` for `Bifrost.Server`), and exhibits a `529.8 ms` `p50` latency at `100/s` due to its 1-second queue poll interval (`3/5` runs saturate at `4,000/s`).

**Choose DBOS when:**
- Your stack is Python, TypeScript, or Go and you want embedded PostgreSQL-backed durable functions under an MIT license

**Choose Bifrost when:**
- You build on **.NET 10 / 11** (embedded or HTTP/2 server mode) and need sub-6 ms low-rate latency, `14k–24k jobs/s` set-based pacing, tenant-keyed fairness, compile-time verified routes, and governed AI agents

---

### TickerQ (10.3 / 10.5+)

[TickerQ](https://tickerq.net/) is a .NET background job and cron scheduler using C# source generators and EF Core persistence.

**Strengths:**
- **Simple .NET cron/time job ergonomics:** `[TickerFunction]` attributes for scheduled tasks without runtime reflection.

**Technical & Licensing Comparison:**
- **Job scheduler vs. durable workflow & agent runtime:** TickerQ schedules individual jobs; it does not provide multi-step durable workflows, human approval gates, awakeables, tenant-keyed fair turns, or LLM decision governance.
- **PostgreSQL commit amplification:** Under PostgreSQL 16 `fsync=on` (`6abf46f528e460a4192a2e6e23365b9c3af27c6b`), TickerQ `10.3.0` drains 20,000 preloaded jobs at `917–1,001/s` (`3.12–3.63` commits/job; `2,972/s` in `tickerq-live` `AddBatchAsync`), whereas embedded Bifrost drains `19,324–24,065/s` (`0.016–0.033` commits/job at `e9d5dd90f9150188a48677b206b167391c530c72`).
- **10.4+ runtime license-key gate:** TickerQ `10.3.0` was the final MIT release; `10.4+` / `10.5+` enforce a signed `tickerq.tqlicense` check at startup. Bifrost has **zero runtime license keys or execution gates**.

---

### LangGraph

[LangGraph](https://www.langchain.com/langgraph) provides Python and TypeScript graph orchestration for LangChain agents (`MIT` library, commercial LangGraph Platform).

- **Choose LangGraph when:** Your team is Python/TypeScript-native and standardized on LangChain.
- **Choose Bifrost when:** You build in .NET 10 / 11 and need compile-time graph & ontology analyzers (`AGWF*`, `AONT*`), bounded tenant-fair pools, PostgreSQL-persisted `Microsoft.Extensions.AI` agent sessions, and event-sourced decision provenance.

---

### Microsoft Agent Framework Workflows

[Microsoft Agent Framework Workflows](https://learn.microsoft.com/en-us/agent-framework/user-guide/workflows/overview) orchestrates multi-agent graphs using Bulk Synchronous Parallel superstep barriers on Azure Functions + Durable Task Scheduler (DTS).

- **Choose MAF Workflows when:** You are standardized on Azure Functions + proprietary Azure DTS and want serverless scale-to-zero Group Chat / Handoff templates.
- **Choose Bifrost when:** You want cloud-agnostic portability on any PostgreSQL 16+ instance (including hosting `Microsoft.Agents.AI` sessions and memoized streaming `IChatClient` turns directly in PostgreSQL via `LevelUp.Bifrost.Agents.AgentFramework.Npgsql`).

---

### Temporal

[Temporal](https://temporal.io/) is a mature `MIT`-licensed polyglot workflow platform with deterministic event-history replay and official SDKs across Go, Java, TypeScript, Python, and .NET (`Temporalio`).

- **Choose Temporal when:** You already operate Temporal Server or Temporal Cloud across polyglot teams for large-scale microservice sagas.
- **Choose Bifrost when:** You want PostgreSQL-only operational simplicity (embedded or stateless `LevelUp.Bifrost.Server`), atomic relational-to-workflow admission, bounded tenant-keyed job pools, and built-in .NET compile-time verification and AI governance.

---

## Workflow Authoring & Licensing Summary

### Compile-Time Verified Service Routes

Bifrost compiles property-authored `[Service]` catalogs and `WorkflowDefinition<TState>` routes into portable deterministic transition graphs verified by Roslyn analyzers (`AGWF*`) at build time:

```csharp
using Bifrost.Services;
using R = Bifrost.Services.Routes;

[R.Workflow("process-order", 1, "orders.state.v1")]
internal sealed class ProcessOrder : R.WorkflowDefinition<OrderState>
{
    public override void Define(R.WorkflowRoute<OrderState> flow) =>
        flow.StartWith(ChargePayment)
            .Then(AwaitComplianceApproval)
            .IfRejectedOrTimedOut(RefundAndClose)
            .FinishWith(Fulfilled);

    [R.Node("charge-payment")]
    public R.Dispatch<OrderState, ChargeRequest, ChargeReceipt> ChargePayment { get; } = new()
    {
        Job = Orders.Charge,
        Request = OrderBindings.BuildChargeRequest,
        OperationKey = OrderBindings.ChargeKey,
        AdmissionDeadline = OrderBindings.ChargeDeadline,
        OnSuccess = OrderBindings.RecordCharge,
    };

    [R.Node("await-compliance")]
    public R.Approval AwaitComplianceApproval { get; } = new()
    {
        RequiredGrant = "orders.compliance.approve",
        Timeout = TimeSpan.FromHours(24),
    };

    [R.Node("refund-and-close")]
    public R.End<OrderState, OrderCancelled> RefundAndClose { get; } = new("orders.cancelled.v1", 1)
    {
        Emit = OrderBindings.EmitCancelled,
    };

    [R.Node("fulfilled")]
    public R.End<OrderState, OrderFulfilled> Fulfilled { get; } = new("orders.fulfilled.v1", 1)
    {
        Emit = OrderBindings.EmitFulfilled,
    };
}
```

### Licensing Comparison

| System | Core / Server License | Wire / Handler SDK License | Runtime License Key Required? | Self-Hosted Production Cost |
| --- | --- | --- | :---: | --- |
| **Bifrost (4.2+)** | **BSL 1.1** → Apache-2.0 after 4 yrs (includes explicit self-hosting grant for `LevelUp.Bifrost.Server`) | **Apache-2.0** (`Contracts`, `Client`, `Server.Sdk`, `Aspire`) | **Never** | **Free forever** for embedded apps and self-hosted `LevelUp.Bifrost.Server` powering internal or customer-facing products (commercial license required only for standalone framework redistribution or offering Bifrost to third parties as a managed workflow service) |
| **Restate 1.8.1** | **BSL 1.1** → Apache-2.0 after 4 yrs | **Apache-2.0** (official non-.NET SDKs; community `Restate.Sdk` for .NET) | **Never** | **Free** self-hosted (prohibits competing managed service) |
| **DBOS 1.10.0** | **MIT** | **MIT** | No | **Free** self-hosted |
| **TickerQ 10.3 / 10.5+** | `10.3`: MIT · **`10.4` / `10.5+`: Proprietary/Restricted** | Same as core | **Yes in `10.4+` / `10.5+`** (`tickerq.tqlicense`) | Execution disabled at startup in `10.4+` without valid signed license file |
| **Temporal** | **MIT** | **MIT** | No | **Free** self-hosted (or Temporal Cloud usage pricing) |
| **MAF Workflows** | **MIT** SDK | **MIT** | Azure subscription | Azure Functions + Durable Task Scheduler consumption billing |
| **LangGraph** | **MIT** library | **MIT** | No (self-hosted) | **Free** self-hosted (commercial LangGraph Platform for managed hosting) |

---

## Decision Guide

**Choose Bifrost when:**
- :white_check_mark: You build on **.NET 10 / 11** and want **PostgreSQL 16+ as your sole durable store**—either embedded in-process (`LevelUp.Bifrost.Durable`) or over HTTP/2 (`LevelUp.Bifrost.Server` + Apache-2.0 `LevelUp.Bifrost.Server.Sdk`)
- :white_check_mark: You need **14,300+ HTTP/2 jobs/s** or **20,000+ embedded jobs/s**, sub-6 ms `100/s` `p50` latency, `24 ms` `4,000/s` `p99` tail latency, and `17,200+/s` tenant-keyed fairness
- :white_check_mark: You need unified physical PostgreSQL PITR (`pg_create_restore_point`), synchronous `pg_promote` failover recovery, and atomic domain-transaction admission (`admit_remote_v1`)
- :white_check_mark: You want compile-time verified workflows (`AGWF*`), ontology analyzers (`AONT*`), human approvals, and governed AI agents without runtime license keys

**Consider alternatives when:**
- You coordinate polyglot non-.NET RPC services, prioritize sub-kilobyte RocksDB log writes or `17k steps/s` single-partition workflow throughput, and accept operating a separate Rust cluster → **Restate.dev**
- Your stack is Python, TypeScript, or Go and you want lightweight Postgres-backed durable decorators → **DBOS**
- You already operate a multi-team **Temporal** cluster for polyglot microservice sagas → **Temporal**
- You are Python-only and prototyping inside the LangChain ecosystem → **LangGraph**
- You are standardized on Azure Functions + Azure Durable Task Scheduler → **MAF Workflows**

---

## What's Next

Head to the [installation guide](/guide/installation) to add Bifrost to your project, or explore [complete examples](/examples/) of jobs, workflows, and agents in action.
