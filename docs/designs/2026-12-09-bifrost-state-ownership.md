# Who Owns the State: Bifrost Server over PostgreSQL vs. a Vertically Integrated Store

- **Date:** 2026-12-09
- **Tracked by:** #395 (epic) · #396 (phase 1 spike) · #397 (Bifrost Server design record, draft)
- **Status:** Proposed. Research only; no runtime code changes.
- **Grounded on:** `main` at `7c71715` (4.1.0-rc.6 surface); Restate docs and blog posts as read on 2026-12-09; the 2026-12-09 benchmark session in #459
- **Builds on:** `docs/designs/2026-12-08-bifrost-server-deployment.md` in #397. Read that record first; this one does not repeat it.

## Recommendation

**Keep PostgreSQL as the system of record. Do not build a Bifrost-owned log and state store. Fix the durable workflow path before building the Bifrost Server from #397, then build the server with the five refinements below.** Write the integrated design down (this record does), and revisit it only when one of the tripwires in [When to revisit](#when-to-revisit) fires.

The reasons, in order of weight:

1. **PostgreSQL is not the bottleneck. Bifrost's workflow path is.** On dispatched jobs, Bifrost on PostgreSQL beats Restate on throughput (12,576 against 4,785 jobs/s), CPU per job (0.152 against 0.316 ms) and p99 under load (#459). On three-step durable workflows Bifrost is 163× behind Restate. DBOS, which also runs on PostgreSQL, is 36× ahead of Bifrost on the same host. The cost is in Bifrost's supervisor path (36 commits and 16 ms of store CPU per step), not in the store. A Bifrost-owned log would not remove that cost. See [Synthesis](#synthesis-with-the-2026-12-09-benchmarks).
2. **Agent steps hide latency, not cost.** A model call of hundreds of milliseconds hides a few milliseconds of durable latency. It does not hide 16 ms of store CPU per step. That cost caps a 2-vCPU PostgreSQL near 125 steps/s, and 68 steps/s was measured. An integrated log wins on per-action latency and write amplification, which matter for fine-grained actions. The workflow fix matters for every workload.
3. **The integrated store moves the hardest operations problem onto us and onto every customer.** Restate needs volumes, a Raft metadata quorum, an object store for snapshots, and its own backup story, and it still has no automated restore for a multi-node cluster ([data backup](https://docs.restate.dev/operate/data-backup)). Every Bifrost customer already knows how to back up, restore, fail over and query PostgreSQL, and every cloud sells it managed.
4. **It costs the one feature Restate cannot match.** Admitting a workflow in the application's own transaction (`IPostgresRemoteJobAdmission.SubmitAsync`) gives exactly-once handoff from business data to workflow with no outbox. An integrated store breaks that and makes every caller write an idempotency key and a retry loop.
5. **It is an amendment to U-1, not an extension of it.** U-1 says durable execution runs only through `Bifrost.Durable` on PostgreSQL, Marten and the Wolverine outbox. An integrated store is either a replacement runtime (a 5.0 break with a data migration for every persisted run) or a parallel runtime (which U-1 forbids).

[Appendix A](#appendix-a-restate-in-depth) reviews Restate's capabilities, friction, operations and release history from primary sources, and it supports this recommendation.

## Synthesis with the 2026-12-09 benchmarks

This section brings together three sources: this record, the benchmark session in #459, and the benchmark plan that #459 executed ("Bifrost competitive benchmark plan (post stack 437)"). All figures below are #459 medians of five interleaved rounds on one 4-vCPU host. The store runs on 2 vCPUs.

### Where the three sources agree

- **Dispatch on PostgreSQL is competitive, and it is efficient.** At 20,000 jobs, `Relaxed` drains 12,576 jobs/s: 2.63× Restate `default` and 3.06× DBOS. Total CPU is 0.152 ms per job against Restate's 0.316 ms. The plan's lead 6 ("store CPU is 3× Warp") is closed: measured store CPU is 0.140 ms per job, below Warp's 0.152 ms. This confirms reasons 3 and 4 above. PostgreSQL does not cost Bifrost throughput or CPU on the job path.
- **Tail latency under load favours Bifrost.** At 4,000 jobs/s offered, `Relaxed` is the only engine that keeps up in all five rounds (p99 66.5 ms). Restate's p99 is 409 ms, and it fell behind in 2 of 5 runs. This supports the Appendix A6 positioning on admission and fairness.
- **Write volume is still Restate's structural advantage:** 805 bytes per job against Bifrost's 2,646. This record already names it, and it matters only at volumes that are not a current goal.
- **The workflow path is the real gap.** The plan's lead 1 is confirmed at a larger size than the plan expected.

### Where they conflict, and how this record changes

| Claim in this record before #459 | What #459 measured | Change |
| --- | --- | --- |
| A durable step costs "2 to 4 ms", one commit (R3) | The paved supervised workflow path costs 225 statements, 36 commits, 16 ms of store CPU and 11 ms of worker CPU per step. Throughput is 23 runs/s (68 steps/s) from 64 to 2,048 runs. | Reasons 1 and 2 are rewritten above. R3 becomes a target, not a description. |
| "On the measured workload, PostgreSQL already leads" | True for jobs. False for workflows: Restate does 3,750 runs/s and DBOS 825 runs/s. | The lead is restated per workload. |
| Server-mode latency of 3.3 to 3.9 ms per step, modelled on fsync cost | At 100 jobs/s, Bifrost's p50 is 8.8 ms (`Fifo`), and 7.5 ms of that is the time to handler entry. The wake path dominates, not the commit. Restate's p50 is 5.7 ms. | Drop the fsync model. Build the server-mode latency budget on the measured wake path (#459 headroom item 4). |
| The plan expected a 375 to 600 steps/s workflow host (PR 415 batch executor) | The paved path a user wires (`UseBifrostWorkflowSupervisor` with the in-process worker) ran at 68 steps/s. | There are two workflow paths with a 5 to 9× gap. The server must sit on the fast one, or the paved one must be fixed. |

### Does the workflow gap argue for owning the state?

No, and #459's own data shows why:

- **DBOS is the control.** It runs on PostgreSQL 16 on the same host and the same CPU pins. It completes 2,474 steps/s with 28 statements, 4.6 commits and 1.6 ms of store CPU per run. Bifrost spends 676 statements, 108 commits and 48 ms per run. The store is the same, so the 36× gap is in Bifrost's implementation.
- **#459 names the cause.** Each run takes seven transaction-scoped advisory locks. `SupervisorStore.LockBudgetAsync` takes the pool's single shared budget lock for each launch and each settlement. In a 512-run cell those locks took 11 s of the 19 s of statement time. About 50 pool checkouts per run each send Npgsql's seven-statement session reset, which is roughly 360 of the 676 statements.
- **Restate's lead has two parts, and only one needs a log.** Restate runs a run's three steps as journal entries of one invocation, so its workflow rate (11,249 steps/s) is above its job rate. Bifrost can get the same effect on PostgreSQL by committing a step's outcome, the next step's admission and its lease in one transaction. That is R3's one-commit-per-step target. Restate's remaining advantage, the bytes written per action, is the part that needs a log, and it is not where the 163× goes.

### Consolidated recommendation

1. **Keep PostgreSQL. Do not build a Bifrost-owned log.** Nothing in #459 fires a tripwire in [When to revisit](#when-to-revisit). Dispatch already uses less CPU per job than Restate, and DBOS shows that PostgreSQL workflows can run at more than 2,000 steps/s on this host.
2. **Make the workflow path the next performance work, ahead of the server.** The server pushes every step through the workflow path, so a slow path makes a slow server. In order: shard the supervisor budget lock or take it only near a limit; stop the per-checkout session reset (hold one connection per settlement, or turn off reset on close where it is safe); then merge outcome, next admission and lease into one commit per step.
3. **Gate Bifrost Server phase 2 on a measured workflow target.** On the #459 host, W2 must reach at least DBOS's 825 runs/s at 2,048 runs, with at most 2 commits and 1 ms of store CPU per step. Add this gate to #395 next to the existing "server-mode benchmark against the Restate arm" gate.
4. **Fix the wake path before any latency claim.** Handler entry takes 7.5 to 8.3 ms at 100 jobs/s. Measure the listener-to-claim hop (#459 item 4) and publish server-mode latency only from measurement.
5. **Keep the positioning from Appendix A6.** Lead with dispatch throughput, CPU per job, tail latency under load, admission and fairness, and transactional admission. Do not claim workflow parity until item 3's gate is met.

### Benchmark provenance and rc.5, rc.6 and GA

#459 says the session ran against `main` "after the allocator stack in #437", at Bifrost `ac3c5f2`. That commit no longer exists: the branch was rebased, and GitHub cannot resolve it. The run is described elsewhere as rc.5 (`205e1b4`). The changes after rc.5 that touch measured code are:

| Change | In | Effect on #459 figures |
| --- | --- | --- |
| #435: the in-process worker writes each completed launch output to a Marten document (`InProcessLaunchOutputDocument`), registered by default when a document store exists | rc.6 | **W2 only.** It adds at least one commit and a few statements per step to the supervised path. Against 36 commits per step that is about 3%. The direction of every conclusion holds, but the published W2 row must match the shipped code. |
| #436, #435 and #433: U-9 API changes (`init` to `set`, `Action<TOptions>` registration, renames) | rc.6 | None. Defaults such as `CompletionBatchSize = 128`, `CompletionFlushInterval = 2 ms` and `PrefetchPerWorker = 31` are unchanged. |
| #451: getting-started API audit | `main`, after rc.6 | None on runtime behaviour. The benches were ported to it, so they build on `main`. |
| Allocator migrations 25 (ordered key-turn locks) and 26 (concurrent workflow recording) | before rc.5 | Already in the measured code |

4.1.0 GA is not tagged. Before #459's figures go into the README or release notes:

- Re-run W2 and one W1 headline arm on the GA tag, and record the full commit SHA in `host.json`.
- Add the `pg_test_fsync` probe that the plan dropped. It is still the input that R3's commit-cost model needs.

The integrated store is the right answer for a different product: a multi-tenant managed cloud at high volume, multi-region active-active, or fine-grained durable actions above roughly 50,000 actions a second. None of those is a current goal.

## Part 1: Refinements to the Bifrost Server design (#397)

### The delta from the README diagram

This is the README's [How it works](../../README.md#how-it-works) diagram, redrawn for the recommended design. Each changed part is marked. The four stages and the pool policy stay the same. The handler moves out of process, a step executor and deployment registration are new, and PostgreSQL is still the only durable store.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/bifrost-server-delta-dark.svg">
  <img src="../images/bifrost-server-delta.svg" alt="The README job diagram redrawn for Bifrost Server. Unchanged: the four stages, schedules, admission, the dispatch policy, reviewer sign-off and the accepted-jobs store. New: a stateless server lane, a step executor that sends one HTTP/2 request per step attempt, a handlers lane, deployment registration and a deployments-and-graphs store in PostgreSQL. Moved: your handler, now out of process, which runs the step and its bindings. Changed: the on-demand call goes through Bifrost.Client or HTTP, the durable workflow runs registered graphs, and large state is stored by digest. Optionally the app still admits work in its own PostgreSQL transaction." width="960">
</picture>

- **New.** The step executor (R2, R4), deployment registration, and the store for deployments and registered graphs.
- **Moved.** Your handler runs in its own service and returns the new state plus its routing (R2).
- **Changed.** The durable workflow runs graphs registered at runtime (R1). Run state above a size limit is stored by digest (R4). Callers reach the server through `Bifrost.Client` or HTTP, or they still admit work in their own PostgreSQL transaction when they share the database.

Reading #397 against `main` turned up five points the design should absorb before the #396 spike starts. Two of them change its scope.

### R1. Runtime registration is smaller than #397 assumes

#397 lists "a runtime IR loader with registration-time validation" as new work and asks for a U-1 ADR before code. Most of the loader exists:

- `ServiceCompiler.CompileJson(string json, modules)` in `src/Bifrost/Services/Compilation/ServiceCompiler.cs` "compiles a portable JSON declaration with the same graph validation as C# authoring". The `.service.json` path already enters the same pipeline and yields the same digest as a `[Service]` catalog.
- `ServiceCompiler.Compile(ServiceDefinition)` compiles a declaration "without evaluating or invoking any application bindings".

So the server can validate a registered definition with the existing AGWF checks today. The U-1 ADR is narrower than "may the server lower IR at runtime". The `.service.json` path already does that. The open question is how the coordinator runs a graph whose **bindings** it does not hold. See R2.

### R2. Bindings, not steps, are the real gap

#397 models server mode as "one HTTP request per step". The coordinator also calls application code between steps. `IContinuationBindings.Invoke(BindingReference, ImmutableArray<JsonElement>)` runs deterministic host bindings for branch predicates, fork merges (`DurableCoordinator.Fork.cs`), pickers and fairness keys (`DurableFairnessBinding`). Today the generator emits `{Catalog}ContinuationBindings`, and the coordinator calls them in-process inside the continuation transaction.

In server mode that code lives in the handler. There are three ways to handle it:

| Option | How | Cost |
| --- | --- | --- |
| **B1. Step returns its routing** | The handler evaluates the bindings that follow the step and returns them with the new state. The server checks them against the compiled output schemas. | One round trip per step, as #397 assumes. The handler protocol must name which bindings to evaluate. A merge binding over several fork branches needs its own call. |
| B2. Remote binding call | The server calls the handler for each binding. | A network call inside or before every continuation transaction. Never hold a PostgreSQL transaction open across it. |
| B3. Declarative bindings | Server-mode bindings are restricted to an expression subset (comparisons over state fields), evaluated by the server. | No hop, but a second expression language with its own AGWF diagnostics, and less expressive than C#. |

**Proposal:** B1 as the default, with B2 only for merge bindings, and B3 deferred. Add this to the #396 protocol spike. It is the main reason a Restate-style handler, where control flow lives in handler code, is simpler to serve than a Bifrost graph.

### R3. Count one commit per step, not two

> **Update after #459:** the dispatch path below is close to one commit per job, but the paved workflow path measured 36 commits per step. Read this section as the target for the workflow fix. See [Synthesis](#synthesis-with-the-2026-12-09-benchmarks).

The #397 sequence diagram shows a lease grant (step 3) and an outcome commit (step 6) per step. On the hot path the next grant rides on the outcome's handoff: "at 2,048 jobs almost every claim rides on a handoff, which still commits synchronously" ([write-volume page](../architecture/benchmarks/postgres-dispatch-write-volume.md)). The latency model should charge one synchronous commit per steady-state step, plus one for admission. That lowers the modelled server-mode total. It also makes the comparison with Restate's one quorum append per action fair.

The model's 2.1 ms commit is derived from a "469 commits/s single-slot fsync ceiling" in `docs/research/2026-12-06-postgres-14k-dispatch-replay.md`. #397 links that doc, but it is not on `main`. The only 469/s figure on `main` is a refill-prototype result in [postgres-refill.md](../architecture/benchmarks/postgres-refill.md), which measures something else. Re-derive the commit cost from a measured fsync figure on the benchmark host (`pg_test_fsync`) in #396 §2, and land the research doc, before anyone quotes the latency table.

Restate's own figures for comparison also vary by source: 2.5 ms p50 per step (durable coroutines post), a 3 ms low-load median per step and 10 ms per step under 1,200 clients ([anatomy post](https://restate.dev/blog/the-anatomy-of-a-durable-execution-stack-from-first-principles/)), and 16 ms p50 for a one-step workflow at 23,131 requests/s ([Restate 1.2](https://restate.dev/blog/announcing-restate-1.2)). Quote the range, not one point.

### R4. State size and the push model

One request per step carries the whole state both ways. An agent state that holds a conversation history grows by kilobytes per turn. Lambda caps a synchronous payload at 6 MB, and every step pays the transfer twice.

**Proposal:** the handler protocol carries state by value under a threshold (for example 256 KB) and by reference above it. The reference points to an immutable, content-addressed blob in PostgreSQL or the object store, and the handler fetches it with a scoped token. U-7 helps: immutable state can be content-addressed and cached on the handler side by digest. Put the threshold and the digest in the Contracts protocol type from the start, because adding them later is a breaking protocol change.

### R5. Side effects inside a step

Restate journals each `ctx.run` inside a handler, so a retried handler skips completed actions. #397 puts in-handler journaling out of scope, which is right for the first release. A retried Bifrost step then re-runs every external call it made before the crash. Bifrost already has two partial answers, step memoization (`UseBifrostStepMemoization` on `ChatClientBuilder`) and the effects journal (`WorkflowEffectJournal`). The handler SDK should expose both, keyed by the attempt's lease fingerprint, so a remote step gets the same memoization an embedded step gets. Say plainly in the docs that the unit of exactly-once is the step, and that a step with several external writes must be split or made idempotent.

### Smaller points

- **Schema coupling in shared-database mode.** Same-transaction admission means the application writes Bifrost's allocator tables with its own connection, so the application's client package version and the server's schema version must agree. The admission API must refuse a schema version it was not built for, and `Bifrost.Schema.Tool` must order migrations server first.
- **Name.** Restate's log is also called Bifrost. The trademark item (#396 §4) matters more if this record's counterfactual is ever built, because then both products would ship "a Bifrost log".

## Part 2: The counterfactual, a vertically integrated Bifrost

This part describes the strongest version of the alternative, so that the comparison is honest. It is not a proposal.

### What Restate actually integrates

From Restate's [architecture reference](https://docs.restate.dev/references/architecture) and posts:

- **A replicated, segmented log** is the primary durability layer. Each partition has one sequencer, and "a write is committed when a quorum of replicas acknowledges the append". Reconfiguration seals the active segment and publishes a new one without copying data.
- **Partition processors** tail the log. The leader runs handler invocations over a bidirectional stream and keeps "a full cache of the partition's materialized state in RocksDB". That cache is derived and can be rebuilt from the log.
- **Snapshots** of the RocksDB state go to an object store. A snapshot is "required to enable log trimming" and is required for multi-node clusters ([server docs](https://docs.restate.dev/server/)).
- **A Raft metadata store** holds configuration, partition placement, epochs and segment descriptors. Consensus is used only here.
- **Fencing by epoch.** A promoted processor appends an epoch-bump record, and records from older epochs are ignored, so "no split brain view is possible".
- **State lives with its key.** The partition that owns a key holds its state, timers and invocations, so a virtual object's steps and state updates are local to one partition.

The argument for owning all of this: the processor sits next to the log leader, so one quorum append commits an action, its state change and its outgoing messages together. There is no database round trip, no outbox and no separate queue.

### A Bifrost-shaped version

```mermaid
flowchart LR
    app["Application<br/>Bifrost.Client, idempotency key"]
    subgraph cluster["Bifrost Engine cluster (StatefulSet, 3+ nodes)"]
        ingress["Ingress and admin API"]
        subgraph part["Partition p (one leader, followers)"]
            proc["Partition processor<br/>coordinator + allocator state machine"]
            kv[("Local state<br/>Tsavorite or RocksDB")]
        end
        log[("Segmented log<br/>quorum append per record")]
        meta["Metadata quorum<br/>(Raft)"]
    end
    obj[("Object store<br/>snapshots")]
    h["Handlers<br/>.NET, TS, Lambda"]
    app --> ingress --> log
    log --> proc --> kv
    proc -->|"step request"| h
    h -->|"new state + routing"| log
    kv -.->|"periodic snapshot"| obj
    meta -.-> log
    proc -.->|"optional CDC projection"| pg[("PostgreSQL<br/>read model for Inspector and SQL")]
```

The current concepts map onto it like this:

| Today (4.1.0) | Integrated store |
| --- | --- |
| Allocator intent, lease, outcome rows (`bifrost_allocator`) | Log records applied by the partition processor. The lease fingerprint becomes `(epoch, log position)`. |
| Marten workflow documents | Partition-local key-value entries, rebuilt from the log |
| Wolverine outbox and inbox | Gone. The log is the outbox, and cross-partition messages go through a shuffler with sequence-number dedup. |
| Generation fencing, pinned activations | Unchanged in meaning. Generations become log records, and epoch fencing guards the processor. |
| Pool, tenant and key limits (`WorkflowKeyTurn`, `KeyedRelaxed`) | Processor-local counters. Limits that span partitions need a coordinator partition or must be approximate. |
| `LISTEN/NOTIFY`, `Bifrost.Durable.Redis` wakes | Gone. The processor tails its own log. |
| Receipts, retention, pruning | Log records plus key-value tombstones, removed by snapshot-then-trim |
| Same-transaction admission | **Not possible.** It is replaced by an idempotency key at ingress and an outbox in the application. |
| `Bifrost.Schema` migrations, `Bifrost.Schema.Tool` | A versioned on-disk format with an upgrade path for every release |
| `Bifrost.Inspector` over SQL | An admin query API, or a change-data projection into PostgreSQL |

What .NET offers for the parts. There is no mature open-source replicated log in .NET:

- **Log.** Either a LogDevice-style segmented log with flexible quorums, like Restate's (the better design and the largest build), or multi-Raft per partition on `DotNext.Net.Cluster` (a smaller build, with every write going through a Raft leader).
- **State.** Tsavorite, Garnet's storage engine (MIT, pure .NET, checkpointing), or RocksDB through a native binding. Tsavorite keeps the stack managed and AOT-friendly.
- **Metadata.** Raft on DotNext. A credible shortcut is to keep PostgreSQL for metadata only, because it is low-volume and needs compare-and-swap, which PostgreSQL does well. But then the "no database" pitch is gone.
- **Snapshots.** The object-store SDKs. This part is straightforward.

There are three ways to stage it:

- **F1. Single node.** A local WAL plus Tsavorite, no replication. It is useful for edge, development and tests. Durability is one disk, the same as Restate single-node.
- **F2. Replicated cluster.** The full design above.
- **F3. Hybrid.** F2 for the hot path, with a change-data projection into PostgreSQL for the Inspector, audit and SQL. This keeps the queryability customers expect. It adds a third moving part and an eventual-consistency window to every read.

## Part 3: Side by side

### Invariants

| Invariant | Bifrost Server over PostgreSQL (#397) | Integrated store |
| --- | --- | --- |
| **U-1** durable only through `Bifrost.Durable` on PostgreSQL, Marten, Wolverine | Holds. It needs an ADR only for running graphs whose bindings are remote (R1, R2). | **Breaks.** U-1 must be rewritten to "one canonical durable runtime". Then either PostgreSQL mode is retired (a 5.0 break) or two runtimes coexist (forbidden today). |
| **U-2** ontology self-contained | Unaffected | Unaffected |
| **U-3** MCP current | Unaffected | Unaffected |
| **U-4** domain words in the DSL | Unaffected. Protocol types are wire contracts, not the authoring surface. | Unaffected on the DSL. "Partition", "segment" and "epoch" stay in operator surfaces. |
| **U-5** three validation tiers | Adds registration-time validation for non-.NET definitions, through the existing `ServiceCompiler` checks and AGWF ids. #397 has to justify it as a fourth tier. | The same as the left column |
| **U-6** sealed by default | Unaffected | Unaffected |
| **U-7** immutable state | Load-bearing and helpful: one request per step, state by digest (R4) | Load-bearing and *more* literal: each step is one log record carrying a state transition, so replay is exactly log replay |
| **U-8** `ClrType` or `SymbolKey` | Unaffected | Unaffected |
| **U-9** idiomatic public API, tracked baselines | A new `Bifrost.Server` and handler SDK surface, in the usual shape (`AddBifrostServer`, options, hosting) | A much larger new surface: cluster options, snapshot and trim policy, admin API, on-disk format versioning. Most of it is operator-facing, and none of it mirrors an existing Microsoft.Extensions pattern. |

### Operational burden

| Concern | PostgreSQL | Integrated store |
| --- | --- | --- |
| Stateful parts the customer runs | PostgreSQL, often already run and often managed | 3+ nodes with volumes, a Raft metadata quorum and an object store |
| Managed offerings | Every cloud (RDS, Azure Flexible Server, Cloud SQL, Neon and others) | Only ours, once option E exists. Until then it is self-run. |
| Backup and restore | Standard, with point-in-time recovery | Ours to build. Restate restores multi-node clusters only by hand today, and "some data loss is expected" between the snapshot and the last accepted write ([data backup](https://docs.restate.dev/operate/data-backup)). |
| Upgrades | Bifrost schema migrations. PostgreSQL major upgrades are the provider's job. | A rolling upgrade of a stateful quorum, plus an on-disk format migration for each release |
| Scale-out | Vertical on one primary. Read replicas do not help the write path. The batching and handoff work ([comparison](../architecture/benchmarks/postgres-dispatch-comparison.md)) is the lever. | Horizontal by partition. The partition count is fixed at provisioning time and caps cluster size ([server docs](https://docs.restate.dev/server/)). |
| Observability | `pg_stat_*`, SQL over live state, the existing Inspector | New dashboards for log, processor and snapshot health. Restate ships two Grafana dashboards for this ([1.6](https://restate.dev/blog/announcing-restate-1-6)). |
| Skills on call | DBA skills most teams have | Distributed-log skills few teams have |
| Engineering we own | The allocator SQL and migrations, already built and benchmarked | A replicated log, a state machine, snapshots, trimming, membership and a format. This is Restate's whole company product. |

### Failure semantics

| Event | PostgreSQL | Integrated store |
| --- | --- | --- |
| Commit point | One `COMMIT` with `synchronous_commit=on` | A quorum append, then apply |
| Primary or leader node lost | No loss with a synchronous standby. With asynchronous replication, failover can lose the last commits, and the fenced leases make the lost steps re-run instead of forking. | No loss while a quorum survives. A new epoch fences the old leader. |
| Zone lost | The same as above, if the synchronous standby is in another zone | No loss with 3-zone placement, at the price of a cross-zone quorum on every write |
| Split brain | Prevented by one writable primary. The failover tool (Patroni or the provider) owns that guarantee. | Prevented by epochs and the metadata quorum. We own that guarantee. |
| Handler crash mid-step | The lease expires and the step re-runs. External effects are at least once (R5). | The same. In-handler journaling is possible but was not chosen. |
| Admission together with a business write | Atomic, in one transaction | Not atomic. It needs an idempotency key, a client retry and an application outbox. |
| Operator error or bad deploy corrupts state | Point-in-time recovery to before the event | A snapshot restore, losing everything after the snapshot |
| Bug in the storage engine | PostgreSQL's WAL and MVCC have decades of field use | A new engine needs Jepsen-grade testing before anyone should trust it with customer workflows |
| Hot key or poison partition | One slow transaction, isolated by row locks | One partition leader stalls every key on that partition until reassignment |

### Migration cost from the 4.1.0 surface

| Path | What changes for a 4.1.0 user | Effort (rough) |
| --- | --- | --- |
| Embedded (today) | Nothing | None |
| Bifrost Server over PostgreSQL (#397 plus R1 to R5) | Opt-in. Existing hosts keep running embedded. A team that moves to server mode points the server at the same database, so persisted runs, receipts and history carry over. The new parts are the handler SDK and the B1 protocol. | L: 2–3 months after the spike, as #397 says. R2 adds a few weeks. |
| Integrated store, F1 single node | A new durability mode beside PostgreSQL, which U-1 forbids without an amendment. No data migration, because it is new runs only. | M–L for a correct single-node WAL plus Tsavorite; much more for upgrade and format guarantees |
| Integrated store, F2 or F3 replicated | A 5.0 break, or two runtimes. Persisted runs drain on PostgreSQL and new runs start on the new store, or a bulk export and import tool replays allocator and Marten history into the log. `Bifrost.Schema`, `Bifrost.Durable.Redis`, the Quartz wake, the Inspector, the PostgreSQL benchmarks and the Aspire PostgreSQL wiring are rewritten or retired. | XL: well over a year of focused engineering before it is safe to recommend, plus permanent on-call for a storage engine |

### Which workloads each serves

| Workload | Better fit | Why |
| --- | --- | --- |
| Agent workflows with model and tool steps of 100 ms to minutes | **PostgreSQL**, after the workflow fix | Durable latency is noise next to a model call. Same-transaction admission, SQL audit and an operations story the customer already has. Today's workflow path caps a 2-vCPU store near 68 steps/s (#459), so the fix in the [consolidated recommendation](#consolidated-recommendation) comes first. |
| .NET services that keep business data in PostgreSQL | **PostgreSQL** | Atomic admission. One database to back up. |
| Regulated workloads that need audit queries and point-in-time recovery | **PostgreSQL** | SQL over receipts and history. Standard point-in-time recovery. |
| Dispatched jobs at up to about 10,000 a second per primary on modest hardware | **PostgreSQL** | Measured: Bifrost `Relaxed` reached 12,576 jobs/s at 20,000 jobs on a 2-vCPU store, at 0.152 ms of CPU per job (#459) |
| Polyglot teams with no PostgreSQL and serverless handlers | Either | The server with a dedicated managed PostgreSQL covers it. The integrated store removes the database, but adds a cluster to run. |
| Fine-grained durable actions, many per request, above roughly 50,000 actions a second | **Integrated** | Lower write amplification (Restate 0.79 KB of log per job against Bifrost's 5.68 KB of WAL, [PERFORMANCE.md](../architecture/benchmarks/PERFORMANCE.md)) and horizontal partitions |
| Multi-region active-active | **Integrated** | A PostgreSQL primary is single-region for writes |
| Keyed stateful entities (virtual objects) with millisecond reads of their state | **Integrated** | State is partition-local. On PostgreSQL every read is a query. |
| A multi-tenant managed cloud at scale (option E) | **Integrated**, eventually | Per-tenant PostgreSQL is expensive. A shared partitioned store is cheaper per tenant. This is the strongest long-term case. |

## When to revisit

Reopen the integrated design when any of these is true, with evidence:

1. **The ceiling.** A real customer workload, after batching, handoff and `AsynchronousGrantCommit`, needs more than one PostgreSQL primary can commit, and sharding by service or tenant across databases does not fit.
2. **Multi-region.** A paying customer needs active-active writes across regions for workflows.
3. **The managed cloud.** Option E is funded and its per-tenant cost model on PostgreSQL does not close.
4. **Fine-grained actions.** Bifrost decides to journal actions inside a step (the `ctx.run` model). Then the write count per workflow multiplies and the log's write efficiency starts to matter.

If one fires, start with F1 (single node) behind the same handler protocol and Contracts types the server defines. The protocol is the seam that makes a later engine swap possible, so the #396 spike should design it storage-neutral: leases as opaque fencing tokens, positions as opaque cursors, no PostgreSQL types on the wire.

## Open questions

- R2: is B1 (step returns its routing) enough for every binding kind, or do fork merges always need B2? The #396 spike should list the binding kinds in the AGWF catalog and classify each one.
- R4: the state-by-reference threshold, and whether blobs live in PostgreSQL (`bytea`, one store) or the object store (cheaper, a second store).
- Should F1 (an embedded single-node store) exist anyway, for edge and tests, without PostgreSQL? It would need a U-1 amendment for a narrow, non-production mode. The current answer is no: `LocalWorkflowRunner` already covers tests.
- Does the managed cloud (option E) change the recommendation? Only if it is funded. It is listed as tripwire 3.
- The 14k replay research doc that #397 cites is not on `main` (R3).

## Appendix A: Restate in depth

This appendix reviews Restate's capabilities, gaps and friction from primary sources: the Restate docs, the server changelog and release posts, and the few public adopter reports. It covers release 1.8.1 (hotfix 3, 2026-11-20). Each category ends with what it means for the Bifrost decision. GitHub's issue search does not allow automated reads, so issue evidence comes from the changelog, which names the fixes.

### A1. What Restate does well

- **One programming model for many shapes.** Services, Virtual Objects (keyed, single-writer state), Workflows, durable timers, awakeables and durable promises, all journaled per action through `ctx.run` ([request lifecycle](https://docs.restate.dev/guides/request-lifecycle)).
- **Low latency per action.** Restate reports a 3 ms low-load median per step and 16 ms p50 for a one-step workflow at 23,131 requests/s on a 3-node replicated cluster ([1.2](https://restate.dev/blog/announcing-restate-1.2), [anatomy](https://restate.dev/blog/the-anatomy-of-a-durable-execution-stack-from-first-principles/)).
- **Strong invocation control.** Since 1.6 an operator can pause, resume on a new deployment, and restart an invocation from a chosen journal entry while keeping earlier steps, for example a human approval ([1.6](https://restate.dev/blog/announcing-restate-1-6)). Transient errors stay in the journal with stack traces.
- **Agent integrations.** Vercel AI SDK, OpenAI Agents SDK, Google ADK, Pydantic AI and LangChain wrap model and tool calls in `ctx.run` ([AI docs](https://docs.restate.dev/ai/index)).
- **Flow control is new but real.** 1.7 added virtual queues with hierarchical concurrency limits per scope (org, team, user), changeable at runtime ([1.7](https://restate.dev/blog/announcing-restate-1-7)). 1.8 turned them on by default.
- **Immutable deployments.** In-flight invocations stay pinned to the deployment they started on, and FaaS versions and the Kubernetes operator automate the registration ([versioning](https://docs.restate.dev/services/versioning)).

**For Bifrost:** the invocation controls and the deployment pinning are worth copying into the Bifrost Server design. Bifrost already has the fenced, pinned substrate (generation fencing, pinned activations). It lacks the operator verbs: pause, resume on another deployment, and restart from a step. Add them to the #396 operator API. They need no change to state ownership.

### A2. Programming-model friction: replay and versioning

- **Determinism is the user's job.** A resumed handler re-runs from the top and skips journaled actions. Code that reorders, adds or removes SDK calls, or branches on time, randomness or an unjournaled HTTP call, fails with journal mismatch `RT0016` ([versioning](https://docs.restate.dev/services/versioning), [errors](https://docs.restate.dev/references/errors.md)). A consultancy's field notes add that a changed control flow can also diverge without an error, and recommend a pre-deploy journal-compatibility check ([Perun](https://perun.au/insights/restate-production/)).
- **Old code must keep running.** Old deployments must stay up until their invocations drain. The docs advise against handlers that run for days or months. Restate's own post calls week-long handlers "still a hard problem" and accepts that old Lambda versions may need security patches ([immutability post](https://restate.dev/blog/solving-durable-executions-immutability-problem)). An in-place bug fix is not possible on FaaS or the operator. The fix is pause, register and resume, and the fix must still match the journal.
- **Request/response mode replays on every resume.** On Lambda and HTTP/1.1, each wait (a call, sleep or `ctx.run`) ends the execution, and the next resume replays the journal to that point ([request lifecycle](https://docs.restate.dev/guides/request-lifecycle)). `inactivity_timeout` is ignored there (`RT0021`).
- **Silent defaults.** Idempotency and journal retention default to 24 hours, and retries default to 70 attempts and then pause ([service configuration](https://docs.restate.dev/services/configuration)). A coarse idempotency key returns the first caller's result to the second caller without an error. A coarse Virtual Object key serializes unrelated work, which low-concurrency load tests miss ([Perun](https://perun.au/insights/restate-production/)).

**For Bifrost:** this is the strongest argument for Bifrost's model, independent of who owns state. A Bifrost step receives state and returns state (U-7). There is no replay, so there is no determinism contract for authors and no `RT0016` class of failure. A new graph version is checked by `ServiceCompiler` and AGWF at compile or registration time, not at resume time. Keep this property in the server design. Concretely, R2 option B1 must not turn into in-handler journaling, and R5 memoization must stay keyed by attempt, not by call sequence.

### A3. Operations: provisioning choices that cannot be undone

From [clusters](https://docs.restate.dev/server/clusters), [snapshots](https://docs.restate.dev/server/snapshots), [Kubernetes](https://docs.restate.dev/server/deploy/kubernetes) and [memory](https://docs.restate.dev/server/memory):

- **Fixed at provisioning:** the partition count (default 24; "partitions, not nodes, are the unit of parallelism", and changing it means a new cluster and a migration), cluster-wide features, and node names. Only one node may auto-provision, or the cluster can split into clusters that cannot merge.
- **Quorum arithmetic.** Replication N needs at least 2N−1 nodes to tolerate N−1 failures. Metadata needs 2n+1 metadata-server nodes. Location-aware replication needs node locations that must not change after registration.
- **Three external dependencies for a production cluster.** Persistent volumes, an object store for snapshots (required for multi-node; `file://` and shared filesystems are refused), and, when metadata goes to an object store, real Amazon S3 only. MinIO's consistency "can corrupt metadata".
- **Trimming has a data-loss mode.** Without a snapshot repository the default durability mode is `replica-set-only`, where trimmed data cannot be recovered if a node must bootstrap. A node behind the trim point with no bridging snapshot crash-loops on `TrimGapEncountered`.
- **No autoscaling.** HPA and similar autoscalers are "not designed for Restate clusters". Log nodesets do not rebalance onto new nodes until segments are reconfigured, by hand in small batches. Shrinking a cluster is a manual, multi-step procedure that ends with a forced snapshot and log trim.
- **Tuning.** RocksDB, query engine, record cache and invoker memory budgets need sizing per container. With replication 2 or more the docs recommend turning off log-server WAL fsync, so durability rests on replication alone.

**For Bifrost:** this is the operations cost the integrated store would transfer to Bifrost's customers. Every item has a PostgreSQL counterpart that the customer's provider already handles, or that does not exist: PostgreSQL has no partition count fixed at creation, no trim mode and no nodeset. It confirms recommendation reason 3. If Bifrost ever builds F2, these are the design traps to avoid: online resharding from day one, no irreversible provisioning flags, and snapshots required rather than defaulted off.

### A4. Release churn and correctness fixes

The changelog shows 16 server releases between 2026-08-07 (1.7.3) and 2026-11-20 (1.8.1-hotfix.3) ([changelog](https://docs.restate.dev/changelog/)). Among the operator-facing items:

- One-way storage migrations that make each partition unavailable while they run (virtual queues in 1.7.3 and 1.8.0), with queued state mutations not migrated in 1.7.3.
- Rollback barriers: after the 1.6 snapshot-pointer upgrade, after the 1.7.8 retention option, after the 1.7.10 cleanup, and after signal recording in 1.8.1.
- Correctness fixes: followers that could skip Virtual Object state changes after a leader change (1.7.13; replicated clusters "may need to resubmit state"), invocations that could stay pending until a scheduler restart (1.7.7), a virtual-queue race that could miss entries (1.7.4), RocksDB iterator errors that looked like missing data (1.7.9), and a worker crash when trimming logs with more than 2^32 records (1.8.1).
- Protocol deprecation: service protocol v3 and older fail with `RT0020` from 1.8.0, so old handler deployments must be rebuilt on a newer SDK before the upgrade.

**For Bifrost:** this is what owning a storage engine looks like after several years of focused work by a strong team. The work is honest and fast-moving, and every item is a class of bug that a Bifrost-owned log would also have to find, fix and ship migrations for. On PostgreSQL, Bifrost's equivalent surface is its own allocator schema migrations (migration 23 is the latest), on a storage engine that someone else hardens. The protocol-deprecation item also applies to the Bifrost Server: version the handler protocol in Contracts from its first release, and keep old protocol versions served for as long as pinned work can exist.

### A5. Recovery and disaster recovery

- Backups are supported only for single-node deployments. A multi-node backup "may need manual repair", automated cluster restore tooling is "not yet available", and some data loss is expected between the snapshot and the last accepted write ([data backup](https://docs.restate.dev/operate/data-backup)).
- If every node that hosted a partition is lost, its state "can't be fully recovered", and the guidance is to contact the vendor ([clusters](https://docs.restate.dev/server/clusters)).
- A node started with an ID already in use puts a log server into a `data-loss` state. The fix is a `--force` override that the docs call dangerous ([troubleshooting](https://65690a46.documentation-beg.pages.dev/operate/troubleshooting)). Restate cannot stop two instances of one node from running during a restore, which risks split brain.

**For Bifrost:** point-in-time recovery is the single largest operational asset PostgreSQL gives Bifrost, and the one an integrated store is furthest from matching. Add PITR to the failure-semantics table as a stated guarantee of server mode, with a runbook: restore the database, then let lease expiry and generation fencing re-drive in-flight steps.

### A6. Gaps against what Bifrost already ships

| Capability | Restate 1.8 | Bifrost 4.1 |
| --- | --- | --- |
| Recurring schedules | None built in. On the roadmap ([OSS roadmap](https://docs.restate.dev/roadmap/oss)). | `Bifrost.Quartz` schedules with journaled occurrences and capacity limits |
| Admission backpressure | Capacity and backlog limits planned | Run, queue or refuse at admission, with a receipt |
| Priorities and rate limits | Planned | Priorities, pool, tenant and key limits, dependency quotas |
| Workflow start atomic with business data | Not possible | `IPostgresRemoteJobAdmission.SubmitAsync` in the app's transaction |
| Validation before run | At registration (interface) and at resume (`RT0016`) | Compile time (AGWF, AONT) and registration time (`ServiceCompiler`) |
| .NET SDK | Community only: `Restate.Sdk` 0.5.0, pre-release, "not an official Restate SDK" ([NuGet](https://www.nuget.org/packages/Restate.Sdk)) | First-party, the product's home language |
| SQL over live state | Introspection SQL inside the server | Plain SQL in the customer's own database |
| Server license | BSL 1.1, with self-hosting allowed | BSL. The self-hosting grant is still to be drafted (#396 §4). |

**For Bifrost:** the table is the Bifrost Server's positioning. Restate is ahead on per-action latency, invocation control and polyglot SDK maturity. Bifrost is ahead on scheduling, admission and fairness policy, transactional admission, compile-time checks and .NET. None of Bifrost's advantages depends on owning a log, and two depend on not owning one (transactional admission, SQL in the customer's database).

### A7. Maturity and adopter evidence

- Public production reports are thin. A personal-infrastructure ADR adopted Restate 1.6.2 as a single-node StatefulSet with a 10 GiB volume to replace self-hosted Inngest. It cites "low operational surface", and also "smaller community", dual-runtime complexity during migration, and a stall watchdog it had to write ([ADR-0207](https://joelclaw.com/adrs/adr-0207)). A consultancy's field notes list five failure patterns but give no versions or incident data ([Perun](https://perun.au/insights/restate-production/)).
- Third-party comparisons repeat Restate's latency and "single binary" story but are unsourced. One states the server is Apache 2.0, which is wrong: the server is BSL 1.1 ([Kanopy](https://kanopylabs.com/blog/restate-vs-temporal-vs-dbos-durable-execution)). Do not cite them as evidence.
- The single-binary story is true for one node. The replicated cluster in A3 is not a single-binary operation.

**For Bifrost:** Restate's simple-operations reputation comes from single-node use. Compare like with like in Bifrost's own material. Single-node Restate compares with embedded Bifrost on one PostgreSQL. Replicated Restate compares with the Bifrost Server on a managed PostgreSQL with a synchronous standby.

### Summary of the appendix

The research strengthens the recommendation. Three findings carry the most weight:

1. **Restate's hardest problems come from owning the log** (A3 to A5): provisioning choices that cannot be undone, release churn, and cluster disaster recovery that is still manual.
2. **Its most-cited user friction comes from replay** (A2), not from state ownership, and Bifrost's step model avoids it.
3. **Bifrost's differentiators are independent of the log** (A6), and two of them require PostgreSQL.

Add three items to the #396 scope from this appendix: operator verbs for pause, resume on another deployment, and restart from a step (A1); a versioned handler protocol with a published support window (A4); and a PITR runbook for server mode (A5).
