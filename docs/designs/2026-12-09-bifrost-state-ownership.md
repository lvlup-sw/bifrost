# Who Owns the State: Bifrost Server over PostgreSQL vs. a Vertically Integrated Store

- **Date:** 2026-12-09
- **Tracked by:** #395 (epic) · #396 (phase 1 spike) · #397 (Bifrost Server design record, draft)
- **Status:** Proposed. Research only; no runtime code changes.
- **Grounded on:** `main` at `7c71715` (4.1.0-rc.6 surface); Restate docs and blog posts as read on 2026-12-09
- **Builds on:** `docs/designs/2026-12-08-bifrost-server-deployment.md` in #397. Read that record first; this one does not repeat it.

## Recommendation

**Keep PostgreSQL as the system of record and build the stateless Bifrost Server from #397, with the five refinements below. Do not build a Bifrost-owned log and state store now.** Write the integrated design down (this record does), and revisit it only when one of the tripwires in [When to revisit](#when-to-revisit) fires.

The reasons, in order of weight:

1. **The workload does not need it.** Bifrost's target is agentic workflows. A step that calls a model runs for hundreds of milliseconds to minutes, so 2 to 4 ms of durable overhead per step is under 1% of the step. An integrated log wins on per-action latency and write amplification, which matter for fine-grained actions, not for coarse agent steps.
2. **On the measured workload, PostgreSQL already leads.** On the 2026-12-08 host, Bifrost `Relaxed` drained 2,048 jobs in 231.9 ms against Restate's 363.1 to 390.9 ms ([write-volume page](../architecture/benchmarks/postgres-dispatch-write-volume.md)). Restate's real advantages are elsewhere: WAL bytes per job, and horizontal scale past one primary.
3. **The integrated store moves the hardest operations problem onto us and onto every customer.** Restate needs volumes, a Raft metadata quorum, an object store for snapshots, and its own backup story, and it still has no automated restore for a multi-node cluster ([data backup](https://docs.restate.dev/operate/data-backup)). Every Bifrost customer already knows how to back up, restore, fail over and query PostgreSQL, and every cloud sells it managed.
4. **It costs the one feature Restate cannot match.** Admitting a workflow in the application's own transaction (`IPostgresRemoteJobAdmission.SubmitAsync`) gives exactly-once handoff from business data to workflow with no outbox. An integrated store breaks that and makes every caller write an idempotency key and a retry loop.
5. **It is an amendment to U-1, not an extension of it.** U-1 says durable execution runs only through `Bifrost.Durable` on PostgreSQL, Marten and the Wolverine outbox. An integrated store is either a replacement runtime (a 5.0 break with a data migration for every persisted run) or a parallel runtime (which U-1 forbids).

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
| Agent workflows with model and tool steps of 100 ms to minutes | **PostgreSQL** | Durable overhead is noise. Same-transaction admission, SQL audit and an operations story the customer already has. |
| .NET services that keep business data in PostgreSQL | **PostgreSQL** | Atomic admission. One database to back up. |
| Regulated workloads that need audit queries and point-in-time recovery | **PostgreSQL** | SQL over receipts and history. Standard point-in-time recovery. |
| Moderate throughput, up to about 10,000 steps a second per primary on modest hardware | **PostgreSQL** | Measured: Bifrost `Relaxed` reached 7,700 to 8,200 completions/s at 20,000 jobs on 4 vCPUs ([comparison](../architecture/benchmarks/postgres-dispatch-comparison.md)) |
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
