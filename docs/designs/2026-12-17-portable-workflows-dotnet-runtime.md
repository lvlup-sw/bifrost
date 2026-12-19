# The Bifrost engineering convention and portable workflows

Date: 2026-12-17. Status: proposed (revision 13). Release: v4.2.0. Baseline: `main` after stacks 608 and 639 merge. The audit ran on [`f734c161`](https://github.com/lvlup-sw/bifrost/commit/f734c161f28e7af9e1ca45ca0f1ab29329b95bed), the head of #607.
Sources: Charter proposal `art_D14HPABMNZBMZ2B76ZYTYJ7WJM` (revision 8, `sha256:26d3b906`),
[#615](https://github.com/lvlup-sw/bifrost/pull/615) (closed), [#593](https://github.com/lvlup-sw/bifrost/issues/593),
[#395](https://github.com/lvlup-sw/bifrost/issues/395), [#616](https://github.com/lvlup-sw/bifrost/issues/616),
the compile-time correctness proposal of 17 December 2026 (not merged, replaced by Part I), and the review of [#591](https://github.com/lvlup-sw/bifrost/pull/591).
Plan: [implementation plan](../plans/2026-12-17-portable-workflows-dotnet-runtime.md).

## Decision

This record has two parts. **Part I** is the engineering convention for the whole repository: three principles, the invariants U-1 to U-19, and enforcement that starts at compilation. It keeps the full text of the proposal that it replaces. **Part II** is portable workflows, the first feature that is designed and built under it.

An author writes a workflow in C# or TypeScript and publishes it as data. The .NET runtime makes every workflow decision. PostgreSQL holds every committed fact. The author's process can then stop, and the run still finishes.

The whole scope ships in v4.2.0. There is one code path for each operation, no feature flag, no reduced first release and no decision left for later. v4.2.0 already replaces the 4.1.0 storage model (#593), so this is the release in which a clean cut costs least.

The existing performance work is a requirement, not a side effect. DR-15 lists each mechanism, the rule that protects it and the test that proves it.

These parts of revision 8 are unchanged: one executable contract, prepare before write, workers that return outcomes only, runs pinned to one program, and no cache of mutable run state across replicas.

## What changed from revision 8 of the Charter proposal

| Topic | Revision 8 | What the code shows | This design |
| --- | --- | --- | --- |
| Version number | `ServiceDefinition` v3 to v4, `formatVersion: "4.0"` | Format is an integer, 1 or 2. The "3" is the normalization version | Format `4`, an integer (DR-1) |
| Contract scope | Workflows, imports, schemas, adapters | Pools, jobs, schedules, role contracts and most job members are missing | Every current member is present or excluded by name (DR-1) |
| Digest | Strip defaults, then RFC 8785 | Stripping makes the digest depend on the reader's schema version | Hash the submitted canonical bytes (DR-2) |
| Operators | 25 operators, no literals, no construction | A one-dispatch workflow cannot be written | Operators come from a table of every function position (DR-3) |
| Engine | Bytecode VM over raw UTF-8 bytes | Scanning raw bytes for each operation is slower than one parse. A flat plan over one parse is faster still | One shared planner and one flat plan over one parse (DR-4) |
| Failed decision | Write nothing | The job result is lost and the job runs again | Commit the result and suspend the run (DR-5) |
| Kernel lane | Wire into the Continuation CAS lane | Only the server uses that lane, and it stages successors after its commit | A wait-input lane with batched reads and batched writes (DR-7) |
| Batch safety | One `jsonb` argument, sorted by run | One bad payload fails 128 runs. Sorted batches still deadlock | Typed arrays, locks by phase, a result for each item (DR-7) |
| Composition | One commit for every primitive | Child, arm, compensation and emission paths evaluate under locks or commit twice | A closed successor matrix (DR-8) |
| Rollout | Additive migrations, rolling deploy, feature flags | Every host refuses a schema it does not know | One paused cutover (DR-10) |
| Capability table | New table, existing invalidation | The fingerprint covers only deployment rows, so routes go stale | Derive contracts from deployment rows (DR-11) |
| Managed host | Same engine as embedded | No planner, one pool, no fork, join, child, compensation or emission | All 11 primitives and several pools, in this release (DR-12) |

## Settled decisions

| Decision | Effect |
| --- | --- |
| One release, v4.2.0, with no incremental delivery | No feature flag, no reduced first release, the managed host is complete, and the TypeScript SDK (#395, phase 4) is in scope |
| Stack 608 (#591, #606, #607, #609) and stack 639 (#633, #634, #635, #637) merge first | This work is written on `main` after both. It does not compete with them for files |
| The TypeScript SDK is its own package | `@lvlup-sw/bifrost`, apart from `@lvlup-sw/bifrost-contracts` (DR-13) |
| 4.1.0 runs that live in Marten documents are not carried over | An accepted breaking change, because the product has no production deployment yet. Runs in the kernel tables continue (DR-10) |
| The compile-time correctness proposal is part of this record | One convention governs the kernel protocol. Parallel work on the same stores is declined (Part I, DR-16 to DR-19) |
| v4.2.0 adopts the convention for the workflow path. A second stack adopts it for the other subsystems | Six pull requests in v4.2.0, not five. The other subsystems are recorded exceptions that expire at v4.3.0, the assumed target of the second stack |

Two points still need the owner:

- **Release order.** No v4.2.0 tag, including a pre-release, is cut between those merges and this work. A tag freezes migrations 4 to 7 (DR-10).
- **npm publisher.** `@lvlup-sw/bifrost` needs a trusted publisher on npm for `publish.yml` before the release.

## Part I. The engineering convention

This part applies to every Bifrost subsystem. It adds no product behavior. It takes over the text of the compile-time correctness proposal of 17 December 2026, which was never merged, with these changes: U-1 names one planner and the kernel protocol, the workflow suite has no document path, two tables say what v4.2.0 activates, the delivery sequence is replaced by the adoption cut below, an exception expires at a release version, and the compatibility rules give way to DR-10 inside the workflow path. Part II applies this part to portable workflows.

### Foundational Engineering Principles

1. **Correctness by construction** — Make invalid operations unrepresentable wherever the language permits. Give each decision one owner and expose only the operations valid for the caller’s role and state.
2. **Correctness by compilation** — Make remaining statically recognizable violations fail the build. Use compiler errors, generation checks and targeted diagnostics so a developer sees the misuse at its source.
3. **Correctness by conformance** — Verify dynamic guarantees independently and deterministically. Control the relevant inputs and interleavings, assert the expected observable result, and demonstrate that a deliberately broken implementation fails the same check.

All three apply together. For a lease, the caller can request only a conditional write. The build rejects an independent writer. A controlled database test then proves that a lease expiring during a lock wait cannot authorize the write. The compiler can enforce who makes the decision. Only the store can establish whether the lease is still live.

### Repository-wide convention

The [existing U-1 through U-9 catalog](../architecture/invariants/README.md) continues to govern architecture, authoring and public APIs. U-10 through U-15 capture the six guarantees from the review. U-16 through U-19 make time, replay, lifecycle and state explicit wherever those guarantees depend on them.

**Rules follow behavior.** A new provider, alternate backend, optimized batch, repair command or generated entry point inherits the same obligations as the operation it performs. A read-only inspector never acquires write authority. Adding a retry button to that inspector brings the new command under the mutation rules even if the rest of the project remains read-only.

#### Applying the principles to the existing catalog

These examples show how to apply the principles to U-1 through U-9. The [catalog](../architecture/invariants/README.md) remains authoritative for their scope and severity. The checks below describe the intended coverage as each boundary adopts the convention.

| Existing invariant | Construction | Compilation | Conformance |
|---|---|---|---|
| U-1 · Workflow durability | Lower declarations into one portable graph. One planner decides, and durable operations go through the kernel protocol. | Reject forbidden runtime dependencies and writes that bypass the kernel owners. | Replay the same workflow on each supported host and check its state, history and effects against an independent expected model. |
| U-2 · Self-contained ontology | Keep ontology validation in analyzers and persistence in adapters. | Reject ontology source generators and forbidden storage dependencies. | Build a standalone ontology consumer and verify diagnostics without a durable host. |
| U-3 · MCP | Model required metadata, result kinds and tool schemas in response types. | Detect missing required fields against the declared protocol revision. | Compare serialized responses with independent protocol fixtures. |
| U-4 · Domain vocabulary | Express the DSL in concrete workflow terms. | Check public symbols against the vocabulary for each receiver. | Compile representative consumer examples and verify a prohibited name triggers the expected check. |
| U-5 · Stable diagnostics | Source diagnostic identities from the canonical catalogs. | Reject duplicate, unknown or reassigned IDs. | Exercise equivalent invalid declarations at each applicable validation tier and check the expected diagnostic. |
| U-6 · Sealed types | Seal concrete DSL and descriptor types and expose explicit composition points. | Reject unintended inheritance and unapproved extensible declarations. | Verify composed behavior survives lowering and execution. |
| U-7 · Immutable state | Return new state values and use immutable members throughout the state graph. | Reject mutable setters and recognizable writes through input references. | Preserve the original snapshot, including nested collections, across execution and replay. |
| U-8 · Polyglot identity | Accept CLR or symbol identity and define precedence when both exist. | Detect unguarded CLR access in code that must support both forms. | Exercise CLR-only, symbol-only and dual identities, including symbol precedence at merge. |
| U-9 · Public API | Expose conventional .NET entry points and keep implementation types private. | Check public API baselines and conventions for each target. | Compile and run packaged consumers on supported targets. |

#### Applying the principles to the proposed invariants

The owner in each row controls construction. Each invariant below specifies the API restriction, the rejected program and the independent behavioral test.

| When a change… | Accountable owner | What the build must prevent | What a live test must establish |
|---|---|---|---|
| U-10 · Changes protected state | Store for that resource | Independent writers and commands missing the expected claim | Replaced or expired owners cannot write |
| U-11 · Stages or publishes work | Transaction owner | Publishing a stage or committing someone else's transaction | Rollback leaves no escaped effect. Lost acknowledgements reconcile. |
| U-12 · Parks durable work | Transition and recovery owner | A position without required evidence or a recovery binding | A fresh host can discover the next action |
| U-13 · Creates or carries identity | Domain that issues the identity | Substituting unrelated identifiers or using history as authority | Identity survives exactly the intended retries and handoffs |
| U-14 · Consumes a bounded resource | Owner of the physical budget | Dispatch outside the admission boundary | Competing producers conserve capacity |
| U-15 · Implements a capability | Provider and contract owner | Missing required members or scenario bindings | Each implementation meets independent expectations |
| U-16 · Makes a time-dependent decision | Planner, host or store responsible for that decision | Unapproved clocks or entropy in deterministic logic | Time is sampled at the correct decision point |
| U-17 · Accepts a replayable request | Request codec and receipt store | Omitting required identity or content evidence | Duplicate, conflict, rollback and gap outcomes are distinct |
| U-18 · Starts background work | Host lifecycle owner | Untracked launches and admission through the draining view | Old references and callbacks cannot affect a replacement |
| U-19 · Introduces an outcome | Domain defining the transition | Missing required data or unhandled cases in closed consumers | Invalid external combinations are rejected consistently |

#### Applying the convention to a change

1. **Identify the decision and its owner.** The domain defines identity, equality, lifetime, legal outcomes and compatibility. Adapters translate representations. The component that can observe current authority owns the mutation. An optimization may change how the decision executes while preserving who makes it.
2. **Choose the strongest practical static guarantee.** Start with types and visibility. Generate repeated structure from a single declaration. Use build-blocking checks for recognizable bypasses and cross-project omissions. For every remaining dynamic fact, identify the authoritative operation and a counterexample.
3. **Show the rule holds.** A new boundary needs a valid caller, a rejected misuse and a behavioral control for the live decision. A new implementation of an existing operation can reuse that evidence and add its adapter to the applicable scenarios. Keep the links between rule, owner and evidence in the existing catalog and tests.

For example, adding a new durable wait requires a legal position with bound evidence, a recovery path and a way to resolve competing callbacks. The build must reject an omitted binding. A restart test must prove discovery, and a race test must show that a stale callback cannot consume a replacement wait. The particular table, class and diagnostic implementation belong to the change that adds the wait.

### Evidence and scope

The evidence comes from the [main review of PR #591](https://github.com/lvlup-sw/bifrost/pull/591#pullrequestreview-6386786561), the [first follow-up](https://github.com/lvlup-sw/bifrost/pull/591#issuecomment-7798454970) and the [second follow-up](https://github.com/lvlup-sw/bifrost/pull/591#issuecomment-7798455939). The 65 findings are numbered in that order. Classifying each by its primary cause gives 36 about ownership, atomicity, recovery, identity or capacity, eight about API, lifecycle or execution semantics, and 21 about evidence, examples or documentation. This count includes disputed findings resolved through specification or test corrections.

The SQL experiments were run for the proposal that this part replaces. They used [the review fix at 93685a5a](https://github.com/lvlup-sw/bifrost/commit/93685a5ab2637d4c0b8374296b3fd2521ac47bc8). The wider repository inventory uses [the qualification branch at cb880aa5](https://github.com/lvlup-sw/bifrost/commit/cb880aa56ea3cec12925caf89055040776c04b3f). The snapshots diverge from `67124c1a`. Recheck the current schema and branch ancestry before implementation. Apply the protocol to the storage representations present on the target branch.

#### Confirmed failures

Two PostgreSQL 17.12 sessions ran the production SQL against minimal tables. One session held a row lock without changing the row. The second began while the lease was live. The first session observed blocking through `pg_blocking_pids` and released only after database time passed expiry.

| Lease holder | Command | Observed after expiry | Required outcome |
|---|---|---|---|
| [Direct carrier](https://github.com/lvlup-sw/bifrost/blob/93685a5a/src/Bifrost.Durable/Workflow/DirectStepExecutionService.cs#L1184-L1196) | Rotate for retry | New lease ID installed | No rotation or attempt |
| [Direct carrier](https://github.com/lvlup-sw/bifrost/blob/93685a5a/src/Bifrost.Durable/Workflow/DirectStepExecutionService.cs#L1391-L1403) | Park for delayed retry | Lease cleared and retry scheduled | No schedule change |
| [Agent session](../../src/Bifrost.Agents.AgentFramework.Npgsql/PostgresDurableAgentSessionStore.cs) | Commit | Payload stored and revision advanced | Reject stale turn |
| Agent session | Renew | Expired lease extended | Reject stale renewal |
| [Server memo](../../src/Bifrost.Server/ServerStepStore.cs) | Write with carrier lease | One memo inserted | Return `StaleLease` without inserting |
| Server memo | Write with kernel lease | One memo inserted | Return `StaleLease` without inserting |

The ordinary direct rotation and parking controls rejected delayed writes. Session and memo statements accepted live leases and rejected leases expired at entry. These experiments establish SQL behavior. Full host execution, deployed schema, routing and caller-visible results still need verification. Treat the other opportunities below as design requirements to audit, without assuming each is a defect.

#### Boundaries

Keep the [existing invariants](../architecture/invariants/README.md), [public API policy](2026-12-10-public-api-freeze.md), [shared kernel](2026-12-11-embedded-workflows-on-the-shared-kernel.md) and [server visibility requirement](2026-12-11-server-lease-visibility.md). Preserve public signatures, serialized data, schema ownership, tenant isolation, hot paths and supported provider differences. Keep a single workflow semantics model. Inside the workflow path, Part II governs compatibility: v4.2.0 is a breaking release with one paused cutover (DR-10). This design introduces no shared runtime service, distributed transaction coordinator, new queue, universal base class or promise of exactly-once external effects.

### Architecture

#### Who owns a decision

```text
Public DTO, generated declaration or provider callback
    │  validate, authenticate and normalize once
    ▼
Typed command with expected identity
    │  plan a domain transition from observed state
    ▼
Store operation accepting only legal plans
    │  lock, check current authority, apply writes and record recovery work
    ├── conflict / stale / rejected ──► no partial transition
    ├── enlisted ─────────────────────► actual owner commits or rolls back
    ├── unknown commit ───────────────► reconcile by original identity
    └── confirmed commit ─────────────► publish committed results and local hints
```

1. **Ingress** converts existing public and wire types into validated commands. Authenticate the principal, derive the tenant from trusted context and bind the resource, action, schema and request version. A matching identifier alone grants no permission.
2. **Planning** extends [ContinuationPlanner](../../src/Bifrost/Execution/Continuation/ContinuationPlanner.cs) and the existing domain calculators. Deterministic functions receive explicit inputs, including time and identity sources. Produce a decision or an immutable plan with prerequisites. Reading a snapshot confers no right to write it.
3. **Mutation** belongs to one small owner per operation and storage representation. The caller supplies an expected claim and command. The owner controls database access, validation and the compare-and-apply operation. A batch owner checks each item and returns results by ordinal. Keep failed items distinct from retryable failures of the whole batch.
4. **Publication** consumes evidence of a successful commit. Persist required delivery and recovery work before that point. Local queues, counters, timers, cache entries and notifications can be rebuilt or dropped without losing accepted work.
5. **Verification** uses the existing architecture tests for cross-assembly checks and subsystem tests for live facts. Normal builds enforce local rules without PostgreSQL, containers or a separate review process.

#### Worked example — a delayed retry after a carrier handoff

A successful step hands its allocator slot to its successor. The successor runs under the same physical carrier but has a new logical invocation. Its first attempt fails and requests a delay.

1. The planner issues a park command for the **successor** and includes the expected carrier claim, run identity, attempt and retry policy. The types distinguish the dispatched work from the allocator work. Passing the step ID in place of the carrier ID must fail compilation.
2. Both ordinary and carried retries call the same intent owner. Its private operation locks the correct row, verifies the pinned incarnation, then samples storage time. The representation determines how to record attempts. It cannot change the expiry rule.
3. If the lease expired while blocked, the owner returns stale. It writes no journal entry, clears no lease, increments no counter and arms no wake. A later renewal callback for the old epoch cannot cancel a replacement.
4. If valid, write the due time and matching recovery evidence in one transaction. Preserve the effect scope and retire any active capacity charge according to the retry policy. Publish the wake only after commit. A host crash at that point loses at most a local hint.
5. A fresh host discovers the due retry, obtains capacity through the same admission rule and issues a new attempt under live ownership. A history query for the earlier dispatch still resolves to its own revision. The test asserts one new attempt, a stable logical effect ID and no duplicate external effect.

A change that reintroduces raw SQL in the planner must fail the build. A change that moves the clock read before the lock **inside the authorized owner** must fail the PostgreSQL negative control. These are distinct failure modes and require both checks.

#### Allocation of responsibilities

Each name below denotes a project under `src/Bifrost.*` unless shown otherwise. The table covers all 35 projects in the qualification snapshot plus contracts and linked sources. A project adopts the rules for the operations it owns.

| Area and projects | Owns | Key boundary |
|---|---|---|
| `src/Bifrost` | Planner, local execution, schedule math, lifecycle and identities | No database or transport dependency. Keep domain rules pure and local synchronization private. |
| Durable, Server | Kernel, allocator, recovery, supervision, effects, remote lease and operation stores | Keep U-1 routing. Share domain decisions and tests. Keep SQL in designated owners. |
| Schema, Schema.Tool | Versioned DDL, checks, access roles, adoption and drift validation | Runtime writers work under the supported workload role. Apply changes through the responsible store's migration mechanism. |
| Durable.EntityFrameworkCore, Durable.Wolverine, Durable.RabbitMQ, Durable.Redis, Quartz | Enlistment, delivery, receipts, ordering, wakes and schedule handover | Respect each provider's identity and commit semantics. Redis wakes remain advisory. |
| Agents, Agents.AgentFramework, Agents.AgentFramework.Npgsql, Agents.Mcp | Turn ownership, execution, tool authorization, effect identity and spending | Session persistence owns renewal and revision checks. Tool dispatch requires current scoped authorization. |
| Ontology, Ontology.Npgsql, Ontology.MCP, Ontology.MCP.Hosting, Ontology.Embeddings | Action scope, facts, grants, query cursors and retrieval | Bind actor and target to a transaction for mutations. Preserve analyzer-only ontology and polyglot identity. |
| Infrastructure, Caching.Fusion, Rag | Budgets, ledgers, caches and retrieval | Distinguish estimates from permits. Version keys by semantic scope and codec. A cache hit cannot authorize a write. |
| AspNetCore, Client, Server.Sdk, Inspector | Request parsing, retries, operator controls and inspection | Normalize wire contracts at ingress. Preserve replay keys. Historical views have no mutation operations. |
| WorkerRunner.Docker, WorkerRunner.Hosting, Aspire | Worker generations, stop, drain and host registration | Launch through the owning supervisor. Bind lifecycle and configuration at startup. |
| Generators, Ontology.Generators, Contracts.Codegen, Platform.Contracts, `contracts/` and `src/Shared` | Compilation proofs, TypeSpec, public schemas and shared protocol code | Preserve U-2 through U-9. Generate from canonical definitions. Keep the internal analyzer out of consumer packages. |
| Testing, WorkerRunner.Testing, Benchmarks | Failure injection, behavioral contracts and measured evidence | Include negative controls, successful terminal outcomes and reproducible workload definitions. |

Use private nested types for restricted construction. An `internal` constructor is callable throughout its assembly and by friend assemblies. Keep cross-project contracts in an existing shared dependency where permitted. Use linked, dependency-free implementation code only where type identity never crosses assemblies. Two source-linked copies of a C# type are different types. Introduce no circular reference to share a helper.

### Ten invariants

Each proposed invariant applies the [three foundational principles](#foundational-engineering-principles) to a specific decision.

#### U-10. Only a current owner can mutate protected state

- **Construction** — Expose conditional commands carrying the expected claim. Keep the mutation and the live ownership check inside the store.
- **Compilation** — Reject a missing or mismatched claim type and any independent writer outside the designated owner.
- **Conformance** — Block a valid request until expiry or replacement. Verify the stale result and the absence of changes to the protected row and its evidence.

Expose operations such as `TryRotateAsync(expected, duration, cancellationToken)` and `TryParkAsync(expected, delay, cancellationToken)`. Remove caller-chosen expiry, skip-fence flags, bare-ID overloads and public mutation helpers from internal paths. Avoid returning a live database authority from an asynchronous callback. A caller can capture it beyond the critical section.

| Representation | Identity checked under lock | Additional condition |
|---|---|---|
| Allocator intent or carrier | Tenant, allocator work, generation, lease | Unsettled intent. For a carried dispatch also validate its current invocation and cursor when required. |
| Kernel run | Service schema, run, generation, revision, active work, lease | Expected phase and matching slot or invocation when the command requires it |
| Agent turn | Tenant, session, revision, token | Active turn. Release of an abandoned matching token must never clear its successor. |
| Remote memo or effect | Validated signed claims, tenant, invocation, generation, work, lease, effect scope | Exactly one supported backing representation. Authorize the requested operation and require the intent evidence needed by recovery. |
| Scheduled delivery, recovery or worker | Scoped occurrence and token, epoch or launch generation as applicable | Validate the relevant live authority at settlement. A calendar instant cannot prove current ownership. |

**PostgreSQL protocol**

1. Lock the authoritative row by stable identity and match the expected incarnation. For multiple rows, define one order for all competing operations on those rows. Preserve the existing schedule and allocator ordering. For cross-pool transfers, order pool locks by a stable key. Sort batch keys and map decisions back to input order.
2. Read the current state after acquiring the required locks. Sample `clock_timestamp()` once for the decision. Expiry equal to that sample is stale. Derive replacement expiry from that same sample. Readiness filters and signed tokens may reject early. Neither may authorize a write.
3. Perform the guarded mutation, evidence writes and cursor changes in the same transaction. Drive dependent writes from rows actually accepted. A zero-row conditional write produces a stale or conflict result. A cardinality violation rolls back. Recheck after releasing a lock or entering another transaction.
4. Use a materialized locked row followed by a dependent time sample for single-statement paths. A predicate that runs before `FOR UPDATE` or `FOR SHARE` can become stale during a wait. A separate lock statement followed by a fresh read is appropriate where a new snapshot is required. Keep set-based execution and verify the actual plan under contention.
5. Define the ownership decision at the final guarded check under lock. Commit may finish later. Before starting an external handler, check that the committed lease is still usable. A timeout after a successful write needs reconciliation. Cancellation cannot undo an external side effect.

For example, the session implementation can use this shape. The owner binds the original parameter types and checks the returned row count.

```sql
WITH locked AS MATERIALIZED (
    SELECT tenant, session_id, revision, lease_token, lease_expires_at
    FROM bifrost_effects.agent_session
    WHERE tenant = $1 AND session_id = $2 AND revision = $3 AND lease_token = $4
    FOR UPDATE
), checked AS MATERIALIZED (
    SELECT locked.*, clock_timestamp() AS observed_at FROM locked
)
UPDATE bifrost_effects.agent_session AS s
SET payload = $5::json, revision = c.revision + 1,
    lease_token = NULL, lease_expires_at = NULL, updated_at = c.observed_at
FROM checked AS c
WHERE s.tenant = c.tenant AND s.session_id = c.session_id
  AND s.revision = c.revision AND s.lease_token = c.lease_token
  AND c.lease_expires_at > c.observed_at
RETURNING s.revision
```

Keep the existing non-shortening renewal behavior. For memos, lock the matching representation before checking time and before reading or inserting the memo. Resolve concurrent identical inserts using a fresh read if the conflicting row was invisible to the insertion snapshot. Revalidate ownership on retry. Audit effect authorization, observation, compensation, takeover and supervisory calls using the same test schedule.

In memory, serialize rotation, cancellation, expiry and renewal publication under one owner. A renewal targets an immutable snapshot and rotation epoch. Ignore stale successes and failures. Make an in-progress rotation settle on every error path. Do not run arbitrary user callbacks under the gate.

#### U-11. Only committed changes may escape

- **Construction** — Give owned and enlisted transactions distinct stage types. Only the commit owner can issue the receipt a publisher accepts.
- **Compilation** — Reject publishing a stage, committing through an enlisted view or fabricating a receipt.
- **Conformance** — Interrupt each write and lose a commit acknowledgement. Verify rollback leaves no raw delivery and reconciliation applies a committed operation once.

The following internal interfaces illustrate the separation between staging, committing and publishing.

```csharp
internal interface IEnlistedWriter
{
    ValueTask<EnlistedStage> StageAsync(TransitionPlan plan, CancellationToken cancellationToken);
}

internal interface IOwnedWriter
{
    ValueTask<CommitDecision> ApplyAsync(TransitionPlan plan, CancellationToken cancellationToken);
}

internal interface ICommittedPublisher
{
    ValueTask PublishAsync(CommitReceipt receipt, CancellationToken cancellationToken);
}
```

- Reuse [WorkflowTransactionContext](../../src/Bifrost.Durable/Workflow/WorkflowTransactionContext.cs). Stage history, successor, attempt records, compensation ledger, outbox, release and recovery obligations with the transition. Preserve strict inserts during coalescing. Uniqueness uses the full service, run and sequence key. Roll back failed suboperations to a savepoint or abort the whole unit.
- For owned execution, keep result arrays and counters private until commit. Only `Applied` carries a receipt. A failed commit discards staged notifications. A lost acknowledgement returns an indeterminate result and reconciles by original ID before reissuing a command.
- For caller-owned execution, expose neither commit nor rollback through the enlisted view. Restrict raw native transaction access to the integration adapter. Preserve [CallerTransactionCommit](../../src/Bifrost.Durable/Workflow/WorkflowTransactions.CallerOwned.cs) compatibility. Invocation of a public callback cannot prove an external commit. Treat it as a hint and verify durable visibility before dispatching sensitive work. Recover committed work even if the callback never runs. Preserve current restrictions on independent recovery sessions and outbox routing.
- Keep external sends outside transactional business logic unless enlisted via a supported durable mechanism. Commit receiver effects and inbox evidence together, then acknowledge. Require a durable route and validated native envelope when Wolverine needs them.
- Bind scoped ontology writes through [PostgresScopedOntologyActionDispatcher](../../src/Bifrost.Ontology.Npgsql/PostgresScopedOntologyActionDispatcher.cs). Its binder must hold live grants and target state against competing revocation. Test loss of authority before binding and revocation racing a bound action.

#### U-12. Every durable nonterminal state has a recovery path

- **Construction** — Require each durable position to carry its next action or a repair obligation for the same revision.
- **Compilation** — Reject a position missing required evidence or a binding for persistence, discovery or recovery.
- **Conformance** — Stop the host at each registration boundary. Start a fresh host with empty queues and verify the current obligation survives and stale callbacks cannot consume it.

Each position has a corresponding discovery strategy and authorized transition.

| Position | Evidence committed with position | Recovery action |
|---|---|---|
| Queued or retry due | Work or invocation identity, pool, kind and eligibility | Claim once eligible, including compensation and cooldown |
| Executing | Current owner, expiry and pinned activation | Renew or reclaim. Reconcile saved outcomes before running again. |
| Sleeping | Wake token, due time and cursor identity | Consume once when due |
| Awaiting signal or approval | Bound cursor, optional timeout and decision identity | Apply saved evidence or consume the winning timeout |
| Awaiting child, join or effect | Expected participant identities and outstanding evidence | Reconcile durable results, review uncertain effects |
| Paused or operator review | Reason, preserved position and permitted operator action | Rebind on authorized resume or resolution |
| Registration interrupted | Revision-scoped repair obligation | Replay registration or saved decision |
| Settled | Terminal outcome and retained evidence | Prevent further execution. Complete independent delivery obligations. |

Use the [server registration marker](https://github.com/lvlup-sw/bifrost/blob/93685a5a/src/Bifrost.Schema/Workflow/Migrations/20261204000005_KernelSignalsAndApprovals.cs#L86-L102) where a cursor cannot be written immediately. Acknowledge it only in the transaction that establishes or verifies the matching cursor, or applies the saved decision. Never clear evidence on a failed evaluation. Carry the original due instant through delayed registration. An old generation or revision cannot acknowledge a new obligation.

Discover due work on startup and periodically with empty local queues. Bound each sweep, isolate service schema and tenant, use expiring repair claims and preserve both reclaim and timed-scan requests across gate contention. Track oldest outstanding obligation. Escalate repeated failures to visible review with evidence intact. Progress depends on an available host, capacity and any required external event.

#### U-13. Identities describe one lifetime and one scope

- **Construction** — Give each identity one scope and lifetime. Separate historical references from active commands.
- **Compilation** — Reject swapped identifier types, implicit conversions and operator commands using a history result.
- **Conformance** — Trace a retry, handoff and rerun. Check which IDs changed, which remained stable and whether the original history is still addressable.

Reuse `WorkflowRunIdentity`, `DispatchAddress`, `ScheduleScope`, `AgentSessionIdentity` and `VersionedKey` where they already provide the correct semantics. Introduce internal value types for substitutable identifiers at protected boundaries. Keep constructors and primitive extraction in the owning module. Permit no implicit conversion between identifiers. Validate `default`, empty and malformed values at ingress and on storage reads. Preserve deployed key formats and tenant partitioning.

| Identity | Preserved across | Changes when |
|---|---|---|
| Tenant, service schema, run and activation | Retries and local host replacement | Explicitly authorized migration or new logical run |
| Generation and recovery epoch | Ordinary transitions within their respective scopes | Replacement or control transition that invalidates existing authority, or epoch change after restore or failover |
| Revision | Replays of one accepted transition | Next committed workflow transition |
| Logical invocation and effect scope | Attempts of the same logical operation | A new logical invocation or explicit effect policy |
| Dispatch work ID | Retries of that dispatch | A distinct dispatch requiring independent operator or history identity. Keep physical carrier identity separate. |
| Attempt and lease IDs | References to the respective attempt or ownership interval | New execution attempt or new lease. Renewal alone preserves lease identity. |
| Occurrence, wake and delivery IDs | Retransmission or repair of the same occurrence, decision or message | A genuinely new occurrence, decision or message |
| Session revision and turn token | Revision persists through failed turns. Token persists through renewal. | Successful commit advances revision. Checkout issues a new token. |

Mint rerun identity before responding and persist it through claim. Keep history bound to the original authorized revision. Use separate historical and active lookups in place of switches such as `includeRetriedHistory`. A history result exposes no stop, renewal or write API. Recheck active identity when executing an operator command. Preserve the provider's full receipt key, including destination where configured.

#### U-14. Admission conserves resources

- **Construction** — Give the physical budget one admission owner. Require a reservation at execution or keep the executor private to that owner.
- **Compilation** — Reject dispatch without a required reservation and direct calls that bypass the owner.
- **Conformance** — Make two producers compete for one slot. Cancel, transfer and release under controlled ordering. Check that no slot is leaked or spent twice.

Local and PostgreSQL implementations share the admission rule. Avoid a global lock across unrelated pools.

- For each resource dimension, reserved and active units must be disjoint, nonnegative and within the effective limit. Each accepted reservation eventually transfers to active use, is durably queued, or is explicitly released. After a limit decrease, stop new charges until consumption fits the new limit. Never discard already accepted work to meet the limit.
- Align host admission and kernel SQL. Count allocator pending rows and unscheduled starts exactly once. A timed wait is outside this pending-start budget. Acquire the pool lock before the counting statement under read committed isolation. Filter saturated tenants before candidate limits. Test each route against the same expected census.
- Direct start, ordinary queue, retry, wake, compensation, continuation, rerun, reclaim and cross-pool transfer must acquire or inherit an appropriate reservation. A transfer cannot charge twice. Preserve FIFO, relaxed priority and fairness contracts independently.
- For local pools, include caller cancellation, queued workers, reusable workers and parked dependencies. A worker holding the only permit sees a nonblocking acquisition or yields its place. Keep the blocking acquisition API inaccessible to that context.
- Bind [producer admission](../../src/Bifrost.Durable.EntityFrameworkCore/ProducerAdmission.cs) to the configured data source and share it across participating producers. Inject a bounded writer into bounded workloads. Keep independent and ambient transaction APIs separate. Preserve reserved connections for recovery.
- `BudgetGuard` predicts affordability. An estimate gives no spending authority. Where a hard budget is promised, reserve all relevant dimensions atomically before execution. Settle actual usage, refund unused units once, and reconcile uncertain external consumption before retry. If usage can exceed an estimate, require a provider limit or additional reservation before consuming more. Report advisory budgets as advisory.

C# references can be copied. Use an owner-controlled state transition for release, transfer and settlement. Prefer an owner-run operation or a private slot on measured hot paths. Prevent double release even on cancellation, exceptions and late callbacks.

#### U-15. Providers conform to the capabilities they advertise

- **Construction** — Express optional capabilities as narrow interfaces with required members and named behavioral contracts.
- **Compilation** — Reject static registrations with missing members or required scenario bindings.
- **Conformance** — Run each declared capability against independent expected results. Verify a provider that always returns success fails the relevant negative case.

Reject silent fallback for required operations. Validate dynamically loaded providers, deployment-specific modes and external configuration at startup.

Keep behavior equivalent where the contract is the same. A local scheduler need not survive a host crash. An advisory wake provider cannot claim durable delivery. A deployment on Kubernetes and compatibility with an external queue do not imply a dedicated integration. Publish the supported capability set and reject incompatible combinations at registration or startup.

Keep the execution oracle independent. In particular, a failed dispatch followed by a pure state reduction and end remains failed. A successful fallback dispatch can change settlement. Compare the terminal status, reduced state, history and effects in both cases. Agreement between two engines is insufficient if both outcomes violate the specification.

#### U-16. Each time decision has one source

- **Construction** — Give each decision its designated clock. Live ownership commands accept no caller-supplied instant.
- **Compilation** — Reject the wrong time type, ambient clock reads and entropy in deterministic planners.
- **Conformance** — Advance controlled time to the exact deadline while a wake is ready. Verify expiry wins and replay uses the recorded instant.

| Decision | Source | Enforcement |
|---|---|---|
| Lease, live eligibility, distributed admission | Storage clock at the guarded decision | No caller-supplied `now` on live ownership APIs |
| Calendar, cron, preview and catch-up | Explicit calendar instant, time zone, policy and version | Reuse [ScheduleOccurrenceCalculator](../../src/Bifrost/Services/Scheduling/ScheduleOccurrenceCalculator.cs) and schedule delivery rules |
| Workflow replay | Recorded logical instant and persisted decision identity | No direct wall clock, random GUID or ambient entropy in deterministic planners |
| Local timeout, retry delay and health | Injected `TimeProvider` and monotonic elapsed time | Close over the deadline in every loop condition. Arm shutdown deadlines before the first await. |
| Telemetry | Host clock where appropriate | Observations never determine mutation authority |

Retain the distinction between a simulated calendar instant and current lease time in [schedule delivery](../../src/Bifrost.Durable/Workflow/Scheduling/PostgresWorkflowScheduleJournal.Delivery.cs). Normalize stored precision and UTC at the codec. Use typed timestamp reads. Test equal deadlines, simultaneous readiness and expiry, host clock skew, time-zone transitions and restart between scheduling and delivery. A winning wake task cannot establish that the deadline remains live.

#### U-17. Replays preserve intent

- **Construction** — Distinguish identity-only requests from content-checked requests. The codec binds the original request to its fingerprint.
- **Compilation** — Reject a missing fingerprint on a content-checked operation and attempts to substitute an identity-only request.
- **Conformance** — Submit identical and conflicting requests concurrently. Verify one committed effect, the original replay result and a conflict for changed content. Deliver an ordered successor early and check the checkpoint stays put.

Select either content-checked or identity-only deduplication in the declared contract. Content-checked requests take one immutable, codec-produced object combining scope, key, version, normalized original payload and fingerprint. Keep the two policies on distinct APIs. Do not silently change an existing identity-only contract.

| Observation | Decision |
|---|---|
| New scoped identity | Apply and persist decision with all effects in one transaction |
| Exact replay | Return original decision and identifiers without executing again |
| Same identity, inconsistent content under a content-checked policy | Conflict without mutation, including concurrent insert losers |
| Ordered successor arrives early | Gap. Keep the last contiguous committed position. |
| Rollback before commit | Retry the original identity and payload |
| Connection lost during commit | Look up the original receipt and reconcile. Never mint a replacement key on ambiguity. |
| Evidence outside the promised retention window | Apply the documented expiration policy. If replay safety is required but cannot be proven, require review. |

Use original submission state even if entry steps transform it. Use the saved wake token for automatic timeout decisions. Include signal name and payload. Keep ordered checkpoint, receipt and business write atomic as in [DeliveryReceiver](../../src/Bifrost.Durable.RabbitMQ/DeliveryReceiver.cs). Preserve receipts while work remains deliverable. Cover purge racing redelivery and a missing predecessor followed by later success.

Version the digest algorithm and normalization rules per protocol. Reuse [CanonicalJsonDigest](../../src/Bifrost.Durable/Workflow/CanonicalJsonDigest.cs) only where its equality matches the contract. Test object order, whitespace, numbers, nulls, omitted fields, schema changes and tenant separation. Never reinterpret existing bytes under a new codec without a compatibility reader. Keep effect IDs stable across retries. Uncertain external sends require provider evidence, idempotent replay or review.

#### U-18. Lifecycle owners control background work

- **Construction** — Give admission only to the running view. Let the lifecycle owner track tasks and revoke the current generation on stop.
- **Compilation** — Reject admission through a draining view and direct launches outside the lifecycle owner.
- **Conformance** — Pause a callback, drain the host and start a replacement. Release the callback and verify it cannot act on the new generation or touch disposed resources.

On stop, atomically revoke the running generation, stop new admissions, start a bounded drain and signal tracked tasks. Retain the primitives they use until the last callback, waiter and releaser finishes. Leave unfinished durable work reclaimable. Repeated stop and disposal converge. A stale running reference must fail the live generation check.

Apply this to local pools, schedule loops, subscriptions, wake listeners, session renewal, server sweepers, worker launchers and probes. Retain a durable stop decision before launch. A replacement host cannot inherit stale cancellation. Asynchronously dispose owned scopes. Clean up timers even when background polling is disabled. Distinguish an injected resource from one the component created.

Expose health from a coherent snapshot. Distinguish starting, idle, scheduled wait, active, saturated since an instant, retrying, disconnected with unknown demand, stalled, draining, stopped and faulted where applicable. Preserve separate measures for liveness and oldest due work. Test faults with controlled time, including a permanently saturated worker and an intentionally paused subscription.

#### U-19. State determines available operations

- **Construction** — Make each outcome carry exactly the information its valid operations require.
- **Compilation** — Reject missing case data and incomplete consumers when a required outcome is added.
- **Conformance** — Feed contradictory wire values through each adapter and verify rejection. Exercise every legal case and assert its expected transition.

Use enums for simple finite states. Use sealed implementations with restricted constructors and a required visitor or `Match` for cases carrying different data. A catch-all switch over an open hierarchy can hide a new state. Change the required visitor signature when adding a case and compile all consumers. Keep invalid default values out of the normalized model.

| Boundary | Cases or distinction | Reject or route explicitly |
|---|---|---|
| Step executor | Succeeded, retryable failure, final failure, deferred, needs review | Success plus final-failure flag, absent required result, expired deferral |
| Continuation | Selected with mutation, ignored, superseded, conflict, reconcile | Selected without a valid transition |
| Budget | Allowed, warning with reason, blocked with reason | Contradictory flags or absent required reason |
| Delivery | Pending, leased, acknowledged, quarantined, uncertain | Acknowledgement without evidence or gap skipped |
| Effect | Authorized, observed, uncertain, reconciled | New evidence without a backing intent or mismatched permit |
| Admission | Accepted, replayed, conflict, overloaded, indeterminate | Treating unknown commit as a safe new request |

Validate external DTOs once and translate back through existing public adapters. Preserve documented compatibility defaults. Reject unsupported values explicitly. Keep the existing public API analyzer baselines, named required configuration inputs, options binding, cancellation ordering and TypeSpec contracts.

### Compiler integration

#### Make the build reject the smallest invalid program

Use C# first. A private operation, distinct type, required parameter or capability interface is cheaper and clearer than a diagnostic recreating the same restriction. Prefer an error at the offending call over a test that discovers it later. Where code generation already owns a declaration, generate the required companion mappings from that declaration. Make omissions or contradictory mappings build errors. Keep authorization, concurrency and storage semantics in the owning operation.

#### Enforcement across languages and artifacts

**Declare each decision once.** Generate a projection when a complete declaration determines the result and multiple consumers would otherwise maintain it separately. Good candidates include wire codecs, transition tables, visitor signatures, recovery registrations and provider-to-scenario mappings. Make an incomplete or contradictory declaration fail its build. Keep the expected behavior in the test oracle independent of the code that emits the implementation.

| Surface | Authoritative input | Build or qualification check |
|---|---|---|
| C# domain and provider code | Typed commands, restricted owners and capability interfaces | Compile invalid uses as negative controls. Use repository-only Roslyn errors for indirect bypasses. |
| Workflow and ontology declarations | Existing DSL, graph and ontology rules | Generate workflow projections from validated declarations. Preserve U-2's analyzer-only ontology boundary and U-5 diagnostics. |
| TypeSpec and wire contracts | [Wire declarations](../../contracts/main.tsp) and [platform declarations](../../src/Bifrost.Platform.Contracts/main.tsp) for their respective schemas | Compile and compare schemas. Regenerate projections and fail on drift or incompatible changes. |
| TypeScript and .NET clients | Generated contract shapes and public adapters | Type-check both surfaces with strict settings, require exhaustive handling of closed variants and run shared valid and invalid wire fixtures. Validate unknown input at ingress. |
| SQL and migrations | Versioned storage contract and designated writer | Restrict execution paths at build time. Check deliberate SQL copies for parity. Qualify constraints, ordering, permissions, rollback and lock behavior against the database. |
| Build tools, samples and benchmarks | Effective project configuration and published APIs | Verify enrollment and package boundaries. Compile examples as consumers. Benchmark through the same authority and settlement rules as production. |

Use the [wire package checks](../../contracts/package.json) and [platform schema and round-trip checks](../../src/Bifrost.Platform.Contracts/package.json) as the starting point. Preserve existing public and stored representations. A change in identity, version or equality semantics needs an explicit compatibility decision and a mixed-version control before rollout.

#### Keeping the rules active

Shared build settings enroll applicable projects automatically. Keep internal diagnostics separate from consumer-facing DSL diagnostics and out of published packages. Reuse the [BF120 approach](../../src/Bifrost.Generators/Analyzers/DurableBodyInvocationAnalyzer.cs) of checking symbols and operations, including indirect calls through method references. Restrict exact operations and owners. A class name, directory or self-applied attribute grants no exemption.

A normal build must reject local violations. Repository verification compares discovered projects, providers and generated entry points with the applicable contracts. An unclassified addition, stale owner, missing analyzer or missing scenario must fail verification. Exercise the effective build with a deliberately invalid example and check the expected diagnostic. An unexpected successful build is a failure of that check.

Where a deployment selects a provider dynamically, validate the supported capability set at startup before accepting work. A feature may require stronger guarantees than the selected provider offers. Reject that configuration explicitly or use a separately qualified implementation.

#### Diagnostic contract

The following codes illustrate the diagnostic families. Assign stable identifiers when a rule is adopted. Every diagnostic names the forbidden symbol, the correct entry point and its invariant. The compiler's own errors remain sufficient where no alternate route exists.

| Code | Build must reject | Permitted alternative | First active in |
|---|---|---|---|
| BFI001 | A new raw persistence executor or protected mutation outside its declared owner | Typed conditional store command | v4.2.0, workflow path |
| BFI002 | Commit, rollback, transaction extraction or ownership conversion by an enlisted participant | Stage through the enlisted view and return to its owner | Second stack |
| BFI003 | Direct dispatch, acknowledgement or publication from a staging path via a restricted sink | Durable intent or receipt-consuming publisher | Second stack |
| BFI004 | Untyped identity parameters or explicit default identities at protected internal boundaries | Domain identity created by an approved codec | v4.2.0, workflow path |
| BFI005 | Ambient time or entropy in designated deterministic code | Recorded inputs or approved clock for this domain | v4.2.0: planner, evaluator, canonical codec |
| BFI006 | Direct execution or bypass of a bounded writer in a capacity-managed component | Reservation-taking executor or owner-run operation | Second stack |
| BFI007 | A declared durable position lacking evidence, discovery or recovery binding | Complete the position registration | v4.2.0, workflow path |
| BFI008 | Direct timer or detached launch in a managed component outside its lifecycle owner | Tracked loop or owned scheduler | Second stack |
| BFI009 | Fallback consumption of a protected closed outcome that would hide an added case | Required visitor or total match | v4.2.0, workflow path |
| BFI010 | Static provider with missing capability implementation, duplicate mapping or missing required test binding | Declare supported capabilities and provide each required member and test adapter | Second stack |

For BFI007 and BFI010, use one capability catalog with stable keys, required symbols, applicable scenarios and explicit exclusions. Production compilation validates the declarations visible to that project. The aggregate test compilation references the implementations and validates their scenario bindings. Cross-project inventory tests verify that a new implementation cannot disappear by omitting its registration. Do not introduce a product-to-test reference. No provider may opt out of mandatory cases by declaring an empty capability list.

Compile-time checks constrain ordinary code built with repository settings. They cannot prove a native transaction committed, that a task will finish, that a reference was consumed exactly once, or what arbitrary provider code does. Treat external inputs, dynamic registration and live state as explicit validation points. A failed analyzer load must fail build verification. Do not use compilation as a security boundary.

#### Evidence already obtained

A standalone signature experiment compiled one valid fixture and 14 individually invalid programs under SDKs 10.0.303 and 11.0.100. Both SDKs rejected all invalid programs with the expected C# errors.

| Invalid operation | Expected diagnostic | Cases |
|---|---|---:|
| Call a private writer or construct a commit receipt or reservation | CS0122 | 3 |
| Publish an enlisted stage, commit it as owned, swap IDs, pass a host timestamp as calendar time | CS1503 | 4 |
| Commit through an enlisted view or admit through a draining view | CS1061 | 2 |
| Omit wake evidence, reservation, fingerprint or match handler | CS7036 | 4 |
| Declare renewal capability without the required implementation | CS0535 | 1 |

These exercises establish language behavior only. Replace fixtures with compilations against the real declarations as each slice lands. For the proposed session SQL above, a separate PostgreSQL 17.12 experiment executed the statement from this document. It accepted the valid write and rejected an already-expired lease, expiry during a confirmed lock wait, replacement during the wait, wrong revision and wrong tenant. The fixture used a minimal session table. None of these experiments installs a production fix or validates a proposed BFI diagnostic.

### Conformance and qualification

#### A shared contract for each capability

Follow [WorkerIsolationConformance](../../src/Bifrost.WorkerRunner.Testing/WorkerIsolationConformance.cs) and its [deliberately defective backends](../../tests/Bifrost.WorkerRunner.Testing.Tests/WorkerIsolationConformanceTests.cs). Keep internal fixtures in the existing test projects and shared test sources. Use the existing public testing packages only where a public extension contract calls for it.

Give each case a stable name, preconditions, command sequence, expected observable facts, fault point, affected capabilities and a known defect it detects. Run the same case against all applicable adapters. A skipped database case is missing evidence. Required jobs fail if the matching fixture was unavailable, no case ran or an expected negative control passed.

| Suite | Targets | Required distinguishing test | In v4.2.0 |
|---|---|---|---|
| Lease | Direct intent, carrier, kernel, agent, memo, scheduled settlement, worker | Expire during an observed lock wait, replace owner, deliver old renewal success and failure. Assert no late mutation. | Carrier, kernel, agent session, memo |
| Transaction | Owned, enlisted, batched, EF Core, Wolverine, ontology | Inject after each write and around commit. Check rollback, dropped callback, savepoint failure, ambiguous commit and revocation. | Owned, enlisted, batched |
| Workflow | Local, embedded kernel and server | Replay generated command histories. Compare state, attempt counts, history, effects and terminal results with an independent expected model, never only one host with another. | All three hosts |
| Recovery | Server, embedded host, supervisor, managed recovery | Stop the first host after each durable boundary. Restart with empty memory. Advance epoch and replay stale callbacks. | All four |
| Admission | Local queues, PostgreSQL allocator, producers, budgets | Compete for one permit across producers. Cancel, transfer, park and retry. Verify conservation and tenant progress. | PostgreSQL allocator and kernel pools |
| Scheduling | Local, PostgreSQL and portable handover | Replace a schedule with queued occurrences, overlap a running owner, retain one successor and prevent checkpoint advancement across gaps. | Workflow schedule occurrences on PostgreSQL |
| Delivery | PostgreSQL, Wolverine and RabbitMQ | Drop acknowledgement, reorder, duplicate and cross destinations. Observe raw sends and receiver effects separately. | The terminal relay of DR-8 |
| Replay | Starts, signals, HTTP, events, commands and effects | Retry identical and conflicting inputs concurrently, after rollback and after retention boundaries. | Starts, signals, approvals, HTTP |
| Session | In-memory and PostgreSQL agent sessions | Race two checkouts, stale turn commit, cancellation and replacement. Test expiry only for renewable implementations. | The lease cases |
| Ontology | In-memory, PostgreSQL and MCP | Compare authorized query and action results. Change principal, target, grant or scope between binding and use. | Second stack |
| Lifecycle | Pools, agents, workers, sweepers, subscriptions and wake listeners | Stop before start, during activity and with a pending callback. Dispose twice. Distinguish idle from stalled. | Kernel lanes, sweepers, wake listeners, step sessions |

Use [ServerLeaseFaultHarness](../../src/Bifrost.Testing/ServerLeaseFaultHarness.cs), [ControlledDelivery](../../src/Bifrost.Testing/ControlledDelivery.cs), transaction checkpoints and PostgreSQL lock observations. Use deadlines to bound a test. Synchronize on observed events, never elapsed sleeps. Record seeds and minimize failing traces using the [queue invariant tests](../../tests/Bifrost.Concurrency.Tests/GeneratedQueueInvariantTests.cs) as a precedent. Compare against a small independent state model. Normalize opaque IDs by relationships while preserving generation, ordering and effect multiplicity.

#### First acceptance gate

For each of the six failing paths, establish its public entry point and real storage representation. Exercise a live lease, an already expired lease, an observed wait crossing expiry, a replacement owner, and mismatched scope or revision. Run the ordinary direct controls alongside carrier tests. Use installed migrations and workload-role permissions. Check both externally returned outcomes and persisted rows, including counters, attempts, cursors, memos and any escaped deliveries. If a branch cannot route to a statement, demonstrate that with a routing test and remove or restrict the unreachable writer.

The broken control must pass all initial checks, block on the intended lock, then fail the test because it writes after expiry. The fixed path must reject without converting a stale outcome into an unrelated retry, timeout or authorization error. A test that times out before blocking supplies no evidence.

#### Traceability to the 65 findings

The numbers below follow the original review order. Each finding appears once under its primary acceptance obligation. Cross-cutting cases can run in several suites.

| Review items | Obligation | Enforcement |
|---|---|---|
| 1, 2, 13, 27, 40, 41 | Validate authority and time at the mutation, renewal or admission decision | U-10, U-16 and contention controls |
| 3, 9, 14, 17, 35, 43 | Retain historical, requested, issued and replay identities | U-13, U-17 and scoped replay cases |
| 6, 8, 10 | Count one pending budget after locking and select eligible tenants | U-14 and concurrent admission |
| 11, 12, 16, 28, 31, 32, 33, 36, 38 | Preserve atomic writes, strict inserts, one-time import and deliverable evidence | U-11, migration and retention tests |
| 15, 18, 19, 20, 21, 22, 23, 24, 25, 26, 39, 44 | Discover and resume every current obligation with the right cursor, time and scope | U-12, U-16 and restart cases |
| 4, 42, 63 | Dispose asynchronous scopes and timers, respect pre-cancellation | U-18 and adapter lifetime tests |
| 5, 7, 61, 62, 64 | Express final failure, preserve settlement and validate new interfaces | U-9, U-15, U-19 and compiled consumers |
| 29, 30, 52, 59, 60 | Measure successful settlement under equal concurrency and reproduce the run | Benchmark qualification below |
| 34, 37, 65 | Use the real legacy fixture, correct supervised host and current dependencies | Migration rehearsal and compiled examples |
| 45, 46, 47, 48, 49, 50, 51 | Observe persisted state, actual hosts, raw delivery and stable retry identity | Independent behavioral oracles |
| 53, 54, 55, 56, 57, 58 | Dispose responses, assert expected outcomes, explain suppressions and control timing | Fixture review and negative controls |

#### Performance and operating evidence

- Compare the pre-change target with each candidate on matched runtime, PostgreSQL, CPU, storage and workload settings. Alternate runs in ABBA order. Separate warmup from timed visits. Keep equal start limits and hold each in-flight permit through terminal settlement. Count failures, replays, timeouts and missing completions explicitly.
- Cover single and batched execution, cold and saturated pools, idle wakes, retries, multi-tenant contention, recovery and both server lease representations. Retain existing promotion thresholds for throughput, tail latency, allocations, round trips, WAL, HOT updates and scan budgets. Inspect query plans on representative cardinalities. If a path has no budget, establish a matched baseline and tolerance before measuring the candidate. An inconclusive result supplies no performance claim.
- Keep set-based operations. Prefer common generation or [installed-function parity tests](../../tests/Bifrost.Durable.Tests/InlineAllocatorSqlParityTests.cs) where SQL has intentional copies. Verify partial indexes on due obligations avoid churn on ordinary handoffs. Measure incremental and clean build overhead of analyzers.
- Record bounded metrics for stale rejections by operation, commit uncertainty, oldest overdue repair, reclaim outcomes, replay conflicts, outstanding capacity, lifecycle drain and refused admissions. Use existing telemetry naming checks. Keep tenant, session, work, token and payload data out of metric labels. On a rising backlog, inspect scoped evidence before replaying. On ambiguous commits, reconcile the original key. On an ownership violation, stop affected writers and preserve evidence.

### Adoption and compatibility

#### What each release adopts

**v4.2.0.** All ten invariants are registered (DR-16). The six stale-lease writes are closed (DR-17). The workflow path meets all ten by construction and conformance, with BFI001, 004, 005, 007 and 009 active (DR-18, DR-19). The workflow path is the planner and evaluator in `Bifrost`, the workflow kernel of `Bifrost.Durable` with both hosts, `Bifrost.Server` and the TypeScript SDK. Every other boundary is a recorded exception.

**The second stack.** Agents beyond the session lease, the ontology, the delivery and schedule providers, budgets and caches, the worker runner, and local pool admission and lifecycle. It activates BFI002, 003, 006, 008 and 010, completes every suite, and removes the exceptions. It targets v4.3.0 and gets its own plan when v4.2.0 is tagged.

Split the work by change that can be reviewed alone, and keep each pull request below 150 changed files. Reuse the existing builds, test jobs and local CI equivalents. Add no CI job for an invariant. Track build time and CI minutes against the baseline.

#### Adoption and exceptions

New work inherits the convention from its first build. During migration, distinguish existing gaps from newly introduced operations. A legacy writer does not authorize a second writer. Each milestone closes a complete behavior across its producers, recovery paths and optimizations. Verify coverage from the repository's discovered implementations so additions cannot vanish by being left out of a manual list.

Apply the same rules to shared and generated production code. Test doubles may deliberately violate a rule only inside isolated negative controls. Examples demonstrate the supported route. Tooling that mutates real state follows the same ownership and recovery contracts as the product.

A capability that genuinely does not apply, such as host-crash recovery for an in-memory store, is part of the provider's documented scope. A temporary inability to meet an applicable guarantee is an exception. Record the exact boundary, accountable module, reason, compensating check and expiry. The expiry is a release version, so a test can read it: the exceptions of v4.2.0 expire at v4.3.0. Review exceptions with the invariant owner. Fail verification on expired exceptions or silent expansion. Never use an exception to advertise an unsupported guarantee.

For each invariant adopted, update its prose file, [catalog index](../architecture/invariants/README.md), [machine-readable entry](../../.exarchos/invariants.md) and [deterministic checks](../architecture/invariants/deterministic-checks.md) together. Track the guarantee, exclusion boundaries and proof in those artifacts. Keep the migration inventory and implementation choices with the affected change.

#### Compatibility and failure handling

These rules hold outside the workflow path, and inside it wherever DR-10 is silent.

- **Mixed binaries.** New code cannot guarantee safety while an older writer can still issue the affected mutation. Inventory hosts and workers, drain or fence old writers, then enable the new path. Use existing recovery epochs where supported. Gate activation on compatible writers. Verify failover with both existing and newly started hosts.
- **Schema expansion.** Use forward migrations for deployed schemas. Add readers before writers, backfill idempotently in bounded batches and validate before tightening constraints. Commit a unique import marker with each successful schema import. Audit nulls and duplicates before enforcing uniqueness. Exercise interrupted apply, concurrent upgrade, legacy adoption, drift detection, backup and restore. Test the actual historical table and verify exactly one redirected row and its restoration.
- **Rollback.** Disable the affected optimization and route through a qualified compatible owner. If none exists, stop that class of writes, retain evidence and roll forward. Never restore a writer known to accept expired claims. Retain additive columns, receipts, old codecs and recovery obligations until the rollback window closes. Do not replay uncertain external effects to clear a queue.
- **Policy deployment.** Roll out compile checks with each converted boundary. A false positive gets a minimal reproducer, a narrowly scoped rule correction and a positive fixture. Keep unrelated diagnostics enabled. Retire temporary exceptions at the stated exit condition.

#### Completion rule

Every new or revised invariant must answer three questions before adoption.

1. **Construction** — Which owner and API make the invalid operation unrepresentable?
2. **Compilation** — Which invalid program fails to build, and which diagnostic proves the restriction is active?
3. **Conformance** — Which live fact remains, and which deterministic test fails when the defect returns?

Where a property is entirely static, a valid consumer and an intentionally invalid fixture can demonstrate conformance. Where a decision depends on live state, the build must still restrict who makes it. Verify the decision independently at runtime. Shipping also requires compatibility and performance evidence for the affected paths.

## Part II. Portable workflows

The sections from here to the end apply Part I to one feature.

## Defects at the baseline

| Id | Defect | In v4.1.0 | Removed by |
| --- | --- | --- | --- |
| B-1 | Server pause left the approval or signal visit at the old generation, so after resume nobody could decide the approval. Commit `93685a5a` fixed it on the baseline | No | Fixed on the baseline. DR-7 keeps the test |
| B-2 | A child or fork arm commits, then informs its parent in a second transaction. A crash between them strands the parent | No | DR-8 |
| B-3 | The overdue-queue sweeper marks a run `Failed` when the host does not know its activation | Yes | DR-10 |
| B-4 | The server commits `Waiting`, then writes the visit or timer later. Since `93685a5a`, a registration marker and a recovery sweep repair a crash between them after the fact. The two writes are still not one transaction | Not in this form | DR-7 |
| B-5 | A server approval commits before its run advances. Since `93685a5a`, the same recovery sweep continues the run after the fact. The decision and the advance are still not one transaction | No | DR-7 |
| B-6 | Five reads lock a run and load its checkpoint in one statement. After a lock wait they can pair a new revision with old state | No | DR-7 |
| B-7 | The local runner looks for a `Success` edge on a subworkflow, but only `Next` is valid. The parent stops | Yes | DR-4 |
| B-8 | An exception while planning a finished job is only logged. The job runs again, without a limit when no retry is authored | Yes | DR-5 |
| B-9 | One stored deployment that does not compile stops the server at startup for every tenant | Yes | DR-11 |
| B-10 | The compensation entry was written before the job outcome. Since `93685a5a` the write is inside the transaction of the transition, but it still has no lease check of its own | No | DR-8 |
| B-11 | Kernel writers take generation, run and visit locks in different orders and can deadlock | Partly | DR-7 |
| B-12 | A direct carrier can rotate its lease for a retry, or park for a delayed retry, after the lease expired during a lock wait | Not retested | DR-17 |
| B-13 | An agent session commit stores its payload, and a renewal extends the lease, after the lease expired during a lock wait | Not retested | DR-17 |
| B-14 | A server memo write inserts a memo after its carrier lease or kernel lease expired during a lock wait | Not retested | DR-17 |
| B-15 | `materialize_carrier_v1` checks the kernel lease in the scan before its row lock, so after a lock wait it moves an expired kernel lease to a new intent row. Owner: the kernel run store (`bifrost_server` functions). Its only caller, the effect permit of `ServerStepStore`, decides again under the intent row lock and rolls back, so no stale permit commits | Not retested | DR-17, task 3.15 |
| B-16 | `WorkflowEffectJournal` decides the carrier lease of an embedded effect with `lease_expires_at > clock_timestamp()` and no lock on the intent row. It locks only the generation row, so a writer of the lease that does not take that lock can change the lease after the decision. Owner: the effect journal of `Bifrost.Durable` | Not retested | DR-17, task 3.15 |
| B-17 | Task 0.3 observed that parking a direct step for a delayed retry fails with error 23514 on check `intent_check4`, on an allocator row that the fast path wrote, also under a live lease. The host keeps the lease, so the delayed retry runs only after the lease expires. It is not a stale-lease write. Task 4.1 reproduces it first, then fixes it | Not retested | DR-8, in task 4.1 |

The table was checked again on the baseline after commit `93685a5a`: B-1 is fixed there, B-4, B-5 and B-10 changed form, and the others are present. Most of B-2 to B-11 exist only in unreleased code, so replacing that code removes them. No repair scan is needed. The defects that are in v4.1.0 left no rows to repair.

The review of PR 0 found the effect permit and the effect observation of `ServerStepStore` with the same defect as B-14: their lease statement checked the expiry in the scan before `FOR NO KEY UPDATE`. PR 0 closes them with the six writes, with the same lock-wait case and broken control. B-15 and B-16 are in other owners and keep their target, task 3.15, so that BFI001 for the kernel stores does not inherit them.

B-12 to B-14 were confirmed with two PostgreSQL 17.12 sessions that ran the production SQL of commit `93685a5a` against minimal tables. The three files exist in v4.1.0, but the experiment was not repeated on that tag. The experiment shows SQL behavior. Full host execution, routing and caller-visible results are checked by DR-17.

**Runs from 4.1.0.** At v4.1.0 the kernel ran only step, branch, loop, dispatch and end, on one pool, without retry, compensation or messages. Every other embedded run is in Marten documents. #606 imports 12 document types. Runs, visits, approvals, signals, sleeps, forks and child calls are not among them. DR-10 states this as an accepted break.

## Requirements

### DR-1: One executable contract, format 4

`ServiceDefinition` gains one new integer value of `formatVersion`: `4`. The legacy family (format 1 and 2, normalization 1 to 3) keeps its bytes, digests and delegates.

- **Complete.** Each member and enum value of the current `ServiceDefinition` is kept, replaced by an expression, or excluded by name. A test finds the members by reflection and fails on one with no entry.
- **Once.** The contract includes first-child selection, schema adapters, migration and pools from the start, so it changes one time.
- **Unit of portability.** A catalog opts in as a whole. Each function position in it must lower, or the build fails at that position. A parent and its children are in one program.
- **Two owners, one shape.** TypeSpec in `src/Bifrost.Platform.Contracts/` owns the wire shape, JSON Schema, Zod validators and fixtures. `Bifrost.Services` owns the compiled model. `Bifrost.Durable` must not reference the contracts project (architecture check 1.4), so it handles bytes, digests and compiled results.
- **Bundled output.** Each new contract family generates one schema, one C# file and one Zod file. The present emitters write three files for each declaration, about 225 for this contract.
- **Older readers.** Released hosts report format 4 as `BF001`. Hosts from v4.2.0 on read the header first and report `BF102` with the version or feature they found.
- **`WorkflowDefinitionV1` does not change.** Nothing derives it from `ServiceDefinition` today. The proof path reads the service graph directly, and C# programs in format 4 enter that same path.

### DR-2: Canonical bytes are the identity

`GraphDigest` is the lowercase SHA-256 of the RFC 8785 bytes of the document, as submitted.

- The host does not sort, fill in or strip anything before it hashes. Each SDK sorts sets for stable output.
- The validator rejects what it would otherwise have to guess: a missing outcome edge, a missing time zone, a `null` for an absent member, a duplicate key.
- JSON numbers in a program are integers within ±(2^53 − 1). Larger integers, decimals, durations and instants each have one string form. A finer value is rejected, not rounded.
- Integer and decimal strings reuse `ActionIntegerLiteralV1` and `ActionDecimalLiteralV1`. Scale has no meaning, so `1.50` is invalid.
- The store keeps exact bytes as `bytea`, because `jsonb` reorders keys and rewrites numbers. To verify, hash the stored bytes. Never serialize again.
- No existing digest moves to RFC 8785. Each imported module is hashed with the rule of its own format.

Both SDKs produce the same bytes for the same document. This design does not promise the same document for the same logic.

### DR-3: Expressions are defined by position

| Position | Named inputs | Result |
| --- | --- | --- |
| Step | `state` | state |
| Branch case, loop guard | `state` | boolean |
| Sleep | `state` | duration |
| Dispatch request, operation key, deadline | `state` | request, string, instant |
| Outcome reducer | `state`, and one of `result`, `failure`, `cancellation`, `supersession`, `review` | state |
| Signal reducer, signal timeout | `state` and `payload`, then `state` | state |
| Approval | none. It selects an edge, and a timeout takes the rejected edge | none |
| Subworkflow input, completion | `state`, then `state` and `child` | child state, state |
| First-child selection | `state` | starts and eligible keys |
| Join merge | `state`, `arms` | state |
| Compensation reducer and dispatch | `state`, `compensation` | state, request, key, deadline |
| Terminal emission | `state`, `receipt` | message |
| Pool tenant and fairness selectors | `input` | string |
| Schedule input | `occurrence` | job input or state |
| Schema adapter | `payload` | payload |
| Run migration | `state` | state |

The batch key selector is the one exclusion. It is a host identifier today, not a graph expression.

Each expression has a constant `kind`: `literal`, `field`, `member`, `unary`, `binary`, `all`, `any`, `if`, `object`, `array`, `text` or `update`. Arms that group operators carry a closed `op` value. `field` names its input and path. `member` reads a path of the value that its operand gives, for example the state of a join arm: `{"kind":"member","operand":{"kind":"binary","op":"index","left":{"kind":"field","input":"arms","path":[]},"right":{"kind":"literal","value":{"type":"integer","value":0}}},"path":["state"]}`. The set includes conditionals, object and array construction, string concatenation, integer to string, array `length` and `index`, and duration literals. Multiplication, division, aggregates and iteration are excluded, each with its own diagnostic.

- A `member` path has at least one name. The operand is an object whose schema declares each name of the path, and the read follows the rules of a `field` path: an optional member that is absent, or a read through a null object, gives null. Each read has one form, so the operand is never a `field` or a `member` expression. That read is one `field` or one `member` with the longer path. The type checker refuses the longer form with `BF105`. The `member` kind was added in contract 0.31.0, because `field` and `index` alone cannot read `arms[i].state` or `lines[0].qty`.
- The result of an `if` of two objects has the members of both branches. A member is required only when both branches require it, and a member in both branches has the type that the two branch types unify to, by the same rule. The result is closed only when both branches are closed.

- Operators work on decoded values. A result is the same before and after a `jsonb` round trip. Strings support equality only.
- The pinned schema says whether a state or payload field is a JSON number or a decimal string. The evaluator reads the token exactly and writes it back in that form.
- Decimal addition aligns scale and fails only on overflow.
- A nullable field that is absent equals null. A required field that is absent is an error (DR-5).
- The contract freezes only when each row above has a valid fixture and a wrong-type fixture that the type checker handles.

**Schema identity.** C# and TypeScript generate different JSON Schema text for the same type. The job contract is therefore a published artifact: id, schema text, digest. A worker repeats the digest of the contract it was built against and checks its own types against that contract. Schemas use a closed profile: types, required, nullable, enum, open or closed objects, array items and size bounds.

### DR-4: One planner, one flat plan

Exactly one component decides transitions. `DurableCoordinator.ResolveCursor` and the two walks of `LocalWorkflowRunner` become one pure planner in `src/Bifrost`, built on the integer-slot transition table of #632.

```text
Plan(program, snapshot, input, facts) -> proposal | decision failure
```

Portable and legacy programs differ only in how a function position is evaluated. Legacy C# catalogs keep their generated delegates. Portable programs use a flat plan: an array of nodes with integer targets, field paths that are already split into UTF-8 segments, and postfix expression arrays. State is parsed once for each transition, updates go to an overlay, and the new state is written once by copying unchanged spans.

Measured on one machine (i9-13900K, .NET 10, synthetic 1 KiB state, two runs):

| Work | Generated C# delegates | Tree over `JsonElement` | Flat plan |
| --- | --- | --- | --- |
| One guard | 3.2 µs, 4,544 B | 52 ns, 32 B | 37 ns, 0 B |
| One field update | 5.1 µs, 6,664 B | 3.7 µs, 7,536 B | 23 ns, 0 B, then one write of 41 ns |
| Transition with six pure nodes | 25 to 31 µs, 36 KB | 12 µs, 25 KB | 0.2 µs, 2.1 KB |

The flat plan keeps what revision 8 wanted from bytecode: no string hashing, no dictionary lookup and no allocation that grows with node count. It leaves out the part that cost time, which was scanning raw bytes again for each operation. There is no separate virtual machine and no later bytecode stage.

- A proposal is a pure function of its four arguments. Facts include an ordered source of identities and one `now`. The same input gives the same bytes on every run.
- `now` is the snapshot's database time for approvals, signals and timers. A job outcome has no snapshot read, so it records the host time. PostgreSQL decides deadlines in both cases. That `now` is a recorded logical instant for the plan (U-16). It never proves ownership: each kernel function samples its own clock under its locks. A delay that the planner computes, such as a retry delay, a sleep or a job timeout, is stored as a duration, and the kernel function adds it to its own clock sample. A deadline position of DR-3 returns an instant that comes from the state, because no position has a `now` input, and it is stored as that instant. A wrong host clock therefore moves no due time.
- The planner is synchronous. A host resolves the compiled program once, when a grant or snapshot arrives, and keeps it in the resident payload.
- Compiled programs are cached by tenant, digest and semantics version, with one compile for concurrent misses and byte limits for the host and the tenant.

**Limits.** The limits are evaluated expression nodes and bytes read and written. Starting values, confirmed by measurement before the contract freezes: 16,384 nodes and 4 MiB for each transition, depth 32, 256 KiB of state, 32 fork arms. Publication computes the worst case of each pure path and rejects a program over the limit. A loop whose body crosses a durable boundary has no iteration cap.

The expired-dispatch fold can join up to 64 pure paths in one transition, and each hop is charged to the same limit. Before a hop that does not fit, the planner commits the current cursor with a due wake. The fold never causes a limit failure.

**Measured limits (task 2.7).** The starting values stay. `PortableLimits` in `src/Bifrost/Services/Compilation/PortableCostModel.cs` holds them once, and publication and the evaluator both read them. A limit at publication is `BF131` with the JSON pointer of the position, or of the place where the transition starts.

| Limit | Value | Publication | Run time |
| --- | --- | --- | --- |
| Nodes in one transition | 16,384 | The size of each program in operations, which equals what the evaluator compiles, and one node for each visit of the walk. A loop runs at most its maximum, from zero | `PortableBudget` charges the size of each program that runs and each visit |
| Bytes in one transition | 4 MiB | An upper bound of what the evaluator writes and joins, linear in the state size. It counts the copies of the state at the end of each segment of 256 nodes, when 64 changed members fill the list, and when an expression reads an object above a changed member | Each frame stops before it writes past the bytes that are left |
| Nesting and path length | 32 | The type checker refuses a deeper expression or a longer path | The plan compiler refuses them too |
| State and other application inputs | 256 KiB | Each bound assumes inputs at this size | The one-pass check refuses a larger input at ingestion |
| Fork arms | 32 | A fork with more arms is refused | None needed |
| Hops of the expired-dispatch fold | 64 | Each hop has its own bound | `PortableBudget.Fits` with the bound of the next hop, before the hop starts |

Measured on one machine (i9-13900K, .NET 10, Release build):

- A loop of 1,800 iterations is 12,601 nodes, equal to its bound. One transition takes 254 µs.
- A walk of six steps that copy two strings of 125,000 characters writes 2,500,419 bytes. Its bound is 3,444,152 bytes. One transition takes 2.5 ms.
- Property test: 240 generated programs, run with a small state and with states of 256 KiB of long strings and of escaped control characters, and with up to 64 expired dispatches folded into one transition. Publication accepted 118 and refused 122. The 18,540 hops that ran stayed inside their bounds. The largest transition used 16,257 nodes and 2,282,975 bytes. The measured bytes were at most 0.304 of the bound.

The byte bound is safe but not tight. It counts each read of a member of the state at the full state size, so a walk that copies members of a large state several times is refused. The 14-step differential test of the evaluator has a bound of 21 MB for a state of 256 KiB, so it runs as two walks. A member whose schema fixes its size, such as an integer, a Boolean, a decimal, a duration or an instant, has a fixed bound, and setting it again does not grow the state. A string length or an enum of a schema bounds nothing yet, because the evaluator does not check them when it writes. A join merge reads `arms`, which is at most 32 inputs, but one element of `arms` is at most one input. So an `index` of the whole `arms` input, and a `member` read of that element, are bounded by one input and not by 32.

**Static rules (task 2.7).** The type checker types each position of DR-3 with the inputs and the result of its row, and refuses a fault with `BF105` at the position. Equality takes two values of one scalar type, and null only where the other side can be null. Order takes two integers, decimals, durations or instants. Addition takes two integers, two decimals, two durations, or an instant and a duration. Subtraction also takes two instants. Text joins only strings. A read is declared by the schema of its input, and it can be null when a member on the path is optional. An update sets only declared members. The two branches of a choice have one kind. For two objects the choice has the members of both, and a member is always present only when both branches have it. A schema id that the program does not pin is `BF104`. A run migration and a schema adapter are checked against the source program or the pinned schemas that the caller can read. Without that store the host that migrates or adapts must check them before it evaluates them.

**One pass at ingestion (task 2.7).** `PortableInputCheck` reads an input once. It refuses a size over the limit, a repeated member name, U+0000 in a value or a name, a number with an exponent, and a value that does not fit its pinned schema, with the kind of the fault and its JSON pointer. A string length counts Unicode scalar values, and a number with a zero fraction is an integer, as JSON Schema and Zod read them.

### DR-5: A failed decision is a durable fact

A deterministic failure returns the same answer on each retry. It must never discard a committed external result, and it must never cause another attempt.

| Cause | Input | Run |
| --- | --- | --- |
| A signal payload does not fit the pinned schema, and no adapter applies | Refused at delivery, or discarded with a receipt if it was buffered | Keeps waiting |
| A job result does not fit | Stored as evidence | Final failed outcome. The authored retry does not run. `ReviewRequired` if an effect permit is open |
| A limit, an overflow, or a fault of the program | Stored, not consumed | `ReviewRequired`, with program digest, node key, limit and input identity. The slot is released in the same commit |
| A fault before a run exists: start, schedule input, selector | A start stores nothing. A schedule occurrence is settled as failed | No run. The schedule continues |

When a failure enters review, the run uses the existing `ReviewRequired` status with a reason. Signals continue to buffer during review.

An operator has two ways out, on both hosts:

- **Migrate.** The run moves to another program with a new generation, a target node and an adapter from the old state schema. The host evaluates the adapter. A failure leaves the run unchanged.
- **Abandon.** The run becomes `Cancelled` under the generation fence. Abandon closes its visit and queue row, records the actor and reason, and refuses while an effect permit is open. A child or fork arm releases its parent in the same commit.

`resume` and `restart` across programs ask a worker for the next state, so they refuse a portable run.

**Open after PR 3.** `migrate_run_v1` and `abandon_run_v1` exist, but no host verb calls them yet, and the embedded host has no resolution of a kernel run in `ReviewRequired`. So a decision failure that PR 3 moves to review has no recovery path on the embedded host (U-12). Task 4.4 closes this before any release: the restart case of (`OperatorHold`, embedded), which `RecoveryCases` defers to 4.4, must pass then.

**Open after PR 3.** The planner gives the deadline function the instant of the host clock as the recorded instant of the outcome. A deadline that the function derives from that instant reaches `hand_off_v2` and `hand_off_cross_pool_v1` as an absolute value, so a wrong host clock moves it. The fix is a recorded instant that comes from the database: the clock sample of the last call of the kernel plus the monotonic time since then. Sending a duration instead would move a deadline that the author wrote as an absolute instant. Task 4.1 closes this with a skew case for the hand-off and cross-pool paths.

### DR-6: C# lowering extends the checker that exists

`CheckedInlineExpression` already parses and checks a subset of C# lambdas. Portable lowering is a second back end over that tree, next to the one that renders C#.

- Named static methods with an expression body lower too. In the samples, 62 of 70 bindings are named methods.
- The front end accepts more forms: instant arithmetic and comparison, string interpolation, `Length` and indexing. Each form also gets its C# rendering, because it becomes legal in legacy bindings.
- `BF114` stays for constructs that no inline binding allows. One new `AGWF` id covers legal C# that is not portable, with the exact span.
- The generator requires an explicit `checked` expression for arithmetic, so the two paths cannot differ in silence.
- JSON names, nullability, number form and enum form come from the catalog's declared profile. The host compares it with its registered serializer at startup and fails on a difference.
- Golden documents pin the lowered output. A change in that output makes a new digest, so it is a release note.

### DR-7: Waits commit through one batched protocol

Every wait on both hosts, for portable and legacy programs, uses the same three operations. The functions that they replace are removed from the unreleased migrations, so they never ship.

| Operation | Contract |
| --- | --- |
| `read_workflow_snapshots_v1` | One statement for an array of runs, no row locks. Returns run key, generation, revision, status, node, origin, pinned digest, newest checkpoint, visit, next eligible signal and database time. Program bytes come once for each distinct digest that the host does not hold. For a run that waits on a child link or barrier, it also returns each settled child or arm: index, outcome, and the state of its final checkpoint. For a child set it also returns the members that still run, and tells which members can win. For a parent that waits for children, a join or a rollback, it returns the ledger entries. The byte limit of the batch covers all of it |
| `register_wait_v1` | Commits the wait, its visit and its timer together, and releases capacity. If an eligible signal is buffered, it also stages a run-ready wake |
| `apply_wait_inputs_v1` | Takes typed arrays, up to 128 runs and a byte limit. Returns one result for each item. Serves approvals, signals, timers and parent wakes |

A signal is sent first without a proposal, because the host does not know if the run waits.

**Results.** A closed type with a required match (U-19). `Applied`, `Duplicate`, `DecidedNotAdvanced`, `Buffered`, `WaitingForDecision`, `Stale`, `Busy`, `Conflict`, `Forbidden`, `NotFound`, `Superseded`, `Terminal`, `Expired`, `NotDue`, `Invalid`. `Stale`, `WaitingForDecision` and `DecidedNotAdvanced` carry a fresh snapshot. When the run still waits and an eligible signal is buffered, `Applied` and `register_wait_v1` return that signal with the new revision and database time. The host already holds the new state, so it decides and applies with no claim and no read. The run-ready row stays as the wake after a crash.

**Rules**

1. An item never changes the result of another item. Payloads are checked one by one on the host and with `pg_input_is_valid` in SQL. If a batch still fails, the lane runs its items singly. Receipts make that safe.
2. An input waits only for its own run. A locked run or generation row returns `Busy`. The item goes into the next flush with the same proposal, with no new read and no new decision. That is not a lost race. After 50 ms, a starting value, rule 10 applies.
3. One held run never stops a shared lane. The slot and hand-off functions also lock their runs with `SKIP LOCKED` and return `Busy` for a locked one, and the other items commit. The lane keeps that outcome, with its result and its lease renewal, in a separate retry queue with backoff. It does not go into a shared batch again, and it is never reported as a failed step. An outcome in that queue is not yet committed. If the host stops, the lease expires and the attempt is reclaimed, as after any crash before a commit.
4. Locks are taken by phase over the whole batch: generation rows by `(tenant, scope)`, then runs by run key, then visits, then signals. Order uses `COLLATE "C"`. Runs use `FOR NO KEY UPDATE`. The apply function takes generation rows and runs with `SKIP LOCKED`. A later statement tells a locked row from a missing one, and it runs only when an item is missing.
5. A lock and the read that depends on it are separate statements. A function that checks a lease or a deadline samples `clock_timestamp()` once, after its locks. An expiry equal to that sample is stale, and a new expiry derives from the same sample. No kernel function takes the current time from its caller.
6. A duplicate means that the decision is recorded and the run has left that visit. A recorded decision with a run that still waits returns `DecidedNotAdvanced`, with the saved outcome, decision id, actor and time. The host evaluates that outcome and calls again with the saved decision id. The function then skips the deadline test and applies it.
7. A signal with no matching active visit is `Buffered`, never `Stale`.
8. No committed state has a pending signal visit and an eligible unconsumed signal without a durable wake.
9. Each wait input declares its replay policy (U-17). A signal to a portable run is content-checked. Its identity is run, name and delivery id on both hosts, and its fingerprint covers name and payload. The same identity with other content is `Conflict`. The generation that an embedded caller names is an expected claim, not part of the identity, so a retransmission after a new generation is still a `Duplicate`. An approval is identified by its visit and decision id, and a different outcome for a decided approval is `Conflict`. A start keeps the policy that it has today, and its server body states that policy. Legacy runs keep their present ids.
10. After three lost races, the host asks the function to store the signal. Under the run lock, it stores the signal and stages the wake in the same commit. If the run stays locked, nothing is stored and the caller gets a retryable `Busy`. A signal is never acknowledged before one of these commits.

**Direct admission.** When the host holds a reserved slot, the apply function can grant the successor's lease in the same commit, as a sleep wake does today. Approvals and signals gain this. Without a reserved slot it only enqueues. A call in a caller-owned transaction never passes a reserved slot, so it never locks a pool or a tenant counter. Its run is claimed after the caller commits.

**The queue row.** `workflow_queue` is unique for each run and means "look at this run". The visit owns the deadline. The signal, child link or barrier owns the input. A wait function recomputes the row as the earlier of input ready and deadline, and writes it only when it changes. Retry, sleep and dispatch rows own their wake time, so buffering a signal never changes them. A run-ready row (kind 6) is stored as due now, and the existing due-wait claim serves it. Start admission reads due rows too, under the pool lock. Migration 4 therefore splits the due index: one partial index for kinds 0, 1 and 3, which admission and the queued claim read, and one for kinds 2, 4, 5 and 6.

**Lock order:** history and child-order advisory locks, generation, runs by key, visit, signal, child link or barrier, queue, slot, intent, pool, tenant count. Two exceptions: `SKIP LOCKED` claims, and admission that locks pool rows first, in `COLLATE "C"` order. A function that holds a pool row never waits for a generation, run, visit or signal row. It skips a locked one and returns `Busy` for that item. An operator verb (pause, resume, restart, work stop) takes the generation row and then the run row in its first exchange, and raises the generation on the row that it holds. A fence never moves the generation row alone: it also retires the open intents of the older generations or changes the run row in the same transaction, so a carrier write that waited for its run sees the fence on the newest intent or run row.

**Caller-owned transactions.** The decision holds no lock that this call took. Locks last until the caller commits. Savepoint, apply and release go out as one `NpgsqlBatch`. `40P01` returns to the caller as "retry the transaction". This mode is outside the zero-lock and zero-deadlock gates and has its own tests.

### DR-8: One transition locks at most one existing run

A transition can insert new child and arm runs in the same commit.

| Successor | Same commit | After the commit |
| --- | --- | --- |
| Dispatch in the same pool | State, lease rotation | None |
| Dispatch in another pool | State, slot release, and a direct lease if the target has room and the host reserved a slot. Otherwise a queue row | None, or the target pool claims |
| Dispatch in a pool that needs a carrier: supervised, isolated, quota, fairness, relaxed, batch | State, slot release, allocator intent row. Never a queue row, because the queued claim skips such pools | The allocator grants the carrier lease |
| Retry delay | State, slot release, queue row | Claim when due |
| Sleep, signal or approval wait | State, visit, timer, slot release | None |
| Child start, fork start | State, link or barrier, new runs and their queue rows | Pools claim the runs |
| Child or arm settles | Own terminal state, its outcome on the link or barrier, parent wake if it is the last | Parent advances as its own transition |
| Compensable job succeeds | State, ledger entry on the run that did the job, under the same lease check | A join or rollback merges arm entries by recorded time, arm index and step |
| Rollback step | Ledger entry, state, next dispatch | None |
| End | Terminal state, slot release | None |
| End with a message | Terminal state, projected payload in `workflow_emission_receipt` | Relay to the configured emitter at least once, with one stable message identity that the receiver deduplicates on. After an ambiguous acknowledgement the relay sends again with the same identity |

- No binding or expression runs while a kernel transaction is open.
- A barrier counts each batch once: arms that settle together are grouped before the count changes. Each arm writes one small outcome row. Its state stays in its own final checkpoint and is not copied.
- The same rules apply on both hosts, through the same functions.
- History is derived from checkpoint, visit, link and receipt rows. It adds no write and does not load state.

**Composition decisions (task 3.6).** Four forms that the table does not state. Each keeps one transaction for each transition, runs no binding while a kernel transaction is open, and adds no exchange to a path that DR-15 counts.

- **(a) A child set with a limit.** A child set is one open wait, and its members are the links that carry its wait id and are not consumed. The refill is one `start_children_v1` call on the waiting parent: the claim is the expected revision with no lease, and the input is one settled member that can win. The same commit writes the folded state, marks that member consumed, resolves the old wait row, moves the open members to the new wait id and revision, starts the new members (which can be none), and computes the queue row again. The snapshot returns the open members that still run, so the planner reads the owned keys from that one snapshot. The kernel stores no draining state, because no kernel route sets one. The unused form of `apply_wait_inputs_v1` that consumed a child with no new state is removed.
- **(b) A child or arm whose first position is not a dispatch.** The parent plans that position and inserts the run there with no staged dispatch and with its start queue row. A child that ends at entry is inserted with no node and with its input. The pool that claims the start row plans the position under the lease and commits it as the first transition of that run: `register_wait_v1`, `start_children_v1`, or the end with its settlement. The same path recovers a granted run that rests at a position that is not a dispatch. The transition of the parent still locks one existing run, and a child that starts at a dispatch costs the same as before.
- **(c) An arm that ends at entry.** Such an arm is not a run, and the barrier counts only the arms that are runs. The join plans that arm again from the state of the fork checkpoint, with the same pure walk (DR-4), and merges it by arm index with the settled arms of the same snapshot. Its terminal message, if its end emits one, is a side record of the fork start. A fork whose arms all end at entry starts no run: the planner folds through the join in the same transition.
- **(d) A failed arm.** The barrier has no quiescing step. An arm that fails writes its outcome and `failed_reason`, and the parent wakes only when the last arm settles, as the table says. The join wake reads the arms and the ledger entries in one snapshot. When an arm failed, or a rollback waits for the fork, and an entry is not rolled back, the planner proposes the rollback in place of the merge. The same rule holds for a child that failed: the snapshot of a parent that waits for children has its ledger entries too.
- **(e) A rollback step.** The host plans each step with no transaction open: it reads the pending ledger entries of the run and of its fork arms with no lock, or takes them from the snapshot of a parent wake, runs the synchronous compensations on the state, and stops at the first compensation that is a dispatch. One call of `commit_transition_v1` commits the step: the state, the next dispatch or the end, the marks of the compensated entries (side record kind 6), and the rollback row. The claim is the step lease of the failed step or of the compensation, or for a parent wake and an operator rollback the expected revision with no lease; a parent wake also closes its child link or barrier in that commit. A live lease of another owner gives `Busy`, and an expired one gives back its slot in the commit. The same function commits the first transition of a start that the host seeded at revision 0 and the continuation of an overdue start, so no route evaluates under a lock. A work stop uses it too: the host reads the run with no lock, plans the `Cancelled` continuation and the terminal message with no transaction open, and sends one call in the transaction of the operator. Its claim is the expected revision and the active work. It takes the generation row for update, records the stop and the operator event, and raises the generation when the run ends. A continuation that is not a dispatch rests at its node, as in (b). A run that moved between the read and the call gives `Stale`, and the host plans again from a new read.
- **(f) A lost lease.** A host finds a lease that another host lost through its one timed read of the pool: the read also returns the earliest expiry of a lease of another host, and the pool timer is armed for it. The sweep of that timer takes back the expired leases. A host with an in-process step pump already sweeps them on its idle ticks. An idle host that has not read the pool since the lease was granted finds it at its next timed read, its next peer wake or its next start: no new poll.

### DR-9: Programs are published, pinned and never deleted

| Table | Key | Content |
| --- | --- | --- |
| `portable_program` | `(tenant, graph_digest)` | Exact bytes, format and semantics version, publisher, time, retired flag, proof status. A check requires that the key equals the hash of the bytes |
| `portable_program_pointer` | `(tenant, service_schema, service_key)` | Active digest and activation id, changed by compare-and-set |
| `portable_workflow_owner` | `(tenant, workflow_name)` | The one service that can use the name |
| `portable_schema_adapter` | `(tenant, source_digest, target_digest)` | Adapter expression. The receipt records the adapter that was used |

- Activation moves the whole service, because a program is a service.
- The owner table exists because a run's key has no service in it. Compiled services take part. Ownership is checked at publication and registration, not at each start. A start that finds a run of another service returns a conflict, never that run.
- A run pins with the existing `graph_digest` and `deployment_id` columns and one new `smallint` format column on `workflow_run`. That column has no index, check, foreign key or trigger.
- The runtime never deletes a program. Retiring one stops new starts. Deletion needs a design for run retention.
- One resolver (tenant and activation to compiled program) serves compiled and published programs on both hosts. A warm lookup is synchronous and allocates nothing. A pinned run never falls back to the current activation.
- Format 4 documents never enter `deployment.manifest`.
- Publication has its own type and access policy. Publish and activate fail closed when no policy is set. Each tenant has limits on publication rate and stored bytes.
- Ontology action references without build-time proof are recorded as unproved, and the publish response says so.

### DR-10: One storage model and one cutover

**One storage model.** Every workflow run is a kernel run. `UseWorkflowKernel`, the workflow part of the document path and `coordinator_record` are deleted. Supervised, isolated, quota, fairness and batch pools enter through the kernel's carrier lease, which the server already uses. Hosts with a recovery session run the kernel too. The managed gate checks its epoch in the same call and adds no exchange. The independent gate keeps its permits on another cluster, so it takes one permit for each batch, stages one receipt in the batch's transaction and confirms after the commit. It has its own stated budget, outside the counts of DR-15. A host or graph that cannot run fails at startup or publication with a stable diagnostic.

**One cutover.** An unknown schema shape is refused at startup, and there is no down migration, so 4.1.0 and 4.2.0 hosts cannot share a database.

1. Stop every 4.1.0 host. A host that is left running can still fail an overdue run that it does not know (B-3), and its inline commits still work.
2. Take a verified backup. It is the only way back.
3. Run the migration. It refuses while another Bifrost session is connected.
4. Start the 4.2.0 hosts.

- A server start does not upgrade a populated older store by itself. Today one new replica would migrate the schema under running 4.1.0 replicas.
- Released function names whose contract changes are dropped, not replaced: start and finish, hand-off, queued claim and expired claim. A forgotten 4.1.0 host then fails those calls.
- A host that cannot resolve a program never writes a business outcome for that run.
- Claim functions do not filter by format. Every host that can open the database knows every format in it.

**Runs in the kernel tables continue.** 4.1.0 server runs, and the embedded runs that 4.1.0 already ran on the kernel, are rows in `bifrost_server`. They stay in place. Their graph digests and activation identities still resolve, and the new format column has a default for them.

A 4.1.0 server wrote `Waiting` for any next node without a dispatch, with no visit and no wake time. The new protocol needs a visit for each wait. One adoption step, at the first 4.2.0 start, handles each such run:

- A signal or approval wait gets a visit. Its deadline counts from the run's `updated_at`, the time of the transition into the wait, so the authored timeout does not restart. A buffered signal wakes the run.
- A sleep gets its duration from the pinned worker and counts from the same time.
- If that worker is not available, or the node is one that the server cannot run for a legacy graph, the run moves to `ReviewRequired` with a reason.

Adoption is idempotent and can resume after an interruption. Each run is adopted in its own transaction, and its visit or its review reason is the marker. A run that is not yet adopted has no recovery binding (U-12), so the server starts no run and applies no input until adoption ends. Worker registration and discovery stay open, because adoption asks a pinned worker for a sleep duration. It is not a standing scan.

**Runs in Marten documents do not continue.** This is an accepted breaking change, because the product has no production deployment yet.

- The migration does not read the document tables and leaves them in place.
- There is no drain gate and no converter.
- The changelog has a "Breaking:" entry, and the consumer notice says to finish or cancel those runs on 4.1.0 first.

**Migrations.** Workflow migrations 1 to 3 are released and frozen. Migrations 4 to 7 are in no tag, so they are edited in place, and one new migration, 8, holds everything else. Stack 639 adds no workflow migration. If a tag does contain migrations 4 to 7 when the work starts, they are not edited. Their changes go into migration 8, as new function versions that drop the old ones.

### DR-11: Route by job contract

- A worker advertises job key, version, and request and result schema ids with digests. This is one optional field in the existing discovery manifest, with the capability token `portable-jobs.v1`. With that token, a worker can register without a service document.
- Pool, recovery policy and tenant never come from the worker. The program states the first two, and the authenticated call states the third.
- Deployment rows stay the one source. One per-tenant epoch covers deployments, programs, pointers, owners and adapters. It changes in the same transaction as each write.
- A change on one replica is used by another at its first request after the notification arrives, or within 100 ms without a listener. The database checks protect correctness in the gap. Unknown keys have a bounded negative cache.
- The router picks a deployment that is not draining and matches the pinned contract exactly, records it on the attempt, and never uses the default handler address. A replica set is one address behind a load balancer.
- A worker is safe to retire only when each job that an unfinished program can still reach has another deployment.
- Worker and dispatcher roles bind to job, pool and schema contracts. Only the coordinator binds to the program digest. A change to a guard therefore needs no new worker build.
- One stored deployment that does not compile is quarantined and reported. The server still starts.

### DR-12: The managed host is complete

- The server plans portable runs in process, through `Bifrost.Durable`, with the shared planner and the shared composition functions. All 11 primitives work. A portable run makes no `bindings:evaluate` call, and any entry node starts without a worker call.
- Every portable outcome, including failures, goes from resident state to one lane call.
- The server serves several pools. Each has its own dispatcher, lanes, limits and timed waits. Publication rejects a pool that the host does not serve.
- The server refuses `precomputedStart`. On a portable run it discards a worker's continuation, keeps the result, counts the event and logs the deployment, so a wrongly built worker is visible. Workers receive the projected input and return the result. State does not cross the wire.
- Server catalogs that are not portable keep worker-supplied continuations and batched binding evaluation, because the server has no delegates for them. Both kinds of program produce a proposal, and everything after that is one path. A legacy graph that needs fork, subworkflow, compensation or emission on the server is refused at registration. Today it would stop in `Waiting`.
- An authenticated approval route is added. Actor and grants come from the principal, and the tenant check is part of the route.
- Publish, activate, start, signal, approve, register and operate each have a policy.

**Transport.** Worker addresses must match an operator's allowlist, checked when a connection opens, and redirects are off. A server without mutual TLS must name its one tenant and refuses every other tenant. Mutual TLS is the fast secured path, because it works with step sessions. HMAC signs whole bodies, so it cannot sign an open stream. It gets key ids for rotation. The tenant of a callback comes from the authenticated connection: the mutual TLS identity or the HMAC key id. The lease token is one claim that the store checks together with tenant, invocation, generation and work (U-10). It is never the boundary alone.

### DR-13: The TypeScript SDK is its own package

`@lvlup-sw/bifrost-contracts` is a data package that consumers pin for its schemas. A client and an HTTP/2 worker are runtime code with their own defects and API. In one package, each SDK fix would publish a new contracts version, and the contracts gate ties a version to an unchanged schema.

- The SDK is `@lvlup-sw/bifrost`: authoring, client and publisher, worker. Apache-2.0. Node 22 and 24.
- It ships in the product release train with the product's version, so SDK 4.2.0 talks to server 4.2.0. `LevelUp.Bifrost.Client` and `LevelUp.Bifrost.Server.Sdk` already ship this way under the same licence. No third release train is added.
- It depends on an exact version of `@lvlup-sw/bifrost-contracts` for all types and validators, and writes none by hand. The contracts release comes first, as it does today.
- Its source is in `contracts/sdk/`, with its own `package.json` and lockfile. The CI triggers for `contracts/**` already select the steps that test it, so the pipeline file does not change. It can move to a top-level folder later with one pipeline change.
- The server's start, signal, approval, memo, deployment and program bodies move to TypeSpec, because today they are hand-written twice in C#.
- The builder uses the domain words of the C# catalog (`defineWorkflow`, step, dispatch, approval). It never uses node, edge or graph (U-4).
- The worker uses the existing handler protocol over `node:http2`: discovery, execute, memo, effects and reusable step sessions. It does not advertise binding evaluation or metered execution.
- JavaScript drops duplicate keys when it parses, so the canonicalizer scans the source text for them.

### DR-14: Record the decisions that this reverses

Two accepted records exclude a user-facing expression language: the [state-ownership design](2026-12-09-bifrost-state-ownership.md) and the [server-mode decision record](../adrs/2026-12-09-u1-server-mode-and-continuation-fusion.md). [`kernel-v1.md`](../architecture/kernel-v1.md) also says not to add a parallel vocabulary.

A new decision record gives the reason: pure decisions must survive without the author's process. It limits worker-supplied continuations to catalogs that are not portable, opens phase 4 of #395, and states why the action predicate language is not reused (it reads ontology properties, not JSON paths). It also corrects the claim that the server already runs through `DurableCoordinator`. The older records link to it.

### DR-15: Keep or improve every optimization

**Rules on the hot path.** Each row names a mechanism that exists today and what this design must not do to it.

| Mechanism | Today | Rule | Result |
| --- | --- | --- | --- |
| Group-commit lanes, 128 runs | 0.1805 statements for each embedded run, limit 0.20 | A same-pool step or finish is one lane call and nothing else. No query for owner, pointer, retirement or epoch at a start | Kept |
| One-exchange hand-off with lease rotation | 1 exchange | The hot statement keeps its plan shape. Only its lock clause gains `SKIP LOCKED`. A ledger entry is a second statement that runs only when the batch has one | Kept |
| Finish and start in one call | 44 parameters, one of them unread | The unread one is removed. Settlement and ledger work runs before the pool lock | Kept |
| Lane pacing and low-depth bypass | Three locks in each depth test | One atomic depth counter for all four lanes | Improved |
| Approvals and signals | 6 and 8 exchanges embedded, at least 5 and 13 on the server | Reads and writes are both batched | Improved to 2 |
| Cross-pool hand-off with direct admission | 3 exchanges, not batched | One batched function that still grants the lease when the target has room | Improved to 1 |
| Direct lease on a sleep wake | Granted in the same commit | The apply function keeps it and extends it to approvals and signals | Improved |
| HOT updates and compact rows | HOT ratio at least 0.99. 4,526 WAL bytes for each embedded run, 4,249 on the server | One `smallint` on the run. No new column on the checkpoint | Kept |
| Carrier elision | No allocator row for a fused run | In a plain pool, a run never uses the allocator for a successor, also after an approval, a signal or a failure. A pool that needs a carrier writes one row | Kept, and extended to failures |
| Resident payload and parsed state | A hand-off reads and parses nothing | Parsed state, overlay, counters and the compiled plan stay in a host-only field, apart from any wire type | Kept |
| Index-pinned and generic plans | Pinned for batch functions | Each new function pins its planner settings and probes by key | Kept |
| Wake elision and one timer | An idle host is quiet | Relay and parent work use the existing counters and timer. No new poll | Kept |
| Reusable HTTP/2 step sessions | One stream for each run | Portable steps use the reusable session. A stream goes back to its pool when a run changes deployment | Kept |
| Worker continuation in the commit | One exchange for each step | In-process planning keeps one exchange and removes state from both directions | Improved |
| Zero-call start | Only for a dispatch entry with simple input | Any entry node | Improved |
| Evaluation | 36 KB and about 25 µs for six pure nodes | 2 KB and about 0.2 µs | Improved |
| Fork settlement | Each arm rewrites all arm states | One small row for each arm | Improved |
| Result checks | Several passes over each result | One pass for duplicates, schema, `NUL`, exponents and size | Improved |

Items from #616 that rewrite the same lines are included: the depth counter, the flat plan on the table of #632, the single validation pass, and the smaller portable frames. Its other items stay out, because they change lines that this work does not touch.

**Count gates** run inside existing test projects, with no new CI step:

| Operation | PostgreSQL round trips |
| --- | --- |
| Pure nodes | 0 |
| Three-step same-pool run | 4 lane calls, no snapshot read, no allocator row |
| Compensable job | 1, or 2 with an external evidence provider |
| Cross-pool step | 1 with room, 1 and a claim without |
| Enter a wait, buffer an early signal | 1 |
| Approval or waiting signal | 2, warm or cold |
| After one lost race | 3 |
| Child or last arm settles | 1, then 2 for the parent |
| Each further buffered signal in a chain | 1 more |

Also gated by count: at most 0.20 statements and 4,750 WAL bytes for each embedded run, and 5,400 WAL bytes for each server run. A portable run may differ from a legacy one by 2%. Allocation is equal for 1, 6 and 100 pure nodes. A hand-off parses no state. A portable three-step run opens one stream. An idle host sends no more statements than v4.1.0 does. One tenant's open transaction does not delay another tenant. With 10,000 run-ready and overdue timer rows in a pool, start admission reads the same number of buffers as with none.

**Timed gates** run once, on one T2 VM, before the tag, with the paired harness in `verification/benchmarks/postgres-dispatch/`. The arms are the v4.1.0 packages, `main` before this stack, v4.2.0 legacy and v4.2.0 portable. Each must keep 97% of throughput, with at most 10% more p99 latency and CPU. If the variation is above half the limit, the result is "no signal" and needs more rounds. The old gate, a ratio against `UseWorkflowKernel = false`, ends with that switch.

**Acceptance.** The mixed-language invoice test runs in `tests/Bifrost.Server.Tests`, which CI executes. `tests/Bifrost.Scenarios` is in no CI lane. The test fails, and does not skip, when Node is missing.

### DR-16: The convention is registered and applied

- U-10 to U-19 enter the invariant catalog in v4.2.0, each with its owner, its three answers and its enforcement scope. The prose files, the index, `.exarchos/invariants.md` and the deterministic checks change together.
- U-1's text names one planner and the kernel protocol as the one durable route, once the document path is gone.
- Each boundary that v4.2.0 does not convert is a recorded exception that expires at v4.3.0. A test discovers every project that references Npgsql. It fails on a project that is neither converted nor listed, on a stale owner, on a project without the analyzer, on an exception that grew, and on one past its release.
- Each requirement in this part answers the three questions. The table after DR-19 holds the answers.

### DR-17: A stale lease never authorizes a write

The six writes B-12 to B-14 are closed first, before any other change to those files, with no change to a public signature or to the schema.

- Each write follows the ownership protocol of U-10: lock, then sample `clock_timestamp()` once, then decide. An expiry equal to the sample is stale.
- A stale result changes nothing: no journal entry, counter, cursor, memo, attempt or wake.
- Each write has the lock-wait control. One session holds the row lock. The write starts in a second session while the lease is live. The test sees the block through `pg_blocking_pids` and releases after database time passes the expiry. The present SQL must fail this control.
- The broken control is exact: the present SQL passes every earlier check, blocks on the intended lock, and then fails the test because it writes after expiry.
- Each write also has a live lease, a lease that is expired at entry, a replaced owner, and a wrong scope or revision. The ordinary direct rotation and parking controls run beside the carrier cases.
- Each case starts from the public entry point and the real storage representation, on installed migrations, under the workload role. It checks the returned outcome and the stored rows: counters, attempts, cursors, memos and any escaped delivery.
- A stale write returns its own stale result. A memo write returns `StaleLease` and inserts nothing. A stale result is never turned into a retry, a timeout or an authorization error.
- The carrier and memo owners come under BFI001 with the workflow path. The agent session store is outside that path: it is a recorded exception to BFI001 until v4.3.0, and its lease cases are the compensating check.
- If no route reaches a write, a routing test shows that, and the write is removed.
- Every function that this design adds or changes, and that checks a lease, gets the same control (DR-7, DR-8).

### DR-18: The build rejects what it can recognize

- One internal analyzer project in `eng/` holds the `BFI` rules. Every product project loads it through shared build settings. No package contains it, and a failed load fails the build.
- `BFI` ids come from one catalog, and the duplicate check covers them with the `BF` and `AGWF` ids (U-5).
- A harness compiles one valid fixture and one invalid fixture for each active rule. An invalid fixture that builds is a failure.
- v4.2.0 activates five rules, each in the pull request that converts its boundary: BFI005 for the planner, the evaluator and the canonical codec; BFI001, BFI004, BFI007 and BFI009 for the kernel stores and then for the server.
- BFI001 in `Bifrost.Durable` names seven owner types: the kernel (`WorkflowKernel` and its carrier form), the kernel store with its wait inputs, the program registry, the terminal relay store, the deadline sweeper and the direct step service. Each other file that runs SQL is a recorded exception by name, with its type, its compensating check and its expiry: the document-path files at 4.2.0, and the files of the second stack (allocator, supervisor, recovery, schedules, effects, inspection and the other readers) at 4.3.0. A test fails a write to `workflow_run`, `workflow_queue` or `workflow_slot` from a file that declares no owner, and a write to `bifrost_allocation.intent` outside the owners and the four named writers of the second stack.
- Kernel commands take typed run, generation, lease and work identities. The 15 results of DR-7 and the decision failures of DR-5 are closed types with a required match.
- One declaration lists each durable position with its evidence, its discovery and its recovery action. The successor matrix of DR-8 is checked against it, and a position without a binding fails the build.
- The TypeScript SDK compiles with strict settings and handles each closed variant exhaustively.
- The analyzer's cost on clean and incremental builds is measured against the baseline.

### DR-19: Live facts have a conformance suite with a broken control

The workflow path has every case that the suites table of Part I marks for v4.2.0: the lease, transaction, workflow, recovery, admission and replay suites, and the marked cases of the scheduling, delivery, session and lifecycle suites. The workflow suite compares each host with a small independent expected model, and generated command histories record their seed. Each case names the defect that it detects, and a deliberately broken implementation fails it. The suites run inside the existing test projects and add no CI step. A required job fails when its database fixture is missing or when no case ran.

### How each requirement applies the convention

| Requirement | Construction | Compilation | Conformance |
| --- | --- | --- | --- |
| DR-1 | One TypeSpec source generates the schema, the C# records and the Zod validators. `kind` and `op` are closed | The codegen drift guard. A reflection test for every member. `BF102` | A valid and a wrong-type fixture for each position, in .NET, the generator and Node |
| DR-2 | One codec computes a digest, only from stored bytes. A table check ties the key to the hash. The digest rule has a version (U-17) | BFI001 for the program tables | RFC 8785 vectors in three runtimes. Bytes that do not match their key are refused |
| DR-3 | Expression kinds and operators are closed | The type checker rejects a wrong-type document with its id and path | Fixtures for each position. Equal results before and after a `jsonb` round trip |
| DR-4 | One pure planner. Time and identities arrive only as facts (U-16) | BFI005. An architecture test finds one graph walk | Golden traces replay unchanged. The same input gives the same bytes |
| DR-5 | A decision failure is a closed outcome that carries its evidence (U-12, U-19) | BFI009 | A reducer that always fails leaves one handler execution and a stored result |
| DR-6 | Lowering is a second back end over one checked tree | An `AGWF` id with the span for C# that is not portable. `checked` is required | Equal JSON through the C# binding and the evaluator. Golden documents |
| DR-7 | Three operations own every wait write. Claims are typed, and results are closed (U-10, U-13, U-19) | BFI001, BFI004, BFI007, BFI009 | The lock-wait control, batch isolation, forced interleavings, a restart at each registration boundary, and a state check for rule 8 |
| DR-8 | A closed successor matrix. No binding runs while a kernel transaction is open (U-11) | BFI007 checks each successor against its recovery binding | A crash between commit and relay. 32 arms join once |
| DR-9 | One resolver. A pointer changes only by compare-and-set | BFI001 for the registry tables | Two activations give one success and one conflict. A retired program refuses starts |
| DR-10 | One storage model | Removed members no longer compile. An architecture test finds no second path | A populated 4.1.0 store upgrades. Adoption gives each waiting run a visit, a wake time or a review reason, and survives an interruption. A fenced host commits nothing after its epoch moves |
| DR-11 | A route comes only from deployment rows and the pinned contract (U-15) | The manifest field is generated from TypeSpec | A digest mismatch fails. The default address is never used |
| DR-12 | The host keeps its own parsed state. A worker returns only an outcome | Server bodies are generated, with no hand-written twin | `precomputedStart` and a worker continuation change nothing. Transport tests |
| DR-13 | SDK types and validators are generated from the contracts | Strict TypeScript with exhaustive closed variants | The handler-protocol cases and the canonical-byte fixtures (U-15) |
| DR-14 | One record replaces the older passages | Not applicable | Not applicable: the property is static, and a link check covers it |
| DR-15 | Each mechanism stays inside its owner | Not applicable | Count gates in CI, and timed gates on matched hardware in ABBA order |
| DR-16 | The catalog is the one list of invariants and exceptions | Not applicable | The pairing test and the inventory test, each with a deliberately incomplete entry that fails it |
| DR-17 | Conditional writes that take the expected claim | BFI001 for the carrier and memo owners. The session store is a recorded exception until v4.3.0 | The lock-wait control fails on the present SQL, for the stated reason |
| DR-18 | Types and visibility first | One valid and one invalid fixture for each rule | Not applicable: the property is static |
| DR-19 | Cases are data with named defects | Not applicable | A broken implementation fails each case, and a job with no case fails |

## Invariants

| Invariant | Effect |
| --- | --- |
| U-1 | Strengthened. One planner and one storage model. No Marten or Wolverine in `Bifrost.Durable`, and no reference to the contracts project |
| U-2, U-3 | Not touched |
| U-4 | The TypeScript builder uses the domain vocabulary. New words go into `eng/api/workflow-vocabulary.yml` |
| U-5 | `AGWF` ids for C# source errors, from `AGWF054`. `BF` ids for errors in a program document. `BFI` ids for the internal analyzer, never shown to a consumer |
| U-6, U-7 | New types are sealed. Expressions return new state |
| U-8 | Programs name jobs, schemas and workflows by key, version and digest. No CLR type name appears |
| U-9 | Breaking changes follow the practice of #606 and #607: `*REMOVED*` baseline lines and a "Breaking:" changelog entry, with no `[Obsolete]` |
| U-10 to U-19 | New. Registered by DR-16, and met by the workflow path in this release. The table after DR-19 shows where |

## Alternatives

| Alternative | Decision |
| --- | --- |
| Bytecode VM over raw UTF-8 | Declined. The flat plan has its gains without the repeated scans |
| A tree evaluator first, a flat plan later | Declined. Update cost grows with node count, and the code would be written twice |
| Feature flags and a staged first release | Declined. The migration has no way back, so a flag protects little and doubles the test matrix |
| Keep the document path for special pools | Declined. It is a second planner, a second store and a second set of parity tests |
| Host-side normalization before hashing | Declined. Each SDK would have to copy the .NET normalizer exactly |
| `BEGIN ... EXCEPTION` for each batch item | Declined. 128 subtransactions exceed PostgreSQL's 64-entry cache for each backend |
| Format filters in claim functions | Declined. A host that does not know a format cannot open the database |
| The SDK as an export of the contracts package | Declined. It saves about 8 files of release wiring, but it ties runtime fixes to the contracts version |
| A converter or a drain gate for 4.1.0 document runs | Declined. The break is accepted |
| The convention as a separate, parallel effort | Declined. It rewrites the same kernel and server stores, and two records would govern one protocol |
| The whole convention, for every subsystem, in v4.2.0 | Declined. The other subsystems share no file with this work, so they go into a second stack |
| An analyzer rule for each restriction | Declined. A type, a private member or a required parameter comes first, and a rule covers only what those cannot |

## Risks

| Risk | Control |
| --- | --- |
| Deleting the document path removes the only route for supervised pools, quotas and recovery hosts | Those move to the kernel first, in the same pull request. The deletion is its last change |
| The contract freezes with a gap | `bifrost-contracts` 0.31.0 is published only after the position fixtures, the converted samples and the acceptance suite pass |
| One pull request holds all the SQL | It is the critical review of the release. Golden traces and the v4.1.0 arm are recorded before it starts |
| The planner extraction changes legacy behavior | Golden traces are captured from the old code first and must replay unchanged |
| Stack 639 adds behavior to the `DurableCoordinator` files that this work deletes | The move to the kernel covers that behavior first, and the file count is taken again after both stacks merge |
| A 4.1.0 sleep has no stored wake time | Adoption asks the pinned worker. Without it, the run goes to review, where an operator decides |
| The npm publisher is not ready at the release | The package stays private until it is. The NuGet release does not wait for it |
| An independent recovery gate adds latency to each batch | It has its own budget and its own benchmark arm |
| The analyzer slows every build | Clean and incremental build times are measured in the pull request that adds it and in each one that activates a rule |
| A rule reports a false positive | A minimal reproducer, a narrow correction and a positive fixture. Other rules stay on |
| The lock-wait control passes for the wrong reason | A case that times out before it blocks fails, and the present SQL must fail the control before the fix |
| Pull request 0, with the lease fixes, touches files that later pull requests change | It lands first and changes three product files. The later pull requests build on the fixed writes |
