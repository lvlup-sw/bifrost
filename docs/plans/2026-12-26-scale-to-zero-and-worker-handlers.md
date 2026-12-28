# Scale-to-zero hosting and typed Worker handlers

**Implementation plan · 26 December 2026 · Proposed**

Build a portable suspension protocol for Bifrost's .NET hosts. Ship Cloudflare Workers, Durable Objects and Containers as the first deployment target. A workflow waiting for a remote event should cost zero .NET container seconds between shutdown and wake. PostgreSQL remains authoritative for workflow state, time eligibility, ownership and effect decisions.

Use [Bifrost 50cdf2fa](https://github.com/lvlup-sw/bifrost/tree/50cdf2faafaa4b111e2a4f38c7112dc4e6c43584) as the initial comparison point. Re-pin the implementation base and rerun controls if main changes. The [delivery steward](https://github.com/lvlup-sw/.github/tree/595ebed4823beea116dc823509368e6fe38af143/infra/delivery) is the first consumer. Its deployment and activation are separate decisions.

## Decisions and scope

| Owner | Owns | Must stay outside |
| --- | --- | --- |
| Bifrost kernel and durable store | Workflow decisions, durable obligations, clock, leases, effects, recovery | Cloudflare types, platform credentials and alarm policy |
| .NET host | Reversible admission pause, tracked tasks, readiness, final drain | Provider APIs and independent workflow state |
| Portable controller protocol | Generation, pending ingress, wake requests, acknowledgement and restart decisions | Workflow payload interpretation and authorization of effects |
| Cloudflare adapter | Durable Object storage and alarm, private Worker bindings, scheduled probe, container lifecycle | Claims, workflow scheduling semantics and database writes |
| Handler SDK | Typed jobs, validation, cancellation and attempt callbacks | Workflow advancement and durable ownership |
| Steward | Webhook verification, PR policy, provider reconciliation, sandbox routing | Generic runtime policy |

Use the same kernel for embedded and server deployments. Keep the C# workflow and existing portable program semantics. Leave Quartz.NET available to resident scheduler hosts. Add no continuously running service. Require the portable tests to run without Cloudflare credentials, a Worker runtime or internet access.

**First acceptance case.** Commit a timed wait, kill the .NET process before it arms the alarm and lose the post-commit hint. Advance PostgreSQL past the deadline and let the independent probe start a fresh host. Observe one fenced continuation. Repeat with a late webhook, a duplicate alarm and an unavailable primary. The same trace must pass the model, local integration tests and isolated Cloudflare qualification.

**Delivery order.** Start with the baseline and protocol model. Prove the wake calculation and the shutdown handshake before wiring an actual stop. The handler transport can proceed after the protocol contract is fixed. Integrate both on Cloudflare, then qualify the steward on synthetic traffic. Each stage below ends in a decision about whether to ship the addition. See the [change sequence](#suggested-change-sequence) for dependencies.

## 1. Establish controls and an executable specification

1. Pin source, packages, database image, runtime versions, provider settings, workload seeds and prices. Capture a resident host running the same workflow and PostgreSQL schema. Capture today's steward separately as a product comparison. This separates savings from event-driven waits, host suspension and handler placement.
2. Add one deterministic test controller with a controllable clock, a replaceable alarm, crashable storage boundaries and an independent probe. It must inject dropped, delayed, duplicated and reordered operations. Run it against a real host process and PostgreSQL as well as a pure transition function.
3. Write the failure schedules and acceptance thresholds before tuning. Record every candidate's hypothesis, simplest viable alternative, cost, safety argument and removal criterion. Use the decision table in section 6.
4. Extend the existing [distributed workflow verification suite](https://github.com/lvlup-sw/bifrost/tree/50cdf2faafaa4b111e2a4f38c7112dc4e6c43584/verification/distributed-workflows). Keep the abstract model independent of provider names. Model PostgreSQL commit, hint publication, alarm persistence, acknowledgement and process exit as separate actions.

### Formal work required before enabling suspension

Add `Suspension.lean`, `Suspension.tla` and distinct safety and progress configurations under `verification/distributed-workflows/`. These are proposed files. Project existing `Kernel.Writes`, transaction outcomes, ownership and continuity predicates into the new model. Keep lifecycle generation, workflow revision, lease identity, recovery epoch and logical effect identity distinct.

Model committed obligations, time, accepted ingress, pending receipts, lifecycle phase, in-flight attempts, wake target, alarm delivery, probe availability and enablement. A crash loses all volatile state. A stale process may still send a callback. An alarm can disappear even after acknowledgement.

| Obligation | Lean result to establish | TLC scenario or deliberately broken control |
| --- | --- | --- |
| Coverage | Every committed successor has an immediate, timed, durable external or explicit operator path. A complete plan cannot omit an eligible item or return a later minimum. | Drop a null-ready row, ignore an old owner's lease or omit a carrier expiry. |
| Safe handoff | A planned exit requires a valid generation, a complete plan, no volatile obligation and a matching controller acknowledgement. Later work retains a path to restart. | Accept stale acknowledgement, overwrite an earlier alarm, admit after drain or lose ingress during stop. |
| Durable ingress | An accepted delivery remains pending or has a committed receipt. Replays preserve the logical operation. | Clear ingress before commit, lose the response or deliver a conflicting duplicate. |
| Authority and effects | Lifecycle actions preserve kernel state. A stale attempt cannot publish a result or obtain a new permit. An uncertain effect cannot be retried without reconciliation. | Rotate epoch during a callback, repeat a lost write, accept a stale head or grant a permit while disabled. |
| Progress | Derive a decreasing measure or bound in successful probe and service turns under stated assumptions. Preserve existing recovery service guarantees. | Lose every hint and the alarm after commit. Suppress the independent probe to produce a liveness counterexample. |

For TLC start with two hosts, two obligations, one slot, two generations and deadline boundaries before, equal and after database time. Explore overlapping controllers, a timer racing ingress, capacity release, rolling restart, controller eviction and a second crash during repair. Increase each bound separately and publish state counts, configurations and any exclusions. Require witnesses for successful sleep, zero pending timers, eventual restart, reconciliation and disabled operation. A malformed configuration or timeout never counts as a successful negative control.

Safety must hold without timing assumptions. For progress require a stable enabled interval, time advancement, eventual access to the primary, recurring successful probes, eventual startup, a valid recovery fence, available capacity and fair service. Continuously eligible work must eventually be claimed or visibly resolved. An operator hold or an external wait with no arriving signal has no autonomous completion guarantee. Do not infer a wall-clock bound from fair service.

Register imports and theorem roots in `ProofAudit.lean`. Extend `verify.py` compilation subsets, positive configurations, controls, witness and replay checks. Preserve the axiom allowlist and reject placeholders. Update the reproduction guide and `verification.sha256`. Keep the existing regression corpus intact.

**Exit.** Clean formal runs, a counterexample for each broken rule and an explicit mapping from every model action to a planned SQL, host or adapter operation. Record assumptions that still require provider tests.

## 2. Make all durable work discoverable from zero

Extend [WorkflowDurablePositions.cs](https://github.com/lvlup-sw/bifrost/blob/50cdf2faafaa4b111e2a4f38c7112dc4e6c43584/src/Bifrost.Durable/Workflow/WorkflowDurablePositions.cs) and its successor matrix. Add a wake binding to the existing BFI007 analysis and failure fixtures in `eng/Bifrost.Analyzers` and `tests/Bifrost.Analyzers.Tests`. Derive coverage checks from the catalog so a new position cannot silently disappear from a probe.

| Current position | Discovery from a fresh process |
| --- | --- |
| Queued | Eligible now, including null availability, or next retry. Account for capacity. |
| Executing | Expired claims or earliest lease expiry across all owners. |
| CarrierWork, CarriedStep | Grantable intent, admission deadline, supervised result, recovery or carrier expiry. |
| Sleeping | Due timer with its wake token. |
| AwaitingInput | Buffered input, authorized signal or approval ingress, optional deadline. |
| AwaitingParticipants | Child or arm obligations, ready barrier or outstanding outcome delivery. |
| OperatorHold | Durable operator action. Preserve any separate timed repair obligation. |
| RegistrationInterrupted | Ready registration and unapplied stored input. |
| DeliveryPending | Terminal receipt awaiting relay, next eligible attempt or expired relay lease. |

Audit every additional enabled service, including allocator messages, recovery sweepers, schedule cursors, pending occurrences, maintenance and optional adapters. Require a durable wake path or reject on-demand registration with a precise startup diagnostic. A silent unknown component blocks suspension.

- Implement one scoped wake read in `Bifrost.Schema` and `Bifrost.Durable`. Use an uncached primary snapshot, storage time, the claimant's eligibility rules and indexed existence or minimum queries. Keep the warm host's owner filter local. Never skip locked rows when establishing that work is absent. Recheck authority and time under the normal claim lock at execution.
- Combine prerequisites per item before taking the earliest actionable time. Include capacity release and admission expiry. Reject unbounded polling of a saturated pool. Cross-database deployments must cover every participating store or refuse suspension. Do not claim an atomic snapshot across stores.
- Use a closed outcome with exhaustive handling. `Ready` keeps the host active, `Scheduled` carries the next instant, `Idle` has only external paths or no work and `Unavailable` carries a failure reason. Keep database observation time and deployment scope on successful reads. Only a complete read can yield `Idle`. Eliminate the independent boolean and nullable-deadline proposal.
- Preserve transactional evidence. Each writer commits its obligation with its state, then hints after commit, including caller-owned transactions. If the writer dies, the independent probe still discovers the rows. Keep `IPoolWakeNotifier` advisory.
- For scheduled deployments, use bounded journal reconciliation and delivery on wake and while active. Share `WakeDueAsync` semantics with `Bifrost.Quartz`, including calendar, missed-fire and recovery fencing rules. Avoid a Quartz trigger per workflow.

**Exit.** Against disposable PostgreSQL, compare every outcome with an independent exhaustive scan and real claim attempts on equivalent fixture copies. Include exact expiry, rollback, lock waits, stale snapshots, disjoint tenants, recovery pauses and unrelated backlog. Require zero false idle decisions, zero late minima and no repeated boots on permanently blocked work.

## 3. Implement the host lifecycle and effect boundary

Use one lifecycle owner in `Bifrost.Durable/Hosting`. Integrate `EmbeddedWorkflowKernelService` and `ServerWorkflowRuntime`. Preserve one-way `DurableWorkerDrain` for final stop. Separate the reversible pause from irreversible cancellation.

1. Close new local claims under a generation, wait for tracked callbacks and flush committed work. If an in-memory attempt cannot be resumed safely, stay awake. Maintain lease renewal until the attempt settles or is durably relinquished.
2. Read the plan after quiescing. Cancel the candidate on new activity, stale generation, unavailable evidence or ready work. A short deadline may justify keeping the host warm.
3. Send the generation and plan to the controller. Persist the alarm decision and pending-ingress check atomically within the controller. A matching fresh plan may clear or postpone a target. Hints can only advance it. Reject obsolete replies. If the acknowledgement is lost, retry the same request identity or invalidate the candidate and resume. A database commit can still race this exchange, so retain independent repair.
4. On acknowledgement, revoke admissions, drain and stop. During irreversible shutdown durably record restart demand. Recheck on observed exit and after controller recovery. No callback may act on a replacement host.
5. On startup validate deployment identity, schema version, bindings and recovery fence before readiness. Bound recovery batches and preserve ordinary service. Run migrations at deploy time. No startup DDL.
6. Keep synchronous handlers tracked. Detach a long job only after recording a recoverable launch identity, completion path and timeout. Reconcile a lost launch acknowledgement before repeating it. Authorize each external write under the current attempt and epoch. Reuse a stable logical operation key. After ambiguity require provider idempotency, authoritative evidence of absence or review. An expired lease alone is insufficient.

**Exit.** Kill the real process at each boundary and replay captured traces. Require convergence on repeated stops, no leaked work, no stale commits, and no duplicate provider mutation in the controlled fault suite. Exercise backup restore and epoch rotation separately from ordinary restart.

**Clock tests.** Use the PostgreSQL sample to compute the delay supplied to the controller. Account for elapsed transit time and recheck the primary on every alarm. The provider clock only prompts a check. Inject early and late alarms, clock skew and expiry exactly at the storage sample. Expiry wins at equality. Use injected `TimeProvider` for local timeouts and recorded instants for replay.

## 4. Ship an idiomatic Fetch handler API

This work can start alongside section 2. Keep handler placement independent of suspension. A resident .NET host must be able to call a Worker, and a suspended deployment must work with only .NET handlers.

- Extract one listener-independent handler implementation from `contracts/sdk/src/worker.ts` and `transport.ts`. Separate Node and Fetch entry points with explicit package exports. Expose a typed handler factory returning a standard Fetch handler with `Request`, `Response`, streams and `AbortSignal`. Keep Cloudflare bindings at the adapter boundary. Fail the Worker bundle test if it includes Node listeners or client-only dependencies.
- Preserve discovery, typed job validation, bounded single-attempt execution, NDJSON framing, errors, memoization, cancellation and effect permit/observation callbacks. Require explicit capabilities for sessions, metering and callbacks. Fail registration on incompatibility. Use the existing TypeSpec and generated contracts for wire changes. Never silently downgrade a transport.
- Share the .NET client across the supervisor and `Bifrost.Server/ServerDeploymentRegistry.cs`. Select transport explicitly at registration. Replace the unconditional HTTP/2 discovery assumption. Use supported `HttpClient` and DI patterns. Keep deployment selection outside workflow authoring.
- Verify private routing, signed requests and authenticated callbacks bound to tenant, deployment, contract digest, attempt, expiry and body. Reject stale keys, cross-tenant requests, oversize payloads, partial streams and replays. Cancellation does not retract an already submitted write.
- Extend `contracts/sdk/test/fixtures/worker-protocol/cases.json` and server tests. Run the same cases against .NET, Node and workerd. Test the embedded host with no standalone server. Include lost callbacks, deadline races, key rotation, repeated memo reads, effect ambiguity and a handler killed after provider acceptance.

**API gate for every layer.** Apply [U-9 through U-19](https://github.com/lvlup-sw/bifrost/tree/50cdf2faafaa4b111e2a4f38c7112dc4e6c43584/docs/architecture/invariants) and the [API checklist](https://github.com/lvlup-sw/bifrost/blob/50cdf2faafaa4b111e2a4f38c7112dc4e6c43584/docs/architecture/api-review-checklist.md). Start from compiling C# and TypeScript consumers. Prefer internal implementation types. Add a public seam only where an actual host or adapter needs one. Use receiver-returning registration, validated options, async naming, cancellation last, immutable results and exhaustive cases. Use TypeScript inference and discriminated unions. Update compiled scenarios, both .NET target baselines, vocabulary where applicable, package tests, docs and changelog together. Remove replaced shapes and paths in the same change. No aliases, obsolete forwarding members, permanent experiment flags or second protocol implementation. Reject incompatible persisted versions explicitly. Never discard active workflow data to obtain a clean API break.

**Exit.** One contract corpus passes across all runtimes. Both host styles pass real signed round trips. Every claimed capability has a positive test and an incompatible-registration test.

## 5. Deliver Cloudflare first, then integrate the steward

Keep reusable Cloudflare code in a provider-specific TypeScript entry point with independent dependencies. Use the existing steward Worker as composition root. Run the same controller conformance suite against the deterministic implementation and the Cloudflare adapter.

1. Reuse the host Durable Object per deployment. Persist generation, pending deliveries, restart demand and one minimum alarm. Separate delivery-ID cleanup from container startup. Coalesce concurrent starts and verify application readiness. Check enablement on ingress, probes, alarms, startup, dispatch and effect issuance.
2. Accept a verified event only after durable bounded storage. Scope delivery keys by source and deployment and detect payload conflicts. Clear pending input only after a committed idempotent PostgreSQL receipt. Enforce retention, size and backlog limits. Reject overload before acknowledgement. Keep workflow history in PostgreSQL.
3. Replace unconditional keepalive with a deadline alarm and an independent scheduled Worker. The probe checks the primary and pending controller state, repairs missing future alarms and starts only for actionable demand. Use a dedicated execute-only database role, a fixed deployment scope, restricted function ownership, qualified names and a pinned search path. Disable query caching. Keep credentials out of handlers. Back off failed starts, persist retry demand and alert on missing probes or overdue work.
4. Route typed jobs through a private bridge and service bindings. Keep provider write authority separate. Start with a read-only CI lookup. Keep OCR and fixer sandboxes isolated. Verify callbacks can reach the live host during a synchronous request without deadlock. Test eviction, cold image pulls, finite alarm retries and network partitions in an isolated Cloudflare deployment.
5. In `lvlup-sw/.github/infra/delivery`, update the steward to the selected Bifrost packages. Replace long polling for CodeRabbit, CI, verification and merge queue with durable signals plus reconciliation deadlines. Verify new provider subscriptions. Correlate repository, PR, head and build. Test input arriving before registration, a duplicate racing timeout and a superseded head. Revalidate live eligibility at every write. Remove blanket safe-to-retry declarations for ambiguous mutations and verify sandbox epoch fencing.

**Exit.** A synthetic PR parks through CI with no running container, resumes on a real test webhook, then repeats with the webhook and alarm deliberately dropped. Confirm a single logical continuation and correct authorization. Keep automated delivery disabled and the maximum PR batch at five. Use test resources and simulated writes until a separate activation decision.

## 6. Decide each addition with measurements

Use the [existing PostgreSQL benchmark harness](https://github.com/lvlup-sw/bifrost/tree/50cdf2faafaa4b111e2a4f38c7112dc4e6c43584/verification/benchmarks/postgres-dispatch), including `idle.py`, paired runs and qualification reporting. Keep controls at pinned external revisions. Use identical payloads, eligibility, durability, replication, region, resource limits and connection settings. Change one variable at a time and repeat winning combinations end to end.

| Decision | Matched alternatives | Record and decide |
| --- | --- | --- |
| Discovery | Indexed reads vs transactionally maintained projection verified against base rows | Probe p95/p99, buffers, locks, plans, WAL, write cost, stale results. Prefer direct reads on a tie. |
| Stop policy | Resident, immediate stop, warm grace around measured cold-start cost | Container seconds, billing minimums, starts per run, readiness and completion tails. Retain warmth during sustained demand when justified. |
| Wake strategy | Probe alone vs alarm plus probe. Sweep 1, 5 and 15 minute repair intervals. | Deadline error, missed-alarm recovery, calls, cold boots, database compute and whether probes keep the database awake. Select the cheapest qualifying interval. |
| Scheduled work | Resident Quartz adapter vs journal reconciliation on demand | Identical occurrence identities and misfire results, catch-up latency, overhead and backlog after downtime. |
| Worker placement | In-process .NET, existing Node transport and private Fetch Worker for identical jobs | End-to-end time, CPU, memory, bundle size, requests, network, callback overhead, failure rates and cost. Move only jobs that benefit. |
| Remote waits | Polling, durable timed checks, verified events plus fallback | Total provider calls, cost per completed PR, elapsed time, event loss and duplicate handling. |
| Safety mechanisms | Compare safe batching, receipt and reconciliation strategies | Additional writes, contention, recovery latency and ambiguous outcomes. Unsafe variants are negative controls only. |

**Workloads.** Exercise empty, sparse, bursty and sustained traffic, hot and cold images, one and five concurrent PRs, deadlines in both orders, thousands of unrelated rows, locks, retries, lost responses and a provider outage. Include the existing 10,000-unrelated-row control. Run separate warm and cold distributions. Capture raw windows, failures, backlog and all excluded observations. Keep a held-out workload for the final choice.

**Performance gates.** Reuse [revision 14, section 13](https://github.com/lvlup-sw/bifrost/blob/50cdf2faafaa4b111e2a4f38c7112dc4e6c43584/docs/designs/2026-12-17-portable-workflows-dotnet-runtime.md) for comparable resident and warm paths. Alternate ABBA after warmup on a dedicated host. Require at least 97% throughput, at most 110% p99 and 110% CPU relative to control. Report inconclusive if either arm's population coefficient of variation exceeds 1.5% for throughput or 5% for CPU or latency. Preserve the reference workload's statement, WAL, allocation, per-run and idle-traffic budgets. Include every probe and confirmation in deployment totals.

**Proposed cold-path gates.** Freeze operational budgets before qualification. As an initial test target, require zero idle container starts over 24 hours with no obligations, zero lost accepted deliveries and zero stale commits. Under healthy test conditions require normal p99 event-to-claim and deadline lateness within the measured cold-start p99 plus two seconds. For injected alarm loss, allow one configured probe interval plus measured probe jitter, readiness and claim time. Report actual end-to-end distributions and outages separately. These are provisional engineering targets, not provider guarantees.

**Decision rule.** Establish sample size from a pilot and a predeclared smallest useful difference. Report paired 95% confidence intervals, cost per successful workflow and per idle deployment-day using dated rates. Include Worker, Durable Object, container, PostgreSQL, network and retry charges. Report break-even by arrival rate and idle duration. Reject any safety failure. Among qualifying choices, keep the simplest unless a repeatable gain survives the held-out run. Report ties and inconclusive evidence. Remove losing experiments before merging. A mandatory correctness feature must use the least costly proven-safe option. Do not claim global optimality from finite workloads.

## 7. Connect proofs, executable traces and release gates

Extend `runtime_replay.py` with serial TUnit captures from `Bifrost.Durable.Tests` and the server integration suite. Extend `Runtime.lean` and `Runtime.tla` to validate the same observed transitions independently. Include raw committed rows, receipt identities, observed times relative to expiry, generation, claim and epoch changes, controller actions and provider observations. Normalize IDs consistently. Never use a product-reported success flag as the oracle.

Capture each fault schedule from sections 1–5. Run the provider-neutral and workerd implementations against the same trace schema. Replay isolated Cloudflare traces where observable. Document unobservable platform actions as assumptions. Keep service identifiers pseudonymous and exclude tokens, bodies and authorization headers. Reject missing frames, stale snapshots and malformed observations. Mutate one observation per property and require **both** checkers to reject it for the intended reason. Update the runtime suite's explicit import list, replay lengths and expected counts from reviewed traces. Preserve all prior controls.

Run from `verification/distributed-workflows` with the [documented prerequisites](https://github.com/lvlup-sw/bifrost/blob/50cdf2faafaa4b111e2a4f38c7112dc4e6c43584/verification/distributed-workflows/README.md). Use two distinct disposable local PostgreSQL clusters for the runtime suite. Use fresh log directories per run.

```sh
sha256sum --quiet -c verification.sha256
python3 -B verify.py --suite all --pg-bin "$PG_BIN" --logs /tmp/bifrost-suspension-models
python3 -B verify.py --suite runtime --logs /tmp/bifrost-suspension-runtime
```

The runtime invocation is mandatory and separate. The existing `all` suite excludes live kernel replay. Retain the proof audit, solver output, TLC configurations and counterexamples, runtime frames, reproducible benchmark inputs and raw outputs with the exact source revision. Publish a property-to-test matrix highlighting what is proved, bounded, observed or assumed.

### Suggested change sequence

| Layer | Depends on | Merge evidence |
| --- | --- | --- |
| A. Protocol and model | Baseline | Formal checks, witnesses, negative controls and comparison harness |
| B. Durable discovery | A | Complete position coverage, PostgreSQL differential tests, query plans and warm-path budgets |
| C. Suspension and recovery | B | Both .NET hosts, crash and effect traces accepted by Lean and TLC, deterministic controller conformance |
| D. Fetch handlers | A | Compiled API scenarios, typed protocol parity, packed consumer and transport comparisons |
| E. Cloudflare provider | C and D | Same conformance suite, isolated deployment evidence and measured cost frontier |
| F. Steward integration in `.github` | E and available packages | Disabled configuration, synthetic PR recovery, no live writes and retained five-PR cap |

Keep layers independently green and consolidate only cohesive changes within the repository's 150-file limit. Run local fast gates, affected tests, SDK checks, coverage and package consumers before spending hosted CI. Keep long qualification runs off the per-edit path. Re-run affected evidence after any implementation change and the full qualification on the final tree.

**Release decision.** Require all named checks, approved performance budgets, an auditable winner for each retained addition, and no unexplained gaps between model and runtime. If a check fails, keep the deployment disabled. Rehearse recovery by starting the same .NET host in resident mode with current storage and outstanding receipts, fencing the prior generation and rescanning all obligations. Test that operational fallback before considering activation.

## Design & Rationale

### DR-1 Model and measure suspension

Source sections 1, 6 and 7. Extend the audited Lean and TLC suites and run the baseline experiments. Retain reproducible evidence for each choice.

### DR-2 Recover from zero

Source sections 2 and 3. Cover every enabled wake source and fence lifecycle transitions. Recovery must tolerate losing the last hint and alarm.

### DR-3 Support typed Worker handlers and Cloudflare hosting

Source sections 4 and 5. Conform to one signed handler contract and one platform-independent lifecycle protocol. Keep the consumer rollout separate.

## Decomposition

```remit-plan-v1
{
  "version": 1,
  "requirements": [
    "DR-1",
    "DR-2",
    "DR-3"
  ],
  "tasks": [
    {
      "id": "suspension",
      "title": "Prove and implement on-demand hosting with typed Worker handlers",
      "implements": [
        "DR-1",
        "DR-2",
        "DR-3"
      ],
      "blockedBy": [],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "acceptance",
      "parallelizable": false,
      "acceptance": [
        "Safety and progress checks pass and both checkers reject corrupted observations.",
        "A new host finds committed work after a crash with no hint or alarm.",
        "Typed handlers execute on private bindings with the same authority rules."
      ],
      "instructions": "Follow sections 1 through 7. Keep provider dependencies out of the kernel and automated delivery disabled.",
      "files": [
        "CHANGELOG.md",
        "contracts/package-lock.json",
        "contracts/sdk/README.md",
        "contracts/sdk/package.json",
        "contracts/sdk/src/client.ts",
        "contracts/sdk/src/cloudflare.ts",
        "contracts/sdk/src/controller.ts",
        "contracts/sdk/src/fetch.ts",
        "contracts/sdk/src/handler.ts",
        "contracts/sdk/src/index.ts",
        "contracts/sdk/src/transport.ts",
        "contracts/sdk/src/wire.ts",
        "contracts/sdk/src/worker.ts",
        "docs/architecture/benchmarks/2026-12-26-suspension.md",
        "docs/operations/on-demand-hosting.md",
        "docs/operations/service-release.md",
        "docs/plans/2026-12-26-scale-to-zero-and-worker-handlers.md",
        "eng/Bifrost.Analyzers/Markers/ConventionMarkers.cs",
        "eng/Bifrost.Analyzers/Rules/DurablePositionRule.cs",
        "eng/Bifrost.Analyzers/scopes.json",
        "scripts/install-wake-probe.sql",
        "src/Bifrost.Durable/Allocation/PostgresWorkDispatcher.Drain.cs",
        "src/Bifrost.Durable/Hosting/DurableWorkerDrain.cs",
        "src/Bifrost.Durable/Hosting/OnDemandHosting.cs",
        "src/Bifrost.Durable/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/README.md",
        "src/Bifrost.Durable/Workflow/DirectStepExecutionService.cs",
        "src/Bifrost.Durable/Workflow/DurableBatchDispatcher.cs",
        "src/Bifrost.Durable/Workflow/DurableDispatchRoutes.cs",
        "src/Bifrost.Durable/Workflow/DurableWorkflowClient.cs",
        "src/Bifrost.Durable/Workflow/DurableWorkflowRegistration.cs",
        "src/Bifrost.Durable/Workflow/Effects/WorkflowEffectContracts.cs",
        "src/Bifrost.Durable/Workflow/EmbeddedWorkflowKernelService.cs",
        "src/Bifrost.Durable/Workflow/IStepExecutor.cs",
        "src/Bifrost.Durable/Workflow/Kernel/WorkflowKernel.WakePlan.cs",
        "src/Bifrost.Durable/Workflow/PostgresDurableMessageTransport.cs",
        "src/Bifrost.Durable/Workflow/Scheduling/PostgresScheduleDelivery.cs",
        "src/Bifrost.Durable/Workflow/Scheduling/PostgresScheduleRetention.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/DurableWorkerHandlers.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/InProcessStepExecutor.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/InProcessWorkerLauncher.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorPollingService.cs",
        "src/Bifrost.Durable/Workflow/WorkflowDurablePositions.cs",
        "src/Bifrost.Durable/Workflow/WorkflowPendingDeadlineSweeper.cs",
        "src/Bifrost.Quartz/QuartzWakeRegistration.cs",
        "src/Bifrost.Schema/StoreDefinition.cs",
        "src/Bifrost.Schema/Workflow/Migrations/20261226000012_OnDemandWakePlan.cs",
        "src/Bifrost.Server/BifrostServerOptions.cs",
        "src/Bifrost.Server/BifrostServerRegistration.Fetch.cs",
        "src/Bifrost.Server/BifrostServerRegistration.cs",
        "src/Bifrost.Server/FetchHandlerBinding.cs",
        "src/Bifrost.Server/HttpStepExecutor.cs",
        "src/Bifrost.Server/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Server/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Server/README.md",
        "src/Bifrost.Server/ServerDeploymentRegistry.cs",
        "src/Bifrost.Server/ServerStepStore.Operations.cs",
        "src/Bifrost.Server/ServerStepStore.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.Recovery.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.Waits.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.cs",
        "src/Bifrost/Execution/Scheduling/WorkflowScheduleRunner.cs",
        "src/Bifrost/Execution/WorkerBindings.cs"
      ],
      "testFiles": [
        "contracts/sdk/test/controller.test.mjs",
        "contracts/sdk/test/conventions.test.mjs",
        "contracts/sdk/test/fetch.test.mjs",
        "contracts/sdk/test/fixtures/controller.mjs",
        "contracts/sdk/test/fixtures/fetch.mjs",
        "contracts/sdk/test/fixtures/host.mjs",
        "contracts/sdk/test/fixtures/worker-protocol/cases.json",
        "contracts/sdk/test/package.test.mjs",
        "contracts/sdk/test/workerd.mjs",
        "tests/Bifrost.Analyzers.Tests/DurablePositionRuleTests.cs",
        "tests/Bifrost.Durable.Tests/OnDemandHostingTests.cs",
        "tests/Bifrost.Durable.Tests/ScheduleJournalTests.Overlap.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.CarrierLeaseLockWait.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.CarrierLifecycle.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.CompletionReplay.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.InProcessWorker.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.IncidentMcp.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.IncidentRehearsal.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Inspector.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.KernelHistory.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.ScheduleOverlap.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Supervisor.cs",
        "tests/Bifrost.Durable.Tests/WorkflowKernelWaitInputTests.cs",
        "tests/Bifrost.Quartz.Tests/QuartzWakeTests.Registration.cs",
        "tests/Bifrost.Recovery.Rehearsal/Fixtures/primary.sql",
        "tests/Bifrost.Scenarios/GettingStarted/DurableJobs.cs",
        "tests/Bifrost.Scenarios/GettingStarted/ServerMode.cs",
        "tests/Bifrost.Server.Tests/BifrostServerTests.CountGates.cs",
        "tests/Bifrost.Server.Tests/OnDemandHostingTests.cs",
        "tests/Bifrost.Server.Tests/ServerDeploymentRegistryTests.Conventions.cs",
        "tests/Bifrost.Server.Tests/ServerDeploymentRegistryTests.Fetch.cs",
        "tests/Bifrost.Server.Tests/ServerDeploymentRegistryTests.Invoice.cs",
        "tests/Bifrost.Server.Tests/ServerDeploymentRegistryTests.Pools.cs",
        "tests/Bifrost.Server.Tests/ServerDeploymentRegistryTests.TypeScriptSdk.cs",
        "tests/Bifrost.Server.Tests/ServerMemoLeaseLockWaitTests.cs",
        "tests/Bifrost.Server.Tests/WorkflowStoreTests.cs",
        "tests/Bifrost.Server.Tests/WorkflowStoreUpgradeTests.cs",
        "verification/benchmarks/postgres-dispatch/BifrostServerBench/PortableArms.cs",
        "verification/benchmarks/postgres-dispatch/BifrostServerBench/fetch-arm.mjs",
        "verification/benchmarks/postgres-dispatch/BifrostServerBench/portable-arms.mjs",
        "verification/benchmarks/postgres-dispatch/BifrostServerBench/portable-jobs.mjs",
        "verification/benchmarks/postgres-dispatch/Shared/BenchCpu.cs",
        "verification/benchmarks/postgres-dispatch/placement-control.targets",
        "verification/benchmarks/postgres-dispatch/placement.py",
        "verification/benchmarks/postgres-dispatch/placement_report.py",
        "verification/benchmarks/postgres-dispatch/suspension.py",
        "verification/benchmarks/postgres-dispatch/test_placement_report.py",
        "verification/benchmarks/postgres-dispatch/wake-workload.mjs",
        "verification/distributed-workflows/ProofAudit.lean",
        "verification/distributed-workflows/README.md",
        "verification/distributed-workflows/Runtime.lean",
        "verification/distributed-workflows/Runtime.tla",
        "verification/distributed-workflows/Suspension.cfg",
        "verification/distributed-workflows/Suspension.lean",
        "verification/distributed-workflows/Suspension.tla",
        "verification/distributed-workflows/SuspensionCapacity.tla",
        "verification/distributed-workflows/SuspensionProgress.cfg",
        "verification/distributed-workflows/SuspensionRaces.tla",
        "verification/distributed-workflows/SuspensionResources.tla",
        "verification/distributed-workflows/runtime_replay.py",
        "verification/distributed-workflows/verification.sha256",
        "verification/distributed-workflows/verify.py"
      ]
    }
  ],
  "decisions": []
}
```
