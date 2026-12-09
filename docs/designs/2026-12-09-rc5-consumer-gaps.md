# Close the rc.5 consumer gaps by construction

Date: 2026-12-09. Status: proposed. Source: the consumer host's gap register for 4.1.0-rc.5 (H1–H4, L1–L8, A1–A2, S1–S8, D1–D2), the status assessment in the project thread (2026-12-09), and Reed's four decisions on the A1, S8, S3 and L6 forks. Base: `main` at 7c71715 (#451 merged).

## Design & Rationale

### Problem Statement

A single-image consumer host on two replicas found 24 gaps in 4.1.0-rc.5. On current `main`, H1, H2 and L8 are closed, L6 and S6 are partly closed, and 19 are open. Every open gap has a host workaround tagged `// Bifrost gap:`. The goal is to remove each failure mode at its cause, so that the bad state cannot be written, rather than to document the workaround:

- A launcher can stop the supervisor host (an escaped exception faults the `BackgroundService`) or let leases lapse (one slow call delays renewal of every later chunk).
- The launcher contract has 11 members, most of them overloads, and it still lacks the request on lookup and stop. Reconciliation can't be routed. Throttling spends attempts.
- Stored policies (dependency quotas, schedule capacity) can be written once and never read or changed.
- A catalog change silently breaks stored schedules, schedules can't target a Flow, and local tests need hand-written bindings.
- Starts accept runs that can't be admitted, and retries with a different caller conflict.
- A rerun registration that can never succeed starts anyway. The release notes overstate work-class ordering.

The invariants that apply: **U-1** (durable behavior lives only in `Bifrost.Durable`; no Wolverine or Marten in `src/Bifrost`), **U-5** (every new validation case has a stable id), **U-6** (sealed types, composition), **U-7** (immutable records; launch documents are replaced, never mutated), **U-9** (FDG and Microsoft.Extensions conventions, PublicAPI baselines for all new surface, clean breaks with no `[Obsolete]` shims, generated code internal unless it is the catalog's public adapter).

### Chosen Approach

Group the gaps by the construction that removes them. Each requirement below names the gap ids, the construction and its observable check. The launcher contract breaks once, before 4.1 GA, as U-9 allows. Every other change is additive.

### DR-1: The supervisor poll survives any launcher (L1)

Source: register L1; `SupervisorPollingService.cs:64-130`, `AttemptSupervisor.cs:242,257,538`.

Every launcher call goes through one guarded call in `AttemptSupervisor`. The guard links `SupervisorLimits.LauncherCallTimeout` (default 30 s, or a third of the heartbeat lease when that is shorter; it is not part of the pinned budget limits) to the caller's token. A timeout, or any exception other than the caller's own cancellation, maps to `Unknown` for a lookup and to `WorkerLaunchUncertainException` for a start or stop. Validation refuses an explicit timeout at or above `HeartbeatLease / 2`, as startup already does for the poll `Interval`. The poll advances claims with `Parallel.ForEachAsync` at `AdvanceBatchSize`, isolates each claim (log, keep the claim), and the tick loop catches and logs every non-cancellation exception. A deterministic architecture check fails the build when `AttemptSupervisor` calls a launcher method outside the guard.

**Acceptance criteria:**
- Given a launcher whose lookup throws `HttpRequestException`, when the supervisor polls, then the host keeps running, the claim is kept, and the failure is logged.
- Given one launcher call that blocks past the timeout and other claims in the same poll, when the supervisor polls, then every other claim's lease is renewed in that poll.
- Given a timeout of at least half the heartbeat lease, when the supervisor is configured, then it fails with a message naming both values.

### DR-2: One launcher contract with the full launch (L2, L3, L5)

Source: register L2, L3, L5; `SupervisorContracts.cs:192-247,299-304`, `AttemptSupervisor.cs:26,429,497`, `SupervisorStore.cs:639`.

`IIsolatedWorkerLauncher` becomes three calls over one immutable `IsolatedWorkerLaunch` record (`LaunchId`, `ExternalReference`, `Request`): `LookupAsync(launch)`, `StartAsync(launch, authority)` and `StopAsync(launch, stop)`. `IsolatedWorkerStop` carries the authority (null when retired), the recovery scope and the optional epoch. The supervisor refuses an epoch stop on a launcher that does not enforce epochs, as the old default methods did. A routed launcher that implements `IWorkerEffectReconciler` reconciles its own jobs, matching the verifier rule. `IsolatedWorkerState.Deferred` means "not sent, start again at `RecheckAt`". It is accepted only from a start of a reserved launch. It closes the launch with no outcome, releases its CPU slot, provider permit and spend, refunds its dependency start token, releases the claim until the retry, and does not count as an attempt. A deferral at or past the external deadline ends the work `Failed` with reason `DeferredPastDeadline`. `IsolatedWorkerObservation.Deferred(retryAt)` is the only constructor path that sets the state, so a deferral without a time cannot be built.

**Acceptance criteria:**
- Given a stored launch, when the supervisor looks it up or stops it, then the launcher receives the original `IsolatedWorkerRequest` and the stored reference.
- Given a routed launcher that implements `IWorkerEffectReconciler` and a host reconciler, when its stopped launch closes, then only the routed reconciler is asked.
- Given a route with 2 authored attempts and a launcher that defers 5 times and then succeeds, when the work runs, then it succeeds on attempt 1, each deferral refunds its token, and no permit is held between deferrals.

### DR-3: Unknown always has a next look (L4)

Source: register L4; `AttemptSupervisor.cs:292`.

An `Unknown` observation schedules the next look and releases the claim: at `RecheckAt` when the launcher gives one, otherwise after a backoff of 1 s doubling to a 60 s cap, counted per launch. A recheck never passes the execution or external deadline.

**Acceptance criteria:**
- Given a launcher that returns `Unknown` with `RecheckAt` 5 minutes ahead, when the supervisor polls, then the claim is released and the launch is not looked up again before that time.
- Given repeated `Unknown` without a time, when the supervisor polls, then the gaps between lookups are 1, 2, 4 … 60 seconds.

### DR-4: A route can fail a step at its external deadline (L6)

Source: register L6; Reed's decision D-4; `AttemptSupervisor.cs:376-394`.

`DurableJobRoute.ExternalDeadlineOutcome` (`Review`, the default, or `Fail`) is pinned into the launch when it is reserved, so a later route change can't alter a launch in flight. At the deadline the supervisor stops the launch. With `Fail` and a confirmed stop, the work ends `Failed` with reason `ExternalDeadlineElapsed` whatever the reconciler says, and the Flow failure edge runs. An unconfirmed stop still goes to review, because the worker may still be running.

**Acceptance criteria:**
- Given a `Fail` route whose provider job never finishes, when the deadline passes and the stop is confirmed, then the run takes its failure edge.
- Given a `Fail` route whose stop is not confirmed, when the deadline passes, then the work goes to review.
- Given a `Review` route, when the deadline passes, then today's behavior holds.

### DR-5: An in-process failure is logged and traced (L7)

Source: register L7; `InProcessWorkerLauncher.cs:176-178,264-267,317-327`.

The in-process launcher takes `ILogger<InProcessWorkerLauncher>`. A handler fault is logged once with its exception through a `[LoggerMessage]` method, and the launch activity, captured when the launch starts, records the exception and `ActivityStatusCode.Error`.

**Acceptance criteria:**
- Given a handler that throws, when its launch is observed, then one error log entry carries the exception type and the launch id, and the launch span has an exception event and error status.

### DR-6: Stored policies can be read and changed safely (H3, S4)

Source: register H3, S4; `DurableDependencyAdministration.cs:13-51`, `SupervisorRegistration.cs:125`, `PostgresWorkflowScheduleJournal.cs:382-400`.

Add `GetBifrostDependencyQuotaAsync(key)` and an overload of `ChangeBifrostDependencyQuotaAsync(key, replacement)` that reads the stored quota under the same advisory lock and records it as `PreviousQuota` with the change time. For schedules, add `ReadScheduleLimitsAsync(service)` and `ChangeScheduleLimitsAsync(service, replacement)` on the PostgreSQL journal (and the in-memory journal), under the existing capacity lock. The refusals at startup and on write stay: a host can't silently adopt a policy, but an operator can always see and change it.

**Acceptance criteria:**
- Given a stored quota of 5/s, when a host reads it, then it gets 5/s; when an operator changes it to 10/s without the old value, then the stored quota is 10/s with `PreviousQuota` 5/s, and a host declaring 10/s starts.
- Given stored schedule limits, when an operator changes them, then a journal configured with the new limits registers schedules again.

### DR-7: Telemetry names live in core and need no AppHost (H4)

Source: register H4; `BifrostAspireExtensions.cs:26-38,103-115`.

`Bifrost.Diagnostics.BifrostTelemetry` publishes `MeterNames` and `ActivitySourceNames` as read-only lists, so any host calls `AddMeter(...)` and `AddSource(...)` directly. The Aspire constants are built from them. `WithBifrostTelemetry` sets the experimental OTLP variables only in run mode. An architecture check fails when a `Meter` or `ActivitySource` created under `src/` is missing from the lists.

**Acceptance criteria:**
- Given every `new Meter(...)` and `new ActivitySource(...)` name in `src/`, when the architecture tests run, then each is in the published lists.
- Given a publish-mode AppHost, when `WithBifrostTelemetry` runs, then no `OTEL_DOTNET_EXPERIMENTAL_*` variable is set.

### DR-8: A start is admitted or refused, and retries are idempotent by content (A1, S8)

Source: register A1, S8; Reed's decisions D-1 and D-2; `DurableWorkflowClient.cs:216-260`, `DurableCoordinator.cs:171-177,492-501`.

When the first visit of a new run comes back `PendingOverloaded` inside the start transaction, the start rolls back and returns `Rejected(JobStartFailure.Full)`, in both start overloads, so no run is born into an overload review case. A repeat start with the same run identity, initial state and inputs is a duplicate whoever sends it: it returns the existing receipt, and the first start's actor and work class stay on the run. A different state is still a conflict.

**Acceptance criteria:**
- Given a route at its pending limit, when a workflow starts, then it returns `Full` and no run, visit or case exists.
- Given a run started by a scheduled batch actor, when an interactive actor starts the same identity with the same state, then it returns the existing receipt as a duplicate.
- Given the same identity with a different state, when it starts, then it returns `Conflict`.

### DR-9: A rerun registration that can't succeed doesn't start (D1)

Source: register D1; `DurableCoordinator.WorkRerun.cs:124-131,247-249`.

`AddBifrostEffectFreeWorkReruns<TAccess>` adds a starting-phase check that fails the host when `IWorkerEffectPlan` or `WorkflowEffectJournal` is not registered, with a message naming the missing service.

Mid-build decision D1-cancelled-reruns (Option A, chosen 2026-12-09): replacing an exact operator cancellation of work that never launched needs no effect plan, so it gets its own registration, `AddBifrostCancelledWorkReruns<TAccess>` (and `AddBifrostDurableRemoteCancelledWorkReruns<TAccess>`), which carries no startup check. The effect-free registrations include it and add the check.

**Acceptance criteria:**
- Given effect-free reruns registered without an effect plan, when the host starts, then it fails and the message names `IWorkerEffectPlan`.

### DR-10: A stored schedule follows catalog changes (S2, S3)

Source: register S2, S3; Reed's decision D-3; `PostgresWorkflowScheduleJournal.cs:93-226`, `ScheduleOccurrenceCalculator.RegistrationFingerprint`.

The registration fingerprint leaves out `GraphDigest`. A same-generation registration that differs only in digest rebinds the stored schedule and its undelivered occurrences to the new digest, keeps the cadence state, and returns the new `ScheduleRegistrationOutcome.Rebound`. Both journals behave the same. `InstallCatalogSchedulesAsync(dispatcher, graphDigest, tenant, anchor)` on `IWorkflowScheduleAdministration` installs every compiled schedule of a dispatcher idempotently: it reuses a stored anchor, creates a missing schedule, rebinds a digest change, replaces a lower generation and leaves a higher one alone, and returns one outcome per schedule.

**Acceptance criteria:**
- Given a stored schedule at generation 3, when the same schedule registers with a new graph digest, then the outcome is `Rebound`, the next occurrence time is unchanged, and the new host delivers the pending occurrences.
- Given the same catalog installed twice, when the installer runs, then the second run returns `Duplicate` for every schedule.

### Deferred to the follow-up workflow: a schedule can start a workflow (S1, was DR-11)

Source: register S1; `CatalogDeclarations.cs:43-86`, `ScheduleDefinition.cs:16`, `ScheduledVisitIssuer.cs`.

`IScheduledJob<TRequest>` becomes `IScheduleTarget<TRequest>`, implemented by `Job<TRequest, TResult>` and by `Workflow<TState>` with `TRequest` = `TState`. `ScheduleDefinition` records the target kind, written only when it is a workflow, so existing graph digests do not change. Each occurrence of a workflow schedule starts one run through the normal start path (DR-8 admission included): `Full` defers the occurrence, or rejects it when the schedule rejects on full. The local runner and the durable runtime both deliver it. The validator refuses a workflow target whose state schema does not match the input projection with a new stable diagnostic id.

**Acceptance criteria:**
- Given a schedule that targets a workflow, when an occurrence is due, then exactly one run starts with the projected state, locally and durably.
- Given a catalog compiled before this change, when it compiles now, then its graph digest is unchanged.

### DR-12: PostgreSQL schedules have health and occurrence history (S5, S6)

Source: register S5, S6; `DurableHealth.cs`, `ScheduleOperatorEndpoints.cs:145-156`, `ScheduleContracts.cs:294-303`.

`AddBifrostPostgresScheduleHealth(name, maxLag)` reports `Degraded` when the oldest due, undelivered occurrence of an active schedule is older than `maxLag`, and `Unhealthy` when the journal can't be read. The operator route gains an `Occurrences` action that pages `IWorkflowScheduleHistory.ReadHistoryAsync`. The wire change is additive and bumps the contracts version.

**Acceptance criteria:**
- Given an active schedule whose due occurrence is undelivered for longer than `maxLag`, when the check runs, then it reports `Degraded` with the schedule key.
- Deferred to the follow-up workflow (decision D-15): given delivered occurrences, when an operator posts `Occurrences`, then the receipt pages them with their dispositions and work ids.

### Deferred to the follow-up workflow: local schedule bindings are generated (S7, was DR-13)

Source: register S7; `LocalDispatcher.cs:71-74`, `LocalScheduleDelivery.cs:86-130`.

The generator emits `{Catalog}ScheduleBindings` with `CreateLocal(catalog, dispatcher)` (and the PostgreSQL equivalent) from each schedule's declared target and `Input` projection. Local registration uses the generated bindings when the host gives none. The fail-closed throw stays for a hand-built manifest with no bindings.

**Acceptance criteria:**
- Given a catalog with schedules and no hand-written bindings, when a local host starts, then schedule delivery runs.

### DR-14: Docs say what the runtime does (D2, A2, H1, H2)

Source: register D2, A2, H1, H2; `CHANGELOG.md:75`, `DurableTenantCounts.cs:52-53`.

Correct the work-class ordering claim (order changes only with `AllocationLimits.VirtualPriority`; the class always applies to watermarks and `RoutePerTenant`). State that tenant counts are pool-wide and that a per-job ceiling uses its own physical pool. Point hosts at the data-source builder overload (H1) and `IHostResourceSource` (H2). Add a consumer upgrade notice in `docs/handoffs/` for the launcher contract break and the new surface.

**Acceptance criteria:**
- Given the changelog, the Durable README and the handoff, when a reader looks up work class, tenant counts, the launcher contract and schedule installation, then each statement matches DR-1 to DR-13.

### Technical Design

- **Guarded launcher calls (DR-1).** A private `CallLauncherAsync<T>(launch, kind, call, ct)` in `AttemptSupervisor` owns the linked token, the timeout and the exception mapping; `CallRunnerAsync` keeps the recovery permit around it. `SupervisorPollingService` collects advance results in a concurrent queue and applies them to `claims` after `Parallel.ForEachAsync` returns, so the dictionary stays single-threaded.
- **Launch documents (DR-2, DR-3).** `WorkflowSupervisorLaunch` gains `Deferred`, `DeferredLaunches` and `UnknownCount` (JSON-additive). `Attempt => Number - DeferredLaunches` replaces `Number` in the retry check. History records state `deferred` and never marks a deferred closure retired or failed. The deferral and the unknown recheck release the claim with `PostgresAllocator.ReleaseForExternalRecheckAsync`.
- **Deadline outcome (DR-4).** Pinned on the internal launch document when the launch is reserved, not on `IsolatedWorkerRequest`, so the strict runner payload does not change. `EndExternalWaitAsync` reads it and closes through `CloseAsync`.
- **Schedules (DR-10, DR-11).** The rebind updates `bifrost_schedule.schedule.body` and the `GraphDigest` in undelivered `occurrence.body` rows in one transaction; no schema migration. A workflow occurrence's run uses scope `schedule-{key}-{occurrence id}`, generation 1, so each occurrence is its own run and replays are duplicates by DR-8.
- **Contracts (DR-12).** `contracts/main.tsp` gains the action and the receipt page; regenerate with the repository's generator and bump the wire contracts version.

### Integration Points

`Bifrost.Durable` (supervisor, coordinator, schedule journal, health), `Bifrost` core (schedule targets and definitions, local delivery, telemetry names), `Bifrost.Generators` (target kind, generated schedule bindings, new diagnostic), `Bifrost.AspNetCore` (operator action), `Bifrost.Aspire`, `contracts/`, samples and installed-worker probes that implement launchers, and `tests/Bifrost.Architecture.Tests`.

### Alternatives considered

- Keep the 11-member launcher interface and add more default overloads: rejected, because each new fact doubles the overloads and default bodies hide calls that throw at runtime.
- A separate lease-renewal loop for L1: rejected, because a bounded call timeout under half the lease already guarantees renewal and adds no second writer to the claim set.
- Apply a declared dependency quota on startup: rejected, because two replicas with different configuration would flip the stored quota on every restart.
- Build-time detection of a schedule digest change (S3, option B): rejected by Reed (D-3).

## Decomposition

```remit-plan-v1
{
  "version": 1,
  "requirements": [
    "DR-1",
    "DR-2",
    "DR-3",
    "DR-4",
    "DR-5",
    "DR-6",
    "DR-7",
    "DR-8",
    {
      "id": "DR-9",
      "supersedes": [
        "rc5-consumer-gaps#DR-9@1"
      ]
    },
    "DR-10",
    {
      "id": "DR-12",
      "supersedes": [
        "rc5-consumer-gaps#DR-12@1"
      ]
    },
    "DR-14"
  ],
  "tasks": [
    {
      "id": "T-01",
      "title": "Guard every launcher call and isolate each claim in the poll",
      "implements": [
        "DR-1",
        "DR-3",
        "DR-5"
      ],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Durable/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/Workflow/DurableTracing.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/AttemptSupervisor.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/InProcessWorkerLauncher.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorContracts.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorDocuments.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorPollingService.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorStore.cs",
        "tests/Bifrost.Architecture.Tests/SupervisorLauncherGuardTests.cs",
        "tests/Bifrost.Durable.Tests/SupervisorPollingResilienceTests.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.InProcessWorker.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Supervisor.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Architecture.Tests/SupervisorLauncherGuardTests.cs",
        "tests/Bifrost.Durable.Tests/SupervisorPollingResilienceTests.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.InProcessWorker.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Supervisor.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "A throwing launcher leaves the host running and the claim kept.",
        "A blocked launcher call does not stop other claims from renewing in the same poll.",
        "Configuration refuses a launcher timeout at or above half the heartbeat lease.",
        "Unknown releases the claim until RecheckAt, or backs off 1 s doubling to 60 s.",
        "An in-process handler fault is logged once and recorded on the launch span."
      ],
      "instructions": "Add SupervisorLimits.LauncherCallTimeout (default 30 s or a third of the heartbeat lease, excluded from the pinned budget comparison). Route every launcher call in AttemptSupervisor through one guarded helper. Replace chunk-and-WhenAll with Parallel.ForEachAsync and per-claim isolation; catch and log every non-cancellation exception in the tick loop. Add UnknownCount to the launch document and schedule the next look through ReleaseForExternalRecheckAsync. Add the logger and activity exception in InProcessWorkerLauncher. Add the architecture check that no launcher member is called outside the guard. Use the Durable tests with the PostgreSQL provisioning of scripts/ci/durable-validation.sh.",
      "parallelizable": false
    },
    {
      "id": "T-02",
      "title": "Replace the launcher contract and add deferral, routed reconciliation and the deadline outcome",
      "implements": [
        "DR-2",
        "DR-4"
      ],
      "blockedBy": [
        "T-01"
      ],
      "files": [
        "samples/Bifrost.PrAssurance/AssuranceVerification.cs",
        "samples/OrderExport/LocalExportWorker.cs",
        "src/Bifrost.Durable/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/Workflow/DurableDispatchRoutes.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/AttemptSupervisor.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/DurableDependencyAdministration.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/HttpIsolatedWorkerLauncher.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/InProcessWorkerLauncher.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/Runner/TrustedWorkerRunner.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorContracts.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorDocuments.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorStore.cs",
        "tests/Bifrost.Durable.Tests/LauncherDeferralTests.cs",
        "tests/Bifrost.Durable.Tests/SupervisorHttpTests.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.InProcessWorker.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.LauncherRouting.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Runner.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Supervisor.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.cs",
        "tests/installed-durable-worker/TestProvider.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/LauncherDeferralTests.cs",
        "tests/Bifrost.Durable.Tests/SupervisorHttpTests.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.InProcessWorker.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.LauncherRouting.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Runner.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Supervisor.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "Lookup and stop receive the stored request and reference.",
        "A routed launcher that reconciles is the only reconciler asked for its jobs.",
        "Five deferrals then success finish on attempt 1 with every token refunded and no permit held between deferrals.",
        "A deferral at or past the external deadline ends Failed with DeferredPastDeadline.",
        "A Fail route with a confirmed stop at the deadline takes the failure edge; an unconfirmed stop goes to review; Review routes are unchanged."
      ],
      "instructions": "Collapse IIsolatedWorkerLauncher to LookupAsync, StartAsync and StopAsync over IsolatedWorkerLaunch and IsolatedWorkerStop, with no obsolete shims. Update every implementer listed. Add IsolatedWorkerState.Deferred with the IsolatedWorkerObservation.Deferred factory, Deferred and DeferredLaunches on the launch document, and the refund and release in a new SupervisorStore.DeferAsync. Route the reconciler like the verifier. Add DurableJobRoute.ExternalDeadlineOutcome, pin it on the launch document, and apply it in EndExternalWaitAsync. Move removed members out of the shipped baselines.",
      "parallelizable": false
    },
    {
      "id": "T-03",
      "title": "Read and change stored dependency quotas",
      "implements": [
        "DR-6"
      ],
      "blockedBy": [
        "T-02"
      ],
      "files": [
        "src/Bifrost.Durable/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/Workflow/Supervisor/DurableDependencyAdministration.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorDocuments.cs",
        "tests/Bifrost.Durable.Tests/DependencyQuotaAdministrationTests.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/DependencyQuotaAdministrationTests.cs"
      ],
      "riskTier": "medium",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "A host reads the stored quota.",
        "A change without the old value records PreviousQuota and lets a host declaring the new quota start."
      ],
      "instructions": "Add GetBifrostDependencyQuotaAsync and the ChangeBifrostDependencyQuotaAsync overload without expected, under the existing advisory lock. Record PreviousQuota and AdjustedAt on WorkflowDependencyBucket.",
      "parallelizable": false
    },
    {
      "id": "T-04",
      "title": "Publish telemetry names in core and stop forcing experimental OTLP settings",
      "implements": [
        "DR-7"
      ],
      "blockedBy": [
        "T-03"
      ],
      "files": [
        "src/Bifrost.Aspire/Bifrost.Aspire.csproj",
        "src/Bifrost.Aspire/BifrostAspireExtensions.cs",
        "src/Bifrost.Aspire/README.md",
        "src/Bifrost/Bifrost.csproj",
        "src/Bifrost/Diagnostics/BifrostTelemetry.cs",
        "src/Bifrost/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Shared/Telemetry/BifrostTelemetryNames.cs",
        "tests/Bifrost.Architecture.Tests/TelemetryNamesTests.cs",
        "tests/Bifrost.Inspector.Tests/BifrostAspireExtensionsTests.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Architecture.Tests/TelemetryNamesTests.cs",
        "tests/Bifrost.Inspector.Tests/BifrostAspireExtensionsTests.cs"
      ],
      "riskTier": "low",
      "boundaryTouching": false,
      "testLayer": "unit",
      "acceptance": [
        "Every Meter and ActivitySource name under src is in the published lists.",
        "A publish-mode AppHost gets no OTEL_DOTNET_EXPERIMENTAL_* variable."
      ],
      "instructions": "Add BifrostTelemetry with MeterNames and ActivitySourceNames. Build the Aspire environment values from them and gate the experimental variables on ExecutionContext.IsRunMode. Scan src for Meter and ActivitySource names in the architecture test.",
      "parallelizable": false
    },
    {
      "id": "T-05",
      "title": "Refuse unadmittable starts and treat same-content restarts as duplicates",
      "implements": [
        "DR-8"
      ],
      "blockedBy": [
        "T-04"
      ],
      "files": [
        "src/Bifrost.Durable/Workflow/DurableCoordinator.cs",
        "src/Bifrost.Durable/Workflow/DurableWorkflowClient.cs",
        "src/Bifrost.Durable/Workflow/WorkflowTransactionContext.cs",
        "tests/Bifrost.Durable.Tests/LauncherDeferralTests.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.AdmissionPolicy.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.IsolatedInference.cs",
        "tests/Bifrost.Durable.Tests/WorkflowStartAdmissionTests.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/LauncherDeferralTests.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.AdmissionPolicy.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.IsolatedInference.cs",
        "tests/Bifrost.Durable.Tests/WorkflowStartAdmissionTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "A start over the pending limit returns Full and leaves no run, visit or case.",
        "A same-state restart by another actor returns the existing receipt as a duplicate.",
        "A different state returns Conflict."
      ],
      "instructions": "In StageProducerStartAsync and the caller-transaction path, detect a PendingOverloaded first visit and roll back to Rejected(Full). Drop IngressActor and WorkClass from the conflict comparison in StartCoreAsync, keep the first writer's values, and record the second actor in the run history.",
      "parallelizable": false
    },
    {
      "id": "T-06",
      "title": "Fail startup when effect-free reruns can never succeed",
      "implements": [
        "DR-9"
      ],
      "blockedBy": [
        "T-05"
      ],
      "files": [
        "src/Bifrost.AspNetCore/README.md",
        "src/Bifrost.Durable/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/README.md",
        "src/Bifrost.Durable/Workflow/DurableCoordinator.WorkRerun.cs",
        "src/Bifrost.Durable/Workflow/DurableRemoteJobAdmission.EffectFreeRerun.cs",
        "tests/Bifrost.Durable.Tests/EffectFreeRerunRegistrationTests.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/EffectFreeRerunRegistrationTests.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.cs"
      ],
      "riskTier": "low",
      "boundaryTouching": false,
      "testLayer": "unit",
      "acceptance": [
        "Registering effect-free reruns without an effect plan fails startup with a message naming IWorkerEffectPlan.",
        "Registering effect-free reruns without an effect journal fails startup with a message naming WorkflowEffectJournal.",
        "AddBifrostCancelledWorkReruns and its remote twin register replacement of unlaunched cancelled work with no startup check."
      ],
      "instructions": "Register a starting-phase IHostedLifecycleService from AddBifrostEffectFreeWorkReruns and its remote twin that checks for IWorkerEffectPlan and WorkflowEffectJournal. Per decision D-14, add AddBifrostCancelledWorkReruns and AddBifrostDurableRemoteCancelledWorkReruns for cancelled work that never launched, which need neither.",
      "parallelizable": false
    },
    {
      "id": "T-07",
      "title": "Rebind schedules on digest changes, install catalog schedules and change schedule limits",
      "implements": [
        "DR-10",
        "DR-6"
      ],
      "blockedBy": [
        "T-06"
      ],
      "files": [
        "src/Bifrost.Durable/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/Workflow/Scheduling/PostgresWorkflowScheduleJournal.Operations.cs",
        "src/Bifrost.Durable/Workflow/Scheduling/PostgresWorkflowScheduleJournal.cs",
        "src/Bifrost/Execution/Scheduling/InMemoryWorkflowScheduleJournal.cs",
        "src/Bifrost/Execution/Scheduling/ScheduleAdministration.cs",
        "src/Bifrost/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost/Services/Scheduling/ScheduleContracts.cs",
        "src/Bifrost/Services/Scheduling/ScheduleOccurrenceCalculator.cs",
        "tests/Bifrost.Durable.Tests/ScheduleJournalTests.Rebind.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/ScheduleJournalTests.Rebind.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "A same-generation digest change returns Rebound, keeps the next occurrence time, and the new host delivers pending occurrences, in both journals.",
        "Installing the same catalog twice returns Duplicate for every schedule.",
        "Changed schedule limits let registrations succeed again."
      ],
      "instructions": "Exclude GraphDigest from RegistrationFingerprint. On a same-generation fingerprint match with a different digest, rebind the schedule body and undelivered occurrences in one transaction and return Rebound. Add InstallCatalogSchedulesAsync and the schedule limits read and change calls.",
      "parallelizable": false
    },
    {
      "id": "T-08",
      "title": "Add PostgreSQL schedule health",
      "implements": [
        "DR-12"
      ],
      "blockedBy": [
        "T-07"
      ],
      "files": [
        "src/Bifrost.Durable/Hosting/PostgresScheduleHealth.cs",
        "src/Bifrost.Durable/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "tests/Bifrost.Durable.Tests/PostgresScheduleHealthTests.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/PostgresScheduleHealthTests.cs"
      ],
      "riskTier": "medium",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "An undelivered due occurrence older than maxLag reports Degraded with its schedule key."
      ],
      "instructions": "Add AddBifrostPostgresScheduleHealth. Per decision D-15 the Occurrences operator action (S6) moves to a follow-up workflow.",
      "parallelizable": false
    },
    {
      "id": "T-11",
      "title": "Correct the docs and write the consumer upgrade notice",
      "implements": [
        "DR-14"
      ],
      "blockedBy": [
        "T-08"
      ],
      "files": [
        "CHANGELOG.md",
        "contracts/RemoteTenantCounts.cs",
        "docs/designs/2026-12-09-rc5-consumer-gaps.md",
        "docs/handoffs/2026-12-09-rc5-consumer-gaps-upgrade.md",
        "src/Bifrost.Durable/README.md"
      ],
      "testFiles": [],
      "riskTier": "low",
      "boundaryTouching": false,
      "testLayer": "unit",
      "acceptance": [
        "The changelog, README and handoff describe work-class ordering, pool-wide tenant counts, the new launcher contract, deferral, deadline outcomes, quota and limits administration, schedule installation, rebinding and health as built, and name S1, S6 and S7 as follow-ups."
      ],
      "instructions": "Fix CHANGELOG.md:75, document the pool-wide census on IRemoteTenantCounts, and write the handoff with before and after code for each consumer-visible change.",
      "parallelizable": false
    }
  ],
  "decisions": [
    {
      "id": "D-1",
      "question": "A1: should a workflow start be refused when its first visit can't be admitted? Option A: refuse with Full, always. Option B: opt-in per route.",
      "default": "Refuse with Full, always.",
      "status": "answered",
      "answer": "Refuse with Full, always.",
      "tier": "fork",
      "contrast": {
        "input": "A route at its pending limit receives a workflow start.",
        "optionA": "The start rolls back and returns Full.",
        "optionB": "The start is accepted and its first visit opens a review case unless the route opts in."
      },
      "appliesTo": [
        "DR-8"
      ],
      "round": 1
    },
    {
      "id": "D-2",
      "question": "S8: is a repeat start with the same state but a different caller a duplicate? Option A: duplicate, first writer wins. Option B: keep Conflict.",
      "default": "Duplicate, first writer wins.",
      "status": "answered",
      "answer": "Duplicate, first writer wins.",
      "tier": "fork",
      "contrast": {
        "input": "A run started by a batch actor is started again by an interactive actor with the same state.",
        "optionA": "The existing receipt is returned as a duplicate.",
        "optionB": "The start returns Conflict."
      },
      "appliesTo": [
        "DR-8"
      ],
      "round": 1
    },
    {
      "id": "D-3",
      "question": "S3: how should a schedule handle a catalog change that only alters the graph digest? Option A: rebind in place. Option B: keep the generation bump and fail the build.",
      "default": "Rebind in place.",
      "status": "answered",
      "answer": "Rebind in place.",
      "tier": "fork",
      "contrast": {
        "input": "A stored generation-3 schedule is registered again with a new graph digest.",
        "optionA": "The schedule rebinds to the new digest and keeps its cadence state.",
        "optionB": "The registration conflicts until the generation is raised."
      },
      "appliesTo": [
        "DR-10"
      ],
      "round": 1
    },
    {
      "id": "D-4",
      "question": "L6: what should happen when a step's external deadline passes? Option A: a route option to fail the step. Option B: no new option, document the reconciler path.",
      "default": "Route option to fail the step.",
      "status": "answered",
      "answer": "Route option to fail the step.",
      "tier": "fork",
      "contrast": {
        "input": "A provider job never finishes and the external deadline passes with a confirmed stop.",
        "optionA": "A Fail route ends the step Failed and runs the failure edge.",
        "optionB": "The step goes to review unless the reconciler says it is safe to retry."
      },
      "appliesTo": [
        "DR-4"
      ],
      "round": 1
    },
    {
      "id": "D-5",
      "question": "L1: what default launcher call timeout?",
      "default": "30 seconds, or a third of the heartbeat lease when shorter; an explicit value must be below half the lease.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": [
        "T-01"
      ],
      "round": 1
    },
    {
      "id": "D-6",
      "question": "L4: what backoff for Unknown without a recheck time?",
      "default": "1 second doubling to a 60 second cap, per launch.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": [
        "T-01"
      ],
      "round": 1
    },
    {
      "id": "D-7",
      "question": "L5: what happens to a deferral at or past the external deadline?",
      "default": "The work ends Failed with reason DeferredPastDeadline.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": [
        "T-02"
      ],
      "round": 1
    },
    {
      "id": "D-9",
      "question": "S2: which anchor does the catalog installer use for a schedule that already exists?",
      "default": "The stored anchor; the supplied anchor only for a new schedule.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": [
        "T-07"
      ],
      "round": 1
    },
    {
      "id": "D-10",
      "question": "H4: when does WithBifrostTelemetry set the experimental OTLP variables?",
      "default": "Only in run mode.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": [
        "T-04"
      ],
      "round": 1
    },
    {
      "id": "D-13",
      "question": "Failures across the change: throw or return a typed refusal?",
      "default": "Follow the surface being changed: startup and configuration errors throw; runtime start, registration and operator calls return their existing typed result or outcome enum.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": [
        "DR-6",
        "DR-8",
        "DR-10",
        "DR-12"
      ],
      "round": 1
    },
    {
      "id": "D-14",
      "question": "D1: should startup refuse effect-free reruns registered without an effect plan, given cancelled unlaunched work needs none? Option A: split the registration. Option B: warn only.",
      "default": "Split the registration.",
      "status": "answered",
      "answer": "Split the registration.",
      "tier": "fork",
      "contrast": {
        "input": "AddBifrostEffectFreeWorkReruns without IWorkerEffectPlan, used for cancelled work that never launched.",
        "optionA": "The effect-free registration fails startup; AddBifrostCancelledWorkReruns covers cancelled work with no check.",
        "optionB": "One registration, a startup warning and a reason on the ineligible answer."
      },
      "appliesTo": [
        "DR-9"
      ],
      "round": 2
    },
    {
      "id": "D-15",
      "question": "Ship the finished gaps now, or hold the PR for S1, S6 and S7? Option A: ship now, follow up. Option B: hold.",
      "default": "Ship now, follow up.",
      "status": "answered",
      "answer": "Ship now, follow up.",
      "tier": "fork",
      "contrast": {
        "input": "S1 needs a new workflow target form and S6 needs blocked contracts codegen.",
        "optionA": "This workflow ships L1-L7, H3, H4, A1, S8, D1 and S2-S5; S1, S6 and S7 move to a follow-up workflow.",
        "optionB": "The PR waits for S1, S6 and S7."
      },
      "appliesTo": [
        "DR-12",
        "DR-14"
      ],
      "round": 2
    }
  ]
}
```

## Mid-build decision S1-S6-S7-scope (2026-12-09)

Reed chose Option A: this change ships L1-L7, H3, H4, A1, S8, D1 and S2-S5 with the docs. S1 (workflow schedule targets), S6 (the `Occurrences` operator action) and S7 (generated schedule bindings) move to a follow-up workflow. S1 needs its own design of the target form, because a workflow's identity is declared by attribute on its type rather than by an instance the generator can read. S6 changes the wire contracts, and their TypeSpec tooling could not be installed in this environment.
