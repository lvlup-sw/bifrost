# Defer a launch after it started, and bound each launcher's calls

Date: 2026-12-10. Status: proposed. Source: the Flightdeck consumer report for 4.1.0-rc.7 (gap register rows L5 residual, L10 and L11; upstream Asks 5 and 6), and Reed's answers on three forks (2026-12-10). Related: #465 (in-process steps without the supervisor, 4.2.0). Base: `main` at 5b38652.

## Design & Rationale

### Problem Statement

A consumer host on 4.1.0-rc.7 reports three linked gaps in how a step waits for a throttled provider:

- **L5 residual.** `IsolatedWorkerObservation.Deferred(retryAt)` is honored only as the answer to `StartAsync` (`AttemptSupervisor.cs`, `AdvanceLaunchAsync`). A launcher that creates its provider job in the background learns of a `429` on a later lookup, where `Deferred` reads as `Unknown` and its time is dropped. The step then fails, spends one of its attempts and a dependency token, and ignores `Retry-After`.
- **L11.** One host-wide `SupervisorLimits.LauncherCallTimeout` bounds every launcher. A launcher cannot declare its own bound, so its internal provider timeout can equal the supervisor's bound and race it (the consumer's lookup timeout is 10 s, the same as the supervisor's default for a 30 s lease).
- **L10.** An in-process handler (`IJobHandler.HandleAsync`) can only return a result or throw. A handler that must wait for a throttled provider holds its pool place and supervisor slot while it waits, or fails and spends an attempt. The in-process launcher reports only `Running`, `Succeeded` or `Failed`.

The invariants that apply: **U-1** (durable behavior lives only in `Bifrost.Durable`; the handler-facing signal lives in `src/Bifrost` with no Wolverine or Marten dependency), **U-6** (new public types are sealed), **U-7** (launch documents are replaced, never mutated; the attempt context stays an immutable record), **U-9** (FDG naming, PublicAPI baselines for all new surface, no `[Obsolete]` shims).

### Chosen Approach

Make "nothing ran, start again at T" one signal that every execution path honors in the same way:

1. The supervisor accepts a timed `Deferred` from a lookup of a reserved launch that has no provider identity, with the same refund rules as a deferred start. This is the asynchronous start contract: a launcher starts in the background, reports `Running`, and later reports `Deferred`.
2. A launcher can declare its own call timeout. The bound stays below half the heartbeat lease.
3. A handler defers by throwing `JobDeferredException(retryAt, reason)`. The in-process launcher reports it as `Deferred` on the next lookup, so it takes path 1. The local runner waits outside the pool and starts the step again without counting an attempt. An out-of-process worker's backend reports it the same way, and the trusted worker runner carries it to the dispatcher.

### DR-1: A lookup can defer a launch that has no provider identity (L5 residual)

Source: report section 3.2 row L5 and Ask 5, proposal (a); `AttemptSupervisor.cs` `AdvanceLaunchAsync` (the `Deferred` branch); `SupervisorStore.DeferAsync`.

The supervisor accepts `IsolatedWorkerState.Deferred` with a `RecheckAt` from `LookupAsync` when all of these hold: the stored launch phase is `Reserved` (not `ExternalWait`), the launch has no stored `ExternalReference`, and the observation reports none. It then calls the same `DeferLaunchAsync` path as a deferred start: the launch closes with no outcome and no spend, its CPU slot, provider permit and spend reservation are released, its dependency start token is refunded, the claim is released until the retry, and the deferral does not count as an attempt. A deferral at or past the external deadline ends the work `Failed` with reason `DeferredPastDeadline`. A deferral with no time, or from a launch that has a provider identity or is in an external wait, still reads as `Unknown`. This replaces the rule of the rc.5 design (DR-2 of `2026-12-09-rc5-consumer-gaps.md`) that a deferral is accepted only from a start.

**Acceptance criteria:**
- Given a launch that started and reported `Running`, when a later lookup returns `Deferred(retryAt)`, then the launch closes deferred, the budget and dependency token are refunded, the claim is released until `retryAt`, and the next launch does not count the deferral as an attempt.
- Given a launch that has a stored external reference, when a lookup returns `Deferred(retryAt)`, then the supervisor treats it as `Unknown` and the launch stays open.
- Given a lookup that returns `Deferred` with no time, when the supervisor advances, then it treats it as `Unknown`.
- Given a lookup deferral at or past the external deadline, when the supervisor advances, then the work ends `Failed` with `DeferredPastDeadline`.

### DR-2: A launcher declares its own call timeout (L11)

Source: report section 3.2 row L11 and Ask 5, proposal (b); `SupervisorContracts.cs` (`SupervisorLimits.LauncherCallTimeout`, `IIsolatedWorkerLauncher`); `AttemptSupervisor.BoundAsync`.

`IIsolatedWorkerLauncher` gets a default interface property `TimeSpan? CallTimeout => null`. The supervisor bounds each call to a launcher by that launcher's `CallTimeout` when it is set, and by `SupervisorLimits.EffectiveLauncherCallTimeout` otherwise. Routed launchers each use their own value. The supervisor constructor refuses a launcher whose `CallTimeout` is less than one tick or at or above half the heartbeat lease, with a message that names the launcher type and both values. The bound does not grow past half the lease, because the poll awaits every claim's advance in one tick and a longer call would delay the lease renewal of every other claim (the L1 failure that rc.7 closed). A provider call longer than the bound runs in the background and reports through DR-1.

**Acceptance criteria:**
- Given a routed launcher with `CallTimeout` of 2 s and a host bound of 10 s, when its start blocks, then the supervisor abandons the call after about 2 s and the claim is kept; the default launcher still gets 10 s.
- Given a launcher whose `CallTimeout` is at or above half the heartbeat lease, when the supervisor is constructed, then it throws `ArgumentOutOfRangeException` that names the launcher and both values.
- Given a launcher that does not override `CallTimeout`, when the supervisor calls it, then the host bound applies as before.

### DR-3: An in-process handler can defer itself (L10)

Source: report section 3.2 row L10 and Ask 6; `ScopedJobBinding.cs` (`IJobHandler`); `InProcessWorkerLauncher.cs` (`Launch.Run`, `Observe`); `DurableWorkerHandlers.InvokeAsync`.

`Bifrost.Execution.JobDeferredException` is a new sealed public exception with `RetryAt` (`DateTimeOffset`) and `Reason` (required, 1 to 256 characters). A handler throws it to say that it ran no external effect that must be kept and that the step starts again at `RetryAt`. `InProcessWorkerLauncher` catches it from the handler (when the launch was not cancelled), does not log it as a fault, records it on the in-memory launch, and reports `IsolatedWorkerObservation.Deferred(RetryAt, Reason)` from every later lookup and start of that launch. The supervisor then applies DR-1. The in-process launcher never reports an external reference, so the DR-1 gate holds. Memoized sub-steps (`JobAttemptContext.RunAsync`) stay under the same effect id, so the next launch replays them. A deferred launch that is lost to a process restart before the supervisor reads it reads as `Missing`, and the supervisor starts it again under the same effect identity, as for any running in-process launch.

**Acceptance criteria:**
- Given an in-process handler that throws `JobDeferredException` on its first run and returns a result on its second, when the supervisor advances the step, then the first launch closes deferred with no attempt spent, the pool and provider reservations are released until `RetryAt`, and the step then succeeds on attempt 1.
- Given a handler that throws `JobDeferredException`, when the launcher reports it, then the launcher writes no handler-failure log entry.
- Given a null, empty or longer-than-256-character reason, when `JobDeferredException` is constructed, then it throws `ArgumentException`.

### DR-4: The local runner honors a handler deferral

Source: report Ask 6 (one signal for every path); `LocalWorkflowRunner.cs` (`DispatchAttemptsAsync`); `LocalPool.cs` (`ExecuteAsync` handler retry).

When a step's handler throws `JobDeferredException` under `LocalWorkflowRunner`, the runner releases the pool place (the dispatch ticket completes), waits on its clock until `RetryAt`, and dispatches the step again with the same effect id and attempt number. A deferral does not count against the step's `RetryPolicy`. A `RetryAt` at or past the step deadline ends the step with a failure whose detail is `DeferredPastDeadline`. The local handler retry (`LocalHandlerRetry`) never retries a `JobDeferredException`, whatever its `ShouldRetry` returns, so the deferral reaches the runner.

**Acceptance criteria:**
- Given a step with `RetryPolicy` of one attempt whose handler defers twice and then succeeds, when the local runner runs it, then the step succeeds, the handler ran three times under one effect id, and each rerun started no earlier than the `RetryAt` before it.
- Given a deferral to a time at or past the step deadline, when the local runner runs the step, then the step fails with `DeferredPastDeadline` and the handler is not run again.
- Given a `LocalHandlerRetry` whose `ShouldRetry` returns true for every exception, when the handler throws `JobDeferredException`, then the handler is not retried inside the pool.

### DR-5: The deferral contract is documented for every path

Source: report section 6.5 (stale consumer docs) and Ask 5; `src/Bifrost.Durable/README.md` ("Isolated worker launchers"); `CHANGELOG.md`; #465.

The Durable README, the XML documentation of `IsolatedWorkerState.Deferred`, `IIsolatedWorkerLauncher` and `JobDeferredException`, and the changelog state the new rules: a lookup deferral without a provider identity is accepted (DR-1), a launcher can set `CallTimeout` (DR-2), a handler defers with `JobDeferredException` in process, in the local runner and in an out-of-process worker (DR-3, DR-4, DR-6). The design records the mapping that #465's supervisor-less step executor must apply: a `JobDeferredException` releases the allocator claim until `RetryAt` (as `PostgresAllocator.ReleaseForExternalRecheckAsync` does for a supervised deferral), does not count an attempt, and fails with `DeferredPastDeadline` at the external deadline.

**Acceptance criteria:**
- Given the README and changelog, when a reader looks up deferral, then each path above is stated, and no text still says that a lookup deferral reads as `Unknown` without the identity condition.

### DR-6: An out-of-process worker reports a handler deferral through the trusted runner

Source: Reed's answer on fork D-3 (include the isolated runner); `TrustedWorkerRunner.cs` (`InvokeAsync`, `LookupAsync`); `TrustedWorkerIsolation.cs` (`IWorkerIsolationBackend`); `TrustedWorkerRunnerEndpoints.cs`; `HttpIsolatedWorkerLauncher.cs`; `DurableWorkerHandlers.InvokeAsync`.

Bifrost does not own the process inside the container: the deployment's `IWorkerIsolationBackend` runs the worker, which calls `DurableWorkerHandlers.InvokeAsync`. The protocol from that worker to the dispatcher is the backend's observation, the runner's ledger, the runner's HTTP contract and `HttpIsolatedWorkerLauncher`. Each hop carries a deferral unchanged: `InvokeAsync` lets `JobDeferredException` escape, the backend reports `IsolatedWorkerObservation.Deferred(RetryAt, Reason)` with the current recovery epoch and no external reference, and the runner returns it from a lookup. A timed start deferral with no external reference also passes when the backend returned it before it asked for acceptance (a refused container create), because nothing ran and no recovery permit is committed. An untimed start deferral without acceptance still reads as `Unknown`. The supervisor then applies DR-1. The reference provider in `tests/installed-durable-worker` maps the exception to `Deferred`. The XML documentation of `IWorkerIsolationBackend.LookupAsync` and `DurableWorkerHandlers.InvokeAsync` and the runner README state the backend's duty.

**Acceptance criteria:**
- Given a backend that refuses a start with a timed deferral before acceptance, when the dispatcher starts the launch over HTTP, then it receives `Deferred` with the same time and reason, and no container is created.
- Given a backend that refuses a start with an untimed deferral, when the dispatcher starts the launch, then it receives `Unknown`.
- Given a running launch whose backend reports a handler deferral, when the dispatcher looks it up over HTTP, then it receives `Deferred` with the same time and reason and no external reference.

### Technical Design

- `AttemptSupervisor.AdvanceLaunchAsync`: widen the `Deferred` branch to `(started || (launch.Phase == Reserved && launch.ExternalReference is null && seen.ExternalReference is null)) && seen.RecheckAt is { } retryAt`. The existing recovery-epoch check before it already applies to a lookup deferral. `SupervisorStore.DeferAsync` is unchanged: it already requires the `Reserved` phase.
- `AttemptSupervisor`: replace the single `launcherTimeout` with a per-launcher lookup (`TimeoutFor(IIsolatedWorkerLauncher)`), validated for the default launcher and every routed launcher in the constructor. `BoundAsync` uses it and names it in the uncertain message.
- `JobDeferredException` in `src/Bifrost/Execution/`. `InProcessWorkerLauncher.Launch` gains a `Deferral` field set in `Run`; `Observe` reports it ahead of `Failed`.
- `LocalPool.ExecuteAsync` excludes `JobDeferredException` from the handler retry filter. `LocalWorkflowRunner.DispatchAttemptsAsync` catches it, checks the deadline, delays on the runner clock, and repeats the same attempt with a fresh invocation id and an operation key suffixed `:deferred-<n>`.

### Integration Points

The in-process launcher reaches the supervisor only through `IIsolatedWorkerLauncher`, so DR-3 rides on DR-1 with no new supervisor path. #465 replaces the supervisor for in-process routes without external work; its step executor catches the same exception type and applies the mapping that DR-5 records. Out-of-process isolated workers reach the supervisor through `TrustedWorkerRunner` and `HttpIsolatedWorkerLauncher`, so DR-6 also rides on DR-1.

### Alternatives considered

- **An explicit `NothingSent` flag on the observation** (Ask 5 proposal (a) as written). Rejected as the default: `Deferred` already means "the provider ran nothing", and the gate on provider identity and phase is what the supervisor can check. Offered as a decision.
- **A longer per-launcher timeout with lease renewal apart from the call** (Ask 5 proposal (b)). Rejected as the default: the poll tick awaits every claim's advance, so a call longer than half the lease delays every other claim's renewal unless the claim is moved out of the tick. DR-1 gives the provider the asynchronous start contract instead. Offered as a decision.
- **A result wrapper or `JobAttemptContext.Defer` that records state.** A wrapper needs a second handler interface and changes every binding. A recording method makes the attempt context mutable (U-7). An exception works with every binding, as `OperationCanceledException` does.
- **Out-of-process deferral as a failure.** Offered as fork D-3; Reed chose to carry the deferral through the runner (DR-6).

## Decomposition

```remit-plan-v1
{
  "version": 1,
  "requirements": ["DR-1", "DR-2", "DR-3", "DR-4", "DR-5", "DR-6"],
  "tasks": [
    {
      "id": "T-01",
      "title": "Accept a lookup deferral and a per-launcher call timeout in the supervisor",
      "implements": ["DR-1", "DR-2"],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Durable/Workflow/Supervisor/AttemptSupervisor.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorContracts.cs",
        "src/Bifrost.Durable/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Supervisor.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/LauncherDeferralTests.cs",
        "tests/Bifrost.Durable.Tests/SupervisorPollingResilienceTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "A timed lookup deferral of a reserved launch with no provider identity closes it deferred, refunds the budget and dependency token, releases the claim until the retry, and the next launch does not count it as an attempt.",
        "A lookup deferral of a launch with a provider identity, or without a time, reads as Unknown and the launch stays open.",
        "A lookup deferral at or past the external deadline ends the work Failed with DeferredPastDeadline.",
        "A launcher CallTimeout replaces the host bound for its calls; a value below one microsecond or at or above half the heartbeat lease is refused at construction with a message naming the launcher."
      ],
      "instructions": "Run against PostgreSQL with BIFROST_ALLOCATION_TEST_CONN, using the fake SupervisorRunner launcher.",
      "parallelizable": false
    },
    {
      "id": "T-02",
      "title": "Let an in-process handler defer with JobDeferredException",
      "implements": ["DR-3"],
      "blockedBy": ["T-01"],
      "files": [
        "src/Bifrost/Execution/JobDeferredException.cs",
        "src/Bifrost/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/Workflow/Supervisor/InProcessWorkerLauncher.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.InProcessWorker.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "A handler that defers once and then succeeds closes its first launch deferred with every reservation released, then succeeds on attempt 1 under the same effect id.",
        "A deferral writes no handler-failure log entry (event 1210)."
      ],
      "instructions": "Use the in-process worker fixture against PostgreSQL.",
      "parallelizable": false
    },
    {
      "id": "T-03",
      "title": "Honor a handler deferral in the local workflow runner",
      "implements": ["DR-4"],
      "blockedBy": ["T-02"],
      "files": [
        "src/Bifrost/Execution/LocalWorkflowRunner.cs",
        "src/Bifrost/Execution/LocalPool.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Services.Tests/LocalWorkflowRunnerCompensationTests.Deferral.cs"
      ],
      "riskTier": "medium",
      "boundaryTouching": false,
      "testLayer": "unit",
      "acceptance": [
        "A one-attempt step whose handler defers twice and then succeeds runs three times under one effect id, each rerun no earlier than its RetryAt.",
        "A deferral at or past the step deadline fails the step and does not run the handler again.",
        "A LocalHandlerRetry that retries every exception does not retry a deferral.",
        "JobDeferredException refuses a null, blank or over-256-character reason."
      ],
      "instructions": "Run Bifrost.Services.Tests with the tree-node filter for LocalWorkflowRunnerCompensationTests.",
      "parallelizable": false
    },
    {
      "id": "T-05",
      "title": "Carry a worker deferral through the trusted runner",
      "implements": ["DR-6"],
      "blockedBy": ["T-02"],
      "files": [
        "src/Bifrost.Durable/Workflow/Supervisor/Runner/TrustedWorkerRunner.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/Runner/TrustedWorkerIsolation.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/DurableWorkerHandlers.cs",
        "src/Bifrost.WorkerRunner.Hosting/README.md",
        "tests/installed-durable-worker/TestProvider.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Runner.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "A timed start deferral returned before acceptance reaches the HTTP client with its time and reason, and no container is created.",
        "An untimed start deferral reads as Unknown.",
        "A lookup deferral of a running launch reaches the HTTP client with its time, reason and no external reference."
      ],
      "instructions": "Run the runner host over loopback HTTPS against PostgreSQL with the fake isolation backend.",
      "parallelizable": false
    },
    {
      "id": "T-04",
      "title": "Document the deferral rules",
      "implements": ["DR-5"],
      "blockedBy": ["T-01", "T-02", "T-03", "T-05"],
      "files": [
        "src/Bifrost.Durable/README.md",
        "src/Bifrost/Execution/JobDeferredException.cs",
        "CHANGELOG.md",
        "docs/designs/2026-12-10-deferral-after-start.md"
      ],
      "testFiles": [],
      "riskTier": "low",
      "boundaryTouching": false,
      "testLayer": "unit",
      "acceptance": [
        "The README and changelog state lookup deferral with its identity gate, CallTimeout, and JobDeferredException in process, in the local runner and in an out-of-process worker; no text says a lookup deferral always reads as Unknown or that an out-of-process deferral fails the attempt."
      ],
      "instructions": "Grep the README and changelog for the old lookup rule.",
      "parallelizable": false
    }
  ],
  "decisions": [
    { "id": "D-1", "question": "Accept a Deferred lookup only with an explicit NothingSent flag?", "default": "No flag: gate on a Reserved launch with no provider identity.", "status": "answered", "answer": "No flag, gate on identity.", "tier": "fork", "contrast": { "input": { "call": "LookupAsync", "state": "Deferred", "externalReference": null }, "optionA": "Accept the deferral with the identity and phase gate.", "optionB": "Accept it only when the observation sets NothingSent = true." }, "appliesTo": ["DR-1"], "round": 1 },
    { "id": "D-2", "question": "Let a launcher's own call timeout exceed half the heartbeat lease?", "default": "Keep it under half the lease.", "status": "answered", "answer": "Keep it under half the lease.", "tier": "fork", "contrast": { "input": { "heartbeatLease": "30s", "callTimeout": "90s" }, "optionA": "Refuse the launcher at construction.", "optionB": "Accept it and renew the claim's lease apart from the call." }, "appliesTo": ["DR-2"], "round": 1 },
    { "id": "D-3", "question": "Include handler deferral for out-of-process isolated workers in this PR?", "default": "In-process and local only; an out-of-process deferral reads as a failure, documented.", "status": "answered", "answer": "Also the isolated runner: carry the deferral through the trusted worker runner protocol.", "tier": "fork", "contrast": { "input": { "worker": "out-of-process", "throws": "JobDeferredException" }, "optionA": "The attempt fails, as documented.", "optionB": "Extend the worker runner protocol to report a deferral." }, "appliesTo": ["DR-6", "DR-5"], "round": 1 },
    { "id": "D-4", "question": "Handler deferral API: throw JobDeferredException, or a result wrapper or recording context method?", "default": "Throw a sealed JobDeferredException(retryAt, reason); no handler interface change and the attempt context stays immutable.", "status": "approved", "tier": "recommended", "appliesTo": ["DR-3", "DR-4"], "round": 1 },
    { "id": "D-5", "question": "Local runner: operation key and invocation id for a rerun after a deferral.", "default": "A fresh invocation id and an operation key suffixed with the deferral count.", "status": "delegated", "appliesTo": ["T-03"], "round": 1 }
  ]
}
```
