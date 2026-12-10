# Close the rc.7 host configuration asks

Date: 2026-12-10. Status: proposed. Source: the consumer report for 4.1.0-rc.7, section 3.1 (H1, H4, H5, H7), section 3.3 (A1 residual) and section 5 (Ask 7 and Ask 12). Related: issue #464 (Npgsql session reset on Bifrost data sources). Base: `main` at 5b38652.

## Design & Rationale

### Problem Statement

A consumer host on two replicas reports five small host gaps in 4.1.0-rc.7. Each one has a host workaround:

- **H1.** A host that builds its own `NpgsqlDataSource` (one source shared by its stores, Bifrost and Quartz, with a refreshed Entra token) gets no Bifrost Npgsql defaults. `ApplyDefaultDataSourceSettings` is internal (`DurableWorkflowRegistration.cs:485-512`), so the host copies the auto-prepare values by hand. It also copies the early return on `NoResetOnClose`, which issue #464 calls a bug.
- **H5.** The `DurableVirtualPriority` offsets of a pool are pinned when the pool is first configured. The pool row stores them as `virtual_policy`, and every admission compares them (`PostgresAllocator.WorkflowPending.cs:120-152, 802, 825, 939`). No API changes them. A new `InteractiveBoost` or `BatchPenalty` needs a new physical pool.
- **H4.** `WithBifrostTelemetry` needs `IResourceWithEnvironment` (`BifrostAspireExtensions.cs:108-109`). A deployment model that publishes the service as a template passes the names as template parameters instead.
- **H7.** A stopping host does not give its claims back. `SupervisorPollingService` ends on the stop token (`:65-88`). The in-process launcher only cancels its launches on dispose (`InProcessWorkerLauncher.cs:168-169`). Another replica waits a full heartbeat lease (30 s in the report, 39 s observed) before it reclaims each step.
- **A1 (residual).** Class watermarks apply only to the pool-wide pending ceiling (`PostgresAllocator.WorkflowPending.cs:24-32, 738`). The tenant ceiling has no class (`:739`). A start for a batch job is accepted when the tenant is near its pending limit, where the host wants `429`.

The invariants that apply: **U-1** (durable behavior lives only in `Bifrost.Durable`), **U-6** (sealed types, composition), **U-7** (immutable records), **U-9** (FDG and Microsoft.Extensions conventions, PublicAPI baselines for every new member, no `[Obsolete]` shims). No change touches the DSL, the generators, the ontology or Contracts, so U-2, U-3, U-4, U-5 and U-8 do not apply.

### Chosen Approach

Each requirement is additive public surface or a change inside `Bifrost.Durable` that keeps the stored schema. No migration is needed: the pool row already stores `virtual_policy` as text.

### DR-1: Public data-source defaults (H1)

Source: report section 3.1 row H1, Ask 12 H1; issue #464 scope bullet 2.

Add `public static NpgsqlDataSourceBuilder ApplyBifrostDefaults(this NpgsqlDataSourceBuilder builder)` to `DurableWorkflowRegistration`. It applies the same defaults that the connection-string overloads apply, through the same internal method, so a later change of the defaults (issue #464) reaches both paths. It sets `MaxAutoPrepare = 64` unless the connection string sets it, and `AutoPrepareMinUsages = 2` unless the connection string sets it or auto-prepare is off. It returns the same builder for chaining.

The method keeps the skip on `NoResetOnClose`. That skip is deliberate and tested: `NoResetOnClose` marks a transaction-pooling proxy, where Bifrost does not turn on auto-prepare (`DurableDefaultAlignmentTests`). Issue #464 changes that rule together with the `NoResetOnClose` default in 4.2.0, and the public method follows it because it calls the same internal method. See decision D-1. The factory overload remarks point to the new method.

**Acceptance criteria:**

- A builder without explicit settings gets `MaxAutoPrepare = 64` and `AutoPrepareMinUsages = 2`.
- A builder whose connection string sets either value keeps that value.
- A builder with `No Reset On Close=true` is left unchanged, as the connection-string overloads leave it.
- `MaxAutoPrepare=0` in the connection string leaves `AutoPrepareMinUsages` alone.

### DR-2: Change the ordering offsets of a pool (H5)

Source: report section 3.1 row H5, Ask 12 H5, section 7.5 "Pool ordering".

Add `ChangeBifrostPoolOrderingAsync(this IServiceProvider services, string pool, DurableVirtualPriority replacement, CancellationToken cancellationToken = default)` in a new `DurablePoolAdministration` class, the same shape as `ChangeBifrostDependencyQuotaAsync`:

1. The calling host must already declare the replacement: every route of the physical pool in its `DurableDispatchRoutes` has `Limits.VirtualPriority == replacement`, and the host has at least one route on that pool. Otherwise the call throws `InvalidOperationException` ("Register the replacement ordering on the deployment host before changing it.").
2. In one transaction, the call locks the pool row and replaces `virtual_policy` with the replacement identity. It changes only a pool whose stored policy is a `DurableVirtualPriority` with the same `PoolWide` value. It refuses a pool that is FIFO, uses absolute priorities, has no stored ordering yet, or changes `PoolWide`: those change how the stored rows rank, not only the offset.
3. A call with the stored value is a no-op.

Reservations already pending keep the virtual time they got at reservation. New reservations use the new offsets. Live hosts that still declare the old offsets refuse admission to the pool with the existing "different priority topology" error, as any host with a mismatched ordering does today. The rollout order is: deploy the new host, call the change from it, then retire the old hosts.

**Acceptance criteria:**

- On a configured virtual-priority pool, the change makes admissions with the replacement offsets succeed and admissions with the old offsets fail with the topology error.
- The call throws when the host does not declare the replacement on every route of the pool.
- The call throws for a FIFO pool, an absolute-priority pool, an unconfigured pool and a `PoolWide` change, and leaves the row unchanged.
- A pending reservation keeps its stored virtual time across the change.

### DR-3: Telemetry names for a template resource (H4)

Source: report section 3.1 row H4, Ask 12 H4.

Close H4 as accepted. Since rc.7 the experimental OTLP variables are set only in run mode, and `BifrostTelemetry.MeterNames` and `ActivitySourceNames` give the names without Aspire. A template resource takes them as two parameters in one line each. Document this in the `Bifrost.Aspire` README with a short example, and add no public member. See decision D-2.

**Acceptance criteria:**

- The `Bifrost.Aspire` README shows how to pass the meter and activity source names to a resource without an environment.

### DR-4: Give claims back on a graceful stop (H7)

Source: report section 3.1 row H7, Ask 7, observation 3.

`SupervisorPollingService` overrides `StopAsync`. After the poll loop ends, it:

1. Cancels the running launches of the `InProcessWorkerLauncher`, when the host registers one, and waits for them to end, for at most five seconds and never past the host's shutdown token.
2. Expires the leases of the claims it still owns in one statement: `lease_expires_at = clock_timestamp()` where the row still has the owned `lease_id`, a live lease and no outcome. A lease that another host already took is not changed.

The release skips the claims only when an in-process launch is still running after the wait (the handler ignores cancellation). Those claims keep their leases and lapse as they do today, so a new replica never starts a second copy beside a running handler in the same process. A launch on an isolated runner keeps running; the next owner finds it with a lookup, as after a lease lapse today. A failure in the release is logged and never fails the stop.

**Acceptance criteria:**

- After a graceful stop, another supervisor claims the stopped host's work on its next poll, without waiting for the lease.
- An in-process launch that was running is cancelled before its lease is expired.
- When an in-process handler ignores cancellation, the leases are kept.
- A claim whose lease another host already holds is not changed.

### DR-5: Per-tenant class watermarks (A1)

Source: report section 3.3 row A1 (residual), Ask 12 A1.

Add `WorkflowPendingLimits.TenantClassWatermarks` (`DurableClassWatermarks?`, default null). When set, the tenant ceiling at reservation is the lower of the route ceiling (`RoutePerTenant ?? PerTenant`) and the watermark fraction of `PerTenant` for the request's work class, at least 1. Route validation checks the watermarks as it does `ClassWatermarks`. Like `ClassWatermarks`, the fractions are not stored, so every dispatcher of a pool must configure the same values. A rejected start returns the existing `Full` disposition (`Rejected(Full)` on start).

**Acceptance criteria:**

- With `PerTenant = 10` and batch watermark 0.5, a tenant's sixth pending batch reservation is rejected and its sixth interactive reservation is accepted.
- Without the property, admission is unchanged.
- A route with invalid tenant watermarks fails validation.
- The ceiling is never below 1 and never above the route ceiling.

## Decomposition

```remit-plan-v1
{
  "version": 1,
  "requirements": ["DR-1", "DR-2", "DR-3", "DR-4", "DR-5"],
  "tasks": [
    {
      "id": "T-01",
      "title": "Make the Bifrost data-source defaults public",
      "implements": ["DR-1"],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Durable/Workflow/DurableWorkflowRegistration.cs",
        "src/Bifrost.Durable/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "tests/Bifrost.Durable.Tests/DurableDataSourceFactoryTests.cs"
      ],
      "testFiles": ["tests/Bifrost.Durable.Tests/DurableDataSourceFactoryTests.cs"],
      "riskTier": "medium",
      "boundaryTouching": true,
      "testLayer": "unit",
      "acceptance": [
        "A builder without explicit settings gets MaxAutoPrepare 64 and AutoPrepareMinUsages 2.",
        "Explicit connection-string values are kept.",
        "A builder with No Reset On Close=true is left unchanged.",
        "MaxAutoPrepare=0 leaves AutoPrepareMinUsages alone."
      ],
      "instructions": "Add the public ApplyBifrostDefaults extension on NpgsqlDataSourceBuilder that delegates to the internal ApplyDefaultDataSourceSettings over builder.ConnectionStringBuilder. Keep the NoResetOnClose skip. Point the factory overload remarks at the new method. Add PublicAPI entries for both target frameworks.",
      "parallelizable": false
    },
    {
      "id": "T-02",
      "title": "Change the ordering offsets of a configured pool",
      "implements": ["DR-2"],
      "blockedBy": ["T-01"],
      "files": [
        "src/Bifrost.Durable/Workflow/DurablePoolAdministration.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.PoolOrdering.cs",
        "src/Bifrost.Durable/Workflow/DurableDispatchRoutes.cs",
        "src/Bifrost.Durable/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "tests/Bifrost.Durable.Tests/PostgresAllocatorTests.PoolOrdering.cs"
      ],
      "testFiles": ["tests/Bifrost.Durable.Tests/PostgresAllocatorTests.PoolOrdering.cs"],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "After the change, admissions with the replacement offsets succeed and admissions with the old offsets fail with the topology error.",
        "The call throws when the host does not declare the replacement on every route of the pool.",
        "The call throws for FIFO, absolute-priority, unconfigured and PoolWide-changing pools and leaves the row unchanged.",
        "A pending reservation keeps its stored virtual time."
      ],
      "instructions": "Add DurablePoolAdministration.ChangeBifrostPoolOrderingAsync with the quota-change shape. Check the host routes of the physical pool, then in one transaction lock the pool row and update virtual_policy only from a v1 identity with the same PoolWide flag. Test against PostgreSQL with BIFROST_ALLOCATION_TEST_CONN.",
      "parallelizable": false
    },
    {
      "id": "T-03",
      "title": "Document telemetry names for template resources and the changelog",
      "implements": ["DR-3"],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Aspire/README.md",
        "CHANGELOG.md"
      ],
      "testFiles": [],
      "riskTier": "low",
      "boundaryTouching": false,
      "testLayer": "unit",
      "acceptance": [
        "The Bifrost.Aspire README shows how to pass the meter and activity source names to a resource without an environment.",
        "CHANGELOG.md lists the four host changes under Unreleased."
      ],
      "instructions": "Add a short README section with a parameter example that uses BifrostTelemetry.MeterNames and ActivitySourceNames. Add the changelog entries for DR-1, DR-2, DR-4 and DR-5.",
      "parallelizable": true
    },
    {
      "id": "T-04",
      "title": "Give claims back on a graceful stop",
      "implements": ["DR-4"],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorPollingService.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/InProcessWorkerLauncher.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.Supervision.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.GracefulStop.cs"
      ],
      "testFiles": ["tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.GracefulStop.cs"],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "After a graceful stop, another supervisor claims the work on its next poll without waiting for the lease.",
        "A running in-process launch is cancelled before its lease is expired.",
        "When an in-process handler ignores cancellation, the leases are kept.",
        "A claim whose lease another host holds is not changed."
      ],
      "instructions": "Override StopAsync in SupervisorPollingService. After base.StopAsync, stop the in-process launches through an internal shutdown method on InProcessWorkerLauncher bounded by five seconds and the stop token, then expire owned leases in one fenced UPDATE keyed on tenant, work id and lease id. Log and swallow release failures. Test against PostgreSQL with BIFROST_ALLOCATION_TEST_CONN.",
      "parallelizable": true
    },
    {
      "id": "T-05",
      "title": "Apply class watermarks to the tenant pending ceiling",
      "implements": ["DR-5"],
      "blockedBy": ["T-02"],
      "files": [
        "src/Bifrost.Durable/Allocation/PostgresAllocator.WorkflowPending.cs",
        "src/Bifrost.Durable/Workflow/DurableDispatchRoutes.cs",
        "src/Bifrost.Durable/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "tests/Bifrost.Durable.Tests/PostgresAllocatorTests.TenantClassWatermarks.cs",
        "tests/Bifrost.Durable.Tests/DurableDispatchRoutesTests.cs"
      ],
      "testFiles": ["tests/Bifrost.Durable.Tests/PostgresAllocatorTests.TenantClassWatermarks.cs", "tests/Bifrost.Durable.Tests/DurableDispatchRoutesTests.cs"],
      "riskTier": "medium",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "With PerTenant 10 and batch watermark 0.5, the sixth pending batch reservation of a tenant is rejected and the sixth interactive one is accepted.",
        "Without the property, admission is unchanged.",
        "A route with invalid tenant watermarks fails validation.",
        "The tenant ceiling is never below 1 and never above the route ceiling."
      ],
      "instructions": "Add WorkflowPendingLimits.TenantClassWatermarks and an internal TenantCeiling(PoolWorkClass) used by the reservation. Validate it with the route. Cover the ceiling arithmetic as a unit table and the reservation against PostgreSQL.",
      "parallelizable": false
    }
  ],
  "decisions": [
    {
      "id": "D-1",
      "question": "Should the public data-source helper keep skipping auto-prepare when NoResetOnClose is set?",
      "default": "Keep the skip and leave the change to issue 464.",
      "status": "answered",
      "answer": "Option A: keep the NoResetOnClose skip and leave the change to issue 464. Chosen by Reed on 2026-12-10.",
      "tier": "fork",
      "contrast": {
        "input": "A host builder with No Reset On Close=true calls ApplyBifrostDefaults.",
        "optionA": "No setting changes until issue 464 lands.",
        "optionB": "MaxAutoPrepare becomes 64 and AutoPrepareMinUsages becomes 2.",
        "frame": "A builder without NoResetOnClose gets the same defaults either way."
      },
      "appliesTo": ["DR-1", "T-01"],
      "round": 1
    },
    {
      "id": "D-2",
      "question": "Close the Aspire telemetry ask (H4) as accepted, or add a parameter-based overload?",
      "default": "Close it and document the parameter pattern.",
      "status": "answered",
      "answer": "Option A: close H4 as accepted and document the parameter pattern in the Aspire README. Chosen by Reed on 2026-12-10.",
      "tier": "fork",
      "contrast": {
        "input": "An AppHost resource that has template parameters and no environment.",
        "optionA": "The host passes BifrostTelemetry names as two parameters by hand, as the README shows.",
        "optionB": "The host calls WithBifrostTelemetryParameters with two parameter names.",
        "frame": "Resources with an environment keep WithBifrostTelemetry unchanged."
      },
      "appliesTo": ["DR-3", "T-03"],
      "round": 1
    },
    {
      "id": "D-3",
      "question": "During a pool ordering change, how should old hosts with the old offsets behave?",
      "default": "Old hosts refuse admission with the existing topology error until they are replaced.",
      "status": "answered",
      "answer": "Option A: old hosts refuse admission with the existing topology error until they are replaced. Chosen by Reed on 2026-12-10.",
      "tier": "fork",
      "contrast": {
        "input": "A live host declaring InteractiveBoost 5 s admits to a pool changed to InteractiveBoost 10 s.",
        "optionA": "The admission throws the different-priority-topology error.",
        "optionB": "The admission reads 10 s from the pool row and succeeds.",
        "frame": "Hosts that declare the stored offsets admit identically."
      },
      "appliesTo": ["DR-2", "T-02"],
      "round": 1
    },
    {
      "id": "D-4",
      "question": "Graceful stop: what happens to the leases when an in-process handler ignores cancellation?",
      "default": "Keep every lease and let it lapse, so no second copy starts beside a running handler.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": ["DR-4", "T-04"],
      "round": 1
    },
    {
      "id": "D-5",
      "question": "Per-tenant class watermarks: fraction of which limit?",
      "default": "A fraction of PerTenant, capped by RoutePerTenant when it is set, and at least 1.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": ["DR-5", "T-05"],
      "round": 1
    },
    {
      "id": "D-6",
      "question": "Pool ordering change with the stored value: error or no-op?",
      "default": "No-op, so a deployment can call it on every start.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": ["DR-2", "T-02"],
      "round": 1
    }
  ]
}
```
