# A step that waits to retry gives back its tenant place

Date: 2026-12-10. Status: proposed. Source: the consumer report on 4.1.0-rc.7 (gap A3, observation 1, upstream ask 1), checked against `main` at 5b386522.

## Design & Rationale

### Problem Statement

On the PostgreSQL allocator, a step whose supervised retry is scheduled keeps its place in the tenant's running limit. The supervisor closes the failed launch with `RetryAt` and keeps the intent allocated (`work_id` set, `outcome_kind` null). It mirrors the time into `intent.supervisor_retry_at` (`SupervisorStore.RecordSupervisorStateAsync`). Every grant path counts all allocated intents with no outcome toward `AllocationLimits.PerTenant` and the fairness-key limit: the `activity` CTEs in `PostgresAllocator.WorkflowPending.cs`, the capacity checks in `PostgresAllocator.cs` and `PostgresAllocator.Batch.cs`, and the dispatcher queries in `PostgresWorkDispatcher.cs`. `DurableTenantCounts` already reports the same intent as retry-scheduled, not running, and `PostgresWorkerDemandSource` already leaves it out of worker demand.

In the consumer's Test environment, two steps that failed on a deterministic data error blocked their tenant's three healthy runs for about 8 minutes with `PerTenant` 2. `RetryPolicy(MaxAttempts, Delay)` also has no way to end a failure that a retry cannot fix, so a deterministic error spends the full retry budget while it holds the place.

The invariants that apply: **U-1** (the change is durable behavior, so it lives in `Bifrost.Durable`; `src/Bifrost` gets no Wolverine or Marten dependency), **U-6** (any new type is sealed), **U-7** (launch documents are replaced, never mutated), **U-9** (new public surface is tracked in the PublicAPI baselines, follows FDG, and changes behavior as a clean break with no compatibility shim).

### Chosen Approach

Treat a retry that is not yet due like work that holds no worker: it gives back its tenant and fairness-key place. Once its time comes, it counts again, so a due retry has the first claim on the next free place and new grants cannot starve it. Separately, give the step a runtime way to say that a failure is final, so the supervisor ends the work at once through the failure edge. Neither change alters the compiled graph, so neither changes a graph digest or an activation.

### DR-1: A scheduled retry does not count toward the tenant or key running limit

Source: report A3 and ask 1, part 1; `PostgresAllocator.WorkflowPending.cs` activity CTEs; `DurableTenantCounts.cs:41-55`.

Every PostgreSQL grant path that counts active work against `AllocationLimits.PerTenant` or `DurableFairnessLimits` leaves out an intent whose `supervisor_retry_at` is later than the database clock. A retry whose time has come counts again. The pool-wide active limit (`AllocationLimits.Pool`) and the pending limits do not change. The batch grant and handoff functions live in allocator migrations, so a new allocator migration re-declares them with the predicate. Relaxed-priority pools keep tenant and key activity in the trigger-kept `pool_shard_key.active_count`; the migration moves that counter when a retry is parked and recounts it once. A counter cannot see time pass, so the supervisor clears the retry mark when it sees a due retry, and in those pools a due retry counts again at that next supervisor look. One shared SQL predicate expresses "holds a tenant place", and an architecture or unit check fails when a grant path counts tenant activity without it.

**Acceptance criteria:**
- Given `PerTenant` 2, two allocated intents of tenant T with `supervisor_retry_at` in the future, and a pending visit of T, when the dispatcher grants, then the pending visit is granted.
- Given the same state with one retry whose time has passed, when the dispatcher grants, then one more visit of T is granted and no second one.
- Given a fairness key limit of 1 and a retry-scheduled intent on that key, when the dispatcher grants, then a pending visit on the same key is granted.
- Given every grant path of the PostgreSQL allocator and dispatcher, when the check runs, then each tenant and key activity count uses the shared predicate.

### DR-2: A due retry starts only when its tenant has a place

Source: report ask 1, "re-check the tenant limit when the retry becomes due, as for a new grant".

When a retry comes due, the supervisor reserves the next launch only if the tenant's counted activity in the pool, including the retry itself, is at most `PerTenant`, and the same for its fairness key. Otherwise the launch stays closed with its due `RetryAt`, the claim is released, and the supervisor looks again on a later poll. Because the due retry counts as active, the dispatcher grants no new work to that tenant while the retry waits, so the retry gets the next place that frees. A wait for a place spends no attempt, no dependency token and no permit. A retry that waits past the external deadline ends as the supervisor ends any retry past that deadline today.

**Acceptance criteria:**
- Given `PerTenant` 1, a retry-scheduled step S of tenant T, and a second step of T granted while S waited, when S comes due, then S does not launch, its attempt count does not change, and T is not over its limit.
- Given the state above, when the second step completes, then S launches on a later poll before any new visit of T is granted.
- Given a retry that comes due while its tenant has a free place, when the supervisor polls, then it launches as it does today.

### DR-3: A step can end with a final failure that skips its retries

Source: report A3 and ask 1, part 2; `RetryPolicy` in `WorkflowDefinition.cs:158`; `SupervisorStore.CloseAsync` retry decision.

A handler or launcher can report that a failure is final. An in-process `IJobHandler` throws a new sealed exception type (name chosen in review, for example `FinalStepFailureException`) whose message becomes the bounded outcome reason. The type lives in `Bifrost.Execution` in the core package, because step libraries reference only `LevelUp.Bifrost`; it has no Wolverine or Marten dependency (U-1), and only `Bifrost.Durable` acts on it. An isolated launcher returns a failed `IsolatedWorkerObservation` marked final. The supervisor then closes the launch `Failed` with no `RetryAt`, whatever attempts remain and whatever the effect reconciler would allow, and the step's failure edge runs. A final failure does not bypass effect reconciliation: when the reconciler does not answer `SafeToRetry`, the work still goes to review. Event 1210 and the launch span record that the failure was final. `RetryPolicy` and the compiled graph do not change.

**Acceptance criteria:**
- Given a step with `RetryPolicy(5, 1 minute)` whose in-process handler throws the final failure exception on attempt 1, when the supervisor closes the launch, then the work ends `Failed` with the exception message as reason, no retry is scheduled, and the Flow follows the failure edge.
- Given a routed launcher that returns a final failed observation and a reconciler that answers `SafeToRetry`, when the launch closes, then the work ends `Failed` with no retry.
- Given a final failure whose reconciler answers `Occurred`, when the launch closes, then the work goes to review as today.
- Given a handler that throws any other exception, when the launch closes, then retries behave as today.

### DR-4: Documentation and release notes

Source: report ask 1, and N5 (consumers read source to learn what an rc holds).

`CHANGELOG.md` records the two behavior changes under `[Unreleased]`. The Durable documentation that describes tenant limits and retries states that a scheduled retry gives back its tenant place, that a due retry waits for one, and how to end a step with a final failure. The workaround in the report (return the cause as a result and wait in a Flow `Delay`) is named as no longer needed for this purpose.

**Acceptance criteria:**
- Given the changelog and the Durable docs, when a host author reads them, then each change, the new exception type and the final observation are described with an example.

### Technical Design

- `PostgresAllocator`: one internal SQL fragment, for example `HoldsTenantPlace(alias)`, that reads `outcome_kind IS NULL AND (supervisor_retry_at IS NULL OR supervisor_retry_at <= clock_timestamp())`. Every `activity` CTE and every tenant or key capacity count uses it. Pool-wide counts keep `outcome_kind IS NULL`. The existing index on allocated intents covers the extra column read; the build measures the grant query plans in the allocator tests.
- `SupervisorStore.BeginAsync`: before it reserves a launch for a due retry (`last.RetryAt <= now`), it reads the tenant and key activity with the same predicate under the claim's transaction and returns `SupervisorDisposition.Waiting` when the tenant is over its limit. The route's `AllocationLimits` are available from the visit's route.
- `IsolatedWorkerObservation` gains a final-failure marker on the failed state. `InProcessWorkerLauncher` maps the new exception to that observation. `AttemptSupervisor` carries the marker to `SupervisorStore.CloseAsync`, which sets `RetryAt` to null when the reconciler allows a retry and the failure is final.
- PublicAPI baselines of `Bifrost` record the new exception type, and those of `Bifrost.Durable` record the observation member.

### Integration Points

- Consumer hosts with in-process steps (the report's host) can drop the "wait in a Flow `Delay`" workaround for transient faults, and can throw the final exception instead of returning a fault result.
- Issue #465 (in-process steps without the supervisor) will need the same two rules on its new path. This design states the rules; #465 implements them there.
- `DurableTenantCounts` already reports retry-scheduled work apart from running work, so its numbers now match what admission counts.

### Alternatives considered

- A host option such as `AllocationLimits.RetryHoldsPlace` (default true). Rejected for the default because U-9 prefers a clean break before 4.1 GA, and no host depends on a retry keeping its place. Kept as decision D-2.
- A `RetryOn` filter on the authored `RetryPolicy` with a host classifier. Rejected because it changes the compiled graph and its digest, so every adopting host needs a full drain (gap H6), and the step already knows whether its failure is final. Kept as decision D-3.
- Letting a due retry launch over the tenant limit. Simpler, but a tenant can then run up to `PerTenant` plus its parked retries at once. Kept as decision D-1.

## Decomposition

```remit-plan-v1
{
  "version": 1,
  "requirements": [
    "DR-1",
    "DR-2",
    "DR-3",
    "DR-4"
  ],
  "tasks": [
    {
      "id": "T-01",
      "title": "Leave future retries out of tenant and key activity in every grant path",
      "implements": [
        "DR-1"
      ],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Durable/Allocation/PostgresAllocator.WorkflowPending.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.Batch.cs",
        "src/Bifrost.Durable/Allocation/PostgresWorkDispatcher.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.Fairness.cs",
        "src/Bifrost.Schema/Allocator/Migrations/20261204000028_ScheduledRetryFreesTenantPlace.cs",
        "src/Bifrost.Schema/StoreDefinition.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/PostgresAllocatorTests.RetryPlace.cs",
        "tests/Bifrost.Durable.Tests/StoreMigrationModelTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "A pending visit of a tenant at PerTenant is granted when the tenant's allocated intents all have a future supervisor_retry_at.",
        "A due retry counts again: with one due and one future retry at PerTenant 2, exactly one more visit is granted.",
        "A fairness-key limit of 1 does not block a pending visit when the only active intent on that key has a future retry.",
        "A check fails when a grant path counts tenant or key activity without the shared predicate.",
        "In a relaxed-priority pool, a parked retry frees its tenant and key counter place, and the counter is restored when the supervisor clears the mark of a due retry."
      ],
      "instructions": "Add one internal SQL predicate for holding a tenant place and use it in every activity CTE and tenant or key capacity count. Keep pool-wide counts unchanged. Test against PostgreSQL with each dispatch mode the allocator supports (FIFO, rank, rotated exact, rotated relaxed, and the batch path). Add allocator migration 28 (27 belongs to a parallel branch; renumber at merge if needed) that re-declares the batch grant and handoff functions and log_admitted_work with the predicate and recounts pool_shard_key.active_count.",
      "parallelizable": true
    },
    {
      "id": "T-02",
      "title": "Hold a due retry until its tenant has a place",
      "implements": [
        "DR-2"
      ],
      "blockedBy": [
        "T-01"
      ],
      "files": [
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorStore.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/AttemptSupervisor.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.WorkflowPending.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.RetryPlace.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "With PerTenant 1, a due retry whose tenant is full does not launch, and its attempt number, dependency tokens and permits do not change.",
        "When the tenant's other step completes, the waiting retry launches before any new visit of the tenant is granted.",
        "A due retry with a free place launches as before.",
        "When the supervisor sees a due retry it clears intent.supervisor_retry_at, so counter-based pools count it again."
      ],
      "instructions": "In the begin path, check tenant and key activity with the T-01 predicate before reserving a launch for a due retry, and return Waiting when over the limit. Drive the scenario end to end through the durable coordinator and supervisor on PostgreSQL.",
      "parallelizable": false
    },
    {
      "id": "T-03",
      "title": "End a step at once on a final failure",
      "implements": [
        "DR-3"
      ],
      "blockedBy": [],
      "files": [
        "src/Bifrost/Execution/NonRetryableJobException.cs",
        "src/Bifrost/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/Workflow/DurableTracing.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorContracts.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorDocuments.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/InProcessWorkerLauncher.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/AttemptSupervisor.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorStore.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.FinalFailure.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Supervisor.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "An in-process handler that throws the final failure exception on attempt 1 of RetryPolicy(5, 1 minute) ends the work Failed with its message as reason and runs the failure edge with no retry.",
        "A routed launcher's final failed observation with a SafeToRetry reconciler ends the work Failed with no retry.",
        "A final failure whose reconciler answers Occurred goes to review.",
        "Any other exception retries as before."
      ],
      "instructions": "Add a sealed exception type in Bifrost.Execution (core package) and a final marker on the failed observation, carry it to the close decision, and record it on event 1210 and the launch span. Track the new public surface in the PublicAPI.Unshipped.txt files of both packages, for each target framework.",
      "parallelizable": true
    },
    {
      "id": "T-04",
      "title": "Document the retry place and final failures",
      "implements": [
        "DR-4"
      ],
      "blockedBy": [
        "T-02",
        "T-03"
      ],
      "files": [
        "CHANGELOG.md",
        "docs/src/content/docs/guide/dispatch-policy.md"
      ],
      "testFiles": [],
      "riskTier": "low",
      "boundaryTouching": false,
      "testLayer": "acceptance",
      "acceptance": [
        "The changelog and the Durable docs describe both behavior changes, the exception type and the final observation, with an example."
      ],
      "instructions": "Add the changelog entries under [Unreleased] and update the page that describes tenant limits and retries.",
      "parallelizable": false
    }
  ],
  "decisions": [
    {
      "id": "D-1",
      "question": "A3: when a parked retry comes due but its team is full, what happens? A: wait for a free place. B: launch over the limit.",
      "default": "A: wait for a free place.",
      "status": "answered",
      "answer": "A: The due retry counts again and blocks new grants for that tenant, so it takes the next free place. The tenant never runs over PerTenant.",
      "tier": "fork",
      "contrast": {
        "input": {
          "perTenant": 1,
          "dueRetries": 1,
          "running": 1
        },
        "optionA": "The due retry waits, counted, until the running step ends.",
        "optionB": "The due retry launches at once; the tenant briefly runs 2.",
        "frame": "A due retry with a free place launches the same way in both."
      },
      "appliesTo": [
        "DR-2"
      ],
      "round": 1
    },
    {
      "id": "D-2",
      "question": "A3: should freeing the place on retry always apply, or be an opt-in host setting?",
      "default": "A: always, as a clean break.",
      "status": "answered",
      "answer": "A: Always, with no setting. The changelog notes the change.",
      "tier": "fork",
      "contrast": {
        "input": {
          "hostSetting": "none"
        },
        "optionA": "Every PostgreSQL host frees the place on a scheduled retry.",
        "optionB": "Only hosts that set AllocationLimits.RetryHoldsPlace=false free it.",
        "frame": "Work with no scheduled retry counts the same in both."
      },
      "appliesTo": [
        "DR-1"
      ],
      "round": 1
    },
    {
      "id": "D-3",
      "question": "A3: how should a step stop retries on a failure a retry cannot fix? A: the step reports a final failure. B: a RetryOn filter on RetryPolicy.",
      "default": "A: the step reports a final failure.",
      "status": "answered",
      "answer": "A: The handler throws a new sealed exception, or the launcher returns a failed observation marked final. The graph and its digest do not change.",
      "tier": "fork",
      "contrast": {
        "input": {
          "retry": "RetryPolicy(5, 1 minute)",
          "fault": "final"
        },
        "optionA": "The step signals final at runtime; no graph change.",
        "optionB": "The catalog declares RetryOn with a host classifier; the graph digest changes.",
        "frame": "A non-final fault retries the same in both."
      },
      "appliesTo": [
        "DR-3"
      ],
      "round": 1
    },
    {
      "id": "D-4",
      "question": "Final failure: what is the new exception type called?",
      "default": "FinalStepFailureException, or a better FDG name found in review.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": [
        "T-03"
      ],
      "round": 1
    },
    {
      "id": "D-5",
      "question": "Due retry waiting for a place: when does the supervisor look again?",
      "default": "On the next supervisor poll.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": [
        "T-02"
      ],
      "round": 1
    },
    {
      "id": "D-6",
      "question": "Relaxed-priority pools count tenant work in trigger-kept counters, and the batch grant functions live in allocator migrations. Cover them too?",
      "default": "A: cover them with a new allocator migration.",
      "status": "answered",
      "answer": "A: Add an allocator migration that re-declares the batch grant and handoff functions with the predicate and moves the counter when a retry is parked. The supervisor clears the retry mark when it sees a due retry, so in those pools a due retry counts again on its next supervisor look.",
      "tier": "fork",
      "contrast": {
        "input": {
          "pool": "relaxed priority, PerTenant 2",
          "retries": "2 parked, then 1 comes due"
        },
        "optionA": "Migration covers batch and counter paths; due retry counts again at the next supervisor look.",
        "optionB": "Only query-based paths change; relaxed pools keep holding the place.",
        "frame": "Exact, FIFO and rank pools behave the same in both."
      },
      "appliesTo": [
        "DR-1",
        "T-01",
        "T-02"
      ],
      "round": 1
    }
  ]
}
```
