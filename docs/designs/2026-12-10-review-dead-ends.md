# Close the review dead ends of a durable dispatch

Date: 2026-12-10. Status: proposed. Source: the consumer report for 4.1.0-rc.7 (gap rows N4, L9 and L12 in section 3, observation 2 in section 4, Asks 3 and 4 in section 5). Base: `main` at 5b38652.

## Design & Rationale

### Problem Statement

A consumer stopped two gather steps. Both went to `ReviewRequired`, and the plan read `Running` at `gather`. Three gaps work together:

- **N4.** A dispatch whose review edge has no target suspends its run (`CompiledJobCatalog.cs` `Handling`, `SuspendForReview`). The `onReviewRequired` reducer runs first when it exists (`ContinuationPlanner.cs` `Select`). Without it, the run state does not change, so the application cannot tell that the step waits for review. Nothing warns the author, and the semantics are not documented.
- **L9.** The stop SQL records `ReviewRequired` for any work that a worker ever leased (`PostgresAllocator.WorkStop.cs`, `ever_leased`), also when no supervisor launch exists. The effect-free rerun then needs a closed launch, and the launch-free rerun path takes only `Cancelled` work. A stop in the second between claim and launch leaves the run waiting for good.
- **L12.** When reviewed work has no effect case, nothing can record a final outcome for it. Compensation rollback needs a compensable effect. The effect journal needs a case. The only exit is an effect-free rerun, which restarts the step and needs an effect-free launch. For a step that cannot be rerun, the run never finishes. Unfinished runs count toward caller caps and stop a drain from reaching zero.

The invariants that apply: **U-1** (durable behavior lives only in `Bifrost.Durable`), **U-4** (domain words on the authoring surface), **U-5** (every new validation case has a stable id), **U-6** (sealed types), **U-7** (immutable records), **U-9** (FDG and Microsoft.Extensions conventions, PublicAPI baselines for every new member, clean breaks with no `[Obsolete]` shims).

### Chosen Approach

Make the review outcome visible at compile time, stop recording review where no worker could have acted, and give operators one revision-checked action that ends reviewed work that has no effect case. Each action reuses the existing stop audit and continuation paths, so the run takes its authored failure or cancel edge with no new continuation semantics.

### DR-1: A dispatch that suspends for review without a reducer gets a warning (N4)

Source: report gap N4, Ask 3 (2); `CompiledJobCatalog.cs` `Handling`; `ContinuationPlanner.cs` `Select`; `WorkflowValidator.cs` `BF103`.

The service catalog generator reports a new warning, `BF113`, at each dispatch of a C# catalog workflow whose `ReviewRequired` edge has no target and no reducer. This is exactly the case where the run suspends and its state does not change. A dispatch that routes review to an approval, or that has an `onReviewRequired` reducer, gets no warning. Workflows from an imported `.service.json` module get no warning, because the author cannot change them in this compilation. The diagnostic follows the normal Roslyn rules, so a host can lower or suppress it with `.editorconfig` or `NoWarn`. The Durable README and the workflow reference page state the review semantics: the reducer runs, the run stays suspended until an operator acts, and which actions end it.

**Acceptance criteria:**
- Given a Flow dispatch with no `onReviewRequired` and no `ifReviewRequired`, when the catalog compiles, then the generator reports warning `BF113` at that dispatch and still emits the catalog.
- Given the same dispatch with an `onReviewRequired` reducer, or with review routed to an approval, when the catalog compiles, then no `BF113` is reported.
- Given a route-style `Dispatch` node with no `OnReviewRequired`, when the catalog compiles, then `BF113` is reported for that node.

### DR-2: A stop before the first launch records Cancelled (L9)

Source: report gap L9, Ask 4; `PostgresAllocator.WorkStop.cs`; `DurableRemoteJobAdmission.WorkStop.cs`; `SupervisorStore.cs` `ClaimAsync` and `ReserveOnceAsync`; `DurableCoordinator.WorkRerun.cs` cancelled path; Reed's decision D-2.

Work can be leased by the attempt supervisor, by `PostgresWorkDispatcher`, or by a raw `PostgresAllocator.ClaimAsync`. Only the supervisor records launches, so the absence of a launch proves nothing for the other two. The allocator therefore records lease provenance. Allocator migration 27 adds `intent.supervised_lease` and `intent.foreign_leased`. Every supervisor claim writes its lease ID to `supervised_lease` in the same `UPDATE` that grants the lease, so it costs no extra statement. A trigger sets `foreign_leased` whenever a lease or fast lease is granted that is not the supervisor's lease. New rows start with `false`. Existing rows stay `NULL` (unknown), so they keep the current behavior.

The stop already holds the scope generation lock (`ObserveVisitAsync`) when it records an outcome, and the supervisor reserves a launch under the same lock after it renews its lease. The stop reads the launch documents of the work under that lock. It records `Cancelled` when no launch exists and `foreign_leased` is `false`, also when a supervisor lease is live or expired. It clears the lease, so the supervisor's later reservation fails its renewal and launches nothing. In every other case the stop keeps its current rule. The cancelled stop takes the run's cancel edge, as a stop before the first lease does now. The launch-free rerun accepts this cancelled work with the same proof. Compensation stops keep their current rule.

**Acceptance criteria:**
- Given work that a supervisor claimed but did not launch, with its lease live or expired, when an operator stops it, then the outcome is `Cancelled`, the lease is gone, and a later reservation by that supervisor reports the lease lost and launches nothing.
- Given work that a raw allocator claim or a batch dispatcher leased, when an operator stops it, then the outcome stays `ReviewRequired`.
- Given work with a reserved or closed launch, when an operator stops it, then the outcome stays `ReviewRequired`.
- Given the cancelled stop of supervisor-claimed, never-launched work, when an operator issues a cancelled-work rerun, then the replacement is issued.

### DR-3: Operators can fail or cancel reviewed work that has no effect case (L12)

Source: report gap L12, Ask 3 (3); `DurableCoordinator.Compensation.cs`; `WorkflowEffectJournal.Review.cs` `CompleteAsync`; `DurableOutcomeWriter.DecideInTransactionAsync`.

A new opt-in operator action resolves reviewed work. `IRemoteJobWorkReviewResolution.ResolveReviewAsync` takes the job, work ID, decision ID, expected outcome revision, resolution (`Fail` or `Cancel`) and reason. The Durable implementation records `Failed` or `Cancelled` through `DurableOutcomeWriter.DecideInTransactionAsync`, so the coordinator runs the dispatch's failure or cancel edge and its reducer, exactly as for an effect-review decision. It requires all of these, under the scope generation lock:

- The current outcome is `ReviewRequired` at the expected revision, and the visit waits in review.
- The visit has no effect case of any kind. Work with an effect case goes through effect review instead.
- No rerun was issued for the work.
- No launch of the work is open. The newest launch is closed, or there is none.
- The application's `IRemoteWorkflowWorkReviewAccess` allows the exact request, after the normal visit read check.

The decision ID is the idempotency key: the same actor, reason, revision and resolution replay the original receipt, and anything else is a conflict. The receipt is the existing `JobActionAuditV1`, so the action audit route reads it back. `MapBifrostWorkReviewResolution()` maps `POST .../actions/{decisionId}/revisions/{expectedRevision}/fail` and `.../cancel` with a JSON string reason, and `BifrostWorkReviewClient` calls them. Statuses map to HTTP as follows: recorded 200, not found 404, conflict 409, ineligible 422.

**Acceptance criteria:**
- Given reviewed work with no effect case and a closed or absent launch, when an authorized operator fails it at the current revision, then the outcome is `Failed`, the run takes the dispatch's failure edge, and the run ends.
- Given the same work, when the operator cancels it instead, then the outcome is `Cancelled` and the run takes the cancel edge.
- Given reviewed work with an effect case, when an operator resolves it, then the answer is ineligible and nothing is written.
- Given reviewed work whose newest launch is still open, when an operator resolves it, then the answer is conflict and nothing is written.
- Given a repeated request with the same decision, actor, reason, revision and resolution, then the original receipt returns; given a different reason or resolution, then the answer is conflict.

### Technical Design

`BF113` is checked in `ServiceDeclarationPipeline.CompileRoutes` over the compiled graph, after the catalog compiled. It walks the dispatch nodes of each workflow that has a C# location and reports at the node location from `WorkflowNodeLocations`, falling back to the workflow location. In-repository catalogs, samples and tests that trip it get a reducer or an explicit review target where the test is about something else, and generator tests that assert an empty diagnostic list keep asserting no errors.

The stop change adds one argument to `PostgresAllocator.RequestStopAsync`: `neverLaunched`. The SQL records outcome kind 3 when it is set and `foreign_leased` is `false`, and the reason text says the stop withdrew work before its first launch. The cancelled rerun gate in the allocator (`replaceUnstarted`) accepts leased work under the same two conditions. `ClaimWithTimingAsync` takes an internal `supervised` flag. The three supervisor claim sites (`SupervisorStore.ClaimAsync`, `DurableDispatcher.GrantAndClaimAsync`, `DurableCapacityWakes`) pass it, and the public `ClaimAsync` does not. Migration 27 is pinned in `StoreDefinition` like the others.

The review resolution lives in `Bifrost.Durable/Workflow/DurableRemoteJobAdmission.ReviewResolution.cs`, next to the stop, and reuses `ResolveWorkAsync`, `AllowsVisitAsync`, `FindActionAuditAsync` and the outcome writer. The shared types go into the `LevelUp.Bifrost.Contracts` package beside `RemoteJobWorkStop`, which moves the package to 0.24.0. The HTTP route constants go into `WorkActionAuditHttpProtocol`.

### Integration Points

Hosts opt in with `AddBifrostDurableWorkReviewResolution<TAccess>()` and `MapBifrostWorkReviewResolution()`. The consumer's runbook rows for L9 and L12 can then go: a stop before launch cancels, and a reviewed step can be failed or cancelled.

### Alternatives considered

- A catalog option `RequireOutcomeReducers = true` instead of a warning. It needs a new option on every catalog and stays silent for the hosts that need it most. A warning that a host can lower is the convention for authoring hazards.
- Cancel when no launch exists, without provenance. A batch dispatcher or raw allocator worker leaves no launch, so this could cancel work that ran.
- A host declaration of supervised pools. It needs no migration, but a wrong declaration cancels work that ran.
- Cancel only when the lease is not live. That misses the observed case (a stop 220 ms after the claim), and the generation lock already makes the live-lease case safe.
- Let the effect-free rerun accept reviewed work with no launch. It restarts the step, which is not what an operator who wants the run to end asks for, and it does not help a step that cannot be rerun.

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
      "id": "T-01",
      "title": "Warn on a dispatch that suspends for review without a reducer",
      "implements": [
        "DR-1"
      ],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Generators/Services/ServiceDeclarationPipeline.cs",
        "src/Bifrost.Generators/README.md",
        "src/Bifrost.Durable/README.md",
        "docs/src/content/docs/reference/workflow-routes.md"
      ],
      "testFiles": [
        "tests/Bifrost.Generators.Tests/Services/ServiceDeclarationTests.ReviewReducers.cs"
      ],
      "riskTier": "medium",
      "boundaryTouching": true,
      "testLayer": "unit",
      "acceptance": [
        "A Flow dispatch and a route Dispatch node with no review reducer and no review target each report warning BF113 at the dispatch, and the catalog is still emitted.",
        "A dispatch with an onReviewRequired reducer, or with review routed to an approval, reports no BF113.",
        "Every in-repository catalog, sample and test still builds with warnings as errors."
      ],
      "instructions": "Check the compiled graph in CompileRoutes, only for workflows with a C# location. Add reducers or assert no errors where an existing test or sample is about something else. Document the review semantics in the Durable README and the workflow routes reference page.",
      "parallelizable": true
    },
    {
      "id": "T-02",
      "title": "Record Cancelled for a stop before the first launch",
      "implements": [
        "DR-2"
      ],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Schema/Allocator/Migrations/20261204000027_SupervisedLeaseProvenance.cs",
        "src/Bifrost.Schema/Allocator/AllocatorContext.cs",
        "src/Bifrost.Schema/Allocator/Migrations/AllocatorContextModelSnapshot.cs",
        "src/Bifrost.Schema/StoreDefinition.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.WorkStop.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.Outcomes.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorStore.cs",
        "src/Bifrost.Durable/Workflow/DurableDispatcher.cs",
        "src/Bifrost.Durable/Workflow/DurableCapacityWakes.cs",
        "src/Bifrost.Durable/Workflow/DurableRemoteJobAdmission.WorkStop.cs",
        "src/Bifrost.Durable/Workflow/DurableCoordinator.WorkRerun.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.WorkStop.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.StopBeforeLaunch.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "A stop of supervisor-claimed work with no launch, with a live or an expired lease, records Cancelled and the holder's reservation then reports the lease lost.",
        "A stop of work leased by a raw allocator claim or a batch dispatcher, or of work with a reserved or closed launch, still records ReviewRequired.",
        "A cancelled-work rerun of supervisor-claimed, never-launched work is issued.",
        "Migration 27 applies to an existing store, leaves existing rows unknown, and passes the schema migration checks."
      ],
      "instructions": "Add migration 27 with supervised_lease and foreign_leased and a trigger that marks every non-supervisor lease or fast lease. Pass a supervised flag from the three supervisor claim sites. Read the launch documents in the stop transaction after ObserveVisitAsync took the generation lock. Keep compensation stops unchanged. Run against PostgreSQL with BIFROST_ALLOCATION_TEST_CONN.",
      "parallelizable": true
    },
    {
      "id": "T-03",
      "title": "Let operators fail or cancel reviewed work with no effect case",
      "implements": [
        "DR-3"
      ],
      "blockedBy": [
        "T-02"
      ],
      "files": [
        "contracts/RemoteJobWorkReviewResolution.cs",
        "contracts/Bifrost.Contracts.csproj",
        "contracts/package.json",
        "contracts/package-lock.json",
        "src/Shared/BifrostTransport/WorkActionAuditHttpProtocol.cs",
        "src/Bifrost.Durable/Workflow/DurableRemoteJobAdmission.ReviewResolution.cs",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.ReviewResolution.cs",
        "src/Bifrost.Client/BifrostWorkReviewClient.cs",
        "src/Bifrost.Durable/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.AspNetCore/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.AspNetCore/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Client/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Client/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "CHANGELOG.md"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.ReviewResolution.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "Failing reviewed work with no effect case and no open launch records Failed and the run takes its failure edge and ends; cancelling records Cancelled and takes the cancel edge.",
        "Reviewed work with an effect case answers ineligible, and work with an open launch answers conflict, with nothing written.",
        "A repeat with the same decision, actor, reason, revision and resolution replays the receipt; a different reason or resolution is a conflict.",
        "The HTTP routes answer 200, 404, 409 and 422 for recorded, not found, conflict and ineligible, and the action audit route reads the receipt."
      ],
      "instructions": "Reuse ResolveWorkAsync, AllowsVisitAsync, FindActionAuditAsync and DurableOutcomeWriter.DecideInTransactionAsync. Mirror the stop route, registration and client. Bump LevelUp.Bifrost.Contracts to 0.24.0. Exercise the full HTTP path against PostgreSQL.",
      "parallelizable": false
    }
  ],
  "decisions": [
    {
      "id": "D-1",
      "question": "Should BF113 (dispatch suspends for review with no reducer) be a default warning, or an opt-in catalog option?",
      "default": "Warning on by default; hosts can lower it in .editorconfig.",
      "status": "answered",
      "answer": "Warning on by default.",
      "tier": "fork",
      "contrast": {
        "input": {
          "dispatch": "no onReviewRequired, no ifReviewRequired"
        },
        "optionA": "BF113 warning on every build.",
        "optionB": "Silent unless the catalog sets RequireOutcomeReducers."
      },
      "appliesTo": [
        "DR-1"
      ],
      "round": 1
    },
    {
      "id": "D-2",
      "question": "How should a stop prove that claimed work never ran before it records Cancelled: supervisor lease provenance (migration 27), a host declaration of supervised pools, or keep review and end it with the new action?",
      "default": "Record supervisor lease provenance in allocator migration 27.",
      "status": "answered",
      "answer": "Record supervisor lease provenance.",
      "tier": "fork",
      "contrast": {
        "input": {
          "lease": "supervisor claim, live",
          "launches": 0
        },
        "optionA": "Cancelled, proven by provenance.",
        "optionB": "ReviewRequired unless the host declared the pool supervised."
      },
      "appliesTo": [
        "DR-2"
      ],
      "round": 1
    },
    {
      "id": "D-3",
      "question": "Review resolution: refuse work with any effect case (use effect review), and answer conflict while a launch is still open?",
      "default": "Yes to both.",
      "status": "approved",
      "tier": "recommended",
      "appliesTo": [
        "DR-3"
      ],
      "round": 1
    },
    {
      "id": "D-4",
      "question": "Review resolution surface: both Fail and Cancel, opt-in registration and routes, JobActionAuditV1 receipt, Contracts 0.24.0, no local-runner action?",
      "default": "Yes, as written in DR-3.",
      "status": "approved",
      "tier": "recommended",
      "appliesTo": [
        "DR-3"
      ],
      "round": 1
    },
    {
      "id": "D-5",
      "question": "BF113 fixes in existing in-repo catalogs, samples and tests: add reducers or assert no errors?",
      "default": "Builder chooses per site.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": [
        "T-01"
      ],
      "round": 1
    }
  ]
}
```
