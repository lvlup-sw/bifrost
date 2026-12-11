# Retained activations on workers, version-free operator reads and a drain census

- **Date:** 2026-12-10
- **Status:** Proposed.
- **Source:** the Flightdeck consumer report for 4.1.0-rc.7 (2026-12-09), rows H6, O1 and N6, Asks 2, 8 and 13 (the "change a workflow" guide), observations 4 and 6, and the drain procedure in its section 7.3. Every `path:line` below was read at `5b38652` on `main`.

## Design & Rationale

### Problem Statement

A run is pinned to its activation, and the activation identity hashes the graph digest (`src/Bifrost/Services/Compilation/ActivationManifest.cs:41-71`). Every outcome and every Delay wake restores that exact activation (`src/Bifrost.Durable/Workflow/DurableActivationExecutionCache.cs:211-217`). So any change to a Flow, a job, a pool or a schedule makes the runs of the old graph unresumable unless the host keeps the old activation.

The coordinator already keeps old activations: `WorkflowActivationCatalog(current, retained)` (`src/Bifrost/Execution/Continuation/WorkflowActivation.cs:121-151`). Routes accept several dispatcher graphs (`src/Bifrost.Durable/Workflow/DurableDispatchRoutes.cs:92-96`), and the supervisor claims visits of every registered graph (`src/Bifrost.Durable/Workflow/Supervisor/SupervisorStore.cs:35-37`). The worker side does not. `AddBifrostDurableWorker` binds one role and one activation, and `DurableWorkerHandlers.InvokeAsync` refuses a launch of any other activation (`src/Bifrost.Durable/Workflow/Supervisor/DurableWorkerHandlers.cs:20-30,189-194`). `InProcessWorkerLauncher` runs only those handlers (`src/Bifrost.Durable/Workflow/Supervisor/InProcessWorkerLauncher.cs:50,66,351`). A single-image host with in-process steps therefore cannot run the old and the new graph together, and every graph change needs a stop-submit window and a full drain of up to the external lifetime.

Operator reads have the same limit. Tenant counts accept only a job of the current activation (`src/Bifrost.Durable/Workflow/DurableTenantCounts.cs:62-63`), although the census is pool-wide (`contracts/RemoteTenantCounts.cs:5-9`). Work search resolves each item against the exact requested job version (`src/Bifrost.Durable/Workflow/DurableRemoteJobAdmission.WorkSearch.cs:40-48,74`), so a search for version 1 misses version 2 work. No read counts the unfinished runs of an activation. Tenant counts see only allocation intents, so a run that sleeps in a Delay node, waits for a signal or waits for an approval is invisible to a drain check. Retained activations have only XML documentation, and no guide says which changes alter the activation or how to drain.

### Chosen Approach

1. The worker handler builder accepts retained worker roles. One handler bound for a job key serves that job in every activation whose role declares the same job contract. A job that only a retained role declares binds with the retained catalog's handle. Startup fails when a retained role has an unbound job, as it does for the current role today. The in-process launcher needs no change, because it runs whatever the handlers accept.
2. Tenant counts and both work searches accept jobs of retained activations. A new pool-only census, `IRemotePoolTenantCounts` and `GET /bifrost/v1/jobs/tenant-counts/{service}/{physicalPool}`, needs no job. Both searches can also span every version of the named job, with the access policy asked once for each version that the search finds.
3. A new read, `IWorkflowRunCensus` and `GET /bifrost/v1/workflows/run-census/{service}`, counts unfinished runs per activation and workflow version, says whether this host serves each activation, and counts the runs that wait in a Delay, a signal or an approval.
4. A new guide, "Change a workflow", states what changes the activation, how to retain an old one and how to drain when you cannot.

Invariants: U-1 holds, because retained graphs still lower through the generator or the portable `.service.json` path and run only through `Bifrost.Durable`; nothing in `src/Bifrost` gains a Wolverine or Marten dependency. U-4 holds: the new names are `Retain`, `activation`, `run` and `census`. U-6 holds: every new type is sealed. U-7 is not touched. U-9: every new public member goes into the PublicAPI baselines, follows Microsoft.Extensions DI conventions, and the change has no `[Obsolete]` shim.

### DR-1: Workers serve retained activations

`DurableWorkerHandlerBuilder.Retain(WorkerManifest role, ActivationManifest activation, IEnumerable<ActivatedJobExecutable> deployed)` registers an older worker role of the same service beside the current one. `DurableWorkerHandlers` keys its invokers by activation identity and job key.

**Acceptance criteria:**
- Given a worker built with a current activation and one retained activation, and a handler bound once for a job that both roles declare with the same schemas
  When a launch of either activation arrives
  Then the handler runs, and its `JobAttemptContext.ActivationId` and `Executable` are those of the launch's activation
- Given the same worker
  When a launch names an activation that is neither current nor retained
  Then `InvokeAsync` refuses it as today
- Given a retained role that declares a job version that the current role does not
  When the host binds a handle for that version
  Then launches of the retained activation run it, and a launch of the current activation for that version is refused
- Given a retained role with a job that no binding serves
  When the host starts
  Then startup fails and names the missing job and the retained activation
- `Retain` refuses a role of another service, an activation whose graph digest differs from the role's, a second registration of the same activation identity, and the current activation's identity.
- `InProcessWorkerLauncher` runs a supervised launch of a retained activation end to end on a durable host whose coordinator catalog retains the same activation.

### DR-2: Tenant counts accept retained jobs and read a pool without a job

`DurableTenantCounts.ReadAsync` accepts a job that the current or any retained activation declares. The census itself does not change. A new pool-only read gives the same census without a job: `IRemotePoolTenantCounts.ReadAsync(principal, service, physicalPool)` returns `PoolTenantCountsV1`, a new wire record with the service in place of the job. `AddBifrostDurablePoolTenantCounts<TAccess>()` registers it with an `IRemotePoolTenantCountAccess` policy keyed by service and pool. `MapBifrostJobs` maps `GET /bifrost/v1/jobs/tenant-counts/{service}/{physicalPool}` when the read is registered, and `BifrostClient.ReadPoolTenantCountsAsync` calls it.

**Acceptance criteria:**
- Given a host that retains an activation with job `j` version 1 and runs a current activation with `j` version 2
  When the operator reads tenant counts for `j` version 1
  Then the read returns the same pool census as for version 2
- A job that no registered activation declares still returns null.
- The pool-only read returns the same counts as the job read for the same tenant and pool, with the service in place of the job.
- The pool-only read returns null (HTTP 403) when the access policy refuses, or for another service.
- Over HTTP, `BifrostClient.ReadPoolTenantCountsAsync` round-trips the record and refuses a response for another tenant, service or pool.

### DR-3: Work search can span job versions

`WorkflowWorkSearchQuery` and `WorkflowPoolWorkSearchQuery` gain `AllVersions` (default `false`). The wire queries `JobScopeSearchV1` and `JobPoolSearchV1` gain the optional `allVersions` field, and the HTTP endpoints and `BifrostClient` pass it. Both searches also accept a job of a retained activation.

**Acceptance criteria:**
- Given work of `j` version 1 and `j` version 2 in one scope
  When a search names `j` version 1 with `AllVersions` false
  Then it returns only version 1 items, as today
- When the same search sets `AllVersions`
  Then it returns the items of both versions in admission order, and each item carries its own job version
- A version-spanning search asks the access policy once for each distinct version it finds and leaves out the items of a version that the policy refuses.
- Over HTTP, a version that the host does not declare with `AddBifrostHttpJob` is left out in the same way.
- A request without `allVersions` keeps its current wire bytes and behavior.

### DR-4: A census of unfinished runs

`IWorkflowRunCensus.ReadAsync(principal, service, tenant, activationId)` returns a `WorkflowRunCensusV1` wire record with one entry per activation and workflow version that has unfinished runs. A null tenant reads every tenant. `AddBifrostWorkflowRunCensus<TAccess>()` registers it on a durable coordinator host with an `IWorkflowRunCensusAccess` policy that decides per service and tenant (null for every tenant). `MapBifrostJobs` maps `GET /bifrost/v1/workflows/run-census/{service}` with optional `tenant` and `activation` query values when the census is registered, and `BifrostClient.ReadRunCensusAsync` calls it.

**Acceptance criteria:**
- An entry holds the activation identity (null for a pre-activation run), the graph digest, the workflow key, a standing (`Current`, `Retained` or `NotServed` by this host's catalog), the unfinished count, and the counts of runs that wait in a Delay, a signal or an approval.
- A run is unfinished from its start until it records a terminal outcome. A run that waits for review, rolls back, or sleeps is unfinished.
- The query filters optionally by tenant and by activation identity.
- The read returns null (HTTP 403) when the access policy refuses the service and tenant, and for another service.
- Over HTTP, `BifrostClient.ReadRunCensusAsync` round-trips the record and refuses a response for another service, tenant or activation.
- Given one finished and two unfinished runs of activation A, one of them sleeping
  When the census is read
  Then the entry for A shows 2 unfinished and 1 sleeping, and no entry counts the finished run
- Given a run whose activation is not in the host's catalog
  When the census is read
  Then its entry has the standing `NotServed`, and the wait counts that need the graph are zero

### DR-5: A guide to changing a workflow

A guide page `docs/src/content/docs/guide/change-a-workflow.md`, linked from the workflow routes reference, states which changes alter the graph digest and the activation, how to keep the old activation (save `CompiledService.PortableJson`, read it with `ServiceCompiler.ReadPortableJson`, and register the coordinator, dispatcher and worker sides), and the drain procedure for a host that does not retain (stop starts, read the census until zero, release). The changelog and a consumer handoff record the new API.

**Acceptance criteria:**
- The guide names every surface that changes the digest that the rc.7 report lists: Flow nodes, bindings, state, job versions, pools, catalog routes and schedule definitions.
- Every code sample in the guide compiles against the public API of this change, and the docs site builds.
- The handoff states that `AllVersions` and the census are additive, and that `Retain` lets a host drop the drain for graph changes.

### Integration Points

- `src/Bifrost.Durable/Workflow/Supervisor/DurableWorkerHandlers.cs` for DR-1. `WorkerBindings` (`src/Bifrost/Execution/WorkerBindings.cs`) stays one per activation.
- `src/Bifrost.Durable/Workflow/DurableTenantCounts.cs`, `DurableRemoteJobAdmission.WorkSearch.cs` and the pool search, `contracts/RemoteWorkflowWorkSearch.cs`, `contracts/RemoteWorkflowPoolWorkSearch.cs`, `contracts/main.tsp` and its generated outputs, `src/Bifrost.AspNetCore/JobHttpEndpoints.ScopeSearch.cs` and `.PoolSearch.cs`, `src/Bifrost.Client/BifrostClient.cs`, and the local management twin in `src/Bifrost.AspNetCore/LocalWorkManagement.cs` for DR-2 and DR-3. The wire change is additive, so `contracts/Bifrost.Contracts.csproj` moves to 0.24.0.
- A new `src/Bifrost.Durable/Workflow/DurableWorkflowRunCensus.cs` for DR-4, reading `WorkflowRunDocument` through Marten, with its interface and wire record in `contracts/`, its route in `src/Bifrost.AspNetCore/JobHttpEndpoints.RunCensus.cs` and its client call in `BifrostClient`.
- The pool-only counts of DR-2 add `PoolTenantCountsV1` to `contracts/main.tsp`, `IRemotePoolTenantCounts` to `contracts/RemoteTenantCounts.cs`, and a route beside the job counts route.

### Alternatives considered

- A separate `AddBifrostDurableWorker(WorkflowActivationCatalog, ...)` overload. It needs the coordinator catalog on a worker that has no coordinator bindings, and it would bind every handler again per activation.
- Matching a retained launch to the current handler by job key alone, with no retained role. A launch would then run with the current activation's executable and readers, which breaks the pinned-activation check in `BoundWorker.RequireActivation`.
- A census through allocation intents. A sleeping run, a signal wait and an approval have no intent, which is the gap the report names.

## Decomposition

```remit-plan-v1
{
  "version": 1,
  "requirements": ["DR-1", "DR-2", "DR-3", "DR-4", "DR-5"],
  "tasks": [
    {
      "id": "T-01",
      "title": "Serve retained activations on durable and in-process workers",
      "implements": ["DR-1"],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Durable/Workflow/Supervisor/DurableWorkerHandlers.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/InProcessWorkerLauncher.cs",
        "src/Bifrost.Durable/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/PublicAPI/net11.0/PublicAPI.Unshipped.txt"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.RetainedActivation.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "A handler bound once serves launches of the current and a retained activation, with the launch's activation and executable in its context.",
        "A launch of an unregistered activation, and a launch of a retained-only job version under the current activation, are refused.",
        "Startup fails and names the job and activation when a retained role has an unbound job.",
        "Retain refuses another service, a mismatched graph digest, a duplicate identity and the current identity.",
        "A durable host with the in-process worker completes a run of a retained activation after the current activation changes."
      ],
      "instructions": "Test the builder and DurableWorkerHandlers directly with two compiled fixture graphs that differ in digest. Add one durable PostgreSQL test (BIFROST_ALLOCATION_TEST_CONN) that starts a run on graph A, restarts the host with graph B current and A retained, and completes the run.",
      "parallelizable": false
    },
    {
      "id": "T-02",
      "title": "Accept retained jobs in tenant counts and search, add pool-only counts and version-spanning search",
      "implements": ["DR-2", "DR-3"],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Durable/Workflow/DurableTenantCounts.cs",
        "src/Bifrost.Durable/Workflow/DurablePoolTenantCounts.cs",
        "contracts/RemoteTenantCounts.cs",
        "contracts/schemas/PoolTenantCountsV1.json",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.TenantCounts.cs",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.cs",
        "src/Bifrost.Durable/Workflow/DurableRemoteJobAdmission.WorkSearch.cs",
        "src/Bifrost.Durable/Workflow/DurableRemoteJobAdmission.PoolWorkSearch.cs",
        "src/Bifrost.Durable/Workflow/DurableRemoteJobAdmission.cs",
        "contracts/RemoteWorkflowWorkSearch.cs",
        "contracts/RemoteWorkflowPoolWorkSearch.cs",
        "contracts/main.tsp",
        "contracts/Generated/WireContracts.g.cs",
        "contracts/Generated/WireValidators.g.cs",
        "contracts/schemas/JobScopeSearchV1.json",
        "contracts/schemas/JobPoolSearchV1.json",
        "contracts/typescript/generated.ts",
        "contracts/Bifrost.Contracts.csproj",
        "src/Bifrost.AspNetCore/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.AspNetCore/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.ScopeSearch.cs",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.PoolSearch.cs",
        "src/Bifrost.AspNetCore/LocalWorkManagement.Search.cs",
        "src/Bifrost.Client/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Client/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Client/BifrostClient.cs",
        "src/Shared/BifrostTransport/JobHttpProtocol.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.RetainedOperatorReads.cs",
        "tests/Bifrost.Transport.Tests/TransportTests.VersionSearch.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "Tenant counts for a retained job version return the pool census; an unknown job returns null.",
        "The pool-only read and route return the same counts as the job read, honor the access policy, and round-trip through BifrostClient.",
        "Scope and pool search with AllVersions false behave as today; with AllVersions true they return every version's items with their own version.",
        "The access policy is asked once per distinct version found, and refused versions are left out.",
        "Over HTTP, allVersions round-trips through BifrostClient, and an undeclared version is left out.",
        "A wire query without allVersions serializes to the same bytes as before."
      ],
      "instructions": "Use the existing WorkSearch and PoolWorkSearch fixtures with two job versions in one scope. Run scripts/contracts-codegen.sh after the TypeSpec edit and the schema diff against 0.23.0 to show the change is additive.",
      "parallelizable": false
    },
    {
      "id": "T-03",
      "title": "Add the unfinished-run census and its operator route",
      "implements": ["DR-4"],
      "blockedBy": ["T-02"],
      "files": [
        "src/Bifrost.Durable/Workflow/DurableWorkflowRunCensus.cs",
        "src/Bifrost.Durable/Workflow/DurableWorkflowDocuments.cs",
        "contracts/WorkflowRunCensus.cs",
        "contracts/main.tsp",
        "contracts/Generated/WireContracts.g.cs",
        "contracts/Generated/WireValidators.g.cs",
        "contracts/schemas/WorkflowRunCensusV1.json",
        "contracts/schemas/WorkflowRunCensusEntryV1.json",
        "contracts/schemas/WorkflowActivationStandingV1.json",
        "contracts/typescript/generated.ts",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.RunCensus.cs",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.cs",
        "src/Shared/BifrostTransport/JobHttpProtocol.cs",
        "src/Bifrost.Client/BifrostClient.cs",
        "src/Bifrost.Client/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Client/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.AspNetCore/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.AspNetCore/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/PublicAPI/net11.0/PublicAPI.Unshipped.txt"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.RunCensus.cs",
        "tests/Bifrost.Transport.Tests/TransportTests.RunCensus.cs"
      ],
      "riskTier": "medium",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "Entries group unfinished runs by activation and workflow version with the standing and the Delay, signal and approval wait counts.",
        "Finished runs are not counted; reviewed, rolling-back and sleeping runs are.",
        "A run of an activation outside the host catalog reads NotServed.",
        "Tenant and activation filters narrow the result.",
        "The access policy decides per service and tenant; the route answers 403 when it refuses, and BifrostClient round-trips the record."
      ],
      "instructions": "Drive real runs on PostgreSQL into a Delay, an approval, a terminal success and a review, then read the census. Seed one run document with an unregistered activation identity for the NotServed case.",
      "parallelizable": false
    },
    {
      "id": "T-04",
      "title": "Write the change-a-workflow guide, changelog and handoff",
      "implements": ["DR-5"],
      "blockedBy": ["T-01", "T-02", "T-03"],
      "files": [
        "docs/src/content/docs/guide/change-a-workflow.md",
        "docs/src/content/docs/reference/workflow-routes.md",
        "CHANGELOG.md",
        "docs/handoffs/2026-12-10-retained-activation-workers-upgrade.md"
      ],
      "testFiles": [],
      "riskTier": "low",
      "boundaryTouching": false,
      "testLayer": "acceptance",
      "acceptance": [
        "The guide lists every digest-changing surface, shows retention for coordinator, dispatcher and worker, and states the drain with the census.",
        "The guide's code compiles against this change, and npm run build in docs succeeds.",
        "The changelog and handoff record Retain, AllVersions, retained tenant counts and the census."
      ],
      "instructions": "Copy the guide's retention sample from the T-01 durable test so the code is known to compile. Build the docs site.",
      "parallelizable": false
    }
  ],
  "decisions": [
    { "id": "D-1", "question": "Version-spanning work search: ask the access policy once per version found, or let the named version's grant cover every version?", "default": "Ask once per version found; leave out items of a refused or undeclared version.", "status": "answered", "answer": "A: Ask per version found.", "tier": "fork", "contrast": { "input": { "named": "j@1", "found": ["j@1", "j@2"], "grants": ["j@1"] }, "optionA": "Return only j@1 items.", "optionB": "Return j@1 and j@2 items." }, "appliesTo": ["DR-3"], "round": 1 },
    { "id": "D-2", "question": "Tenant counts: accept retained jobs only, or also add a pool-only route with no job?", "default": "Accept retained jobs only.", "status": "answered", "answer": "B: Also add a pool-only route.", "tier": "fork", "contrast": { "input": { "service": "s", "pool": "p" }, "optionA": "No route; read through any registered job.", "optionB": "GET tenant-counts/s/p returns the census." }, "appliesTo": ["DR-2"], "round": 1 },
    { "id": "D-3", "question": "Unfinished-run census: in-process read only, or also a Bifrost operator route?", "default": "In-process read only.", "status": "answered", "answer": "B: Also a Bifrost operator route.", "tier": "fork", "contrast": { "input": { "service": "s" }, "optionA": "Hosts map their own route.", "optionB": "GET workflows/run-census/s with an access policy, wire record and client call." }, "appliesTo": ["DR-4"], "round": 1 },
    { "id": "D-4", "question": "Worker retention API: a Retain method on the existing handler builder, or a separate AddBifrostDurableWorker overload that takes an activation catalog?", "default": "DurableWorkerHandlerBuilder.Retain(role, activation, deployed); one handler serves each role that declares the same job contract.", "status": "approved", "tier": "recommended", "appliesTo": ["DR-1"], "round": 1 },
    { "id": "D-5", "question": "Version-spanning search order: how are items of different versions ordered?", "default": "Admission order with the work ID as tie-break, as the single-version search orders today.", "status": "approved", "tier": "recommended", "appliesTo": ["DR-3"], "round": 1 },
    { "id": "D-6", "question": "Local (non-durable) hosts: what does a version-spanning search do?", "default": "Refuse it with an argument error, because a local host keeps no retained activations.", "status": "delegated", "appliesTo": ["T-02"], "round": 1 },
    { "id": "D-7", "question": "Census: which runs count as unfinished, and how are wait kinds classified?", "default": "A run without a terminal outcome that still has a cursor, a review or a rollback; the wait kind comes from the next node's kind in the activation's coordinator graph.", "status": "delegated", "appliesTo": ["T-03"], "round": 1 }
  ]
}
```
