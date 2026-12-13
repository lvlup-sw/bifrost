# Freeze the public API for GA (#449)

Status: proposed, 2026-12-10. Target: 4.1.0 GA.
Sources: [#449](https://github.com/lvlup-sw/bifrost/issues/449), the accepted GA audit (`2026-12-09-public-api-ga-audit.md`, commit a57731c, rows 8b, 13 to 21 and fork F-B), and the gap sweep that compared the #451 to #454 stack with that audit.

## Design & Rationale

### Problem Statement

GA freezes the public surface of the product train. After the 4.1.0 tag, a source break needs 5.0. The audit and #449 found public members where a caller can swap two arguments of the same type and the code still compiles. The worst case is a tenant and an actor passed as two positional strings: a swap crosses a tenant boundary. Other members take five or more adjacent strings, or adjacent `Guid`, `long`, `bool`, `int` or `TimeSpan` values. The typed job client also makes the caller rebuild a ticket from the receipt that it just received.

Rows 13 to 16 of the audit (`WorkerScalingPolicy`, `SupervisorLimits`, `SupervisorPollingPolicy`, `AgentLimits`) are already done on main: each type has parameterless construction with `required` init properties. This design does not change them.

### Chosen Approach

Apply one rule to every remaining member: a public value that a caller builds from two or more values of the same type uses named `required` init properties, or a request record with them. A member that has a default today keeps it. Validation stays at the point where it runs today. The wire schemas do not change.

### DR-1: Caller identities name the tenant and the actor

`RemoteJobPrincipal` (Contracts), `JobHttpPrincipal` (AspNetCore), `AgentAuthority` (Agents) and `AgentSessionIdentity` (Agents.AgentFramework) have no positional constructor. Each has `required` init properties with the current names: `TenantId` and `ActorId`, `Tenant`, `Actor` and `Grants`, `Tenant` and `SessionId`. `AgentAuthority` keeps its current checks and copies `Grants` into an ordinal immutable set. The other three types add no new check.

**Acceptance criteria:**
- Given a caller that builds any of the four types
  When it compiles against the new packages
  Then the only form that compiles names each identity property
- Given the existing admission, HTTP, agent and session tests
  When they run with the named form
  Then they pass with no change to tenant isolation behavior

### DR-2: Same-type pairs use named properties

`HostProfile` (two `bool`), `LocalHandlerRetry` (`int`, two `TimeSpan`, a predicate) and `DurableDependencyQuota` (two `int`, a `decimal`) have no positional constructor. Each member without a default today is `required`. `LocalHandlerRetry.Validate` and the quota checks run at the same points as today.

**Acceptance criteria:**
- Given a host profile, a retry policy or a dependency quota
  When the caller builds it
  Then each value is named, and a value that fails validation today fails at the same point

### DR-3: The typed client returns a ticket with the accepted start

`IJobClient.StartJobAsync` and `IJobClient.RecoverAsync` return `JobStartResult<TResult>`. Its `Accepted` case holds `Ticket` (`JobTicket<TResult>`), `Receipt` and `Replayed`. Its `Rejected` case holds `Reason` and `RetryAfter`. The client builds the ticket with `JobHandle.Ticket(ReceiptV1)`, so it parses the work ID once. A receipt for another job or with no valid work ID raises `InvalidDataException`, the same as a mismatched stored result. `IJobStartTransport` keeps the untyped `JobStartResult`. `ReceiptV1` and the wire do not change. This completes fork F-B, option A, of the audit.

**Acceptance criteria:**
- Given an accepted start or recovery through `JobClient`
  When the caller reads the result
  Then it gets a ticket that `GetStatusAsync` and `GetResultAsync` accept with no call to `JobHandle.Ticket`
- Given a transport that returns a receipt for another job
  When the client maps it
  Then the client raises `InvalidDataException`

### DR-4: Runtime and operator calls take request records

- Signal delivery. `LocalWorkflowRunner.DeliverSignalAsync`, `DeliverSignalJsonAsync` and `DurableWorkflowClient.SendSignalAsync` take a request record with named target, signal name, delivery key and payload schema in place of the adjacent strings. The local and durable records use the same property names.
- Operator decisions. `EffectReviewTarget` has `required` init properties. `IBifrostOperations.IssueExternalRerunAsync` and the Contracts admission method take an `EffectReviewTarget`, the case revision and the request, in place of three adjacent `Guid` values. `StopImportedWorkAsync` takes the tenant and an imported-work stop record with named `Work`, `SourceRevision`, `NativeRevision`, `Decision` and `Reason`.
- `StepContext.Create(Guid, string, string)` is removed. `CorrelationId`, `ExecutionId` and `Timestamp` get fresh default values and stop being `required`. A caller builds a context with an object initializer.
- `MapBifrostJobHttp` takes an optional `Action<JobHttpOptions>`. `JobHttpOptions.MaxBodyBytes` defaults to 1 MiB.
- `AddBifrostDurableWorker` loses the optional `capabilities` parameter. The handler builder takes the capabilities instead. `AddBifrostDurableWorker`, `AddBifrostJobClient` and `AddDurableWorkflowStarts` get a `JsonSerializerContext` overload, as `AddBifrost` has.

**Acceptance criteria:**
- Given the signal, rerun, imported stop, step context, HTTP mapping and worker registration tests
  When they run with the new forms
  Then they pass with the same outcomes as before
- Given a durable worker that declares capabilities
  When it registers them through the builder
  Then the worker admits the same launches as before

### DR-5: Knowledge writes and queries take identity records

`IObjectSetWriter.RelateAsync` and `UnrelateAsync` take a `RelateRequest` in place of five strings. The attributed forms take the `RelateRequest` and a named association. `OntologyNodeRef` has `required` init properties. The `IOntologyQuery` overloads that take `(domain, objectType)` or `(domain, objectType, objectId)` take an `OntologyNodeRef`. The in-memory and PostgreSQL providers and the MCP tools change to match. A consumer notice goes to the Knowledge consumers.

**Acceptance criteria:**
- Given the relate, unrelate, candidate-action and constraint-report tests
  When they run with the record forms
  Then they pass with the same results, in memory and on PostgreSQL

### DR-6: Bind keeps the Default work class

`Bind` and `BindPipeline` keep `PoolWorkClass.Default` as the default work class. The #451 stack changed it from `Batch`. `Default` is what a caller expects when it names no class, and `Interactive` and `Batch` stay explicit. This decision replaces audit row 8b. The XML documentation of both methods states the default.

**Acceptance criteria:**
- Given a binding with no work class
  When the host admits it
  Then the binding uses `PoolWorkClass.Default`, and the XML documentation says so

### DR-7: Baselines, versions and upgrade notes match the change

Each changed package updates `PublicAPI.Unshipped.txt`. `LevelUp.Bifrost.Contracts` (`contracts/Bifrost.Contracts.csproj`) advances its minor version, with an entry in `src/Bifrost.Platform.Contracts/CHANGELOG.md`. `CHANGELOG.md` has one section under `[Unreleased]`. `docs/handoffs/2026-12-10-public-api-freeze.md` gives each consumer the before and after form of every changed member. Samples, templates, scenarios, smoke probes and documentation use the new forms.

**Acceptance criteria:**
- Given the solution
  When it builds with warnings as errors
  Then the PublicAPI analyzers report no undeclared or removed member
- Given `scripts/ci/fast-gates.sh` and `scripts/check-unshipped-against-tag.sh`
  When they run
  Then both pass

### Technical Design

Each type keeps its name and namespace. A record with a positional constructor becomes a record with a body. Each property keeps its name, so a pattern or `with` expression still compiles. Only the construction form changes. A struct keeps `readonly record struct`. Validation that sits in a constructor today moves into `init` accessors or stays in the existing `Validate` method, whichever runs at the same point as before.

The typed start result is a new generic union beside the transport union. The client maps the transport result to it in one place. No carrier implements `IJobClient` except `JobClient`.

### Integration Points

basileus and the steward build `RemoteJobPrincipal`, `HostProfile` and the job client results. valkyrie and dynatoi use the Knowledge writer and query. The basileus smoke probe and the package-consumer probes compile against the packed packages, so they show what a consumer sees.

### Non-goals

No wire or schema change. No new analyzer. No change to the members that #449 declined: `SchemaMigrator` strings and the generic `GetResultAsync`. Additive items, such as a paved Durable getting started and startup Ontology capability checks, can ship in a later 4.x.

### Alternatives considered

Distinct value types for tenant and actor (`TenantId`, `ActorId`) also prevent a swap. They change every store, route and claim mapping that carries a tenant, and they need a conversion at each wire edge. Named properties fix the public swap with a smaller change, and they match the rest of the sweep.

## Decomposition

```remit-plan-v1
{
  "version": 1,
  "requirements": ["DR-1", "DR-2", "DR-3", "DR-4", "DR-5", "DR-6", "DR-7"],
  "tasks": [
    {
      "id": "T-01",
      "title": "Name the tenant and actor in caller identities and name same-type pairs",
      "implements": ["DR-1", "DR-2"],
      "blockedBy": [],
      "files": [
        "contracts/RemoteJobAdmission.cs",
        "src/Bifrost.AspNetCore/JobHttpAdmission.cs",
        "src/Bifrost.Agents/Workers/AgentContracts.cs",
        "src/Bifrost.Agents.AgentFramework/DurableAgentSessions.cs",
        "src/Bifrost/Services/Compilation/HostActivationPreflight.cs",
        "src/Bifrost/Execution/LocalHandlerRetry.cs",
        "src/Bifrost.Durable/Workflow/DurableDispatchRoutes.cs",
        "docs/handoffs/2026-12-09-api-audit-consumer-upgrade.md",
        "samples/Bifrost.PrAssurance/AssuranceProducer.cs",
        "samples/OrderExport/ExportProducer.cs",
        "scripts/benchmarks/DurableFusion/Program.cs",
        "src/Bifrost.Agents.AgentFramework/DurableAgentRunner.cs",
        "src/Bifrost.Agents.AgentFramework/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Agents.AgentFramework/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Agents/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Agents/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.AspNetCore/JobHttpAuthorization.cs",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.Archive.cs",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.ArchiveSearch.cs",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.EffectFreeRerun.cs",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.EffectReview.cs",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.ImportedWorkStop.cs",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.LegacyWorkStatus.cs",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.LegacyWorkStopAudit.cs",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.PoolSearch.cs",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.RerunLineage.cs",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.ReviewResolution.cs",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.RunCensus.cs",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.ScopeSearch.cs",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.Start.cs",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.TenantCounts.cs",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.WorkActionAudit.cs",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.WorkStop.cs",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.WorkerLaunchHistory.cs",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.cs",
        "src/Bifrost.AspNetCore/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.AspNetCore/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.AspNetCore/RemoteJobHttpRegistration.cs",
        "src/Bifrost.AspNetCore/WorkflowHttpIngress.cs",
        "src/Bifrost.Durable/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/Workflow/Scheduling/PostgresWorkflowScheduleJournal.WorkflowStart.cs",
        "src/Bifrost/Execution/InProcessJobAccess.cs",
        "src/Bifrost/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Coordinator/DeliveryIntake.cs",
        "tests/bifrost-durable-admission-smoke/Program.cs",
        "tests/bifrost-one-job-smoke/Echo.cs",
        "tests/bifrost-one-job-smoke/Program.cs",
        "tests/installed-durable-worker/NamedDependencies.cs",
        "tests/installed-durable-worker/PerItemResourceProof.cs",
        "tests/installed-durable-worker/Program.cs",
        "tests/installed-durable-worker/SharedEcho.cs",
        "verification/benchmarks/postgres-dispatch/BifrostWorkflowBench/Program.cs",
        "verification/benchmarks/postgres-grant-next/ManagedAllocatorProbe.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Transport.Tests/JobHttpIngressPooledBodyAndClaimsParityTests.cs",
        "tests/Bifrost.Agents.Tests/Workers/InferenceWorkerTests.cs",
        "tests/Bifrost.Agents.AgentFramework.Tests/DurableAgentFrameworkTests.cs",
        "tests/Bifrost.Services.Tests/LocalExecutionTests.Pipeline.cs",
        "tests/Bifrost.Durable.Tests/DependencyQuotaAdministrationTests.cs",
        "tests/Bifrost.Agents.Tests/Workers/AgentStepMemoizationTests.cs",
        "tests/Bifrost.Agents.Tests/Workers/KnowledgeCompositionTests.cs",
        "tests/Bifrost.Durable.Tests/DurableFusionOptimizationTests.cs",
        "tests/Bifrost.Durable.Tests/DurableHostResourcesTests.cs",
        "tests/Bifrost.Durable.Tests/DurableRemoteAdmissionTests.cs",
        "tests/Bifrost.Durable.Tests/LauncherDeferralTests.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.AdmissionPolicy.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.ArchiveNative.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.CallerTransaction.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Child.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.ImportedWorkStop.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Inference.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.IsolatedInference.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.OperatorParity.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.PoolWorkSearch.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.ProducerReruns.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.RecoveryIngress.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.RerunLineage.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.RetainedOperatorReads.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.ReviewResolution.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.RunCensus.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Runner.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.ScheduledWorkflows.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.SleepAndSignal.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.StandaloneStarts.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.StopBeforeLaunch.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Supervisor.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.TransactionalAdmission.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.WolverineAdoption.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.WorkRerun.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.WorkSearch.cs",
        "tests/Bifrost.Durable.Tests/WorkflowStartAdmissionTests.cs",
        "tests/Bifrost.Ontology.MCP.Hosting.Tests/ScopedCatalogAgentCompositionTests.cs",
        "tests/Bifrost.Scenarios/GettingStartedTests.cs",
        "tests/Bifrost.Services.Tests/LocalExecutionTests.AdmissionPolicy.cs",
        "tests/Bifrost.Services.Tests/LocalWorkflowRunnerCompensationTests.Deferral.cs",
        "tests/Bifrost.Transport.Tests/TransportTests.Standalone.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "RemoteJobPrincipal, JobHttpPrincipal, AgentAuthority, AgentSessionIdentity, HostProfile, LocalHandlerRetry and DurableDependencyQuota have no positional constructor, and every caller in src, tests, samples, templates and docs names each value.",
        "The existing admission, claims parity, agent, session, retry and quota tests pass unchanged in outcome."
      ],
      "instructions": "Convert each type to required init properties with the current property names. Keep validation at the same point. Update every caller and the PublicAPI baselines of each touched package. Build the whole solution with warnings as errors.",
      "parallelizable": false
    },
    {
      "id": "T-02",
      "title": "Return a typed ticket with an accepted start",
      "implements": ["DR-3"],
      "blockedBy": ["T-01"],
      "files": [
        "contracts/JobStartClient.cs",
        "contracts/Bifrost.Contracts.csproj",
        "contracts/package.json",
        "contracts/package-lock.json",
        "eng/packaging/Bifrost/README.md",
        "src/Bifrost.Client/README.md",
        "tests/Bifrost.Scenarios/GettingStarted/LocalJobs.cs",
        "tests/Bifrost.Scenarios/GettingStarted/RemoteJobs.cs",
        "tests/bifrost-one-job-smoke/HttpClient/Program.cs",
        "tests/bifrost-one-job-smoke/Program.cs",
        "tests/installed-durable-worker/DurableScalingBacklog.cs",
        "tests/installed-durable-worker/HandlerReentry.cs",
        "tests/installed-durable-worker/HttpIngress.cs",
        "tests/installed-durable-worker/KeyedRenewal.cs",
        "tests/installed-durable-worker/NamedDependencies.cs",
        "tests/installed-durable-worker/PerItemResourceProof.cs",
        "tests/installed-durable-worker/PerVisitExternalPolicy.cs",
        "tests/installed-durable-worker/Program.cs",
        "tests/installed-durable-worker/ScheduledVisitProof.cs",
        "tests/installed-durable-worker/SharedEcho.cs",
        "tests/installed-durable-worker/SubmissionPolicyProof.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Transport.Tests/TransportTests.Standalone.cs",
        "tests/Bifrost.Transport.Tests/JobClientTicketTests.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.ArchiveNative.cs",
        "tests/Bifrost.Scenarios/GettingStartedTests.cs",
        "tests/Bifrost.Services.Tests/LocalExecutionTests.Pipeline.cs"
      ],
      "riskTier": "medium",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "IJobClient.StartJobAsync and RecoverAsync return JobStartResult<TResult>, whose Accepted case carries a JobTicket<TResult> that GetStatusAsync and GetResultAsync accept.",
        "A transport receipt for another job or with an invalid work ID raises InvalidDataException, and a test proves it."
      ],
      "instructions": "Add the generic union beside the transport union. Map the transport result in JobClient only. Update getting-started scenarios, smoke probes, READMEs and samples to read the ticket from the accepted case.",
      "parallelizable": false
    },
    {
      "id": "T-03",
      "title": "Use request records for signals, operator decisions, step contexts, HTTP mapping and worker registration",
      "implements": ["DR-4"],
      "blockedBy": ["T-02"],
      "files": [
        "src/Bifrost/Execution/LocalWorkflowRunner.cs",
        "src/Bifrost.Durable/Workflow/DurableWorkflowClient.cs",
        "contracts/RemoteEffectReview.cs",
        "contracts/RemoteJobRerunLineage.cs",
        "src/Bifrost.Client/BifrostClient.Groups.cs",
        "src/Bifrost.Client/BifrostClient.cs",
        "src/Bifrost.Client/BifrostClient.ImportedWorkStop.cs",
        "src/Bifrost/Steps/StepContext.cs",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/DurableWorkerHandlers.cs",
        "src/Bifrost.Durable/Workflow/DurableProducerRegistration.cs",
        "src/Bifrost/Execution/BifrostRegistration.cs",
        "samples/AgenticCoder/CoderSession.cs",
        "samples/Bifrost.AgentFramework/Program.cs",
        "samples/Bifrost.SleepAndSignals/Program.cs",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.EffectFreeRerun.cs",
        "src/Bifrost.AspNetCore/JobHttpEndpoints.EffectReview.cs",
        "src/Bifrost.AspNetCore/JobHttpOptions.cs",
        "src/Bifrost.AspNetCore/LocalWorkManagement.Actions.cs",
        "src/Bifrost.AspNetCore/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.AspNetCore/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Benchmarks/Integration/ConcurrentWorkflowBenchmarks.cs",
        "src/Bifrost.Benchmarks/Integration/WorkflowExecutionBenchmarks.cs",
        "src/Bifrost.Client/BifrostEffectFreeRerunClient.cs",
        "src/Bifrost.Client/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Client/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Client/README.md",
        "src/Bifrost.Durable/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/Workflow/DurableCoordinator.Signal.cs",
        "src/Bifrost.Durable/Workflow/DurableRemoteJobAdmission.EffectFreeRerun.cs",
        "src/Bifrost/Execution/LocalWorkflowScope.cs",
        "src/Bifrost/Execution/Scheduling/LocalScheduleDelivery.cs",
        "src/Bifrost/Execution/WorkflowSignal.cs",
        "src/Bifrost/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "tests/Shared/BifrostOperatorParity.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Services.Tests/LocalWorkflowSleepSignalMemoizationTests.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.SleepAndSignal.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.RerunLineage.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.ImportedWorkStop.cs",
        "tests/Bifrost.Transport.Tests/WorkStopClientBufferTests.cs",
        "tests/Bifrost.Tests/Steps/StepContextTests.cs",
        "tests/Bifrost.Agents.AgentFramework.Tests/DurableAgentFrameworkTests.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.ArchiveNative.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.EffectReviewHttp.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.OperatorParity.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.StopBeforeLaunch.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.WorkRerun.cs",
        "tests/Bifrost.Services.Tests/LocalWorkflowRunnerCompensationTests.Deferral.cs",
        "tests/Bifrost.Services.Tests/LocalWorkflowRunnerCompensationTests.WorkClass.cs",
        "tests/Bifrost.Services.Tests/LocalWorkflowRunnerCompensationTests.cs",
        "tests/Bifrost.Tests/Abstractions/IWorkflowStepTests.cs",
        "tests/Bifrost.Tests/PublicApi/BuilderApiBaselineTests.cs",
        "tests/Bifrost.Transport.Tests/JobHttpIngressPooledBodyAndClaimsParityTests.cs",
        "tests/Bifrost.Transport.Tests/TransportTests.LocalManagement.cs",
        "tests/Bifrost.Transport.Tests/TransportTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "No public signal, rerun, imported-stop or step-context member takes adjacent strings, Guids or longs, and the existing tests pass with the same outcomes.",
        "MapBifrostJobHttp takes Action<JobHttpOptions> with a 1 MiB default, AddBifrostDurableWorker has no optional capabilities parameter, and the three registrations accept a JsonSerializerContext."
      ],
      "instructions": "Use the same property names for the local and durable signal records. Keep the HTTP routes and wire bodies unchanged. Add a test for each JsonSerializerContext overload and for capabilities set through the builder.",
      "parallelizable": false
    },
    {
      "id": "T-04",
      "title": "Take identity records in Knowledge writes and queries",
      "implements": ["DR-5"],
      "blockedBy": ["T-03"],
      "files": [
        "src/Bifrost.Ontology/ObjectSets/IObjectSetWriter.cs",
        "src/Bifrost.Ontology/ObjectSets/InMemoryObjectSetProvider.cs",
        "src/Bifrost.Ontology.Npgsql/PgVectorObjectSetProvider.cs",
        "src/Bifrost.Ontology/Query/IOntologyQuery.cs",
        "src/Bifrost.Ontology/Query/OntologyQueryService.cs",
        "src/Bifrost.Ontology/Query/OntologyNodeRef.cs",
        "docs/src/content/docs/guide/ontology/migration-v3.md",
        "docs/src/content/docs/guide/ontology/validation.md",
        "docs/src/content/docs/reference/action-calculus.md",
        "docs/src/content/docs/reference/ontology/api/ontology-query.md",
        "src/Bifrost.Benchmarks/Subsystems/Ontology/OntologyMcpAndTraversalBenchmarks.cs",
        "src/Bifrost.Ontology.MCP/OntologyValidateTool.cs",
        "src/Bifrost.Ontology.Npgsql/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Ontology.Npgsql/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Ontology/Actions/ConstraintReportingActionDispatcher.cs",
        "src/Bifrost.Ontology/ObjectSets/RelateRequest.cs",
        "src/Bifrost.Ontology/ObjectSets/RelationAssociation.cs",
        "src/Bifrost.Ontology/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Ontology/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Ontology/README.md"
      ],
      "testFiles": [
        "tests/Bifrost.Ontology.Tests/ObjectSets/IObjectSetWriterTests.cs",
        "tests/Bifrost.Ontology.Tests/ObjectSets/InMemoryRelateStoreTests.cs",
        "tests/Bifrost.Ontology.Npgsql.Tests/PgVectorAssociationTests.cs",
        "tests/Bifrost.Ontology.Tests/Query/IOntologyQueryDefaultsTests.cs",
        "tests/Bifrost.Ontology.Tests/Query/ActionConstraintReportTests.cs",
        "tests/Bifrost.Ontology.MCP.Hosting.Tests/ProviderBoundDispatchTests.cs",
        "tests/Bifrost.Ontology.MCP.Hosting.Tests/ScopedCatalogPostgresTests.cs",
        "tests/Bifrost.Ontology.MCP.Hosting.Tests/TraversalToolHostingTests.cs",
        "tests/Bifrost.Ontology.MCP.Tests/DesignIntentTypesTests.cs",
        "tests/Bifrost.Ontology.MCP.Tests/EndToEndDispatchValidationTests.cs",
        "tests/Bifrost.Ontology.MCP.Tests/OntologyTraverseToolTests.cs",
        "tests/Bifrost.Ontology.MCP.Tests/OntologyValidateToolTests.cs",
        "tests/Bifrost.Ontology.MCP.Tests/Plane4CachingAndPolyglotTests.cs",
        "tests/Bifrost.Ontology.MCP.Tests/Tools/OntologyValidateToolFindObjectTypeTests.cs",
        "tests/Bifrost.Ontology.MCP.Tests/ValidationVerdictTests.cs",
        "tests/Bifrost.Ontology.Npgsql.Tests/FailureModes/EdgeFailureModeMatrixTests.cs",
        "tests/Bifrost.Ontology.Npgsql.Tests/Integration/EdgeFailureModeMatrixNpgsqlTests.cs",
        "tests/Bifrost.Ontology.Npgsql.Tests/Relate/RelateBatchTests.cs",
        "tests/Bifrost.Ontology.Npgsql.Tests/Schema/EnsureSchemaBootstrapTests.cs",
        "tests/Bifrost.Ontology.Tests/Actions/ActionPreconditionAuthorizationTests.cs",
        "tests/Bifrost.Ontology.Tests/Actions/ConstraintReportingActionDispatcherTests.cs",
        "tests/Bifrost.Ontology.Tests/Actions/RelationAuthorizationTests.cs",
        "tests/Bifrost.Ontology.Tests/Configuration/EmbeddingProviderRegistrationTests.cs",
        "tests/Bifrost.Ontology.Tests/Integration/EdgeFailureModeMatrixTests.cs",
        "tests/Bifrost.Ontology.Tests/Knowledge/ScopedKnowledgeTests.cs",
        "tests/Bifrost.Ontology.Tests/ObjectSets/InMemoryObjectSetProviderTests.cs",
        "tests/Bifrost.Ontology.Tests/ObjectSets/InMemoryTraversalIdentityTests.cs",
        "tests/Bifrost.Ontology.Tests/ObjectSets/ObjectSetTraversalTests.cs",
        "tests/Bifrost.Ontology.Tests/OntologyP22Tests.cs",
        "tests/Bifrost.Ontology.Tests/Query/BlastRadiusTypesTests.cs",
        "tests/Bifrost.Ontology.Tests/Query/DetectPatternViolationsTests.cs",
        "tests/Bifrost.Ontology.Tests/Query/EstimateBlastRadiusTests.cs",
        "tests/Bifrost.Ontology.Tests/Query/PatternViolationTypesTests.cs"
      ],
      "riskTier": "medium",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "RelateAsync and UnrelateAsync take a RelateRequest, the domain-qualified IOntologyQuery overloads take an OntologyNodeRef, and OntologyNodeRef has no positional constructor.",
        "The relate, unrelate, candidate-action and constraint-report tests pass with the same results in memory and, when BIFROST_PG_TEST_CONN is set, on PostgreSQL."
      ],
      "instructions": "Update the MCP tools and the Knowledge documentation to the record forms. Keep the generated SQL the same, so the generated-SQL comparison tests do not change.",
      "parallelizable": false
    },
    {
      "id": "T-05",
      "title": "Record the Bind default and write the upgrade notes",
      "implements": ["DR-6", "DR-7"],
      "blockedBy": ["T-04"],
      "files": [
        "src/Bifrost/Execution/BifrostRegistration.cs",
        "CHANGELOG.md",
        "src/Bifrost.Platform.Contracts/CHANGELOG.md",
        "docs/handoffs/2026-12-10-public-api-freeze.md"
      ],
      "testFiles": [
        "tests/Bifrost.Services.Tests/LocalExecutionTests.Pipeline.cs"
      ],
      "riskTier": "low",
      "boundaryTouching": false,
      "testLayer": "unit",
      "acceptance": [
        "The Bind and BindPipeline XML documentation states the PoolWorkClass.Default default, and a test asserts the default.",
        "CHANGELOG.md has one [Unreleased] section and the handoff lists the before and after form of every changed member; fast gates and the unshipped-against-tag check pass."
      ],
      "instructions": "Write the notes in Simple English. Do not touch the per-rc changelog sections.",
      "parallelizable": false
    }
  ],
  "decisions": [
    { "id": "D-1", "question": "Caller identities: fix the tenant/actor swap with named required init properties (A), or with distinct TenantId and ActorId value types (B)?", "default": "Option A, named required init properties, as audit row 21 decided.", "status": "approved", "tier": "recommended", "appliesTo": ["DR-1"], "round": 1, "contrast": { "input": "new RemoteJobPrincipal(actor, tenant)", "optionA": "Does not compile. The caller writes TenantId = ..., ActorId = ..., and the strings stay strings.", "optionB": "Does not compile. Every store, route and claim mapping carries TenantId and ActorId types, with a conversion at each wire edge.", "frame": "How far does the type change reach?" } },
    { "id": "D-2", "question": "Bind default work class: keep PoolWorkClass.Default (A) or go back to Batch, as audit row 8b said (B)?", "default": "Option A, keep Default and record it.", "status": "approved", "tier": "recommended", "appliesTo": ["DR-6"], "round": 1 },
    { "id": "D-3", "question": "Typed start: carry the ticket in a new JobStartResult<TResult> from IJobClient (A), or keep JobStartResult and leave JobHandle.Ticket(receipt) to the caller (B)?", "default": "Option A, as fork F-B option A decided.", "status": "approved", "tier": "recommended", "appliesTo": ["DR-3"], "round": 1 },
    { "id": "D-4", "question": "Names of the new request records for signals, imported stops and associations.", "default": "The builder chooses names that match the nearest existing record.", "status": "delegated", "tier": "delegated", "appliesTo": ["T-03", "T-04"], "round": 1 },
    { "id": "D-5", "question": "LevelUp.Bifrost.Contracts version for this break.", "default": "The next free minor after the other features in the 510 stack.", "status": "delegated", "tier": "delegated", "appliesTo": ["T-05"], "round": 1 }
  ]
}
```
