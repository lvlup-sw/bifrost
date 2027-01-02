// =============================================================================
// <copyright file="ServerProgramPlanner.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Bifrost.Buffers;
using Bifrost.Caching;
using Bifrost.Collections;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Execution.Continuation;
using Bifrost.Execution.Portable;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using BitFaster.Caching;

namespace Bifrost.Durable.Workflow.Registry;

/// <summary>
/// The planner of the server host for published format 4 programs (DR-12). It resolves a program through the one
/// resolver of the host (<see cref="WorkflowProgramResolver"/>) and plans each transition in process with the planning
/// functions that the embedded host uses (<see cref="DurableCoordinator"/>), so the two hosts decide by the same rules.
/// A portable run makes no <c>bindings:evaluate</c> call.
/// </summary>
/// <remarks>
/// <para>
/// A run of a published program stores <c>program:</c> and the activation id of the pointer as its deployment id. That
/// marker tells the server that the run is portable with no read, and no worker deployment can take an id with it.
/// </para>
/// <para>
/// Each published program gets one activation of the host, made once from the bytes of the program. Its executable
/// digests are derived from the program digest, so each replica makes the same activation, and the shared planning
/// functions find it by the pinned digest. The program has no captured binding: each function is an expression that the
/// resolver compiles once.
/// </para>
/// </remarks>
internal sealed class ServerProgramPlanner
{
    /// <summary>The prefix of the deployment id of a run of a published program.</summary>
    internal const string DeploymentPrefix = "program:";

    private const int ProgramCacheCapacity = 4_096;

    private readonly ProgramRegistry registry;
    private readonly TimeProvider clock;
    private readonly ICache<(string Tenant, string Digest), ServerProgram> programs =
        BoundedCache.Lru<(string Tenant, string Digest), ServerProgram>(ProgramCacheCapacity);
    private readonly ICache<(string Tenant, string Workflow), OwnerView> owners =
        BoundedCache.Lru<(string Tenant, string Workflow), OwnerView>(ProgramCacheCapacity);

    /// <summary>Initializes a new instance of the <see cref="ServerProgramPlanner"/> class.</summary>
    /// <param name="registry">The program registry of the server.</param>
    /// <param name="clock">The clock of the refresh window, or null for the system clock. It makes no ownership decision.</param>
    internal ServerProgramPlanner(ProgramRegistry registry, TimeProvider? clock = null)
    {
        ArgumentNullException.ThrowIfNull(registry);
        this.registry = registry;
        this.clock = clock ?? TimeProvider.System;
        this.Resolver = new WorkflowProgramResolver(null, registry, this.clock);
    }

    /// <summary>Gets the one resolver of the server host.</summary>
    internal WorkflowProgramResolver Resolver { get; }

    /// <summary>Gets the number of reads of the owner table that this planner sent.</summary>
    internal long OwnerReads => Interlocked.Read(ref this.ownerReads);

    private long ownerReads;

    /// <summary>Tells whether a deployment id names a published program.</summary>
    /// <param name="deploymentId">The deployment id of a run, or null.</param>
    /// <returns>True for a run of a published program.</returns>
    internal static bool IsProgramDeployment(string? deploymentId) =>
        deploymentId is not null && deploymentId.StartsWith(DeploymentPrefix, StringComparison.Ordinal);

    /// <summary>Gives the deployment id that a run of an activation stores.</summary>
    /// <param name="activationId">The activation id of the pointer.</param>
    /// <returns>The deployment id.</returns>
    internal static string DeploymentOf(string activationId) => DeploymentPrefix + activationId;

    /// <summary>
    /// Drops the start views of a tenant: the pointers, the retirements and the owners of its workflow names. Call it
    /// after a local write of the catalog of the tenant.
    /// </summary>
    /// <param name="tenant">The tenant.</param>
    internal void Invalidate(string tenant)
    {
        this.Resolver.Invalidate(tenant);
        foreach (var entry in this.owners)
        {
            if (string.Equals(entry.Key.Tenant, tenant, StringComparison.Ordinal))
            {
                _ = this.owners.TryRemove(entry);
            }
        }
    }

    /// <summary>
    /// Finds the published program for a new run of a workflow. The service that owns the workflow name comes from the
    /// owner table, and the program from the pointer of that service. Both views are read again after the refresh window
    /// of the resolver, or at once after <see cref="Invalidate"/>. A warm start sends no query.
    /// </summary>
    /// <param name="tenant">The tenant.</param>
    /// <param name="workflowName">The workflow name.</param>
    /// <param name="cancellationToken">A token that cancels a read.</param>
    /// <returns>The closed resolution. <see cref="ProgramStartResolution.NoProgram"/> when no published service owns the name.</returns>
    internal async ValueTask<ProgramStartResolution> ResolveStartAsync(string tenant, string workflowName, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(workflowName);

        if (this.registry.ArtifactCache is { } artifactCache)
        {
            var cachedOwner = await this.ResolveOwnerThroughArtifactCacheAsync(tenant, workflowName, artifactCache, cancellationToken);
            return cachedOwner is { } cachedService
                ? await this.Resolver.ResolveStartAsync(tenant, cachedService, cancellationToken)
                : new ProgramStartResolution.NoProgram();
        }

        var key = (tenant, workflowName);
        if (!this.owners.TryGet(key, out var owner) || this.clock.GetElapsedTime(owner.ReadAt) >= WorkflowProgramResolver.StartRefreshWindow)
        {
            var stampBefore = this.Resolver.ReadInvalidationStamp(tenant);
            Interlocked.Increment(ref this.ownerReads);
            owner = new OwnerView(this.clock.GetTimestamp(), await this.registry.ReadOwnerAsync(tenant, workflowName, cancellationToken));
            this.TryCacheOwnerView(key, tenant, stampBefore, owner);
        }

        return owner.Service is { } service
            ? await this.Resolver.ResolveStartAsync(tenant, service, cancellationToken)
            : new ProgramStartResolution.NoProgram();
    }

    private void TryCacheOwnerView((string Tenant, string Workflow) key, string tenant, (long All, long Tenant) stampBefore, OwnerView owner)
    {
        if (this.Resolver.ReadInvalidationStamp(tenant) != stampBefore)
        {
            return;
        }

        this.owners.AddOrUpdate(key, owner);
        if (this.Resolver.ReadInvalidationStamp(tenant) != stampBefore)
        {
            _ = this.owners.TryRemove(KeyValuePair.Create(key, owner));
        }
    }

    /// <summary>Gives the program of a published program that the resolver found.</summary>
    /// <param name="published">The published program.</param>
    /// <returns>The program of the host, made once for each tenant and digest.</returns>
    internal ServerProgram Program(ResolvedProgram.Published published)
    {
        ArgumentNullException.ThrowIfNull(published);
        var key = (published.Tenant, published.GraphDigest);
        return this.programs.TryGet(key, out var held)
            ? held
            : this.programs.GetOrAdd(key, static (_, source) => ServerProgram.Create(source), published);
    }

    /// <summary>
    /// Finds the program of a pinned run with no exchange when the host holds it. A run that is not a run of a published
    /// program has none.
    /// </summary>
    /// <param name="tenant">The tenant of the run.</param>
    /// <param name="deploymentId">The deployment id of the run.</param>
    /// <param name="graphDigest">The digest that the run pinned.</param>
    /// <param name="program">The program when the host holds it.</param>
    /// <returns>True when the host holds the program.</returns>
    internal bool TryGetPinned(string tenant, string? deploymentId, string graphDigest, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out ServerProgram? program)
    {
        program = null;
        return IsProgramDeployment(deploymentId) && this.programs.TryGet((tenant, graphDigest), out program);
    }

    /// <summary>
    /// Finds the program of a pinned run, and on a miss reads its bytes from the catalog in one exchange. It never
    /// returns another program than the pinned one.
    /// </summary>
    /// <param name="tenant">The tenant of the run.</param>
    /// <param name="deploymentId">The deployment id of the run.</param>
    /// <param name="graphDigest">The digest that the run pinned.</param>
    /// <param name="cancellationToken">A token that cancels the read.</param>
    /// <returns>The program, or null when the run is not a run of a published program or the catalog does not hold it.</returns>
    internal async ValueTask<ServerProgram?> ResolvePinnedAsync(string tenant, string? deploymentId, string graphDigest, CancellationToken cancellationToken)
    {
        if (!IsProgramDeployment(deploymentId))
        {
            return null;
        }

        if (this.programs.TryGet((tenant, graphDigest), out var held))
        {
            return held;
        }

        var resolved = await this.Resolver.ResolvePinnedAsync(tenant, deploymentId![DeploymentPrefix.Length..], graphDigest, cancellationToken);
        return resolved?.Match<ServerProgram?>(static _ => null, this.Program);
    }

    private async ValueTask<ProgramService?> ResolveOwnerThroughArtifactCacheAsync(
        string tenant,
        string workflowName,
        IProgramArtifactCache artifactCache,
        CancellationToken cancellationToken)
    {
        var (found, cachedOwner) = await artifactCache.TryGetWorkflowOwnerAsync(tenant, workflowName, cancellationToken);
        if (found)
        {
            return cachedOwner;
        }

        var localStamp = this.Resolver.ReadInvalidationStamp(tenant);
        long epochBefore = await artifactCache.TryGetTenantEpochAsync(tenant, cancellationToken);
        Interlocked.Increment(ref this.ownerReads);
        var loaded = await this.registry.ReadOwnerAsync(tenant, workflowName, cancellationToken);
        long epochAfter = await artifactCache.TryGetTenantEpochAsync(tenant, cancellationToken);
        if (this.Resolver.ReadInvalidationStamp(tenant) == localStamp && epochAfter == epochBefore)
        {
            await artifactCache.SetWorkflowOwnerAsync(tenant, workflowName, loaded, epochBefore, cancellationToken);
        }

        return loaded;
    }

    private sealed record OwnerView(long ReadAt, ProgramService? Service);
}

/// <summary>
/// One published program on the server host: an activation of the host made from the bytes of the program, and the
/// planning functions for each input of a run. Each plan runs the shared functions of <see cref="DurableCoordinator"/>
/// with no transaction open.
/// </summary>
internal sealed class ServerProgram
{
    private static readonly JsonElement EmptySettings = DetachedJson.ParseElement("{}"u8);

    private readonly PortableFunctions functions;

    private ServerProgram(string tenant, CompiledService service, WorkflowActivation activation, WorkflowActivationCatalog catalog, PortableFunctions functions)
    {
        this.Tenant = tenant;
        this.Service = service;
        this.Activation = activation;
        this.Catalog = catalog;
        this.functions = functions;
        this.UsesSleepTargets = service.Graph.Workflows.Any(static workflow =>
            workflow.Nodes.Any(static node => node is { Kind: NodeKind.Sleep, Function.OutputSchema: PlatformSchemas.Instant }));
    }

    /// <summary>Gets a value indicating whether this program must plan against a database clock sample.</summary>
    internal bool UsesSleepTargets { get; }

    /// <summary>Gets the tenant that published the program.</summary>
    internal string Tenant { get; }

    /// <summary>Gets the digest of the program.</summary>
    internal string Digest => this.Service.Digest;

    /// <summary>Gets the compiled program.</summary>
    internal CompiledService Service { get; }

    /// <summary>Gets the activation of the host for the program.</summary>
    internal WorkflowActivation Activation { get; }

    /// <summary>Gets the catalog that holds only <see cref="Activation"/>, which the shared planning functions read.</summary>
    internal WorkflowActivationCatalog Catalog { get; }

    /// <summary>Gives the transition table of a workflow of the program.</summary>
    /// <param name="workflowName">The workflow name.</param>
    /// <param name="workflowVersion">The workflow version.</param>
    /// <returns>The table, or null when the program has no such workflow.</returns>
    internal WorkflowTransitionTable? Table(string workflowName, int workflowVersion) =>
        this.Activation.FindWorkflow(new VersionedKey(workflowName, workflowVersion));

    /// <summary>Gives the identity of a run of the program, as the shared planning functions read it.</summary>
    /// <param name="scope">The scope of the run.</param>
    /// <param name="generation">The generation of the run.</param>
    /// <param name="workflowName">The workflow name.</param>
    /// <param name="workflowVersion">The workflow version.</param>
    /// <returns>The identity.</returns>
    internal WorkflowRunIdentity Run(string scope, long generation, string workflowName, int workflowVersion) =>
        new(this.Tenant, scope, generation, new VersionedKey(workflowName, workflowVersion), this.Digest)
        {
            ActivationId = this.Activation.Manifest.Identity,
        };

    /// <summary>Gives the digest of a schema that the program pins, or null.</summary>
    /// <param name="schemaId">The schema id.</param>
    /// <returns>The digest.</returns>
    internal string? SchemaDigest(string schemaId) =>
        this.Service.Graph.Schemas is { IsDefault: false } schemas
            ? schemas.FirstOrDefault(schemaId, static (schemaId, entry) => string.Equals(entry.Id, schemaId, StringComparison.Ordinal))?.Digest
            : null;

    /// <summary>
    /// Gives the job contract that the program pins for a job: the request and result schemas with their digests. A
    /// worker serves a step of the program only when it states exactly this contract (DR-11).
    /// </summary>
    /// <param name="jobName">The job name.</param>
    /// <param name="jobVersion">The job version.</param>
    /// <returns>The contract, or null when the program has no such job.</returns>
    internal (string RequestSchemaId, string RequestSchemaDigest, string ResultSchemaId, string ResultSchemaDigest)? JobContract(string jobName, int jobVersion)
    {
        var job = this.Activation.Coordinator.Jobs.FirstOrDefault((jobName, jobVersion), static (state, entry) => entry.Key.Name == state.jobName && entry.Key.Version == state.jobVersion);
        return job is not null && this.SchemaDigest(job.InputSchema) is { } request && this.SchemaDigest(job.ResultSchema) is { } result
            ? (job.InputSchema, request, job.ResultSchema, result)
            : null;
    }

    /// <summary>
    /// Checks the first state of a run against the state schema of its workflow, in one pass (DR-5). A start whose state
    /// does not fit stores nothing.
    /// </summary>
    /// <param name="workflowName">The workflow name.</param>
    /// <param name="workflowVersion">The workflow version.</param>
    /// <param name="state">The state.</param>
    /// <returns>The fault, or null when the state fits.</returns>
    internal string? CheckStartState(string workflowName, int workflowVersion, JsonElement state)
    {
        if (this.Table(workflowName, workflowVersion) is not { } table)
        {
            return $"The program has no workflow '{workflowName}@{workflowVersion}'.";
        }

        return this.functions.CheckIngested(table.StateSchema, System.Runtime.InteropServices.JsonMarshal.GetRawUtf8Value(state)) is { } fault
            ? $"The state does not fit the schema '{table.StateSchema}': {fault}."
            : null;
    }

    /// <summary>Plans the first transition of a new run from its entry node (DR-4).</summary>
    /// <param name="run">The run.</param>
    /// <param name="state">The first state.</param>
    /// <param name="now">The recorded instant of the plan.</param>
    /// <returns>The transition. A fault of the program throws, because a start that fails stores nothing (DR-5).</returns>
    internal DurableCoordinator.EmbeddedKernelTransition PlanStart(WorkflowRunIdentity run, JsonElement state, DateTimeOffset now)
    {
        var execution = DurableCoordinator.CreateKernelExecutionStatic(this.Catalog, run, null, now)
            ?? throw new InvalidOperationException("The program is not held by the host.");
        using var budget = DurableCoordinator.BeginTransitionBudget(execution.Bindings);
        var cursor = DurableCoordinator.ResolveKernelCursorStatic(execution, execution.Table.Entry, state, ImmutableDictionary<string, int>.Empty);
        var planned = DurableCoordinator.PlanResolvedKernelCursorStatic(
            execution, routes: null, expectedRunRevision: 0, run, cursor.Node, cursor.State, cursor.Iterations, now, terminalEndNode: cursor.End)
            ?? throw new InvalidOperationException("The entry of the workflow has no plan.");
        return this.AttachTerminalEmission(run, expectedRevision: 0, planned, now)!;
    }

    /// <summary>
    /// Deterministically reconstructs the step input payload for <paramref name="nodeKey"/> from the
    /// committed <paramref name="state"/> using the pinned portable program (U-12).
    /// </summary>
    /// <param name="run">The run identity.</param>
    /// <param name="nodeKey">The dispatch node key.</param>
    /// <param name="state">The committed state payload.</param>
    /// <param name="input">Receives the reconstructed step input element.</param>
    /// <param name="error">Receives the failure reason when reconstruction fails.</param>
    /// <returns>True when the dispatch node was found and its input was reconstructed.</returns>
    internal bool TryPrepareDispatchInput(
        WorkflowRunIdentity run,
        string nodeKey,
        JsonElement state,
        out JsonElement input,
        out string? error)
    {
        var pinned = run with { ActivationId = this.Activation.Manifest.Identity };
        if (DurableCoordinator.CreateKernelExecutionStatic(this.Catalog, pinned, null, DateTimeOffset.UnixEpoch) is not { } execution)
        {
            input = default;
            error = "KernelExecutionUnavailable";
            return false;
        }

        using var budget = DurableCoordinator.BeginTransitionBudget(execution.Bindings);
        var (prepared, failureMessage) = execution.Planner.TryPrepare(pinned, nodeKey, Guid.CreateVersion7(), state).Match(
            static intent => ((DispatchIntent?)intent, (string?)null),
            static failure => ((DispatchIntent?)null, failure.Exception.Message));
        if (prepared is null)
        {
            input = default;
            error = string.IsNullOrWhiteSpace(failureMessage) ? "StepInputPreparationFailed" : failureMessage;
            return false;
        }

        input = DetachedJson.ParseElement(prepared.InputBytes.AsSpan());
        error = null;
        return true;
    }

    /// <summary>
    /// Plans the first position of a child or of a fork arm that its parent started at a position that is not a dispatch:
    /// a wait, a composition or an end. The pool that claimed the run plans it under the lease.
    /// </summary>
    /// <param name="run">The run.</param>
    /// <param name="expectedRevision">The revision of the run.</param>
    /// <param name="node">The first node of the run, or null when the run ends at its entry.</param>
    /// <param name="state">The state of the run. A run with no node has the input of its entry.</param>
    /// <param name="loops">The loop counters of the run.</param>
    /// <param name="now">The recorded instant of the plan.</param>
    /// <returns>The transition, or null when the program does not hold the workflow. A decision that fails moves the run to review with the evidence.</returns>
    internal DurableCoordinator.EmbeddedKernelTransition? PlanPosition(
        WorkflowRunIdentity run, int expectedRevision, string? node, JsonElement state, ImmutableDictionary<string, int> loops, DateTimeOffset now)
    {
        if (DurableCoordinator.CreateKernelExecutionStatic(this.Catalog, run, null, now) is not { } execution)
        {
            return null;
        }

        try
        {
            using var budget = DurableCoordinator.BeginTransitionBudget(execution.Bindings);
            if (node is not null)
            {
                var positioned = DurableCoordinator.PlanResolvedKernelCursorStatic(execution, routes: null, expectedRevision, run, node, state, loops, now);
                return this.AttachTerminalEmission(run, expectedRevision, positioned, now);
            }

            var entry = DurableCoordinator.ResolveKernelCursorStatic(execution, execution.Table.Entry, state, loops);
            var first = DurableCoordinator.PlanResolvedKernelCursorStatic(
                execution, routes: null, expectedRevision, run, entry.Node, entry.State, entry.Iterations, now, terminalEndNode: entry.End);
            return this.AttachTerminalEmission(run, expectedRevision, first, now);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return DurableCoordinator.ReviewEmbeddedKernelDecision(
                expectedRevision,
                run,
                runOriginJson: null,
                state,
                loops,
                WorkflowKernel.DecisionFailure.Of(
                    error,
                    WorkflowKernel.DecisionInputKind.Position,
                    node ?? execution.Table.Entry ?? string.Empty,
                    "position:" + expectedRevision.ToString(CultureInfo.InvariantCulture)),
                now);
        }
    }

    /// <summary>Evaluates the full <see cref="TimeSpan"/> duration of a sleep node of the program.</summary>
    /// <param name="run">The run identity.</param>
    /// <param name="node">The sleep node key.</param>
    /// <param name="state">The state at the sleep node.</param>
    /// <param name="now">The evaluation timestamp.</param>
    /// <returns>The sleep duration, or null when the node is not a sleep node of the program.</returns>
    internal TimeSpan? TryEvaluateSleepDuration(WorkflowRunIdentity run, string node, JsonElement state, DateTimeOffset now) =>
        this.TryEvaluateSleepDurationOutcome(run, node, state, now).Match(
            static duration => duration,
            static failure =>
            {
                failure.Throw();
                throw failure.Exception;
            });

    /// <summary>Evaluates the full <see cref="TimeSpan"/> duration of a sleep node, returning a closed outcome on workflow-code failure.</summary>
    internal WorkflowCodeOutcome<TimeSpan?> TryEvaluateSleepDurationOutcome(WorkflowRunIdentity run, string node, JsonElement state, DateTimeOffset now)
    {
        if (this.Table(run.Workflow.Name, run.Workflow.Version) is not { } table
            || !table.Nodes.TryGetValue(node, out var definition)
            || definition.Kind != NodeKind.Sleep)
        {
            return WorkflowCodeOutcome<TimeSpan?>.Succeeded(null);
        }

        if (definition.Timeout is { } authored)
        {
            return WorkflowCodeOutcome<TimeSpan?>.Succeeded(authored);
        }

        var execution = DurableCoordinator.CreateKernelExecutionStatic(this.Catalog, run, null, now);
        if (execution is null)
        {
            return WorkflowCodeOutcome<TimeSpan?>.Succeeded(null);
        }

        using var budget = DurableCoordinator.BeginTransitionBudget(execution.Bindings);
        return execution.Walker.TrySleepDuration(node, definition, state, now).Match(
            static duration => WorkflowCodeOutcome<TimeSpan?>.Succeeded(duration),
            static failure => WorkflowCodeOutcome<TimeSpan?>.Failed(failure));
    }

    /// <summary>
    /// Plans the transition after a job of a run ran (DR-4, DR-5). A result that does not fit the result schema of the
    /// job is evidence, and the outcome becomes a failure. A decision that fails moves the run to review with the evidence.
    /// </summary>
    /// <param name="run">The run.</param>
    /// <param name="expectedRevision">The revision of the resident state.</param>
    /// <param name="node">The dispatch node of the step.</param>
    /// <param name="state">The resident state.</param>
    /// <param name="loops">The resident loop counters.</param>
    /// <param name="invocationId">The invocation of the step.</param>
    /// <param name="workId">The work of the step.</param>
    /// <param name="outcome">The outcome of the job.</param>
    /// <param name="result">The result of a success, or null.</param>
    /// <param name="now">The recorded instant of the plan.</param>
    /// <returns>The transition, or null when the node is not a dispatch of the program.</returns>
    internal DurableCoordinator.EmbeddedKernelTransition? PlanStepOutcome(
        WorkflowRunIdentity run,
        int expectedRevision,
        string node,
        JsonElement state,
        ImmutableDictionary<string, int> loops,
        Guid invocationId,
        Guid workId,
        AllocationOutcome outcome,
        DurableTypedResult? result,
        DateTimeOffset now,
        out AllocationOutcome effectiveOutcome)
    {
        effectiveOutcome = outcome;
        if (this.Activation.FindWorkflow(run.Workflow) is not { } table
            || !table.Nodes.TryGetValue(node, out var definition)
            || definition.Dispatch is not { } dispatch
            || this.Activation.Coordinator.Jobs.FirstOrDefault(dispatch, static (dispatch, entry) => entry.Key == dispatch.Job) is not { } job)
        {
            return null;
        }

        (outcome, result, var invalid) = this.CheckResult(job, node, invocationId, outcome, result);
        effectiveOutcome = outcome;
        var intent = new DispatchIntent(
            run, node, Guid.CreateVersion7(), invocationId, job.Key, job.InputSchema, job.ResultSchema, invocationId.ToString("N"), DateTimeOffset.MaxValue, []);
        var payload = new EmbeddedKernelStepPayload(
            run, new WorkflowActivationInputs(now, "{}"), null, null, expectedRevision, state, loops, intent, Guid.Empty, string.Empty, Attempt: 1);
        var (transition, _) = DurableCoordinator.PlanEmbeddedKernelContinuationOrReview(
            this.Catalog, routes: null, payload, workId, outcome, result, now, resultAlreadyCloned: false);
        if (transition is null)
        {
            return null;
        }

        if (invalid is { } record && transition.Failure is null)
        {
            transition.Carry([record]);
        }

        return this.AttachTerminalEmission(run, expectedRevision, transition, now, WorkflowKernel.DecisionInputKind.Job, invocationId.ToString("N"));
    }

    /// <summary>
    /// Plans the rollback step after a compensation job ran, with the planner of the embedded host. The result is checked
    /// against the result schema of the compensation job, as the result of each other job is.
    /// </summary>
    /// <param name="run">The run.</param>
    /// <param name="expectedRevision">The revision of the resident state.</param>
    /// <param name="node">The node whose job the compensation undoes.</param>
    /// <param name="state">The resident state.</param>
    /// <param name="loops">The resident loop counters.</param>
    /// <param name="invocationId">The invocation of the compensation job.</param>
    /// <param name="staged">The stored rollback step.</param>
    /// <param name="outcome">The outcome of the compensation job.</param>
    /// <param name="result">The result of a success, or null.</param>
    /// <param name="pending">The ledger entries that are not rolled back, in rollback order.</param>
    /// <param name="defaultPool">The pool of a compensation job of the program.</param>
    /// <param name="now">The recorded instant of the plan.</param>
    /// <param name="undone">Gets the state and the ledger mark of the undo that ran, before the next step is planned.</param>
    /// <returns>The next step and the outcome that it follows, or null when the program does not hold the compensation.</returns>
    internal (EmbeddedWorkflowKernelStore.KernelRollbackStep Step, AllocationOutcome Outcome)? PlanCompensationOutcome(
        WorkflowRunIdentity run,
        int expectedRevision,
        string node,
        JsonElement state,
        ImmutableDictionary<string, int> loops,
        Guid invocationId,
        EmbeddedKernelStagedDispatch staged,
        AllocationOutcome outcome,
        DurableTypedResult? result,
        IReadOnlyList<EmbeddedWorkflowKernelStore.KernelLedgerItem> pending,
        string defaultPool,
        DateTimeOffset now,
        ref (JsonElement State, WorkflowKernel.KernelSideRecord Mark)? undone)
    {
        if (this.Activation.FindWorkflow(run.Workflow) is not { } table
            || !table.Nodes.TryGetValue(node, out var definition)
            || definition.Compensation?.Dispatch is not { } dispatch
            || this.Activation.Coordinator.Jobs.FirstOrDefault(dispatch, static (dispatch, entry) => entry.Key == dispatch.Job) is not { } job)
        {
            return null;
        }

        (outcome, result, var invalid) = this.CheckResult(job, node, invocationId, outcome, result);
        var intent = new DispatchIntent(
            run, node, Guid.CreateVersion7(), invocationId, job.Key, job.InputSchema, job.ResultSchema, invocationId.ToString("N"), DateTimeOffset.MaxValue, []);
        var payload = new EmbeddedKernelStepPayload(
            run, new WorkflowActivationInputs(now, "{}"), null, null, expectedRevision, state, loops, intent, Guid.Empty, string.Empty, Attempt: 1);
        if (EmbeddedWorkflowKernelStore.PlanKernelCompensationOutcome(
            this.Catalog, routes: null, defaultPool, payload, staged, outcome, result, pending, now, ref undone) is not { } step)
        {
            return null;
        }

        var markedStep = invalid is { } record ? step with { Marks = [.. step.Marks, record] } : step;
        return (markedStep, outcome);
    }

    /// <summary>
    /// Checks the result of a job that succeeded against the result schema of the job (DR-5). A result that does not fit
    /// makes the outcome a failure with its evidence.
    /// </summary>
    private (AllocationOutcome Outcome, DurableTypedResult? Result, WorkflowKernel.KernelSideRecord? Invalid) CheckResult(
        CoordinatorJobContract job, string node, Guid invocationId, AllocationOutcome outcome, DurableTypedResult? result)
    {
        if (outcome.Kind != AllocationOutcomeKind.Succeeded
            || (result is { } typed && typed.Value.ValueKind != JsonValueKind.Undefined
                && this.functions.CheckIngested(job.ResultSchema, System.Runtime.InteropServices.JsonMarshal.GetRawUtf8Value(typed.Value)) is null))
        {
            return (outcome, result is { } accepted ? accepted with { Schema = job.ResultSchema } : null, null);
        }

        var invalid = WorkflowKernel.KernelSideRecord.DecisionFailed(WorkflowKernel.DecisionFailure.Of(
            "InvalidStepResult",
            WorkflowKernel.DecisionInputKind.Job,
            node,
            invocationId.ToString("D"),
            result is { } unfit && unfit.Value.ValueKind != JsonValueKind.Undefined ? "{\"result\":" + unfit.Value.GetRawText() + "}" : null));
        return (new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "InvalidStepResult"), null, invalid);
    }

    /// <summary>Plans the transition of a signal that a waiting run consumes (DR-4, DR-5).</summary>
    /// <param name="run">The run.</param>
    /// <param name="expectedRevision">The revision of the snapshot.</param>
    /// <param name="node">The signal wait.</param>
    /// <param name="state">The state of the snapshot.</param>
    /// <param name="loops">The loop counters of the snapshot.</param>
    /// <param name="payload">The admitted payload.</param>
    /// <param name="deliveryId">The delivery id of the signal.</param>
    /// <param name="now">The time of the snapshot.</param>
    /// <returns>The transition, or null when the node is not a signal wait of the program.</returns>
    internal DurableCoordinator.EmbeddedKernelTransition? PlanSignal(
        WorkflowRunIdentity run, int expectedRevision, string node, JsonElement state, ImmutableDictionary<string, int> loops, JsonElement payload, string deliveryId, DateTimeOffset now) =>
        this.AttachTerminalEmission(
            run,
            expectedRevision,
            DurableCoordinator.PlanEmbeddedKernelSignalConsumed(
                this.Catalog, routes: null, run, expectedRevision, node, state, loops, runOriginJson: null, payload, now, deliveryId), now, WorkflowKernel.DecisionInputKind.Signal, deliveryId);

    /// <summary>Plans the transition of an approval decision or of an approval timeout (DR-4, DR-5).</summary>
    /// <param name="run">The run.</param>
    /// <param name="expectedRevision">The revision of the snapshot.</param>
    /// <param name="node">The approval wait.</param>
    /// <param name="state">The state of the snapshot.</param>
    /// <param name="loops">The loop counters of the snapshot.</param>
    /// <param name="outcome">The outcome.</param>
    /// <param name="now">The time of the snapshot.</param>
    /// <returns>The transition, or null when the node is not an approval of the program.</returns>
    internal DurableCoordinator.EmbeddedKernelTransition? PlanApproval(
        WorkflowRunIdentity run, int expectedRevision, string node, JsonElement state, ImmutableDictionary<string, int> loops, DurableApprovalOutcome outcome, DateTimeOffset now) =>
        this.AttachTerminalEmission(
            run,
            expectedRevision,
            DurableCoordinator.PlanEmbeddedKernelApprovalDecision(
                this.Catalog, routes: null, run, expectedRevision, node, state, loops, runOriginJson: null, outcome, now), now, WorkflowKernel.DecisionInputKind.Approval, node);

    /// <summary>Plans the transition of a due sleep or of a signal timeout (DR-4, DR-5).</summary>
    /// <param name="due">The claimed wake, with the deployment id that the run stores.</param>
    /// <param name="now">The time of the claim.</param>
    /// <returns>The transition, or null when the node is not a wait of that kind.</returns>
    internal DurableCoordinator.EmbeddedKernelTransition? PlanTimer(WorkflowKernel.DueSleepCursor due, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(due);
        var pinned = due with { Run = due.Run with { DeploymentId = this.Activation.Manifest.Identity } };
        var transition = due.QueueKind == WorkflowKernel.QueueKindSignalTimeout
            ? DurableCoordinator.PlanEmbeddedKernelSignalTimeout(this.Catalog, routes: null, pinned, now)
            : DurableCoordinator.PlanEmbeddedKernelSleepWake(this.Catalog, routes: null, pinned, now);
        var identity = new WorkflowRunIdentity(
            due.Tenant,
            due.Run.Scope,
            due.Run.Generation,
            new VersionedKey(due.Run.WorkflowName, due.Run.WorkflowVersion),
            due.Run.GraphDigest)
        {
            ActivationId = this.Activation.Manifest.Identity,
        };
        return this.AttachTerminalEmission(identity, due.Revision, transition, now, WorkflowKernel.DecisionInputKind.Timer);
    }

    private DurableCoordinator.EmbeddedKernelTransition? AttachTerminalEmission(
        WorkflowRunIdentity run,
        int expectedRevision,
        DurableCoordinator.EmbeddedKernelTransition? transition,
        DateTimeOffset now,
        WorkflowKernel.DecisionInputKind kind = WorkflowKernel.DecisionInputKind.Position,
        string? inputId = null)
    {
        if (transition is null
            || transition.Failure is not null
            || transition.TerminalEndNode is not { Length: > 0 } endNode
            || this.Table(run.Workflow.Name, run.Workflow.Version) is not { } table
            || !table.Nodes.TryGetValue(endNode, out var def)
            || def.Emit is not { } emit)
        {
            return transition;
        }

        try
        {
            var execution = DurableCoordinator.CreateKernelExecutionStatic(this.Catalog, run, null, now)
                ?? throw new InvalidOperationException("The terminal program is no longer available.");
            var arrival = EmbeddedWorkflowKernelStore.BuildKernelTerminalArrival(
                execution, run, checked(expectedRevision + 1), transition.StateElement, transition.LoopIterations,
                endNode, transition.TerminalApproval, transition.TerminalApprovalGrant, transition.TerminalDispatch, transition.TerminalChildCall);
            var completion = arrival.ToCompletion(this.Activation, portable: true);
            transition.Carry([this.ProjectEmission(transition, emit, completion)]);
            return transition;
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return transition.ToReviewDecision(
                expectedRevision, runOriginJson: null,
                WorkflowKernel.DecisionFailure.Of(error, kind, endNode, inputId ?? endNode), now);
        }
    }

    private WorkflowKernel.KernelSideRecord ProjectEmission(
        DurableCoordinator.EmbeddedKernelTransition transition, TerminalEmission emit, CompletionReceipt completion)
    {
        Guid emissionId = completion.EmissionId;
        JsonElement receiptArg = PortableInputs.Receipt(completion);
        var (projected, projectionError) = WorkflowCodeGateway.Invoke(this.functions, emit.Projection, [transition.StateElement, receiptArg], "terminal-projection").Match(
            static value => (value, (WorkflowCodeFailure?)null),
            static failure => (default(JsonElement), (WorkflowCodeFailure?)failure));
        if (projectionError is { } failed)
        {
            failed.Throw();
        }

        string payloadJson = projected.GetRawText();
        string payloadDigest = Utf8Sha256.HexLower(payloadJson);
        string codecDigest = this.SchemaDigest(emit.Projection.OutputSchema)
            ?? throw new InvalidOperationException("The terminal projection has no registered schema.");
        var receipt = new WorkflowEmissionReceipt(
            emissionId,
            completion,
            emit.Projection.OutputSchema,
            emit.MessageVersion,
            codecDigest,
            payloadDigest,
            payloadJson);
        string receiptJson = JsonSerializer.Serialize(receipt, DurableWebJsonContext.Default.WorkflowEmissionReceipt);
        return WorkflowKernel.KernelSideRecord.TerminalMessage(
            emissionId,
            emit.MessageVersion,
            completion.End,
            emit.Projection.OutputSchema,
            codecDigest,
            payloadDigest,
            receiptJson);
    }

    /// <summary>
    /// Decides on the payload of a signal for a run of the program (DR-5): it must fit the payload schema that the
    /// program pins for the signal wait. The server signal body names no schema of the sender, so no adapter applies.
    /// </summary>
    /// <param name="workflowName">The workflow name.</param>
    /// <param name="workflowVersion">The workflow version.</param>
    /// <param name="node">The signal wait of the run.</param>
    /// <param name="payloadJson">The payload as the sender sent it.</param>
    /// <returns>
    /// The payload to plan with when it fits, or null when it fits neither the schema nor an adapter. The caller refuses
    /// such a payload at delivery and discards it with a receipt when it was buffered. A node that is not a signal wait
    /// of the program gives the payload unchanged, and the plan then finds no wait.
    /// </returns>
    internal string? AdmitSignal(string workflowName, int workflowVersion, string? node, string payloadJson)
    {
        if (node is null
            || this.Table(workflowName, workflowVersion) is not { } table
            || !table.Nodes.TryGetValue(node, out var wait)
            || wait.Signal is not { } signal
            || this.SchemaDigest(signal.PayloadSchema) is not { } digest)
        {
            return payloadJson;
        }

        return SignalPayloadAdmission.Decide(this.functions, signal.PayloadSchema, digest, Encoding.UTF8.GetBytes(payloadJson), adapter: null, buffered: false)
            .Match<string?>(static (payload, _) => payload, static _ => null, static _ => null);
    }

    internal bool TryAdmitSignal(string workflowName, int workflowVersion, string? node, JsonElement payload, out JsonElement admitted)
    {
        if (node is null
            || this.Table(workflowName, workflowVersion) is not { } table
            || !table.Nodes.TryGetValue(node, out var wait)
            || wait.Signal is not { } signal
            || this.SchemaDigest(signal.PayloadSchema) is not { } digest)
        {
            admitted = payload;
            return true;
        }

        string? accepted = this.AdmitSignalElement(signal.PayloadSchema, digest, payload);
        if (accepted is null)
        {
            admitted = default;
            return false;
        }

        admitted = DetachedJson.ParseElement(accepted);
        return true;
    }

    private string? AdmitSignalElement(string schema, string digest, JsonElement payload)
    {
        var rawUtf8 = System.Runtime.InteropServices.JsonMarshal.GetRawUtf8Value(payload).ToArray();
        return SignalPayloadAdmission.Decide(this.functions, schema, digest, rawUtf8, adapter: null, buffered: false)
            .Match<string?>(static (text, _) => text, static _ => null, static _ => null);
    }

    /// <summary>Makes the program of the host from a published program.</summary>
    /// <param name="published">The published program.</param>
    /// <returns>The program.</returns>
    internal static ServerProgram Create(ResolvedProgram.Published published)
    {
        var service = published.Service;
        var bindings = new PublishedBindings(service);
        var workers = service.Worker.Jobs
            .Select(service, static (service, job) => new ActivatedJobExecutable(
                job.Key,
                job.Handler.Id,
                Derived(service.Digest, "artifact", job.Key),
                Derived(service.Digest, "handler", job.Key),
                Derived(service.Digest, "input", job.Key),
                Derived(service.Digest, "result", job.Key)))
            .ToImmutableArray();
        var manifest = ActivationManifest.Create(service.Coordinator, service.Worker, bindings.ArtifactDigest, bindings.Bindings, bindings.Readers, workers, EmptySettings);
        var activation = new WorkflowActivation(manifest, service, bindings);
        var catalog = new WorkflowActivationCatalog(activation);
        var functions = WorkflowProgramResolver.For(catalog).FunctionsOf(activation)
            ?? throw new InvalidOperationException("A published program has the functions of a format 4 program.");
        return new ServerProgram(published.Tenant, service, activation, catalog, functions);
    }

    private static string Derived(string digest, string part, VersionedKey job) =>
        Utf8Sha256.HexLower($"bifrost.published/{digest}/{part}/{job.Name}@{job.Version}");

    /// <summary>
    /// The bindings of a published program. A format 4 program has no binding of the host: each function is an
    /// expression that the resolver compiles, so a call here is a fault.
    /// </summary>
    private sealed class PublishedBindings : IActivatedContinuationBindings
    {
        internal PublishedBindings(CompiledService service)
        {
            var requirements = RoleArtifacts.Requirements(service.Coordinator);
            this.ArtifactDigest = service.Digest;
            this.Bindings = [.. requirements.Bindings.Select(service, static (service, binding) => new ActivationComponent(binding.Id, Derived(service.Digest, "binding", new VersionedKey(binding.Id, 1))))];
            this.Readers = [.. requirements.SchemaIds.Select(service, static (service, schema) => new ActivationComponent(schema, Derived(service.Digest, "reader", new VersionedKey(schema, 1))))];
        }

        public string ArtifactDigest { get; }

        public ImmutableArray<ActivationComponent> Bindings { get; }

        public ImmutableArray<ActivationComponent> Readers { get; }

        public JsonElement Invoke(BindingReference binding, ReadOnlySpan<JsonElement> arguments, WorkflowActivationContext context) =>
            throw new InvalidOperationException($"A published program has no binding of the host: '{binding.Id}'.");
    }
}
