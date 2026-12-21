// =============================================================================
// <copyright file="ServerProgramPlanner.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Execution.Continuation;
using Bifrost.Execution.Portable;
using Bifrost.Services;
using Bifrost.Services.Compilation;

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

    /// <summary>The review reason of a run that reaches a composition node, which the server does not run yet.</summary>
    internal const string CompositionUnavailable = "ServerCompositionUnavailable";

    internal DurableTerminalMessages? TerminalMessages { get; init; }

    private readonly ProgramRegistry registry;
    private readonly TimeProvider clock;
    private readonly ConcurrentDictionary<(string Tenant, string Digest), ServerProgram> programs = new();
    private readonly ConcurrentDictionary<(string Tenant, string Workflow), OwnerView> owners = new();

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
        foreach (var key in this.owners.Keys)
        {
            if (string.Equals(key.Tenant, tenant, StringComparison.Ordinal))
            {
                this.owners.TryRemove(key, out _);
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
        var key = (tenant, workflowName);
        if (!this.owners.TryGetValue(key, out var owner) || this.clock.GetElapsedTime(owner.ReadAt) >= WorkflowProgramResolver.StartRefreshWindow)
        {
            Interlocked.Increment(ref this.ownerReads);
            owner = new OwnerView(this.clock.GetTimestamp(), await this.registry.ReadOwnerAsync(tenant, workflowName, cancellationToken));
            this.owners[key] = owner;
        }

        return owner.Service is { } service
            ? await this.Resolver.ResolveStartAsync(tenant, service, cancellationToken)
            : new ProgramStartResolution.NoProgram();
    }

    /// <summary>Gives the program of a published program that the resolver found.</summary>
    /// <param name="published">The published program.</param>
    /// <returns>The program of the host, made once for each tenant and digest.</returns>
    internal ServerProgram Program(ResolvedProgram.Published published)
    {
        ArgumentNullException.ThrowIfNull(published);
        var key = (published.Tenant, published.GraphDigest);
        return this.programs.TryGetValue(key, out var held)
            ? held
            : this.programs.GetOrAdd(key, static (_, state) => ServerProgram.Create(state.published, state.TerminalMessages), (published, this.TerminalMessages));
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
        return IsProgramDeployment(deploymentId) && this.programs.TryGetValue((tenant, graphDigest), out program);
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

        if (this.programs.TryGetValue((tenant, graphDigest), out var held))
        {
            return held;
        }

        var resolved = await this.Resolver.ResolvePinnedAsync(tenant, deploymentId![DeploymentPrefix.Length..], graphDigest, cancellationToken);
        return resolved?.Match<ServerProgram?>(static _ => null, this.Program);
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
    private static readonly JsonElement EmptySettings = JsonDocument.Parse("{}").RootElement.Clone();

    private readonly PortableFunctions functions;
    private DurableTerminalMessages? Messages { get; init; }

    private ServerProgram(string tenant, CompiledService service, WorkflowActivation activation, WorkflowActivationCatalog catalog, PortableFunctions functions)
    {
        this.Tenant = tenant;
        this.Service = service;
        this.Activation = activation;
        this.Catalog = catalog;
        this.functions = functions;
    }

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

    internal static string RetryOperation(string original, int attempt) =>
        Bifrost.Execution.LocalWorkflowJobs.DeriveOperation(new OperationKey(original), attempt, 0).Value;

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
            ? schemas.FirstOrDefault(entry => string.Equals(entry.Id, schemaId, StringComparison.Ordinal))?.Digest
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
        var job = this.Activation.Coordinator.Jobs.FirstOrDefault(entry => entry.Key.Name == jobName && entry.Key.Version == jobVersion);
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
        planned = this.FoldComposition(planned, 0, now);
        return EntersComposition(planned)
            ? throw new InvalidOperationException($"{ServerProgramPlanner.CompositionUnavailable}: the server cannot persist this composition at entry.")
            : planned;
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
    /// <param name="appliedEffect">The effect scope of this step. Fused handoffs keep the carrier invocation and assign a fresh effect scope per visit.</param>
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
        DateTimeOffset now, Guid? appliedEffect = null)
    {
        if (this.Activation.FindWorkflow(run.Workflow) is not { } table
            || !table.Nodes.TryGetValue(node, out var definition)
            || definition.Dispatch is not { } dispatch
            || this.Activation.Coordinator.Jobs.FirstOrDefault(entry => entry.Key == dispatch.Job) is not { } job)
        {
            return null;
        }

        WorkflowKernel.KernelSideRecord? invalid = null;
        if (outcome.Kind == AllocationOutcomeKind.Succeeded
            && (result is not { } typed || typed.Value.ValueKind == JsonValueKind.Undefined
                || this.functions.CheckIngested(job.ResultSchema, System.Runtime.InteropServices.JsonMarshal.GetRawUtf8Value(typed.Value)) is not null))
        {
            invalid = WorkflowKernel.KernelSideRecord.DecisionFailed(WorkflowKernel.DecisionFailure.Of(
                "InvalidStepResult",
                WorkflowKernel.DecisionInputKind.Job,
                node,
                invocationId.ToString("D"),
                result is { } unfit && unfit.Value.ValueKind != JsonValueKind.Undefined ? "{\"result\":" + unfit.Value.GetRawText() + "}" : null));
            outcome = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "InvalidStepResult");
            result = null;
        }
        else if (result is { } accepted)
        {
            result = accepted with { Schema = job.ResultSchema };
        }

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

        if (definition.Compensation is not null && outcome.Kind == AllocationOutcomeKind.Succeeded)
        {
            var visit = appliedEffect ?? invocationId;
            transition.Carry([EmbeddedWorkflowKernelStore.PlanKernelLedgerEntry(
                run, node, visit, workId, visit.ToString("N"))]);
        }

        transition = this.FoldComposition(transition, expectedRevision, now);
        return EntersComposition(transition)
            ? this.Unavailable(run, expectedRevision, node, state, loops, WorkflowKernel.DecisionInputKind.Job, invocationId.ToString("D"), now)
            : transition;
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
        WorkflowRunIdentity run, int expectedRevision, string node, JsonElement state, ImmutableDictionary<string, int> loops, JsonElement payload, string deliveryId, DateTimeOffset now)
    {
        var transition = DurableCoordinator.PlanEmbeddedKernelSignalConsumed(
            this.Catalog, routes: null, run, expectedRevision, node, state, loops, runOriginJson: null, payload, now, deliveryId);
        if (transition is not null)
        {
            transition = this.FoldComposition(transition, expectedRevision, now);
        }

        return transition is not null && EntersComposition(transition)
            ? this.Unavailable(run, expectedRevision, node, state, loops, WorkflowKernel.DecisionInputKind.Signal, deliveryId, now)
            : transition;
    }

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
        WorkflowRunIdentity run, int expectedRevision, string node, JsonElement state, ImmutableDictionary<string, int> loops, DurableApprovalOutcome outcome, DateTimeOffset now)
    {
        var transition = DurableCoordinator.PlanEmbeddedKernelApprovalDecision(
            this.Catalog, routes: null, run, expectedRevision, node, state, loops, runOriginJson: null, outcome, now);
        if (transition is not null)
        {
            transition = this.FoldComposition(transition, expectedRevision, now);
        }

        return transition is not null && EntersComposition(transition)
            ? this.Unavailable(run, expectedRevision, node, state, loops, WorkflowKernel.DecisionInputKind.Approval, outcome.ToString(), now)
            : transition;
    }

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
        if (transition is not null)
        {
            transition = this.FoldComposition(transition, due.Revision, now);
        }

        if (transition is null || !EntersComposition(transition))
        {
            return transition;
        }

        var run = this.Run(due.Run.Scope, due.Run.Generation, due.Run.WorkflowName, due.Run.WorkflowVersion);
        using var stateDocument = JsonDocument.Parse(due.StateJson);
        var loops = string.IsNullOrWhiteSpace(due.LoopsJson) || due.LoopsJson == "{}"
            ? ImmutableDictionary<string, int>.Empty
            : JsonSerializer.Deserialize(due.LoopsJson, DurableDefaultJsonContext.Default.ImmutableDictionaryStringInt32) ?? ImmutableDictionary<string, int>.Empty;
        return this.Unavailable(
            run, due.Revision, due.CurrentNode, stateDocument.RootElement.Clone(), loops, WorkflowKernel.DecisionInputKind.Timer, due.CursorId.ToString("D"), now);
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

    /// <summary>Makes the program of the host from a published program.</summary>
    /// <param name="published">The published program.</param>
    /// <param name="messages">The relay and codecs configured by this server.</param>
    /// <returns>The program.</returns>
    internal static ServerProgram Create(ResolvedProgram.Published published, DurableTerminalMessages? messages = null)
    {
        var service = published.Service;
        var bindings = new PublishedBindings(service);
        var workers = service.Worker.Jobs
            .Select(job => new ActivatedJobExecutable(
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
        if (service.Coordinator.Workflows.Any(static flow => flow.Nodes.Any(static node => node.Emit is not null)))
        {
            (messages ?? throw new InvalidOperationException("The published program requires a terminal message emitter.")).Validate(activation);
        }

        return new ServerProgram(published.Tenant, service, activation, catalog, functions) { Messages = messages };
    }

    /// <summary>Resolves a join whose arms finish at entry through the same kernel planner as the embedded host.</summary>
    internal DurableCoordinator.EmbeddedKernelTransition FoldComposition(
        DurableCoordinator.EmbeddedKernelTransition transition, int revision, DateTimeOffset now)
    {
        if (!EntersComposition(transition))
        {
            return transition;
        }

        var plan = EmbeddedWorkflowKernelStore.PlanKernelComposition(
            this.Catalog, routes: null, terminalMessages: this.Messages, defaultPool: "default", revision, runOriginJson: null, transition, now);
        if (plan is EmbeddedWorkflowKernelStore.KernelCompositionPlan.Start children)
        {
            transition.Composition = children;
        }

        return plan is EmbeddedWorkflowKernelStore.KernelCompositionPlan.Folded folded
            ? folded.Transition
            : transition;
    }

    private static bool EntersComposition(DurableCoordinator.EmbeddedKernelTransition transition) =>
        transition.Composition is null && transition.WaitKind is KernelWaitKind.Subworkflow or KernelWaitKind.Fork;

    private static string Derived(string digest, string part, VersionedKey job) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes($"bifrost.published/{digest}/{part}/{job.Name}@{job.Version}")));

    /// <summary>
    /// Moves a run that reaches a fork or a subworkflow to review. The input stays stored and the run keeps its state, so
    /// an operator can migrate or abandon it.
    /// </summary>
    private DurableCoordinator.EmbeddedKernelTransition Unavailable(
        WorkflowRunIdentity run,
        int expectedRevision,
        string node,
        JsonElement state,
        ImmutableDictionary<string, int> loops,
        WorkflowKernel.DecisionInputKind inputKind,
        string inputIdentity,
        DateTimeOffset now) =>
        DurableCoordinator.ReviewEmbeddedKernelDecision(
            expectedRevision,
            run,
            runOriginJson: null,
            state,
            loops,
            WorkflowKernel.DecisionFailure.Of(ServerProgramPlanner.CompositionUnavailable, inputKind, node, inputIdentity),
            now);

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
            this.Bindings = [.. requirements.Bindings.Select(binding => new ActivationComponent(binding.Id, Derived(service.Digest, "binding", new VersionedKey(binding.Id, 1))))];
            this.Readers = [.. requirements.SchemaIds.Select(schema => new ActivationComponent(schema, Derived(service.Digest, "reader", new VersionedKey(schema, 1))))];
        }

        public string ArtifactDigest { get; }

        public ImmutableArray<ActivationComponent> Bindings { get; }

        public ImmutableArray<ActivationComponent> Readers { get; }

        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments, WorkflowActivationContext context) =>
            throw new InvalidOperationException($"A published program has no binding of the host: '{binding.Id}'.");
    }
}
