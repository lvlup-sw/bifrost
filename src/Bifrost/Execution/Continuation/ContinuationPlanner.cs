// -----------------------------------------------------------------------
// <copyright file="ContinuationPlanner.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Frozen;
using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Execution.Continuation;

/// <summary>Selects transitions for one pinned workflow from committed execution outcomes.</summary>
/// <remarks>
/// This type checks a visit against the pinned workflow and builds the stored intent and mutation.
/// It takes each edge, each reducer result and each prepared dispatch from <see cref="WorkflowPlanner"/>, which it gives its identities.
/// </remarks>
public sealed class ContinuationPlanner : IWorkflowIdentitySource
{
    private const long MaxWireInteger = 9_007_199_254_740_991;
    private static readonly ConditionalWeakTable<CoordinatorManifest, CachedCoordinatorManifest> ManifestCache = new();
    private static readonly object VerifiedSentinel = new();
    private readonly WorkflowTransitionTable transitions;
    private readonly string graphDigest;
    private readonly ActivationManifest? activation;
    private readonly WorkflowPlanner planner;
    private readonly Func<Guid> nextId;
    private readonly FrozenDictionary<VersionedKey, CoordinatorJobContract> jobs;

    /// <summary>Attaches the compiled workflow transitions and role bindings.</summary>
    /// <param name="transitions">The workflow transition table from the compiled service.</param>
    /// <param name="manifest">The corresponding compiled coordinator manifest.</param>
    /// <param name="bindings">The host's schema-checked deterministic named bindings.</param>
    /// <param name="nextId">Optional unique ID source for tests. Defaults to GUID generation.</param>
    public ContinuationPlanner(
        WorkflowTransitionTable transitions,
        CoordinatorManifest manifest,
        IContinuationBindings bindings,
        Func<Guid>? nextId = null) : this(transitions, manifest, bindings, null, nextId)
    {
    }

    /// <summary>Attaches the compiled transitions and bindings for a specific immutable activation.</summary>
    public ContinuationPlanner(
        WorkflowTransitionTable transitions,
        CoordinatorManifest manifest,
        IContinuationBindings bindings,
        ActivationManifest? activation,
        Func<Guid>? nextId)
    {
        ArgumentNullException.ThrowIfNull(transitions);
        ArgumentNullException.ThrowIfNull(manifest);
        ArgumentNullException.ThrowIfNull(bindings);
        if (manifest.Header.Role != ServiceRole.Coordinator)
        {
            throw new ArgumentException("The transition table must come from this coordinator manifest.", nameof(transitions));
        }

        var cached = ManifestCache.GetValue(manifest, CreateManifestCache);
        if (!cached.IsVerified(manifest, transitions))
        {
            throw new ArgumentException("The transition table must come from this coordinator manifest.", nameof(transitions));
        }

        this.transitions = transitions;
        this.graphDigest = manifest.Header.GraphDigest;
        if (activation is not null && (activation.GraphDigest != this.graphDigest || activation.Service != manifest.Header.ServiceKey))
        {
            throw new ArgumentException("The activation does not match the coordinator graph.", nameof(activation));
        }

        this.activation = activation;
        this.planner = new WorkflowPlanner(transitions, bindings);
        this.nextId = nextId ?? Guid.CreateVersion7;
        this.jobs = cached.GetJobs(manifest);
    }

    /// <summary>Projects an immutable request for a new visit to a dispatch node.</summary>
    /// <param name="run">The workflow and generation already selected by the trusted host.</param>
    /// <param name="node">The current dispatch node key.</param>
    /// <param name="cursorId">The stable identity of the current cursor in that generation.</param>
    /// <param name="state">The state for the request and operation projections.</param>
    /// <returns>An intent ready to persist together with its first admission message.</returns>
    /// <remarks>Redelivery uses the stored intent. Invoke this method only when entering a new visit.</remarks>
    public DispatchIntent Prepare(WorkflowRunIdentity run, string node, Guid cursorId, JsonElement state) =>
        this.TryPrepare(run, node, cursorId, state).Match(
            static intent => intent,
            static failure =>
            {
                failure.Throw();
                throw failure.Exception;
            });

    /// <summary>Projects an immutable request for a new visit to a dispatch node, returning a closed outcome on workflow-code failure.</summary>
    internal WorkflowCodeOutcome<DispatchIntent> TryPrepare(WorkflowRunIdentity run, string node, Guid cursorId, JsonElement state)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentException.ThrowIfNullOrWhiteSpace(node);
        this.ValidateVisit(run, cursorId, state);

        if (!this.transitions.TryGetNode(node, out var slot))
        {
            throw new ArgumentException("The node must be a compiled dispatch with a registered job contract.", nameof(node));
        }

        return this.TryPrepareSlot(run, in slot, cursorId, state, nameof(node));
    }

    private void ValidateVisit(WorkflowRunIdentity run, Guid cursorId, JsonElement state)
    {
        _ = PortableIdentity.RequireIdentifier(run.Tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(run.Scope);
        if (!this.Matches(run) || run.Generation is < 1 or > MaxWireInteger
            || (run.Scope.Length > 128 && Encoding.UTF8.GetByteCount(run.Scope) > 512)
            || cursorId == Guid.Empty || state.ValueKind == JsonValueKind.Undefined)
        {
            throw new ArgumentException("The visit must match the pinned workflow, generation and cursor.", nameof(run));
        }
    }

    private WorkflowCodeOutcome<DispatchIntent> TryPrepareSlot(
        WorkflowRunIdentity run,
        in WorkflowTransitionTable.NodeSlot slot,
        Guid cursorId,
        JsonElement state,
        string nodeParamName = "node")
    {
        var definition = slot.Definition;
        if (definition.Dispatch is not { } dispatch
            || definition.Kind != NodeKind.Dispatch || !this.jobs.TryGetValue(dispatch.Job, out var job))
        {
            throw new ArgumentException("The node must be a compiled dispatch with a registered job contract.", nodeParamName);
        }

        return this.planner.TryPrepareDispatch(dispatch, slot.Key, state, this).Match(
            (Activation: this.activation, Run: run, NodeKey: slot.Key, CursorId: cursorId, Job: job, Definition: definition),
            static (ctx, prepared) =>
            {
                byte[] rawBytes = JsonMarshal.GetRawUtf8Value(prepared.Request).ToArray();
                return WorkflowCodeOutcome<DispatchIntent>.Succeeded(new DispatchIntent(
                    ctx.Run, ctx.NodeKey, ctx.CursorId, prepared.InvocationId, ctx.Job.Key, ctx.Job.InputSchema, ctx.Job.ResultSchema,
                    prepared.Operation, prepared.Deadline, ImmutableCollectionsMarshal.AsImmutableArray(rawBytes))
                {
                    Executable = ctx.Activation?.GetExecutable(ctx.Job.Key),
                    ExecutionTimeout = ctx.Definition.Timeout,
                    AuthoredRetry = ctx.Definition.Retry,
                });
            },
            static (_, failure) => WorkflowCodeOutcome<DispatchIntent>.Failed(failure));
    }

    /// <summary>Projects an immutable request for a compensating job dispatch associated with a completed visit.</summary>
    /// <param name="run">The workflow and generation already selected by the trusted host.</param>
    /// <param name="node">The forward dispatch node key being compensated.</param>
    /// <param name="cursorId">The stable identity of the compensation cursor in that generation.</param>
    /// <param name="state">The current workflow state.</param>
    /// <param name="context">The compensation context identifying the original visit, effect, and rollback sequence.</param>
    /// <param name="defaultDeadline">Fallback admission deadline when the compensation omits a deadline binding.</param>
    /// <param name="attempt">The 1-based compensation attempt index for retry operation-key disambiguation.</param>
    /// <returns>An intent ready to persist together with its admission message.</returns>
    public DispatchIntent PrepareCompensation(
        WorkflowRunIdentity run,
        string node,
        Guid cursorId,
        JsonElement state,
        CompensationContext context,
        DateTimeOffset defaultDeadline,
        int attempt = 1) =>
        this.TryPrepareCompensation(run, node, cursorId, state, context, defaultDeadline, attempt).Match(
            static intent => intent,
            static failure =>
            {
                failure.Throw();
                throw failure.Exception;
            });

    /// <summary>Projects an immutable request for a compensating job dispatch, returning a closed outcome on workflow-code failure.</summary>
    internal WorkflowCodeOutcome<DispatchIntent> TryPrepareCompensation(
        WorkflowRunIdentity run,
        string node,
        Guid cursorId,
        JsonElement state,
        CompensationContext context,
        DateTimeOffset defaultDeadline,
        int attempt = 1)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentException.ThrowIfNullOrWhiteSpace(node);
        ArgumentNullException.ThrowIfNull(context);
        ArgumentOutOfRangeException.ThrowIfLessThan(attempt, 1);
        this.ValidateVisit(run, cursorId, state);

        if (!this.transitions.TryGetNode(node, out var compSlot)
            || compSlot.Definition.Compensation?.Dispatch is not { } compDispatch
            || !this.jobs.TryGetValue(compDispatch.Job, out var job))
        {
            throw new ArgumentException("The node must declare a compiled compensating job contract.", nameof(node));
        }

        var contextJson = this.planner.CompensationArgument(context);
        return this.planner.TryPrepareCompensation(compDispatch, node, state, contextJson, attempt, defaultDeadline, this).Match(
            (Activation: this.activation, Run: run, Node: node, CursorId: cursorId, Job: job, Dispatch: compDispatch),
            static (ctx, prepared) =>
            {
                byte[] rawBytes = JsonMarshal.GetRawUtf8Value(prepared.Request).ToArray();
                return WorkflowCodeOutcome<DispatchIntent>.Succeeded(new DispatchIntent(
                    ctx.Run, ctx.Node, ctx.CursorId, prepared.InvocationId, ctx.Job.Key, ctx.Job.InputSchema, ctx.Job.ResultSchema,
                    prepared.Operation, prepared.Deadline, ImmutableCollectionsMarshal.AsImmutableArray(rawBytes))
                {
                    Executable = ctx.Activation?.GetExecutable(ctx.Job.Key),
                    AuthoredRetry = ctx.Dispatch.Retry,
                });
            },
            static (_, failure) => WorkflowCodeOutcome<DispatchIntent>.Failed(failure));
    }

    /// <summary>Plans a transition for the exact latest committed outcome and visit.</summary>
    /// <param name="notification">The untrusted notice address and revision.</param>
    /// <param name="observation">The corresponding snapshot from guarded storage.</param>
    /// <returns>A transition to stage or the reason the notification must not advance.</returns>
    public ContinuationDecision Plan(OutcomeNotification notification, ContinuationObservation? observation) =>
        this.TryPlan(notification, observation).Match(
            static decision => decision,
            static failure =>
            {
                failure.Throw();
                throw failure.Exception;
            });

    /// <summary>Plans a transition for the exact latest committed outcome, returning a closed outcome on workflow-code failure.</summary>
    internal WorkflowCodeOutcome<ContinuationDecision> TryPlan(OutcomeNotification notification, ContinuationObservation? observation)
    {
        ArgumentNullException.ThrowIfNull(notification);
        if (!IsValidNotice(notification) || observation is null
            || observation.Visit.Intent.Address != notification.Address || observation.Visit.WorkId != notification.WorkId)
        {
            return WorkflowCodeOutcome<ContinuationDecision>.Succeeded(Reconcile("The notification does not identify a linked workflow visit."));
        }

        var visit = observation.Visit;
        if (observation.ActiveGeneration > visit.Intent.Run.Generation || visit.Phase == DispatchPhase.Superseded)
        {
            return WorkflowCodeOutcome<ContinuationDecision>.Succeeded(new ContinuationDecision(ContinuationDisposition.Superseded));
        }

        if (!this.Matches(visit.Intent.Run) || observation.ActiveGeneration != visit.Intent.Run.Generation
            || observation.State.ValueKind == JsonValueKind.Undefined)
        {
            return WorkflowCodeOutcome<ContinuationDecision>.Succeeded(Reconcile("The workflow state or active generation does not match the pinned definition."));
        }

        if (visit.Phase == DispatchPhase.Completed || notification.Revision <= visit.LastOutcomeRevision
            || observation.CurrentWorkRevision > notification.Revision)
        {
            return WorkflowCodeOutcome<ContinuationDecision>.Succeeded(new ContinuationDecision(ContinuationDisposition.Ignored));
        }

        if (visit.Phase is not (DispatchPhase.AwaitingOutcome or DispatchPhase.AwaitingReview)
            || observation.CurrentWorkRevision != notification.Revision
            || observation.CommittedOutcome is not { } outcome || outcome.Notification != notification)
        {
            return WorkflowCodeOutcome<ContinuationDecision>.Succeeded(Reconcile("The exact revision has no current committed outcome for this waiting visit."));
        }

        return this.TrySelect(observation, outcome);
    }

    /// <summary>Reads and conditionally stages the continuation inside the supplied transaction.</summary>
    /// <param name="notification">The delivered notice.</param>
    /// <param name="transaction">The caller's guarded continuation storage.</param>
    /// <param name="cancellationToken">Cancels storage operations.</param>
    /// <returns>The decision. The caller still owns commit or rollback.</returns>
    public async ValueTask<ContinuationDecision> ResumeAsync(
        OutcomeNotification notification, IContinuationTransaction transaction, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(notification);
        ArgumentNullException.ThrowIfNull(transaction);
        if (!IsValidNotice(notification))
        {
            return Reconcile("The notification does not have a complete workflow address and revision.");
        }

        var observation = await transaction.ObserveAsync(notification, cancellationToken);
        var decision = this.Plan(notification, observation);
        if (decision.Mutation is { } mutation
            && !await transaction.TryStageAsync(observation!, mutation, cancellationToken))
        {
            return new ContinuationDecision(ContinuationDisposition.Conflict, Reason: "The observed visit changed.");
        }

        return decision;
    }

    private static bool IsValidNotice(OutcomeNotification notification) =>
        notification.WorkId != Guid.Empty && notification.Revision is >= 1 and <= MaxWireInteger
        && notification.Address is { InvocationId: var invocation, Generation: >= 1 and <= MaxWireInteger } address
        && invocation != Guid.Empty && !string.IsNullOrWhiteSpace(address.Tenant) && !string.IsNullOrWhiteSpace(address.Scope);

    private static ContinuationDecision Reconcile(string reason) => new(ContinuationDisposition.Reconcile, Reason: reason);

    private static bool IsOutcome(EdgeKind kind) => kind is EdgeKind.Success or EdgeKind.Failure
        or EdgeKind.Cancelled or EdgeKind.Superseded or EdgeKind.ReviewRequired;

    private WorkflowCodeOutcome<ContinuationDecision> TrySelect(ContinuationObservation observation, CommittedDispatchOutcome outcome)
    {
        var visit = observation.Visit;
        var kind = outcome.Kind;
        if (!this.transitions.TryGetNode(visit.Intent.Node, out var sourceSlot)
            || !sourceSlot.EdgesInitialized
            || sourceSlot.Definition.Dispatch?.Job != visit.Intent.Job
            || !this.jobs.TryGetValue(visit.Intent.Job, out var job)
            || visit.Intent.InputSchema != job.InputSchema || visit.Intent.ResultSchema != job.ResultSchema
            || !IsOutcome(kind)
            || this.planner.Edge(in sourceSlot, kind, out var targetIndex) is not { } edge)
        {
            if (sourceSlot.Key is not null && !sourceSlot.EdgesInitialized
                && sourceSlot.Definition.Dispatch?.Job == visit.Intent.Job
                && this.jobs.TryGetValue(visit.Intent.Job, out var fallbackJob)
                && visit.Intent.InputSchema == fallbackJob.InputSchema
                && visit.Intent.ResultSchema == fallbackJob.ResultSchema
                && IsOutcome(kind))
            {
                _ = this.transitions.FindEdge(visit.Intent.Node, kind);
            }

            return WorkflowCodeOutcome<ContinuationDecision>.Succeeded(Reconcile("The persisted dispatch or outcome edge does not match the compiled job."));
        }

        if (kind == EdgeKind.Success && (outcome.ResultSchema != job.ResultSchema || outcome.Result.ValueKind == JsonValueKind.Undefined))
        {
            return WorkflowCodeOutcome<ContinuationDecision>.Succeeded(Reconcile("The committed success result does not match the job's result schema."));
        }

        var reduced = edge.Function is null
            ? WorkflowCodeOutcome<JsonElement>.Succeeded(observation.State.Clone())
            : this.planner.TryReduce(edge, observation.State, new WorkflowDispatchOutcome(
                kind, outcome.Result, outcome.FailureCode, outcome.Detail, outcome.Notification.Address.Generation));
        return reduced.Match(
            (Planner: this, Visit: visit, Kind: kind, Edge: edge, TargetIndex: targetIndex, Revision: outcome.Notification.Revision),
            static (ctx, state) => ctx.Planner.FinishSelect(ctx.Visit, ctx.Kind, ctx.Edge, ctx.TargetIndex, ctx.Revision, state),
            static (_, failure) => WorkflowCodeOutcome<ContinuationDecision>.Failed(failure));
    }

    private WorkflowCodeOutcome<ContinuationDecision> FinishSelect(
        DispatchVisit visit,
        EdgeKind kind,
        EdgeDefinition edge,
        int targetIndex,
        long revision,
        JsonElement state)
    {
        if (state.ValueKind == JsonValueKind.Undefined)
        {
            return WorkflowCodeOutcome<ContinuationDecision>.Failed(new WorkflowCodeFailure(
                new InvalidOperationException("The continuation reducer did not return its declared workflow state."),
                "reducer",
                edge.Function?.Id));
        }

        string? nextNode = kind == EdgeKind.Superseded ? null : edge.Target;
        var phase = kind switch
        {
            EdgeKind.Superseded => DispatchPhase.Superseded,
            EdgeKind.ReviewRequired when nextNode is null => DispatchPhase.AwaitingReview,
            _ => DispatchPhase.Completed,
        };
        var after = visit with { Phase = phase, LastOutcomeRevision = revision };
        Guid? nextCursor = nextNode is not null ? this.CreateId() : null;
        return this.TryPrepareNextDispatch(visit.Intent.Run, nextNode, targetIndex, nextCursor, state).Match(
            (Visit: visit, After: after, State: state, NextNode: nextNode, NextCursor: nextCursor),
            static (ctx, nextIntent) =>
            {
                if (ctx.NextCursor == ctx.Visit.Intent.CursorId || nextIntent?.InvocationId == ctx.Visit.Intent.InvocationId)
                {
                    throw new InvalidOperationException("The successor must have a fresh visit identity.");
                }

                return WorkflowCodeOutcome<ContinuationDecision>.Succeeded(
                    new ContinuationDecision(ContinuationDisposition.Selected, new(ctx.Visit, ctx.After, ctx.State, ctx.NextNode, ctx.NextCursor, nextIntent)));
            },
            static (_, failure) => WorkflowCodeOutcome<ContinuationDecision>.Failed(failure));
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
    private WorkflowCodeOutcome<DispatchIntent?> TryPrepareNextDispatch(
        WorkflowRunIdentity run,
        string? nextNode,
        int targetIndex,
        Guid? nextCursor,
        JsonElement state)
    {
        if (nextNode is null || nextCursor is not { } cursorId)
        {
            return WorkflowCodeOutcome<DispatchIntent?>.Succeeded(null);
        }

        if (targetIndex >= 0)
        {
            ref readonly var nextSlot = ref this.transitions.SlotAt(targetIndex);
            if (nextSlot.Definition.Kind != NodeKind.Dispatch)
            {
                return WorkflowCodeOutcome<DispatchIntent?>.Succeeded(null);
            }

            this.ValidateVisit(run, cursorId, state);
            return this.TryPrepareSlot(run, in nextSlot, cursorId, state).Match(
                static intent => WorkflowCodeOutcome<DispatchIntent?>.Succeeded(intent),
                static failure => WorkflowCodeOutcome<DispatchIntent?>.Failed(failure));
        }

        if (this.transitions.Nodes[nextNode].Kind != NodeKind.Dispatch)
        {
            return WorkflowCodeOutcome<DispatchIntent?>.Succeeded(null);
        }

        return this.TryPrepare(run, nextNode, cursorId, state).Match(
            static intent => WorkflowCodeOutcome<DispatchIntent?>.Succeeded(intent),
            static failure => WorkflowCodeOutcome<DispatchIntent?>.Failed(failure));
    }

    private bool Matches(WorkflowRunIdentity run) => run.Workflow == this.transitions.Key && run.GraphDigest == this.graphDigest
        && run.ActivationId == this.activation?.Identity;

    /// <inheritdoc />
    Guid IWorkflowIdentitySource.Next(WorkflowIdentityRole role, VersionedKey workflow, string node) => this.CreateId();

    private Guid CreateId()
    {
        var id = this.nextId();
        return id != Guid.Empty ? id : throw new InvalidOperationException("A visit identity must not be empty.");
    }

    private static CachedCoordinatorManifest CreateManifestCache(CoordinatorManifest _) =>
        new();

    private sealed class CachedCoordinatorManifest
    {
        private readonly ConditionalWeakTable<WorkflowTransitionTable, object> verifiedTables = new();
        private FrozenDictionary<VersionedKey, CoordinatorJobContract>? jobs;

        public FrozenDictionary<VersionedKey, CoordinatorJobContract> GetJobs(CoordinatorManifest manifest) =>
            this.jobs ??= manifest.Jobs.ToFrozenDictionary(static job => job.Key);

        public bool IsVerified(CoordinatorManifest manifest, WorkflowTransitionTable transitions)
        {
            if (this.verifiedTables.TryGetValue(transitions, out _))
            {
                return true;
            }

            foreach (var workflow in manifest.Workflows)
            {
                if (!transitions.Matches(workflow))
                {
                    continue;
                }

                this.verifiedTables.TryAdd(transitions, VerifiedSentinel);
                return true;
            }

            return false;
        }
    }
}
