// =============================================================================
// <copyright file="CompiledJobCatalog.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
#if STRATEGOS_ANALYZER
using Strategos.Generators.ServiceModel;
#else
using Strategos.Services;
#endif

#if STRATEGOS_ANALYZER
namespace Strategos.Generators.ServiceModel.Compilation;
#else
namespace Strategos.Services.Compilation;
#endif

/// <summary>A generated job identity independent of CLR type, handler assembly and deployment.</summary>
public sealed record CompiledJobIdentity(string Service, string Job, int Version);

/// <summary>The authoritative clock for one stage of an execution.</summary>
public enum DispatchClock
{
    /// <summary>The recorded fact supplied to deterministic coordinator code.</summary>
    CoordinatorRecorded,

    /// <summary>The execution store clock used when deciding admission under the decision lock.</summary>
    AdmissionStore,

    /// <summary>The execution store clock used to fence a work attempt after admission.</summary>
    ExecutionLease,
}

/// <summary>The compiled source of an admission deadline.</summary>
public enum DispatchDeadlineSource
{
    /// <summary>The originating producer supplies an absolute deadline before submitting.</summary>
    ProducerRequest,

    /// <summary>A named coordinator projection selects an absolute deadline before admission.</summary>
    WorkflowProjection,
}

/// <summary>The durable role that owns a retry decision.</summary>
public enum DispatchRetryOwner
{
    /// <summary>The Dispatcher repeats the original admission after the pool defers it.</summary>
    Dispatcher,

    /// <summary>The execution store owns attempt retry within the pinned recovery contract.</summary>
    ExecutionStore,
}

/// <summary>The continuation behavior for a committed outcome.</summary>
public enum DispatchOutcomeBehavior
{
    /// <summary>A named reducer handles the outcome and may select its declared successor.</summary>
    Reduce,

    /// <summary>The visit completes and retains the recorded state without applying a reducer.</summary>
    Complete,

    /// <summary>The planner reconciles an outcome with no matching authorized route.</summary>
    Reconcile,

    /// <summary>The original visit is superseded and cannot start its successor.</summary>
    Supersede,

    /// <summary>The same visit waits for reconciliation and a new committed outcome.</summary>
    SuspendForReview,
}

/// <summary>The compiled behavior for a durable outcome.</summary>
public sealed record CompiledOutcomeHandling(EdgeKind Outcome, DispatchOutcomeBehavior Behavior, string? Target = null, string? ReducerBinding = null);

/// <summary>Dispatch policy as seen at a specific declared workflow visit.</summary>
/// <remarks>An absent timeout leaves no authored per-attempt limit. An absent retry override uses the deployment policy.</remarks>
public sealed record CompiledDispatchSite(
    VersionedKey Workflow,
    string Node,
    DispatchDeadlineSource AdmissionDeadline,
    string AdmissionDeadlineBinding,
    TimeSpan? ExecutionTimeout,
    RetryPolicy? Retry,
    ImmutableArray<CompiledOutcomeHandling> Outcomes);

/// <summary>The typed job schemas and dispatch defaults visible to this host role.</summary>
public sealed record CompiledJobContract(
    CompiledJobIdentity Identity,
    string InputSchema,
    string? ResultSchema,
    DispatchDeadlineSource DirectAdmissionDeadline,
    DispatchRetryOwner AdmissionRetryOwner,
    DispatchRetryOwner AttemptRetryOwner,
    ImmutableArray<CompiledDispatchSite> WorkflowDispatches);

/// <summary>A role-filtered catalog with stable job identities and distinct execution clocks.</summary>
public sealed record CompiledJobCatalog(
    RoleManifestHeader Header,
    int NormalizationVersion,
    DispatchClock CoordinatorClock,
    DispatchClock AdmissionClock,
    DispatchClock AttemptClock,
    ImmutableArray<CompiledJobContract> Jobs);

internal static class JobCatalogCompiler
{
    private static readonly EdgeKind[] Outcomes =
        [EdgeKind.Success, EdgeKind.Failure, EdgeKind.Cancelled, EdgeKind.Superseded, EdgeKind.ReviewRequired];

    internal static CompiledJobCatalog Compile(CompiledService service, ServiceRole role)
    {
        var (header, jobs) = role switch
        {
            ServiceRole.Coordinator => (service.Coordinator.Header, service.Coordinator.Jobs
                .Select(job => (job.Key, job.InputSchema, (string?)job.ResultSchema))),
            ServiceRole.Dispatcher => (service.Dispatcher.Header, service.Dispatcher.Jobs
                .Select(job => (job.Key, job.InputSchema, (string?)null))),
            ServiceRole.Worker => (service.Worker.Header, service.Worker.Jobs
                .Select(job => (job.Key, job.InputSchema, (string?)job.ResultSchema))),
            _ => throw new ArgumentOutOfRangeException(nameof(role)),
        };
        var dispatches = role == ServiceRole.Coordinator
            ? service.Coordinator.Workflows.SelectMany(workflow => workflow.Nodes.Where(node => node.Dispatch is not null)
                .Select(node => (node.Dispatch!.Job, Site(workflow.Key, node)))).ToLookup(item => item.Job)
            : null;
        return new(header, service.Graph.NormalizationVersion ?? 1, DispatchClock.CoordinatorRecorded,
            DispatchClock.AdmissionStore, DispatchClock.ExecutionLease,
            [.. jobs.Select(job => new CompiledJobContract(new(header.ServiceKey, job.Key.Name, job.Key.Version),
                job.InputSchema, job.Item3, DispatchDeadlineSource.ProducerRequest, DispatchRetryOwner.Dispatcher,
                DispatchRetryOwner.ExecutionStore, dispatches is null ? [] : [.. dispatches[job.Key].Select(item => item.Item2)]))]);
    }

    private static CompiledDispatchSite Site(VersionedKey workflow, NodeDefinition node) =>
        new(workflow, node.Key, DispatchDeadlineSource.WorkflowProjection, node.Dispatch!.Deadline!.Id, node.Timeout, node.Retry,
            [.. Outcomes.Select(kind => Handling(node.Edges.FirstOrDefault(edge => edge.Kind == kind), kind))]);

    private static CompiledOutcomeHandling Handling(EdgeDefinition? edge, EdgeKind kind) =>
        new(kind, (kind, edge) switch
        {
            (EdgeKind.Superseded, _) => DispatchOutcomeBehavior.Supersede,
            (EdgeKind.ReviewRequired, { Target: null }) => DispatchOutcomeBehavior.SuspendForReview,
            (_, { Function: not null }) => DispatchOutcomeBehavior.Reduce,
            (_, not null) => DispatchOutcomeBehavior.Complete,
            _ => DispatchOutcomeBehavior.Reconcile,
        }, kind == EdgeKind.Superseded ? null : edge?.Target, edge?.Function?.Id);
}
