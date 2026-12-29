// =============================================================================
// <copyright file="CompiledJobCatalog.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
#if BIFROST_ANALYZER
using Bifrost.Generators.ServiceModel;
#else
using Bifrost.Services;
#endif

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel.Compilation;
#else
namespace Bifrost.Services.Compilation;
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
        return role switch
        {
            ServiceRole.Coordinator => CompileCoordinator(service),
            ServiceRole.Dispatcher => CompileDispatcher(service),
            ServiceRole.Worker => CompileWorker(service),
            _ => throw new ArgumentOutOfRangeException(nameof(role)),
        };
    }

    private static CompiledJobCatalog CompileCoordinator(CompiledService service)
    {
        var header = service.Coordinator.Header;
        var sourceJobs = service.Coordinator.Jobs;
        Dictionary<VersionedKey, List<CompiledDispatchSite>>? dispatches = null;
        foreach (var workflow in service.Coordinator.Workflows)
        {
            foreach (var node in workflow.Nodes)
            {
                RecordDispatchNode(workflow.Key, node, sourceJobs.Length, ref dispatches);
            }
        }

        var contracts = new CompiledJobContract[sourceJobs.Length];
        for (var i = 0; i < sourceJobs.Length; i++)
        {
            var job = sourceJobs[i];
            var sites = dispatches is not null && dispatches.TryGetValue(job.Key, out var list)
                ? GraphValidator.WrapImmutable(list.ToArray())
                : [];
            contracts[i] = new CompiledJobContract(
                new CompiledJobIdentity(header.ServiceKey, job.Key.Name, job.Key.Version),
                job.InputSchema,
                job.ResultSchema,
                DispatchDeadlineSource.ProducerRequest,
                DispatchRetryOwner.Dispatcher,
                DispatchRetryOwner.ExecutionStore,
                sites);
        }

        return new CompiledJobCatalog(
            header,
            service.Graph.NormalizationVersion ?? 1,
            DispatchClock.CoordinatorRecorded,
            DispatchClock.AdmissionStore,
            DispatchClock.ExecutionLease,
            GraphValidator.WrapImmutable(contracts));
    }

    private static void RecordDispatchNode(
        VersionedKey workflowKey,
        NodeDefinition node,
        int capacityHint,
        ref Dictionary<VersionedKey, List<CompiledDispatchSite>>? dispatches)
    {
        if (node.Dispatch is not { } dispatch)
        {
            return;
        }

        dispatches ??= new Dictionary<VersionedKey, List<CompiledDispatchSite>>(capacityHint);
        if (!dispatches.TryGetValue(dispatch.Job, out var list))
        {
            list = new List<CompiledDispatchSite>(2);
            dispatches.Add(dispatch.Job, list);
        }

        list.Add(Site(workflowKey, node));
    }

    private static CompiledJobCatalog CompileDispatcher(CompiledService service)
    {
        var header = service.Dispatcher.Header;
        var sourceJobs = service.Dispatcher.Jobs;
        var contracts = new CompiledJobContract[sourceJobs.Length];
        for (var i = 0; i < sourceJobs.Length; i++)
        {
            var job = sourceJobs[i];
            contracts[i] = new CompiledJobContract(
                new CompiledJobIdentity(header.ServiceKey, job.Key.Name, job.Key.Version),
                job.InputSchema,
                null,
                DispatchDeadlineSource.ProducerRequest,
                DispatchRetryOwner.Dispatcher,
                DispatchRetryOwner.ExecutionStore,
                []);
        }

        return new CompiledJobCatalog(
            header,
            service.Graph.NormalizationVersion ?? 1,
            DispatchClock.CoordinatorRecorded,
            DispatchClock.AdmissionStore,
            DispatchClock.ExecutionLease,
            GraphValidator.WrapImmutable(contracts));
    }

    private static CompiledJobCatalog CompileWorker(CompiledService service)
    {
        var header = service.Worker.Header;
        var sourceJobs = service.Worker.Jobs;
        var contracts = new CompiledJobContract[sourceJobs.Length];
        for (var i = 0; i < sourceJobs.Length; i++)
        {
            var job = sourceJobs[i];
            contracts[i] = new CompiledJobContract(
                new CompiledJobIdentity(header.ServiceKey, job.Key.Name, job.Key.Version),
                job.InputSchema,
                job.ResultSchema,
                DispatchDeadlineSource.ProducerRequest,
                DispatchRetryOwner.Dispatcher,
                DispatchRetryOwner.ExecutionStore,
                []);
        }

        return new CompiledJobCatalog(
            header,
            service.Graph.NormalizationVersion ?? 1,
            DispatchClock.CoordinatorRecorded,
            DispatchClock.AdmissionStore,
            DispatchClock.ExecutionLease,
            GraphValidator.WrapImmutable(contracts));
    }

    private static CompiledDispatchSite Site(VersionedKey workflow, NodeDefinition node)
    {
        var outcomes = new CompiledOutcomeHandling[Outcomes.Length];
        var edges = node.Edges;
        for (var i = 0; i < Outcomes.Length; i++)
        {
            var kind = Outcomes[i];
            outcomes[i] = Handling(FindOutcomeEdge(edges, kind), kind);
        }

        var dispatch = node.Dispatch ?? throw new InvalidOperationException($"Dispatch node '{node.Key}' has no dispatch specification.");
        var deadline = dispatch.Deadline ?? throw new InvalidOperationException($"Dispatch node '{node.Key}' has no deadline specification.");
        return new CompiledDispatchSite(
            workflow,
            node.Key,
            DispatchDeadlineSource.WorkflowProjection,
            deadline.Id,
            node.Timeout,
            node.Retry,
            GraphValidator.WrapImmutable(outcomes));
    }

    private static EdgeDefinition? FindOutcomeEdge(ImmutableArray<EdgeDefinition> edges, EdgeKind kind)
    {
        for (var j = 0; j < edges.Length; j++)
        {
            if (edges[j].Kind == kind)
            {
                return edges[j];
            }
        }

        return null;
    }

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
