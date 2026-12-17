using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using System.Text.Json;

using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Workflow;

/// <summary>Caches compiled transition plans, continuation planners, and activation bindings for warm coordinator resumes.</summary>
internal static class DurableActivationExecutionCache
{
    private const int MaxCachedBindings = 512;
    private static readonly ConditionalWeakTable<WorkflowActivationCatalog, CatalogCache> Catalogs = new();

    [ThreadStatic]
    private static MruBindingEntry mruBinding;

    internal static CoordinatorPlan ResolveCurrent(
        WorkflowActivationCatalog catalog,
        WorkflowActivation activation,
        WorkflowRunIdentity run,
        WorkflowActivationInputs inputs,
        DateTimeOffset? recordedAt,
        string? ingressActor)
    {
        var cache = Catalogs.GetValue(catalog, static c => new CatalogCache(c));
        return cache.Resolve(activation, run, inputs, recordedAt, ingressActor);
    }

    internal static CoordinatorPlan Restore(
        WorkflowActivationCatalog catalog,
        WorkflowRunDocument run,
        DateTimeOffset recordedAt)
    {
        var cache = Catalogs.GetValue(catalog, static c => new CatalogCache(c));
        return cache.Restore(run, recordedAt);
    }

    internal readonly record struct CoordinatorPlan(
        WorkflowTransitionTable Table,
        BoundContinuationPlanner Planner,
        IContinuationBindings Bindings,
        WorkflowActivation Activation,
        WorkflowActivationInputs Inputs,
        string? IngressActor);

    internal readonly struct BoundContinuationPlanner(
        ScopedContinuationPlanner planner,
        IContinuationBindings bindings,
        DateTimeOffset? executionDeadline)
    {
        private DispatchIntent Bound(DispatchIntent intent) =>
            executionDeadline is { } cutoff ? intent with
            {
                AdmissionDeadline = cutoff < intent.AdmissionDeadline ? cutoff : intent.AdmissionDeadline,
                ExecutionDeadline = cutoff,
            } : intent;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public DispatchIntent Prepare(WorkflowRunIdentity run, string node, Guid cursorId, JsonElement state) =>
            this.Bound(planner.Prepare(bindings, run, node, cursorId, state));

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public DispatchIntent PrepareCompensation(
            WorkflowRunIdentity run,
            string node,
            Guid cursorId,
            JsonElement state,
            CompensationContext context,
            DateTimeOffset defaultDeadline,
            int attempt = 1) =>
            planner.PrepareCompensation(bindings, run, node, cursorId, state, context, defaultDeadline, attempt);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ContinuationDecision Plan(OutcomeNotification notice, ContinuationObservation observation)
        {
            var decision = planner.Plan(bindings, notice, observation);
            return executionDeadline.HasValue && decision.Mutation is { NextIntent: { } next } mutation
                ? decision with { Mutation = mutation with { NextIntent = this.Bound(next) } }
                : decision;
        }
    }

    internal sealed class ScopedContinuationPlanner
    {
        private readonly ContinuationPlanner planner;
        private readonly ThreadScopedBindings proxy;

        public ScopedContinuationPlanner(WorkflowTransitionTable table, WorkflowActivation activation)
        {
            this.proxy = new ThreadScopedBindings();
            this.planner = new ContinuationPlanner(table, activation.Coordinator, this.proxy, activation.Manifest, null);
        }

        public DispatchIntent Prepare(IContinuationBindings bindings, WorkflowRunIdentity run, string node, Guid cursorId, JsonElement state)
        {
            var previous = this.proxy.Push(bindings);
            try
            {
                return this.planner.Prepare(run, node, cursorId, state);
            }
            finally
            {
                this.proxy.Pop(previous);
            }
        }

        public DispatchIntent PrepareCompensation(
            IContinuationBindings bindings,
            WorkflowRunIdentity run,
            string node,
            Guid cursorId,
            JsonElement state,
            CompensationContext context,
            DateTimeOffset defaultDeadline,
            int attempt)
        {
            var previous = this.proxy.Push(bindings);
            try
            {
                return this.planner.PrepareCompensation(run, node, cursorId, state, context, defaultDeadline, attempt);
            }
            finally
            {
                this.proxy.Pop(previous);
            }
        }

        public ContinuationDecision Plan(IContinuationBindings bindings, OutcomeNotification notice, ContinuationObservation observation)
        {
            var previous = this.proxy.Push(bindings);
            try
            {
                return this.planner.Plan(notice, observation);
            }
            finally
            {
                this.proxy.Pop(previous);
            }
        }
    }

    private sealed class ThreadScopedBindings : IContinuationBindings
    {
        [ThreadStatic]
        private static IContinuationBindings? current;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IContinuationBindings? Push(IContinuationBindings next)
        {
            var prior = current;
            current = next;
            return prior;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Pop(IContinuationBindings? prior) => current = prior;

        public JsonElement Invoke(BindingReference reference, ImmutableArray<JsonElement> arguments)
        {
            var active = current ?? throw new InvalidOperationException("No active continuation bindings are in scope.");
            return active.Invoke(reference, arguments);
        }
    }

    private sealed class CatalogCache
    {
        private readonly FrozenDictionary<string, ActivationEntry> byActivationId;
        private readonly FrozenDictionary<(string ActivationId, VersionedKey Workflow), WorkflowEntry> byWorkflow;
        private readonly ConcurrentDictionary<(string ActivationId, string ManifestJson), byte> verifiedManifestStrings = new();

        public CatalogCache(WorkflowActivationCatalog catalog)
        {
            var activations = new Dictionary<string, ActivationEntry>(StringComparer.Ordinal);
            var workflows = new Dictionary<(string ActivationId, VersionedKey Workflow), WorkflowEntry>();
            foreach (var activation in catalog.Activations)
            {
                string id = activation.Manifest.Identity;
                activations[id] = new ActivationEntry(activation, activation.Manifest.CanonicalJson);
                foreach (var wf in activation.Coordinator.Workflows)
                {
                    if (activation.FindWorkflow(wf.Key) is { } table)
                    {
                        workflows[(id, wf.Key)] = new WorkflowEntry(
                            activation,
                            table,
                            new ScopedContinuationPlanner(table, activation),
                            activation.Manifest.CanonicalJson);
                    }
                }
            }

            this.byActivationId = activations.ToFrozenDictionary(StringComparer.Ordinal);
            this.byWorkflow = workflows.ToFrozenDictionary();
        }

        public CoordinatorPlan Resolve(
            WorkflowActivation activation,
            WorkflowRunIdentity run,
            WorkflowActivationInputs inputs,
            DateTimeOffset? recordedAt,
            string? ingressActor)
        {
            string activationId = activation.Manifest.Identity;
            if (this.byWorkflow.TryGetValue((activationId, run.Workflow), out var entry) &&
                ReferenceEquals(entry.Activation, activation))
            {
                var bound = this.ResolveBindings(activation, activationId, inputs, recordedAt);
                return new CoordinatorPlan(entry.Table, new BoundContinuationPlanner(entry.Planner, bound, inputs.ExecutionDeadline), bound, activation, inputs, ingressActor);
            }

            var fallbackTable = activation.FindWorkflow(run.Workflow)
                ?? throw new InvalidOperationException("The activated workflow is unavailable.");
            var fallbackPlanner = new ScopedContinuationPlanner(fallbackTable, activation);
            var fallbackBindings = this.ResolveBindings(activation, activationId, inputs, recordedAt);
            return new CoordinatorPlan(fallbackTable, new BoundContinuationPlanner(fallbackPlanner, fallbackBindings, inputs.ExecutionDeadline), fallbackBindings, activation, inputs, ingressActor);
        }

        public CoordinatorPlan Restore(WorkflowRunDocument run, DateTimeOffset recordedAt)
        {
            if (run.Run.ActivationId is not { } activationId ||
                !this.byActivationId.TryGetValue(activationId, out var actEntry) ||
                !this.MatchesCanonicalManifest(activationId, actEntry.CanonicalJson, run.ActivationManifest))
            {
                throw new InvalidOperationException("The original workflow executable activation is unavailable.");
            }

            if (!this.byWorkflow.TryGetValue((activationId, run.Run.Workflow), out var wfEntry))
            {
                throw new InvalidOperationException("The activated workflow is unavailable.");
            }

            var bound = this.ResolveBindings(wfEntry.Activation, activationId, run.Inputs, recordedAt);
            return new CoordinatorPlan(wfEntry.Table, new BoundContinuationPlanner(wfEntry.Planner, bound, run.Inputs.ExecutionDeadline), bound, wfEntry.Activation, run.Inputs, run.IngressActor);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool MatchesCanonicalManifest(string activationId, string expectedCanonical, string actualManifest)
        {
            if (actualManifest.Length == 0 || ReferenceEquals(expectedCanonical, actualManifest))
            {
                return true;
            }

            if (expectedCanonical.Length != actualManifest.Length)
            {
                return false;
            }

            if (this.verifiedManifestStrings.ContainsKey((activationId, actualManifest)))
            {
                return true;
            }

            if (!string.Equals(expectedCanonical, actualManifest, StringComparison.Ordinal))
            {
                return false;
            }

            if (this.verifiedManifestStrings.Count < MaxCachedBindings)
            {
                this.verifiedManifestStrings.TryAdd((activationId, actualManifest), 1);
            }

            return true;
        }

        /// <remarks>Each activation and outcome captures its own time. Rebind on a miss to avoid locking every cache bucket.</remarks>
        private IContinuationBindings ResolveBindings(
            WorkflowActivation activation,
            string activationId,
            WorkflowActivationInputs inputs,
            DateTimeOffset? recordedAt)
        {
            ArgumentNullException.ThrowIfNull(inputs);
            long capturedUtcTicks = inputs.CapturedAt.UtcTicks;
            long recordedUtcTicks = recordedAt?.UtcTicks ?? long.MinValue;

            var mru = mruBinding;
            if (ReferenceEquals(mru.Activation, activation) &&
                mru.CapturedUtcTicks == capturedUtcTicks &&
                mru.RecordedUtcTicks == recordedUtcTicks &&
                string.Equals(mru.FactsJson, inputs.FactsJson, StringComparison.Ordinal) &&
                mru.Bound is not null)
            {
                return mru.Bound;
            }

            var created = activation.Bind(inputs, recordedAt);
            mruBinding = new MruBindingEntry(activation, capturedUtcTicks, recordedUtcTicks, inputs.FactsJson, created);
            return created;
        }
    }

    private readonly record struct ActivationEntry(WorkflowActivation Activation, string CanonicalJson);

    private readonly record struct WorkflowEntry(
        WorkflowActivation Activation,
        WorkflowTransitionTable Table,
        ScopedContinuationPlanner Planner,
        string CanonicalJson);

    private readonly record struct MruBindingEntry(
        WorkflowActivation? Activation,
        long CapturedUtcTicks,
        long RecordedUtcTicks,
        string? FactsJson,
        IContinuationBindings? Bound);
}
