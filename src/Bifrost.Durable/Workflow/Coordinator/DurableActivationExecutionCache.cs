using System.Collections.Frozen;
using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using System.Text.Json;

using Bifrost.Caching;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Execution.Continuation;
using Bifrost.Execution.Portable;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using BitFaster.Caching;

namespace Bifrost.Durable.Workflow;

/// <summary>Caches compiled transition plans, continuation planners, and activation bindings for warm coordinator resumes.</summary>
/// <remarks>
/// A format 4 activation has no captured bindings in its plans: the one resolver of the catalog gives the compiled
/// functions of its program from the cache of compiled programs (task 3.11), and every run of the activation uses them.
/// A legacy activation keeps its captured bindings.
/// </remarks>
internal static class DurableActivationExecutionCache
{
    private static readonly ConditionalWeakTable<WorkflowActivationCatalog, CatalogCache> Catalogs = new();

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
        public WorkflowCodeOutcome<DispatchIntent> TryPrepare(WorkflowRunIdentity run, string node, Guid cursorId, JsonElement state) =>
            planner.TryPrepare(bindings, run, node, cursorId, state).Match(
                this,
                static (self, intent) => WorkflowCodeOutcome<DispatchIntent>.Succeeded(self.Bound(intent)),
                static (_, failure) => WorkflowCodeOutcome<DispatchIntent>.Failed(failure));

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
        public WorkflowCodeOutcome<DispatchIntent> TryPrepareCompensation(
            WorkflowRunIdentity run,
            string node,
            Guid cursorId,
            JsonElement state,
            CompensationContext context,
            DateTimeOffset defaultDeadline,
            int attempt = 1) =>
            planner.TryPrepareCompensation(bindings, run, node, cursorId, state, context, defaultDeadline, attempt);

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

        /// <summary>Initializes a new instance of the <see cref="ScopedContinuationPlanner"/> class.</summary>
        /// <param name="table">The transition table of the workflow.</param>
        /// <param name="activation">The activation of the workflow.</param>
        /// <param name="functions">
        /// The compiled functions of a format 4 program, or null for a legacy activation. The planner of a format 4
        /// program is built on them, so it walks the flat plan of the program and needs no bindings in scope.
        /// </param>
        public ScopedContinuationPlanner(WorkflowTransitionTable table, WorkflowActivation activation, PortableFunctions? functions = null)
        {
            this.proxy = new ThreadScopedBindings();
            this.planner = new ContinuationPlanner(table, activation.Coordinator, (IContinuationBindings?)functions ?? this.proxy, activation.Manifest, null);
        }

        public DispatchIntent Prepare(IContinuationBindings bindings, WorkflowRunIdentity run, string node, Guid cursorId, JsonElement state)
        {
            using var scope = this.proxy.Push(bindings);
            return this.planner.Prepare(run, node, cursorId, state);
        }

        public WorkflowCodeOutcome<DispatchIntent> TryPrepare(
            IContinuationBindings bindings,
            WorkflowRunIdentity run,
            string node,
            Guid cursorId,
            JsonElement state)
        {
            using var scope = this.proxy.Push(bindings);
            return this.planner.TryPrepare(run, node, cursorId, state);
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
            using var scope = this.proxy.Push(bindings);
            return this.planner.PrepareCompensation(run, node, cursorId, state, context, defaultDeadline, attempt);
        }

        public WorkflowCodeOutcome<DispatchIntent> TryPrepareCompensation(
            IContinuationBindings bindings,
            WorkflowRunIdentity run,
            string node,
            Guid cursorId,
            JsonElement state,
            CompensationContext context,
            DateTimeOffset defaultDeadline,
            int attempt)
        {
            using var scope = this.proxy.Push(bindings);
            return this.planner.TryPrepareCompensation(run, node, cursorId, state, context, defaultDeadline, attempt);
        }

        public ContinuationDecision Plan(IContinuationBindings bindings, OutcomeNotification notice, ContinuationObservation observation)
        {
            using var scope = this.proxy.Push(bindings);
            return this.planner.Plan(notice, observation);
        }
    }

    [Bifrost.Conventions.ResourcePrimitive]
    private sealed class ThreadScopedBindings : IContinuationBindings
    {
        [ThreadStatic]
        private static IContinuationBindings? current;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Scope Push(IContinuationBindings next)
        {
            var prior = current;
            current = next;
            return new Scope(prior);
        }

        /// <summary>Restores the enclosing planner's bindings after a synchronous invocation.</summary>
        [Bifrost.Conventions.MustScopeResource]
        [Bifrost.Conventions.ResourcePrimitive]
        internal readonly struct Scope(IContinuationBindings? prior) : IDisposable
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public void Dispose() => current = prior;
        }

        public JsonElement Invoke(BindingReference reference, ReadOnlySpan<JsonElement> arguments) =>
            RequireActive().Invoke(reference, arguments);

        public WorkflowStateValue InvokeStateStep(BindingReference binding, in WorkflowStateValue state) =>
            RequireActive().InvokeStateStep(binding, in state);

        public bool InvokeGuard(BindingReference binding, in WorkflowStateValue state) =>
            RequireActive().InvokeGuard(binding, in state);

        public DateTimeOffset InvokeInstant(BindingReference binding, in WorkflowStateValue state) =>
            RequireActive().InvokeInstant(binding, in state);

        public OperationKey InvokeOperationKey(BindingReference binding, in WorkflowStateValue state) =>
            RequireActive().InvokeOperationKey(binding, in state);

        public WorkflowStateValue InvokeJoin(BindingReference binding, in WorkflowStateValue seed, ReadOnlySpan<JoinArmOutcome> arms) =>
            RequireActive().InvokeJoin(binding, in seed, arms);

        public JsonElement MaterializeState(in WorkflowStateValue state) =>
            RequireActive().MaterializeState(in state);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static IContinuationBindings RequireActive() =>
            current ?? throw new InvalidOperationException("No active continuation bindings are in scope.");
    }

    private sealed class CatalogCache
    {
        private const int BindingsCacheCapacity = 256;

        private readonly FrozenDictionary<string, ActivationEntry> byActivationId;
        private readonly FrozenDictionary<(string ActivationId, VersionedKey Workflow), WorkflowEntry> byWorkflow;
        private readonly WorkflowProgramResolver resolver;
        private readonly ICache<ActivationBindingKey, IContinuationBindings> bindingsCache =
            BoundedCache.Lru<ActivationBindingKey, IContinuationBindings>(capacity: BindingsCacheCapacity);

        public CatalogCache(WorkflowActivationCatalog catalog)
        {
            this.resolver = WorkflowProgramResolver.For(catalog);
            var activations = new Dictionary<string, ActivationEntry>(StringComparer.Ordinal);
            var workflows = new Dictionary<(string ActivationId, VersionedKey Workflow), WorkflowEntry>();
            foreach (var activation in catalog.Activations)
            {
                string id = activation.Manifest.Identity;
                var functions = this.resolver.FunctionsOf(activation);
                activations[id] = new ActivationEntry(activation, activation.Manifest.CanonicalJson);
                foreach (var wf in activation.Coordinator.Workflows)
                {
                    if (activation.FindWorkflow(wf.Key) is not { } table)
                    {
                        continue;
                    }

                    workflows[(id, wf.Key)] = new WorkflowEntry(
                        activation,
                        table,
                        new ScopedContinuationPlanner(table, activation, functions),
                        activation.Manifest.CanonicalJson,
                        functions);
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
                var bound = (IContinuationBindings?)entry.Functions ?? this.ResolveBindings(activation, inputs, recordedAt);
                return new CoordinatorPlan(entry.Table, new BoundContinuationPlanner(entry.Planner, bound, inputs.ExecutionDeadline), bound, activation, inputs, ingressActor);
            }

            var fallbackTable = activation.FindWorkflow(run.Workflow)
                ?? throw new InvalidOperationException("The activated workflow is unavailable.");
            var fallbackFunctions = this.resolver.FunctionsOf(activation);
            var fallbackPlanner = new ScopedContinuationPlanner(fallbackTable, activation, fallbackFunctions);
            var fallbackBindings = (IContinuationBindings?)fallbackFunctions ?? this.ResolveBindings(activation, inputs, recordedAt);
            return new CoordinatorPlan(fallbackTable, new BoundContinuationPlanner(fallbackPlanner, fallbackBindings, inputs.ExecutionDeadline), fallbackBindings, activation, inputs, ingressActor);
        }

        public CoordinatorPlan Restore(WorkflowRunDocument run, DateTimeOffset recordedAt)
        {
            if (run.Run.ActivationId is not { } activationId ||
                !this.byActivationId.TryGetValue(activationId, out var actEntry) ||
                !MatchesCanonicalManifest(actEntry.CanonicalJson, run.ActivationManifest))
            {
                throw new InvalidOperationException("The original workflow executable activation is unavailable.");
            }

            if (!this.byWorkflow.TryGetValue((activationId, run.Run.Workflow), out var wfEntry))
            {
                throw new InvalidOperationException("The activated workflow is unavailable.");
            }

            var bound = (IContinuationBindings?)wfEntry.Functions ?? this.ResolveBindings(wfEntry.Activation, run.Inputs, recordedAt);
            return new CoordinatorPlan(wfEntry.Table, new BoundContinuationPlanner(wfEntry.Planner, bound, run.Inputs.ExecutionDeadline), bound, wfEntry.Activation, run.Inputs, run.IngressActor);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool MatchesCanonicalManifest(string expectedCanonical, string actualManifest)
        {
            if (actualManifest.Length == 0 || ReferenceEquals(expectedCanonical, actualManifest))
            {
                return true;
            }

            return string.Equals(expectedCanonical, actualManifest, StringComparison.Ordinal);
        }

        /// <remarks>Each activation and outcome captures its own time. Bound bindings are cached in a bounded LRU cache across concurrent runs.</remarks>
        private IContinuationBindings ResolveBindings(
            WorkflowActivation activation,
            WorkflowActivationInputs inputs,
            DateTimeOffset? recordedAt)
        {
            ArgumentNullException.ThrowIfNull(inputs);
            var key = new ActivationBindingKey(
                activation,
                inputs.CapturedAt.UtcTicks,
                recordedAt?.UtcTicks ?? long.MinValue,
                inputs.FactsJson);
            if (this.bindingsCache.TryGet(key, out var cached))
            {
                return cached;
            }

            var created = activation.Bind(inputs, recordedAt);
            this.bindingsCache.AddOrUpdate(key, created);
            return created;
        }
    }

    private readonly record struct ActivationEntry(WorkflowActivation Activation, string CanonicalJson);

    /// <summary>The cached plan of one workflow of one activation.</summary>
    /// <param name="Activation">The activation.</param>
    /// <param name="Table">The transition table.</param>
    /// <param name="Planner">The planner of the workflow.</param>
    /// <param name="CanonicalJson">The canonical manifest of the activation.</param>
    /// <param name="Functions">The compiled functions of a format 4 program, or null for a legacy activation.</param>
    private readonly record struct WorkflowEntry(
        WorkflowActivation Activation,
        WorkflowTransitionTable Table,
        ScopedContinuationPlanner Planner,
        string CanonicalJson,
        PortableFunctions? Functions);

    private readonly record struct ActivationBindingKey(
        WorkflowActivation Activation,
        long CapturedUtcTicks,
        long RecordedUtcTicks,
        string? FactsJson);
}
