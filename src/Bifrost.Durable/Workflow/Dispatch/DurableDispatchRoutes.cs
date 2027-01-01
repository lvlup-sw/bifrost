using System.Collections.Frozen;
using System.Collections.Immutable;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json.Serialization;

using Bifrost.Collections;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Dispatch;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Workflow;

/// <summary>Database-wide start rate and live operations for one named resource in a dispatcher document store.</summary>
public sealed record DurableDependencyQuota
{
    /// <summary>Gets the maximum number of live operations on the resource across the store.</summary>
    public required int MaximumConcurrent { get; init; }

    /// <summary>Gets the number of starts the rate limiter allows at once.</summary>
    public required int Burst { get; init; }

    /// <summary>Gets the sustained start rate per second.</summary>
    public required decimal StartsPerSecond { get; init; }

    internal void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaximumConcurrent);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(Burst);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(StartsPerSecond);
    }
}

/// <summary>What a supervised step records when its external deadline passes before its provider work settles.</summary>
[Bifrost.Conventions.ClosedOutcome]
public enum ExternalDeadlineOutcome
{
    /// <summary>The work goes to review, and an operator decides. This is the default.</summary>
    Review,

    /// <summary>
    /// Once the stop is confirmed, the work ends Failed with reason ExternalDeadlineElapsed, whatever the effect reconciler
    /// reports, and the step's failure edge runs. An unconfirmed stop still goes to review, because the worker may still run.
    /// </summary>
    Fail,
}

/// <summary>
/// Exhaustive execution ownership classification for a physical pool (U-10, U-14, U-19).
/// Every physical pool on a host maps to exactly one owner so no two pumps share a
/// <see cref="DirectPoolSlotTracker"/> or compete for leases on the same pool.
/// </summary>
[Bifrost.Conventions.ClosedOutcome]
internal abstract record PoolExecutionOwner
{
    private PoolExecutionOwner()
    {
    }

    /// <summary>Exhaustively matches this pool owner with explicit state so callers capture no locals (BFI009, BFI019).</summary>
    internal abstract TResult Match<TState, TResult>(
        TState state,
        Func<TState, TResult> kernelDirect,
        Func<TState, TResult> kernelCarried,
        Func<TState, TResult> supervised,
        Func<TState, TResult> legacyDocument);

    /// <summary>Exhaustively matches this pool owner.</summary>
    internal abstract TResult Match<TResult>(
        Func<TResult> kernelDirect,
        Func<TResult> kernelCarried,
        Func<TResult> supervised,
        Func<TResult> legacyDocument);

    /// <summary>Pure-kernel direct pool owned exclusively by <see cref="EmbeddedWorkflowKernelService"/>.</summary>
    internal sealed record KernelDirect : PoolExecutionOwner
    {
        internal static readonly KernelDirect Instance = new();

        internal override TResult Match<TState, TResult>(
            TState state,
            Func<TState, TResult> kernelDirect,
            Func<TState, TResult> kernelCarried,
            Func<TState, TResult> supervised,
            Func<TState, TResult> legacyDocument) => kernelDirect(state);

        internal override TResult Match<TResult>(
            Func<TResult> kernelDirect,
            Func<TResult> kernelCarried,
            Func<TResult> supervised,
            Func<TResult> legacyDocument) => kernelDirect();
    }

    /// <summary>Carrier-backed direct pool owned exclusively by <see cref="EmbeddedWorkflowKernelService"/>.</summary>
    internal sealed record KernelCarried : PoolExecutionOwner
    {
        internal static readonly KernelCarried Instance = new();

        internal override TResult Match<TState, TResult>(
            TState state,
            Func<TState, TResult> kernelDirect,
            Func<TState, TResult> kernelCarried,
            Func<TState, TResult> supervised,
            Func<TState, TResult> legacyDocument) => kernelCarried(state);

        internal override TResult Match<TResult>(
            Func<TResult> kernelDirect,
            Func<TResult> kernelCarried,
            Func<TResult> supervised,
            Func<TResult> legacyDocument) => kernelCarried();
    }

    /// <summary>Supervised pool owned by <see cref="Supervisor.SupervisorPollingService"/>.</summary>
    internal sealed record Supervised : PoolExecutionOwner
    {
        internal static readonly Supervised Instance = new();

        internal override TResult Match<TState, TResult>(
            TState state,
            Func<TState, TResult> kernelDirect,
            Func<TState, TResult> kernelCarried,
            Func<TState, TResult> supervised,
            Func<TState, TResult> legacyDocument) => supervised(state);

        internal override TResult Match<TResult>(
            Func<TResult> kernelDirect,
            Func<TResult> kernelCarried,
            Func<TResult> supervised,
            Func<TResult> legacyDocument) => supervised();
    }

    /// <summary>Document-queue or standalone direct pool owned by <see cref="DirectStepExecutionService"/>.</summary>
    internal sealed record DocumentQueue : PoolExecutionOwner
    {
        internal static readonly DocumentQueue Instance = new();

        internal override TResult Match<TState, TResult>(
            TState state,
            Func<TState, TResult> kernelDirect,
            Func<TState, TResult> kernelCarried,
            Func<TState, TResult> supervised,
            Func<TState, TResult> legacyDocument) => legacyDocument(state);

        internal override TResult Match<TResult>(
            Func<TResult> kernelDirect,
            Func<TResult> kernelCarried,
            Func<TResult> supervised,
            Func<TResult> legacyDocument) => legacyDocument();
    }
}

/// <summary>One deployment's allocation route for a compiled versioned job.</summary>
public sealed record DurableJobRoute(string GraphDigest, VersionedKey Job, string Pool, AllocationLimits Limits)
{
    /// <summary>What a supervised step records when its external deadline passes before its provider work settles.</summary>
    /// <remarks>The value is pinned into each launch when it is reserved, so a later route change never alters a launch in flight.</remarks>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public ExternalDeadlineOutcome ExternalDeadlineOutcome { get; init; }

    /// <summary>The compiled portable dependency when a deployment mapped this visit to a physical resource.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? LogicalDependency { get; init; }

    /// <summary>The dependency whose provider permits the supervisor reserves for work on this route.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Dependency { get; init; }

    /// <summary>Optional independent quota for the dependency declared by the job.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public DurableDependencyQuota? DependencyQuota { get; init; }

    /// <summary>Maps standalone item input to the declared application batch partition.</summary>
    [JsonIgnore]
    public DurableBatchBinding? Batch { get; init; }

    /// <summary>Maps each declared operation to a trusted selector. Only its selection travels with the visit.</summary>
    [JsonIgnore]
    public ImmutableDictionary<string, DurableDependencyBinding> OperationBindings { get; init; } =
        ImmutableDictionary<string, DurableDependencyBinding>.Empty;

    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    internal ImmutableDictionary<string, OperationResource>? Operations { get; init; }

    /// <summary>Optional per-launch spend reservation enforced by the workflow supervisor.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public long? LaunchSpend { get; init; }

    /// <summary>The deployment identity of an explicitly resumable isolated handler and its trusted yield policy.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? HandlerReentryPolicy { get; init; }

    /// <summary>Require the original work inbox resource lock rule when extending the supervisor lease for this visit.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public bool SerializeRenewalWithDependency { get; init; }

    /// <summary>Release the named dependency while parked and reacquire it on the next provider observation.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public bool ReleaseDependencyWhileParked { get; init; }

    /// <summary>The separately bounded pending backlog in this physical pool.</summary>
    public WorkflowPendingLimits Pending { get; init; } = new() { Pool = 131_072, PerTenant = 131_072 };

    /// <summary>Optional operator class retained with visits on this route. Older visits may have no recorded class.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public WorkflowWorkClass? WorkClass { get; init; }

    internal RetryPolicy? StandaloneRetry { get; init; }

    internal PoolWorkClass AllocationClass => ToAllocationClass(WorkClass);

    internal static PoolWorkClass ToAllocationClass(WorkflowWorkClass? workClass) => workClass switch
    {
        WorkflowWorkClass.Batch => PoolWorkClass.Batch,
        WorkflowWorkClass.Interactive => PoolWorkClass.Interactive,
        _ => PoolWorkClass.Default,
    };
    /// <summary>Priority within a tenant when the tenant's turn arrives.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public int Priority { get; init; }
}

/// <summary>Resolves compiled allocation routes and their input projections without loading worker executables.</summary>
public sealed class DurableDispatchRoutes
{
    private readonly FrozenDictionary<(string Graph, VersionedKey Job), DurableJobRoute> routes;
    private readonly FrozenDictionary<(string Graph, VersionedKey Job), DurableFairnessBinding> fairness;
    private readonly FrozenDictionary<(string Graph, VersionedKey Job), DurableExternalWorkBinding> externalWork;
    private readonly FrozenDictionary<(string Graph, VersionedKey Job), DurableDependencyBinding> dependencies;
    private readonly FrozenDictionary<(string Graph, VersionedKey Job), DurableSubmissionBinding> submissions;
    private readonly FrozenDictionary<string, int> poolCeilings;
    private readonly FrozenDictionary<string, FrozenDictionary<VersionedKey, DispatchJobContract>> graphJobs;
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, AllocationLimits?> batchLimits = new(StringComparer.Ordinal);

    /// <summary>
    /// Gives the dispatcher manifest of a compiled service under the digest that its runs pin, for the manifests of a
    /// route table. A legacy manifest already carries that digest. A format 4 manifest carries the digest of its own
    /// contracts (task 2.5), and a run pins the digest of the program, so the manifest is registered under the program.
    /// </summary>
    /// <param name="service">The compiled service.</param>
    /// <returns>The dispatcher manifest whose header names the digest of the service.</returns>
    public static DispatcherManifest ManifestOf(CompiledService service)
    {
        ArgumentNullException.ThrowIfNull(service);
        return StringComparer.Ordinal.Equals(service.Dispatcher.Header.GraphDigest, service.Digest)
            ? service.Dispatcher
            : service.Dispatcher with { Header = service.Dispatcher.Header with { GraphDigest = service.Digest } };
    }

    /// <summary>Registers routes that satisfy the compiled jobs in the active and retained graphs.</summary>
    public DurableDispatchRoutes(IEnumerable<DispatcherManifest> manifests, IEnumerable<DurableJobRoute> routes)
        : this(manifests, routes, [])
    {
    }

    // PostgreSQL stores intervals with microsecond precision.
    /// <summary>Registers routes and exact dispatcher-side projections for their declared fairness keys.</summary>
    public DurableDispatchRoutes(IEnumerable<DispatcherManifest> manifests, IEnumerable<DurableJobRoute> routes,
        IEnumerable<DurableFairnessBinding> fairness) : this(manifests, routes, fairness, [])
    {
    }

    /// <summary>Registers trusted per-visit external work selectors alongside physical routes and fairness bindings.</summary>
    public DurableDispatchRoutes(IEnumerable<DispatcherManifest> manifests, IEnumerable<DurableJobRoute> routes,
        IEnumerable<DurableFairnessBinding> fairness, IEnumerable<DurableExternalWorkBinding> externalWork)
        : this(manifests, routes, fairness, externalWork, [])
    {
    }

    /// <summary>Registers trusted dispatcher projections for deployment-enrolled physical resources.</summary>
    public DurableDispatchRoutes(IEnumerable<DispatcherManifest> manifests, IEnumerable<DurableJobRoute> routes,
        IEnumerable<DurableFairnessBinding> fairness, IEnumerable<DurableExternalWorkBinding> externalWork,
        IEnumerable<DurableDependencyBinding> dependencies) : this(manifests, routes, fairness, externalWork, dependencies, [])
    {
    }

    /// <summary>Registers per-submission projections owned by the dispatcher deployment.</summary>
    public DurableDispatchRoutes(IEnumerable<DispatcherManifest> manifests, IEnumerable<DurableJobRoute> routes,
        IEnumerable<DurableFairnessBinding> fairness, IEnumerable<DurableExternalWorkBinding> externalWork,
        IEnumerable<DurableDependencyBinding> dependencies, IEnumerable<DurableSubmissionBinding> submissions)
    {
        ArgumentNullException.ThrowIfNull(submissions);
        this.submissions = submissions.ToFrozenDictionary(binding => (binding.GraphDigest, binding.Job));
        ArgumentNullException.ThrowIfNull(dependencies);
        this.dependencies = dependencies.ToDictionary(binding => (binding.GraphDigest, binding.Job)).ToFrozenDictionary();
        ArgumentNullException.ThrowIfNull(manifests);
        ArgumentNullException.ThrowIfNull(routes);
        ArgumentNullException.ThrowIfNull(fairness);
        ArgumentNullException.ThrowIfNull(externalWork);
        this.externalWork = externalWork.ToDictionary(binding => (binding.GraphDigest, binding.Job)).ToFrozenDictionary();
        var bindings = fairness.ToFrozenDictionary(binding => (binding.GraphDigest, binding.Pool));
        var resolved = new Dictionary<(string Graph, VersionedKey Job), DurableFairnessBinding>();
        var jobs = manifests.ToFrozenDictionary(
            static manifest => ValidateManifest(manifest, nameof(manifests)),
            static manifest => new RegisteredGraph(
                manifest.Header.ServiceKey,
                manifest.Jobs.ToFrozenDictionary(static job => job.Key),
                manifest.Pools.ToFrozenDictionary(static pool => pool.Key, StringComparer.Ordinal)),
            StringComparer.Ordinal);

        var deployed = new Dictionary<(string Graph, VersionedKey Job), DurableJobRoute>();
        foreach (var route in routes)
        {
            var configured = this.ValidateRoute(route, jobs, bindings, resolved, nameof(routes));
            deployed.Add((configured.GraphDigest, configured.Job), configured);
        }

        this.routes = deployed.ToFrozenDictionary();
        this.NamedDependencies = this.ResolveQuotas(jobs, nameof(routes), nameof(dependencies));

        foreach (var physical in this.routes.Values.GroupBy(route => route.Pool, StringComparer.Ordinal))
        {
            if (physical.Any(route => route.Limits.Capacity is not null) &&
                physical.Select(route => route.Limits.OrderingIdentity).Distinct(StringComparer.Ordinal).Skip(1).Any())
                throw new ArgumentException("A physical pool must use a single capacity revision and roster.", nameof(routes));

            if (physical.Select(route => route.Limits.MaximumAdmissionWindow).Distinct().Skip(1).Any())
                throw new ArgumentException("Routes sharing a physical pool must agree on the maximum admission window.", nameof(routes));

            var policies = physical.Select(resolved, static (resolved, route) => (
                route.Limits.FairnessKey,
                route.Limits.RelaxedPriority,
                route.Limits.VirtualPriority,
                route.Limits.FirstInFirstOut,
                resolved.GetValueOrDefault((route.GraphDigest, route.Job))?.BindingId)).Distinct();
            if (policies.Skip(1).Any())
            {
                throw new ArgumentException("Routes in the same physical pool must agree on fairness policy.", nameof(routes));
            }
        }

        if (resolved.Values.Distinct().Count() != bindings.Count)
        {
            throw new ArgumentException("A fairness projection names a pool with no matching keyed durable route.", nameof(fairness));
        }

        foreach (var binding in this.externalWork.Values)
        {
            if (!this.routes.TryGetValue((binding.GraphDigest, binding.Job), out var route) ||
                !jobs[binding.GraphDigest].Jobs.TryGetValue(binding.Job, out var job) ||
                !binding.Matches(jobs[binding.GraphDigest].Service, job.InputSchema) ||
                (route.Dependency is not null && route.DependencyQuota is null && !this.dependencies.ContainsKey((route.GraphDigest, route.Job))))
            {
                throw new ArgumentException("An external work selector must match a configured job and its schemas. A declared dependency requires its named quota.", nameof(externalWork));
            }
        }

        foreach (var binding in this.submissions.Values)
        {
            if (!this.routes.ContainsKey((binding.GraphDigest, binding.Job)) ||
                !binding.Matches(jobs[binding.GraphDigest].Service, jobs[binding.GraphDigest].Jobs[binding.Job].InputSchema))
                throw new ArgumentException("A submission binding must match its registered service, graph, version and codec.", nameof(submissions));
        }

        this.fairness = resolved.ToFrozenDictionary();
        this.HasBatches = this.routes.Values.Any(route => route.Batch is not null);
        this.graphJobs = jobs.ToFrozenDictionary(graph => graph.Key, graph => graph.Value.Jobs, StringComparer.Ordinal);
        this.poolCeilings = this.routes.Values
            .GroupBy(route => route.Pool, StringComparer.Ordinal)
            .ToFrozenDictionary(group => group.Key, group => group.Max(route => route.Limits.Pool), StringComparer.Ordinal);
    }

    private sealed record RegisteredGraph(
        string Service,
        FrozenDictionary<VersionedKey, DispatchJobContract> Jobs,
        FrozenDictionary<string, PoolDefinition> Pools);

    private static string ValidateManifest(DispatcherManifest manifest, string parameter)
    {
        ArgumentNullException.ThrowIfNull(manifest);
        var digest = manifest.Header.GraphDigest;
        if (RoleArtifacts.CheckCompatibility(manifest.Header, ServiceRole.Dispatcher, ServiceCompiler.FormatVersion, digest) is { } mismatch)
        {
            throw new ArgumentException(mismatch.Message, parameter);
        }

        if (manifest.Jobs.Any(job => job.Batch?.FlushBeforeDeadline > TimeSpan.Zero) &&
            !manifest.Header.RequiredCapabilities.Contains(BatchPolicy.DeadlineCapability))
            throw new ArgumentException("The dispatcher must advertise deadline sealing.", parameter);
        if (manifest.Jobs.Any(job => job.Batch is not null) && !manifest.Header.RequiredCapabilities.Contains(BatchPolicy.Capability))
            throw new ArgumentException("The dispatcher must advertise keyed batches.", parameter);
        if (manifest.Jobs.Any(job => !job.OperationDependencies.IsDefaultOrEmpty) &&
            !manifest.Header.RequiredCapabilities.Contains(OperationDependency.Capability))
            throw new ArgumentException("The dispatcher must advertise operation metering.", parameter);
        return digest;
    }

    private DurableJobRoute ValidateRoute(
        DurableJobRoute route,
        FrozenDictionary<string, RegisteredGraph> jobs,
        FrozenDictionary<(string GraphDigest, string Pool), DurableFairnessBinding> bindings,
        Dictionary<(string Graph, VersionedKey Job), DurableFairnessBinding> resolved,
        string parameter)
    {
        ArgumentNullException.ThrowIfNull(route);
        ArgumentNullException.ThrowIfNull(route.Job);
        if (route.GraphDigest is not { Length: 64 } || route.GraphDigest.Any(ch => !char.IsAsciiHexDigitLower(ch)))
        {
            throw new ArgumentException("A route needs a valid graph digest.", parameter);
        }

        if (!jobs.TryGetValue(route.GraphDigest, out var graph) || !graph.Jobs.TryGetValue(route.Job, out var job) ||
            !graph.Pools.TryGetValue(job.Pool, out var pool))
        {
            throw new ArgumentException("A route must identify a versioned job from a registered dispatcher manifest.", parameter);
        }

        this.ValidateSelectors(route, graph, job, parameter);
        this.ValidateOrdering(route, job, pool, parameter);
        ResolveFairness(route, job, pool, bindings, resolved, parameter);
        ValidateRetention(route, job, parameter);
        return route with { LogicalDependency = null, Dependency = job.Dependency, StandaloneRetry = job.StandaloneRetry };
    }

    private void ValidateSelectors(DurableJobRoute route, RegisteredGraph graph, DispatchJobContract job, string parameter)
    {
        if ((job.Batch is null) != (route.Batch is null))
            throw new ArgumentException("Bind every declared batch route exactly once.", parameter);
        if (job.Batch is { } batch)
        {
            if (this.externalWork.ContainsKey((route.GraphDigest, route.Job)) || route.Limits.MaximumAdmissionWindow is not null ||
                (job.StandaloneRetry is { MaxAttempts: > 1 } && job.Recovery != JobRecovery.Idempotent))
                throw new ArgumentException("Batch jobs use per-member deadlines. External parking and a group admission window are unsupported. Whole-batch retries require idempotency.", parameter);
            route.Batch!.Validate(batch, graph.Service, route.Job, job.InputSchema);
        }

        var operations = route.OperationBindings;
        if (route.Operations is not null || operations is null ||
            (job.OperationDependencies.IsDefault ? operations.Count != 0 :
                operations.Count == 0 || job.OperationDependencies.Length != operations.Count ||
                !job.OperationDependencies.ToHashSet(StringComparer.Ordinal).SetEquals(operations.Keys)))
            throw new ArgumentException("Bind every declared operation exactly once.", parameter);
        if (operations.Count > 0 && (route.HandlerReentryPolicy is null || this.externalWork.ContainsKey((route.GraphDigest, route.Job))))
            throw new ArgumentException("Operations require replay-safe supervised handlers without external parking.", parameter);
        foreach (var selector in operations.Values)
        {
            if (selector is null || selector.GraphDigest != route.GraphDigest || selector.Job != route.Job ||
                !selector.Matches(graph.Service, job.InputSchema) || !selector.RequiresResource)
                throw new ArgumentException("An operation selector must bind this job and require an enrolled resource.", parameter);
        }
    }

    private void ValidateOrdering(DurableJobRoute route, DispatchJobContract job, PoolDefinition pool, string parameter)
    {
        if (route.WorkClass is { } workClass && !Enum.IsDefined(workClass))
        {
            throw new ArgumentOutOfRangeException(parameter, "A route has an unknown work class.");
        }

        if (route.Limits.FirstInFirstOut != (pool.Ordering == PoolOrdering.FirstInFirstOut) ||
            (route.Limits.FirstInFirstOut && (route.Priority != 0 || route.Limits.VirtualPriority is not null)))
        {
            throw new ArgumentException("FIFO must match the compiled pool and use reservation order without a priority.", parameter);
        }

        if ((route.DependencyQuota is not null && job.Dependency is null) ||
            ((route.ReleaseDependencyWhileParked || route.SerializeRenewalWithDependency) && route.DependencyQuota is null && !this.dependencies.ContainsKey((route.GraphDigest, route.Job))))
        {
            throw new ArgumentException("A named quota requires a declared dependency and the configured parking and renewal modes require its quota.", parameter);
        }

        if (route.HandlerReentryPolicy is { } policy) _ = new OperationKey(policy);
        if (route.LaunchSpend is <= 0)
        {
            throw new ArgumentOutOfRangeException(parameter, "A route's launch spend must be positive when specified.");
        }

        route.DependencyQuota?.Validate();
        var rank = route.Limits.VirtualPriority;
        if ((rank?.PoolWide == true) != (pool.Ordering == PoolOrdering.PoolWidePriority) || (rank is not null && route.Priority != 0))
        {
            throw new ArgumentException("Match the compiled priority scope and choose either absolute or virtual ranking.", parameter);
        }

        _ = rank?.Offset(PoolWorkClass.Default);
        bool relaxed = pool.Ordering == PoolOrdering.TenantRotationRelaxedPriority;
        if (relaxed != (route.Limits.RelaxedPriority is not null))
        {
            throw new ArgumentException("A relaxed priority pool requires its deployment-wide stripe topology.", parameter);
        }

        _ = route.Limits.RelaxedPriority?.Bind();

        _ = new OperationKey(route.Pool);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(route.Limits.Pool);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(route.Limits.PerTenant);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(route.Pending.Pool);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(route.Pending.PerTenant);
        if (route.Pending.RoutePerTenant is <= 0 || route.Pending.RoutePerTenant > route.Pending.PerTenant)
        {
            throw new ArgumentException("A route-specific pending limit must be positive and within the shared tenant limit.", parameter);
        }

        route.Pending.ClassWatermarks?.Validate();
        route.Pending.TenantClassWatermarks?.Validate();
    }

    private static void ResolveFairness(
        DurableJobRoute route, DispatchJobContract job, PoolDefinition pool,
        FrozenDictionary<(string GraphDigest, string Pool), DurableFairnessBinding> bindings,
        Dictionary<(string Graph, VersionedKey Job), DurableFairnessBinding> resolved,
        string parameter)
    {
        var binding = bindings.GetValueOrDefault((route.GraphDigest, job.Pool));
        if ((pool.FairnessKey is null) != (route.Limits.FairnessKey is null) ||
            (pool.FairnessKey is null) != (binding is null))
        {
            throw new ArgumentException("A keyed durable route requires its compiled projection and deployed fairness limits.", parameter);
        }

        if (binding is null || pool.FairnessKey is not { } compiledKey || route.Limits.FairnessKey is not { } limits)
        {
            return;
        }

        if (!binding.Matches(compiledKey, job.InputSchema) || limits.Pending <= 0 || limits.Concurrency <= 0 ||
            limits.Pending > route.Pending.PerTenant || limits.Concurrency > route.Limits.PerTenant)
        {
            throw new ArgumentException("A keyed durable route requires its exact compiled input and valid fairness limits.", parameter);
        }

        resolved.Add((route.GraphDigest, route.Job), binding);
    }

    private static void ValidateRetention(DurableJobRoute route, DispatchJobContract job, string parameter)
    {
        if (route.Limits.MaximumAdmissionWindow is { } window && (window < TimeSpan.FromMicroseconds(1) ||
            (route.Limits.ReceiptRetention is { } retained && window > retained)))
            throw new ArgumentException("A bounded admission window must be positive and covered by receipt retention.", parameter);

        if (route.Limits.ReceiptRetention is not { } retention)
        {
            return;
        }

        ArgumentOutOfRangeException.ThrowIfLessThan(retention, TimeSpan.FromMicroseconds(1));
        long storedTicks = retention.Ticks - retention.Ticks % TimeSpan.TicksPerMicrosecond;
        if (job.ReceiptRetention is { } minimum && storedTicks < minimum.Ticks)
        {
            throw new ArgumentException("A route's receipt retention must meet the compiled job minimum.", parameter);
        }
    }

    private FrozenDictionary<string, DurableDependencyQuota> ResolveQuotas(
        FrozenDictionary<string, RegisteredGraph> jobs, string routeParameter, string dependencyParameter)
    {
        var quotas = new RouteQuotas(routeParameter);
        foreach (var ((graph, job), route) in this.routes)
        {
            var binding = this.dependencies.GetValueOrDefault((graph, job));
            if (binding is not null && (route.Dependency is null || route.DependencyQuota is not null ||
                !binding.Matches(jobs[graph].Service, jobs[graph].Jobs[job].InputSchema)))
            {
                throw new ArgumentException(
                    "A resource binding requires its declared job dependency and supplies its own quotas.", dependencyParameter);
            }

            quotas.Include(route, binding);
        }

        quotas.ValidateOrder();
        if (this.dependencies.Keys.Any(key => !this.routes.ContainsKey(key)))
        {
            throw new ArgumentException("A resource binding requires its deployed job route.", dependencyParameter);
        }

        return quotas.Freeze();
    }

    /// <summary>Collects shared launch and operation limits and checks their acquisition order before any work starts.</summary>
    private sealed class RouteQuotas(string routeParameter)
    {
        private readonly Dictionary<string, DurableDependencyQuota?> quotas = new(StringComparer.Ordinal);
        private readonly Dictionary<string, List<string>> acquisitions = new(StringComparer.Ordinal);

        internal void Include(DurableJobRoute route, DurableDependencyBinding? binding)
        {
            if (binding is not null)
            {
                foreach (var (key, quota) in binding.Resources)
                {
                    this.Add(key, quota);
                }
            }
            else if (route.Dependency is { } dependency)
            {
                this.Add(dependency, route.DependencyQuota);
            }

            IEnumerable<string> held = binding is not null ? binding.Resources.Keys :
                route.Dependency is { } resource ? [resource] : [];
            foreach (var selector in route.OperationBindings.Values)
            {
                foreach (var (key, quota) in selector.Resources)
                {
                    this.Add(key, quota);
                    this.RecordOrder(held, key);
                }
            }
        }

        internal void ValidateOrder()
        {
            if (DirectedCycleDetector.HasCycle<string>([.. this.acquisitions.Keys], this.Outgoing, StringComparer.Ordinal))
            {
                throw new ArgumentException("A launch-to-operation resource cycle can deadlock.", routeParameter);
            }
        }

        internal FrozenDictionary<string, DurableDependencyQuota> Freeze() =>
            this.quotas.Where(static pair => pair.Value is not null)
                .ToFrozenDictionary(static pair => pair.Key, static pair => pair.Value!, StringComparer.Ordinal);

        private void Add(string key, DurableDependencyQuota? quota)
        {
            if (!this.quotas.TryAdd(key, quota) && this.quotas[key] != quota)
            {
                throw new ArgumentException(
                    "Routes sharing a dependency must use the same capacity, burst and refill rate.", routeParameter);
            }
        }

        private void RecordOrder(IEnumerable<string> held, string key)
        {
            foreach (var parent in held)
            {
                if (!this.acquisitions.TryGetValue(parent, out var children))
                {
                    children = [];
                    this.acquisitions.Add(parent, children);
                }

                children.Add(key);
            }
        }

        private ReadOnlySpan<string> Outgoing(string key) => CollectionsMarshal.AsSpan(this.acquisitions[key]);
    }

    internal IEnumerable<AllocationLimits> LimitsInPool(string physicalPool) =>
        this.routes.Values.Where(physicalPool, static (physicalPool, route) => route.Pool == physicalPool).Select(route => route.Limits);

    internal int? GetPoolCeiling(string physicalPool) =>
        this.poolCeilings.TryGetValue(physicalPool, out int ceiling) ? ceiling : null;

    // A batch grant binds one set of limits per statement, so it serves only pools whose routes agree on them and admit
    // no external work, whose cutoff the batch SQL cannot apply per row.
    internal AllocationLimits? GetBatchLimits(string physicalPool) => this.batchLimits.GetOrAdd(physicalPool, this.ResolveBatchLimits);

    internal WorkflowPendingLimits? GetUniformPendingLimits(string physicalPool)
    {
        WorkflowPendingLimits? pending = null;
        foreach (var (_, route) in this.routes)
        {
            if (!string.Equals(route.Pool, physicalPool, StringComparison.Ordinal))
            {
                continue;
            }

            if (pending is not null && pending != route.Pending)
            {
                return null;
            }

            pending = route.Pending;
        }

        return pending;
    }

    /// <summary>
    /// Gets or sets a value indicating whether a submission binding keeps the steps of its job on the document path, as
    /// before task 4.1 step (v-e). Only a test sets it, before the first run: it is the broken control of the admission of
    /// submission bindings.
    /// </summary>
    internal bool SubmissionBindingsOnDocumentPath { get; set; }

    /// <summary>
    /// Tells whether a job has a special binding that the kernel route of a direct pool cannot carry: a batch, an
    /// operation binding, a fairness selector, external work or a dependency selector. A submission binding is not one
    /// (task 4.1 step (v-e)): only a standalone start and a schedule select a submission policy, and a step of a workflow
    /// never does, so the visit of the document path holds no submission for it either and the kernel request is the same.
    /// </summary>
    /// <param name="graphDigest">The graph digest of the workflow.</param>
    /// <param name="job">The job.</param>
    /// <returns>True when the job has such a binding.</returns>
    internal bool HasSpecialBindings(string graphDigest, VersionedKey job) =>
        this.Find(graphDigest, job)?.Batch is not null ||
        this.Find(graphDigest, job)?.OperationBindings.Count > 0 ||
        this.fairness.ContainsKey((graphDigest, job)) ||
        this.externalWork.ContainsKey((graphDigest, job)) ||
        this.dependencies.ContainsKey((graphDigest, job)) ||
        (this.SubmissionBindingsOnDocumentPath && this.submissions.ContainsKey((graphDigest, job)));

    /// <summary>
    /// Tells whether the only special binding of a job is its fairness selector. Such a job can run on the carrier route
    /// of a fairness pool (DR-8): the host projects the fairness key of each step into its allocator intent. A submission
    /// binding does not count, because a step of a workflow never selects a submission (see <see cref="HasSpecialBindings"/>).
    /// </summary>
    /// <param name="graphDigest">The graph digest of the workflow.</param>
    /// <param name="job">The job.</param>
    /// <returns>True when the job has a fairness selector and no other special binding.</returns>
    internal bool HasOnlyFairnessBinding(string graphDigest, VersionedKey job) =>
        this.fairness.ContainsKey((graphDigest, job)) &&
        this.Find(graphDigest, job) is { Batch: null, OperationBindings.Count: 0 } &&
        !this.externalWork.ContainsKey((graphDigest, job)) &&
        !this.dependencies.ContainsKey((graphDigest, job)) &&
        !(this.SubmissionBindingsOnDocumentPath && this.submissions.ContainsKey((graphDigest, job)));

    private AllocationLimits? ResolveBatchLimits(string physicalPool)
    {
        AllocationLimits? limits = null;
        foreach (var (key, route) in this.routes)
        {
            if (route.Pool != physicalPool)
            {
                continue;
            }

            if (this.externalWork.ContainsKey(key) || (limits is not null && limits != route.Limits))
            {
                return null;
            }

            limits = route.Limits;
        }

        return limits;
    }

    /// <summary>Reports the configured topology for a physical pool with a registered relaxed route.</summary>
    public RelaxedDispatchTopology? GetRelaxedTopology(string physicalPool)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(physicalPool);
        var route = this.routes.Values
            .Where(physicalPool, static (physicalPool, route) => route.Pool == physicalPool)
            .OrderBy(static route => route.GraphDigest, StringComparer.Ordinal)
            .ThenBy(static route => route.Job.Name, StringComparer.Ordinal)
            .FirstOrDefault()
            ?? throw new ArgumentException("The dispatcher has no registered route in this physical pool.", nameof(physicalPool));
        return route.Limits.RelaxedPriority?.Bind();
    }

    internal void RequireSupervisorBudget(string budget)
    {
        if (this.routes.Values.Any((owner: this, budget), static (state, route) => !state.owner.dependencies.ContainsKey((route.GraphDigest, route.Job)) && route.DependencyQuota is null && route.Dependency is { } dependency && dependency != state.budget))
        {
            throw new InvalidOperationException("The isolated supervisor budget must match the declared dependency of every route it serves.");
        }
    }

    internal bool BatchCanReplay(string graph, VersionedKey job) =>
        this.graphJobs[graph][job].Recovery == JobRecovery.Idempotent;

    internal bool HasBatches { get; }

    internal BatchPolicy? BatchPolicyFor(string graph, VersionedKey job) =>
        this.graphJobs.GetValueOrDefault(graph)?.GetValueOrDefault(job)?.Batch;

    internal bool HasOperations => this.routes.Values.Any(route => route.OperationBindings.Count > 0);

    internal FrozenDictionary<string, DurableDependencyQuota> NamedDependencies { get; }

    internal IEnumerable<LogicalResource> ConfiguredResources(string graphDigest)
    {
        if (!this.graphJobs.TryGetValue(graphDigest, out var jobs))
        {
            yield break;
        }

        foreach (var route in this.routes.Values)
        {
            if (route.GraphDigest != graphDigest || !jobs.TryGetValue(route.Job, out var job))
            {
                continue;
            }

            yield return new LogicalResource(LogicalResourceKind.Pool, job.Pool);
            foreach (var name in route.OperationBindings.Keys)
                yield return new LogicalResource(LogicalResourceKind.Dependency, name);
            if (job.Dependency is { } dependency && this.ProvidesDependency(route, dependency))
            {
                yield return new LogicalResource(LogicalResourceKind.Dependency, dependency);
            }
        }
    }

    private bool ProvidesDependency(DurableJobRoute route, string dependency) =>
        route.DependencyQuota is not null || route.Dependency is not null || route.LogicalDependency is not null ||
        this.dependencies.ContainsKey((route.GraphDigest, route.Job)) || this.NamedDependencies.ContainsKey(dependency);

    internal string[] PoolsFor(IReadOnlySet<string> graphs) => this.routes.Values
        .Where(graphs, static (graphs, route) => graphs.Contains(route.GraphDigest)).Select(route => route.Pool).Distinct(StringComparer.Ordinal).ToArray();

    internal static async ValueTask<bool> HasCustomWorkerEffectReconcilerAsync(IServiceProvider services)
    {
        await using var scope = services.CreateAsyncScope();
        return HasCustomWorkerEffectReconcilerInScope(scope.ServiceProvider);
    }

    internal static bool HasCustomWorkerEffectReconcilerInScope(IServiceProvider scopedServices)
    {
        try
        {
            return scopedServices.GetService<IWorkerEffectReconciler>() is not null and not JournalWorkerEffectReconciler;
        }
        catch (InvalidOperationException error) when (error.Message.Contains(nameof(JournalWorkerEffectReconciler), StringComparison.Ordinal))
        {
            return false;
        }
    }

    internal static bool IsKernelTimedRetriesEnabled(IServiceProvider services) =>
        services.GetService<Bifrost.Durable.Workflow.Recovery.RecoveryRuntimeSession>() is null &&
        services.GetService<ITransactionObserver>() is null;

    internal FrozenDictionary<string, PoolExecutionOwner> ResolvePoolOwners(
        IReadOnlySet<string> graphs,
        IsolatedWorkerLaunchers? customLaunchers,
        bool recoveryEnabled,
        WorkflowActivationCatalog? activations,
        bool customEffectReconciler = false,
        bool kernelTimedRetries = false,
        bool kernelEnabled = false,
        bool hasStandaloneJobs = false,
        bool supervisorOnly = false)
    {
        var pools = this.PoolsFor(graphs);
        var owners = new Dictionary<string, PoolExecutionOwner>(pools.Length, StringComparer.Ordinal);
        bool hasWorkflows = EmbeddedWorkflowKernelService.HasWorkflows(activations);
        for (int i = 0; i < pools.Length; i++)
        {
            string pool = pools[i];
            owners.Add(pool, this.ClassifyPoolOwner(
                pool,
                customLaunchers,
                recoveryEnabled,
                activations,
                customEffectReconciler,
                kernelTimedRetries,
                kernelEnabled,
                hasWorkflows,
                hasStandaloneJobs,
                supervisorOnly));
        }

        this.DowngradeMixedGraphPools(graphs, owners);
        return owners.ToFrozenDictionary(StringComparer.Ordinal);
    }

    private void DowngradeMixedGraphPools(
        IReadOnlySet<string> graphs,
        Dictionary<string, PoolExecutionOwner> owners)
    {
        var graphPools = new Dictionary<string, List<string>>(StringComparer.Ordinal);
        foreach (var route in this.routes.Values)
        {
            if (!graphs.Contains(route.GraphDigest))
            {
                continue;
            }

            if (!graphPools.TryGetValue(route.GraphDigest, out var list))
            {
                list = [];
                graphPools[route.GraphDigest] = list;
            }

            list.Add(route.Pool);
        }

        bool changed = true;
        while (changed)
        {
            changed = this.RunMixedGraphDowngradePass(graphPools.Values, owners);
        }

        this.AssertPoolOwnershipCoherent(graphPools.Values, owners);
    }

    private void AssertPoolOwnershipCoherent(
        IEnumerable<List<string>> graphPoolLists,
        Dictionary<string, PoolExecutionOwner> owners)
    {
        foreach (var list in graphPoolLists)
        {
            if (this.GraphHasFallbackDocumentPool(list, owners) && GraphHasKernelPool(list, owners))
            {
                throw new InvalidOperationException("Incoherent pool ownership plan: a kernel pool shares a workflow graph with a fallback document pool.");
            }
        }
    }

    private static bool GraphHasKernelPool(
        List<string> pools,
        Dictionary<string, PoolExecutionOwner> owners)
    {
        foreach (string pool in pools)
        {
            if (!owners.TryGetValue(pool, out var owner))
            {
                continue;
            }

            if (owner.Match(static () => true, static () => true, static () => false, static () => false))
            {
                return true;
            }
        }

        return false;
    }

    private bool RunMixedGraphDowngradePass(
        IEnumerable<List<string>> graphPoolLists,
        Dictionary<string, PoolExecutionOwner> owners)
    {
        bool changed = false;
        foreach (var list in graphPoolLists)
        {
            if (this.DowngradeGraphIfMixed(list, owners))
            {
                changed = true;
            }
        }

        return changed;
    }

    private bool DowngradeGraphIfMixed(
        List<string> pools,
        Dictionary<string, PoolExecutionOwner> owners)
    {
        if (!this.GraphHasFallbackDocumentPool(pools, owners))
        {
            return false;
        }

        bool changed = false;
        foreach (string pool in pools)
        {
            if (!owners.TryGetValue(pool, out var owner))
            {
                continue;
            }

            bool isKernel = owner.Match(
                static () => true,
                static () => true,
                static () => false,
                static () => false);
            if (!isKernel)
            {
                continue;
            }

            owners[pool] = PoolExecutionOwner.DocumentQueue.Instance;
            changed = true;
        }

        return changed;
    }

    private bool GraphHasFallbackDocumentPool(
        List<string> pools,
        Dictionary<string, PoolExecutionOwner> owners)
    {
        foreach (string pool in pools)
        {
            if (!owners.TryGetValue(pool, out var owner))
            {
                continue;
            }

            int kind = owner.Match(
                static () => 0,
                static () => 0,
                static () => 1,
                static () => 2);
            if (kind == 2 || (kind == 1 && this.SupervisedKernelPoolLimits(pool) is null))
            {
                return true;
            }
        }

        return false;
    }

    private PoolExecutionOwner ClassifyPoolOwner(
        string physicalPool,
        IsolatedWorkerLaunchers? customLaunchers,
        bool recoveryEnabled,
        WorkflowActivationCatalog? activations,
        bool customEffectReconciler,
        bool kernelTimedRetries,
        bool kernelEnabled,
        bool hasWorkflows,
        bool hasStandaloneJobs,
        bool supervisorOnly)
    {
        if (supervisorOnly || this.PoolRequiresSupervision(
            physicalPool,
            customLaunchers,
            recoveryEnabled,
            activations,
            customEffectReconciler,
            kernelTimedRetries))
        {
            return PoolExecutionOwner.Supervised.Instance;
        }

        if (!kernelEnabled || recoveryEnabled || hasStandaloneJobs || !hasWorkflows)
        {
            return PoolExecutionOwner.DocumentQueue.Instance;
        }

        if (this.GetBatchLimits(physicalPool) is not { } allocLimits ||
            this.GetUniformPendingLimits(physicalPool) is not { } pendingLimits)
        {
            return PoolExecutionOwner.DocumentQueue.Instance;
        }

        return EmbeddedWorkflowKernelService.NeedsCarrier(allocLimits, pendingLimits)
            ? PoolExecutionOwner.KernelCarried.Instance
            : PoolExecutionOwner.KernelDirect.Instance;
    }

    internal string[] DirectPoolsFor(
        IReadOnlySet<string> graphs,
        IsolatedWorkerLaunchers? customLaunchers,
        bool recoveryEnabled,
        WorkflowActivationCatalog? activations,
        bool customEffectReconciler = false,
        bool kernelTimedRetries = false) =>
        this.PoolsFor(graphs)
            .Where((owner: this, customLaunchers, recoveryEnabled, activations, customEffectReconciler, kernelTimedRetries),
                static (state, pool) => !state.owner.PoolRequiresSupervision(pool, state.customLaunchers, state.recoveryEnabled, state.activations, state.customEffectReconciler, state.kernelTimedRetries))
            .ToArray();

    internal string[] SupervisedPoolsFor(
        IReadOnlySet<string> graphs,
        IsolatedWorkerLaunchers? customLaunchers,
        bool recoveryEnabled,
        WorkflowActivationCatalog? activations,
        bool customEffectReconciler = false,
        bool kernelTimedRetries = false) =>
        this.PoolsFor(graphs)
            .Where((owner: this, customLaunchers, recoveryEnabled, activations, customEffectReconciler, kernelTimedRetries),
                static (state, pool) => state.owner.PoolRequiresSupervision(pool, state.customLaunchers, state.recoveryEnabled, state.activations, state.customEffectReconciler, state.kernelTimedRetries))
            .ToArray();

    internal bool PoolRequiresSupervision(
        string physicalPool,
        IsolatedWorkerLaunchers? customLaunchers,
        bool recoveryEnabled,
        WorkflowActivationCatalog? activations,
        bool customEffectReconciler = false,
        bool kernelTimedRetries = false)
    {
        if (recoveryEnabled)
        {
            return true;
        }

        foreach (var (key, route) in this.routes)
        {
            if (!string.Equals(route.Pool, physicalPool, StringComparison.Ordinal))
            {
                continue;
            }

            if (this.RequiresSupervision(key, route, customLaunchers, activations, customEffectReconciler, kernelTimedRetries))
            {
                return true;
            }
        }

        return false;
    }

    // A host-wide reconciler alone must not move unrelated one-shot jobs to another executor.
    internal bool RequiresSupervision(
        (string Graph, VersionedKey Job) key,
        DurableJobRoute route,
        IsolatedWorkerLaunchers? customLaunchers,
        WorkflowActivationCatalog? activations,
        bool customEffectReconciler = false,
        bool kernelTimedRetries = false)
    {
        if (route.Batch is not null
            || route.LaunchSpend is not null
            || route.Dependency is not null
            || route.DependencyQuota is not null
            || route.HandlerReentryPolicy is not null
            || route.StandaloneRetry is { MaxAttempts: > 1 }
            || this.externalWork.ContainsKey(key)
            || this.dependencies.ContainsKey(key)
            || customLaunchers?.Find(route.Job.Name) is not null)
        {
            return true;
        }

        if (activations is null)
        {
            return false;
        }

        foreach (var activation in activations.Activations)
        {
            if (string.Equals(activation.Manifest.GraphDigest, key.Graph, StringComparison.Ordinal)
                && (InferenceCompletion.RequiresEvidence(activation.Manifest, key.Job)
                    || HasAuthoredRetry(activation, key.Job, customEffectReconciler, kernelTimedRetries)))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Finds an authored retry for the job that still requires supervisor parking or custom effect reconciliation.
    /// When the workflow kernel is active, timed retries release their tenant place directly via <c>workflow_queue</c>.
    /// </summary>
    private static bool HasAuthoredRetry(
        WorkflowActivation activation,
        VersionedKey job,
        bool customEffectReconciler,
        bool kernelTimedRetries)
    {
        foreach (var workflow in activation.Coordinator.Workflows)
        {
            if (activation.FindWorkflow(workflow.Key) is not { } table)
            {
                continue;
            }

            foreach (var node in table.Nodes.Values)
            {
                if (node.Dispatch is { } dispatch &&
                    dispatch.Job == job &&
                    node.Retry is { MaxAttempts: > 1 } retry &&
                    (customEffectReconciler || (!kernelTimedRetries && retry.Delay.Ticks > 0)))
                {
                    return true;
                }
            }
        }

        return false;
    }

    internal WorkflowVisitDocument CreateVisit(DispatchIntent intent, WorkflowVisitDocument? replay = null,
        WorkflowWorkClass? workClass = null)
    {
        var route = this.Find(intent.Run.GraphDigest, intent.Job)
            ?? throw new InvalidOperationException("The activation has no registered route for the compiled job.");
        if (workClass is { } runClass)
        {
            route = route with { WorkClass = runClass };
        }
        else if (route.Limits.VirtualPriority is not null && route.WorkClass is null)
        {
            route = route with { WorkClass = WorkflowWorkClass.Default };
        }

        if (replay is not null)
        {
            route = route with { Operations = replay.Route.Operations, StandaloneRetry = replay.Route.StandaloneRetry, WorkClass = replay.Route.WorkClass, LogicalDependency = replay.Route.LogicalDependency, Dependency = replay.Route.Dependency,
                DependencyQuota = replay.Route.DependencyQuota, HandlerReentryPolicy = replay.Route.HandlerReentryPolicy,
                SerializeRenewalWithDependency = replay.Route.SerializeRenewalWithDependency,
                ReleaseDependencyWhileParked = replay.Route.ReleaseDependencyWhileParked };
        }
        else if (dependencies.TryGetValue((route.GraphDigest, route.Job), out var resource))
        {
            if (resource.ResultSchema != intent.ResultSchema)
                throw new InvalidOperationException("The trusted resource selector references a different job result contract.");
            route = resource.Select(route, intent.InputBytes.AsSpan());
        }

        if (route.OperationBindings.Count != 0)
        {
            route = ResolveOperations(intent, replay, route);
        }

        var key = DurableWorkflowCodeGateway.ProjectFairnessKey(this, intent.Run.GraphDigest, intent.Job, intent.InputBytes.AsSpan()).Match(
            static value => value,
            static failure =>
            {
                failure.Throw();
                throw failure.Exception;
            });
        var selector = this.externalWork.GetValueOrDefault((route.GraphDigest, route.Job));
        if (selector is not null && selector.ResultSchema != intent.ResultSchema)
        {
            throw new InvalidOperationException("The trusted external selector references a different job result contract.");
        }

        var choice = replay is null ? selector?.Select(intent.InputBytes.AsSpan()) : replay.ExternalWork;
        if (choice?.RetainDependencyPermit == true && route.DependencyQuota is null)
        {
            throw new InvalidOperationException("A retained external operation requires its named resource quota.");
        }

        return new(intent.InvocationId, new DispatchVisit(intent, DispatchPhase.AwaitingAdmission), route)
        {
            FairnessKey = key,
            ExternalWork = choice,
            Submission = replay?.Submission,
        };

        static DurableJobRoute ResolveOperations(DispatchIntent intent, WorkflowVisitDocument? replay, DurableJobRoute route)
        {
            var selected = ImmutableDictionary.CreateBuilder<string, OperationResource>(StringComparer.Ordinal);
            foreach (var (name, binding) in route.OperationBindings)
            {
                if (binding.ResultSchema != intent.ResultSchema)
                    throw new InvalidOperationException("The operation selector references a different result schema.");
                if (replay is null)
                {
                    selected.Add(name, binding.SelectOperation(intent.InputBytes.AsSpan()));
                }
                else if (route.Operations?.TryGetValue(name, out var pinned) == true && binding.Resources.ContainsKey(pinned.Key))
                {
                    selected.Add(name, pinned);
                }
                else
                {
                    throw new UnregisteredDependencyException();
                }
            }

            return route with
            {
                Operations = selected.ToImmutable(),
                OperationBindings = ImmutableDictionary<string, DurableDependencyBinding>.Empty,
            };
        }
    }

    internal StandaloneSubmissionPolicy? SelectSubmission(string graph, VersionedKey job, string resultSchema, ReadOnlySpan<byte> input)
    {
        if (!submissions.TryGetValue((graph, job), out var binding)) return null;
        if (binding.ResultSchema != resultSchema)
            throw new InvalidOperationException("The trusted submission selector must match the job result contract.");
        return binding.Select(input) ?? throw new InvalidOperationException("The trusted submission selector must return a policy.");
    }

    /// <summary>
    /// Selects, for a step of a kernel run, what <see cref="CreateVisit"/> pins on a new visit (task 4.1 step (v-b)): the
    /// dependency resource, the resource of each named operation, the fairness key and the external-work choice, from the
    /// trusted selectors of the route and the original input. The checks are those of <see cref="CreateVisit"/>: a selector
    /// of another result contract, a resource that is not enrolled and a retained external permit with no quota throw.
    /// </summary>
    /// <remarks>
    /// A new workflow visit has no submission policy: only a rerun or a retry of a compensation gets one. The caller passes
    /// it in <paramref name="submission"/> when it has one, as a replay passes the policy of the visit it replays.
    /// </remarks>
    /// <param name="intent">The dispatch intent of the step.</param>
    /// <param name="inheritedEffectId">The worker effect identity that the step inherits, or null.</param>
    /// <param name="submission">The submission policy of the step, or null.</param>
    /// <returns>The pinned choices.</returns>
    internal Kernel.PinnedSelection PinKernelSelection(DispatchIntent intent, Guid? inheritedEffectId, StandaloneSubmissionPolicy? submission = null) =>
        this.TryPinKernelSelection(intent, inheritedEffectId, submission).Match(
            static pinned => pinned,
            static failure =>
            {
                failure.Throw();
                throw failure.Exception;
            });

    /// <summary>
    /// Selects pinned choices for a kernel run step, returning a closed outcome if the fairness-key projection fails (U-12).
    /// </summary>
    internal WorkflowCodeOutcome<Kernel.PinnedSelection> TryPinKernelSelection(
        DispatchIntent intent,
        Guid? inheritedEffectId,
        StandaloneSubmissionPolicy? submission = null)
    {
        ArgumentNullException.ThrowIfNull(intent);
        var route = this.Find(intent.Run.GraphDigest, intent.Job)
            ?? throw new InvalidOperationException("The activation has no registered route for the compiled job.");
        string? dependencyKey = null;
        if (this.dependencies.TryGetValue((route.GraphDigest, route.Job), out var resource))
        {
            if (resource.ResultSchema != intent.ResultSchema)
                throw new InvalidOperationException("The trusted resource selector references a different job result contract.");
            route = resource.Select(route, intent.InputBytes.AsSpan());
            dependencyKey = route.Dependency;
        }

        List<KeyValuePair<string, string>> operations = [];
        foreach (var (name, binding) in route.OperationBindings)
        {
            if (binding.ResultSchema != intent.ResultSchema)
                throw new InvalidOperationException("The operation selector references a different result schema.");
            operations.Add(new(name, binding.SelectOperation(intent.InputBytes.AsSpan()).Key));
        }

        operations.Sort(static (a, b) => string.CompareOrdinal(a.Key, b.Key));
        var selector = this.externalWork.GetValueOrDefault((route.GraphDigest, route.Job));
        if (selector is not null && selector.ResultSchema != intent.ResultSchema)
        {
            throw new InvalidOperationException("The trusted external selector references a different job result contract.");
        }

        var choice = selector?.Select(intent.InputBytes.AsSpan());
        if (choice?.RetainDependencyPermit == true && route.DependencyQuota is null)
        {
            throw new InvalidOperationException("A retained external operation requires its named resource quota.");
        }

        return DurableWorkflowCodeGateway.ProjectFairnessKey(this, intent.Run.GraphDigest, intent.Job, intent.InputBytes.AsSpan()).Match(
            (DependencyKey: dependencyKey, Operations: operations, Choice: choice, Submission: submission, InheritedEffectId: inheritedEffectId),
            static (ctx, fairnessKey) => WorkflowCodeOutcome<Kernel.PinnedSelection>.Succeeded(new Kernel.PinnedSelection
            {
                DependencyKey = ctx.DependencyKey,
                Operations = ctx.Operations,
                ExternalWork = ctx.Choice,
                Submission = ctx.Submission,
                FairnessKey = fairnessKey,
                InheritedEffectId = ctx.InheritedEffectId,
            }),
            static (_, failure) => WorkflowCodeOutcome<Kernel.PinnedSelection>.Failed(failure));
    }

    /// <summary>
    /// Builds, for a carried step of a kernel run in a supervised pool, the view of a visit that the launch rules of the
    /// attempt supervisor read (task 4.1 step (v-c)): the route with the resources that the step pinned, the pinned
    /// fairness key, external-work choice and submission policy, linked to the grant of its intent. Nothing selects again:
    /// the dependency resource and each operation resource are resolved from the pinned keys against the resources of
    /// their bindings, as the replay arm of <see cref="CreateVisit"/> does. The view is never stored.
    /// </summary>
    /// <param name="intent">The dispatch intent of the step, rebuilt from the run row.</param>
    /// <param name="selection">The choices that the step pinned at its admission.</param>
    /// <param name="workClass">The work class of the run, or null.</param>
    /// <param name="receipt">The grant of the intent.</param>
    /// <returns>The view, in phase <see cref="DispatchPhase.AwaitingOutcome"/>.</returns>
    internal WorkflowVisitDocument ProjectKernelVisit(
        DispatchIntent intent,
        Kernel.PinnedSelection selection,
        WorkflowWorkClass? workClass,
        AllocationReceipt receipt)
    {
        ArgumentNullException.ThrowIfNull(intent);
        ArgumentNullException.ThrowIfNull(selection);
        var route = this.Find(intent.Run.GraphDigest, intent.Job)
            ?? throw new InvalidOperationException("The activation has no registered route for the compiled job.");
        if (workClass is { } runClass)
        {
            route = route with { WorkClass = runClass };
        }
        else if (route.Limits.VirtualPriority is not null && route.WorkClass is null)
        {
            route = route with { WorkClass = WorkflowWorkClass.Default };
        }

        if (this.dependencies.TryGetValue((route.GraphDigest, route.Job), out var resource))
        {
            if (resource.ResultSchema != intent.ResultSchema)
                throw new InvalidOperationException("The trusted resource selector references a different job result contract.");
            route = resource.Pinned(route, selection.DependencyKey);
        }
        else if (selection.DependencyKey is not null)
        {
            throw new UnregisteredDependencyException();
        }

        if (route.OperationBindings.Count != 0)
        {
            route = LoadPinnedOperations(intent, selection, route);
        }

        var selector = this.externalWork.GetValueOrDefault((route.GraphDigest, route.Job));
        if (selector is not null && selector.ResultSchema != intent.ResultSchema)
        {
            throw new InvalidOperationException("The trusted external selector references a different job result contract.");
        }

        if (selection.ExternalWork?.RetainDependencyPermit == true && route.DependencyQuota is null)
        {
            throw new InvalidOperationException("A retained external operation requires its named resource quota.");
        }

        var view = new WorkflowVisitDocument(intent.InvocationId, new DispatchVisit(intent, DispatchPhase.AwaitingAdmission), route)
        {
            FairnessKey = selection.FairnessKey,
            ExternalWork = selection.ExternalWork,
            Submission = selection.Submission,
            InheritedEffectId = selection.InheritedEffectId,
            PendingReserved = true,
        };
        return view.LinkReceipt(receipt);

        static DurableJobRoute LoadPinnedOperations(DispatchIntent intent, Kernel.PinnedSelection selection, DurableJobRoute route)
        {
            var selected = ImmutableDictionary.CreateBuilder<string, OperationResource>(StringComparer.Ordinal);
            foreach (var (name, binding) in route.OperationBindings)
            {
                if (binding.ResultSchema != intent.ResultSchema)
                    throw new InvalidOperationException("The operation selector references a different result schema.");
                string? key = null;
                foreach (var pinned in selection.Operations)
                {
                    if (!string.Equals(pinned.Key, name, StringComparison.Ordinal))
                    {
                        continue;
                    }

                    key = pinned.Value;
                }

                if (key is null || !binding.Resources.TryGetValue(key, out var quota))
                {
                    throw new UnregisteredDependencyException();
                }

                selected.Add(name, new OperationResource(key, quota));
            }

            return route with
            {
                Operations = selected.ToImmutable(),
                OperationBindings = ImmutableDictionary<string, DurableDependencyBinding>.Empty,
            };
        }
    }

    /// <summary>
    /// The supervisor pins dependency, external work and fairness selectors on the carrier. The
    /// result transaction can also bind a verified inference artifact or an applied effect.
    /// Resumable handlers and stand-alone retries still require a visit of their own.
    /// </summary>
    internal bool SupervisedKernelCarries((string Graph, VersionedKey Job) key, DurableJobRoute route) =>
        route.HandlerReentryPolicy is null && route.OperationBindings.Count == 0 &&
        route.StandaloneRetry is not { MaxAttempts: > 1 } &&
        !(this.SubmissionBindingsOnDocumentPath && this.submissions.ContainsKey(key)) &&
        (!this.fairness.ContainsKey(key) || route.Limits.FairnessKey is not null);

    /// <summary>
    /// Gives the limits of a supervised pool whose every route the supervisor can carry for a kernel run (task 4.1 step
    /// (v-d)), or null. The limits come from the routes: every route of the pool must state the same dispatch policy and
    /// the same pending limits, because one carrier intent binds one of each. A batch route (task 4.1 step (v-e)) needs only
    /// those: the kernel never carries a step of its job (BF121), and the groups of its submissions keep their own launch
    /// rules and settle under the carrier protocol (<c>settle_batch_group_v1</c>), so its other bindings refuse nothing.
    /// </summary>
    /// <param name="physicalPool">The pool.</param>
    /// <returns>The pending limits and the dispatch policy of the pool, or null.</returns>
    internal (WorkflowPendingLimits Pending, AllocationLimits Limits)? SupervisedKernelPoolLimits(string physicalPool)
    {
        if (this.GetUniformPendingLimits(physicalPool) is not { } pending)
        {
            return null;
        }

        AllocationLimits? limits = null;
        foreach (var (key, route) in this.routes)
        {
            if (!string.Equals(route.Pool, physicalPool, StringComparison.Ordinal))
            {
                continue;
            }

            if ((route.Batch is null && !this.SupervisedKernelCarries(key, route)) ||
                (limits is { } seen && seen != route.Limits))
            {
                return null;
            }

            limits = route.Limits;
        }

        return limits is { } uniform ? (pending, uniform) : null;
    }

    internal string? ProjectFairnessKey(string graphDigest, VersionedKey job, ReadOnlySpan<byte> input) =>
        this.fairness.GetValueOrDefault((graphDigest, job))?.Select(input);

    internal IEnumerable<(DurableJobRoute Route, DispatchJobContract Job)> JobRoutes =>
        this.routes.Values.Select(route => (route, this.graphJobs[route.GraphDigest][route.Job]));

    internal DurableJobRoute? Find(string graphDigest, VersionedKey job) => this.routes.GetValueOrDefault((graphDigest, job));

    // PostgreSQL timestamps have microsecond precision. A first grant must never precede the requested tick.
    internal static DateTimeOffset CeilingMicrosecond(DateTimeOffset value)
    {
        long remainder = value.UtcTicks % TimeSpan.TicksPerMicrosecond;
        return remainder == 0 ? value.ToUniversalTime() : value.ToUniversalTime().AddTicks(TimeSpan.TicksPerMicrosecond - remainder);
    }

    internal static AllocationRequest Request(WorkflowVisitDocument document)
    {
        var intent = document.Visit.Intent;
        ReadOnlyMemory<byte> utf8Payload = ImmutableCollectionsMarshal.AsArray(intent.InputBytes);
        return new(intent.Run.Tenant, intent.Run.Scope, intent.Run.Generation, intent.InvocationId, document.Route.Pool,
            intent.OperationKey, utf8Payload, intent.AdmissionDeadline)
        {
            FairnessKey = document.FairnessKey,
            LatestExternalAdmission = document.ExternalWork is { } external
                ? new DateTimeOffset(Math.Max(0, DateTimeOffset.MaxValue.UtcTicks - external.Lifetime.Ticks), TimeSpan.Zero)
                : DateTimeOffset.MaxValue,
            WorkClass = document.Route.AllocationClass,
            IsContinuation = document.IsContinuation,
            FirstGrantAfter = document.Submission?.NotBefore is { } due ? CeilingMicrosecond(due) : null,
        };
    }
}
