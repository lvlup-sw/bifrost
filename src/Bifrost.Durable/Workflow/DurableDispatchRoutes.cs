using System.Collections.Frozen;
using System.Text;

using Strategos.Durable.Allocation;
using Strategos.Execution;
using Strategos.Execution.Continuation;
using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Durable.Workflow;

/// <summary>Database-wide start rate and live operations for one named resource in a dispatcher document store.</summary>
public sealed record DurableDependencyQuota(int MaximumConcurrent, int Burst, decimal StartsPerSecond)
{
    internal void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaximumConcurrent);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(Burst);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(StartsPerSecond);
    }
}

/// <summary>One deployment's allocation route for a compiled versioned job.</summary>
public sealed record DurableJobRoute(string GraphDigest, VersionedKey Job, string Pool, AllocationLimits Limits)
{
    /// <summary>The logical dependency whose provider permits the supervisor reserves for work on this route.</summary>
    public string? Dependency { get; init; }

    /// <summary>Optional independent quota for the dependency declared by the job.</summary>
    public DurableDependencyQuota? DependencyQuota { get; init; }

    /// <summary>Release the named dependency while parked and reacquire it on the next provider observation.</summary>
    public bool ReleaseDependencyWhileParked { get; init; }

    /// <summary>The separately bounded pending backlog in this physical pool.</summary>
    public WorkflowPendingLimits Pending { get; init; } = new(64, 16);

    /// <summary>Optional operator class retained with visits on this route. Older visits may have no recorded class.</summary>
    public WorkflowWorkClass? WorkClass { get; init; }

    internal PoolWorkClass AllocationClass => WorkClass switch
    {
        WorkflowWorkClass.Batch => PoolWorkClass.Batch,
        WorkflowWorkClass.Interactive => PoolWorkClass.Interactive,
        _ => PoolWorkClass.Default,
    };
    /// <summary>Priority within a tenant when the tenant's turn arrives.</summary>
    public int Priority { get; init; }
}

/// <summary>Resolves compiled allocation routes and their input projections without loading worker executables.</summary>
public sealed class DurableDispatchRoutes
{
    private readonly FrozenDictionary<(string Graph, VersionedKey Job), DurableJobRoute> routes;
    private readonly FrozenDictionary<(string Graph, VersionedKey Job), DurableFairnessBinding> fairness;
    private readonly FrozenDictionary<(string Graph, VersionedKey Job), DurableExternalWorkBinding> externalWork;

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
    {
        ArgumentNullException.ThrowIfNull(manifests);
        ArgumentNullException.ThrowIfNull(routes);
        ArgumentNullException.ThrowIfNull(fairness);
        ArgumentNullException.ThrowIfNull(externalWork);
        this.externalWork = externalWork.ToDictionary(binding => (binding.GraphDigest, binding.Job)).ToFrozenDictionary();
        var bindings = fairness.ToFrozenDictionary(binding => (binding.GraphDigest, binding.Pool));
        var resolved = new Dictionary<(string Graph, VersionedKey Job), DurableFairnessBinding>();
        var jobs = manifests.ToFrozenDictionary(manifest =>
        {
            ArgumentNullException.ThrowIfNull(manifest);
            var digest = manifest.Header.GraphDigest;
            if (RoleArtifacts.CheckCompatibility(manifest.Header, ServiceRole.Dispatcher, ServiceCompiler.FormatVersion, digest) is { } mismatch)
            {
                throw new ArgumentException(mismatch.Message, nameof(manifests));
            }

            return digest;
        }, manifest => (Service: manifest.Header.ServiceKey, Jobs: manifest.Jobs.ToFrozenDictionary(job => job.Key),
            Pools: manifest.Pools.ToFrozenDictionary(pool => pool.Key, StringComparer.Ordinal)), StringComparer.Ordinal);

        this.routes = routes.ToFrozenDictionary(route =>
        {
            ArgumentNullException.ThrowIfNull(route);
            ArgumentNullException.ThrowIfNull(route.Job);
            if (route.GraphDigest is not { Length: 64 } || route.GraphDigest.Any(ch => !char.IsAsciiHexDigitLower(ch)))
            {
                throw new ArgumentException("A route needs a valid graph digest.", nameof(routes));
            }

            if (!jobs.TryGetValue(route.GraphDigest, out var graph) || !graph.Jobs.TryGetValue(route.Job, out var job) ||
                !graph.Pools.TryGetValue(job.Pool, out var pool))
            {
                throw new ArgumentException("A route must identify a versioned job from a registered dispatcher manifest.", nameof(routes));
            }

            if (route.WorkClass is { } workClass && !Enum.IsDefined(workClass))
            {
                throw new ArgumentOutOfRangeException(nameof(routes), "A route has an unknown work class.");
            }

            if (route.Limits.FirstInFirstOut != (pool.Ordering == PoolOrdering.FirstInFirstOut) ||
                (route.Limits.FirstInFirstOut && (route.Priority != 0 || route.Limits.VirtualPriority is not null)))
            {
                throw new ArgumentException("FIFO must match the compiled pool and use reservation order without a priority.", nameof(routes));
            }

            if ((route.DependencyQuota is not null && job.Dependency is null) ||
                (route.ReleaseDependencyWhileParked && route.DependencyQuota is null))
            {
                throw new ArgumentException("A named quota requires a declared dependency and claim-only mode requires its quota.", nameof(routes));
            }

            route.DependencyQuota?.Validate();
            var rank = route.Limits.VirtualPriority;
            if ((rank?.PoolWide == true) != (pool.Ordering == PoolOrdering.PoolWidePriority) || (rank is not null && route.Priority != 0))
            {
                throw new ArgumentException("Match the compiled priority scope and choose either absolute or virtual ranking.", nameof(routes));
            }

            _ = rank?.Offset(PoolWorkClass.Default);
            bool relaxed = pool.Ordering == PoolOrdering.TenantRotationRelaxedPriority;
            if (relaxed != (route.Limits.RelaxedPriority is not null))
            {
                throw new ArgumentException("A relaxed priority pool requires its deployment-wide stripe topology.", nameof(routes));
            }

            _ = route.Limits.RelaxedPriority?.Bind();

            _ = new OperationKey(route.Pool);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(route.Limits.Pool);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(route.Limits.PerTenant);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(route.Pending.Pool);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(route.Pending.PerTenant);
            if (route.Pending.RoutePerTenant is <= 0 || route.Pending.RoutePerTenant > route.Pending.PerTenant)
            {
                throw new ArgumentException("A route-specific pending limit must be positive and within the shared tenant limit.", nameof(routes));
            }

            var binding = bindings.GetValueOrDefault((route.GraphDigest, job.Pool));
            if ((pool.FairnessKey is null) != (route.Limits.FairnessKey is null) ||
                (pool.FairnessKey is null) != (binding is null))
            {
                throw new ArgumentException("A keyed durable route requires its compiled projection and deployed fairness limits.", nameof(routes));
            }

            if (binding is not null && pool.FairnessKey is { } compiledKey && route.Limits.FairnessKey is { } limits)
            {
                if (!binding.Matches(compiledKey, job.InputSchema) || limits.Pending <= 0 || limits.Concurrency <= 0 ||
                    limits.Pending > route.Pending.PerTenant || limits.Concurrency > route.Limits.PerTenant)
                {
                    throw new ArgumentException("A keyed durable route requires its exact compiled input and valid fairness limits.", nameof(routes));
                }

                resolved.Add((route.GraphDigest, route.Job), binding);
            }

            if (route.Limits.ReceiptRetention is { } retention)
            {
                ArgumentOutOfRangeException.ThrowIfLessThan(retention, TimeSpan.FromMicroseconds(1));
                long storedTicks = retention.Ticks - retention.Ticks % TimeSpan.TicksPerMicrosecond;
                if (job.ReceiptRetention is { } minimum && storedTicks < minimum.Ticks)
                {
                    throw new ArgumentException("A route's receipt retention must meet the compiled job minimum.", nameof(routes));
                }
            }

            return (route.GraphDigest, route.Job);
        }, route => route with { Dependency = jobs[route.GraphDigest].Jobs[route.Job].Dependency });

        foreach (var resource in this.routes.Values.Where(route => route.Dependency is not null).GroupBy(route => route.Dependency))
        {
            if (resource.Select(route => route.DependencyQuota).Distinct().Skip(1).Any())
            {
                throw new ArgumentException("Routes sharing a dependency must use the same capacity, burst and refill rate.", nameof(routes));
            }
        }

        foreach (var physical in this.routes.Values.GroupBy(route => route.Pool, StringComparer.Ordinal))
        {
            var policies = physical.Select(route =>
                (route.Limits.FairnessKey, route.Limits.RelaxedPriority, route.Limits.VirtualPriority, route.Limits.FirstInFirstOut, resolved.GetValueOrDefault((route.GraphDigest, route.Job))?.BindingId)).Distinct();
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
                (route.Dependency is not null && route.DependencyQuota is null))
            {
                throw new ArgumentException("An external work selector must match a configured job and its schemas. A declared dependency requires its named quota.", nameof(externalWork));
            }
        }

        this.fairness = resolved.ToFrozenDictionary();
    }

    /// <summary>Reports the configured topology for a physical pool with a registered relaxed route.</summary>
    public RelaxedDispatchTopology? GetRelaxedTopology(string physicalPool)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(physicalPool);
        var route = this.routes.Values.FirstOrDefault(route => route.Pool == physicalPool)
            ?? throw new ArgumentException("The dispatcher has no registered route in this physical pool.", nameof(physicalPool));
        return route.Limits.RelaxedPriority?.Bind();
    }

    internal void RequireSupervisorBudget(string budget)
    {
        if (this.routes.Values.Any(route => route.DependencyQuota is null && route.Dependency is { } dependency && dependency != budget))
        {
            throw new InvalidOperationException("The isolated supervisor budget must match the declared dependency of every route it serves.");
        }
    }

    internal IEnumerable<DurableJobRoute> NamedDependencies => this.routes.Values
        .Where(route => route.DependencyQuota is not null).DistinctBy(route => route.Dependency, StringComparer.Ordinal);

    internal string[] PoolsFor(IReadOnlySet<string> graphs) => this.routes.Values
        .Where(route => graphs.Contains(route.GraphDigest)).Select(route => route.Pool).Distinct(StringComparer.Ordinal).ToArray();

    internal WorkflowVisitDocument CreateVisit(DispatchIntent intent, WorkflowForkArmAddress? arm = null, WorkflowVisitDocument? replay = null)
    {
        var route = this.Find(intent.Run.GraphDigest, intent.Job)
            ?? throw new InvalidOperationException("The activation has no registered route for the compiled job.");
        if (route.Limits.VirtualPriority is not null && route.WorkClass is null)
        {
            route = route with { WorkClass = WorkflowWorkClass.Default };
        }

        var key = this.ProjectFairnessKey(intent.Run.GraphDigest, intent.Job, intent.InputBytes.AsSpan());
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

        return new(intent.InvocationId, new DispatchVisit(intent, DispatchPhase.AwaitingAdmission), route, ForkArm: arm)
        {
            FairnessKey = key,
            ExternalWork = choice,
        };
    }

    internal string? ProjectFairnessKey(string graphDigest, VersionedKey job, ReadOnlySpan<byte> input) =>
        this.fairness.GetValueOrDefault((graphDigest, job))?.Select(input);

    internal DurableJobRoute? Find(string graphDigest, VersionedKey job) => this.routes.GetValueOrDefault((graphDigest, job));

    internal static AllocationRequest Request(WorkflowVisitDocument document)
    {
        var intent = document.Visit.Intent;
        return new(intent.Run.Tenant, intent.Run.Scope, intent.Run.Generation, intent.InvocationId, document.Route.Pool,
            intent.OperationKey, Encoding.UTF8.GetString(intent.InputBytes.AsSpan()), intent.AdmissionDeadline)
        {
            FairnessKey = document.FairnessKey,
            LatestExternalAdmission = document.ExternalWork is { } external
                ? new DateTimeOffset(Math.Max(0, DateTimeOffset.MaxValue.UtcTicks - external.Lifetime.Ticks), TimeSpan.Zero)
                : DateTimeOffset.MaxValue,
            WorkClass = document.Route.AllocationClass,
        };
    }
}
