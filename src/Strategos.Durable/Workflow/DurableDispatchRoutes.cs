using System.Collections.Frozen;
using System.Text;

using Strategos.Durable.Allocation;
using Strategos.Execution.Continuation;
using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Durable.Workflow;

/// <summary>One deployment's allocation route for a compiled versioned job.</summary>
public sealed record DurableJobRoute(string GraphDigest, VersionedKey Job, string Pool, AllocationLimits Limits)
{
    /// <summary>The separately bounded pending backlog in this physical pool.</summary>
    public WorkflowPendingLimits Pending { get; init; } = new(64, 16);

    /// <summary>Priority within a tenant when the tenant's turn arrives.</summary>
    public int Priority { get; init; }
}

/// <summary>Resolves allocation routes without loading any worker executable or dispatcher binding.</summary>
public sealed class DurableDispatchRoutes
{
    private readonly FrozenDictionary<(string Graph, VersionedKey Job), DurableJobRoute> routes;

    /// <summary>Registers routes that satisfy the compiled jobs in the active and retained graphs.</summary>
    public DurableDispatchRoutes(IEnumerable<DispatcherManifest> manifests, IEnumerable<DurableJobRoute> routes)
    {
        ArgumentNullException.ThrowIfNull(manifests);
        ArgumentNullException.ThrowIfNull(routes);
        var jobs = manifests.ToFrozenDictionary(manifest =>
        {
            ArgumentNullException.ThrowIfNull(manifest);
            var digest = manifest.Header.GraphDigest;
            if (RoleArtifacts.CheckCompatibility(manifest.Header, ServiceRole.Dispatcher, ServiceCompiler.FormatVersion, digest) is { } mismatch)
            {
                throw new ArgumentException(mismatch.Message, nameof(manifests));
            }

            return digest;
        }, manifest => (Jobs: manifest.Jobs.ToFrozenDictionary(job => job.Key),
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

            if (pool.FairnessKey is not null)
            {
                throw new NotSupportedException("Durable route allocation does not implement arbitrary fairness keys.");
            }

            _ = new OperationKey(route.Pool);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(route.Limits.Pool);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(route.Limits.PerTenant);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(route.Pending.Pool);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(route.Pending.PerTenant);
            if (route.Limits.ReceiptRetention is { } retention)
            {
                ArgumentOutOfRangeException.ThrowIfLessThan(retention, TimeSpan.FromMicroseconds(1));
                // PostgreSQL stores intervals with microsecond precision.
                long storedTicks = retention.Ticks - retention.Ticks % TimeSpan.TicksPerMicrosecond;
                if (job.ReceiptRetention is { } minimum && storedTicks < minimum.Ticks)
                {
                    throw new ArgumentException("A route's receipt retention must meet the compiled job minimum.", nameof(routes));
                }
            }

            return (route.GraphDigest, route.Job);
        });
    }

    internal string[] PoolsFor(IReadOnlySet<string> graphs) => this.routes.Values
        .Where(route => graphs.Contains(route.GraphDigest)).Select(route => route.Pool).Distinct(StringComparer.Ordinal).ToArray();

    internal DurableJobRoute Require(DispatchIntent intent) =>
        this.Find(intent.Run.GraphDigest, intent.Job)
        ?? throw new InvalidOperationException("The activation has no registered route for the compiled job.");

    internal DurableJobRoute? Find(string graphDigest, VersionedKey job) => this.routes.GetValueOrDefault((graphDigest, job));

    internal static AllocationRequest Request(DispatchIntent intent, DurableJobRoute route) =>
        new(intent.Run.Tenant, intent.Run.Scope, intent.Run.Generation, intent.InvocationId,
            route.Pool, intent.OperationKey, Encoding.UTF8.GetString(intent.InputBytes.AsSpan()), intent.AdmissionDeadline);
}
