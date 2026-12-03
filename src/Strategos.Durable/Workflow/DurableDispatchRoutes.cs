using System.Collections.Frozen;
using System.Text;

using Strategos.Durable.Allocation;
using Strategos.Execution.Continuation;
using Strategos.Services;

namespace Strategos.Durable.Workflow;

/// <summary>One deployment's allocation route for a compiled versioned job.</summary>
public sealed record DurableJobRoute(string GraphDigest, VersionedKey Job, string Pool, AllocationLimits Limits);

/// <summary>Resolves allocation routes without loading any worker executable or dispatcher binding.</summary>
public sealed class DurableDispatchRoutes
{
    private readonly FrozenDictionary<(string Graph, VersionedKey Job), DurableJobRoute> routes;

    /// <summary>Registers the routes for active and retained graphs.</summary>
    public DurableDispatchRoutes(IEnumerable<DurableJobRoute> routes)
    {
        ArgumentNullException.ThrowIfNull(routes);
        this.routes = routes.ToFrozenDictionary(route =>
        {
            ArgumentNullException.ThrowIfNull(route);
            ArgumentNullException.ThrowIfNull(route.Job);
            if (route.GraphDigest is not { Length: 64 } || route.GraphDigest.Any(ch => !char.IsAsciiHexDigitLower(ch)))
            {
                throw new ArgumentException("A route needs a valid graph digest.", nameof(routes));
            }

            _ = new OperationKey(route.Pool);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(route.Limits.Pool);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(route.Limits.PerTenant);
            return (route.GraphDigest, route.Job);
        });
    }

    internal DurableJobRoute Require(DispatchIntent intent) =>
        this.routes.TryGetValue((intent.Run.GraphDigest, intent.Job), out var route)
            ? route
            : throw new InvalidOperationException("The activation has no registered route for the compiled job.");

    internal static AllocationRequest Request(DispatchIntent intent, DurableJobRoute route) =>
        new(intent.Run.Tenant, intent.Run.Scope, intent.Run.Generation, intent.InvocationId,
            route.Pool, intent.OperationKey, Encoding.UTF8.GetString(intent.InputBytes.AsSpan()), intent.AdmissionDeadline);
}
