using System.Collections.Frozen;

namespace Strategos.Agents.Mcp;

/// <summary>The authenticated tenant, actor, and grants for a peer MCP connection.</summary>
public sealed class McpPeerScope
{
    /// <summary>Initializes an immutable authorization scope.</summary>
    /// <param name="tenantId">The authenticated tenant.</param>
    /// <param name="actorId">The authenticated actor.</param>
    /// <param name="grants">The actor's exact grants for this tenant.</param>
    public McpPeerScope(string tenantId, string actorId, IEnumerable<string> grants)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);
        ArgumentException.ThrowIfNullOrWhiteSpace(actorId);
        ArgumentNullException.ThrowIfNull(grants);

        TenantId = tenantId;
        ActorId = actorId;
        Grants = grants.ToFrozenSet(StringComparer.Ordinal);
        if (Grants.Any(string.IsNullOrWhiteSpace))
        {
            throw new ArgumentException("Grant identifiers must be nonempty.", nameof(grants));
        }
    }

    /// <summary>Gets the authenticated tenant.</summary>
    public string TenantId { get; }

    /// <summary>Gets the authenticated actor.</summary>
    public string ActorId { get; }

    /// <summary>Gets the actor's grants for the tenant.</summary>
    public IReadOnlySet<string> Grants { get; }
}
