using System.Collections.Frozen;
using System.Security.Claims;

namespace Bifrost.Mcp;

/// <summary>The trusted tenant, actor, and grants attached to one MCP request.</summary>
public sealed class McpAuthority
{
    /// <summary>Initializes an immutable authority from authenticated host data.</summary>
    /// <param name="tenantId">The authenticated tenant.</param>
    /// <param name="actorId">The authenticated actor.</param>
    /// <param name="grants">The actor's exact grants within the tenant.</param>
    public McpAuthority(string tenantId, string actorId, IEnumerable<string> grants)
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

    /// <summary>Gets the exact grants in that tenant.</summary>
    public IReadOnlySet<string> Grants { get; }
}

/// <summary>Maps an authenticated transport principal to MCP authority.</summary>
public interface IMcpAuthorityResolver
{
    /// <summary>Resolves authority using only trusted transport information.</summary>
    /// <param name="principal">The principal established by the transport.</param>
    /// <returns>The trusted authority, or null when there is no unambiguous authority.</returns>
    McpAuthority? Resolve(ClaimsPrincipal principal);
}

/// <summary>Resolves authority from a single authenticated claims identity.</summary>
public sealed class McpClaimsAuthorityResolver : IMcpAuthorityResolver
{
    /// <summary>The exact claim observed as the tenant identifier.</summary>
    public const string TenantClaim = "bifrost:tenant";

    /// <summary>The repeatable grant claim.</summary>
    public const string GrantClaim = "bifrost:grant";

    /// <inheritdoc/>
    public McpAuthority? Resolve(ClaimsPrincipal principal)
    {
        ArgumentNullException.ThrowIfNull(principal);
        var authenticated = principal.Identities.Where(identity => identity.IsAuthenticated).Take(2).ToArray();
        if (authenticated.Length != 1)
        {
            return null;
        }

        var claims = authenticated[0].Claims.ToLookup(claim => claim.Type, claim => claim.Value, StringComparer.Ordinal);
        string[] tenants = claims[TenantClaim].Take(2).ToArray();
        string[] actors = claims[ClaimTypes.NameIdentifier].Take(2).ToArray();
        if (tenants.Length != 1 || actors.Length != 1 || string.IsNullOrWhiteSpace(tenants[0])
            || string.IsNullOrWhiteSpace(actors[0]) || claims[GrantClaim].Any(string.IsNullOrWhiteSpace))
        {
            return null;
        }

        return new McpAuthority(tenants[0], actors[0], claims[GrantClaim]);
    }
}
