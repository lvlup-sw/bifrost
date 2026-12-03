using System.Security.Claims;

namespace Bifrost.AspNetCore;

/// <summary>Resolves the authorization scope from the host's authenticated transport principal.</summary>
public interface IJobHttpPrincipalResolver
{
    /// <summary>Resolves a trusted job principal.</summary>
    /// <param name="principal">The authenticated HTTP principal from the host.</param>
    /// <returns>The caller scope or null if it cannot be established.</returns>
    JobHttpPrincipal? Resolve(ClaimsPrincipal principal);
}

/// <summary>Resolves the exact tenant and actor claims from one authenticated identity.</summary>
public sealed class JobHttpClaimsResolver : IJobHttpPrincipalResolver
{
    /// <summary>The exact authenticated tenant claim.</summary>
    public const string TenantClaim = "bifrost:tenant";

    /// <inheritdoc/>
    public JobHttpPrincipal? Resolve(ClaimsPrincipal principal)
    {
        ArgumentNullException.ThrowIfNull(principal);
        var identities = principal.Identities.Where(identity => identity.IsAuthenticated).Take(2).ToArray();
        if (identities.Length != 1)
        {
            return null;
        }

        var claims = identities[0].Claims.ToLookup(claim => claim.Type, claim => claim.Value, StringComparer.Ordinal);
        var tenant = claims[TenantClaim].Take(2).ToArray();
        var actor = claims[ClaimTypes.NameIdentifier].Take(2).ToArray();
        return tenant.Length == 1 && actor.Length == 1
            && !string.IsNullOrWhiteSpace(tenant[0]) && !string.IsNullOrWhiteSpace(actor[0])
            ? new JobHttpPrincipal(tenant[0], actor[0])
            : null;
    }
}
