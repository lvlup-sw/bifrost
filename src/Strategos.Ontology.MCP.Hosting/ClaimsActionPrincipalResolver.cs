using System.Security.Claims;
using System.Collections.Immutable;

using Strategos.Ontology.Actions;

namespace Strategos.Ontology.MCP.Hosting;

/// <summary>
/// Resolves MCP callers from standard subject identifiers plus the Strategos
/// ontology principal-type claim.
/// </summary>
public sealed class ClaimsActionPrincipalResolver : IActionPrincipalResolver
{
    /// <summary>
    /// Shared stateless resolver used when a host does not register a custom resolver.
    /// </summary>
    public static ClaimsActionPrincipalResolver Instance { get; } = new();

    /// <inheritdoc />
    public ActionPrincipal? Resolve(ClaimsPrincipal caller)
    {
        ArgumentNullException.ThrowIfNull(caller);

        if (caller.Identity is not ClaimsIdentity identity || !identity.IsAuthenticated)
        {
            return null;
        }

        var principalTypes = identity.FindAll(ActionPrincipalClaimTypes.PrincipalType)
            .Select(claim => claim.Value).Distinct(StringComparer.Ordinal).Take(2).ToArray();
        var principalIds = identity.FindAll(ClaimTypes.NameIdentifier).Concat(identity.FindAll("sub"))
            .Select(claim => claim.Value).Distinct(StringComparer.Ordinal).Take(2).ToArray();
        var principalType = principalTypes is [var type] ? type : null;
        var principalId = principalIds is [var id] ? id : null;

        return string.IsNullOrWhiteSpace(principalType) || string.IsNullOrWhiteSpace(principalId)
            ? null
            : new ActionPrincipal(principalType, principalId)
            {
                GrantedAuthorities = identity
                    .FindAll(ActionPrincipalClaimTypes.Authority)
                    .Select(claim => claim.Value)
                    .Where(authority => !string.IsNullOrWhiteSpace(authority))
                    .Distinct(StringComparer.Ordinal)
                    .ToImmutableArray(),
            };
    }
}
