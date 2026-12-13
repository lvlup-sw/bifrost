// =============================================================================
// <copyright file="JobHttpAuthorization.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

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

        ClaimsIdentity? authenticatedIdentity = null;
        foreach (var identity in principal.Identities)
        {
            if (!identity.IsAuthenticated)
            {
                continue;
            }

            if (authenticatedIdentity is not null)
            {
                return null;
            }

            authenticatedIdentity = identity;
        }

        if (authenticatedIdentity is null)
        {
            return null;
        }

        string? tenant = null;
        int tenantCount = 0;
        string? mapped = null;
        int mappedCount = 0;
        string? subject = null;
        int subjectCount = 0;

        foreach (var claim in authenticatedIdentity.Claims)
        {
            var claimType = claim.Type;
            if (string.Equals(claimType, TenantClaim, StringComparison.Ordinal))
            {
                if (++tenantCount > 1)
                {
                    return null;
                }

                tenant = claim.Value;
            }
            else if (string.Equals(claimType, ClaimTypes.NameIdentifier, StringComparison.Ordinal))
            {
                if (++mappedCount > 1)
                {
                    return null;
                }

                mapped = claim.Value;
            }
            else if (string.Equals(claimType, "sub", StringComparison.Ordinal))
            {
                if (++subjectCount > 1)
                {
                    return null;
                }

                subject = claim.Value;
            }
        }

        if (tenantCount != 1 || string.IsNullOrWhiteSpace(tenant))
        {
            return null;
        }

        if (mappedCount == 1 && subjectCount == 1 && !string.Equals(mapped, subject, StringComparison.Ordinal))
        {
            return null;
        }

        var actor = mapped ?? subject;
        return !string.IsNullOrWhiteSpace(actor)
            ? new JobHttpPrincipal { TenantId = tenant, ActorId = actor }
            : null;
    }
}
