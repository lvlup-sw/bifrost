// =============================================================================
// <copyright file="TenantScopedWorkflowInspectionSource.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Execution;
using Bifrost.Services;
using Microsoft.AspNetCore.Http;

namespace Bifrost.Server;

/// <summary>Resolves the active caller's authorized tenant partition for server and Inspector operations.</summary>
public interface IBifrostTenantContextAccessor
{
    /// <summary>Resolves the current authorized tenant identifier, or <see langword="null"/> when no tenant context is bound.</summary>
    /// <returns>The authorized tenant identifier, or <see langword="null"/>.</returns>
    string? ResolveAuthorizedTenant();
}

/// <summary>
/// Resolves the authorized tenant from the active <see cref="HttpContext"/> user claims (preferring
/// <see cref="BifrostServerOptions.TenantClaimType"/>) or fallback header when allowed.
/// </summary>
public sealed class HttpContextBifrostTenantContextAccessor : IBifrostTenantContextAccessor
{
    private static readonly AsyncLocal<string?> AmbientOverride = new();
    private readonly IHttpContextAccessor httpContextAccessor;
    private readonly BifrostServerOptions options;

    /// <summary>Initializes a new instance of the <see cref="HttpContextBifrostTenantContextAccessor"/> class.</summary>
    /// <param name="httpContextAccessor">The ASP.NET Core HTTP context accessor.</param>
    /// <param name="options">The configured server options.</param>
    public HttpContextBifrostTenantContextAccessor(
        IHttpContextAccessor httpContextAccessor,
        BifrostServerOptions options)
    {
        ArgumentNullException.ThrowIfNull(httpContextAccessor);
        ArgumentNullException.ThrowIfNull(options);
        this.httpContextAccessor = httpContextAccessor;
        this.options = options;
    }

    /// <summary>Binds an ambient tenant scope for non-HTTP background or programmatic inspection calls.</summary>
    /// <param name="tenant">The authorized tenant identifier.</param>
    /// <returns>A disposable scope restoring the prior ambient tenant.</returns>
    public static IDisposable PushTenant(string tenant)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        string? prior = AmbientOverride.Value;
        AmbientOverride.Value = tenant;
        return new PopScope(prior);
    }

    /// <inheritdoc/>
    public string? ResolveAuthorizedTenant()
    {
        if (!string.IsNullOrWhiteSpace(AmbientOverride.Value))
        {
            return AmbientOverride.Value;
        }

        var http = this.httpContextAccessor.HttpContext;
        if (http is null)
        {
            return null;
        }

        var claim = http.User.FindFirst(this.options.TenantClaimType);
        if (claim is not null && !string.IsNullOrWhiteSpace(claim.Value))
        {
            return claim.Value;
        }

        if (this.options.AllowTenantHeaderFallback &&
            http.Request.Headers.TryGetValue(this.options.TenantHeaderName, out var headerValues))
        {
            string? candidate = headerValues.ToString();
            if (!string.IsNullOrWhiteSpace(candidate))
            {
                return candidate.Trim();
            }
        }

        return null;
    }

    private sealed class PopScope(string? prior) : IDisposable
    {
        public void Dispose() => AmbientOverride.Value = prior;
    }
}

/// <summary>
/// Wraps an <see cref="IWorkflowInspectionSource"/> so <c>DurableInspectorStateProvider</c> only exposes
/// workflow runs, pool fairness slices, and approval decisions belonging to the caller's authorized tenant.
/// </summary>
public sealed class TenantScopedWorkflowInspectionSource : IWorkflowInspectionSource
{
    private readonly IWorkflowInspectionSource inner;
    private readonly IBifrostTenantContextAccessor tenantAccessor;

    /// <summary>Initializes a new instance of the <see cref="TenantScopedWorkflowInspectionSource"/> class.</summary>
    /// <param name="inner">The underlying PostgreSQL or durable workflow inspection source.</param>
    /// <param name="tenantAccessor">Accessor resolving the caller's authorized tenant.</param>
    public TenantScopedWorkflowInspectionSource(
        IWorkflowInspectionSource inner,
        IBifrostTenantContextAccessor tenantAccessor)
    {
        ArgumentNullException.ThrowIfNull(inner);
        ArgumentNullException.ThrowIfNull(tenantAccessor);
        this.inner = inner;
        this.tenantAccessor = tenantAccessor;
    }

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<WorkflowInspectedRun>> ReadWorkflowRunsAsync(
        VersionedKey workflow,
        int maxRuns,
        CancellationToken cancellationToken = default)
    {
        string tenant = this.RequireAuthorizedTenant();
        var all = await this.inner.ReadWorkflowRunsAsync(workflow, maxRuns, cancellationToken);
        return all.Where(run => string.Equals(run.Tenant, tenant, StringComparison.Ordinal)).ToArray();
    }

    /// <inheritdoc/>
    public async ValueTask<WorkflowInspectedPoolStore> ReadPoolStoreAsync(
        CancellationToken cancellationToken = default)
    {
        string tenant = this.RequireAuthorizedTenant();
        var store = await this.inner.ReadPoolStoreAsync(cancellationToken);
        var filteredSlices = store.Slices
            .Where(slice => string.Equals(slice.Tenant, tenant, StringComparison.Ordinal))
            .ToArray();
        return new WorkflowInspectedPoolStore(store.Pools, filteredSlices);
    }

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<WorkflowInspectedApproval>> ReadApprovalsAsync(
        bool includeResolved,
        int maxApprovals,
        CancellationToken cancellationToken = default)
    {
        string tenant = this.RequireAuthorizedTenant();
        var approvals = await this.inner.ReadApprovalsAsync(includeResolved, maxApprovals, cancellationToken);
        return approvals.Where(item => string.Equals(item.Tenant, tenant, StringComparison.Ordinal)).ToArray();
    }

    /// <inheritdoc/>
    public async ValueTask<WorkflowInspectedApproval?> FindApprovalAsync(
        Guid cursorId,
        CancellationToken cancellationToken = default)
    {
        string tenant = this.RequireAuthorizedTenant();
        var found = await this.inner.FindApprovalAsync(cursorId, cancellationToken);
        return found is not null && string.Equals(found.Tenant, tenant, StringComparison.Ordinal)
            ? found
            : null;
    }

    /// <inheritdoc/>
    public async ValueTask<WorkflowInspectedApproval?> DecideApprovalAsync(
        Guid cursorId,
        Guid decisionId,
        string actor,
        bool approved,
        IReadOnlySet<string> grants,
        CancellationToken cancellationToken = default)
    {
        string tenant = this.RequireAuthorizedTenant();
        var existing = await this.inner.FindApprovalAsync(cursorId, cancellationToken);
        if (existing is null || !string.Equals(existing.Tenant, tenant, StringComparison.Ordinal))
        {
            return null;
        }

        return await this.inner.DecideApprovalAsync(cursorId, decisionId, actor, approved, grants, cancellationToken);
    }

    private string RequireAuthorizedTenant() =>
        this.tenantAccessor.ResolveAuthorizedTenant()
        ?? throw new UnauthorizedAccessException("Workflow inspection requires an authorized tenant context.");
}
