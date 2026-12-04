using Bifrost.Contracts;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Strategos.Execution;
using Strategos.Services;

namespace Strategos.Durable.Workflow;

/// <summary>Authorizes discovery in an exact native allocation pool for the authenticated tenant and versioned job.</summary>
public interface IRemoteWorkflowPoolSearchAccess
{
    /// <summary>Checks the application's separate discovery grant, including permission for a bounded pool census.</summary>
    /// <remarks>The scan limit can reveal that the tenant's pool window contains retained receipts beyond the limit.
    /// The grant must cover that census even when another job or an invisible visit contributes to the count.</remarks>
    ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, JobKeyV1 job, string physicalPool, CancellationToken cancellationToken);
}

/// <summary>An authorized in-process read of current retained workflow work across scopes in one native pool.</summary>
public interface IRemoteWorkflowPoolWorkSearch
{
    /// <summary>Finds a bounded page using the current pool and visit grants.</summary>
    ValueTask<WorkflowPoolWorkSearchPage?> SearchAsync(RemoteJobPrincipal principal, WorkflowPoolWorkSearchQuery query,
        CancellationToken cancellationToken = default);
}

/// <summary>Filters retained work in one exact physical allocation pool.</summary>
public sealed record WorkflowPoolWorkSearchQuery(JobKeyV1 Job, string PhysicalPool,
    DateTimeOffset AdmittedFrom, DateTimeOffset AdmittedBefore, int Limit = 50, WorkflowPoolWorkSearchCursor? Cursor = null)
{
    /// <summary>Filters by current visible work state when supplied.</summary>
    public JobStateV1? State { get; init; }
}

/// <summary>An in-process continuation bound to the authenticated actor, tenant and complete pool query.</summary>
public sealed class WorkflowPoolWorkSearchCursor
{
    internal WorkflowPoolWorkSearchCursor(RemoteJobPrincipal principal, WorkflowPoolWorkSearchQuery filter, Guid workId) =>
        (this.Principal, this.Filter, this.WorkId) = (principal, filter, workId);

    internal RemoteJobPrincipal Principal { get; }

    internal WorkflowPoolWorkSearchQuery Filter { get; }

    internal Guid WorkId { get; }
}

/// <summary>A page of visible retained work, or a signal to narrow the authorized admission window.</summary>
public sealed record WorkflowPoolWorkSearchPage(
    IReadOnlyList<JobStatusV1> Items, WorkflowPoolWorkSearchCursor? Next, bool WindowTooBroad = false);

public static partial class DurableRemoteJobRegistration
{
    /// <summary>Enables native allocation pool search through a separately registered application discovery grant.</summary>
    public static IServiceCollection AddStrategosDurablePoolWorkSearch<TAccess>(this IServiceCollection services)
        where TAccess : class, IRemoteWorkflowPoolSearchAccess
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddStrategosDurableRemoteJobAdmission();
        services.TryAddScoped<IRemoteWorkflowPoolSearchAccess, TAccess>();
        services.TryAddScoped<IRemoteWorkflowPoolWorkSearch>(provider => provider.GetRequiredService<DurableRemoteJobAdmission>());
        return services;
    }
}

internal sealed partial class DurableRemoteJobAdmission
{
    public async ValueTask<WorkflowPoolWorkSearchPage?> SearchAsync(
        RemoteJobPrincipal principal, WorkflowPoolWorkSearchQuery query, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(query);
        ArgumentNullException.ThrowIfNull(query.Job);
        _ = new OperationKey(query.PhysicalPool);
        if (query.Job.Version <= 0 || string.IsNullOrWhiteSpace(query.Job.Job) || query.Limit is < 1 or > 100 ||
            (query.State is { } state && !Enum.IsDefined(state)) ||
            query.AdmittedFrom.Offset != TimeSpan.Zero || query.AdmittedBefore.Offset != TimeSpan.Zero ||
            query.AdmittedBefore <= query.AdmittedFrom || query.AdmittedBefore - query.AdmittedFrom > TimeSpan.FromDays(1))
        {
            throw new ArgumentException("Pool search requires an exact job, an admission window of at most one day and a bounded page.", nameof(query));
        }

        var filters = query with { Cursor = null };
        if (poolSearchAccess is null || query.Job.Service != activations.Current.Manifest.Service ||
            (query.Cursor is { } cursor && (cursor.Principal != principal || cursor.Filter != filters)) ||
            !await poolSearchAccess.AllowsAsync(principal, query.Job, query.PhysicalPool, cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        var selection = new RetainedWorkSelection(query.Job, query.PhysicalPool, null, query.AdmittedFrom,
            query.AdmittedBefore, query.Limit, query.State);
        var page = await this.SearchVisibleWorkAsync(principal, selection, query.Cursor?.WorkId, cancellationToken).ConfigureAwait(false);
        return page is null ? null : new(page.Items,
            page.NextAfterWorkId is { } workId ? new(principal, filters, workId) : null, page.WindowTooBroad);
    }
}
