using Bifrost.Contracts;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Bifrost.Execution;
using Bifrost.Transport;
using Bifrost.Services;

namespace Bifrost.Durable.Workflow;

/// <summary>Authorizes discovery in an exact native allocation pool for the authenticated tenant and versioned job.</summary>
public interface IRemoteWorkflowPoolSearchAccess
{
    /// <summary>Checks the application's separate discovery grant, including permission for a bounded pool census.</summary>
    /// <remarks>The scan limit can reveal that the tenant's pool window contains retained receipts beyond the limit.
    /// The grant must cover that census even when another job or an invisible visit contributes to the count.</remarks>
    ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, JobKeyV1 job, string physicalPool, CancellationToken cancellationToken);
}

public static partial class DurableRemoteJobRegistration
{
    /// <summary>Enables native allocation pool search through a separately registered application discovery grant.</summary>
    public static IServiceCollection AddBifrostDurablePoolWorkSearch<TAccess>(this IServiceCollection services)
        where TAccess : class, IRemoteWorkflowPoolSearchAccess
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddBifrostDurableRemoteJobAdmission();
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
            (query.State is { } state && !Enum.IsDefined(state)) || (query.WorkClass is { } workClass && !Enum.IsDefined(workClass)) ||
            query.AdmittedFrom.Offset != TimeSpan.Zero || query.AdmittedBefore.Offset != TimeSpan.Zero ||
            query.AdmittedBefore <= query.AdmittedFrom || query.AdmittedBefore - query.AdmittedFrom > WorkSearchWindow.Maximum)
        {
            throw new ArgumentException("Pool search requires an exact job, an admission window of " + WorkSearchWindow.Description + " and a bounded page.", nameof(query));
        }

        var filters = query with { Cursor = null };
        if (poolSearchAccess is null || query.Job.Service != activations.Current.Manifest.Service ||
            (query.Cursor is { } cursor && (cursor.Principal != principal || cursor.Filter != filters)) ||
            !await poolSearchAccess.AllowsAsync(principal, query.Job, query.PhysicalPool, cancellationToken))
        {
            return null;
        }

        var selection = new RetainedWorkSelection(query.Job, query.PhysicalPool, null, query.AdmittedFrom,
            query.AdmittedBefore, query.Limit, query.State, query.WorkClass) { AllVersions = query.AllVersions };
        var page = await this.SearchVisibleWorkAsync(principal, selection, query.Cursor?.WorkId,
            job => poolSearchAccess!.AllowsAsync(principal, job, query.PhysicalPool, cancellationToken), cancellationToken);
        return page is null ? null : new(page.Items,
            page.NextAfterWorkId is { } workId ? new(principal, filters, workId) : null, page.WindowTooBroad);
    }
}
