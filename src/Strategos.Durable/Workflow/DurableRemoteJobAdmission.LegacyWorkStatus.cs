using System.Data;

using Bifrost.Contracts;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Strategos.Durable.Allocation;
using Strategos.Execution;

namespace Strategos.Durable.Workflow;

public static partial class DurableRemoteJobRegistration
{
    /// <summary>Enables exact retained status reads for host-authorized legacy pool aliases.</summary>
    public static IServiceCollection AddStrategosDurableLegacyWorkStatus(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddStrategosDurableRemoteJobAdmission();
        services.TryAddScoped<IRemoteLegacyWorkStatus, DurableLegacyWorkStatus>();
        return services;
    }
}

internal sealed class DurableLegacyWorkStatus(
    DurableRemoteJobAdmission admissions, IRemoteWorkflowRerunLineageAccess? lineageAccess = null) : IRemoteLegacyWorkStatus
{
    public ValueTask<LegacyWorkStatusV2?> FindLegacyWorkStatusAsync(RemoteJobPrincipal principal, JobKeyV1 job, string physicalPool,
        Guid workId, CancellationToken cancellationToken = default) =>
        admissions.FindLegacyWorkStatusAsync(principal, job, physicalPool, workId, lineageAccess, cancellationToken);
}

internal sealed partial class DurableRemoteJobAdmission
{
    internal async ValueTask<LegacyWorkStatusV2?> FindLegacyWorkStatusAsync(RemoteJobPrincipal principal, JobKeyV1 job, string physicalPool,
        Guid workId, IRemoteWorkflowRerunLineageAccess? lineageAccess, CancellationToken ct)
    {
        var visit = await this.ResolveWorkAsync(principal, job, workId, ct).ConfigureAwait(false);
        if (visit is null || visit.Route.Pool != physicalPool)
        {
            return null;
        }

        var intent = visit.Visit.Intent;
        AllocationStatusSnapshot? status;
        await using (var connection = await database.OpenConnectionAsync(ct).ConfigureAwait(false))
        await using (var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct).ConfigureAwait(false))
        {
            status = await allocator.FindStatusAsync(transaction, intent, physicalPool, ct, includeAttempts: true).ConfigureAwait(false);
        }

        if (status?.Receipt.WorkId != workId)
        {
            return null;
        }

        var lineage = visit.RerunLineage is not null && lineageAccess is not null
            ? await this.FindRerunLineageAsync(principal, job, workId, lineageAccess, ct).ConfigureAwait(false)
            : null;
        var state = status.Outcome switch
        {
            AllocationOutcomeKind.Succeeded => LegacyWorkState.Succeeded,
            AllocationOutcomeKind.Failed => LegacyWorkState.Failed,
            AllocationOutcomeKind.Cancelled => LegacyWorkState.Cancelled,
            AllocationOutcomeKind.ReviewRequired or AllocationOutcomeKind.Superseded => LegacyWorkState.NeedsReview,
            null => status.HasLiveLease ? LegacyWorkState.Running : LegacyWorkState.Pending,
            _ => throw new InvalidOperationException("The allocator returned an unknown legacy status."),
        };
        return new(workId.ToString("D"), state, status.Attempts, status.Receipt.AdmittedAt, intent.Job.Name,
            visit.Visit.CancellationRequested, status.Revision, lineage?.ParentWorkId.ToString("D"), lineage?.RootWorkId.ToString("D"));
    }
}
