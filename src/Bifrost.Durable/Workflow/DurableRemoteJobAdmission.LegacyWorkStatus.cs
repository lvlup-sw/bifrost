using System.Data;

using Bifrost.Contracts;

using Marten.Services;

using Npgsql;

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
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(job);
        if (workId == Guid.Empty || job.Service != activations.Current.Manifest.Service)
        {
            return null;
        }

        await using var connection = await database.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var transaction = await BeginLegacyWorkReadAsync(connection, ct).ConfigureAwait(false);

        await using var session = documents.LightweightSession(SessionOptions.ForTransaction(transaction, shouldAutoCommit: false));
        var retained = await this.ReadLineageVisitAsync(transaction, session, principal, job, workId, ct).ConfigureAwait(false);
        if (retained is null || retained.Document.Route.Pool != physicalPool)
        {
            return null;
        }

        var visit = retained.Document.Visit;
        var intent = visit.Intent;
        var status = await allocator.FindStatusAsync(transaction, intent, physicalPool, ct, includeAttempts: true).ConfigureAwait(false);
        if (status?.Receipt != retained.Receipt)
        {
            return null;
        }

        var lineage = lineageAccess is not null
            ? await this.ReadRerunLineageAsync(transaction, session, principal, job, retained, lineageAccess, ct).ConfigureAwait(false)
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
            visit.CancellationRequested, status.Revision, lineage?.ParentWorkId.ToString("D"), lineage?.RootWorkId.ToString("D"));
    }

    private static async ValueTask<NpgsqlTransaction> BeginLegacyWorkReadAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var transaction = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, ct).ConfigureAwait(false);
        try
        {
            await using var command = new NpgsqlCommand("SET TRANSACTION READ ONLY", connection, transaction);
            await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            return transaction;
        }
        catch
        {
            await transaction.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }
}
