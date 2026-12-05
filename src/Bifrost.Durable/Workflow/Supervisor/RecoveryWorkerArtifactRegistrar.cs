using System.Globalization;

using Microsoft.Extensions.DependencyInjection;
using Npgsql;

using Strategos.Durable.Workflow.Recovery;
using Strategos.Execution.Continuation;

namespace Strategos.Durable.Workflow.Supervisor;

/// <summary>The independently retained object version and its minimum object and key retention.</summary>
public sealed record WorkerRecoveryArtifact(RecoveryReference Reference, DateTimeOffset RetainUntil);

/// <summary>Trusted off-site storage and key authority for a worker's exact candidate object version.</summary>
public interface IWorkerRecoveryArtifactSource
{
    /// <summary>Returns the retained version, recoverable key and retention, or null if they cannot be verified.</summary>
    ValueTask<WorkerRecoveryArtifact?> FindAsync(IsolatedWorkerRequest request, WorkerResultArtifact artifact,
        CancellationToken cancellationToken);
}

/// <summary>Registers an exact supervised result in an independent catalog before a workload references it.</summary>
public sealed class RecoveryWorkerArtifactRegistrar(
    NpgsqlDataSource workload, PostgresRecoveryCatalog catalog, IWorkerRecoveryArtifactSource source)
{
    private readonly NpgsqlDataSource workload = workload ?? throw new ArgumentNullException(nameof(workload));
    private readonly PostgresRecoveryCatalog catalog = catalog ?? throw new ArgumentNullException(nameof(catalog));
    private readonly IWorkerRecoveryArtifactSource source = source ?? throw new ArgumentNullException(nameof(source));

    /// <summary>Verifies the actual workload writer and the pre-provisioned independent catalog.</summary>
    public async Task VerifyAsync(CancellationToken cancellationToken = default)
    {
        var position = await this.ReadWorkloadPositionAsync(cancellationToken).ConfigureAwait(false);
        await this.catalog.VerifyIndependentAsync(position, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Verifies object metadata and bytes before returning the committed independent receipt.</summary>
    public async Task<RecoveryArtifactRegistrationResult> RegisterAsync(IsolatedWorkerRequest request, WorkerResultArtifact artifact,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(artifact);
        var metadata = await this.source.FindAsync(request, artifact, cancellationToken).ConfigureAwait(false);
        if (metadata?.Reference is not { } reference)
        {
            return new(null, new("worker-artifact-retention-unavailable", request.Address.Tenant, RecoveryReferenceKind.Object));
        }

        if (!Matches(request.Address, artifact, reference))
        {
            return new(null, new("worker-artifact-retention-mismatch", request.Address.Tenant, RecoveryReferenceKind.Object));
        }

        var position = await this.ReadWorkloadPositionAsync(cancellationToken).ConfigureAwait(false);
        return await this.catalog.RegisterArtifactAsync(position, reference, metadata.RetainUntil, cancellationToken).ConfigureAwait(false);
    }

    internal async Task<bool> IsRegistrationCurrentAsync(RecoveryArtifactRegistration registration, bool recentlyVerified,
        CancellationToken cancellationToken)
    {
        var position = await this.ReadWorkloadPositionAsync(cancellationToken).ConfigureAwait(false);
        return await this.catalog.VerifySavedArtifactAsync(position, registration, recentlyVerified, cancellationToken).ConfigureAwait(false);
    }

    internal static bool Matches(DispatchAddress address, WorkerResultArtifact artifact, RecoveryReference reference) =>
        reference.Kind == RecoveryReferenceKind.Object && reference.Scope == address.Tenant &&
        reference.Location == artifact.Reference.Location && reference.Version == artifact.ObjectVersion &&
        reference.Size == artifact.Reference.Length && reference.Sha256 == artifact.Reference.Sha256 &&
        !string.IsNullOrWhiteSpace(reference.KeyVersion);

    private async Task<RecoveryPosition> ReadWorkloadPositionAsync(CancellationToken cancellationToken)
    {
        await using var command = this.workload.CreateCommand("""
            WITH position AS MATERIALIZED (
                SELECT pg_catalog.pg_current_wal_insert_lsn() AS lsn
                WHERE NOT pg_catalog.pg_is_in_recovery() AND current_setting('transaction_read_only') = 'off'
            )
            SELECT (pg_catalog.pg_control_system()).system_identifier::text,
                   left(pg_catalog.pg_walfile_name(lsn), 8), lsn::text FROM position
            """);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false) ||
            !uint.TryParse(reader.GetString(1), NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture, out var timeline))
        {
            throw new RecoveryGateException("Worker artifact registration requires the current writable workflow database.");
        }

        return new(reader.GetString(0), timeline, reader.GetString(2));
    }
}

/// <summary>Registers the independent artifact recovery authority for a supervised workflow host.</summary>
public static class RecoveryWorkerArtifactRegistration
{
    /// <summary>Uses the host's own workflow database and the separately provisioned recovery catalog.</summary>
    public static IServiceCollection AddStrategosRecoveryWorkerArtifacts(this IServiceCollection services,
        PostgresRecoveryCatalog catalog, IWorkerRecoveryArtifactSource source)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(catalog);
        ArgumentNullException.ThrowIfNull(source);
        if (services.Any(service => service.ServiceType == typeof(RecoveryWorkerArtifactRegistrar)))
        {
            throw new InvalidOperationException("A supervisor host can have only one independent artifact registrar.");
        }

        return services.AddSingleton(provider => new RecoveryWorkerArtifactRegistrar(
            DurableWorkflowRegistration.DataSource(provider), catalog, source));
    }
}
