using Bifrost.Postgres;
using Bifrost.Schema;

using Npgsql;

namespace Bifrost.Durable.Workflow.Recovery;

/// <summary>Stores epoch, pause and per-scope controls on a PostgreSQL cluster outside the workload lineage.</summary>
public sealed partial class PostgresRecoveryRuntimeGate : IRecoveryRuntimeGate
{
    private readonly NpgsqlDataSource control;
    private readonly NpgsqlDataSource workload;
    private readonly IRecoveryFenceAuthority authority;

    /// <summary>Binds an independent control cluster to the workload and its external revocation authority.</summary>
    public PostgresRecoveryRuntimeGate(NpgsqlDataSource control, NpgsqlDataSource workload, IRecoveryFenceAuthority authority)
    {
        ArgumentNullException.ThrowIfNull(control);
        ArgumentNullException.ThrowIfNull(workload);
        ArgumentNullException.ThrowIfNull(authority);
        this.control = control;
        this.workload = workload;
        this.authority = authority;
    }

    // Runtime mutations lock the installation before touching permits. Take the same
    // lock order during migration, and avoid taking DDL locks for a current schema.
    /// <summary>Provision an installation initialized at epoch one. Use an operator credential for this migration.</summary>
    public async Task<RecoveryEpoch> InitializeAsync(string installation, CancellationToken cancellationToken = default)
    {
        ValidateId(installation, nameof(installation));
        string workloadSystem = await this.VerifyIndependentClustersAsync(cancellationToken);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.control, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await SchemaMigrator.ApplyAsync("control", SchemaMigrator.CurrentTarget("control"), transaction, cancellationToken);

        await using (var install = new NpgsqlCommand("""
            INSERT INTO bifrost_recovery_control.installation VALUES ($1, $2, 1, 0) ON CONFLICT DO NOTHING
            """, connection, transaction))
        {
            PgParamBuilder.For(install.Parameters)
                .Text(installation)
                .Text(workloadSystem);
            await install.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var check = new NpgsqlCommand("""
            SELECT epoch FROM bifrost_recovery_control.installation WHERE installation = $1 AND workload_system = $2
            """, connection, transaction);
        PgParamBuilder.For(check.Parameters)
            .Text(installation)
            .Text(workloadSystem);
        var epoch = await check.ExecuteScalarAsync(cancellationToken) as long?;
        if (epoch is null)
        {
            throw new RecoveryGateException("The recovery installation belongs to a different workload cluster.");
        }

        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
        return new(installation, epoch.Value);
    }

    /// <summary>Verify an issued host epoch against the independent cluster without performing migrations.</summary>
    public async Task VerifyHostAsync(RecoveryEpoch epoch, CancellationToken cancellationToken = default)
    {
        ValidateEpoch(epoch);
        string workloadSystem = await this.VerifyIndependentClustersAsync(cancellationToken);
        await using var command = this.control.CreateCommand("""
            SELECT EXISTS (SELECT 1 FROM bifrost_recovery_control.installation
                WHERE installation = $1 AND epoch = $2 AND workload_system = $3 AND phase IN (0,2))
            """);
        EpochParameters(command, epoch);
        PgParamBuilder.For(command.Parameters).Text(workloadSystem);
        if (await command.ExecuteScalarAsync(cancellationToken) is not true)
        {
            throw new RecoveryGateException("The host did not establish a current usable recovery epoch.");
        }
    }

    /// <inheritdoc />
    public ValueTask<IRecoveryMutationPermit> EnterAsync(RecoveryEpoch epoch, RecoveryScope? scope, RecoveryMutation mutation,
        Guid operationId, CancellationToken cancellationToken = default) =>
        this.EnterCoreAsync(epoch, scope, mutation, operationId, workloadReceipt: false, cancellationToken);

    internal ValueTask<IRecoveryMutationPermit> EnterWorkloadAsync(RecoveryEpoch epoch, RecoveryScope? scope,
        RecoveryMutation mutation, Guid operationId, CancellationToken cancellationToken) =>
        this.EnterCoreAsync(epoch, scope, mutation, operationId, workloadReceipt: mutation != RecoveryMutation.Ingress, cancellationToken);

    private async ValueTask<IRecoveryMutationPermit> EnterCoreAsync(RecoveryEpoch epoch, RecoveryScope? scope,
        RecoveryMutation mutation, Guid operationId, bool workloadReceipt, CancellationToken cancellationToken)
    {
        ValidateEpoch(epoch);
        if (scope is not null)
        {
            ValidateScope(scope);
        }

        ArgumentOutOfRangeException.ThrowIfEqual(operationId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfLessThan((int)mutation, 0);
        ArgumentOutOfRangeException.ThrowIfGreaterThan((int)mutation, (int)RecoveryMutation.Callback);
        Guid id = Guid.NewGuid();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.control, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        var phase = await LockEpochAsync(connection, transaction, epoch, exclusive: false, cancellationToken);
        if (phase == RecoveryRuntimePhase.Paused || (phase == RecoveryRuntimePhase.Recovering && scope is null))
        {
            throw new RecoveryGateException("The recovery gate is paused or requires an exact recovery scope.");
        }

        if (phase == RecoveryRuntimePhase.Recovering && scope is not null &&
            !await ScopeIsClearedAsync(connection, transaction, epoch, scope, cancellationToken))
        {
            throw new RecoveryGateException("This scope remains quarantined.", scopeQuarantined: true);
        }

        await using var insert = new NpgsqlCommand("""
            INSERT INTO bifrost_recovery_control.permit (id, installation, epoch, tenant, scope, operation_id, mutation, workload_receipt)
            VALUES ($3, $1, $2, $4, $5, $6, $7, $8)
            """, connection, transaction);
        EpochParameters(insert, epoch);
        PgParamBuilder.For(insert.Parameters)
            .Uuid(id)
            .Text(scope?.Tenant)
            .Text(scope?.Scope)
            .Uuid(operationId)
            .SmallInt((short)mutation)
            .Bool(workloadReceipt);
        await insert.ExecuteNonQueryAsync(cancellationToken);
        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
        return new MutationPermit(this, epoch, id, scope, mutation, operationId, workloadReceipt);
    }

    /// <summary>Refuse new permits while preserving already-started operations and uncertainty.</summary>
    public async Task<RecoveryRuntimeStatus> PauseClaimsAsync(RecoveryEpoch epoch, CancellationToken cancellationToken = default)
    {
        ValidateEpoch(epoch);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.control, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await LockEpochAsync(connection, transaction, epoch, exclusive: true, cancellationToken);
        await using var update = new NpgsqlCommand("""
            UPDATE bifrost_recovery_control.installation SET phase = 1 WHERE installation = $1 AND epoch = $2
            """, connection, transaction);
        EpochParameters(update, epoch);
        await update.ExecuteNonQueryAsync(cancellationToken);
        var status = await ReadStatusAsync(connection, transaction, epoch, RecoveryRuntimePhase.Paused, cancellationToken);
        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
        return status;
    }

    /// <summary>Read the current write disposition independently of workload database state.</summary>
    public async Task<RecoveryRuntimeStatus> ReadStatusAsync(RecoveryEpoch epoch, CancellationToken cancellationToken = default)
    {
        ValidateEpoch(epoch);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.control, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        var phase = await LockEpochAsync(connection, transaction, epoch, exclusive: false, cancellationToken);
        return await ReadStatusAsync(connection, transaction, epoch, phase, cancellationToken);
    }

    /// <summary>Fence an old epoch after its credentials and sessions were independently revoked.</summary>
    public async Task<RecoveryEpoch> FenceAsync(RecoveryFenceEvidence evidence, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(evidence);
        ValidateEpoch(evidence.Epoch);
        ValidateId(evidence.EvidenceId, nameof(evidence));
        ValidateId(evidence.RestorePointId, nameof(evidence));
        if (evidence.RestorePoint.Offset != TimeSpan.Zero)
        {
            throw new RecoveryGateException("The independent restore cutoff must be in UTC.");
        }

        if (!await this.authority.VerifyRevocationAsync(evidence, cancellationToken))
        {
            throw new RecoveryGateException("Former writer revocation was not independently verified.");
        }

        var prior = evidence.Epoch;
        var next = new RecoveryEpoch(prior.Installation, checked(prior.Value + 1));
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.control, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using (var locked = new NpgsqlCommand("""
            SELECT epoch, phase FROM bifrost_recovery_control.installation WHERE installation = $1 FOR UPDATE
            """, connection, transaction))
        {
            PgParamBuilder.For(locked.Parameters).Text(prior.Installation);
            await using var reader = await locked.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                throw new RecoveryGateException("The recovery installation is unknown.");
            }

            long current = reader.GetInt64(0);
            if (current == next.Value)
            {
                await reader.DisposeAsync();
                await using var existing = new NpgsqlCommand("""
                    SELECT EXISTS (SELECT 1 FROM bifrost_recovery_control.fence WHERE installation = $1 AND epoch = $2
                        AND evidence_id = $3 AND restore_point_id = $4 AND restored_through = $5)
                    """, connection, transaction);
                EpochParameters(existing, prior);
                PgParamBuilder.For(existing.Parameters)
                    .Text(evidence.EvidenceId)
                    .Text(evidence.RestorePointId)
                    .TimestampTz(evidence.RestorePoint);
                if (await existing.ExecuteScalarAsync(cancellationToken) is true)
                {
                    return next;
                }
            }
            else if (current == prior.Value && reader.GetInt16(1) == (short)RecoveryRuntimePhase.Paused)
            {
                await reader.DisposeAsync();
                await AdvanceFenceAsync(connection, transaction, prior, next, evidence, cancellationToken);
                await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
                return next;
            }
        }

        throw new RecoveryGateException("The recovery fence did not match a paused epoch or the original fence receipt.");
    }

    private static async Task AdvanceFenceAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, RecoveryEpoch prior,
        RecoveryEpoch next, RecoveryFenceEvidence evidence, CancellationToken cancellationToken)
    {
        await using var update = new NpgsqlCommand("""
            WITH recorded AS (
                INSERT INTO bifrost_recovery_control.fence (installation, epoch, evidence_id, restore_point_id, restored_through)
                VALUES ($1, $2, $3, $5, $6)
            ), stranded AS (
                UPDATE bifrost_recovery_control.permit SET disposition = 3, resolved_at = clock_timestamp()
                WHERE installation = $1 AND epoch = $2 AND disposition = 0
            )
            UPDATE bifrost_recovery_control.installation SET epoch = $4, phase = 2 WHERE installation = $1 AND epoch = $2
            """, connection, transaction);
        EpochParameters(update, prior);
        PgParamBuilder.For(update.Parameters)
            .Text(evidence.EvidenceId)
            .BigInt(next.Value)
            .Text(evidence.RestorePointId)
            .TimestampTz(evidence.RestorePoint);
        await update.ExecuteNonQueryAsync(cancellationToken);
    }
}
