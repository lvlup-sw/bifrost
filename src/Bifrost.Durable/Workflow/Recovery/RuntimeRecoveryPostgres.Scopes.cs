using System.Data;
using System.Text.Json;
using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Recovery;

/// <inheritdoc cref="PostgresRecoveryRuntimeGate"/>
public sealed partial class PostgresRecoveryRuntimeGate
{
    /// <summary>Enumerate unresolved mutations published outside the restored workload database.</summary>
    public async Task<IReadOnlyList<RecoveryUnsettledMutation>> ReadUnsettledScopeAsync(RecoveryEpoch epoch, RecoveryScope scope,
        CancellationToken cancellationToken = default)
    {
        ValidateEpoch(epoch);
        ArgumentNullException.ThrowIfNull(scope);
        ValidateScope(scope);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.control, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await LockEpochAsync(connection, transaction, epoch, exclusive: false, cancellationToken);
        await using var query = new NpgsqlCommand("""
            SELECT epoch, id, operation_id, mutation, started_at FROM bifrost_recovery_control.permit
            WHERE installation = $1 AND epoch <= $2 AND tenant = $3 AND scope = $4 AND disposition IN (0,3)
            ORDER BY started_at, id
            """, connection, transaction);
        ScopeParameters(query, epoch, scope);
        var unsettled = new List<RecoveryUnsettledMutation>();
        await using var reader = await query.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var pg = PgRowReader.Over(reader);
            unsettled.Add(new(
                new RecoveryEpoch(epoch.Installation, pg.Int64(0)),
                pg.Guid(1),
                pg.Guid(2),
                (RecoveryMutation)pg.Int16(3),
                pg.DateTimeOffset(4)));
        }

        return unsettled;
    }

    /// <summary>Enumerate the acknowledged and uncertain pre-fence permits for an exact recovery scope.</summary>
    /// <remarks>Uses the restore cutoff persisted by the independent fence. Unscoped permits are included in every affected scope.</remarks>
    public async Task<IReadOnlyList<RecoveryRewindPermit>> ReadScopeRewindPermitsAsync(RecoveryEpoch epoch, RecoveryScope scope,
        CancellationToken cancellationToken = default)
    {
        ValidateEpoch(epoch);
        ArgumentNullException.ThrowIfNull(scope);
        ValidateScope(scope);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.control, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        if (await LockEpochAsync(connection, transaction, epoch, exclusive: false, cancellationToken)
            != RecoveryRuntimePhase.Recovering)
        {
            throw new RecoveryGateException("Rewind permit enumeration requires an externally fenced recovery epoch.");
        }

        return await ReadRewindPermitsAsync(transaction, epoch, scope, cancellationToken);
    }

    internal async Task<RecordedRecoveryFence> ReadScopeFenceAsync(RecoveryEpoch epoch, RecoveryScope scope,
        CancellationToken cancellationToken)
    {
        ValidateEpoch(epoch);
        ArgumentNullException.ThrowIfNull(scope);
        ValidateScope(scope);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.control, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        if (await LockEpochAsync(connection, transaction, epoch, exclusive: false, cancellationToken)
            != RecoveryRuntimePhase.Recovering)
        {
            throw new RecoveryGateException("Scope evidence requires an externally fenced recovery epoch.");
        }

        await using var command = new NpgsqlCommand("""
            SELECT evidence_id, restore_point_id, restored_through, fenced_at
            FROM bifrost_recovery_control.fence WHERE installation = $1 AND epoch = $2 - 1
            """, connection, transaction);
        EpochParameters(command, epoch);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            throw new RecoveryGateException("The independent scope fence was not recorded.");
        }

        var pg = PgRowReader.Over(reader);
        return new(pg.String(0), pg.String(1), pg.DateTimeOffset(2), pg.DateTimeOffset(3));
    }

    private static async Task<IReadOnlyList<RecoveryRewindPermit>> ReadRewindPermitsAsync(
        NpgsqlTransaction transaction, RecoveryEpoch epoch, RecoveryScope scope, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("""
            SELECT p.epoch, p.id, p.operation_id, p.tenant, p.scope, p.mutation,
                   p.disposition = 1, p.mutation = 0 OR p.workload_receipt, p.started_at
            FROM bifrost_recovery_control.permit p
            JOIN bifrost_recovery_control.fence f ON f.installation = p.installation AND f.epoch = $2 - 1
            WHERE p.installation = $1 AND p.epoch < $2 AND p.disposition IN (0,1,3)
              AND (p.tenant IS NULL OR (p.tenant = $3 AND p.scope = $4))
              AND (p.disposition IN (0,3) OR p.started_at >= f.restored_through OR p.resolved_at >= f.restored_through)
            ORDER BY p.started_at, p.id
            """, transaction.Connection, transaction);
        ScopeParameters(command, epoch, scope);
        var permits = new List<RecoveryRewindPermit>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var pg = PgRowReader.Over(reader);
            var recordedScope = pg.IsNull(3)
                ? null
                : new RecoveryScope(pg.String(3), pg.String(4));
            permits.Add(new(
                new(epoch.Installation, pg.Int64(0)),
                pg.Guid(1),
                pg.Guid(2),
                recordedScope,
                (RecoveryMutation)pg.Int16(5),
                pg.Boolean(6),
                pg.Boolean(7),
                pg.DateTimeOffset(8)));
        }

        return permits;
    }

    // Pause new permits for this comparison. A previously cleared scope must also be idle
    // before comparing its local state to an independently observed boundary.
    /// <summary>Record reconciliation or quarantine for one exact scope in a recovering installation.</summary>
    public async Task<RecoveryScopeReconciliation> ReconcileScopeAsync(RecoveryEpoch epoch, RecoveryScope scope,
        IRecoveryReconciliationAuthority reconciliation, CancellationToken cancellationToken = default)
    {
        ValidateEpoch(epoch);
        ArgumentNullException.ThrowIfNull(scope);
        ValidateScope(scope);
        ArgumentNullException.ThrowIfNull(reconciliation);
        var evidence = await reconciliation.ReadScopeAsync(epoch, scope, cancellationToken);
        ValidateId(evidence.EvidenceId, nameof(reconciliation));
        if (evidence.Epoch != epoch || evidence.Scope != scope)
        {
            throw new RecoveryGateException("The independent evidence belongs to another epoch or scope.");
        }

        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.control, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        if (await LockEpochAsync(connection, transaction, epoch, exclusive: true, cancellationToken)
            != RecoveryRuntimePhase.Recovering)
        {
            throw new RecoveryGateException("Scope reconciliation requires an externally fenced recovery epoch.");
        }

        await using (var active = new NpgsqlCommand("""
            SELECT EXISTS (SELECT 1 FROM bifrost_recovery_control.permit
                WHERE installation = $1 AND epoch = $2 AND disposition = 0
                  AND (tenant IS NULL OR (tenant = $3 AND scope = $4)))
            """, connection, transaction))
        {
            ScopeParameters(active, epoch, scope);
            if (await active.ExecuteScalarAsync(cancellationToken) is true)
            {
                throw new RecoveryGateException("The recovery scope has an in-flight mutation.");
            }
        }

        var reachesFence = await VerifyEvidenceCutoffAsync(transaction, evidence, cancellationToken);
        await using var restoredScope = await WorkflowConnectionScope.OpenAsync(this.workload, cancellationToken);
        await using var snapshot = await restoredScope.Connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);
        var permits = await ReadRewindPermitsAsync(transaction, epoch, scope, cancellationToken);
        var mutations = await RestoredMutationCensus.CompareAsync(snapshot, evidence, permits, cancellationToken);
        var effects = await RestoredEffectCensus.CompareAsync(transaction, snapshot, mutations.Evidence, cancellationToken);
        evidence = effects.Evidence;
        var reasons = RuntimeRewindReconciliation.Assess(evidence).ToList();
        reasons.AddRange(mutations.Reasons);
        reasons.AddRange(effects.Reasons);

        if (!reachesFence)
        {
            reasons.Add("The evidence does not reach the independent fence cutoff.");
        }

        string report = JsonSerializer.Serialize(
            evidence, DurableDefaultJsonContext.Default.RecoveryScopeEvidence);
        await using (var observe = new NpgsqlCommand("""
            INSERT INTO bifrost_recovery_control.scope_observation (installation, epoch, tenant, scope, evidence_id, report)
                VALUES ($1, $2, $3, $4, $5, $6)
            ON CONFLICT (installation, epoch, tenant, scope, evidence_id) DO UPDATE
                SET report = excluded.report WHERE scope_observation.report = excluded.report
            RETURNING 1
            """, connection, transaction))
        {
            EvidenceParameters(observe, epoch, scope, evidence.EvidenceId, report);
            if (await observe.ExecuteScalarAsync(cancellationToken) is not 1)
            {
                throw new RecoveryGateException("The scope evidence identifier has conflicting observations.");
            }
        }

        if (reasons.Count == 0)
        {
            await ResolveReconciledPermitsAsync(connection, transaction, epoch, scope, evidence, cancellationToken);
            await using var unsettled = new NpgsqlCommand("""
                SELECT EXISTS (SELECT 1 FROM bifrost_recovery_control.permit
                    WHERE installation = $1 AND epoch < $2 AND tenant = $3 AND scope = $4 AND disposition IN (0,3))
                """, connection, transaction);
            ScopeParameters(unsettled, epoch, scope);
            if (await unsettled.ExecuteScalarAsync(cancellationToken) is true)
            {
                reasons.Add("An independently recorded pre-fence mutation remains uncertain.");
            }
        }

        var result = new RecoveryScopeReconciliation(scope, evidence.EvidenceId, reasons.Count == 0, reasons);
        await using var save = new NpgsqlCommand("""
            INSERT INTO bifrost_recovery_control.scope (installation, epoch, tenant, scope, evidence_id, report, cleared, observed_through)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            ON CONFLICT (installation, epoch, tenant, scope) DO UPDATE SET
                evidence_id = excluded.evidence_id, report = excluded.report, cleared = excluded.cleared,
                observed_through = excluded.observed_through
            WHERE scope.observed_through < excluded.observed_through
                OR (scope.observed_through = excluded.observed_through AND scope.evidence_id = excluded.evidence_id)
            RETURNING 1
            """, connection, transaction);
        EvidenceParameters(
            save,
            epoch,
            scope,
            evidence.EvidenceId,
            JsonSerializer.Serialize(result, DurableDefaultJsonContext.Default.RecoveryScopeReconciliation));
        PgParamBuilder.For(save.Parameters)
            .Bool(result.Cleared)
            .TimestampTz(evidence.ObservedThrough.ToUniversalTime());
        if (await save.ExecuteScalarAsync(cancellationToken) is not 1)
        {
            throw new RecoveryGateException("Scope reconciliation cannot replace a newer or conflicting observation.");
        }

        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
        return result;
    }

    private static async Task<bool> VerifyEvidenceCutoffAsync(NpgsqlTransaction transaction,
        RecoveryScopeEvidence evidence, CancellationToken cancellationToken)
    {
        await using var cutoff = new NpgsqlCommand("""
            SELECT $3 >= fenced_at, $3 <= clock_timestamp() AND $4 = restore_point_id AND $5 = restored_through
            FROM bifrost_recovery_control.fence WHERE installation = $1 AND epoch = $2 - 1
            """, transaction.Connection, transaction);
        EpochParameters(cutoff, evidence.Epoch);
        PgParamBuilder.For(cutoff.Parameters)
            .TimestampTz(evidence.ObservedThrough.ToUniversalTime())
            .Text(evidence.RestorePointId)
            .TimestampTz(evidence.RestorePoint.ToUniversalTime());
        await using var reader = await cutoff.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken) || !reader.GetBoolean(1))
        {
            throw new RecoveryGateException("The evidence cutoff was not recorded by the independent fence clock.");
        }

        return reader.GetBoolean(0);
    }

    private static async Task ResolveReconciledPermitsAsync(NpgsqlConnection connection, NpgsqlTransaction transaction,
        RecoveryEpoch epoch, RecoveryScope scope, RecoveryScopeEvidence evidence, CancellationToken cancellationToken)
    {
        var proofs = evidence.Mutations.Where(value => value.PermitId.HasValue).ToArray();
        if (proofs.Length == 0)
        {
            return;
        }

        using var permitIds = PooledUnnestColumn<Guid>.Rent(proofs.Length);
        using var operationIds = PooledUnnestColumn<Guid>.Rent(proofs.Length);
        using var mutations = PooledUnnestColumn<short>.Rent(proofs.Length);
        using var dispositions = PooledUnnestColumn<short>.Rent(proofs.Length);
        for (int i = 0; i < proofs.Length; i++)
        {
            var value = proofs[i];
            permitIds[i] = value.PermitId!.Value;
            operationIds[i] = value.OperationId;
            mutations[i] = (short)value.Mutation!.Value;
            dispositions[i] = (short)(value.Disposition == RecoveryEvidenceDisposition.Applied ? 1 : 2);
        }

        await using var resolve = new NpgsqlCommand("""
            UPDATE bifrost_recovery_control.permit AS p
            SET disposition = checked_evidence.disposition, resolved_at = clock_timestamp()
            FROM unnest($5::uuid[], $6::uuid[], $7::smallint[], $8::smallint[])
                AS checked_evidence(permit_id, operation_id, mutation, disposition)
            WHERE p.installation = $1 AND p.epoch < $2 AND p.tenant = $3 AND p.scope = $4
                AND p.id = checked_evidence.permit_id AND p.operation_id = checked_evidence.operation_id
                AND p.mutation = checked_evidence.mutation AND p.disposition = 3 AND p.started_at <= $9
            """, connection, transaction);
        ScopeParameters(resolve, epoch, scope);
        PgParamBuilder.For(resolve.Parameters)
            .Array(NpgsqlDbType.Uuid, permitIds)
            .Array(NpgsqlDbType.Uuid, operationIds)
            .Array(NpgsqlDbType.Smallint, mutations)
            .Array(NpgsqlDbType.Smallint, dispositions)
            .TimestampTz(evidence.ObservedThrough);
        await resolve.ExecuteNonQueryAsync(cancellationToken);
    }

    private static void EvidenceParameters(NpgsqlCommand command, RecoveryEpoch epoch, RecoveryScope scope, string id, string report)
    {
        ScopeParameters(command, epoch, scope);
        PgParamBuilder.For(command.Parameters)
            .Text(id)
            .Jsonb(report);
    }
}

internal sealed record RecordedRecoveryFence(string EvidenceId, string RestorePointId, DateTimeOffset RestoredThrough, DateTimeOffset FencedAt);
