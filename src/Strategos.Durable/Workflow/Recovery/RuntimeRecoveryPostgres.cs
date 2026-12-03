using Npgsql;
using NpgsqlTypes;

namespace Strategos.Durable.Workflow.Recovery;

/// <summary>Stores epoch, pause and per-scope controls on a PostgreSQL cluster outside the workload lineage.</summary>
public sealed partial class PostgresRecoveryRuntimeGate : IRecoveryRuntimeGate
{
    private const string Schema = """
        CREATE SCHEMA IF NOT EXISTS strategos_recovery_control;
        CREATE TABLE IF NOT EXISTS strategos_recovery_control.installation (
            installation text PRIMARY KEY,
            workload_system text NOT NULL,
            epoch bigint NOT NULL CHECK (epoch > 0),
            phase smallint NOT NULL CHECK (phase BETWEEN 0 AND 2)
        );
        LOCK TABLE strategos_recovery_control.installation IN EXCLUSIVE MODE;
        CREATE TABLE IF NOT EXISTS strategos_recovery_control.fence (
            installation text NOT NULL REFERENCES strategos_recovery_control.installation,
            epoch bigint NOT NULL,
            evidence_id text NOT NULL,
            restore_point_id text NOT NULL,
            restored_through timestamptz NOT NULL,
            fenced_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (installation, epoch),
            UNIQUE (installation, evidence_id)
        );
        CREATE TABLE IF NOT EXISTS strategos_recovery_control.scope (
            installation text NOT NULL REFERENCES strategos_recovery_control.installation,
            epoch bigint NOT NULL,
            tenant text NOT NULL,
            scope text NOT NULL,
            evidence_id text NOT NULL,
            report jsonb NOT NULL,
            cleared boolean NOT NULL,
            observed_through timestamptz NOT NULL,
            PRIMARY KEY (installation, epoch, tenant, scope)
        );
        CREATE TABLE IF NOT EXISTS strategos_recovery_control.scope_observation (
            installation text NOT NULL REFERENCES strategos_recovery_control.installation,
            epoch bigint NOT NULL,
            tenant text NOT NULL,
            scope text NOT NULL,
            evidence_id text NOT NULL,
            report jsonb NOT NULL,
            PRIMARY KEY (installation, epoch, tenant, scope, evidence_id)
        );
        CREATE TABLE IF NOT EXISTS strategos_recovery_control.permit (
            id uuid PRIMARY KEY,
            installation text NOT NULL REFERENCES strategos_recovery_control.installation,
            epoch bigint NOT NULL,
            tenant text,
            scope text,
            operation_id uuid NOT NULL,
            mutation smallint NOT NULL CHECK (mutation BETWEEN 0 AND 4),
            disposition smallint NOT NULL DEFAULT 0 CHECK (disposition BETWEEN 0 AND 3),
            started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            resolved_at timestamptz,
            CHECK ((tenant IS NULL) = (scope IS NULL))
        );
        CREATE INDEX IF NOT EXISTS ix_strategos_recovery_unsettled
            ON strategos_recovery_control.permit (installation, epoch, disposition)
            WHERE disposition IN (0,3);
        CREATE INDEX IF NOT EXISTS ix_strategos_recovery_ingress
            ON strategos_recovery_control.permit (installation, tenant, scope, epoch)
            WHERE mutation = 0 AND disposition IN (0,1,3);
        ALTER TABLE strategos_recovery_control.permit
            ADD COLUMN IF NOT EXISTS workload_receipt boolean NOT NULL DEFAULT false;
        CREATE INDEX IF NOT EXISTS ix_strategos_recovery_workload
            ON strategos_recovery_control.permit (installation, tenant, scope, epoch)
            WHERE mutation IN (1,2) AND disposition IN (0,1,3);
        CREATE TABLE IF NOT EXISTS strategos_recovery_control.effect_send (
            installation text NOT NULL REFERENCES strategos_recovery_control.installation,
            epoch bigint NOT NULL,
            tenant text NOT NULL,
            scope text NOT NULL,
            effect_id uuid NOT NULL,
            operation_id uuid NOT NULL,
            work_id uuid NOT NULL,
            destination text NOT NULL,
            payload_digest text NOT NULL,
            first_send_at timestamptz NOT NULL,
            replay_until timestamptz NOT NULL,
            send_revision bigint NOT NULL CHECK (send_revision > 0),
            recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (installation, effect_id, send_revision)
        );
        CREATE INDEX IF NOT EXISTS ix_strategos_recovery_effect_send_scope
            ON strategos_recovery_control.effect_send (installation, tenant, scope, epoch);
        """;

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

    /// <summary>Provision an installation initialized at epoch one. Use an operator credential for this migration.</summary>
    public async Task<RecoveryEpoch> InitializeAsync(string installation, CancellationToken cancellationToken = default)
    {
        ValidateId(installation, nameof(installation));
        string workloadSystem = await this.VerifyIndependentClustersAsync(cancellationToken).ConfigureAwait(false);
        await using var connection = await this.control.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        await using (var schemaLock = new NpgsqlCommand(
            "SELECT pg_advisory_xact_lock(hashtextextended('strategos_recovery_control.schema', 0))", connection, transaction))
        {
            await schemaLock.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await using (var current = new NpgsqlCommand("""
            SELECT EXISTS (
                SELECT 1 FROM pg_catalog.pg_attribute
                WHERE attrelid = to_regclass('strategos_recovery_control.permit')
                  AND attname = 'workload_receipt' AND NOT attisdropped
            )
            """, connection, transaction))
        {
            if (await current.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not true)
            {
                // Runtime mutations lock the installation before touching permits. Take the same
                // lock order during migration, and avoid taking DDL locks for a current schema.
                await using var migration = new NpgsqlCommand(Schema, connection, transaction);
                await migration.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        await using (var install = new NpgsqlCommand("""
            INSERT INTO strategos_recovery_control.installation VALUES ($1, $2, 1, 0) ON CONFLICT DO NOTHING
            """, connection, transaction))
        {
            install.Parameters.AddWithValue(installation);
            install.Parameters.AddWithValue(workloadSystem);
            await install.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await using var check = new NpgsqlCommand("""
            SELECT epoch FROM strategos_recovery_control.installation WHERE installation = $1 AND workload_system = $2
            """, connection, transaction);
        check.Parameters.AddWithValue(installation);
        check.Parameters.AddWithValue(workloadSystem);
        var epoch = await check.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) as long?;
        if (epoch is null)
        {
            throw new RecoveryGateException("The recovery installation belongs to a different workload cluster.");
        }

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return new(installation, epoch.Value);
    }

    /// <summary>Verify an issued host epoch against the independent cluster without performing migrations.</summary>
    public async Task VerifyHostAsync(RecoveryEpoch epoch, CancellationToken cancellationToken = default)
    {
        ValidateEpoch(epoch);
        string workloadSystem = await this.VerifyIndependentClustersAsync(cancellationToken).ConfigureAwait(false);
        await using var command = this.control.CreateCommand("""
            SELECT EXISTS (SELECT 1 FROM strategos_recovery_control.installation
                WHERE installation = $1 AND epoch = $2 AND workload_system = $3 AND phase IN (0,2))
            """);
        EpochParameters(command, epoch);
        command.Parameters.AddWithValue(workloadSystem);
        if (await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not true)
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
        await using var connection = await this.control.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        var phase = await LockEpochAsync(connection, transaction, epoch, exclusive: false, cancellationToken).ConfigureAwait(false);
        if (phase == RecoveryRuntimePhase.Paused || (phase == RecoveryRuntimePhase.Recovering && scope is null))
        {
            throw new RecoveryGateException("The recovery gate is paused or requires an exact recovery scope.");
        }

        if (phase == RecoveryRuntimePhase.Recovering && scope is not null &&
            !await ScopeIsClearedAsync(connection, transaction, epoch, scope, cancellationToken).ConfigureAwait(false))
        {
            throw new RecoveryGateException("This scope remains quarantined.", scopeQuarantined: true);
        }

        await using var insert = new NpgsqlCommand("""
            INSERT INTO strategos_recovery_control.permit (id, installation, epoch, tenant, scope, operation_id, mutation, workload_receipt)
            VALUES ($3, $1, $2, $4, $5, $6, $7, $8)
            """, connection, transaction);
        EpochParameters(insert, epoch);
        insert.Parameters.AddWithValue(id);
        insert.Parameters.AddWithValue(NpgsqlDbType.Text, (object?)scope?.Tenant ?? DBNull.Value);
        insert.Parameters.AddWithValue(NpgsqlDbType.Text, (object?)scope?.Scope ?? DBNull.Value);
        insert.Parameters.AddWithValue(operationId);
        insert.Parameters.AddWithValue((short)mutation);
        insert.Parameters.AddWithValue(workloadReceipt);
        await insert.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return new MutationPermit(this, epoch, id, scope, mutation, operationId, workloadReceipt);
    }

    /// <summary>Refuse new permits while preserving already-started operations and uncertainty.</summary>
    public async Task<RecoveryRuntimeStatus> PauseClaimsAsync(RecoveryEpoch epoch, CancellationToken cancellationToken = default)
    {
        ValidateEpoch(epoch);
        await using var connection = await this.control.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        await LockEpochAsync(connection, transaction, epoch, exclusive: true, cancellationToken).ConfigureAwait(false);
        await using var update = new NpgsqlCommand("""
            UPDATE strategos_recovery_control.installation SET phase = 1 WHERE installation = $1 AND epoch = $2
            """, connection, transaction);
        EpochParameters(update, epoch);
        await update.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        var status = await ReadStatusAsync(connection, transaction, epoch, RecoveryRuntimePhase.Paused, cancellationToken).ConfigureAwait(false);
        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return status;
    }

    /// <summary>Read the current write disposition independently of workload database state.</summary>
    public async Task<RecoveryRuntimeStatus> ReadStatusAsync(RecoveryEpoch epoch, CancellationToken cancellationToken = default)
    {
        ValidateEpoch(epoch);
        await using var connection = await this.control.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        var phase = await LockEpochAsync(connection, transaction, epoch, exclusive: false, cancellationToken).ConfigureAwait(false);
        return await ReadStatusAsync(connection, transaction, epoch, phase, cancellationToken).ConfigureAwait(false);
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

        if (!await this.authority.VerifyRevocationAsync(evidence, cancellationToken).ConfigureAwait(false))
        {
            throw new RecoveryGateException("Former writer revocation was not independently verified.");
        }

        var prior = evidence.Epoch;
        var next = new RecoveryEpoch(prior.Installation, checked(prior.Value + 1));
        await using var connection = await this.control.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        await using (var locked = new NpgsqlCommand("""
            SELECT epoch, phase FROM strategos_recovery_control.installation WHERE installation = $1 FOR UPDATE
            """, connection, transaction))
        {
            locked.Parameters.AddWithValue(prior.Installation);
            await using var reader = await locked.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                throw new RecoveryGateException("The recovery installation is unknown.");
            }

            long current = reader.GetInt64(0);
            if (current == next.Value)
            {
                await reader.DisposeAsync().ConfigureAwait(false);
                await using var existing = new NpgsqlCommand("""
                    SELECT EXISTS (SELECT 1 FROM strategos_recovery_control.fence WHERE installation = $1 AND epoch = $2
                        AND evidence_id = $3 AND restore_point_id = $4 AND restored_through = $5)
                    """, connection, transaction);
                EpochParameters(existing, prior);
                existing.Parameters.AddWithValue(evidence.EvidenceId);
                existing.Parameters.AddWithValue(evidence.RestorePointId);
                existing.Parameters.AddWithValue(evidence.RestorePoint);
                if (await existing.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true)
                {
                    return next;
                }
            }
            else if (current == prior.Value && reader.GetInt16(1) == (short)RecoveryRuntimePhase.Paused)
            {
                await reader.DisposeAsync().ConfigureAwait(false);
                await AdvanceFenceAsync(connection, transaction, prior, next, evidence, cancellationToken).ConfigureAwait(false);
                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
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
                INSERT INTO strategos_recovery_control.fence (installation, epoch, evidence_id, restore_point_id, restored_through)
                VALUES ($1, $2, $3, $5, $6)
            ), stranded AS (
                UPDATE strategos_recovery_control.permit SET disposition = 3, resolved_at = clock_timestamp()
                WHERE installation = $1 AND epoch = $2 AND disposition = 0
            )
            UPDATE strategos_recovery_control.installation SET epoch = $4, phase = 2 WHERE installation = $1 AND epoch = $2
            """, connection, transaction);
        EpochParameters(update, prior);
        update.Parameters.AddWithValue(evidence.EvidenceId);
        update.Parameters.AddWithValue(next.Value);
        update.Parameters.AddWithValue(evidence.RestorePointId);
        update.Parameters.AddWithValue(evidence.RestorePoint);
        await update.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }
}
