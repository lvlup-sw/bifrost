using System.Text;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Recovery;

/// <inheritdoc cref="PostgresRecoveryRuntimeGate"/>
public sealed partial class PostgresRecoveryRuntimeGate
{
    internal async Task VerifyControlDatabaseAsync(NpgsqlConnection candidate, CancellationToken cancellationToken)
    {
        await this.VerifyIndependentClustersAsync(cancellationToken);
        const string query = """
            SELECT system_identifier::text || ':' || (SELECT oid::text FROM pg_catalog.pg_database
                WHERE datname = pg_catalog.current_database()) FROM pg_catalog.pg_control_system()
            """;
        await using var expected = this.control.CreateCommand(query);
        await using var observed = new NpgsqlCommand(query, candidate);
        var controlIdentity = await expected.ExecuteScalarAsync(cancellationToken) as string;
        var candidateIdentity = await observed.ExecuteScalarAsync(cancellationToken) as string;
        if (string.IsNullOrEmpty(controlIdentity) || candidateIdentity != controlIdentity)
        {
            throw new RecoveryGateException("Protected Quartz must use the independent recovery control database.");
        }
    }

    private async Task<string> VerifyIndependentClustersAsync(CancellationToken cancellationToken)
    {
        const string query = "SELECT system_identifier::text FROM pg_catalog.pg_control_system()";
        await using var external = this.control.CreateCommand(query);
        await using var local = this.workload.CreateCommand(query);
        string? independent = await external.ExecuteScalarAsync(cancellationToken) as string;
        string? workloadSystem = await local.ExecuteScalarAsync(cancellationToken) as string;
        if (string.IsNullOrEmpty(independent) || string.IsNullOrEmpty(workloadSystem) || independent == workloadSystem)
        {
            throw new RecoveryGateException("The recovery controls must use a different PostgreSQL cluster from the workload.");
        }

        return workloadSystem;
    }

    private static async Task<RecoveryRuntimePhase> LockEpochAsync(NpgsqlConnection connection, NpgsqlTransaction transaction,
        RecoveryEpoch epoch, bool exclusive, CancellationToken cancellationToken)
    {
        const string select = "SELECT phase FROM bifrost_recovery_control.installation WHERE installation = $1 AND epoch = $2";
        await using var command = new NpgsqlCommand(select + (exclusive ? " FOR UPDATE" : " FOR SHARE"), connection, transaction);
        EpochParameters(command, epoch);
        if (await command.ExecuteScalarAsync(cancellationToken) is not short phase)
        {
            throw new RecoveryGateException("The issued epoch no longer owns the recovery installation.");
        }

        return (RecoveryRuntimePhase)phase;
    }

    private static async Task<bool> ScopeIsClearedAsync(NpgsqlConnection connection, NpgsqlTransaction transaction,
        RecoveryEpoch epoch, RecoveryScope scope, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("""
            SELECT cleared FROM bifrost_recovery_control.scope WHERE installation = $1 AND epoch = $2 AND tenant = $3 AND scope = $4 FOR SHARE
            """, connection, transaction);
        ScopeParameters(command, epoch, scope);
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    private static async Task<RecoveryRuntimeStatus> ReadStatusAsync(NpgsqlConnection connection, NpgsqlTransaction transaction,
        RecoveryEpoch epoch, RecoveryRuntimePhase phase, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("""
            SELECT count(*) FILTER (WHERE disposition = 0 AND epoch = $2), count(*) FILTER (WHERE disposition = 3)
            FROM bifrost_recovery_control.permit WHERE installation = $1 AND disposition IN (0,3)
            """, connection, transaction);
        EpochParameters(command, epoch);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return new(epoch, phase, reader.GetInt64(0), reader.GetInt64(1));
    }

    private async ValueTask ResolvePermitAsync(RecoveryEpoch epoch, Guid id, short disposition, CancellationToken cancellationToken)
    {
        await using var connection = await this.control.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await LockEpochAsync(connection, transaction, epoch, exclusive: false, cancellationToken);
        await using var update = new NpgsqlCommand("""
            UPDATE bifrost_recovery_control.permit SET disposition = $4, resolved_at = clock_timestamp()
            WHERE installation = $1 AND epoch = $2 AND id = $3 AND disposition = 0
            """, connection, transaction);
        EpochParameters(update, epoch);
        update.Parameters.AddWithValue(id);
        update.Parameters.AddWithValue(disposition);
        await update.ExecuteNonQueryAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
    }

    private static void EpochParameters(NpgsqlCommand command, RecoveryEpoch epoch)
    {
        command.Parameters.AddWithValue(epoch.Installation);
        command.Parameters.AddWithValue(epoch.Value);
    }

    private static void ScopeParameters(NpgsqlCommand command, RecoveryEpoch epoch, RecoveryScope scope)
    {
        EpochParameters(command, epoch);
        command.Parameters.AddWithValue(scope.Tenant);
        command.Parameters.AddWithValue(scope.Scope);
    }

    private static void ValidateId(string id, string parameter, int maximumBytes = 320)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(id, parameter);
        if (Encoding.UTF8.GetByteCount(id) > maximumBytes || id.Contains('\0'))
        {
            throw new ArgumentException("The recovery identity exceeds the supported bounds.", parameter);
        }
    }

    private static void ValidateScope(RecoveryScope scope)
    {
        ValidateId(scope.Tenant, nameof(scope), 256);
        ValidateId(scope.Scope, nameof(scope), 512);
    }

    private static void ValidateEpoch(RecoveryEpoch epoch)
    {
        ArgumentNullException.ThrowIfNull(epoch);
        ValidateId(epoch.Installation, nameof(epoch));
        ArgumentOutOfRangeException.ThrowIfLessThan(epoch.Value, 1);
    }

    internal static Task StageWorkloadReceiptAsync(NpgsqlTransaction transaction, IRecoveryMutationPermit? permit, CancellationToken cancellationToken) =>
        permit switch
        {
            MutationPermit native => native.StageWorkloadReceiptAsync(transaction, cancellationToken),
            ManagedRecoveryRuntimeGate.ManagedPermit managed => ManagedRecoveryRuntimeGate.StageAsync(transaction, managed.Epoch, cancellationToken),
            _ => Task.CompletedTask,
        };

    /// <summary>Makes the receipt statement of a permit that <see cref="EnterWorkloadAsync"/> granted for a kernel batch.</summary>
    internal static NpgsqlBatchCommand CreateWorkloadReceiptCommand(IRecoveryMutationPermit permit) =>
        permit is MutationPermit native
            ? native.CreateWorkloadReceiptCommand()
            : throw new ArgumentException("The permit did not come from the independent recovery gate.", nameof(permit));

    private sealed class MutationPermit(PostgresRecoveryRuntimeGate owner, RecoveryEpoch epoch, Guid id,
        RecoveryScope? scope, RecoveryMutation mutation, Guid operationId, bool workloadReceipt) : IRecoveryMutationPermit
    {
        private bool completed;

        public ValueTask RecordCommittedAsync(CancellationToken cancellationToken = default) => this.RecordAsync(1, cancellationToken);

        public ValueTask RecordNoMutationAsync(CancellationToken cancellationToken = default) => this.RecordAsync(2, cancellationToken);

        internal async Task StageWorkloadReceiptAsync(NpgsqlTransaction transaction, CancellationToken cancellationToken)
        {
            if (mutation != RecoveryMutation.Ingress && !workloadReceipt)
            {
                return;
            }

            string sql = workloadReceipt
                ? """
                    INSERT INTO bifrost_allocation.workload_receipt (permit_id, installation, epoch, tenant, scope, operation_id, mutation)
                    VALUES ($3, $1, $2, $4, $5, $6, $7)
                    """
                : """
                    INSERT INTO bifrost_allocation.ingress_receipt (permit_id, installation, epoch, tenant, scope, operation_id)
                    VALUES ($3, $1, $2, $4, $5, $6)
                    """;
            await using var command = new NpgsqlCommand(sql, transaction.Connection, transaction);
            EpochParameters(command, epoch);
            command.Parameters.AddWithValue(id);
            command.Parameters.AddWithValue(NpgsqlDbType.Text, (object?)scope?.Tenant ?? DBNull.Value);
            command.Parameters.AddWithValue(NpgsqlDbType.Text, (object?)scope?.Scope ?? DBNull.Value);
            command.Parameters.AddWithValue(operationId);
            if (workloadReceipt)
            {
                command.Parameters.AddWithValue((short)mutation);
            }

            await command.ExecuteNonQueryAsync(cancellationToken);
        }

        /// <summary>
        /// Makes the statement that stages the workload receipt of this permit, for a batch of the workflow kernel. The
        /// kernel sends it after its call, in the same batch, so the receipt commits in the transaction of the call and
        /// the batch keeps one exchange (DR-10). It returns one row, so the kernel sees that the call before it ran.
        /// </summary>
        internal NpgsqlBatchCommand CreateWorkloadReceiptCommand()
        {
            if (!workloadReceipt)
            {
                throw new InvalidOperationException("A kernel batch permit must stage a workload receipt.");
            }

            var command = new NpgsqlBatchCommand("""
                INSERT INTO bifrost_allocation.workload_receipt (permit_id, installation, epoch, tenant, scope, operation_id, mutation)
                VALUES ($3, $1, $2, $4, $5, $6, $7)
                RETURNING permit_id
                """);
            command.Parameters.Add(new NpgsqlParameter { Value = epoch.Installation });
            command.Parameters.Add(new NpgsqlParameter { Value = epoch.Value });
            command.Parameters.Add(new NpgsqlParameter { Value = id });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)scope?.Tenant ?? DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)scope?.Scope ?? DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { Value = operationId });
            command.Parameters.Add(new NpgsqlParameter { Value = (short)mutation });
            return command;
        }

        // The already-registered permit remains unresolved, or the external fence converted it to uncertain.
        public async ValueTask DisposeAsync()
        {
            if (this.completed)
            {
                return;
            }

            try
            {
                await this.RecordAsync(3, CancellationToken.None);
            }
            catch (Exception error) when (error is NpgsqlException or RecoveryGateException or TimeoutException)
            {
            }
        }

        private async ValueTask RecordAsync(short disposition, CancellationToken cancellationToken)
        {
            if (this.completed)
            {
                throw new InvalidOperationException("The recovery write permit was already completed.");
            }

            await owner.ResolvePermitAsync(epoch, id, disposition, cancellationToken);
            this.completed = true;
        }
    }
}
