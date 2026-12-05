using Npgsql;
using Strategos.Durable.Workflow.Effects;

namespace Strategos.Durable.Workflow.Recovery;

/// <inheritdoc cref="PostgresRecoveryRuntimeGate"/>
public sealed partial class PostgresRecoveryRuntimeGate
{
    internal async Task RecordExternalEffectSendAsync(RecoveryEpoch epoch, WorkflowEffectCase effect,
        CancellationToken cancellationToken)
    {
        var scope = new RecoveryScope(effect.Address.Tenant, effect.Address.Scope);
        var intent = effect.Intent!;
        var destination = RecoveryEffectDestination.Key(
            intent.Destination.Name, intent.Destination.Account, intent.Destination.AdapterVersion);
        await using var connection = await this.control.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        var phase = await LockEpochAsync(connection, transaction, epoch, exclusive: false, cancellationToken).ConfigureAwait(false);
        if (phase != RecoveryRuntimePhase.Running &&
            (phase != RecoveryRuntimePhase.Recovering ||
                !await ScopeIsClearedAsync(connection, transaction, epoch, scope, cancellationToken).ConfigureAwait(false)))
        {
            throw new RecoveryGateException("The recovery scope cannot authorize an external send.");
        }

        await using (var serialize = new NpgsqlCommand(
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", connection, transaction))
        {
            serialize.Parameters.AddWithValue($"strategos-effect-send/{epoch.Installation}/{effect.Id:N}");
            await serialize.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await using var insert = new NpgsqlCommand("""
            WITH prior AS (
                SELECT * FROM strategos_recovery_control.effect_send
                WHERE installation = $1 AND effect_id = $5
                ORDER BY send_revision DESC LIMIT 1
            )
            INSERT INTO strategos_recovery_control.effect_send
                (installation, epoch, tenant, scope, effect_id, operation_id, work_id, destination,
                 payload_digest, first_send_at, replay_until, send_revision)
            SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12
            WHERE ($12 = 1 AND NOT EXISTS (SELECT 1 FROM prior))
               OR ($12 > 1 AND $11 > clock_timestamp() AND EXISTS (
                    SELECT 1 FROM prior
                    WHERE send_revision < $12 AND tenant = $3 AND scope = $4 AND operation_id = $6
                      AND work_id = $7 AND destination = $8 AND payload_digest = $9
                      AND first_send_at = $10 AND replay_until = $11
               ))
            """, connection, transaction);
        ScopeParameters(insert, epoch, scope);
        insert.Parameters.AddWithValue(effect.Id);
        insert.Parameters.AddWithValue(effect.Address.InvocationId);
        insert.Parameters.AddWithValue(effect.WorkId!.Value);
        insert.Parameters.AddWithValue(destination);
        insert.Parameters.AddWithValue(intent.PayloadDigest);
        insert.Parameters.AddWithValue(effect.FirstSendAt!.Value.ToUniversalTime());
        insert.Parameters.AddWithValue(effect.ReplayUntil!.Value.ToUniversalTime());
        insert.Parameters.AddWithValue(effect.LastSendRevision!.Value);
        if (await insert.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) != 1)
        {
            throw new RecoveryGateException("The independent journal could not establish authority for this external send.");
        }

        await transaction.CommitAsync(CancellationToken.None).ConfigureAwait(false);
    }
}
