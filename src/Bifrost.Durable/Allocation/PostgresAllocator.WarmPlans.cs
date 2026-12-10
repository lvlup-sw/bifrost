// =============================================================================
// <copyright file="PostgresAllocator.WarmPlans.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Allocation;

public sealed partial class PostgresAllocator
{
    private const string WarmBatchPlpgsqlSql = """
        SELECT
            (SELECT count(*) FROM bifrost_allocation.grant_workflow_batch(
                '__bifrost_plan_warm__', 1, 1, 1, 0, 0, '', 0, 0, false, 0,
                interval '0', NULL, true, interval '30 seconds', false)),
            (SELECT count(*) FROM bifrost_allocation.handoff_workflow_batch(
                ARRAY['__bifrost_plan_warm__'],
                ARRAY['00000000-0000-0000-0000-000000000000'::uuid],
                ARRAY['00000000-0000-0000-0000-000000000000'::uuid],
                ARRAY[1::smallint],
                ARRAY[''],
                ARRAY[''],
                '__bifrost_plan_warm__', 1, false, 1, 1, 0, 0, '', 0, 0, false, 0,
                interval '0', NULL, true, interval '30 seconds'))
        """;

    private const string WarmShardPlpgsqlSql = """
        SELECT
            (SELECT count(*) FROM bifrost_allocation.grant_relaxed_shard_batch(
                '__bifrost_plan_warm__', 0, 1, 0, interval '0', NULL, true, interval '30 seconds')),
            (SELECT count(*) FROM bifrost_allocation.grant_relaxed_shard_core(
                '__bifrost_plan_warm__', 0, 0, 0, 1, 0, interval '0', NULL, true, interval '30 seconds')),
            (SELECT count(*) FROM bifrost_allocation.handoff_relaxed_shard_batch(
                ARRAY['__bifrost_plan_warm__'],
                ARRAY['00000000-0000-0000-0000-000000000000'::uuid],
                ARRAY['00000000-0000-0000-0000-000000000000'::uuid],
                ARRAY[1::smallint],
                ARRAY[''],
                ARRAY[''],
                '__bifrost_plan_warm__', 0, 1, false, 0, interval '0', NULL, true, interval '30 seconds'))
        """;

    internal static async Task WarmBatchPlpgsqlPlansAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var tx = await connection.BeginTransactionAsync(cancellationToken);
        await using (var cmd = new NpgsqlCommand(WarmBatchPlpgsqlSql, connection, tx))
        {
            await cmd.ExecuteScalarAsync(cancellationToken);
        }

        await tx.RollbackAsync(cancellationToken);
    }

    internal static async Task WarmShardPlpgsqlPlansAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var tx = await connection.BeginTransactionAsync(cancellationToken);
        await using (var cmd = new NpgsqlCommand(WarmShardPlpgsqlSql, connection, tx))
        {
            await cmd.ExecuteScalarAsync(cancellationToken);
        }

        await tx.RollbackAsync(cancellationToken);
    }

    internal static async Task PrepareHotStatementsAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await PrepareStatementAsync(
            connection,
            InsertGenerationSql,
            [NpgsqlDbType.Text, NpgsqlDbType.Text, NpgsqlDbType.Bigint],
            cancellationToken);
        await PrepareStatementAsync(
            connection,
            LockGenerationForUpdateSql,
            [NpgsqlDbType.Text, NpgsqlDbType.Text],
            cancellationToken);
        await PrepareStatementAsync(
            connection,
            LockGenerationForShareSql,
            [NpgsqlDbType.Text, NpgsqlDbType.Text],
            cancellationToken);
        await PrepareStatementAsync(
            connection,
            BatchAcquireFreshProducerGenerationsSql,
            [
                NpgsqlDbType.Array | NpgsqlDbType.Integer,
                NpgsqlDbType.Array | NpgsqlDbType.Text,
                NpgsqlDbType.Array | NpgsqlDbType.Text,
                NpgsqlDbType.Array | NpgsqlDbType.Text,
            ],
            cancellationToken);
        await PrepareStatementAsync(
            connection,
            InsertIntentSql,
            [
                NpgsqlDbType.Text,
                NpgsqlDbType.Uuid,
                NpgsqlDbType.Text,
                NpgsqlDbType.Bigint,
                NpgsqlDbType.Text,
                NpgsqlDbType.Text,
                NpgsqlDbType.Bytea,
                NpgsqlDbType.Text,
                NpgsqlDbType.TimestampTz,
                NpgsqlDbType.Text,
                NpgsqlDbType.TimestampTz,
            ],
            cancellationToken);
        await PrepareStatementAsync(
            connection,
            FindIntentSql,
            [
                NpgsqlDbType.Text,
                NpgsqlDbType.Uuid,
                NpgsqlDbType.Text,
                NpgsqlDbType.Bigint,
                NpgsqlDbType.Text,
                NpgsqlDbType.Text,
                NpgsqlDbType.Bytea,
                NpgsqlDbType.TimestampTz,
                NpgsqlDbType.Text,
                NpgsqlDbType.TimestampTz,
            ],
            cancellationToken);
        await PrepareStatementAsync(
            connection,
            FindIntentForUpdateSql,
            [
                NpgsqlDbType.Text,
                NpgsqlDbType.Uuid,
                NpgsqlDbType.Text,
                NpgsqlDbType.Bigint,
                NpgsqlDbType.Text,
                NpgsqlDbType.Text,
                NpgsqlDbType.Bytea,
                NpgsqlDbType.TimestampTz,
                NpgsqlDbType.Text,
                NpgsqlDbType.TimestampTz,
            ],
            cancellationToken);
        await PrepareStatementAsync(
            connection,
            FindReceiptSql,
            [NpgsqlDbType.Text, NpgsqlDbType.Text, NpgsqlDbType.Text, NpgsqlDbType.Text],
            cancellationToken);
        await PrepareStatementAsync(
            connection,
            TryRecordAndLeaseDirectBatchSql,
            [
                NpgsqlDbType.Text,
                NpgsqlDbType.Array | NpgsqlDbType.Integer,
                NpgsqlDbType.Array | NpgsqlDbType.Text,
                NpgsqlDbType.Array | NpgsqlDbType.Uuid,
                NpgsqlDbType.Array | NpgsqlDbType.Text,
                NpgsqlDbType.Array | NpgsqlDbType.Bigint,
                NpgsqlDbType.Array | NpgsqlDbType.Text,
                NpgsqlDbType.Array | NpgsqlDbType.Bytea,
                NpgsqlDbType.Array | NpgsqlDbType.Text,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Boolean,
                NpgsqlDbType.Array | NpgsqlDbType.TimestampTz,
                NpgsqlDbType.Array | NpgsqlDbType.Uuid,
                NpgsqlDbType.Array | NpgsqlDbType.Uuid,
                NpgsqlDbType.Interval,
                NpgsqlDbType.Text,
                NpgsqlDbType.Interval,
            ],
            cancellationToken);
        await PrepareStatementAsync(
            connection,
            HandOffFreedSlotsBatchSql,
            [
                NpgsqlDbType.Text,
                NpgsqlDbType.Array | NpgsqlDbType.Integer,
                NpgsqlDbType.Array | NpgsqlDbType.Text,
                NpgsqlDbType.Array | NpgsqlDbType.Uuid,
                NpgsqlDbType.Array | NpgsqlDbType.Text,
                NpgsqlDbType.Array | NpgsqlDbType.Bigint,
                NpgsqlDbType.Array | NpgsqlDbType.Text,
                NpgsqlDbType.Array | NpgsqlDbType.Bytea,
                NpgsqlDbType.Array | NpgsqlDbType.Text,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Array | NpgsqlDbType.TimestampTz,
                NpgsqlDbType.Array | NpgsqlDbType.Uuid,
                NpgsqlDbType.Array | NpgsqlDbType.Uuid,
                NpgsqlDbType.Interval,
                NpgsqlDbType.Text,
                NpgsqlDbType.Interval,
            ],
            cancellationToken);
        await PrepareStatementAsync(
            connection,
            CompleteLeaseBatchSql,
            [
                NpgsqlDbType.Array | NpgsqlDbType.Integer,
                NpgsqlDbType.Array | NpgsqlDbType.Text,
                NpgsqlDbType.Array | NpgsqlDbType.Text,
                NpgsqlDbType.Array | NpgsqlDbType.Bigint,
                NpgsqlDbType.Array | NpgsqlDbType.Uuid,
                NpgsqlDbType.Array | NpgsqlDbType.Uuid,
                NpgsqlDbType.Array | NpgsqlDbType.Uuid,
                NpgsqlDbType.Array | NpgsqlDbType.Integer,
                NpgsqlDbType.Array | NpgsqlDbType.Text,
                NpgsqlDbType.Array | NpgsqlDbType.Text,
            ],
            cancellationToken);
        await PrepareStatementAsync(
            connection,
            RecordConfiguredBatchWorkflowIntentFastSql,
            [
                NpgsqlDbType.Text,
                NpgsqlDbType.Uuid,
                NpgsqlDbType.Text,
                NpgsqlDbType.Bigint,
                NpgsqlDbType.Text,
                NpgsqlDbType.Text,
                NpgsqlDbType.Bytea,
                NpgsqlDbType.Text,
                NpgsqlDbType.Text,
                NpgsqlDbType.TimestampTz,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Boolean,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Text,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Text,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Boolean,
                NpgsqlDbType.Bigint,
                NpgsqlDbType.TimestampTz,
            ],
            cancellationToken);
        await PrepareStatementAsync(
            connection,
            RecordConfiguredBatchWorkflowIntentsMultiSql,
            [
                NpgsqlDbType.Text,
                NpgsqlDbType.Array | NpgsqlDbType.Integer,
                NpgsqlDbType.Array | NpgsqlDbType.Text,
                NpgsqlDbType.Array | NpgsqlDbType.Uuid,
                NpgsqlDbType.Array | NpgsqlDbType.Text,
                NpgsqlDbType.Array | NpgsqlDbType.Bigint,
                NpgsqlDbType.Array | NpgsqlDbType.Text,
                NpgsqlDbType.Array | NpgsqlDbType.Bytea,
                NpgsqlDbType.Array | NpgsqlDbType.Text,
                NpgsqlDbType.Array | NpgsqlDbType.TimestampTz,
                NpgsqlDbType.Array | NpgsqlDbType.Integer,
                NpgsqlDbType.Array | NpgsqlDbType.Text,
                NpgsqlDbType.Array | NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Boolean,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Text,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Array | NpgsqlDbType.Boolean,
                NpgsqlDbType.Array | NpgsqlDbType.Bigint,
                NpgsqlDbType.Array | NpgsqlDbType.TimestampTz,
            ],
            cancellationToken);
        await PrepareStatementAsync(
            connection,
            RenewLeaseBatchSql,
            [
                NpgsqlDbType.Array | NpgsqlDbType.Text,
                NpgsqlDbType.Array | NpgsqlDbType.Text,
                NpgsqlDbType.Array | NpgsqlDbType.Bigint,
                NpgsqlDbType.Array | NpgsqlDbType.Uuid,
                NpgsqlDbType.Array | NpgsqlDbType.Uuid,
                NpgsqlDbType.Array | NpgsqlDbType.Uuid,
                NpgsqlDbType.Interval,
            ],
            cancellationToken);
        await PrepareStatementAsync(
            connection,
            EnsurePoolShardsSql,
            [
                NpgsqlDbType.Text,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Text,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Boolean,
                NpgsqlDbType.Integer,
            ],
            cancellationToken);
        await PrepareStatementAsync(
            connection,
            PoolHasPendingSql,
            [NpgsqlDbType.Text],
            cancellationToken);

        await WarmBatchPlpgsqlPlansAsync(connection, cancellationToken);
        await WarmShardPlpgsqlPlansAsync(connection, cancellationToken);
    }

    internal static async Task PrepareStatementAsync(
        NpgsqlConnection connection,
        string sql,
        NpgsqlDbType[] parameterTypes,
        CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        for (int i = 0; i < parameterTypes.Length; i++)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = parameterTypes[i], Value = DBNull.Value });
        }

        await command.PrepareAsync(cancellationToken);
    }
}
