// =============================================================================
// <copyright file="PostgresAllocator.WarmPlans.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Allocation;

public sealed partial class PostgresAllocator
{
    // Warming uses a blank pool name. Every public entry point rejects a blank pool, so it cannot match a real pool row.
    private const string WarmBatchPlpgsqlSql = """
        SELECT
            (SELECT count(*) FROM bifrost_allocation.grant_workflow_batch(
                ' ', 1, 1, 1, 0, 0, '', 0, 0, false, 0,
                interval '0', NULL, true, interval '30 seconds', false)),
            (SELECT count(*) FROM bifrost_allocation.handoff_workflow_batch(
                ARRAY[' '],
                ARRAY['00000000-0000-0000-0000-000000000000'::uuid],
                ARRAY['00000000-0000-0000-0000-000000000000'::uuid],
                ARRAY[1::smallint],
                ARRAY[''],
                ARRAY[''],
                ' ', 1, false, 1, 1, 0, 0, '', 0, 0, false, 0,
                interval '0', NULL, true, interval '30 seconds'))
        """;

    private const string WarmShardPlpgsqlSql = """
        SELECT
            (SELECT count(*) FROM bifrost_allocation.grant_relaxed_shard_batch(
                ' ', 0, 1, 0, interval '0', NULL, true, interval '30 seconds')),
            (SELECT count(*) FROM bifrost_allocation.grant_relaxed_shard_core(
                ' ', 0, 0, 0, 1, 0, interval '0', NULL, true, interval '30 seconds')),
            (SELECT count(*) FROM bifrost_allocation.handoff_relaxed_shard_batch(
                ARRAY[' '],
                ARRAY['00000000-0000-0000-0000-000000000000'::uuid],
                ARRAY['00000000-0000-0000-0000-000000000000'::uuid],
                ARRAY[1::smallint],
                ARRAY[''],
                ARRAY[''],
                ' ', 0, 1, false, 0, interval '0', NULL, true, interval '30 seconds'))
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
                PgParamBuilder.ArrayType(NpgsqlDbType.Integer),
                PgParamBuilder.ArrayType(NpgsqlDbType.Text),
                PgParamBuilder.ArrayType(NpgsqlDbType.Text),
                PgParamBuilder.ArrayType(NpgsqlDbType.Text),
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
                PgParamBuilder.ArrayType(NpgsqlDbType.Integer),
                PgParamBuilder.ArrayType(NpgsqlDbType.Text),
                PgParamBuilder.ArrayType(NpgsqlDbType.Uuid),
                PgParamBuilder.ArrayType(NpgsqlDbType.Text),
                PgParamBuilder.ArrayType(NpgsqlDbType.Bigint),
                PgParamBuilder.ArrayType(NpgsqlDbType.Text),
                PgParamBuilder.ArrayType(NpgsqlDbType.Bytea),
                PgParamBuilder.ArrayType(NpgsqlDbType.Text),
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Boolean,
                PgParamBuilder.ArrayType(NpgsqlDbType.TimestampTz),
                PgParamBuilder.ArrayType(NpgsqlDbType.Uuid),
                PgParamBuilder.ArrayType(NpgsqlDbType.Uuid),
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
                PgParamBuilder.ArrayType(NpgsqlDbType.Integer),
                PgParamBuilder.ArrayType(NpgsqlDbType.Text),
                PgParamBuilder.ArrayType(NpgsqlDbType.Uuid),
                PgParamBuilder.ArrayType(NpgsqlDbType.Text),
                PgParamBuilder.ArrayType(NpgsqlDbType.Bigint),
                PgParamBuilder.ArrayType(NpgsqlDbType.Text),
                PgParamBuilder.ArrayType(NpgsqlDbType.Bytea),
                PgParamBuilder.ArrayType(NpgsqlDbType.Text),
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                PgParamBuilder.ArrayType(NpgsqlDbType.TimestampTz),
                PgParamBuilder.ArrayType(NpgsqlDbType.Uuid),
                PgParamBuilder.ArrayType(NpgsqlDbType.Uuid),
                NpgsqlDbType.Interval,
                NpgsqlDbType.Text,
                NpgsqlDbType.Interval,
            ],
            cancellationToken);
        await PrepareStatementAsync(
            connection,
            CompleteLeaseBatchSql,
            [
                PgParamBuilder.ArrayType(NpgsqlDbType.Integer),
                PgParamBuilder.ArrayType(NpgsqlDbType.Text),
                PgParamBuilder.ArrayType(NpgsqlDbType.Text),
                PgParamBuilder.ArrayType(NpgsqlDbType.Bigint),
                PgParamBuilder.ArrayType(NpgsqlDbType.Uuid),
                PgParamBuilder.ArrayType(NpgsqlDbType.Uuid),
                PgParamBuilder.ArrayType(NpgsqlDbType.Uuid),
                PgParamBuilder.ArrayType(NpgsqlDbType.Integer),
                PgParamBuilder.ArrayType(NpgsqlDbType.Text),
                PgParamBuilder.ArrayType(NpgsqlDbType.Text),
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
                PgParamBuilder.ArrayType(NpgsqlDbType.Integer),
                PgParamBuilder.ArrayType(NpgsqlDbType.Text),
                PgParamBuilder.ArrayType(NpgsqlDbType.Uuid),
                PgParamBuilder.ArrayType(NpgsqlDbType.Text),
                PgParamBuilder.ArrayType(NpgsqlDbType.Bigint),
                PgParamBuilder.ArrayType(NpgsqlDbType.Text),
                PgParamBuilder.ArrayType(NpgsqlDbType.Bytea),
                PgParamBuilder.ArrayType(NpgsqlDbType.Text),
                PgParamBuilder.ArrayType(NpgsqlDbType.TimestampTz),
                PgParamBuilder.ArrayType(NpgsqlDbType.Integer),
                PgParamBuilder.ArrayType(NpgsqlDbType.Text),
                PgParamBuilder.ArrayType(NpgsqlDbType.Integer),
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Boolean,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Text,
                NpgsqlDbType.Integer,
                NpgsqlDbType.Integer,
                PgParamBuilder.ArrayType(NpgsqlDbType.Boolean),
                PgParamBuilder.ArrayType(NpgsqlDbType.Bigint),
                PgParamBuilder.ArrayType(NpgsqlDbType.TimestampTz),
            ],
            cancellationToken);
        await PrepareStatementAsync(
            connection,
            RenewLeaseBatchSql,
            [
                PgParamBuilder.ArrayType(NpgsqlDbType.Text),
                PgParamBuilder.ArrayType(NpgsqlDbType.Text),
                PgParamBuilder.ArrayType(NpgsqlDbType.Bigint),
                PgParamBuilder.ArrayType(NpgsqlDbType.Uuid),
                PgParamBuilder.ArrayType(NpgsqlDbType.Uuid),
                PgParamBuilder.ArrayType(NpgsqlDbType.Uuid),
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
