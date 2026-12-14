// =============================================================================
// <copyright file="WorkflowKernel.Checkpoints.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Npgsql;

namespace Bifrost.Durable.Workflow.Kernel;

internal abstract partial class WorkflowKernel
{
    /// <summary>
    /// Raises the allocator generation of a scope and ends the open work of the generations before it.
    /// </summary>
    /// <remarks>
    /// Open work is superseded in <c>intent</c>. A step with a kernel lease has no intent row: the last statement clears
    /// its lease and gives its pool place back in the same transaction (#533 DR-10). The verb has locked the run row,
    /// and the new generation refuses the late hand-off of the step.
    /// </remarks>
    internal static async Task AdvanceAllocatorGenerationAndSupersedeOpenWorkAsync(
        NpgsqlTransaction tx,
        string tenant,
        string workflowName,
        int workflowVersion,
        string runScope,
        string scope,
        long maxSupersededGeneration,
        long newGeneration,
        CancellationToken cancellationToken)
    {
        await using (var genCmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            VALUES ($1, $2, $3)
            ON CONFLICT (tenant, scope) DO UPDATE
            SET generation = GREATEST(bifrost_allocation.generation.generation + 1, EXCLUDED.generation)
            """,
            tx.Connection,
            tx))
        {
            genCmd.Parameters.AddWithValue(tenant);
            genCmd.Parameters.AddWithValue(scope);
            genCmd.Parameters.AddWithValue(newGeneration);
            await genCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var delPendingCmd = new NpgsqlCommand(
            """
            WITH dropped AS (
                DELETE FROM bifrost_allocation.workflow_pending AS wp
                USING bifrost_allocation.intent AS i
                WHERE wp.tenant = i.tenant
                  AND wp.invocation_id = i.invocation_id
                  AND i.tenant = $1
                  AND i.scope = $2
                  AND i.generation <= $3
                  AND i.work_id IS NULL
                RETURNING i.invocation_id
            )
            DELETE FROM bifrost_allocation.intent AS i
            WHERE i.tenant = $1
              AND i.scope = $2
              AND i.generation <= $3
              AND i.work_id IS NULL
            """,
            tx.Connection,
            tx))
        {
            delPendingCmd.Parameters.AddWithValue(tenant);
            delPendingCmd.Parameters.AddWithValue(scope);
            delPendingCmd.Parameters.AddWithValue(maxSupersededGeneration);
            await delPendingCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var supersedeCmd = new NpgsqlCommand(
            """
            UPDATE bifrost_allocation.intent AS i
            SET lease_id = NULL,
                lease_expires_at = NULL,
                outcome_kind = 5,
                revision = i.revision + 1,
                completed_at = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN clock_timestamp() ELSE i.completed_at END,
                result_reference = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN NULL ELSE i.result_reference END,
                outcome_reason = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN 'SupersededByOperator' ELSE i.outcome_reason END
            WHERE i.tenant = $1
              AND i.scope = $2
              AND i.generation <= $3
              AND i.work_id IS NOT NULL
              AND i.outcome_kind IS NULL
            """,
            tx.Connection,
            tx))
        {
            supersedeCmd.Parameters.AddWithValue(tenant);
            supersedeCmd.Parameters.AddWithValue(scope);
            supersedeCmd.Parameters.AddWithValue(maxSupersededGeneration);
            await supersedeCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var releaseQueueCmd = new NpgsqlCommand(
            """
            DELETE FROM bifrost_server.workflow_queue
            WHERE tenant = $1
              AND scope = $2
              AND workflow_name = $3
              AND workflow_version = $4
            """,
            tx.Connection,
            tx))
        {
            releaseQueueCmd.Parameters.AddWithValue(tenant);
            releaseQueueCmd.Parameters.AddWithValue(runScope);
            releaseQueueCmd.Parameters.AddWithValue(workflowName);
            releaseQueueCmd.Parameters.AddWithValue(workflowVersion);
            await releaseQueueCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var releaseCmd = new NpgsqlCommand(
            """
            SELECT bifrost_server.release_slot_v1(array_agg(s.tenant), array_agg(s.work_id), array_agg(NULL::uuid), true)
            FROM bifrost_server.workflow_slot AS s
            WHERE s.tenant = $1
              AND s.scope = $2 AND s.workflow_name = $3 AND s.workflow_version = $4
            HAVING count(*) > 0
            """,
            tx.Connection,
            tx))
        {
            releaseCmd.Parameters.AddWithValue(tenant);
            releaseCmd.Parameters.AddWithValue(runScope);
            releaseCmd.Parameters.AddWithValue(workflowName);
            releaseCmd.Parameters.AddWithValue(workflowVersion);
            await releaseCmd.ExecuteNonQueryAsync(cancellationToken);
        }
    }

    internal sealed record Checkpoint(
        int Revision,
        string EffectScope,
        string? InlineJson,
        string? StateJson,
        string? LoopsJson,
        string? StagedJson);

    internal async Task<Checkpoint?> LoadLatestCheckpointForNodeAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        string? nodeKey,
        CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(nodeKey))
        {
            return null;
        }

        await using var conn = await this.DataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT revision, effect_scope, state_text, loops_text, staged_text, elem_text
            FROM (
                SELECT (elem->>'r')::int AS revision,
                       elem->>'e' AS effect_scope,
                       (elem->'s')::text AS state_text,
                       coalesce((elem->'l')::text, '{}') AS loops_text,
                       CASE WHEN jsonb_typeof(elem->'d') = 'null' THEN NULL ELSE (elem->'d')::text END AS staged_text,
                       elem::text AS elem_text
                FROM bifrost_server.workflow_run AS wr
                CROSS JOIN LATERAL jsonb_array_elements(wr.checkpoints) AS elem
                WHERE wr.tenant = $1
                  AND wr.workflow_name = $2
                  AND wr.workflow_version = $3
                  AND wr.scope = $4
                  AND (elem->>'n') = $5
                UNION ALL
                SELECT cp.revision,
                       cp.effect_scope,
                       cp.state_envelope::text AS state_text,
                       cp.loop_iterations::text AS loops_text,
                       cp.staged_dispatch::text AS staged_text,
                       NULL::text AS elem_text
                FROM bifrost_server.workflow_checkpoint AS cp
                WHERE cp.tenant = $1
                  AND cp.workflow_name = $2
                  AND cp.workflow_version = $3
                  AND cp.scope = $4
                  AND cp.node_key = $5
            ) AS all_ckpts
            ORDER BY revision DESC
            LIMIT 1
            """,
            conn);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(workflowVersion);
        cmd.Parameters.AddWithValue(scope);
        cmd.Parameters.AddWithValue(nodeKey);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        int rev = reader.GetInt32(0);
        string effectScope = reader.GetString(1);
        if (!await reader.IsDBNullAsync(5, cancellationToken))
        {
            return new Checkpoint(rev, effectScope, reader.GetString(5), null, null, null);
        }

        return new Checkpoint(
            rev,
            effectScope,
            null,
            reader.GetString(2),
            reader.GetString(3),
            await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetString(4));
    }

    /// <summary>
    /// Synthesizes step-level execution history for a workflow run directly from <c>bifrost_server.workflow_checkpoint</c>
    /// when a single carrier <c>bifrost_allocation.intent</c> row is rotated in place across sequential steps (<c>D-1</c>).
    /// </summary>
    internal async ValueTask<IReadOnlyList<(int Revision, long Generation, string NodeKey, string EffectScope, DateTimeOffset RecordedAtUtc)>> ReadSynthesizedStepWorkHistoryAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken = default)
    {
        var entries = new List<(int, long, string, string, DateTimeOffset)>();
        await using var conn = await this.DataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT DISTINCT ON (revision) revision, generation, node_key, effect_scope, recorded_at
            FROM (
                SELECT (elem->>'r')::int AS revision,
                       coalesce((elem->>'g')::bigint, 1) AS generation,
                       elem->>'n' AS node_key,
                       elem->>'e' AS effect_scope,
                       CASE WHEN elem ? 'm' THEN to_timestamp((elem->>'m')::double precision / 1000.0) ELSE (elem->>'t')::timestamptz END AS recorded_at,
                       1 AS src_ord
                FROM bifrost_server.workflow_run AS wr
                CROSS JOIN LATERAL jsonb_array_elements(wr.checkpoints) AS elem
                WHERE wr.tenant = $1 AND wr.workflow_name = $2 AND wr.workflow_version = $3 AND wr.scope = $4
                UNION ALL
                SELECT cp.revision, cp.generation, cp.node_key, cp.effect_scope, cp.recorded_at, 0 AS src_ord
                FROM bifrost_server.workflow_checkpoint AS cp
                WHERE cp.tenant = $1 AND cp.workflow_name = $2 AND cp.workflow_version = $3 AND cp.scope = $4
            ) AS all_ckpts
            ORDER BY revision ASC, src_ord ASC
            """,
            conn);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(workflowVersion);
        cmd.Parameters.AddWithValue(scope);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            entries.Add((
                reader.GetInt32(0),
                reader.GetInt64(1),
                reader.GetString(2),
                reader.GetString(3),
                await reader.GetFieldValueAsync<DateTimeOffset>(4, cancellationToken)));
        }

        return entries;
    }
}
