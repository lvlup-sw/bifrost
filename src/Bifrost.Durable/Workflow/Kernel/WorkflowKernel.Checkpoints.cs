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
    /// Attach the verified result digest to the release written by this transaction. The kernel
    /// stores a first fast lease on the intent and every other lease in the outcome table.
    /// </summary>
    internal static async Task BindSupervisedResultAsync(
        NpgsqlTransaction transaction, string tenant, Guid work, Guid lease, string digest, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(
            """
            WITH bound AS (
                UPDATE bifrost_allocation.outcome
                SET result_reference = $4
                WHERE tenant = $1 AND work_id = $2 AND lease_id = $3
                  AND revision = 1 AND outcome_kind = 1 AND result_reference IS NULL
                RETURNING 1
            ), fast AS (
                UPDATE bifrost_allocation.intent
                SET result_reference = $4
                WHERE tenant = $1 AND work_id = $2 AND fast_claim AND fast_lease_id = $3
                  AND revision = 1 AND outcome_kind = 1 AND result_reference IS NULL
                  AND NOT EXISTS (SELECT 1 FROM bound)
                RETURNING 1
            )
            SELECT (SELECT count(*) FROM bound) + (SELECT count(*) FROM fast)
            """,
            transaction.Connection, transaction);
        command.Parameters.AddWithValue(tenant);
        command.Parameters.AddWithValue(work);
        command.Parameters.AddWithValue(lease);
        command.Parameters.AddWithValue(digest);
        if (await command.ExecuteScalarAsync(cancellationToken) is not 1L)
        {
            throw new InvalidOperationException("The supervised release did not match the verified worker result.");
        }
    }

    /// <summary>
    /// Raises the allocator generation of a scope and ends the open work of the generations before it.
    /// </summary>
    /// <remarks>
    /// Open work is superseded in <c>intent</c>. A step with a kernel lease has no intent row: the last statement clears
    /// its lease and gives its pool place back in the same transaction (#533 DR-10). The verb has locked the generation
    /// row and then the run row before this call, in the one lock order of the kernel, and the new generation refuses
    /// the late hand-off of the step. The intent, queue and slot rows that this call changes belong to that run, so a
    /// kernel write that needs them waits for the run row first and cannot hold one of them here.
    /// The first fast-lease result is read from the intent. All other retired leases need an outcome row.
    /// </remarks>
    internal static async Task SupersedeOpenAllocatorWorkAsync(
        NpgsqlTransaction tx,
        string tenant,
        string scope,
        long maxSupersededGeneration,
        CancellationToken cancellationToken)
    {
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
            WITH retired AS (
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
                RETURNING i.tenant, i.work_id, i.revision, i.completed_at, i.fast_lease_id
            )
            INSERT INTO bifrost_allocation.outcome (tenant, work_id, revision, outcome_kind, reason, recorded_at)
            SELECT tenant, work_id, revision, 5, 'SupersededByOperator', clock_timestamp()
            FROM retired
            WHERE revision <> 1 OR completed_at IS NULL OR fast_lease_id IS NULL
            """,
            tx.Connection,
            tx))
        {
            supersedeCmd.Parameters.AddWithValue(tenant);
            supersedeCmd.Parameters.AddWithValue(scope);
            supersedeCmd.Parameters.AddWithValue(maxSupersededGeneration);
            await supersedeCmd.ExecuteNonQueryAsync(cancellationToken);
        }
    }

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

        await SupersedeOpenAllocatorWorkAsync(tx, tenant, scope, maxSupersededGeneration, cancellationToken);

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
            SELECT bifrost_server.release_slot_v2(array_agg(s.tenant), array_agg(s.work_id), array_agg(NULL::uuid), true)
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
        string? StateJson,
        string? LoopsJson,
        string? StagedJson,
        int? SleepDurationMs = null,
        TimeSpan? SleepDuration = null);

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
            SELECT cp.revision,
                   COALESCE(cp.effect_scope, ''),
                   cp.state_envelope::text,
                   cp.loop_iterations::text,
                   cp.staged_dispatch::text,
                   tm.sleep_ms
            FROM bifrost_server.workflow_run AS wr
            JOIN bifrost_server.workflow_checkpoint AS cp
              ON cp.run_id = wr.run_id
            LEFT JOIN LATERAL (
                SELECT EXTRACT(EPOCH FROM (wt.due_at - wt.opened_at)) * 1000.0 AS sleep_ms
                FROM bifrost_server.workflow_timer AS wt
                WHERE wt.tenant = wr.tenant
                  AND wt.workflow_name = wr.workflow_name
                  AND wt.workflow_version = wr.workflow_version
                  AND wt.scope = wr.scope
                  AND wt.revision = cp.revision
                  AND wt.node_key = cp.node_key
                ORDER BY wt.opened_at DESC
                LIMIT 1
            ) AS tm ON TRUE
            WHERE wr.tenant = $1
              AND wr.workflow_name = $2
              AND wr.workflow_version = $3
              AND wr.scope = $4
              AND cp.node_key = $5
            ORDER BY cp.revision DESC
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

        int? sleepDurationMs = null;
        TimeSpan? sleepDuration = null;
        if (!await reader.IsDBNullAsync(5, cancellationToken))
        {
            double rawMs = Math.Max(0, Convert.ToDouble(reader.GetValue(5), System.Globalization.CultureInfo.InvariantCulture));
            sleepDurationMs = rawMs >= int.MaxValue ? int.MaxValue : (int)Math.Round(rawMs);
            sleepDuration = rawMs >= TimeSpan.MaxValue.TotalMilliseconds
                ? TimeSpan.MaxValue
                : TimeSpan.FromMilliseconds(rawMs);
        }

        return new Checkpoint(
            reader.GetInt32(0),
            reader.GetString(1),
            reader.GetString(2),
            reader.GetString(3),
            await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetString(4),
            sleepDurationMs,
            sleepDuration);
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
            SELECT cp.revision, cp.generation, cp.node_key, COALESCE(cp.effect_scope, ''), cp.recorded_at
            FROM bifrost_server.workflow_run AS wr
            JOIN bifrost_server.workflow_checkpoint AS cp
              ON cp.run_id = wr.run_id
            WHERE wr.tenant = $1
              AND wr.workflow_name = $2
              AND wr.workflow_version = $3
              AND wr.scope = $4
              AND cp.node_key IS NOT NULL
            ORDER BY cp.revision ASC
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
