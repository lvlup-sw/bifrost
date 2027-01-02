// =============================================================================
// <copyright file="ServerWorkflowStore.Waits.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Execution;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Server;

/// <summary>
/// Classified server workflow persistence owner for wait registration, rebinding, signal reads, and approval reads.
/// </summary>
internal sealed partial class ServerWorkflowStore
{
    /// <summary>Sample the workload database once for a transition with a portable absolute deadline.</summary>
    internal static async ValueTask<DateTimeOffset> ReadPlanInstantAsync(
        NpgsqlDataSource dataSource,
        NpgsqlTransaction? transaction,
        CancellationToken cancellationToken)
    {
        const string sql = "SELECT clock_timestamp()";
        await using var command = transaction is null
            ? dataSource.CreateCommand(sql)
            : new NpgsqlCommand(sql, transaction.Connection, transaction);
        return await command.ExecuteScalarAsync(cancellationToken) is DateTime { Kind: DateTimeKind.Utc } sample
            ? new DateTimeOffset(sample)
            : throw new InvalidOperationException("The workload database returned no UTC plan instant.");
    }

    /// <summary>
    /// Calls <c>register_waits_batch_v1</c> inside the transaction of a start or operator verb for a run holding no lease.
    /// </summary>
    internal static async ValueTask<DateTimeOffset?> RegisterWaitInTransactionAsync(
        NpgsqlTransaction transaction,
        string defaultPool,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        long generation,
        int revision,
        WorkflowKernel.WaitTarget wait,
        string nodeKey,
        string stateJson,
        string loopsJson,
        CancellationToken cancellationToken)
    {
        using var columns = PooledUnnestBatch.Open();
        await using var cmd = new NpgsqlCommand(WorkflowKernel.RegisterWaitsBatchCallSql, transaction.Connection, transaction);
        PgParamBuilder.For(cmd.Parameters)
            .Text(string.Empty)
            .Single(NpgsqlTypes.NpgsqlDbType.Integer, columns, 0)
            .Single(NpgsqlTypes.NpgsqlDbType.Text, columns, tenant)
            .Single(NpgsqlTypes.NpgsqlDbType.Text, columns, workflowName)
            .Single(NpgsqlTypes.NpgsqlDbType.Integer, columns, workflowVersion)
            .Single(NpgsqlTypes.NpgsqlDbType.Text, columns, scope)
            .Single(NpgsqlTypes.NpgsqlDbType.Bigint, columns, generation)
            .Single(NpgsqlTypes.NpgsqlDbType.Integer, columns, revision)
            .Single<Guid?>(NpgsqlTypes.NpgsqlDbType.Uuid, columns, null)
            .Single<Guid?>(NpgsqlTypes.NpgsqlDbType.Uuid, columns, null)
            .Single(NpgsqlTypes.NpgsqlDbType.Smallint, columns, wait.Kind)
            .Single(NpgsqlTypes.NpgsqlDbType.Uuid, columns, wait.Visit.Value)
            .Single(NpgsqlTypes.NpgsqlDbType.Text, columns, nodeKey)
            .Single(NpgsqlTypes.NpgsqlDbType.Text, columns, stateJson)
            .Single(NpgsqlTypes.NpgsqlDbType.Text, columns, loopsJson)
            .Single(NpgsqlTypes.NpgsqlDbType.Text, columns, string.Empty)
            .Single(NpgsqlTypes.NpgsqlDbType.Text, columns, defaultPool)
            .Single<TimeSpan?>(NpgsqlTypes.NpgsqlDbType.Interval, columns, wait.Deadline?.Delay)
            .Single<DateTimeOffset?>(NpgsqlTypes.NpgsqlDbType.TimestampTz, columns, wait.Deadline?.Instant?.ToUniversalTime())
            .Single<Guid?>(NpgsqlTypes.NpgsqlDbType.Uuid, columns, wait.WakeToken?.Value)
            .Single<string?>(NpgsqlTypes.NpgsqlDbType.Text, columns, wait.SignalName)
            .Single<string?>(NpgsqlTypes.NpgsqlDbType.Text, columns, wait.PayloadSchema)
            .Single<string?>(NpgsqlTypes.NpgsqlDbType.Text, columns, wait.RequiredGrant)
            .Single<string?>(NpgsqlTypes.NpgsqlDbType.Text, columns, wait.Prompt)
            .Single<Guid?>(NpgsqlTypes.NpgsqlDbType.Uuid, columns, null)
            .Bool(true)
            .Bool(true);
        new WorkflowKernel.KernelSideArrays().AddTo(cmd, columns);
        PgParamBuilder.For(cmd.Parameters)
            .Text(null)
            .BigInt(null);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken) || reader.GetInt16(1) != (short)WorkflowKernel.WaitInputCode.Applied)
        {
            throw new WorkflowOperatorConflictException(
                $"The wait of workflow run '{workflowName}@{workflowVersion}/{scope}' at node '{nodeKey}' was not registered, because the run moved.");
        }

        return PgRowReader.Over(reader).IsNull(4) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(4, cancellationToken);
    }

    /// <summary>
    /// Rebinds an existing open wait visit to a new generation and revision, or closes prior visits and registers a fresh wait.
    /// </summary>
    internal static async ValueTask<DateTimeOffset?> RebindOrRegisterWaitInTransactionAsync(
        NpgsqlTransaction transaction,
        string defaultPool,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        Guid runId,
        long priorGeneration,
        long newGeneration,
        int newRevision,
        string nodeKey,
        bool keepOpenVisit,
        WorkflowKernel.WaitTarget freshWait,
        string stateJson,
        string loopsJson,
        CancellationToken cancellationToken)
    {
        if (keepOpenVisit)
        {
            long rebound;
            DateTimeOffset? due;
            await using (var rebind = new NpgsqlCommand(
                """
                WITH approvals AS (
                    UPDATE bifrost_server.workflow_approval SET generation = $7, revision = $8
                    WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
                      AND generation = $5 AND node_key = $6 AND status = 'Pending'
                    RETURNING timeout_at AS due
                ), signals AS (
                    UPDATE bifrost_server.workflow_signal_cursor SET generation = $7, revision = $8
                    WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
                      AND generation = $5 AND node_key = $6 AND status = 'Pending'
                    RETURNING timeout_at AS due
                ), timers AS (
                    UPDATE bifrost_server.workflow_timer SET generation = $7, revision = $8
                    WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
                      AND generation = $5 AND node_key = $6 AND status = 'Pending'
                    RETURNING due_at AS due
                ), visits AS (
                    SELECT due FROM approvals UNION ALL SELECT due FROM signals UNION ALL SELECT due FROM timers
                )
                SELECT count(*), min(due) FROM visits
                """,
                transaction.Connection,
                transaction))
            {
                PgParamBuilder.For(rebind.Parameters)
                    .Text(tenant)
                    .Text(workflowName)
                    .Int(workflowVersion)
                    .Text(scope)
                    .BigInt(priorGeneration)
                    .Text(nodeKey)
                    .BigInt(newGeneration)
                    .Int(newRevision);
                await using var reader = await rebind.ExecuteReaderAsync(cancellationToken);
                await reader.ReadAsync(cancellationToken);
                rebound = reader.GetInt64(0);
                due = PgRowReader.Over(reader).IsNull(1) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(1, cancellationToken);
            }

            if (rebound > 0)
            {
                await using var sync = new NpgsqlCommand(
                    "SELECT bifrost_server.sync_wait_queue_v1($1, $2, $3, $4, $5, $6, $7, clock_timestamp())",
                    transaction.Connection,
                    transaction);
                PgParamBuilder.For(sync.Parameters)
                    .Uuid(runId)
                    .Text(tenant)
                    .Text(workflowName)
                    .Int(workflowVersion)
                    .Text(scope)
                    .BigInt(newGeneration)
                    .Int(newRevision);
                await sync.ExecuteNonQueryAsync(cancellationToken);
                return due;
            }
        }

        await using (var close = new NpgsqlCommand(
            "SELECT bifrost_server.close_visits_v1($1, $2, $3, $4, $5, clock_timestamp())",
            transaction.Connection,
            transaction))
        {
            PgParamBuilder.For(close.Parameters)
                .Text(tenant)
                .Text(workflowName)
                .Int(workflowVersion)
                .Text(scope)
                .BigInt(priorGeneration);
            await close.ExecuteNonQueryAsync(cancellationToken);
        }

        return await RegisterWaitInTransactionAsync(
            transaction,
            defaultPool,
            tenant,
            workflowName,
            workflowVersion,
            scope,
            newGeneration,
            newRevision,
            freshWait,
            nodeKey,
            stateJson,
            loopsJson,
            cancellationToken);
    }

    /// <summary>
    /// Reads, without locking, the pending signal visit of a waiting run and up to 64 stored signals matching it.
    /// </summary>
    internal static async ValueTask<ServerWorkflowRuntime.SignalWait?> ReadSignalWaitAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        string untypedSignalWaitName,
        long afterSequence,
        CancellationToken cancellationToken)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
        await using var cmd = new NpgsqlCommand(
            """
            SELECT wr.generation, wr.revision, wr.current_node, wr.deployment_id, wr.graph_digest,
                   COALESCE(cp.state_envelope::text, '{}'), COALESCE(cp.loop_iterations::text, '{}'),
                   sc.signal_name,
                   s.deduplication_id, s.signal_name, s.payload::text, COALESCE(s.payload_sha256, ''), s.awakeable_generation, s.signal_sequence
            FROM bifrost_server.workflow_run AS wr
            JOIN LATERAL (
                SELECT c.cursor_id, c.signal_name
                FROM bifrost_server.workflow_signal_cursor AS c
                WHERE c.tenant = wr.tenant AND c.workflow_name = wr.workflow_name AND c.workflow_version = wr.workflow_version
                  AND c.scope = wr.scope AND c.generation = wr.generation AND c.revision = wr.revision AND c.status = 'Pending'
                ORDER BY c.opened_at DESC
                LIMIT 1
            ) AS sc ON TRUE
            LEFT JOIN LATERAL (
                SELECT wc.state_envelope, wc.loop_iterations
                FROM bifrost_server.workflow_checkpoint AS wc
                WHERE wc.run_id = wr.run_id
                ORDER BY wc.revision DESC
                LIMIT 1
            ) AS cp ON TRUE
            LEFT JOIN LATERAL (
                SELECT g.deduplication_id, g.signal_name, g.payload, g.payload_sha256, g.awakeable_generation, g.signal_sequence
                FROM bifrost_server.workflow_signal AS g
                WHERE g.tenant = wr.tenant AND g.workflow_name = wr.workflow_name AND g.workflow_version = wr.workflow_version
                  AND g.scope = wr.scope AND NOT g.consumed AND g.signal_sequence > $6
                  AND (sc.signal_name = $5 OR g.signal_name = sc.signal_name)
                ORDER BY g.signal_sequence
                LIMIT 64
            ) AS s ON TRUE
            WHERE wr.tenant = $1 AND wr.workflow_name = $2 AND wr.workflow_version = $3 AND wr.scope = $4
              AND wr.status = 'Waiting' AND wr.current_node IS NOT NULL
            ORDER BY s.signal_sequence
            """,
            conn);
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Text(workflowName)
            .Int(workflowVersion)
            .Text(scope)
            .Text(untypedSignalWaitName)
            .BigInt(afterSequence);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        ServerWorkflowRuntime.SignalWait? wait = null;
        while (await reader.ReadAsync(cancellationToken))
        {
            wait ??= new ServerWorkflowRuntime.SignalWait(
                reader.GetInt64(0),
                reader.GetInt32(1),
                reader.GetString(2),
                reader.GetString(3),
                reader.GetString(4),
                reader.GetString(5),
                reader.GetString(6),
                reader.GetString(7),
                []);
            if (!PgRowReader.Over(reader).IsNull(8))
            {
                wait.Signals.Add(new ServerWorkflowRuntime.StoredSignal(
                    reader.GetString(8),
                    reader.GetString(9),
                    reader.GetString(10),
                    reader.GetString(11),
                    PgRowReader.Over(reader).Int64OrNull(12),
                    reader.GetInt64(13)));
            }
        }

        return wait;
    }

    /// <summary>
    /// Reads an approval visit and its associated workflow run metadata by approval identifier.
    /// </summary>
    internal static async ValueTask<ServerWorkflowRuntime.ApprovalVisit?> ReadApprovalVisitAsync(
        NpgsqlDataSource dataSource,
        Guid approvalId,
        CancellationToken cancellationToken)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
        await using var cmd = new NpgsqlCommand(
            """
            SELECT wa.tenant, wa.workflow_name, wa.workflow_version, wa.scope, wa.generation, wr.run_id, wa.node_key, wa.opened_at,
                   wa.status, wa.decision_id, wa.actor, wa.decided_at
            FROM bifrost_server.workflow_approval AS wa
            JOIN bifrost_server.workflow_run AS wr
              ON wr.tenant = wa.tenant
             AND wr.workflow_name = wa.workflow_name
             AND wr.workflow_version = wa.workflow_version
             AND wr.scope = wa.scope
            WHERE wa.approval_id = $1
              AND wa.service_schema = ''
            LIMIT 1
            """,
            conn);
        PgParamBuilder.For(cmd.Parameters).Uuid(approvalId);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new ServerWorkflowRuntime.ApprovalVisit(
            approvalId,
            reader.GetString(0),
            reader.GetString(1),
            reader.GetInt32(2),
            reader.GetString(3),
            reader.GetInt64(4),
            reader.GetGuid(5),
            reader.GetString(6),
            await reader.GetFieldValueAsync<DateTimeOffset>(7, cancellationToken),
            reader.GetString(8),
            PgRowReader.Over(reader).GuidOrNull(9),
            PgRowReader.Over(reader).StringOrNull(10),
            PgRowReader.Over(reader).IsNull(11) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(11, cancellationToken));
    }

    /// <summary>
    /// Reads a saved approval decision for a run-ready approval wake.
    /// </summary>
    internal static async ValueTask<SavedApprovalDecision?> ReadSavedApprovalDecisionAsync(
        NpgsqlDataSource dataSource,
        Guid approvalId,
        long generation,
        int revision,
        CancellationToken cancellationToken)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var conn = connScope.Connection;
        await using var cmd = new NpgsqlCommand(
            """
            SELECT wa.decision_id, wa.status, wa.actor, wa.required_grant
            FROM bifrost_server.workflow_approval AS wa
            WHERE wa.approval_id = $1 AND wa.generation = $2 AND wa.revision = $3
              AND wa.status IN ('Approved', 'Rejected') AND wa.decision_id IS NOT NULL
            """,
            conn);
        PgParamBuilder.For(cmd.Parameters)
            .Uuid(approvalId)
            .BigInt(generation)
            .Int(revision);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new SavedApprovalDecision(
            reader.GetGuid(0),
            reader.GetString(1),
            PgRowReader.Over(reader).StringOrNull(2),
            reader.GetString(3));
    }

    internal readonly record struct SavedApprovalDecision(
        Guid DecisionId,
        string Outcome,
        string? Actor,
        string RequiredGrant);
}
