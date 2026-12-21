// =============================================================================
// <copyright file="EmbeddedWorkflowKernelStore.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Data;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Durable.Workflow.Recovery;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow;

internal sealed record StoredKernelRunRow(
    Guid RunId,
    string Tenant,
    string WorkflowName,
    int WorkflowVersion,
    string Scope,
    string ActivationId,
    string GraphDigest,
    long Generation,
    int Revision,
    string Status,
    string? CurrentNode,
    string StateJson,
    string InitialStateJson,
    string LoopsJson,
    string VisitedNodesJson,
    string? OperationKey,
    string? CurrentEffectScope,
    string? StagedDispatchJson,
    Guid? ActiveWorkId,
    DateTimeOffset StartedAt,
    DateTimeOffset UpdatedAt,
    string ServiceSchema,
    EmbeddedKernelRunOrigin? Origin,
    Guid? StopDecisionId);

internal sealed record StoredKernelCheckpointRow(
    int Revision,
    long Generation,
    string NodeKey,
    string EffectScope,
    string StateJson,
    string LoopsJson,
    EmbeddedKernelStagedDispatch? StagedDispatch,
    DateTimeOffset RecordedAt);

internal sealed record ResolvedKernelWork(
    string Tenant,
    string Pool,
    Guid WorkId,
    Guid InvocationId,
    DateTimeOffset AdmittedAt,
    Guid? LeaseId,
    DateTimeOffset? LeaseExpiresAt,
    bool HasLiveLease,
    int Attempt,
    StoredKernelRunRow RunRow,
    int StepRevision,
    string StepNode,
    string StepStateJson,
    EmbeddedKernelStagedDispatch? StepStaged,
    AllocationOutcomeKind? TerminalOutcome = null,
    string? StopActor = null,
    string? StopReason = null,
    DateTimeOffset? StopRecordedAt = null,
    string? NextStepNode = null,
    string? StepEffectScope = null,
    Guid? StopDecisionId = null,
    bool ExplicitStepOutcome = false,
    DateTimeOffset? HandoffAt = null);

/// <summary>
/// Shared SQL queries and mutations over <c>bifrost_server.workflow_run</c>, <c>workflow_slot</c>, <c>workflow_queue</c>,
/// <c>workflow_checkpoint</c>, and <c>workflow_operator_event</c> for embedded readers, stop, supersede, and coexistence
/// (#533 DR-4, DR-9, DR-10).
/// </summary>
internal static partial class EmbeddedWorkflowKernelStore
{
    private const string SeedPoolSql = """
        WITH upserted AS (
            INSERT INTO bifrost_allocation.pool (pool, workflow_capacity, workflow_tenant_capacity, virtual_policy)
            VALUES ($1, $2, $3, NULLIF($4, ''))
            ON CONFLICT (pool) DO UPDATE
            SET workflow_capacity = EXCLUDED.workflow_capacity,
                workflow_tenant_capacity = EXCLUDED.workflow_tenant_capacity,
                virtual_policy = EXCLUDED.virtual_policy
            WHERE bifrost_allocation.pool.workflow_capacity IS NULL
               OR (bifrost_allocation.pool.active_count = 0
                   AND bifrost_allocation.pool.relaxed_version = 0
                   AND coalesce(bifrost_allocation.pool.fairness_pending, 0) = 0
                   AND coalesce(bifrost_allocation.pool.fairness_concurrency, 0) = 0
                   AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.open_work WHERE pool = $1)
                   AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending WHERE pool = $1)
                   AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_slot WHERE pool = $1)
                   AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue WHERE pool = $1))
            RETURNING workflow_capacity,
                      workflow_tenant_capacity,
                      COALESCE(virtual_policy, '') AS virtual_policy,
                      relaxed_version::integer AS relaxed_version,
                      coalesce(fairness_pending, 0)::integer AS fairness_pending,
                      coalesce(fairness_concurrency, 0)::integer AS fairness_concurrency
        )
        SELECT u.workflow_capacity,
               u.workflow_tenant_capacity,
               u.virtual_policy,
               u.relaxed_version,
               u.fairness_pending,
               u.fairness_concurrency
        FROM upserted AS u
        UNION ALL
        SELECT p.workflow_capacity,
               p.workflow_tenant_capacity,
               COALESCE(p.virtual_policy, ''),
               p.relaxed_version::integer,
               coalesce(p.fairness_pending, 0)::integer,
               coalesce(p.fairness_concurrency, 0)::integer
        FROM bifrost_allocation.pool AS p
        WHERE p.pool = $1
          AND NOT EXISTS (SELECT 1 FROM upserted)
        """;

    private const string RenewKernelLeasesSql = """
        WITH input AS (
            SELECT tenant, wf_name, wf_ver, scope, work_id, lease_id
            FROM unnest($1::text[], $2::text[], $3::int[], $4::text[], $5::uuid[], $6::uuid[])
                AS u(tenant, wf_name, wf_ver, scope, work_id, lease_id)
        )
        UPDATE bifrost_server.workflow_run AS wr
        SET lease_expires_at = clock_timestamp() + $7
        FROM input AS inp
        WHERE wr.tenant = inp.tenant
          AND wr.workflow_name = inp.wf_name
          AND wr.workflow_version = inp.wf_ver
          AND wr.scope = inp.scope
          AND wr.status = 'Running'
          AND wr.active_work_id = inp.work_id
          AND wr.lease_id = inp.lease_id
          AND wr.lease_expires_at > clock_timestamp()
          AND EXISTS (
              SELECT 1
              FROM bifrost_allocation.generation AS g
              WHERE g.tenant = wr.tenant
                AND g.scope = wr.scope
                AND g.generation = wr.generation)
        RETURNING wr.active_work_id
        """;

    private const string ExpireOwnedKernelLeasesSql = """
        WITH input AS (
            SELECT tenant, wf_name, wf_ver, scope, work_id, lease_id
            FROM unnest($1::text[], $2::text[], $3::int[], $4::text[], $5::uuid[], $6::uuid[])
                AS u(tenant, wf_name, wf_ver, scope, work_id, lease_id)
        )
        UPDATE bifrost_server.workflow_run AS wr
        SET lease_expires_at = clock_timestamp() - interval '1 millisecond'
        FROM input AS inp
        WHERE wr.tenant = inp.tenant
          AND wr.workflow_name = inp.wf_name
          AND wr.workflow_version = inp.wf_ver
          AND wr.scope = inp.scope
          AND wr.status = 'Running'
          AND wr.active_work_id = inp.work_id
          AND wr.lease_id = inp.lease_id
        """;

    private const string IsRunClosedOrSupersededSql = """
        SELECT NOT EXISTS (
            SELECT 1
            FROM bifrost_allocation.generation AS g
            WHERE g.tenant = $1
              AND g.scope = $2
              AND g.generation = $3)
        OR NOT EXISTS (
            SELECT 1
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = $1
              AND wr.workflow_name = $4
              AND wr.workflow_version = $5
              AND wr.scope = $2
              AND wr.generation = $3
              AND wr.status IN ('Running', 'Waiting', 'Paused'))
        """;

    internal const string KernelRunRerunRefusalReason = "kernel-run-rerun-unsupported";

    /// <summary>The message when a stopped run names no activation. A pinned run never takes the current activation in its place.</summary>
    private const string StoppedRunNamesNoActivation = "The stopped workflow run names no activation, and a pinned run never takes the current activation.";

    private static readonly ConditionalWeakTable<NpgsqlDataSource, StrongBox<int>> SchemaPresenceCache = new();

    private const string KernelRunProjectionColumns = """
        wr.run_id,
        wr.tenant,
        wr.workflow_name,
        wr.workflow_version,
        wr.scope,
        wr.deployment_id,
        wr.graph_digest,
        wr.generation,
        wr.revision,
        wr.status,
        wr.current_node,
        COALESCE(
            (SELECT cur_cp.state_envelope::text
             FROM bifrost_server.workflow_checkpoint AS cur_cp
             WHERE cur_cp.run_id = wr.run_id
             ORDER BY cur_cp.revision DESC
             LIMIT 1),
            '{}'),
        COALESCE(
            (wr.run_origin->'initial')::text,
            (SELECT wc.state_envelope::text
             FROM bifrost_server.workflow_checkpoint AS wc
             WHERE wc.run_id = wr.run_id
               AND wc.revision IN (0, 1)
             ORDER BY wc.revision ASC
             LIMIT 1),
            '{}'),
        COALESCE(
            (SELECT cur_cp.loop_iterations::text
             FROM bifrost_server.workflow_checkpoint AS cur_cp
             WHERE cur_cp.run_id = wr.run_id
             ORDER BY cur_cp.revision DESC
             LIMIT 1),
            '{}'),
        COALESCE(
            (SELECT jsonb_agg(vc.node_key ORDER BY vc.revision ASC)::text
             FROM bifrost_server.workflow_checkpoint AS vc
             WHERE vc.run_id = wr.run_id
               AND vc.node_key IS NOT NULL),
            '[]'),
        wr.operation_key,
        wr.current_effect_scope,
        wr.staged_dispatch::text,
        wr.active_work_id,
        wr.started_at,
        wr.updated_at,
        wr.service_schema,
        wr.run_origin::text,
        wr.stop_decision_id
        """;

    /// <summary>Checks each newly leased intent against its service, generation and pinned deployment before committing the batch.</summary>
    internal static async Task<IReadOnlyList<Supervisor.SupervisedClaim>?> ReadGrantedCarriersAsync(
        WorkflowTransactionContext context, IReadOnlyList<AllocatedWorkGrant> grants,
        IReadOnlyCollection<HostActivationCheck> roles, CancellationToken cancellationToken)
    {
        var names = new string[grants.Count];
        var versions = new int[grants.Count];
        var scopes = new string[grants.Count];
        for (int n = 0; n < grants.Count; n++)
        {
            if (grants[n].Lease is not { } lease ||
                !CarrierIntent.TryReadKernelPayload(lease.Payload, out names[n], out versions[n], out scopes[n]) ||
                !CarrierIntent.TryReadKernelSelection(lease.Payload, out _))
            {
                return null;
            }
        }

        await using var cmd = new NpgsqlCommand(
            """
            SELECT g.idx, i.generation, r.deployment_id, r.graph_digest
            FROM unnest($1::text[], $2::uuid[], $3::text[], $4::integer[], $5::text[], $6::uuid[], $7::uuid[])
                 WITH ORDINALITY AS g(tenant, invocation, name, version, scope, work, lease, idx)
            JOIN bifrost_allocation.intent i ON i.tenant=g.tenant AND i.invocation_id=g.invocation
                AND i.scope=g.scope AND i.work_id=g.work AND i.lease_id=g.lease AND i.outcome_kind IS NULL
            JOIN bifrost_server.workflow_run r ON r.tenant=g.tenant AND r.workflow_name=g.name
                AND r.workflow_version=g.version AND r.scope=g.scope AND r.service_schema=$8
                AND r.status='Running' AND r.generation=i.generation AND (r.staged_dispatch->>'i')::uuid=g.invocation
            JOIN bifrost_allocation.generation gen ON gen.tenant=r.tenant AND gen.scope=r.scope AND gen.generation=r.generation
            ORDER BY g.idx
            """, context.Transaction.Connection, context.Transaction);
        cmd.Parameters.AddWithValue(grants.Select(g => g.Tenant).ToArray());
        cmd.Parameters.AddWithValue(grants.Select(g => g.InvocationId).ToArray());
        cmd.Parameters.AddWithValue(names);
        cmd.Parameters.AddWithValue(versions);
        cmd.Parameters.AddWithValue(scopes);
        cmd.Parameters.AddWithValue(grants.Select(g => g.WorkId).ToArray());
        cmd.Parameters.AddWithValue(grants.Select(g => g.Lease!.LeaseId).ToArray());
        cmd.Parameters.AddWithValue(context.Documents.DocumentStore.SchemaName);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        var claims = new List<Supervisor.SupervisedClaim>(grants.Count);
        while (await reader.ReadAsync(cancellationToken))
        {
            int index = claims.Count;
            if (reader.GetInt64(0) != index + 1 || !EmbeddedWorkflowKernelService.ServesRun(roles, reader.GetString(2), reader.GetString(3)))
            {
                return null;
            }

            var grant = grants[index];
            claims.Add(new(new(grant.Tenant, scopes[index], reader.GetInt64(1), grant.InvocationId), grant.WorkId, grant.Lease!.LeaseId));
        }

        return claims.Count == grants.Count ? claims : null;
    }

    internal static async Task<DateTimeOffset> DatabaseNowAsync(WorkflowTransactionContext context, CancellationToken cancellationToken)
    {
        await using var query = new NpgsqlCommand("SELECT clock_timestamp()", context.Transaction.Connection, context.Transaction);
        var timestamp = (DateTime)(await query.ExecuteScalarAsync(cancellationToken))!;
        return new DateTimeOffset(timestamp);
    }

    internal static async Task LockDeliveryAsync(NpgsqlTransaction transaction, Guid deliveryId, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", transaction.Connection, transaction);
        command.Parameters.AddWithValue($"workflow-delivery-{deliveryId:N}");
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<bool> HasStartCapacityAsync(
        NpgsqlTransaction transaction, string pool, string tenant, int poolCap, int tenantCap, CancellationToken cancellationToken)
    {
        var conn = transaction.Connection;
        await using (var poolLock = new NpgsqlCommand(
            "SELECT 1 FROM bifrost_allocation.pool WHERE pool = $1 FOR NO KEY UPDATE",
            conn,
            transaction))
        {
            poolLock.Parameters.AddWithValue(pool);
            await poolLock.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var capCmd = new NpgsqlCommand(
            """
            SELECT ($3::integer <= 0 OR count(*) < $3)
               AND ($4::integer <= 0 OR count(*) FILTER (WHERE tenant = $2) < $4)
            FROM (
                SELECT tenant FROM bifrost_allocation.workflow_pending WHERE pool = $1
                UNION ALL
                SELECT tenant FROM bifrost_server.workflow_queue
                WHERE pool = $1 AND queue_kind = 0 AND not_before IS NULL
            ) AS pending
            """,
            conn,
            transaction);
        capCmd.Parameters.AddWithValue(pool);
        capCmd.Parameters.AddWithValue(tenant);
        capCmd.Parameters.AddWithValue(poolCap);
        capCmd.Parameters.AddWithValue(tenantCap);
        return await capCmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>The caller holds the generation, run, pool, intent and reservation through admission inspection.</summary>
    internal static async Task ScheduleAdmissionAsync(
        WorkflowTransactionContext context, DurableAdmissionMessage message, TimeSpan? delay, bool capacityRetry,
        CancellationToken cancellationToken)
    {
        var address = message.Address;
        var token = Guid.NewGuid();
        await using var cmd = new NpgsqlCommand(
            """
            WITH sample AS MATERIALIZED (SELECT clock_timestamp() AS at)
            UPDATE bifrost_server.workflow_run AS r
            SET staged_dispatch = r.staged_dispatch || jsonb_build_object(
                'aw', CASE WHEN $7::interval IS NULL THEN
                               to_jsonb(regexp_replace(r.staged_dispatch->>'u', '(\.[0-9]{6})[0-9]', '\1')::timestamptz)
                           WHEN (r.staged_dispatch->>'u')::timestamptz <= least(i.deadline, sample.at + $7::interval)
                           THEN r.staged_dispatch->'u' ELSE to_jsonb(least(i.deadline, sample.at + $7::interval)) END,
                'at', $6::uuid, 'ac', $8::boolean)
            FROM bifrost_allocation.intent AS i CROSS JOIN sample
            WHERE r.tenant = $1 AND r.scope = $2 AND r.generation = $3 AND r.service_schema = $4
              AND r.status = 'Running' AND (r.staged_dispatch->>'i')::uuid = $5
              AND i.tenant = r.tenant AND i.invocation_id = $5 AND i.work_id IS NULL
            RETURNING r.staged_dispatch->>'aw'
            """, context.Transaction.Connection, context.Transaction);
        cmd.Parameters.AddWithValue(address.Tenant);
        cmd.Parameters.AddWithValue(address.Scope);
        cmd.Parameters.AddWithValue(address.Generation);
        cmd.Parameters.AddWithValue(context.Documents.DocumentStore.SchemaName);
        cmd.Parameters.AddWithValue(address.InvocationId);
        cmd.Parameters.AddWithValue(token);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = (object?)delay ?? DBNull.Value });
        cmd.Parameters.AddWithValue(capacityRetry);
        if (await cmd.ExecuteScalarAsync(cancellationToken) is string next)
        {
            var due = DateTimeOffset.Parse(next, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);
            await context.ScheduleTracedAsync(message with { WakeAt = due, WakeToken = token }, due);
            await context.ObserveWriteAsync("admission-retry", cancellationToken);
        }
    }

    internal static async Task<bool> AllowsCapacityWakeAsync(
        WorkflowTransactionContext context, DispatchAddress address, bool preserveScheduledWake, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(
            """
            SELECT NOT (staged_dispatch ? 'at') OR (NOT $6 AND (staged_dispatch->>'ac')::boolean)
            FROM bifrost_server.workflow_run
            WHERE tenant = $1 AND scope = $2 AND generation = $3 AND service_schema = $4
                AND status = 'Running' AND (staged_dispatch->>'i')::uuid = $5
            """, context.Transaction.Connection, context.Transaction);
        command.Parameters.AddWithValue(address.Tenant);
        command.Parameters.AddWithValue(address.Scope);
        command.Parameters.AddWithValue(address.Generation);
        command.Parameters.AddWithValue(context.Documents.DocumentStore.SchemaName);
        command.Parameters.AddWithValue(address.InvocationId);
        command.Parameters.AddWithValue(preserveScheduledWake);
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    internal static async Task<AdmissionStatus?> CheckManualAdmissionAsync(
        WorkflowTransactionContext context, DispatchAddress address, CancellationToken cancellationToken,
        string? deadlineUtc = null, TimeSpan? maximumWindow = null)
    {
        var tx = context.Transaction;
        var pending = await ReadManualIntentAsync(tx, address, cancellationToken);
        if (pending is not { Receipt: null } intent)
        {
            return null;
        }

        string? payload = await WorkflowKernel.ReadIntentPayloadAsync(tx, address, cancellationToken);
        if (!CarrierIntent.TryReadKernelPayload(payload, out string name, out int version, out string scope) || scope != address.Scope)
        {
            return AdmissionStatus.UnknownInvocation;
        }

        await using var cmd = new NpgsqlCommand(
            "SELECT expired, sampled_at FROM bifrost_server.inspect_admission_v1($1,$2,$3,$4,$5,$6,$7,$8)", tx.Connection, tx);
        cmd.Parameters.AddWithValue(context.Documents.DocumentStore.SchemaName);
        cmd.Parameters.AddWithValue(address.Tenant);
        cmd.Parameters.AddWithValue(address.Scope);
        cmd.Parameters.AddWithValue(address.Generation);
        cmd.Parameters.AddWithValue(address.InvocationId);
        cmd.Parameters.AddWithValue(name);
        cmd.Parameters.AddWithValue(version);
        cmd.Parameters.AddWithValue(intent.Pool);
        DateTimeOffset opened;
        await using (var row = await cmd.ExecuteReaderAsync(cancellationToken))
        {
            if (!await row.ReadAsync(cancellationToken))
            {
                return AdmissionStatus.UnknownInvocation;
            }

            opened = await row.GetFieldValueAsync<DateTimeOffset>(1, cancellationToken);
            if (!row.GetBoolean(0))
            {
                return maximumWindow is { } window &&
                    DateTimeOffset.TryParse(deadlineUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var deadline) &&
                    deadline - opened > window
                    ? AdmissionStatus.ReplayWindowTooLong : null;
            }
        }

        await DurableWorkflowDocuments.OpenCaseAsync(
            context, address, 0, nameof(AdmissionStatus.Expired), opened, cancellationToken);
        return AdmissionStatus.Expired;
    }

    internal static async Task<KernelRunSnapshot?> LockExpiredAdmissionAsync(
        WorkflowTransactionContext context, DispatchAddress address, CancellationToken cancellationToken)
    {
        var tx = context.Transaction;
        string? payload = await WorkflowKernel.ReadIntentPayloadAsync(tx, address, cancellationToken);
        if (!CarrierIntent.TryReadKernelPayload(payload, out string name, out int version, out string scope) || scope != address.Scope)
        {
            return null;
        }

        await using var cmd = new NpgsqlCommand("SELECT " + KernelRunProjectionColumns + " " + """
             FROM bifrost_server.workflow_run AS wr
             JOIN bifrost_allocation.intent AS i ON i.tenant = wr.tenant AND i.invocation_id = $6
               AND i.scope = wr.scope AND i.generation = wr.generation AND i.work_id IS NULL
             JOIN bifrost_allocation.reconciliation_case AS c ON c.service_schema = wr.service_schema
               AND c.case_id = $8 AND c.tenant = i.tenant AND c.invocation_id = i.invocation_id
               AND c.scope = i.scope AND c.generation = i.generation AND c.opened_at >= i.deadline AND c.revision = 0
             WHERE wr.tenant = $1 AND wr.workflow_name = $2 AND wr.workflow_version = $3
               AND wr.scope = $4 AND wr.generation = $5 AND wr.status = 'Running'
               AND (wr.staged_dispatch->>'i')::uuid = $6 AND wr.service_schema = $7
             FOR NO KEY UPDATE OF wr
             """, tx.Connection, tx);
        cmd.Parameters.AddWithValue(address.Tenant);
        cmd.Parameters.AddWithValue(name);
        cmd.Parameters.AddWithValue(version);
        cmd.Parameters.AddWithValue(scope);
        cmd.Parameters.AddWithValue(address.Generation);
        cmd.Parameters.AddWithValue(address.InvocationId);
        cmd.Parameters.AddWithValue(context.Documents.DocumentStore.SchemaName);
        cmd.Parameters.AddWithValue(WorkflowReconciliationDocument.Key(address.InvocationId, 0));
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken)
            ? ToRunSnapshot(await ReadStoredKernelRunColumnsAsync(reader, 0, cancellationToken)) : null;
    }

    internal static async Task<DateTimeOffset?> ReadAdmissionHoldAsync(
        NpgsqlTransaction tx, DispatchAddress address, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT a.parked_at FROM bifrost_server.workflow_admission_hold AS a
            JOIN bifrost_server.workflow_run AS r ON r.run_id = a.run_id AND r.generation = a.generation AND r.revision = a.revision
            WHERE a.tenant = $1 AND a.invocation_id = $2 AND a.scope = $3 AND a.generation = $4 AND a.recovered_at IS NULL
            """, tx.Connection, tx);
        cmd.Parameters.AddWithValue(address.Tenant);
        cmd.Parameters.AddWithValue(address.InvocationId);
        cmd.Parameters.AddWithValue(address.Scope);
        cmd.Parameters.AddWithValue(address.Generation);
        return await cmd.ExecuteScalarAsync(cancellationToken) is DateTime stamp ? new DateTimeOffset(stamp) : null;
    }

    internal static async Task<DurablePendingRecovery> RecoverAdmissionAsync(
        WorkflowTransactionContext context, string service, WorkflowRunIdentity run, Guid runId, DispatchAddress address,
        string actor, CancellationToken cancellationToken)
    {
        if (run.Tenant != address.Tenant || run.ActivationId is null || address.InvocationId == Guid.Empty)
        {
            return DurablePendingRecovery.Unavailable;
        }

        var tx = context.Transaction;
        await using var cmd = new NpgsqlCommand(
            "SELECT * FROM bifrost_server.recover_admission_v1($1,$2,$3,$4,$5,$6,$7,$8,$9)", tx.Connection, tx);
        cmd.Parameters.AddWithValue(service);
        cmd.Parameters.AddWithValue(run.Tenant);
        cmd.Parameters.AddWithValue(address.Scope);
        cmd.Parameters.AddWithValue(address.Generation);
        cmd.Parameters.AddWithValue(address.InvocationId);
        cmd.Parameters.AddWithValue(runId);
        cmd.Parameters.AddWithValue(run.ActivationId);
        cmd.Parameters.AddWithValue(run.GraphDigest);
        cmd.Parameters.AddWithValue(actor);
        List<DurableAdmissionMessage> wakes = [];
        await using (var reader = await cmd.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                if (reader.GetString(0) != "Queued")
                {
                    return reader.GetString(0) switch
                    {
                        "Expired" => DurablePendingRecovery.Expired,
                        "Full" => DurablePendingRecovery.Full,
                        "AlreadyQueued" => DurablePendingRecovery.AlreadyQueued,
                        _ => throw new InvalidOperationException("Unknown admission recovery result."),
                    };
                }

                wakes.Add(new(new(run.Tenant, reader.GetString(1), reader.GetInt64(2), reader.GetGuid(3)), WakeToken: reader.GetGuid(4)));
            }
        }

        if (wakes.Count == 0)
        {
            return DurablePendingRecovery.Unavailable;
        }

        foreach (var wake in wakes)
        {
            await context.SendTracedAsync(wake);
        }

        await context.ObserveWriteAsync("pending-admission-recovered", cancellationToken);
        return DurablePendingRecovery.Queued;
    }

    /// <summary>
    /// Records the review edge while retaining the visit for the operator's decision. The caller already locked the
    /// generation and run. Locking the exact review receipt before sampling the clock fences a concurrent decision.
    /// </summary>
    internal static async Task<bool> RecordManualReviewAsync(
        WorkflowTransactionContext context, WorkflowRunIdentity run, int revision, OutcomeNotification notice,
        JsonElement state, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(
            """
            WITH receipt AS MATERIALIZED (
                SELECT i.invocation_id FROM bifrost_allocation.intent AS i
                WHERE i.tenant = $1 AND i.invocation_id = $2 AND i.work_id = $3 AND i.revision = $4
                  AND i.scope = $5 AND i.generation = $6 AND i.outcome_kind = $7 AND i.lease_id IS NULL
                FOR UPDATE
            ), sample AS MATERIALIZED (
                SELECT invocation_id, clock_timestamp() AS at FROM receipt
            ), changed AS (
                UPDATE bifrost_server.workflow_run AS r
                SET revision = r.revision + 1, updated_at = s.at,
                    staged_dispatch = r.staged_dispatch || jsonb_build_object('reviewRevision', $4::bigint)
                FROM sample AS s
                WHERE r.tenant = $1 AND r.workflow_name = $8 AND r.workflow_version = $9 AND r.scope = $5
                  AND r.generation = $6 AND r.revision = $10 AND r.service_schema = $11
                  AND r.status = 'Running' AND r.lease_id IS NULL AND r.active_work_id IS NULL
                  AND (r.staged_dispatch->>'i')::uuid = s.invocation_id
                  AND coalesce((r.staged_dispatch->>'reviewRevision')::bigint, 0) < $4
                RETURNING r.run_id, r.revision, r.generation, r.current_node, r.current_effect_scope, r.staged_dispatch, r.updated_at
            )
            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            SELECT r.run_id, r.revision, r.generation, r.current_node, r.current_effect_scope, $12::jsonb,
                   c.loop_iterations, r.staged_dispatch, r.updated_at
            FROM changed AS r
            JOIN bifrost_server.workflow_checkpoint AS c ON c.run_id = r.run_id AND c.revision = $10
            """, context.Transaction.Connection, context.Transaction);
        command.Parameters.AddWithValue(run.Tenant);
        command.Parameters.AddWithValue(notice.Address.InvocationId);
        command.Parameters.AddWithValue(notice.WorkId);
        command.Parameters.AddWithValue(notice.Revision);
        command.Parameters.AddWithValue(run.Scope);
        command.Parameters.AddWithValue(run.Generation);
        command.Parameters.AddWithValue((short)AllocationOutcomeKind.ReviewRequired);
        command.Parameters.AddWithValue(run.Workflow.Name);
        command.Parameters.AddWithValue(run.Workflow.Version);
        command.Parameters.AddWithValue(revision);
        command.Parameters.AddWithValue(context.Documents.DocumentStore.SchemaName);
        command.Parameters.AddWithValue(state.GetRawText());
        return await command.ExecuteNonQueryAsync(cancellationToken) == 1;
    }

    internal static async Task<(string Pool, AllocationReceipt? Receipt)?> ReadManualIntentAsync(
        NpgsqlTransaction transaction, DispatchAddress address, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(
            """
            SELECT pool, work_id, admitted_at, payload
            FROM bifrost_allocation.intent
            WHERE tenant = $1 AND invocation_id = $2 AND scope = $3 AND generation = $4
            """, transaction.Connection, transaction);
        command.Parameters.AddWithValue(address.Tenant);
        command.Parameters.AddWithValue(address.InvocationId);
        command.Parameters.AddWithValue(address.Scope);
        command.Parameters.AddWithValue(address.Generation);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken) || await reader.IsDBNullAsync(3, cancellationToken) ||
            !CarrierIntent.TryReadKernelSelection(reader.GetString(3), out _))
        {
            return null;
        }

        return (reader.GetString(0), await reader.IsDBNullAsync(1, cancellationToken) ? null :
            new AllocationReceipt(address.InvocationId, reader.GetGuid(1), await reader.GetFieldValueAsync<DateTimeOffset>(2, cancellationToken)));
    }

    internal const string ReadKernelRunByKeySql =
        "SELECT " + KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_run AS wr
        WHERE wr.tenant = $1
          AND wr.workflow_name = $2
          AND wr.workflow_version = $3
          AND wr.scope = $4
        """;

    private const string ReadKernelRunByGenerationSql =
        "SELECT " + KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_run_generations AS wr
        WHERE wr.tenant = $1
          AND wr.workflow_name = $2
          AND wr.workflow_version = $3
          AND wr.scope = $4 AND wr.generation = $5
        """;

    private const string ReadKernelRunByRunIdSql =
        "SELECT " + KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_run_generations AS wr
        WHERE wr.service_schema = $1
          AND wr.tenant = $2
          AND wr.scope = $3
          AND wr.run_id = $4
        """;

    private const string ReadKernelRunByDeliveryIdSql =
        "SELECT " + KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_run_generations AS wr
        WHERE wr.service_schema = $1
          AND wr.tenant = $2
          AND wr.workflow_name = $3
          AND wr.workflow_version = $4
          AND wr.run_origin->>'d' = $5
        LIMIT 1
        """;

    private const string HasNewerKernelRunInScopeSql = """
        SELECT EXISTS (
            SELECT 1
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = $1
              AND wr.scope = $2
              AND wr.generation > $3)
        """;

    private const string HasKernelRunForServiceScopeSql = """
        SELECT EXISTS (
            SELECT 1
            FROM bifrost_server.workflow_run_generations AS wr
            WHERE wr.service_schema = $1
              AND wr.tenant = $2
              AND wr.scope = $3
              AND wr.generation = $4)
        """;

    private const string ReadKernelCheckpointsSql = """
        SELECT wc.revision,
               wc.generation,
               wc.node_key,
               COALESCE(wc.effect_scope, ''),
               wc.state_envelope::text,
               wc.loop_iterations::text,
               wc.staged_dispatch::text,
               wc.recorded_at
        FROM bifrost_server.workflow_run AS wr
        JOIN bifrost_server.workflow_checkpoint AS wc
          ON wc.run_id = wr.run_id
        WHERE wr.tenant = $1
          AND wr.workflow_name = $2
          AND wr.workflow_version = $3
          AND wr.scope = $4
          AND wc.node_key IS NOT NULL
          AND wc.revision > $5
        ORDER BY wc.revision ASC
        LIMIT $6
        """;

    private const string ProbeObservedScopeModesSql = """
        SELECT
            (CASE WHEN EXISTS (
                SELECT 1
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.service_schema = $1
                  AND wr.workflow_name = $2
                  AND wr.workflow_version = $3
                  AND wr.scope LIKE 'workflow-start-%'
                LIMIT 1) THEN 1 ELSE 0 END)
          | (CASE WHEN EXISTS (
                SELECT 1
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.service_schema = $1
                  AND wr.workflow_name = $2
                  AND wr.workflow_version = $3
                  AND wr.operation_key IS NOT NULL
                  AND wr.scope = wr.operation_key
                  AND wr.scope NOT LIKE 'workflow-start-%'
                LIMIT 1) THEN 2 ELSE 0 END)
          | (CASE WHEN EXISTS (
                SELECT 1
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.service_schema = $1
                  AND wr.workflow_name = $2
                  AND wr.workflow_version = $3
                  AND (wr.operation_key IS NULL OR wr.scope <> wr.operation_key)
                  AND wr.scope NOT LIKE 'workflow-start-%'
                LIMIT 1) THEN 4 ELSE 0 END)
        """;

    private const string ReadOpenInspectedKernelRunsSql =
        "SELECT " + KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_run AS wr
        WHERE wr.service_schema = $1
          AND wr.workflow_name = $2
          AND wr.workflow_version = $3
          AND ($4::text IS NULL OR wr.tenant = $4)
          AND POSITION(E'\x1ffork:' IN wr.scope) = 0
          AND wr.status IN ('Running', 'Waiting', 'Paused')
        ORDER BY wr.started_at DESC
        LIMIT $5
        """;

    private const string ReadClosedInspectedKernelRunsSql =
        "SELECT " + KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_run AS wr
        WHERE wr.service_schema = $1
          AND wr.workflow_name = $2
          AND wr.workflow_version = $3
          AND ($4::text IS NULL OR wr.tenant = $4)
          AND POSITION(E'\x1ffork:' IN wr.scope) = 0
          AND wr.status NOT IN ('Running', 'Waiting', 'Paused')
        ORDER BY wr.started_at DESC
        LIMIT $5
        """;

    private const string ReadUnfinishedKernelRunsForCensusSql = """
        SELECT wr.deployment_id,
               wr.graph_digest,
               wr.workflow_name,
               wr.workflow_version,
               wr.current_node
        FROM bifrost_server.workflow_run AS wr
        WHERE wr.service_schema = $1
          AND POSITION(E'\x1ffork:' IN wr.scope) = 0
          AND wr.status IN ('Running', 'Waiting', 'Paused')
          AND wr.current_node IS NOT NULL
          AND ($2::text IS NULL OR wr.tenant = $2)
          AND ($3::text IS NULL OR wr.deployment_id = $3)
        """;

    private const string ReadActiveKernelSlotByWorkIdSql =
        "SELECT s.pool, s.work_id, s.invocation_id, s.taken_at, wr.lease_id, wr.lease_expires_at, " +
        "(wr.lease_id IS NOT NULL AND wr.lease_expires_at > clock_timestamp()) AS live_lease, wr.attempt, " +
        KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_slot AS s
        JOIN bifrost_server.workflow_run AS wr
          ON wr.tenant = s.tenant
         AND wr.workflow_name = s.workflow_name
         AND wr.workflow_version = s.workflow_version
         AND wr.scope = s.scope
        WHERE s.tenant = $1
          AND s.work_id = $2
          AND wr.service_schema = $3
          AND wr.active_work_id = s.work_id
          AND wr.status = 'Running'
        """;

    private const string ReadActiveKernelSlotByInvocationIdSql =
        "SELECT s.pool, s.work_id, s.invocation_id, s.taken_at, wr.lease_id, wr.lease_expires_at, " +
        "(wr.lease_id IS NOT NULL AND wr.lease_expires_at > clock_timestamp()) AS live_lease, wr.attempt, " +
        KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_slot AS s
        JOIN bifrost_server.workflow_run AS wr
          ON wr.tenant = s.tenant
         AND wr.workflow_name = s.workflow_name
         AND wr.workflow_version = s.workflow_version
         AND wr.scope = s.scope
        WHERE s.tenant = $1
          AND wr.service_schema = $2
          AND wr.status = 'Running'
          AND wr.active_work_id = s.work_id
          AND ((wr.staged_dispatch IS NOT NULL AND wr.staged_dispatch->>'i' = $4)
               OR (wr.staged_dispatch IS NULL AND s.invocation_id = $3))
        LIMIT 1
        """;

    private const string ReadParkedRetryKernelWorkByWorkIdSql =
        "SELECT wq.pool, wq.invocation_id, wq.queued_at, wr.attempt, " +
        KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_queue AS wq
        JOIN bifrost_server.workflow_run AS wr
          ON wr.tenant = wq.tenant
         AND wr.workflow_name = wq.workflow_name
         AND wr.workflow_version = wq.workflow_version
         AND wr.scope = wq.scope
        WHERE wq.tenant = $1
          AND wq.queue_kind = 1
          AND wr.service_schema = $2
          AND wr.active_work_id = $3
          AND wr.status = 'Waiting'
          AND wr.lease_id IS NULL
        LIMIT 1
        """;

    private const string ReadQueuedKernelWorkByInvocationIdSql =
        "SELECT wq.pool, wq.invocation_id, wq.queued_at, wq.queue_kind, wr.attempt, " +
        KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_queue AS wq
        JOIN bifrost_server.workflow_run AS wr
          ON wr.tenant = wq.tenant
         AND wr.workflow_name = wq.workflow_name
         AND wr.workflow_version = wq.workflow_version
         AND wr.scope = wq.scope
        WHERE wq.tenant = $1
          AND wr.service_schema = $2
          AND wr.lease_id IS NULL
          AND ((wq.queue_kind IN (0, 3) AND wr.status = 'Running' AND wr.active_work_id IS NULL)
               OR (wq.queue_kind = 1 AND wr.status = 'Waiting' AND wr.active_work_id IS NOT NULL))
          AND (wq.invocation_id = $3 OR wr.staged_dispatch->>'i' = $4)
        LIMIT 1
        """;

    private const string ReadCheckpointKernelWorkByInvocationIdSql =
        "SELECT wc.revision, wc.node_key, wc.state_envelope::text, wc.staged_dispatch::text, wc.recorded_at, " +
        "(SELECT later_cp.node_key FROM bifrost_server.workflow_checkpoint AS later_cp WHERE later_cp.run_id = wr.run_id AND later_cp.revision > wc.revision AND later_cp.node_key IS NOT NULL ORDER BY later_cp.revision ASC LIMIT 1) AS next_step_node, " +
        "(SELECT (next_cp.staged_dispatch->>'po')::int FROM bifrost_server.workflow_checkpoint AS next_cp WHERE next_cp.run_id = wr.run_id AND next_cp.revision = wc.revision + 1) AS recorded_prev_outcome, " +
        "stop_ev.actor, stop_ev.reason, stop_ev.recorded_at, stop_ev.target_deployment_id, " +
        KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_checkpoint AS wc
        JOIN bifrost_server.workflow_run_generations AS wr
          ON wr.run_id = wc.run_id
        LEFT JOIN LATERAL (
            SELECT oe.actor, oe.reason, oe.recorded_at, oe.target_deployment_id
            FROM bifrost_server.workflow_operator_event AS oe
            WHERE wr.stop_decision_id IS NOT NULL
              AND oe.tenant = wr.tenant
              AND oe.workflow_name = wr.workflow_name
              AND oe.workflow_version = wr.workflow_version
              AND oe.scope = wr.scope
              AND oe.action = 'WorkStop'
              AND oe.prior_generation = wr.generation
              AND oe.revision = wc.revision
            ORDER BY oe.event_id DESC
            LIMIT 1
        ) AS stop_ev ON true
        WHERE wr.tenant = $1
          AND wr.service_schema = $2
          AND wc.node_key IS NOT NULL
          AND wc.staged_dispatch->>'i' = $3
        LIMIT 1
        """;

    private const string ReadStoppedKernelWorkByWorkIdSql =
        "SELECT oe.actor, oe.reason, oe.recorded_at, oe.revision, oe.target_deployment_id, wr.attempt, " +
        KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_operator_event AS oe
        JOIN bifrost_server.workflow_run AS wr
          ON wr.tenant = oe.tenant
         AND wr.workflow_name = oe.workflow_name
         AND wr.workflow_version = oe.workflow_version
         AND wr.scope = oe.scope
         AND wr.generation = oe.prior_generation
        WHERE oe.tenant = $1
          AND oe.action = 'WorkStop'
          AND oe.target_node = $2
          AND wr.service_schema = $3
        ORDER BY oe.event_id DESC
        LIMIT 1
        """;

    private const string ReadSettledKernelWorkByWorkIdSql =
        "SELECT cp.revision, cp.node_key, cp.state_envelope::text, cp.staged_dispatch::text, cp.effect_scope, wr.attempt, " +
        KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_run AS wr
        JOIN LATERAL (
            SELECT wc.revision, wc.node_key, wc.state_envelope, wc.staged_dispatch, wc.effect_scope
            FROM bifrost_server.workflow_checkpoint AS wc
            WHERE wc.run_id = wr.run_id
              AND wc.node_key IS NOT NULL
            ORDER BY wc.revision DESC
            LIMIT 1
        ) AS cp ON true
        WHERE wr.tenant = $1
          AND wr.service_schema = $2
          AND wr.active_work_id = $3
          AND wr.status NOT IN ('Running', 'Waiting', 'Paused')
        LIMIT 1
        """;

    private const string SearchKernelSlotsSql =
        "SELECT s.pool, s.work_id, s.invocation_id, s.taken_at, wr.lease_id, wr.lease_expires_at, " +
        "(wr.lease_id IS NOT NULL AND wr.lease_expires_at > clock_timestamp()) AS live_lease, wr.attempt, " +
        KernelRunProjectionColumns + """
         FROM bifrost_server.workflow_slot AS s
        JOIN bifrost_server.workflow_run AS wr
          ON wr.tenant = s.tenant
         AND wr.workflow_name = s.workflow_name
         AND wr.workflow_version = s.workflow_version
         AND wr.scope = s.scope
        WHERE s.tenant = $1
          AND wr.service_schema = $2
          AND wr.status = 'Running'
          AND wr.active_work_id = s.work_id
          AND s.taken_at >= $3
          AND s.taken_at < $4
          AND ($5::text IS NULL OR (s.scope = $5 AND wr.generation = $6)
               OR (wr.generation = 1 AND s.scope = ANY($11)))
          AND ($7::text IS NULL OR s.pool = $7)
          AND ($9::timestamptz IS NULL OR CASE WHEN $5::text IS NULL
               THEN (s.taken_at, s.work_id) < ($9::timestamptz, $10::uuid)
               ELSE (s.taken_at, s.work_id) > ($9::timestamptz, $10::uuid) END)
        ORDER BY CASE WHEN $5::text IS NOT NULL THEN s.taken_at END,
                 CASE WHEN $5::text IS NOT NULL THEN s.work_id END,
                 s.taken_at DESC, s.work_id DESC
        LIMIT $8
        """;

    private const string CheckWorkflowSchemaSql = """
        SELECT EXISTS (
            SELECT 1
            FROM pg_attribute
            WHERE attrelid = to_regclass('bifrost_server.workflow_checkpoint')
              AND attname = 'run_id'
              AND NOT attisdropped)
        """;

    /// <summary>
    /// Reads one <c>clock_timestamp()</c> sample at the start of the embedded host. The host plans with the database
    /// clock (U-16), and this sample is the first one it has before any kernel call returns a later sample.
    /// </summary>
    internal static async Task<DateTimeOffset> ReadDatabaseTimeAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("SELECT clock_timestamp()", connection);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        _ = await reader.ReadAsync(cancellationToken);
        return await reader.GetFieldValueAsync<DateTimeOffset>(0, cancellationToken);
    }

    internal static void MarkWorkflowSchemaReady(NpgsqlDataSource dataSource)
    {
        var state = SchemaPresenceCache.GetOrCreateValue(dataSource);
        Volatile.Write(ref state.Value, 1);
    }

    internal static async ValueTask<bool> IsWorkflowSchemaPresentAsync(
        NpgsqlDataSource dataSource,
        CancellationToken cancellationToken)
    {
        var state = SchemaPresenceCache.GetOrCreateValue(dataSource);
        if (Volatile.Read(ref state.Value) == 1)
        {
            return true;
        }

        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        return await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken);
    }

    internal static async ValueTask<bool> IsWorkflowSchemaPresentAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(CheckWorkflowSchemaSql, connection, transaction);
        return await cmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    internal static async ValueTask<bool> IsWorkflowSchemaPresentAsync(
        NpgsqlDataSource? dataSource,
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        CancellationToken cancellationToken)
    {
        if (dataSource is null)
        {
            return await IsWorkflowSchemaPresentAsync(connection, transaction, cancellationToken);
        }

        var state = SchemaPresenceCache.GetOrCreateValue(dataSource);
        if (Volatile.Read(ref state.Value) == 1)
        {
            return true;
        }

        bool exists = await IsWorkflowSchemaPresentAsync(connection, transaction, cancellationToken);
        if (exists)
        {
            Volatile.Write(ref state.Value, 1);
        }

        return exists;
    }

    internal static async ValueTask<StoredKernelRunRow?> TryReadKernelRunAsync(
        NpgsqlDataSource? dataSource,
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken,
        long? generation = null)
    {
        if (!await IsWorkflowSchemaPresentAsync(dataSource, connection, transaction, cancellationToken))
        {
            return null;
        }

        await using var cmd = new NpgsqlCommand(generation.HasValue ? ReadKernelRunByGenerationSql : ReadKernelRunByKeySql, connection, transaction);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(workflowVersion);
        cmd.Parameters.AddWithValue(scope);
        if (generation.HasValue)
        {
            cmd.Parameters.AddWithValue(generation.Value);
        }

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return await ReadStoredKernelRunColumnsAsync(reader, 0, cancellationToken);
    }

    internal static async ValueTask<StoredKernelRunRow?> TryReadKernelRunAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken,
        long? generation = null)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        return await TryReadKernelRunAsync(dataSource, conn, null, tenant, workflowName, workflowVersion, scope, cancellationToken, generation);
    }

    internal static async Task<(Guid Invocation, long Revision)?> ReadPublicationSourceAsync(
        NpgsqlTransaction tx, string serviceSchema, WorkflowRunIdentity run, CancellationToken cancellationToken)
    {
        if (run.ActivationId is null)
        {
            return null;
        }

        await using var cmd = new NpgsqlCommand(
            """
            SELECT (cp.staged_dispatch->>'i')::uuid, r.revision
            FROM bifrost_server.workflow_run_generations AS r
            JOIN bifrost_server.workflow_checkpoint AS cp ON cp.run_id = r.run_id
                AND cp.generation = r.generation AND cp.revision = r.revision - 1
            WHERE r.tenant = $1 AND r.scope = $2 AND r.workflow_name = $3 AND r.workflow_version = $4
                AND r.generation = $5 AND r.service_schema = $6 AND r.graph_digest = $7 AND r.deployment_id = $8
                AND r.status = 'Succeeded' AND r.current_node IS NULL AND r.active_work_id IS NULL
                AND cp.staged_dispatch->>'i' IS NOT NULL
            """, tx.Connection, tx);
        cmd.Parameters.AddWithValue(run.Tenant);
        cmd.Parameters.AddWithValue(run.Scope);
        cmd.Parameters.AddWithValue(run.Workflow.Name);
        cmd.Parameters.AddWithValue(run.Workflow.Version);
        cmd.Parameters.AddWithValue(run.Generation);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(run.GraphDigest);
        cmd.Parameters.AddWithValue(run.ActivationId);
        await using var row = await cmd.ExecuteReaderAsync(cancellationToken);
        return await row.ReadAsync(cancellationToken) ? (row.GetGuid(0), row.GetInt32(1)) : null;
    }

    internal static async Task<IReadOnlyList<WorkflowRunIdentity>> ReadChildIdentitiesAsync(
        DurableRecordStore store, WorkflowRunIdentity parent, CancellationToken cancellationToken)
    {
        await using var query = store.DataSource.CreateCommand(
            """
            SELECT c.scope, c.generation, c.workflow_name, c.workflow_version, c.graph_digest, c.deployment_id
            FROM bifrost_server.workflow_run_generations p
            JOIN bifrost_server.workflow_child_link l ON l.parent_run_id = p.run_id AND l.parent_generation = p.generation
            JOIN bifrost_server.workflow_run_generations c ON c.tenant = l.parent_tenant AND c.scope = l.child_scope
                AND c.workflow_name = l.child_workflow_name AND c.workflow_version = l.child_workflow_version
                AND c.generation = l.child_generation AND c.service_schema = l.service_schema
            WHERE p.tenant = $1 AND p.workflow_name = $2 AND p.workflow_version = $3 AND p.scope = $4
                AND p.generation = $5 AND p.graph_digest = $6 AND ($7 IS NULL OR p.deployment_id = $7)
                AND p.service_schema = $8 AND l.service_schema = p.service_schema AND l.parent_tenant = p.tenant
            ORDER BY l.parent_revision, l.call_id
            """);
        query.Parameters.AddWithValue(parent.Tenant);
        query.Parameters.AddWithValue(parent.Workflow.Name);
        query.Parameters.AddWithValue(parent.Workflow.Version);
        query.Parameters.AddWithValue(parent.Scope);
        query.Parameters.AddWithValue(parent.Generation);
        query.Parameters.AddWithValue(parent.GraphDigest);
        query.Parameters.AddWithValue(NpgsqlDbType.Text, (object?)parent.ActivationId ?? DBNull.Value);
        query.Parameters.AddWithValue(store.SchemaName);
        await using var reader = await query.ExecuteReaderAsync(cancellationToken);
        var children = new List<WorkflowRunIdentity>();
        while (await reader.ReadAsync(cancellationToken))
        {
            children.Add(new WorkflowRunIdentity(parent.Tenant, reader.GetString(0), reader.GetInt64(1),
                new VersionedKey(reader.GetString(2), reader.GetInt32(3)), reader.GetString(4))
            {
                ActivationId = reader.GetString(5),
            });
        }

        return children;
    }

    internal static async ValueTask<DispatchVisit> ReadDispatchVisitAsync(
        DurableRecordStore store, ResolvedKernelWork work, DispatchIntent intent, CancellationToken cancellationToken)
    {
        await using var query = store.DataSource.CreateCommand(
            """
            SELECT work_id, revision, outcome_kind::integer,
                   EXISTS (SELECT 1 FROM bifrost_allocation.reconciliation_case AS c
                           WHERE c.service_schema = $5 AND c.case_id = $6 AND c.opened_at >= i.deadline),
                   EXISTS (SELECT 1 FROM bifrost_allocation.generation AS g WHERE g.tenant=$1 AND g.scope=$3 AND g.generation>$4),
                   EXISTS (SELECT 1 FROM bifrost_server.workflow_compensation_receipt AS r
                           WHERE r.compensation_id=$7 AND r.service_schema=$5 AND r.tenant=$1 AND r.invocation_id=$2
                             AND r.scope=$3 AND r.generation=$4 AND r.work_id=i.work_id)
            FROM bifrost_allocation.intent AS i
            WHERE tenant = $1 AND invocation_id = $2 AND scope = $3 AND generation = $4
            UNION ALL
            SELECT NULL::uuid, 0::bigint, NULL::integer, true, false, false FROM bifrost_server.workflow_admission_hold
            WHERE tenant = $1 AND invocation_id = $2 AND scope = $3 AND generation = $4 AND recovered_at IS NULL
            """);
        query.Parameters.AddWithValue(intent.Run.Tenant);
        query.Parameters.AddWithValue(intent.InvocationId);
        query.Parameters.AddWithValue(intent.Run.Scope);
        query.Parameters.AddWithValue(intent.Run.Generation);
        query.Parameters.AddWithValue(store.SchemaName);
        query.Parameters.AddWithValue(WorkflowReconciliationDocument.Key(intent.InvocationId, 0));
        query.Parameters.AddWithValue(DurableCoordinator.CompensationIdentity("visit", intent.Run.Tenant, intent.InvocationId));
        await using var reader = await query.ExecuteReaderAsync(cancellationToken);
        if (await reader.ReadAsync(cancellationToken))
        {
            Guid? id = await reader.IsDBNullAsync(0, cancellationToken) ? null : reader.GetGuid(0);
            var phase = id is null && work.RunRow.Status == "Cancelled" ? DispatchPhase.Completed :
                reader.GetBoolean(3) ? DispatchPhase.AwaitingReview :
                id is null ? DispatchPhase.AwaitingAdmission :
                await reader.IsDBNullAsync(2, cancellationToken) ? DispatchPhase.AwaitingOutcome :
                reader.GetInt32(2) == (int)AllocationOutcomeKind.ReviewRequired ? DispatchPhase.AwaitingReview : DispatchPhase.Completed;
            bool resumed = work.RunRow.Revision > work.StepRevision || work.RunRow.Status == "ReviewRequired";
            if (id.HasValue && !resumed && phase != DispatchPhase.AwaitingReview)
            {
                phase = DispatchPhase.AwaitingOutcome;
            }

            if (!resumed && reader.GetBoolean(4))
            {
                phase = DispatchPhase.Superseded;
            }

            return new DispatchVisit(intent, phase, id, resumed ? reader.GetInt64(1) : 0,
                reader.GetBoolean(5) || (resumed && !await reader.IsDBNullAsync(2, cancellationToken) && reader.GetInt32(2) == (int)AllocationOutcomeKind.Cancelled));
        }

        var state = work.TerminalOutcome switch
        {
            AllocationOutcomeKind.ReviewRequired => DispatchPhase.AwaitingReview,
            not null => DispatchPhase.Completed,
            _ when work.RunRow.ActiveWorkId is not null => DispatchPhase.AwaitingOutcome,
            _ => DispatchPhase.AwaitingAdmission,
        };
        return new DispatchVisit(intent, state, work.RunRow.ActiveWorkId);
    }

    internal static async ValueTask<StoredKernelRunRow?> TryReadKernelRunByRunIdAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string serviceSchema,
        string tenant,
        string scope,
        Guid runId,
        CancellationToken cancellationToken)
    {
        if (!await IsWorkflowSchemaPresentAsync(connection, transaction, cancellationToken))
        {
            return null;
        }

        await using var cmd = new NpgsqlCommand(ReadKernelRunByRunIdSql, connection, transaction);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(scope);
        cmd.Parameters.AddWithValue(runId);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return await ReadStoredKernelRunColumnsAsync(reader, 0, cancellationToken);
    }

    internal static async ValueTask<StoredKernelRunRow?> TryReadKernelRunByDeliveryIdAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string tenant,
        string workflowName,
        int workflowVersion,
        Guid deliveryId,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        return await TryReadKernelRunByDeliveryIdOnConnectionAsync(
            dataSource, conn, null, serviceSchema, tenant, workflowName, workflowVersion, deliveryId, cancellationToken);
    }

    internal static async ValueTask<StoredKernelRunRow?> TryReadKernelRunByDeliveryIdOnConnectionAsync(
        NpgsqlDataSource dataSource,
        NpgsqlConnection conn,
        NpgsqlTransaction? transaction,
        string serviceSchema,
        string tenant,
        string workflowName,
        int workflowVersion,
        Guid deliveryId,
        CancellationToken cancellationToken)
    {
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, transaction, cancellationToken))
        {
            return null;
        }

        await using var cmd = new NpgsqlCommand(ReadKernelRunByDeliveryIdSql, conn, transaction);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(workflowVersion);
        cmd.Parameters.AddWithValue(deliveryId.ToString("D"));

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return await ReadStoredKernelRunColumnsAsync(reader, 0, cancellationToken);
    }

    internal sealed record CancellationPlan(int Revision, string Pool, KernelRollbackStep? Step, bool Refused);

    /// <summary>Evaluates compensation outside the transaction. The revision guards the ledger and dispatch at commit.</summary>
    internal static async Task<CancellationPlan?> PlanCancellationAsync(
        WorkflowTransactions transactions, WorkflowActivationCatalog activations, DurableDispatchRoutes routes,
        WorkflowRunIdentity run, Guid decision, string actor, string reason, bool compensate, CancellationToken cancellationToken)
    {
        var source = transactions.DataSource;
        var row = await TryReadKernelRunAsync(source, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, cancellationToken, run.Generation);
        if (row is null || row.ServiceSchema != transactions.DocumentStore.SchemaName || ToRunSnapshot(row).Run != run)
        {
            return null;
        }

        var unchanged = new CancellationPlan(row.Revision, string.Empty, null, true);
        if (row.Status is not ("Running" or "Waiting") || ToRunSnapshot(row).Rollback is not null)
        {
            return unchanged;
        }

        var pending = await ReadPendingKernelLedgerAsync(source, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, cancellationToken);
        if (pending.Count == 0)
        {
            return unchanged with { Refused = false };
        }

        var now = row.UpdatedAt;
        var origin = row.Origin is null ? null : JsonSerializer.Serialize(row.Origin, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
        if (!compensate || DurableCoordinator.CreateKernelExecutionStatic(activations, run, origin, now) is not { } execution)
        {
            return unchanged;
        }

        string pool = ResolveDefaultKernelPool(transactions, activations, run);
        var step = PlanKernelRollbackStep(execution, routes, pool, run, row.Revision, ParseState(row.StateJson),
            ParseLoopsJson(row.LoopsJson), pending, new KernelRollbackIdentity(decision, actor, reason, "Cancelled"), now);
        return new(row.Revision, pool, step, false);
    }

    /// <summary>After generation, lock the current run and its carrier before deciding whether cancellation can win.</summary>
    internal static async Task<StoredKernelRunRow?> ApplyCancellationAsync(
        WorkflowTransactionContext context, WorkflowTransactions transactions, WorkflowRunIdentity run,
        long active, Guid decision, string actor, string reason, CancellationPlan? plan, CancellationToken token,
        Action<KernelAppliedTransitionOutcome>? onRollback = null)
    {
        var tx = context.Transaction;
        string schema = transactions.DocumentStore.SchemaName;
        if (plan is null)
        {
            return null;
        }

        if (active == run.Generation)
        {
            await using var locked = new NpgsqlCommand(
                "SELECT 1 FROM bifrost_server.workflow_run WHERE run_id=$1 AND service_schema=$2 FOR NO KEY UPDATE",
                tx.Connection, tx);
            locked.Parameters.AddWithValue(DurableWorkflowRunReader.Key(run));
            locked.Parameters.AddWithValue(schema);
            await locked.ExecuteScalarAsync(token);
        }

        var row = await ReadAsync();
        if (row is null || row.ServiceSchema != schema || ToRunSnapshot(row).Run != run)
        {
            return null;
        }

        if (active != run.Generation || row.Revision != plan.Revision || plan.Refused || row.Status is not ("Running" or "Waiting"))
        {
            return row;
        }

        DateTimeOffset? carrierExpiry = null;
        if (ToRunSnapshot(row).CurrentInvocation is { } invocation)
        {
            await using var inspect = new NpgsqlCommand(
                """
                SELECT outcome_kind IS NOT NULL OR external_recheck_at IS NOT NULL, ever_leased IS TRUE,
                       work_id, lease_id, lease_expires_at
                FROM bifrost_allocation.intent
                WHERE tenant=$1 AND invocation_id=$2 AND scope=$3 AND generation=$4
                FOR UPDATE
                """, tx.Connection, tx);
            inspect.Parameters.AddWithValue(run.Tenant);
            inspect.Parameters.AddWithValue(invocation);
            inspect.Parameters.AddWithValue(run.Scope);
            inspect.Parameters.AddWithValue(run.Generation);
            await using var reader = await inspect.ExecuteReaderAsync(token);
            if (await reader.ReadAsync(token))
            {
                if (reader.GetBoolean(0))
                {
                    return row;
                }

                bool leased = !await reader.IsDBNullAsync(3, token);
                if (reader.GetBoolean(1) || leased)
                {
                    if (plan.Step is not null || !leased || await reader.IsDBNullAsync(2, token) || await reader.IsDBNullAsync(4, token) ||
                        transactions.EmbeddedKernel?.OwnsActiveCarrier(new(run.Tenant, run.Scope, run.Generation, invocation),
                            reader.GetGuid(2), reader.GetGuid(3)) != true)
                    {
                        return row;
                    }

                    carrierExpiry = await reader.GetFieldValueAsync<DateTimeOffset>(4, token);
                }
            }
        }

        if (row.Status == "Waiting" && ToRunSnapshot(row).CursorId is { } cursor)
        {
            await using var drain = new NpgsqlCommand(
                """
                WITH members AS MATERIALIZED (
                    SELECT l.terminal_outcome FROM bifrost_server.workflow_child_link AS l
                    WHERE l.parent_run_id=$1 AND l.wait_id=$2 AND l.parent_revision=$3 AND l.consumed_by_wait_id IS NULL
                    ORDER BY l.call_id FOR UPDATE
                )
                UPDATE bifrost_server.workflow_child_wait AS w
                SET draining=true
                WHERE w.parent_run_id=$1 AND w.wait_id=$2 AND w.parent_revision=$3 AND w.resolved_at IS NULL
                    AND NOT w.draining AND EXISTS (SELECT 1 FROM members WHERE terminal_outcome IS NULL)
                """, tx.Connection, tx);
            drain.Parameters.AddWithValue(row.RunId);
            drain.Parameters.AddWithValue(cursor);
            drain.Parameters.AddWithValue(row.Revision);
            if (await drain.ExecuteNonQueryAsync(token) == 1)
            {
                await UpsertKernelRollbackRowInTxAsync(tx.Connection!, tx, schema, row.RunId, run, decision, actor, reason,
                    "Cancelled", null, null, null, 0, false, token);
                return await ReadAsync();
            }

            await using var waiting = new NpgsqlCommand(
                "SELECT draining FROM bifrost_server.workflow_child_wait WHERE parent_run_id=$1 AND wait_id=$2 AND parent_revision=$3",
                tx.Connection, tx);
            waiting.Parameters.AddWithValue(row.RunId);
            waiting.Parameters.AddWithValue(cursor);
            waiting.Parameters.AddWithValue(row.Revision);
            if (await waiting.ExecuteScalarAsync(token) is true)
            {
                return row;
            }
        }

        const string before = "workflow_cancellation";
        await tx.SaveAsync(before, token);
        if (plan.Step is { } step)
        {
            var key = new WorkflowKernel.Run(row.WorkflowName, row.WorkflowVersion, row.Scope, row.ActivationId, row.GraphDigest, row.Generation);
            var applied = await CommitKernelTransitionAsync(
                ControlKernelFor(transactions.DataSource, schema, plan.Pool), plan.Pool, run.Tenant, key, row.Revision, null,
                step.Transition, step.Marks, tx, token, rollback: step.Row, retryDelay: step.RetryDelay, carriers: transactions.EmbeddedKernel);
            if (!applied.Applied)
            {
                await tx.RollbackAsync(before, token);
                return row;
            }

            await StageManualAdmissionsAsync(context, transactions, applied, null, token);
            onRollback?.Invoke(applied);
        }
        else if (await CancelKernelRunAsync(transactions.DataSource, tx, schema, run, active, decision, actor, reason, token)
            is not { Status: "Cancelled" } cancelled || carrierExpiry <= cancelled.UpdatedAt)
        {
            await tx.RollbackAsync(before, token);
            return row;
        }

        if ((carrierExpiry is not null || transactions.EmbeddedKernel is { AcceptsManualAdmission: true }) &&
            ToRunSnapshot(row).CurrentInvocation is { } withdrawn)
        {
            await using var release = new NpgsqlCommand(
                """
                WITH closed AS (
                    UPDATE bifrost_allocation.intent
                    SET outcome_kind=3, revision=revision+1, lease_id=NULL, lease_expires_at=NULL
                    WHERE tenant=$1 AND invocation_id=$2 AND generation=$3 AND scope=$4
                        AND outcome_kind IS NULL AND work_id IS NOT NULL
                    RETURNING work_id, revision, pool, dispatch_shard, fast_claim, fairness_key
                ), lowered AS MATERIALIZED (
                    SELECT bifrost_server.lower_pool_counts_v1(ARRAY[pool], ARRAY[$1::text])
                    FROM closed WHERE dispatch_shard IS NULL AND fast_claim AND fairness_key IS NULL
                ), recorded AS (
                    INSERT INTO bifrost_allocation.outcome (tenant, work_id, revision, outcome_kind, reason, recorded_at)
                    SELECT $1, closed.work_id, closed.revision, 3, $5, r.updated_at FROM closed
                    CROSS JOIN bifrost_server.workflow_run r WHERE r.run_id=$6
                ), removed AS (
                    DELETE FROM bifrost_allocation.workflow_pending WHERE tenant=$1 AND invocation_id=$2
                )
                SELECT count(*) FROM lowered
                """, tx.Connection, tx);
            release.Parameters.AddWithValue(run.Tenant);
            release.Parameters.AddWithValue(withdrawn);
            release.Parameters.AddWithValue(run.Generation);
            release.Parameters.AddWithValue(run.Scope);
            release.Parameters.AddWithValue(reason);
            release.Parameters.AddWithValue(row.RunId);
            await release.ExecuteNonQueryAsync(token);
        }

        return await ReadAsync();

        ValueTask<StoredKernelRunRow?> ReadAsync() => TryReadKernelRunAsync(transactions.DataSource,
            tx.Connection!, tx, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, token, run.Generation);
    }

    internal static async Task<StoredKernelRunRow?> CancelKernelRunAsync(
        NpgsqlDataSource dataSource,
        NpgsqlTransaction transaction,
        string serviceSchema,
        WorkflowRunIdentity run,
        long activeGeneration,
        Guid decisionId,
        string actor,
        string reason,
        CancellationToken cancellationToken)
    {
        var conn = transaction.Connection!;
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, transaction, cancellationToken))
        {
            return null;
        }

        await using var lockCmd = new NpgsqlCommand(
            """
            SELECT wr.run_id, wr.generation, wr.revision, wr.status, wr.active_work_id, wr.graph_digest, wr.deployment_id
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = $1
              AND wr.workflow_name = $2
              AND wr.workflow_version = $3
              AND wr.scope = $4
              AND wr.service_schema = $5
            FOR NO KEY UPDATE OF wr
            """,
            conn,
            transaction);
        lockCmd.Parameters.AddWithValue(run.Tenant);
        lockCmd.Parameters.AddWithValue(run.Workflow.Name);
        lockCmd.Parameters.AddWithValue(run.Workflow.Version);
        lockCmd.Parameters.AddWithValue(run.Scope);
        lockCmd.Parameters.AddWithValue(serviceSchema);

        Guid runId;
        long generation;
        int revision;
        string status;
        Guid? activeWorkId;
        string graphDigest;
        string deploymentId;
        await using (var reader = await lockCmd.ExecuteReaderAsync(cancellationToken))
        {
            if (!await reader.ReadAsync(cancellationToken))
            {
                return null;
            }

            runId = reader.GetGuid(0);
            generation = reader.GetInt64(1);
            revision = reader.GetInt32(2);
            status = reader.GetString(3);
            activeWorkId = await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetGuid(4);
            graphDigest = reader.GetString(5);
            deploymentId = reader.GetString(6);
        }

        if (runId != DurableWorkflowRunReader.Key(run) ||
            generation != run.Generation ||
            !string.Equals(graphDigest, run.GraphDigest, StringComparison.Ordinal) ||
            !string.Equals(deploymentId, run.ActivationId, StringComparison.Ordinal))
        {
            return null;
        }

        if (activeGeneration == run.Generation && (string.Equals(status, "Running", StringComparison.Ordinal) || string.Equals(status, "Waiting", StringComparison.Ordinal)))
        {
            if (activeWorkId is { } workId)
            {
                await using var releaseCmd = new NpgsqlCommand("SELECT bifrost_server.release_slot_v2($1, $2, $3, true)", conn, transaction);
                releaseCmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = [run.Tenant] });
                releaseCmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [workId] });
                releaseCmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [Guid.Empty] });
                _ = await releaseCmd.ExecuteScalarAsync(cancellationToken);
            }

            await using (var deleteQueue = new NpgsqlCommand(
                """
                DELETE FROM bifrost_server.workflow_queue
                WHERE tenant = $1
                  AND workflow_name = $2
                  AND workflow_version = $3
                  AND scope = $4
                """,
                conn,
                transaction))
            {
                deleteQueue.Parameters.AddWithValue(run.Tenant);
                deleteQueue.Parameters.AddWithValue(run.Workflow.Name);
                deleteQueue.Parameters.AddWithValue(run.Workflow.Version);
                deleteQueue.Parameters.AddWithValue(run.Scope);
                await deleteQueue.ExecuteNonQueryAsync(cancellationToken);
            }

            int nextRevision = checked(revision + 1);
            await using var cancelCmd = new NpgsqlCommand(
                """
                WITH closed AS (
                    UPDATE bifrost_server.workflow_run
                    SET revision = $11,
                        status = 'Cancelled',
                        stop_decision_id = $5,
                        current_node = NULL,
                        current_effect_scope = NULL,
                        staged_dispatch = NULL,
                        active_work_id = NULL,
                        lease_id = NULL,
                        lease_expires_at = NULL,
                        attempt = 0,
                        updated_at = clock_timestamp()
                    WHERE tenant = $1
                      AND workflow_name = $2
                      AND workflow_version = $3
                      AND scope = $4
                    RETURNING run_id, updated_at
                ),
                cp AS (
                    INSERT INTO bifrost_server.workflow_checkpoint
                        (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                    SELECT c.run_id,
                           $11,
                           $8,
                           NULL,
                           NULL,
                           COALESCE(prev.state_envelope, '{}'::jsonb),
                           COALESCE(prev.loop_iterations, '{}'::jsonb),
                           NULL,
                           c.updated_at
                    FROM closed AS c
                    LEFT JOIN bifrost_server.workflow_checkpoint AS prev
                      ON prev.run_id = c.run_id
                     AND prev.revision = $9
                ),
                ev AS (
                    INSERT INTO bifrost_server.workflow_operator_event
                        (tenant, workflow_name, workflow_version, scope, action, actor, reason, prior_generation, new_generation, revision, target_node, target_deployment_id, recorded_at, history_rev)
                    SELECT $1, $2, $3, $4, 'Cancel', $6, $7, $8, $8, $11, NULL, $10, c.updated_at, $9
                    FROM closed AS c
                )
                SELECT 1 FROM closed
                """,
                conn,
                transaction);
            cancelCmd.Parameters.AddWithValue(run.Tenant);
            cancelCmd.Parameters.AddWithValue(run.Workflow.Name);
            cancelCmd.Parameters.AddWithValue(run.Workflow.Version);
            cancelCmd.Parameters.AddWithValue(run.Scope);
            cancelCmd.Parameters.AddWithValue(decisionId);
            cancelCmd.Parameters.AddWithValue(actor);
            cancelCmd.Parameters.AddWithValue(reason);
            cancelCmd.Parameters.AddWithValue(generation);
            cancelCmd.Parameters.AddWithValue(revision);
            cancelCmd.Parameters.AddWithValue(deploymentId);
            cancelCmd.Parameters.AddWithValue(nextRevision);
            await cancelCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        return await TryReadKernelRunAsync(
            dataSource,
            conn,
            transaction,
            run.Tenant,
            run.Workflow.Name,
            run.Workflow.Version,
            run.Scope,
            cancellationToken);
    }

    internal static async ValueTask<bool> HasNewerKernelRunInScopeAsync(
        NpgsqlDataSource dataSource,
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string tenant,
        string scope,
        long minGeneration,
        CancellationToken cancellationToken)
    {
        if (!await IsWorkflowSchemaPresentAsync(dataSource, connection, transaction, cancellationToken))
        {
            return false;
        }

        await using var cmd = new NpgsqlCommand(HasNewerKernelRunInScopeSql, connection, transaction);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(scope);
        cmd.Parameters.AddWithValue(minGeneration);
        return await cmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    internal static async ValueTask<bool> HasKernelRunForServiceScopeAsync(
        NpgsqlDataSource dataSource,
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string serviceSchema,
        string tenant,
        string scope,
        long generation,
        CancellationToken cancellationToken)
    {
        if (!await IsWorkflowSchemaPresentAsync(dataSource, connection, transaction, cancellationToken))
        {
            return false;
        }

        await using var cmd = new NpgsqlCommand(HasKernelRunForServiceScopeSql, connection, transaction);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(scope);
        cmd.Parameters.AddWithValue(generation);
        return await cmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    internal static async Task<int> ProbeObservedScopeModesAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string workflowName,
        int workflowVersion,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        int modes = 0;
        if (await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            await using var cmd = new NpgsqlCommand(ProbeObservedScopeModesSql, conn);
            cmd.Parameters.AddWithValue(serviceSchema);
            cmd.Parameters.AddWithValue(workflowName);
            cmd.Parameters.AddWithValue(workflowVersion);
            modes = Convert.ToInt32(await cmd.ExecuteScalarAsync(cancellationToken), System.Globalization.CultureInfo.InvariantCulture);
        }

        if (!string.IsNullOrWhiteSpace(serviceSchema))
        {
            await using var docTableCmd = new NpgsqlCommand(
                "SELECT to_regclass('bifrost_server.workflow_delivery_receipt') IS NOT NULL",
                conn);
            if (await docTableCmd.ExecuteScalarAsync(cancellationToken) is true)
            {
                await using var hasDocCmd = new NpgsqlCommand(
                    "SELECT EXISTS (SELECT 1 FROM bifrost_server.workflow_delivery_receipt WHERE service_schema = $1 LIMIT 1)",
                    conn);
                hasDocCmd.Parameters.AddWithValue(serviceSchema);
                if (await hasDocCmd.ExecuteScalarAsync(cancellationToken) is true)
                {
                    modes |= 8;
                }
            }
        }

        return modes;
    }

    private static bool IsSafeSqlIdentifier(string identifier)
    {
        for (int i = 0; i < identifier.Length; i++)
        {
            char c = identifier[i];
            if (!char.IsLetterOrDigit(c) && c != '_')
            {
                return false;
            }
        }

        return identifier.Length > 0 && !char.IsDigit(identifier[0]);
    }

    internal static async Task<IReadOnlyList<StoredKernelCheckpointRow>> ReadKernelCheckpointsAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        long afterRevision,
        int maxRows,
        CancellationToken cancellationToken)
    {
        var rows = new List<StoredKernelCheckpointRow>();
        await using var cmd = new NpgsqlCommand(ReadKernelCheckpointsSql, connection, transaction);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(workflowVersion);
        cmd.Parameters.AddWithValue(scope);
        cmd.Parameters.AddWithValue((int)Math.Clamp(afterRevision, 0L, int.MaxValue));
        cmd.Parameters.AddWithValue(maxRows);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            int revision = reader.GetInt32(0);
            long generation = reader.GetInt64(1);
            string nodeKey = reader.GetString(2);
            string effectScope = reader.GetString(3);
            string stateJson = reader.GetString(4);
            string loopsJson = reader.GetString(5);
            string? stagedJson = await reader.IsDBNullAsync(6, cancellationToken) ? null : reader.GetString(6);
            DateTimeOffset recordedAt = await reader.GetFieldValueAsync<DateTimeOffset>(7, cancellationToken);
            var staged = string.IsNullOrWhiteSpace(stagedJson)
                ? null
                : JsonSerializer.Deserialize(stagedJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
            rows.Add(new StoredKernelCheckpointRow(revision, generation, nodeKey, effectScope, stateJson, loopsJson, staged, recordedAt));
        }

        return rows;
    }

    internal static async Task<IReadOnlyList<StoredKernelCheckpointRow>> ReadKernelCheckpointsAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            return [];
        }

        return await ReadKernelCheckpointsAsync(conn, null, tenant, workflowName, workflowVersion, scope, 0, 10_000, cancellationToken);
    }

    internal static async Task<(List<WorkflowInspectedRun> Open, List<WorkflowInspectedRun> Closed)> ReadInspectedKernelRunsAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string? tenant,
        VersionedKey workflow,
        int maxRuns,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            return ([], []);
        }

        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);
        var open = new List<WorkflowInspectedRun>();
        await using (var openCmd = new NpgsqlCommand(ReadOpenInspectedKernelRunsSql, conn, tx))
        {
            openCmd.Parameters.AddWithValue(serviceSchema);
            openCmd.Parameters.AddWithValue(workflow.Name);
            openCmd.Parameters.AddWithValue(workflow.Version);
            openCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)tenant ?? DBNull.Value });
            openCmd.Parameters.AddWithValue(maxRuns);

            await using var reader = await openCmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                open.Add(MapInspectedRun(await ReadStoredKernelRunColumnsAsync(reader, 0, cancellationToken)));
            }
        }

        var closed = new List<WorkflowInspectedRun>();
        if (open.Count < maxRuns)
        {
            await using var closedCmd = new NpgsqlCommand(ReadClosedInspectedKernelRunsSql, conn, tx);
            closedCmd.Parameters.AddWithValue(serviceSchema);
            closedCmd.Parameters.AddWithValue(workflow.Name);
            closedCmd.Parameters.AddWithValue(workflow.Version);
            closedCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)tenant ?? DBNull.Value });
            closedCmd.Parameters.AddWithValue(maxRuns - open.Count);

            await using var reader = await closedCmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                closed.Add(MapInspectedRun(await ReadStoredKernelRunColumnsAsync(reader, 0, cancellationToken)));
            }
        }

        await tx.CommitAsync(cancellationToken);
        return (open, closed);
    }

    internal static async Task<List<(string ActivationId, string GraphDigest, VersionedKey Workflow, string NextNode)>> ReadUnfinishedKernelRunsForCensusAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string? tenant,
        string? activationId,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            return [];
        }

        var rows = new List<(string, string, VersionedKey, string)>();
        await using var cmd = new NpgsqlCommand(ReadUnfinishedKernelRunsForCensusSql, conn);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)tenant ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)activationId ?? DBNull.Value });

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add((
                reader.GetString(0),
                reader.GetString(1),
                new VersionedKey(reader.GetString(2), reader.GetInt32(3)),
                reader.GetString(4)));
        }

        return rows;
    }

    /// <summary>Reads the pool, admission time, stop decision, and stopped attempt stored in operator metadata.</summary>
    private static (string Pool, DateTimeOffset AdmittedAt, Guid? DecisionId, int? StoppedAttempt) ReadStopMeta(string? metaText, DateTimeOffset startedAt)
    {
        if (string.IsNullOrEmpty(metaText))
        {
            return ("default", startedAt, null, null);
        }

        int sep = metaText.IndexOf('|', StringComparison.Ordinal);
        if (sep <= 0)
        {
            return ("default", startedAt, null, null);
        }

        string pool = metaText[..sep];
        int sep2 = metaText.IndexOf('|', sep + 1);
        string tsText = sep2 > 0 ? metaText[(sep + 1)..sep2] : metaText[(sep + 1)..];
        DateTimeOffset parsedAdmitted = DateTimeOffset.TryParse(tsText, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var admittedAt)
            ? admittedAt
            : startedAt;
        if (sep2 <= 0)
        {
            return (pool, parsedAdmitted, null, null);
        }

        int sep3 = metaText.IndexOf('|', sep2 + 1);
        string decText = sep3 > 0 ? metaText[(sep2 + 1)..sep3] : metaText[(sep2 + 1)..];
        Guid? parsedDecision = Guid.TryParseExact(decText, "N", out Guid decId) ? decId : null;
        int? parsedAttempt = sep3 > 0 && int.TryParse(metaText[(sep3 + 1)..], NumberStyles.Integer, CultureInfo.InvariantCulture, out int att)
            ? att
            : null;
        return (pool, parsedAdmitted, parsedDecision, parsedAttempt);
    }

    /// <summary>Reads grants and expirations from the allocator, and in-lease retries from the kernel, at one snapshot.</summary>
    internal static async Task<AllocationAttemptHistory?> ReadCarrierAttemptHistoryAsync(
        NpgsqlTransaction tx, DispatchIntent intent, string pool, Guid workId, long after, int limit, bool includeFinished,
        CancellationToken cancellationToken)
    {
        const string sql = """
            WITH carrier AS MATERIALIZED (
                SELECT i.tenant, i.invocation_id, i.work_id, i.admitted_at, i.completed_at, i.revision, i.outcome_kind
                FROM bifrost_allocation.intent AS i
                WHERE i.tenant=$1 AND i.invocation_id=$2 AND i.scope=$3 AND i.generation=$4 AND i.work_id=$5
                    AND i.pool=$6 AND i.operation_key=$7 AND i.pruned_at IS NULL
            ), grants AS MATERIALIZED (
                SELECT a.sequence, a.attempt, a.kind, a.recorded_at, a.outcome_revision
                FROM carrier AS c CROSS JOIN LATERAL bifrost_allocation.read_attempt_journal(c.tenant, c.work_id) AS a
            ), retries AS MATERIALIZED (
                SELECT e.attempt::bigint AS attempt, e.recorded_at
                FROM carrier AS c JOIN bifrost_server.workflow_attempt_event AS e ON e.tenant=c.tenant AND e.work_id=c.work_id
                WHERE e.attempt > 1
            ), combined AS (
                SELECT g.attempt, g.kind, g.recorded_at, g.outcome_revision
                FROM grants AS g WHERE g.kind<>3
                UNION ALL
                SELECT r.attempt, 1::smallint, r.recorded_at, NULL::bigint FROM retries AS r
                WHERE NOT EXISTS (SELECT 1 FROM grants AS g WHERE g.attempt=r.attempt AND g.kind=1)
            ), events AS MATERIALIZED (
                SELECT row_number() OVER (ORDER BY attempt, kind) AS sequence, attempt, kind, recorded_at, outcome_revision
                FROM combined
            ), history AS (
                SELECT * FROM events
                UNION ALL
                SELECT (SELECT max(e.sequence)+1 FROM events AS e), (SELECT max(e.attempt) FROM events AS e),
                       3::smallint, coalesce(g.recorded_at, o.recorded_at, c.completed_at), coalesce(g.outcome_revision, o.revision, c.revision)
                FROM carrier AS c
                LEFT JOIN grants AS g ON g.kind=3
                LEFT JOIN bifrost_allocation.outcome AS o ON o.tenant=c.tenant AND o.work_id=c.work_id AND o.revision=1
                WHERE $10 AND c.outcome_kind IS NOT NULL AND (g.sequence IS NOT NULL OR o.lease_id IS NOT NULL OR c.completed_at IS NOT NULL)
            )
            SELECT c.admitted_at, h.sequence, h.attempt, h.kind, h.recorded_at, h.outcome_revision
            FROM carrier AS c LEFT JOIN history AS h ON h.sequence>$8 ORDER BY h.sequence LIMIT ($9+1)
            """;
        await using var query = new NpgsqlCommand(sql, tx.Connection, tx);
        query.Parameters.AddWithValue(intent.Run.Tenant);
        query.Parameters.AddWithValue(intent.InvocationId);
        query.Parameters.AddWithValue(intent.Run.Scope);
        query.Parameters.AddWithValue(intent.Run.Generation);
        query.Parameters.AddWithValue(workId);
        query.Parameters.AddWithValue(pool);
        query.Parameters.AddWithValue(intent.OperationKey);
        query.Parameters.AddWithValue(after);
        query.Parameters.AddWithValue(limit);
        query.Parameters.AddWithValue(includeFinished);
        await using var reader = await query.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var receipt = new AllocationReceipt(intent.InvocationId, workId, await reader.GetFieldValueAsync<DateTimeOffset>(0, cancellationToken));
        var events = new List<AttemptHistoryEntry>(limit);
        do
        {
            if (await reader.IsDBNullAsync(1, cancellationToken))
            {
                break;
            }

            if (events.Count == limit)
            {
                return new(receipt, events, events[^1].Sequence);
            }

            events.Add(new(reader.GetInt64(1), reader.GetInt64(2), reader.GetInt16(3),
                await reader.GetFieldValueAsync<DateTimeOffset>(4, cancellationToken),
                await reader.IsDBNullAsync(5, cancellationToken) ? null : reader.GetInt64(5)));
        }
        while (await reader.ReadAsync(cancellationToken));
        return new(receipt, events, null);
    }

    internal static async Task<Dictionary<int, DateTimeOffset>> ReadKernelAttemptTimestampsAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        Guid workId,
        CancellationToken cancellationToken)
    {
        var result = new Dictionary<int, DateTimeOffset>();
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using (var checkCmd = new NpgsqlCommand("SELECT to_regclass('bifrost_server.workflow_attempt_event') IS NOT NULL", conn))
        {
            if (await checkCmd.ExecuteScalarAsync(cancellationToken) is not true)
            {
                return result;
            }
        }

        await using var cmd = new NpgsqlCommand(
            """
            SELECT attempt, recorded_at
            FROM bifrost_server.workflow_attempt_event
            WHERE tenant = $1
              AND work_id = $2
            ORDER BY attempt ASC
            """,
            conn);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workId);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            int att = reader.GetInt32(0);
            DateTimeOffset recAt = await reader.GetFieldValueAsync<DateTimeOffset>(1, cancellationToken);
            result.TryAdd(att, recAt);
        }

        return result;
    }

    /// <summary>Resolves live or settled work. Only history reads can opt in to prior
    /// retried dispatches so operator actions cannot target an earlier step.</summary>
    internal static async ValueTask<ResolvedKernelWork?> TryResolveKernelWorkByWorkIdAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string tenant,
        Guid workId,
        CancellationToken cancellationToken,
        bool includeRetriedHistory = false)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            return null;
        }

        await using (var slotCmd = new NpgsqlCommand(ReadActiveKernelSlotByWorkIdSql, conn))
        {
            slotCmd.Parameters.AddWithValue(tenant);
            slotCmd.Parameters.AddWithValue(workId);
            slotCmd.Parameters.AddWithValue(serviceSchema);

            await using var reader = await slotCmd.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                return await ReadActiveSlotWorkAsync(reader, cancellationToken);
            }
        }

        await using (var parkedCmd = new NpgsqlCommand(ReadParkedRetryKernelWorkByWorkIdSql, conn))
        {
            parkedCmd.Parameters.AddWithValue(tenant);
            parkedCmd.Parameters.AddWithValue(serviceSchema);
            parkedCmd.Parameters.AddWithValue(workId);

            await using var parkedReader = await parkedCmd.ExecuteReaderAsync(cancellationToken);
            if (await parkedReader.ReadAsync(cancellationToken))
            {
                string pPool = parkedReader.GetString(0);
                Guid pInvId = parkedReader.GetGuid(1);
                DateTimeOffset pQueuedAt = await parkedReader.GetFieldValueAsync<DateTimeOffset>(2, cancellationToken);
                int pAttempt = parkedReader.GetInt32(3);
                var pRun = await ReadStoredKernelRunColumnsAsync(parkedReader, 4, cancellationToken);
                var pStaged = string.IsNullOrWhiteSpace(pRun.StagedDispatchJson)
                    ? null
                    : JsonSerializer.Deserialize(pRun.StagedDispatchJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
                Guid stepInvId = pStaged?.InvocationId is { } stInv && stInv != Guid.Empty ? stInv : pInvId;
                return new ResolvedKernelWork(
                    pRun.Tenant,
                    pPool,
                    workId,
                    stepInvId,
                    pQueuedAt,
                    LeaseId: null,
                    LeaseExpiresAt: null,
                    HasLiveLease: false,
                    Attempt: Math.Max(0, pAttempt - 1),
                    pRun,
                    pRun.Revision,
                    pRun.CurrentNode ?? string.Empty,
                    pRun.StateJson,
                    pStaged,
                    TerminalOutcome: null);
            }
        }

        await using (var stopCmd = new NpgsqlCommand(ReadStoppedKernelWorkByWorkIdSql, conn))
        {
            stopCmd.Parameters.AddWithValue(tenant);
            stopCmd.Parameters.AddWithValue(workId.ToString("N"));
            stopCmd.Parameters.AddWithValue(serviceSchema);

            await using var stopReader = await stopCmd.ExecuteReaderAsync(cancellationToken);
            if (await stopReader.ReadAsync(cancellationToken))
            {
                string? stopActor = await stopReader.IsDBNullAsync(0, cancellationToken) ? null : stopReader.GetString(0);
                string? stopReason = await stopReader.IsDBNullAsync(1, cancellationToken) ? null : stopReader.GetString(1);
                DateTimeOffset stopRecordedAt = await stopReader.GetFieldValueAsync<DateTimeOffset>(2, cancellationToken);
                int stoppedRevision = stopReader.GetInt32(3);
                string? metaText = await stopReader.IsDBNullAsync(4, cancellationToken) ? null : stopReader.GetString(4);
                int stoppedAttempt = stopReader.GetInt32(5);
                var runRow = await ReadStoredKernelRunColumnsAsync(stopReader, 6, cancellationToken);

                (string pool, DateTimeOffset admittedAt, Guid? metaDecisionId, int? metaStoppedAttempt) = ReadStopMeta(metaText, runRow.StartedAt);

                await stopReader.CloseAsync();
                var checkpoints = await ReadKernelCheckpointsAsync(
                    conn,
                    null,
                    runRow.Tenant,
                    runRow.WorkflowName,
                    runRow.WorkflowVersion,
                    runRow.Scope,
                    stoppedRevision - 1,
                    1,
                    cancellationToken);
                var cp = checkpoints.FirstOrDefault();
                if (cp is null)
                {
                    return null;
                }

                Guid stepInvId = cp.StagedDispatch?.InvocationId ?? runRow.Origin?.FirstInvocationId ?? workId;
                return new ResolvedKernelWork(
                    tenant,
                    pool,
                    workId,
                    stepInvId,
                    admittedAt,
                    LeaseId: null,
                    LeaseExpiresAt: null,
                    HasLiveLease: false,
                    Attempt: metaStoppedAttempt ?? stoppedAttempt,
                    runRow,
                    stoppedRevision,
                    cp.NodeKey,
                    cp.StateJson,
                    cp.StagedDispatch,
                    TerminalOutcome: AllocationOutcomeKind.Cancelled,
                    StopActor: stopActor,
                    StopReason: stopReason,
                    StopRecordedAt: stopRecordedAt,
                    StepEffectScope: cp.EffectScope,
                    StopDecisionId: metaDecisionId ?? runRow.StopDecisionId);
            }
        }

        if (includeRetriedHistory)
        {
            const string historySql =
                "SELECT cp.revision, cp.node_key, cp.state_envelope::text, cp.staged_dispatch::text, cp.effect_scope, " +
                "e.attempt - 1, first_attempt.recorded_at, successor.recorded_at, " + KernelRunProjectionColumns + """
                 FROM bifrost_server.workflow_attempt_event AS e
                JOIN bifrost_server.workflow_attempt_event AS first_attempt
                  ON first_attempt.tenant = e.tenant AND first_attempt.work_id = e.work_id AND first_attempt.attempt = 1
                JOIN bifrost_server.workflow_run AS wr ON wr.run_id = e.run_id AND wr.tenant = e.tenant
                JOIN bifrost_server.workflow_checkpoint AS cp ON cp.run_id = e.run_id AND cp.revision = e.revision
                JOIN bifrost_server.workflow_checkpoint AS successor ON successor.run_id = cp.run_id AND successor.revision = cp.revision + 1
                WHERE e.tenant = $1 AND e.work_id = $2 AND wr.service_schema = $3
                  AND wr.active_work_id IS DISTINCT FROM e.work_id AND cp.generation = wr.generation
                  AND cp.node_key IS NOT NULL AND cp.staged_dispatch IS NOT NULL
                ORDER BY e.attempt DESC LIMIT 1
                """;
            await using var history = new NpgsqlCommand(historySql, conn);
            history.Parameters.AddWithValue(tenant);
            history.Parameters.AddWithValue(workId);
            history.Parameters.AddWithValue(serviceSchema);
            await using var reader = await history.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                var staged = JsonSerializer.Deserialize(reader.GetString(3), DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
                if (staged is not null)
                {
                    var row = await ReadStoredKernelRunColumnsAsync(reader, 8, cancellationToken);
                    return new ResolvedKernelWork(
                        tenant, string.Empty, workId, staged.InvocationId, await reader.GetFieldValueAsync<DateTimeOffset>(6, cancellationToken),
                        null, null, false, reader.GetInt32(5), row, reader.GetInt32(0), reader.GetString(1),
                        reader.GetString(2), staged, StepEffectScope: await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetString(4),
                        HandoffAt: await reader.GetFieldValueAsync<DateTimeOffset>(7, cancellationToken));
                }
            }
        }

        await using var settledCmd = new NpgsqlCommand(ReadSettledKernelWorkByWorkIdSql, conn);
        settledCmd.Parameters.AddWithValue(tenant);
        settledCmd.Parameters.AddWithValue(serviceSchema);
        settledCmd.Parameters.AddWithValue(workId);

        await using var settledReader = await settledCmd.ExecuteReaderAsync(cancellationToken);
        if (!await settledReader.ReadAsync(cancellationToken))
        {
            return null;
        }

        int settledRev = settledReader.GetInt32(0);
        string settledNode = settledReader.GetString(1);
        string settledStateJson = settledReader.GetString(2);
        string? settledStagedJson = await settledReader.IsDBNullAsync(3, cancellationToken) ? null : settledReader.GetString(3);
        string? settledEffectScope = await settledReader.IsDBNullAsync(4, cancellationToken) ? null : settledReader.GetString(4);
        int settledAttempt = settledReader.GetInt32(5);
        var settledRun = await ReadStoredKernelRunColumnsAsync(settledReader, 6, cancellationToken);
        if (MapTerminalOutcomeKind(settledRun.Status) is not { } terminalOutcome)
        {
            return null;
        }

        var settledStaged = string.IsNullOrWhiteSpace(settledStagedJson)
            ? null
            : JsonSerializer.Deserialize(settledStagedJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
        Guid settledInvId = settledStaged?.InvocationId ?? settledRun.Origin?.FirstInvocationId ?? workId;
        return new ResolvedKernelWork(
            tenant,
            string.Empty,
            workId,
            settledInvId,
            settledRun.StartedAt,
            LeaseId: null,
            LeaseExpiresAt: null,
            HasLiveLease: false,
            Attempt: settledAttempt,
            settledRun,
            settledRev,
            settledNode,
            settledStateJson,
            settledStaged,
            TerminalOutcome: terminalOutcome,
            StepEffectScope: settledEffectScope);
    }

    internal static async ValueTask<ResolvedKernelWork?> TryResolveKernelWorkByInvocationIdAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string tenant,
        Guid invocationId,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            return null;
        }

        string invocationText = invocationId.ToString("D");
        await using (var cmd = new NpgsqlCommand(ReadActiveKernelSlotByInvocationIdSql, conn))
        {
            cmd.Parameters.AddWithValue(tenant);
            cmd.Parameters.AddWithValue(serviceSchema);
            cmd.Parameters.AddWithValue(invocationId);
            cmd.Parameters.AddWithValue(invocationText);

            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                return await ReadActiveSlotWorkAsync(reader, cancellationToken);
            }
        }

        await using (var qCmd = new NpgsqlCommand(ReadQueuedKernelWorkByInvocationIdSql, conn))
        {
            qCmd.Parameters.AddWithValue(tenant);
            qCmd.Parameters.AddWithValue(serviceSchema);
            qCmd.Parameters.AddWithValue(invocationId);
            qCmd.Parameters.AddWithValue(invocationText);

            await using var qReader = await qCmd.ExecuteReaderAsync(cancellationToken);
            if (await qReader.ReadAsync(cancellationToken))
            {
                string qPool = qReader.GetString(0);
                Guid qInvId = qReader.GetGuid(1);
                DateTimeOffset queuedAt = await qReader.GetFieldValueAsync<DateTimeOffset>(2, cancellationToken);
                short qKind = qReader.GetInt16(3);
                int qAttempt = qReader.GetInt32(4);
                var qRun = await ReadStoredKernelRunColumnsAsync(qReader, 5, cancellationToken);
                var qStaged = string.IsNullOrWhiteSpace(qRun.StagedDispatchJson)
                    ? null
                    : JsonSerializer.Deserialize(qRun.StagedDispatchJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
                Guid stepInvId = qStaged?.InvocationId is { } stInv && stInv != Guid.Empty ? stInv : qInvId;
                Guid stepWorkId = qRun.ActiveWorkId ?? stepInvId;
                return new ResolvedKernelWork(
                    qRun.Tenant,
                    qPool,
                    stepWorkId,
                    stepInvId,
                    queuedAt,
                    LeaseId: null,
                    LeaseExpiresAt: null,
                    HasLiveLease: false,
                    Attempt: qKind == 1 ? Math.Max(0, qAttempt - 1) : 0,
                    qRun,
                    qRun.Revision,
                    qRun.CurrentNode ?? string.Empty,
                    qRun.StateJson,
                    qStaged,
                    TerminalOutcome: null);
            }
        }

        await using var cpCmd = new NpgsqlCommand(ReadCheckpointKernelWorkByInvocationIdSql, conn);
        cpCmd.Parameters.AddWithValue(tenant);
        cpCmd.Parameters.AddWithValue(serviceSchema);
        cpCmd.Parameters.AddWithValue(invocationText);

        await using var cpReader = await cpCmd.ExecuteReaderAsync(cancellationToken);
        if (!await cpReader.ReadAsync(cancellationToken))
        {
            return null;
        }

        int cpRev = cpReader.GetInt32(0);
        string cpNode = cpReader.GetString(1);
        string cpStateJson = cpReader.GetString(2);
        string? cpStagedJson = await cpReader.IsDBNullAsync(3, cancellationToken) ? null : cpReader.GetString(3);
        DateTimeOffset cpRecordedAt = await cpReader.GetFieldValueAsync<DateTimeOffset>(4, cancellationToken);
        string? nextStepNode = await cpReader.IsDBNullAsync(5, cancellationToken) ? null : cpReader.GetString(5);
        int? recordedPrevOutcome = await cpReader.IsDBNullAsync(6, cancellationToken) ? null : cpReader.GetInt32(6);
        bool hasLaterStep = nextStepNode is not null;
        string? stopActor = await cpReader.IsDBNullAsync(7, cancellationToken) ? null : cpReader.GetString(7);
        string? stopReason = await cpReader.IsDBNullAsync(8, cancellationToken) ? null : cpReader.GetString(8);
        DateTimeOffset? stopRecordedAt = await cpReader.IsDBNullAsync(9, cancellationToken)
            ? null
            : await cpReader.GetFieldValueAsync<DateTimeOffset>(9, cancellationToken);
        string? stopMeta = await cpReader.IsDBNullAsync(10, cancellationToken) ? null : cpReader.GetString(10);
        var runRow2 = await ReadStoredKernelRunColumnsAsync(cpReader, 11, cancellationToken);

        var cpStaged = string.IsNullOrWhiteSpace(cpStagedJson)
            ? null
            : JsonSerializer.Deserialize(cpStagedJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
        Guid resolvedWorkId = runRow2.ActiveWorkId ?? invocationId;
        bool explicitOutcome = recordedPrevOutcome.HasValue || stopMeta is not null;
        AllocationOutcomeKind? cpTerminal = stopMeta is not null
            ? AllocationOutcomeKind.Cancelled
            : recordedPrevOutcome is { } prevOut
                ? (AllocationOutcomeKind)prevOut
                : hasLaterStep
                    ? AllocationOutcomeKind.Succeeded
                    : MapTerminalOutcomeKind(runRow2.Status);
        (string resolvedPool, DateTimeOffset admittedAt2, Guid? metaDec2, int? metaAtt2) = stopMeta is not null
            ? ReadStopMeta(stopMeta, cpRecordedAt)
            : (string.Empty, cpRecordedAt, null, null);
        return new ResolvedKernelWork(
            tenant,
            resolvedPool,
            resolvedWorkId,
            invocationId,
            admittedAt2,
            LeaseId: null,
            LeaseExpiresAt: null,
            HasLiveLease: false,
            Attempt: metaAtt2 ?? 0,
            runRow2,
            cpRev,
            cpNode,
            cpStateJson,
            cpStaged,
            TerminalOutcome: cpTerminal,
            StopActor: stopMeta is not null ? stopActor : null,
            StopReason: stopMeta is not null ? stopReason : null,
            StopRecordedAt: stopMeta is not null ? stopRecordedAt : null,
            NextStepNode: nextStepNode,
            StopDecisionId: metaDec2,
            ExplicitStepOutcome: explicitOutcome);
    }

    /// <summary>Resolve actual arms through the authorized generation and its barriers, excluding independent child runs.</summary>
    internal static async Task<string[]> ReadForkScopesAsync(
        NpgsqlDataSource database, string schema, string tenant, string scope, long generation, CancellationToken token)
    {
        await using var connection = await database.OpenConnectionAsync(token);
        if (!await IsWorkflowSchemaPresentAsync(database, connection, null, token))
        {
            return [];
        }

        await using var cmd = new NpgsqlCommand(
            """
            WITH RECURSIVE members AS (
                SELECT run_id, scope FROM bifrost_server.workflow_run_generations
                WHERE tenant=$1 AND scope=$2 AND generation=$3 AND service_schema=$4
                UNION ALL
                SELECT a.run_id, a.scope FROM members AS m
                JOIN bifrost_server.workflow_join_barrier AS b ON b.parent_run_id=m.run_id
                    AND b.service_schema=$4 AND b.tenant=$1 AND b.scope=m.scope
                CROSS JOIN generate_series(0, $5 - 1) AS arm(idx)
                JOIN bifrost_server.workflow_run AS a ON a.tenant=$1 AND a.service_schema=$4 AND a.generation=1
                    AND a.workflow_name=b.workflow_name AND a.workflow_version=b.workflow_version
                    AND a.scope=m.scope || chr(31) || 'fork:' || replace(b.barrier_id::text, '-', '') || ':' || arm.idx::text
            )
            SELECT scope FROM members WHERE scope <> $2
            """, connection);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(scope);
        cmd.Parameters.AddWithValue(generation);
        cmd.Parameters.AddWithValue(schema);
        cmd.Parameters.AddWithValue(Bifrost.Services.Compilation.PortableLimits.MaximumForkArms);
        var scopes = new List<string>();
        await using var rows = await cmd.ExecuteReaderAsync(token);
        while (await rows.ReadAsync(token))
        {
            scopes.Add(rows.GetString(0));
        }

        return scopes.ToArray();
    }

    internal static async Task<List<ResolvedKernelWork>> SearchKernelWorkAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string tenant,
        DateTimeOffset admittedFrom,
        DateTimeOffset admittedBefore,
        string? scope,
        long? generation,
        string[] forkScopes,
        string? physicalPool,
        int limit,
        DateTimeOffset? afterAdmittedAt,
        Guid? afterWorkId,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            return [];
        }

        var items = new List<ResolvedKernelWork>();
        await using var cmd = new NpgsqlCommand(SearchKernelSlotsSql, conn);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(admittedFrom);
        cmd.Parameters.AddWithValue(admittedBefore);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)scope ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = generation is { } g ? g : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)physicalPool ?? DBNull.Value });
        cmd.Parameters.AddWithValue(limit);
        cmd.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.TimestampTz,
            Value = afterAdmittedAt is { } cursorAt ? cursorAt : DBNull.Value,
        });
        cmd.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Uuid,
            Value = afterWorkId is { } cursorWork ? cursorWork : DBNull.Value,
        });
        cmd.Parameters.AddWithValue(forkScopes);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(await ReadActiveSlotWorkAsync(reader, cancellationToken));
        }

        return items;
    }

    /// <summary>The state of a run that a work stop reads with no lock, before it plans (DR-8 (e)).</summary>
    internal sealed record KernelWorkStopSnapshot(
        long Generation,
        int Revision,
        string Status,
        Guid? ActiveWorkId,
        Guid? StopDecisionId,
        string? Pool,
        DateTimeOffset? TakenAt,
        bool HasLiveSlot,
        string? EffectScope,
        string? RunOriginJson,
        string StateJson,
        string LoopsJson,
        int Attempt,
        KernelWorkStopAudit? Audit);

    /// <summary>The operator event of an earlier stop of the same work.</summary>
    internal sealed record KernelWorkStopAudit(string? Actor, string? Reason, DateTimeOffset RecordedAt, int Revision, string? Meta);

    /// <summary>The plan of a work stop, made from a snapshot with no transaction open.</summary>
    internal abstract record KernelWorkStopPlan
    {
        private KernelWorkStopPlan()
        {
        }

        /// <summary>The stop needs no write: the run is missing, the stop is a replay, or the stop conflicts.</summary>
        internal sealed record Answered(RemoteJobWorkStopStatus Status, DateTimeOffset RecordedAt, long CommittedRevision, string? Actor, string? Reason)
            : KernelWorkStopPlan;

        /// <summary>The stop commits <see cref="Commit"/> in one kernel call.</summary>
        internal sealed record Commit(
            WorkflowKernel Kernel,
            WorkflowKernel.TransitionCommit Command,
            DurableCoordinator.EmbeddedKernelTransition? Transition,
            string Pool,
            string? TargetPool,
            (WorkflowKernel.KernelSideRecord Record, IOutboxFlushHandle Wake, Guid EmissionId, string Schema)? Message)
            : KernelWorkStopPlan;
    }

    /// <summary>
    /// Reads the run of a work stop with no lock: the run row, its slot or retry queue row, its newest checkpoint, and the
    /// newest stop event of the same work. The stop plans from this snapshot, and its kernel call checks the revision.
    /// </summary>
    /// <returns>The snapshot, or null when the run is missing.</returns>
    internal static async Task<KernelWorkStopSnapshot?> ReadKernelWorkStopSnapshotAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        Guid workId,
        CancellationToken cancellationToken)
    {
        await using var cmd = dataSource.CreateCommand(
            """
            SELECT wr.generation, wr.revision, wr.status, wr.active_work_id, wr.stop_decision_id,
                   COALESCE(s.pool, wq.pool), COALESCE(s.taken_at, wq.queued_at), (s.pool IS NOT NULL),
                   wr.current_effect_scope, wr.run_origin::text,
                   COALESCE(cp.state_envelope::text, '{}'), COALESCE(cp.loop_iterations::text, '{}'), wr.attempt,
                   oe.actor, oe.reason, oe.recorded_at, oe.revision, oe.target_deployment_id
            FROM bifrost_server.workflow_run AS wr
            LEFT JOIN bifrost_server.workflow_slot AS s
              ON s.tenant = wr.tenant
             AND s.work_id = wr.active_work_id
            LEFT JOIN bifrost_server.workflow_queue AS wq
              ON wq.tenant = wr.tenant
             AND wq.workflow_name = wr.workflow_name
             AND wq.workflow_version = wr.workflow_version
             AND wq.scope = wr.scope
             AND wq.queue_kind = 1
            LEFT JOIN LATERAL (
                SELECT wc.state_envelope, wc.loop_iterations
                FROM bifrost_server.workflow_checkpoint AS wc
                WHERE wc.run_id = wr.run_id
                ORDER BY wc.revision DESC
                LIMIT 1
            ) AS cp ON TRUE
            LEFT JOIN LATERAL (
                SELECT e.actor, e.reason, e.recorded_at, e.revision, e.target_deployment_id
                FROM bifrost_server.workflow_operator_event AS e
                WHERE e.tenant = wr.tenant
                  AND e.workflow_name = wr.workflow_name
                  AND e.workflow_version = wr.workflow_version
                  AND e.scope = wr.scope
                  AND e.action = 'WorkStop'
                  AND e.target_node = $6
                ORDER BY e.event_id DESC
                LIMIT 1
            ) AS oe ON TRUE
            WHERE wr.tenant = $1
              AND wr.workflow_name = $2
              AND wr.workflow_version = $3
              AND wr.scope = $4
              AND wr.service_schema = $5
            """);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(workflowVersion);
        cmd.Parameters.AddWithValue(scope);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(workId.ToString("N"));
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        KernelWorkStopAudit? audit = await reader.IsDBNullAsync(15, cancellationToken)
            ? null
            : new KernelWorkStopAudit(
                await reader.IsDBNullAsync(13, cancellationToken) ? null : reader.GetString(13),
                await reader.IsDBNullAsync(14, cancellationToken) ? null : reader.GetString(14),
                await reader.GetFieldValueAsync<DateTimeOffset>(15, cancellationToken),
                reader.GetInt32(16),
                await reader.IsDBNullAsync(17, cancellationToken) ? null : reader.GetString(17));
        return new KernelWorkStopSnapshot(
            reader.GetInt64(0),
            reader.GetInt32(1),
            reader.GetString(2),
            await reader.IsDBNullAsync(3, cancellationToken) ? null : reader.GetGuid(3),
            await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetGuid(4),
            await reader.IsDBNullAsync(5, cancellationToken) ? null : reader.GetString(5),
            await reader.IsDBNullAsync(6, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(6, cancellationToken),
            reader.GetBoolean(7),
            await reader.IsDBNullAsync(8, cancellationToken) ? null : reader.GetString(8),
            await reader.IsDBNullAsync(9, cancellationToken) ? null : reader.GetString(9),
            reader.GetString(10),
            reader.GetString(11),
            reader.GetInt32(12),
            audit);
    }

    /// <summary>
    /// Plans a work stop from a snapshot, with no transaction open (DR-8 (e)). The planner runs the continuation of the
    /// stopped step for the outcome <c>Cancelled</c>, and the terminal message of an end is projected here too. So no
    /// planner and no binding runs while a kernel row lock is held.
    /// </summary>
    /// <remarks>
    /// The plan commits through <c>commit_transition_v1</c> in its stop mode. A continuation that is a dispatch commits
    /// with its staged dispatch. A continuation that is a wait or a composition rests at its node, and the pool that claims
    /// its queue row plans that position under the lease (DR-8 (b)). An end raises the generation in the same commit.
    /// </remarks>
    /// <returns>The answer with no write, or the one kernel call to send.</returns>
    internal static KernelWorkStopPlan PlanKernelWorkStop(
        KernelWorkStopSnapshot? snapshot,
        string serviceSchema,
        string tenant,
        Guid workId,
        Guid decisionId,
        long expectedRevision,
        string actor,
        string reason,
        DispatchIntent stoppedIntent,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        DurableTerminalMessages? terminalMessages,
        DateTimeOffset nowUtc,
        EmbeddedWorkflowKernelService? carriers = null)
    {
        if (snapshot is null)
        {
            return new KernelWorkStopPlan.Answered(RemoteJobWorkStopStatus.NotFound, default, 0, null, null);
        }

        if (snapshot.Audit is { } audit)
        {
            Guid? savedDecision = ReadStopMeta(audit.Meta, audit.RecordedAt).DecisionId ?? snapshot.StopDecisionId;
            return savedDecision == decisionId && expectedRevision == 0 && audit.Actor == actor && audit.Reason == reason
                ? new KernelWorkStopPlan.Answered(RemoteJobWorkStopStatus.Recorded, audit.RecordedAt, audit.Revision, audit.Actor, audit.Reason)
                : new KernelWorkStopPlan.Answered(RemoteJobWorkStopStatus.Conflict, default, 0, null, null);
        }

        if (expectedRevision != 0
            || snapshot.Status is not ("Running" or "Waiting")
            || snapshot.ActiveWorkId != workId
            || snapshot.Pool is not { } pool)
        {
            return new KernelWorkStopPlan.Answered(RemoteJobWorkStopStatus.Conflict, default, 0, null, null);
        }

        EmbeddedKernelRunOrigin? origin = string.IsNullOrWhiteSpace(snapshot.RunOriginJson)
            ? null
            : JsonSerializer.Deserialize(snapshot.RunOriginJson, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
        var inputs = origin is not null
            ? origin.ToInputs()
            : new WorkflowActivationInputs(snapshot.TakenAt ?? nowUtc, "{}");
        WorkflowWorkClass? workClass = origin?.WorkClass is { } wc ? (WorkflowWorkClass)wc : null;
        using var stateDoc = JsonDocument.Parse(snapshot.StateJson);
        JsonElement currentState = stateDoc.RootElement.Clone();
        var currentLoops = string.IsNullOrWhiteSpace(snapshot.LoopsJson) || snapshot.LoopsJson == "{}"
            ? ImmutableDictionary<string, int>.Empty
            : JsonSerializer.Deserialize(snapshot.LoopsJson, DurableDefaultJsonContext.Default.ImmutableDictionaryStringInt32)
                ?? ImmutableDictionary<string, int>.Empty;
        Guid effectGuid = Guid.TryParse(snapshot.EffectScope, out Guid parsedEff) ? parsedEff : Guid.Empty;
        int stoppedAttempt = snapshot.HasLiveSlot ? Math.Max(0, snapshot.Attempt) : Math.Max(0, snapshot.Attempt - 1);
        var stepPayload = new EmbeddedKernelStepPayload(
            stoppedIntent.Run,
            inputs,
            origin?.IngressActor,
            workClass,
            snapshot.Revision,
            currentState,
            currentLoops,
            stoppedIntent,
            effectGuid,
            snapshot.EffectScope ?? string.Empty,
            Attempt: Math.Max(1, stoppedAttempt + 1));
        string canonicalStopReason = snapshot.HasLiveSlot
            ? "An authorized stop withdrew work before its first worker launch."
            : "An authorized stop withdrew work before its first worker lease.";
        var transition = DurableCoordinator.PlanEmbeddedKernelContinuation(
            activations,
            routes,
            stepPayload,
            workId,
            new AllocationOutcome(AllocationOutcomeKind.Cancelled, Reason: canonicalStopReason),
            result: null,
            nowUtc);

        string depId = stoppedIntent.Run.ActivationId ?? throw new InvalidOperationException(StoppedRunNamesNoActivation);
        var run = new WorkflowKernel.Run(
            stoppedIntent.Run.Workflow.Name, stoppedIntent.Run.Workflow.Version, stoppedIntent.Run.Scope, depId, stoppedIntent.Run.GraphDigest, snapshot.Generation);
        DateTimeOffset effectiveTakenAt = snapshot.TakenAt ?? nowUtc;
        string stopMeta = string.Create(CultureInfo.InvariantCulture, $"{pool}|{effectiveTakenAt:O}|{decisionId:N}|{stoppedAttempt}");
        var stop = new WorkflowKernel.WorkStopRecord(
            WorkflowKernel.WorkId.From(workId), WorkflowKernel.DecisionId.From(decisionId), actor, reason, stopMeta, stoppedAttempt);
        string? node = transition?.NextNode;
        bool dispatch = node is not null && transition!.HasDispatch && !EntersComposition(transition);
        string targetPool = dispatch ? transition!.TargetPool ?? pool : pool;
        var carrier = dispatch && carriers is not null && carriers.TryGetPoolKernel(targetPool, out var target)
            ? carriers.CarrierFor(target, tenant, run, transition!, continuation: true)
            : null;
        Guid invocation = carrier?.Request.InvocationId ?? (dispatch ? transition!.PreparedInvocationId : null) ?? Guid.CreateVersion7();
        var message = node is null && transition is not null
            ? ProjectKernelTerminalMessage(terminalMessages, activations, transition, snapshot.RunOriginJson, snapshot.Revision + 1)
            : null;
        IReadOnlyList<WorkflowKernel.KernelSideRecord> records = transition?.SideRecords ?? [];
        if (message is { } projected)
        {
            records = [.. records, projected.Record];
        }

        var command = new WorkflowKernel.TransitionCommit
        {
            Run = KeyOf(tenant, run),
            Generation = WorkflowKernel.RunGeneration.From(snapshot.Generation),
            Revision = snapshot.Revision == 0 ? WorkflowKernel.RunRevision.Seeded : WorkflowKernel.RunRevision.From(snapshot.Revision),
            Status = node is null ? transition?.Status ?? "Cancelled" : "Running",
            Node = node,
            EffectScope = node is null ? null : invocation.ToString("N"),
            StateJson = transition?.StateJson ?? snapshot.StateJson,
            LoopsJson = transition?.LoopsJson ?? snapshot.LoopsJson,
            StagedJson = dispatch || (node is null && !string.IsNullOrEmpty(transition?.StagedJson)) ? transition!.StagedJson : null,
            Pool = node is null ? null : targetPool,
            Invocation = node is null ? null : WorkflowKernel.InvocationId.From(invocation),
            SideRecords = records,
            Stop = stop,
            Carrier = carrier,
        };
        return new KernelWorkStopPlan.Commit(ControlKernelFor(null, serviceSchema, pool), command, transition, pool, node is null ? null : targetPool, message);
    }

    /// <summary>The result of a work stop: its status and, for a stop that this call committed, its plan and outcome.</summary>
    internal sealed record KernelWorkStopResult(
        RemoteJobWorkStopStatus Status,
        DateTimeOffset RecordedAt,
        long CommittedRevision,
        string? Actor,
        string? Reason,
        KernelWorkStopPlan.Commit? Committed = null,
        KernelAppliedTransitionOutcome? Applied = null);

    /// <summary>
    /// Stops an in-flight kernel run (#533 DR-4, DR-8 (e)). Each attempt reads a snapshot with no lock, plans with no
    /// transaction open, and commits in one kernel call in a transaction that <paramref name="commitInTransaction"/> opens.
    /// A run that moved between the snapshot and the commit is planned again from a new snapshot.
    /// </summary>
    /// <returns>The status of the stop, and the plan and outcome of a stop that this call committed.</returns>
    internal static async Task<KernelWorkStopResult> StopKernelWorkAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        Guid workId,
        Guid decisionId,
        long expectedRevision,
        string actor,
        string reason,
        DispatchIntent stoppedIntent,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        DurableTerminalMessages? terminalMessages,
        Func<DateTimeOffset> now,
        Func<KernelWorkStopPlan.Commit, CancellationToken, Task<(WorkflowKernel.WaitInputCode Code, DateTimeOffset RecordedAt, KernelAppliedTransitionOutcome? Applied)>> commitInTransaction,
        CancellationToken cancellationToken,
        EmbeddedWorkflowKernelService? carriers = null)
    {
        for (int attempt = 0; attempt < KernelWorkStopAttemptLimit; attempt++)
        {
            var snapshot = await ReadKernelWorkStopSnapshotAsync(dataSource, serviceSchema, tenant, workflowName, workflowVersion, scope, workId, cancellationToken);
            var plan = PlanKernelWorkStop(
                snapshot, serviceSchema, tenant, workId, decisionId, expectedRevision, actor, reason, stoppedIntent, activations, routes, terminalMessages, now(), carriers);
            if (plan is KernelWorkStopPlan.Answered answered)
            {
                return new KernelWorkStopResult(answered.Status, answered.RecordedAt, answered.CommittedRevision, answered.Actor, answered.Reason);
            }

            var commit = (KernelWorkStopPlan.Commit)plan;
            var (code, recordedAt, applied) = await commitInTransaction(commit, cancellationToken);
            switch (code)
            {
                case WorkflowKernel.WaitInputCode.Applied:
                    return new KernelWorkStopResult(RemoteJobWorkStopStatus.Recorded, recordedAt, commit.Command.Revision.Value, actor, reason, commit, applied);
                case WorkflowKernel.WaitInputCode.Stale:
                case WorkflowKernel.WaitInputCode.Superseded:
                    continue;
                case WorkflowKernel.WaitInputCode.NotFound:
                    return new KernelWorkStopResult(RemoteJobWorkStopStatus.NotFound, default, 0, null, null);
                case WorkflowKernel.WaitInputCode.Duplicate:
                case WorkflowKernel.WaitInputCode.DecidedNotAdvanced:
                case WorkflowKernel.WaitInputCode.Buffered:
                case WorkflowKernel.WaitInputCode.WaitingForDecision:
                case WorkflowKernel.WaitInputCode.Busy:
                case WorkflowKernel.WaitInputCode.Conflict:
                case WorkflowKernel.WaitInputCode.Forbidden:
                case WorkflowKernel.WaitInputCode.Terminal:
                case WorkflowKernel.WaitInputCode.Expired:
                case WorkflowKernel.WaitInputCode.NotDue:
                case WorkflowKernel.WaitInputCode.Invalid:
                    return new KernelWorkStopResult(RemoteJobWorkStopStatus.Conflict, default, 0, null, null);
                default:
                    throw new InvalidOperationException("The store returned a transition code outside its closed set.");
            }
        }

        return new KernelWorkStopResult(RemoteJobWorkStopStatus.Conflict, default, 0, null, null);
    }

    /// <summary>Gets the number of times that a work stop plans again after its run moved between the snapshot and the commit.</summary>
    private const int KernelWorkStopAttemptLimit = 4;

    /// <summary>
    /// Commits a planned work stop in one kernel call in the transaction of the operator (DR-8 (e)). The call takes the
    /// generation row and then the run row, checks the expected revision and the stopped work, and writes the stop.
    /// </summary>
    /// <returns>The status, the time of the commit and the outcome to notify, or <c>Stale</c> when the run moved since the snapshot.</returns>
    internal static async Task<(WorkflowKernel.WaitInputCode Code, DateTimeOffset RecordedAt, KernelAppliedTransitionOutcome? Applied)> CommitKernelWorkStopAsync(
        NpgsqlTransaction transaction,
        KernelWorkStopPlan.Commit plan,
        CancellationToken cancellationToken)
    {
        var result = await plan.Kernel.CommitTransitionAsync(plan.Command with { CallerTransaction = transaction }, cancellationToken);
        var committed = result.Match<WorkflowKernel.CommittedTransition?>(
            applied: static value => value,
            stale: static () => null,
            busy: static () => null,
            notFound: static () => null,
            superseded: static () => null,
            terminal: static () => null,
            invalid: static invalid => throw new InvalidOperationException("The kernel refused the work stop: " + invalid.Reason),
            carrierRefused: static _ => null);
        if (committed is null)
        {
            return (result.Code, default, null);
        }

        KernelAppliedTransitionOutcome? applied = plan.Command.Node is not null
            ? new KernelAppliedTransitionOutcome(true, plan.Command.StagedJson is null ? null : plan.Transition?.NextIntent, plan.TargetPool, null, true)
            : SettlementOf(plan.Command.Run.Scope, plan.Command.Status) is not null
                ? new KernelAppliedTransitionOutcome(true, null, null, null, false, [new KernelPoolNotification(plan.Pool, QueuedDispatch: false, ScheduledWakeAtUtc: committed.Now)])
                : null;
        return (WorkflowKernel.WaitInputCode.Applied, committed.Now, applied);
    }

    /// <summary>
    /// Closes any prior-generation kernel run in <paramref name="scope"/> and releases its slot or queue entry inside
    /// the same transaction that advanced <c>bifrost_allocation.generation</c> (#533 DR-4, DR-9).
    /// </summary>
    internal static async Task SupersedeKernelRunsInScopeAsync(
        NpgsqlDataSource dataSource,
        NpgsqlTransaction transaction,
        string tenant,
        string scope,
        long newGeneration,
        string serviceSchema,
        CancellationToken cancellationToken)
    {
        var conn = transaction.Connection!;
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, transaction, cancellationToken))
        {
            return;
        }

        var slotTenants = new List<string>();
        var slotWorkIds = new List<Guid>();
        var slotLeaseIds = new List<Guid>();

        await using (var findSlots = new NpgsqlCommand(
            """
            SELECT s.tenant, s.work_id
            FROM bifrost_server.workflow_slot AS s
            JOIN bifrost_server.workflow_run AS wr
              ON wr.tenant = s.tenant
             AND wr.workflow_name = s.workflow_name
             AND wr.workflow_version = s.workflow_version
             AND wr.scope = s.scope
            WHERE wr.tenant = $1
              AND wr.scope = $2
              AND wr.service_schema = $3
              AND wr.generation < $4
            """,
            conn,
            transaction))
        {
            findSlots.Parameters.AddWithValue(tenant);
            findSlots.Parameters.AddWithValue(scope);
            findSlots.Parameters.AddWithValue(serviceSchema);
            findSlots.Parameters.AddWithValue(newGeneration);

            await using var reader = await findSlots.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                slotTenants.Add(reader.GetString(0));
                slotWorkIds.Add(reader.GetGuid(1));
                slotLeaseIds.Add(Guid.Empty);
            }
        }

        if (slotWorkIds.Count > 0)
        {
            await using var releaseCmd = new NpgsqlCommand("SELECT bifrost_server.release_slot_v2($1, $2, $3, true)", conn, transaction);
            releaseCmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = [.. slotTenants] });
            releaseCmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [.. slotWorkIds] });
            releaseCmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [.. slotLeaseIds] });
            _ = await releaseCmd.ExecuteScalarAsync(cancellationToken);
        }

        await using (var deleteQueue = new NpgsqlCommand(
            """
            DELETE FROM bifrost_server.workflow_queue AS wq
            USING bifrost_server.workflow_run AS wr
            WHERE wq.tenant = wr.tenant
              AND wq.workflow_name = wr.workflow_name
              AND wq.workflow_version = wr.workflow_version
              AND wq.scope = wr.scope
              AND wr.tenant = $1
              AND wr.scope = $2
              AND wr.service_schema = $3
              AND wr.generation < $4
            """,
            conn,
            transaction))
        {
            deleteQueue.Parameters.AddWithValue(tenant);
            deleteQueue.Parameters.AddWithValue(scope);
            deleteQueue.Parameters.AddWithValue(serviceSchema);
            deleteQueue.Parameters.AddWithValue(newGeneration);
            await deleteQueue.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var closeRuns = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_run
            SET status = CASE WHEN status IN ('Running', 'Waiting', 'Paused') THEN 'Superseded' ELSE status END,
                current_node = NULL,
                current_effect_scope = NULL,
                staged_dispatch = NULL,
                lease_id = NULL,
                lease_expires_at = NULL,
                attempt = 0,
                updated_at = clock_timestamp()
            WHERE tenant = $1
              AND scope = $2
              AND service_schema = $3
              AND generation < $4
              AND status IN ('Running', 'Waiting', 'Paused')
            """,
            conn,
            transaction);
        closeRuns.Parameters.AddWithValue(tenant);
        closeRuns.Parameters.AddWithValue(scope);
        closeRuns.Parameters.AddWithValue(serviceSchema);
        closeRuns.Parameters.AddWithValue(newGeneration);
        await closeRuns.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static AllocationOutcomeKind? MapTerminalOutcomeKind(string status) => status switch
    {
        "Succeeded" => AllocationOutcomeKind.Succeeded,
        "Failed" => AllocationOutcomeKind.Failed,
        "Cancelled" or "Stopped" => AllocationOutcomeKind.Cancelled,
        "Superseded" => AllocationOutcomeKind.Superseded,
        "ReviewRequired" => AllocationOutcomeKind.ReviewRequired,
        _ => null,
    };

    internal static EdgeKind? MapTerminalStatus(string status) => status switch
    {
        "Succeeded" => EdgeKind.Success,
        "Failed" => EdgeKind.Failure,
        "Cancelled" or "Stopped" => EdgeKind.Cancelled,
        "Superseded" => EdgeKind.Superseded,
        "ReviewRequired" => EdgeKind.ReviewRequired,
        "TimedOut" => EdgeKind.TimedOut,
        "Rejected" => EdgeKind.Rejected,
        _ => null,
    };

    internal static KernelRunSnapshot ToRunSnapshot(StoredKernelRunRow row)
    {
        var runIdentity = new WorkflowRunIdentity(
            row.Tenant,
            row.Scope,
            row.Generation,
            new VersionedKey(row.WorkflowName, row.WorkflowVersion),
            row.GraphDigest)
        {
            ActivationId = row.ActivationId,
        };
        var inputs = row.Origin is { } origin
            ? origin.ToInputs()
            : new WorkflowActivationInputs(row.StartedAt, "{}");
        using var stateDoc = JsonDocument.Parse(row.StateJson);
        JsonElement state = stateDoc.RootElement.Clone();
        var loops = string.IsNullOrWhiteSpace(row.LoopsJson) || row.LoopsJson == "{}"
            ? ImmutableDictionary<string, int>.Empty
            : JsonSerializer.Deserialize(row.LoopsJson, DurableDefaultJsonContext.Default.ImmutableDictionaryStringInt32)
                ?? ImmutableDictionary<string, int>.Empty;
        var staged = string.IsNullOrWhiteSpace(row.StagedDispatchJson)
            ? null
            : JsonSerializer.Deserialize(row.StagedDispatchJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);

        WorkflowWorkClass? workClass = row.Origin?.WorkClass is { } wc ? (WorkflowWorkClass)wc : null;
        WorkflowProducerOrigin? producerOrigin = row.OperationKey is { Length: > 0 } opKey && row.Origin?.StateSchema is { Length: > 0 } stateSchema
            ? new WorkflowProducerOrigin(opKey, stateSchema)
            : null;

        Guid? stagedInvId = staged?.InvocationId is { } stInv && stInv != Guid.Empty ? stInv : null;
        WorkflowRollbackState? rollbackState = staged?.RollbackId is { } rbId
            ? new WorkflowRollbackState(
                rbId,
                staged.RollbackReason ?? string.Empty,
                staged.RollbackActor,
                staged.RollbackFinalOutcome switch
                {
                    "Failed" or "Failure" => EdgeKind.Failure,
                    "Superseded" => EdgeKind.Superseded,
                    _ => EdgeKind.Cancelled,
                },
                staged.QuiescingForkId,
                staged.CompensationStepOrd,
                row.CurrentNode is not null && staged.CompensationStepOrd.HasValue ? stagedInvId : null,
                staged.CompensationAttempt ?? 0,
                staged.RollbackCompleted)
            : null;

        return new KernelRunSnapshot(
            row.RunId,
            runIdentity,
            inputs,
            string.Empty,
            row.InitialStateJson,
            state,
            row.Revision,
            row.Origin?.FirstInvocationId,
            row.CurrentNode is not null ? stagedInvId : null,
            row.CurrentNode,
            row.CurrentNode is not null
                ? staged?.CursorId is { } cursor && cursor != Guid.Empty ? cursor
                    : Guid.TryParse(row.CurrentEffectScope, out var effect) ? effect : null
                : null,
            loops)
        {
            IngressActor = row.Origin?.IngressActor,
            ParentCallId = TryExtractChildCallId(row.Scope),
            Partition = row.Origin?.Partition,
            ProducerOrigin = producerOrigin,
            WorkClass = workClass,
            TerminalOutcome = MapTerminalStatus(row.Status),
            LastTerminalInvocation = MapTerminalStatus(row.Status) is not null
                ? stagedInvId ?? (row.Origin?.FirstCursorId is not null ? row.Origin.FirstInvocationId : null)
                : null,
            Rollback = rollbackState,
        };
    }

    private static WorkflowInspectedRun MapInspectedRun(StoredKernelRunRow row)
    {
        string[] visited = string.IsNullOrWhiteSpace(row.VisitedNodesJson)
            ? []
            : JsonSerializer.Deserialize(row.VisitedNodesJson, DurableDefaultJsonContext.Default.StringArray) ?? [];
        var startedAt = row.Origin?.CapturedAt ?? row.StartedAt;
        return new WorkflowInspectedRun(
            RunId: row.RunId,
            Workflow: new VersionedKey(row.WorkflowName, row.WorkflowVersion),
            Tenant: row.Tenant,
            Scope: row.Scope,
            Generation: row.Generation,
            NextNode: row.CurrentNode,
            TerminalOutcome: MapTerminalStatus(row.Status),
            StartedAt: startedAt,
            UpdatedAt: row.UpdatedAt,
            VisitedNodes: visited);
    }

    private static async ValueTask<ResolvedKernelWork> ReadActiveSlotWorkAsync(
        NpgsqlDataReader reader,
        CancellationToken cancellationToken)
    {
        string pool = reader.GetString(0);
        Guid workId = reader.GetGuid(1);
        Guid slotInvId = reader.GetGuid(2);
        DateTimeOffset takenAt = await reader.GetFieldValueAsync<DateTimeOffset>(3, cancellationToken);
        Guid? leaseId = await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetGuid(4);
        DateTimeOffset? leaseExpiresAt = await reader.IsDBNullAsync(5, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(5, cancellationToken);
        bool liveLease = reader.GetBoolean(6);
        int attempt = reader.GetInt32(7);
        var runRow = await ReadStoredKernelRunColumnsAsync(reader, 8, cancellationToken);
        var staged = string.IsNullOrWhiteSpace(runRow.StagedDispatchJson)
            ? null
            : JsonSerializer.Deserialize(runRow.StagedDispatchJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
        Guid stepInvId = staged?.InvocationId ?? slotInvId;

        return new ResolvedKernelWork(
            runRow.Tenant,
            pool,
            workId,
            stepInvId,
            takenAt,
            leaseId,
            leaseExpiresAt,
            liveLease,
            attempt,
            runRow,
            runRow.Revision,
            runRow.CurrentNode ?? string.Empty,
            runRow.StateJson,
            staged);
    }

    private static async ValueTask<StoredKernelRunRow> ReadStoredKernelRunColumnsAsync(
        NpgsqlDataReader reader,
        int offset,
        CancellationToken cancellationToken)
    {
        Guid runId = reader.GetGuid(offset + 0);
        string rowTenant = reader.GetString(offset + 1);
        string rowWfName = reader.GetString(offset + 2);
        int rowWfVer = reader.GetInt32(offset + 3);
        string rowScope = reader.GetString(offset + 4);
        string activationId = reader.GetString(offset + 5);
        string graphDigest = reader.GetString(offset + 6);
        long generation = reader.GetInt64(offset + 7);
        int revision = reader.GetInt32(offset + 8);
        string status = reader.GetString(offset + 9);
        string? currentNode = await reader.IsDBNullAsync(offset + 10, cancellationToken) ? null : reader.GetString(offset + 10);
        string stateJson = reader.GetString(offset + 11);
        string initialStateJson = reader.GetString(offset + 12);
        string loopsJson = reader.GetString(offset + 13);
        string visitedJson = reader.GetString(offset + 14);
        string? operationKey = await reader.IsDBNullAsync(offset + 15, cancellationToken) ? null : reader.GetString(offset + 15);
        string? effectScope = await reader.IsDBNullAsync(offset + 16, cancellationToken) ? null : reader.GetString(offset + 16);
        string? stagedJson = await reader.IsDBNullAsync(offset + 17, cancellationToken) ? null : reader.GetString(offset + 17);
        Guid? activeWorkId = await reader.IsDBNullAsync(offset + 18, cancellationToken) ? null : reader.GetGuid(offset + 18);
        DateTimeOffset startedAt = await reader.GetFieldValueAsync<DateTimeOffset>(offset + 19, cancellationToken);
        DateTimeOffset updatedAt = await reader.GetFieldValueAsync<DateTimeOffset>(offset + 20, cancellationToken);
        string serviceSchema = reader.GetString(offset + 21);
        string? originJson = await reader.IsDBNullAsync(offset + 22, cancellationToken) ? null : reader.GetString(offset + 22);
        Guid? stopDecisionId = await reader.IsDBNullAsync(offset + 23, cancellationToken) ? null : reader.GetGuid(offset + 23);

        EmbeddedKernelRunOrigin? origin = string.IsNullOrWhiteSpace(originJson)
            ? null
            : JsonSerializer.Deserialize(originJson, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);

        return new StoredKernelRunRow(
            runId,
            rowTenant,
            rowWfName,
            rowWfVer,
            rowScope,
            activationId,
            graphDigest,
            generation,
            revision,
            status,
            currentNode,
            stateJson,
            initialStateJson,
            loopsJson,
            visitedJson,
            operationKey,
            effectScope,
            stagedJson,
            activeWorkId,
            startedAt,
            updatedAt,
            serviceSchema,
            origin,
            stopDecisionId);
    }

    /// <summary>
    /// Seeds the kernel capacity of a pool, or reads the capacity that is already there, in one statement. It tells
    /// whether the stored capacity, tenant capacity and ordering policy equal the configured ones and no relaxed or fair
    /// admission is open. The embedded host calls it once for each pool when it starts.
    /// </summary>
    /// <param name="conn">An open connection.</param>
    /// <param name="pool">The pool.</param>
    /// <param name="pendingLimits">The configured capacity.</param>
    /// <param name="allocLimits">The configured allocation limits.</param>
    /// <param name="cancellationToken">A token that cancels the read.</param>
    /// <returns><see langword="true"/> when the stored pool matches the configuration.</returns>
    internal static async ValueTask<bool> TrySeedKernelPoolAsync(
        NpgsqlDataSource dataSource,
        NpgsqlConnection conn,
        string pool,
        WorkflowPendingLimits pendingLimits,
        AllocationLimits allocLimits,
        CancellationToken cancellationToken)
    {
        string expectedPolicy = allocLimits.OrderingIdentity ?? string.Empty;
        await using var seedCmd = new NpgsqlCommand(SeedPoolSql, conn);
        seedCmd.Parameters.AddWithValue(pool);
        seedCmd.Parameters.AddWithValue(pendingLimits.Pool);
        seedCmd.Parameters.AddWithValue(pendingLimits.PerTenant);
        seedCmd.Parameters.AddWithValue(expectedPolicy);
        await using var call = await EnterFenceAsync(dataSource, cancellationToken);
        await using var fenced = await call.ReadStatementAsync(seedCmd, cancellationToken);
        var seedReader = fenced.Reader;
        if (!await seedReader.ReadAsync(cancellationToken))
        {
            return false;
        }

        int? actualCap = await seedReader.IsDBNullAsync(0, cancellationToken) ? null : seedReader.GetInt32(0);
        int? actualTenantCap = await seedReader.IsDBNullAsync(1, cancellationToken) ? null : seedReader.GetInt32(1);
        string actualPolicy = seedReader.GetString(2);
        int relaxedVersion = seedReader.GetInt32(3);
        int fairnessPending = seedReader.GetInt32(4);
        int fairnessConcurrency = seedReader.GetInt32(5);
        return actualCap == pendingLimits.Pool &&
            actualTenantCap == pendingLimits.PerTenant &&
            string.Equals(actualPolicy, expectedPolicy, StringComparison.Ordinal) &&
            relaxedVersion == 0 &&
            fairnessPending == 0 &&
            fairnessConcurrency == 0;
    }

    /// <summary>
    /// Configures the pool row of a pool that needs a carrier, as the first reservation of the allocator does, so the
    /// carried start and the carrier hand-off find the configuration that they check (DR-8). The embedded host calls it
    /// once for each such pool when it starts. One transaction: the fence goes with its first statement, then the
    /// configuration of the allocator. A pool with another configuration writes nothing and gives false.
    /// </summary>
    /// <param name="dataSource">The data source.</param>
    /// <param name="pool">The pool.</param>
    /// <param name="pendingLimits">The configured pending limits.</param>
    /// <param name="allocLimits">The configured allocation limits and dispatch policy.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <returns><see langword="true"/> when the pool row has the configuration.</returns>
    internal static async ValueTask<bool> TryConfigureCarrierPoolAsync(
        NpgsqlDataSource dataSource,
        string pool,
        WorkflowPendingLimits pendingLimits,
        AllocationLimits allocLimits,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var call = await EnterFenceAsync(dataSource, cancellationToken);
        await using var transaction = await conn.BeginTransactionAsync(cancellationToken);
        await call.StageAsync(transaction, cancellationToken);
        await using (var first = new NpgsqlCommand("SELECT 1", conn, transaction))
        {
            _ = await call.ScalarInTransactionAsync(first, cancellationToken);
        }

        try
        {
            await new PostgresAllocator().ConfigureWorkflowPoolAsync(transaction, pool, pendingLimits, allocLimits, cancellationToken);
        }
        catch (InvalidOperationException)
        {
            await transaction.RollbackAsync(cancellationToken);
            await call.NoMutationAsync();
            return false;
        }

        await call.CommitAsync(transaction, cancellationToken);
        return true;
    }

    /// <summary>
    /// Tells whether the generation of a kernel run is gone, or the run is no longer open in it. A host calls it after a
    /// fenced transition, before it releases the slot of the run. One statement on its own connection.
    /// </summary>
    /// <param name="dataSource">The data source.</param>
    /// <param name="tenant">The tenant of the grant.</param>
    /// <param name="run">The run.</param>
    /// <param name="cancellationToken">A token that cancels the read.</param>
    /// <returns><see langword="true"/> when the run is closed or superseded.</returns>
    internal static async ValueTask<bool> IsKernelRunClosedOrSupersededAsync(
        NpgsqlDataSource dataSource, string tenant, WorkflowKernel.Run run, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var checkCmd = new NpgsqlCommand(IsRunClosedOrSupersededSql, conn);
        checkCmd.Parameters.AddWithValue(tenant);
        checkCmd.Parameters.AddWithValue(run.Scope);
        checkCmd.Parameters.AddWithValue(run.Generation);
        checkCmd.Parameters.AddWithValue(run.WorkflowName);
        checkCmd.Parameters.AddWithValue(run.WorkflowVersion);
        return await checkCmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>
    /// Renews the kernel leases that a host holds, in one statement. A lease is renewed only while it is live and its
    /// generation exists; the new expiry derives from the clock of the database.
    /// </summary>
    /// <param name="dataSource">The data source.</param>
    /// <param name="tenants">The tenant of each lease.</param>
    /// <param name="workflowNames">The workflow name of each lease.</param>
    /// <param name="workflowVersions">The workflow version of each lease.</param>
    /// <param name="scopes">The scope of each lease.</param>
    /// <param name="workIds">The work of each lease.</param>
    /// <param name="leaseIds">The lease of each item.</param>
    /// <param name="leaseDuration">The length of the renewed lease.</param>
    /// <param name="cancellationToken">A token that cancels the renewal.</param>
    /// <returns>The work ids whose lease was renewed.</returns>
    internal static async ValueTask<HashSet<Guid>> RenewKernelLeasesAsync(
        NpgsqlDataSource dataSource,
        string[] tenants,
        string[] workflowNames,
        int[] workflowVersions,
        string[] scopes,
        Guid[] workIds,
        Guid[] leaseIds,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        var renewed = new HashSet<Guid>(tenants.Length);
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(RenewKernelLeasesSql, conn);
        AddLeaseArrays(cmd, tenants, workflowNames, workflowVersions, scopes, workIds, leaseIds);
        cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = leaseDuration });
        await using var call = await EnterFenceAsync(dataSource, cancellationToken);
        await using var fenced = await call.ReadStatementAsync(cmd, cancellationToken);
        while (await fenced.Reader.ReadAsync(cancellationToken))
        {
            renewed.Add(fenced.Reader.GetGuid(0));
        }

        return renewed;
    }

    /// <summary>
    /// Opens the recovery fence of one store write through <paramref name="dataSource"/> (DR-10). A data source with no
    /// enrolled fence gets the call that sends each command as it is.
    /// </summary>
    private static ValueTask<WorkflowKernel.FencedCall> EnterFenceAsync(NpgsqlDataSource? dataSource, CancellationToken cancellationToken) =>
        WorkflowKernel.EnterFenceAsync(KernelRecoveryFence.Of(dataSource), cancellationToken);

    /// <summary>
    /// Ends the kernel leases that a stopping host still owns, in one statement, so a fresh host can claim the runs at
    /// once. It does not wait for cancellation, so a stopping host always releases what it holds.
    /// </summary>
    /// <param name="dataSource">The data source.</param>
    /// <param name="tenants">The tenant of each lease.</param>
    /// <param name="workflowNames">The workflow name of each lease.</param>
    /// <param name="workflowVersions">The workflow version of each lease.</param>
    /// <param name="scopes">The scope of each lease.</param>
    /// <param name="workIds">The work of each lease.</param>
    /// <param name="leaseIds">The lease of each item.</param>
    /// <returns>A task that completes after the statement.</returns>
    internal static async Task ExpireOwnedKernelLeasesAsync(
        NpgsqlDataSource dataSource,
        string[] tenants,
        string[] workflowNames,
        int[] workflowVersions,
        string[] scopes,
        Guid[] workIds,
        Guid[] leaseIds)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        await using var conn = await dataSource.OpenConnectionAsync(CancellationToken.None);
        await using var cmd = new NpgsqlCommand(ExpireOwnedKernelLeasesSql, conn);
        AddLeaseArrays(cmd, tenants, workflowNames, workflowVersions, scopes, workIds, leaseIds);
        await using var call = await EnterFenceAsync(dataSource, CancellationToken.None);
        await call.ExecuteStatementAsync(cmd, CancellationToken.None);
    }

    private static void AddLeaseArrays(
        NpgsqlCommand cmd, string[] tenants, string[] workflowNames, int[] workflowVersions, string[] scopes, Guid[] workIds, Guid[] leaseIds)
    {
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = tenants });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = workflowNames });
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = workflowVersions });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopes });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = workIds });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = leaseIds });
    }
}
