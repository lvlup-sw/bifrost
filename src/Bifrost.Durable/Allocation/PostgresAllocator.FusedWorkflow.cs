// =============================================================================
// <copyright file="PostgresAllocator.FusedWorkflow.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Conventions;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Allocation;

internal readonly record struct CompleteLeaseBatchEntry(
    DispatchAddress Address,
    Guid WorkId,
    Guid LeaseId,
    AllocationOutcomeKind OutcomeKind,
    string? ResultReference,
    string? Reason);

internal readonly record struct CompleteLeaseBatchRow(
    long? ActiveGeneration,
    long? VisitGeneration,
    Guid? ActualWorkId,
    long? AppliedRevision,
    DateTimeOffset RecordedAt);

internal readonly record struct DirectLeaseCandidate(
    AllocationRequest Request,
    Guid WorkId,
    Guid LeaseId);

internal readonly record struct BatchPendingIntentCandidate(
    AllocationRequest Request,
    int Priority,
    int InitialStripe,
    string LaneKey,
    bool HasVirtualRank,
    long RankOffset);

public sealed partial class PostgresAllocator
{
    // Inline copy of bifrost_allocation.complete_lease_batch_fast (migration 0034), run as an auto-prepared
    // statement behind a transaction-local planner pin. PostgreSQL before 18 parses and plans a LANGUAGE sql function
    // again on every call; a prepared statement is planned once. InlineAllocatorSqlParityTests keeps the copy equal
    // to the installed function.
    private const string CompleteLeaseBatchSql = """
        WITH input AS (
            SELECT u.ord, u.tenant, u.scope, u.expected_gen, u.invocation_id, u.work_id, u.lease_id, u.outcome_kind, u.result_ref, u.reason
            FROM unnest($1::int[], $2::text[], $3::text[], $4::bigint[], $5::uuid[], $6::uuid[], $7::uuid[], $8::int[], $9::text[], $10::text[])
                AS u(ord, tenant, scope, expected_gen, invocation_id, work_id, lease_id, outcome_kind, result_ref, reason)
        ),
        locked_gen AS MATERIALIZED (
            SELECT g.tenant, g.scope, g.generation AS active_gen
            FROM bifrost_allocation.generation AS g
            JOIN (SELECT DISTINCT inp.tenant, inp.scope FROM input AS inp) AS d
              ON g.tenant = d.tenant AND g.scope = d.scope
            ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
            FOR SHARE OF g
        ),
        timing AS MATERIALIZED (
            SELECT clock_timestamp() AS now
        ),
        current_intent AS MATERIALIZED (
            SELECT inp.ord, inp.tenant, inp.scope, inp.expected_gen, inp.invocation_id, inp.work_id, inp.lease_id,
                   inp.outcome_kind, inp.result_ref, inp.reason,
                   lg.active_gen,
                   i.generation AS visit_gen,
                   i.work_id AS actual_work_id,
                   i.outcome_kind AS existing_kind,
                   i.lease_id AS active_lease_id,
                   i.lease_expires_at,
                   i.fast_claim AS was_fast_claim,
                   i.fast_lease_id
            FROM input AS inp
            LEFT JOIN locked_gen AS lg ON lg.tenant = inp.tenant AND lg.scope = inp.scope
            LEFT JOIN bifrost_allocation.intent AS i ON i.tenant = inp.tenant AND i.invocation_id = inp.invocation_id
        ),
        eligible AS MATERIALIZED (
            SELECT ci.*, t.now
            FROM current_intent AS ci
            CROSS JOIN timing AS t
            WHERE ci.active_gen = ci.expected_gen
              AND ci.visit_gen = ci.expected_gen
              AND ci.actual_work_id = ci.work_id
              AND ci.existing_kind IS NULL
              AND ci.active_lease_id = ci.lease_id
              AND ci.lease_expires_at > t.now
        ),
        revised AS MATERIALIZED (
            UPDATE bifrost_allocation.intent AS i
            SET external_recheck_at = NULL,
                outcome_kind = e.outcome_kind::smallint,
                revision = i.revision + 1,
                lease_id = NULL,
                lease_expires_at = NULL,
                completed_at = CASE WHEN i.revision = 0 AND e.was_fast_claim AND e.fast_lease_id IS NOT NULL THEN e.now ELSE i.completed_at END,
                result_reference = CASE WHEN i.revision = 0 AND e.was_fast_claim AND e.fast_lease_id IS NOT NULL THEN NULLIF(e.result_ref, '') ELSE i.result_reference END,
                outcome_reason = CASE WHEN i.revision = 0 AND e.was_fast_claim AND e.fast_lease_id IS NOT NULL THEN NULLIF(e.reason, '') ELSE i.outcome_reason END
            FROM eligible AS e
            WHERE i.tenant = e.tenant AND i.work_id = e.work_id
              AND i.outcome_kind IS NULL AND i.lease_id = e.lease_id AND i.lease_expires_at > e.now
            RETURNING e.ord, i.tenant, i.work_id, i.revision, e.outcome_kind, e.result_ref, e.reason, e.lease_id, e.now, e.was_fast_claim, e.fast_lease_id
        ),
        written AS (
            INSERT INTO bifrost_allocation.outcome (
                tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
            SELECT r.tenant, r.work_id, r.revision, r.outcome_kind::smallint,
                   NULLIF(r.result_ref, ''), NULLIF(r.reason, ''), r.lease_id, r.now
            FROM revised AS r
            WHERE NOT (r.was_fast_claim AND r.fast_lease_id IS NOT NULL AND r.revision = 1)
            RETURNING tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at
        ),
        finished AS (
            INSERT INTO bifrost_allocation.attempt_event (
                tenant, work_id, sequence, attempt, kind, recorded_at, outcome_revision)
            SELECT w.tenant, w.work_id, a.sequence + 1, a.attempt, 3, w.recorded_at, w.revision
            FROM written AS w
            JOIN revised AS r ON r.tenant = w.tenant AND r.work_id = w.work_id
            CROSS JOIN LATERAL (
                SELECT ae.sequence, ae.attempt, ae.lease_fingerprint
                FROM bifrost_allocation.attempt_event AS ae
                WHERE ae.tenant = w.tenant AND ae.work_id = w.work_id
                ORDER BY ae.sequence DESC LIMIT 1
            ) AS a
            WHERE NOT r.was_fast_claim
              AND a.lease_fingerprint = sha256(uuid_send(w.lease_id))
        )
        SELECT ci.ord,
               ci.active_gen,
               ci.visit_gen,
               ci.actual_work_id,
               r.revision,
               r.now
        FROM current_intent AS ci
        LEFT JOIN revised AS r ON r.ord = ci.ord
        ORDER BY ci.ord;
        """;

    // Inline copy of bifrost_allocation.try_record_and_lease_direct_batch_fast (migration 0034), run as an auto-prepared
    // statement behind a transaction-local planner pin. PostgreSQL before 18 parses and plans a LANGUAGE sql function
    // again on every call; a prepared statement is planned once. InlineAllocatorSqlParityTests keeps the copy equal
    // to the installed function.
    private const string TryRecordAndLeaseDirectBatchSql = """
        WITH pool_state AS MATERIALIZED (
            SELECT p.pool,
                   bifrost_allocation.locked_open_work_count(p.pool, $12::int) AS open_pool
            FROM bifrost_allocation.pool AS p
            WHERE p.pool = $1::text
              AND p.workflow_capacity = $10::int
              AND p.workflow_tenant_capacity = $11::int
              AND COALESCE(p.virtual_policy, '') = $19::text
              AND p.relaxed_version = 0
              AND coalesce(p.fairness_pending, 0) = 0
              AND coalesce(p.fairness_concurrency, 0) = 0
              AND (NOT $14::boolean OR NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $1::text))
            FOR NO KEY UPDATE OF p
        ),
        timing AS MATERIALIZED (
            SELECT clock_timestamp() AS now
        ),
        candidates AS (
            SELECT u.ord, u.tenant, u.invocation_id, u.scope, u.generation, u.op_key, u.fingerprint, u.payload,
                   u.deadline, u.work_id, u.lease_id,
                   row_number() OVER (ORDER BY u.ord) AS pool_rank,
                   row_number() OVER (PARTITION BY u.tenant ORDER BY u.ord) AS tenant_rank
            FROM unnest($2::int[], $3::text[], $4::uuid[], $5::text[], $6::bigint[], $7::text[], $8::bytea[], $9::text[],
                        $15::timestamptz[], $16::uuid[], $17::uuid[])
                AS u(ord, tenant, invocation_id, scope, generation, op_key, fingerprint, payload, deadline, work_id, lease_id)
        ),
        tenant_open AS MATERIALIZED (
            SELECT dt.tenant,
                   CASE WHEN $13::int >= $12::int THEN 0 ELSE
                       bifrost_allocation.locked_open_tenant_count($1::text, dt.tenant, $13::int)
                   END AS open_cnt
            FROM (SELECT DISTINCT tenant FROM candidates) AS dt
        ),
        gen_check AS MATERIALIZED (
            SELECT g.tenant, g.scope, g.generation
            FROM bifrost_allocation.generation AS g
            JOIN (SELECT DISTINCT c.tenant, c.scope FROM candidates AS c) AS dg
              ON g.tenant = dg.tenant AND g.scope = dg.scope
            ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
            FOR SHARE OF g
        ),
        inserted AS (
            INSERT INTO bifrost_allocation.intent (
                tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload,
                deadline, work_id, admitted_at, lease_id, lease_expires_at, ever_leased, fast_claim, fast_lease_id,
                receipt_replay_until)
            SELECT c.tenant, c.invocation_id, c.scope, c.generation, $1::text, c.op_key, c.fingerprint, c.payload,
                   c.deadline, c.work_id, t.now, c.lease_id, t.now + $18::interval, TRUE, TRUE, c.lease_id,
                   CASE WHEN $20::interval > interval '0' THEN t.now + $20::interval END
            FROM candidates AS c
            CROSS JOIN pool_state AS ps
            CROSS JOIN timing AS t
            JOIN tenant_open AS tob ON tob.tenant = c.tenant
            JOIN gen_check AS gc ON gc.tenant = c.tenant AND gc.scope = c.scope AND gc.generation = c.generation
            WHERE t.now < c.deadline
              AND ps.open_pool + c.pool_rank <= $12::int
              AND tob.open_cnt + c.tenant_rank <= $13::int
            ON CONFLICT DO NOTHING
            RETURNING tenant, invocation_id, work_id, admitted_at AS adm
        )
        SELECT c.ord, ins.adm
        FROM candidates AS c
        JOIN inserted AS ins ON ins.tenant = c.tenant AND ins.invocation_id = c.invocation_id AND ins.work_id = c.work_id
        ORDER BY c.ord;
        """;

    internal static Task<Dictionary<int, DateTimeOffset>> TryRecordAndLeaseDirectBatchAsync(
        NpgsqlTransaction transaction,
        string pool,
        WorkflowPendingLimits pending,
        AllocationLimits limits,
        TimeSpan leaseDuration,
        IReadOnlyList<DirectLeaseCandidate> candidates,
        CancellationToken cancellationToken,
        IReadOnlyList<CompleteLeaseBatchEntry>? releasesFirst = null)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        return TryRecordAndLeaseDirectBatchAsync(
            transaction.Connection!,
            transaction,
            pool,
            pending,
            limits,
            leaseDuration,
            candidates,
            cancellationToken,
            releasesFirst);
    }

    /// <remarks>The pinned batch executes the statement with the parameters collected by the shared helpers.</remarks>
    internal static async Task<Dictionary<int, DateTimeOffset>> TryRecordAndLeaseDirectBatchAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string pool,
        WorkflowPendingLimits pending,
        AllocationLimits limits,
        TimeSpan leaseDuration,
        IReadOnlyList<DirectLeaseCandidate> candidates,
        CancellationToken cancellationToken,
        IReadOnlyList<CompleteLeaseBatchEntry>? releasesFirst = null)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        ArgumentNullException.ThrowIfNull(candidates);
        var leased = new Dictionary<int, DateTimeOffset>(candidates.Count);
        int count = candidates.Count;
        if (count == 0)
        {
            return leased;
        }

        bool releasing = releasesFirst is { Count: > 0 } && transaction is not null;
        using var releaseColumns = releasing ? CompleteLeaseUnnestColumns.RentAndPack(releasesFirst!) : default;
        using var directColumns = DirectLeaseUnnestColumns.RentAndPack(candidates);

        await using var batch = new NpgsqlBatch(connection, transaction);
        PlannerPinnedCommand.AddPin(batch);
        if (releasing)
        {
            var release = new NpgsqlBatchCommand(CompleteLeaseBatchSql);
            releaseColumns.BindTo(release.Parameters);
            batch.BatchCommands.Add(release);
        }

        var lease = new NpgsqlBatchCommand(TryRecordAndLeaseDirectBatchSql);
        directColumns.BindTryRecordAndLeaseTo(lease.Parameters, pool, pending, limits, leaseDuration);
        batch.BatchCommands.Add(lease);
        await using var reader = await batch.ExecuteReaderAsync(cancellationToken);
        await PlannerPinnedCommand.SkipPinAsync(reader, cancellationToken);
        if (releasing)
        {
            while (await reader.ReadAsync(cancellationToken))
            {
            }

            await reader.NextResultAsync(cancellationToken);
        }

        while (await reader.ReadAsync(cancellationToken))
        {
            leased[reader.GetInt32(0)] = AsUtc(reader.GetDateTime(1));
        }

        return leased;
    }

    private const string TryRecordOverflowPendingBatchSql = """
        WITH pool_state AS MATERIALIZED (
            SELECT p.pool,
                   (SELECT count(*)::int FROM (
                       SELECT 1 FROM bifrost_allocation.workflow_pending AS wp
                       WHERE wp.pool = p.pool
                       LIMIT $9) AS pp) AS pending_pool
            FROM bifrost_allocation.pool AS p
            WHERE p.pool = $1
              AND p.workflow_capacity = $9
              AND p.workflow_tenant_capacity = $10
              AND COALESCE(p.virtual_policy, '') = $13
              AND p.relaxed_version = 0
              AND coalesce(p.fairness_pending, 0) = 0
              AND coalesce(p.fairness_concurrency, 0) = 0
            FOR KEY SHARE OF p
        ),
        timing AS MATERIALIZED (
            SELECT clock_timestamp() AS now
        ),
        candidates AS (
            SELECT u.ord, u.tenant, u.invocation_id, u.scope, u.generation, u.op_key, u.fingerprint, u.payload,
                   u.deadline,
                   row_number() OVER (ORDER BY u.ord) AS pool_rank,
                   row_number() OVER (PARTITION BY u.tenant ORDER BY u.ord) AS tenant_rank
            FROM unnest($2::int[], $3::text[], $4::uuid[], $5::text[], $6::bigint[], $7::text[], $8::bytea[], $11::text[],
                        $12::timestamptz[])
                AS u(ord, tenant, invocation_id, scope, generation, op_key, fingerprint, payload, deadline)
        ),
        tenant_pending AS MATERIALIZED (
            SELECT dt.tenant,
                   CASE WHEN $10 >= $9 THEN 0 ELSE (
                       SELECT count(*)::int FROM (
                           SELECT 1 FROM bifrost_allocation.workflow_pending AS tp
                           WHERE tp.pool = $1 AND tp.tenant = dt.tenant
                           LIMIT $10) AS trows
                   ) END AS pending_cnt
            FROM (SELECT DISTINCT tenant FROM candidates) AS dt
        ),
        gen_check AS MATERIALIZED (
            SELECT g.tenant, g.scope, g.generation
            FROM bifrost_allocation.generation AS g
            JOIN (SELECT DISTINCT tenant, scope FROM candidates) AS dg
              ON g.tenant = dg.tenant AND g.scope = dg.scope
            ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
            FOR SHARE OF g
        ),
        ins_intent AS (
            INSERT INTO bifrost_allocation.intent (
                tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline)
            SELECT c.tenant, c.invocation_id, c.scope, c.generation, $1, c.op_key, c.fingerprint, c.payload, c.deadline
            FROM candidates AS c
            CROSS JOIN pool_state AS ps
            CROSS JOIN timing AS t
            JOIN tenant_pending AS tpb ON tpb.tenant = c.tenant
            JOIN gen_check AS gc ON gc.tenant = c.tenant AND gc.scope = c.scope AND gc.generation = c.generation
            WHERE t.now < c.deadline
              AND ps.pending_pool + c.pool_rank <= $9
              AND tpb.pending_cnt + c.tenant_rank <= $10
            ON CONFLICT DO NOTHING
            RETURNING tenant, invocation_id
        ),
        ins_pending AS (
            INSERT INTO bifrost_allocation.workflow_pending (
                tenant, invocation_id, pool, priority, virtual_time,
                dispatch_key, dispatch_stripe, dispatch_rank, dispatch_scope, dispatch_generation, dispatch_deadline)
            SELECT c.tenant, c.invocation_id, $1, 0,
                   CASE WHEN $14 = -10001 THEN (EXTRACT(EPOCH FROM t.now) * 1000000)::bigint END,
                   '', $14,
                   CASE WHEN $14 = -10001 THEN (EXTRACT(EPOCH FROM t.now) * 1000000)::bigint ELSE 0::bigint END,
                   c.scope, c.generation, c.deadline
            FROM candidates AS c
            CROSS JOIN timing AS t
            JOIN ins_intent AS ii ON ii.tenant = c.tenant AND ii.invocation_id = c.invocation_id
            ORDER BY c.ord
            RETURNING 1
        )
        SELECT count(*)::int FROM ins_pending
        """;

    internal static async Task<bool> TryRecordOverflowPendingBatchAsync(
        NpgsqlTransaction transaction,
        string pool,
        WorkflowPendingLimits pending,
        AllocationLimits limits,
        IReadOnlyList<AllocationRequest> requests,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        ArgumentNullException.ThrowIfNull(requests);
        int count = requests.Count;
        if (count == 0)
        {
            return true;
        }

        if (pending.RoutePerTenant is not null || pending.ClassWatermarks is not null || pending.TenantClassWatermarks is not null
            || limits.VirtualPriority is not null)
        {
            return false;
        }

        var keys = new HashSet<(string Tenant, Guid InvocationId)>(count);
        var opKeySet = new HashSet<(string Tenant, string Scope, string OperationKey)>(count);
        for (int i = 0; i < count; i++)
        {
            var r = requests[i];
            if (!keys.Add((r.Tenant, r.InvocationId)) || !opKeySet.Add((r.Tenant, r.Scope, r.OperationKey))
                || r.FirstGrantAfter is not null || !string.IsNullOrEmpty(r.FairnessKey))
            {
                return false;
            }
        }

        int initialStripe = ComputeInitialStripe(limits, stripeCount: 0);
        using var ords = PooledUnnestColumn<int>.Rent(count);
        using var tenants = PooledUnnestColumn<string>.Rent(count);
        using var invocations = PooledUnnestColumn<Guid>.Rent(count);
        using var scopes = PooledUnnestColumn<string>.Rent(count);
        using var generations = PooledUnnestColumn<long>.Rent(count);
        using var opKeys = PooledUnnestColumn<string>.Rent(count);
        using var fingerprints = PooledUnnestColumn<byte[]>.Rent(count);
        using var payloads = PooledUnnestColumn<string>.Rent(count);
        using var deadlines = PooledUnnestColumn<DateTimeOffset>.Rent(count);

        for (int i = 0; i < count; i++)
        {
            var req = requests[i];
            ords[i] = i;
            tenants[i] = req.Tenant;
            invocations[i] = req.InvocationId;
            scopes[i] = req.Scope;
            generations[i] = req.Generation;
            opKeys[i] = req.OperationKey;
            fingerprints[i] = Fingerprint(req);
            payloads[i] = req.Payload;
            deadlines[i] = req.Deadline;
        }

        await transaction.SaveAsync("sp_overflow_batch", cancellationToken);
        await using var cmd = Command(transaction, TryRecordOverflowPendingBatchSql);
        PgParamBuilder.For(cmd.Parameters)
            .Text(pool)
            .Array(NpgsqlDbType.Integer, ords)
            .Array(NpgsqlDbType.Text, tenants)
            .Array(NpgsqlDbType.Uuid, invocations)
            .Array(NpgsqlDbType.Text, scopes)
            .Array(NpgsqlDbType.Bigint, generations)
            .Array(NpgsqlDbType.Text, opKeys)
            .Array(NpgsqlDbType.Bytea, fingerprints)
            .Int(pending.Pool)
            .Int(pending.PerTenant)
            .Array(NpgsqlDbType.Text, payloads)
            .Array(NpgsqlDbType.TimestampTz, deadlines)
            .Text(limits.OrderingIdentity)
            .Int(initialStripe);

        int inserted = (await cmd.ExecuteScalarAsync(cancellationToken)) is int insertedCount
            ? insertedCount
            : throw new InvalidOperationException("Expected integer insert count.");
        if (inserted == count)
        {
            await transaction.ReleaseAsync("sp_overflow_batch", cancellationToken);
            return true;
        }

        await transaction.RollbackAsync("sp_overflow_batch", cancellationToken);
        return false;
    }

    // Inline copy of bifrost_allocation.handoff_freed_slots_batch_fast (migration 0034), run as an auto-prepared
    // statement behind a transaction-local planner pin. PostgreSQL before 18 parses and plans a LANGUAGE sql function
    // again on every call; a prepared statement is planned once. InlineAllocatorSqlParityTests keeps the copy equal
    // to the installed function.
    private const string HandOffFreedSlotsBatchSql = """
        WITH pool_state AS MATERIALIZED (
            SELECT p.pool
            FROM bifrost_allocation.pool AS p
            WHERE p.pool = $1::text
              AND p.workflow_capacity = $10::int
              AND p.workflow_tenant_capacity = $11::int
              AND COALESCE(p.virtual_policy, '') = $16::text
              AND p.relaxed_version = 0
              AND coalesce(p.fairness_pending, 0) = 0
              AND coalesce(p.fairness_concurrency, 0) = 0
            FOR KEY SHARE OF p
        ),
        timing AS MATERIALIZED (
            SELECT clock_timestamp() AS now
        ),
        candidates AS (
            SELECT u.ord, u.tenant, u.invocation_id, u.scope, u.generation, u.op_key, u.fingerprint, u.payload,
                   u.deadline, u.work_id, u.lease_id
            FROM unnest($2::int[], $3::text[], $4::uuid[], $5::text[], $6::bigint[], $7::text[], $8::bytea[], $9::text[],
                        $12::timestamptz[], $13::uuid[], $14::uuid[])
                AS u(ord, tenant, invocation_id, scope, generation, op_key, fingerprint, payload, deadline, work_id, lease_id)
        ),
        gen_check AS MATERIALIZED (
            SELECT g.tenant, g.scope, g.generation
            FROM bifrost_allocation.generation AS g
            JOIN (SELECT DISTINCT c.tenant, c.scope FROM candidates AS c) AS dg
              ON g.tenant = dg.tenant AND g.scope = dg.scope
            ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
            FOR SHARE OF g
        ),
        inserted AS (
            INSERT INTO bifrost_allocation.intent (
                tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload,
                deadline, work_id, admitted_at, lease_id, lease_expires_at, ever_leased, fast_claim, fast_lease_id,
                receipt_replay_until)
            SELECT c.tenant, c.invocation_id, c.scope, c.generation, $1::text, c.op_key, c.fingerprint, c.payload,
                   c.deadline, c.work_id, t.now, c.lease_id, t.now + $15::interval, TRUE, TRUE, c.lease_id,
                   CASE WHEN $17::interval > interval '0' THEN t.now + $17::interval END
            FROM candidates AS c
            CROSS JOIN pool_state AS ps
            CROSS JOIN timing AS t
            JOIN gen_check AS gc ON gc.tenant = c.tenant AND gc.scope = c.scope AND gc.generation = c.generation
            WHERE t.now < c.deadline
            ON CONFLICT DO NOTHING
            RETURNING tenant, invocation_id, work_id, admitted_at AS adm
        )
        SELECT c.ord, ins.adm
        FROM candidates AS c
        JOIN inserted AS ins ON ins.tenant = c.tenant AND ins.invocation_id = c.invocation_id AND ins.work_id = c.work_id
        ORDER BY c.ord;
        """;

    private const string RecordConfiguredBatchWorkflowIntentFastSql = """
        WITH pool_ok AS MATERIALIZED (
            SELECT (workflow_capacity = $11 AND workflow_tenant_capacity = $12
                AND COALESCE(virtual_policy, '') = $17
                AND (relaxed_version, relaxed_sizing_input, relaxed_explicit, relaxed_stripes) = ($13, $14, $15, $16)
                AND coalesce(fairness_pending, 0) = $18 AND coalesce(fairness_concurrency, 0) = $19) AS configured
            FROM bifrost_allocation.pool
            WHERE pool = $5
            FOR KEY SHARE
        ),
        gen_ok AS MATERIALIZED (
            SELECT generation
            FROM bifrost_allocation.generation
            WHERE tenant = $1 AND scope = $3
            FOR SHARE
        ),
        capacity_ok AS MATERIALIZED (
            SELECT true AS ok
            FROM pool_ok, gen_ok
            WHERE pool_ok.configured IS TRUE
              AND gen_ok.generation = $4
              AND (SELECT count(*) FROM (SELECT 1 FROM bifrost_allocation.workflow_pending WHERE pool = $5 LIMIT $20) AS c1) < $20
              AND (SELECT count(*) FROM (SELECT 1 FROM bifrost_allocation.workflow_pending WHERE pool = $5 AND tenant = $1 LIMIT $21) AS c2) < $21
              AND ($9 IS NULL OR (SELECT count(*) FROM (
                  SELECT 1 FROM bifrost_allocation.workflow_pending AS p
                  WHERE p.pool = $5 AND p.tenant = $1 AND p.dispatch_key = $24 LIMIT $22) AS c3) < $22)
        ),
        ins_intent AS (
            INSERT INTO bifrost_allocation.intent
                (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline, fairness_key, first_grant_after)
            SELECT $1, $2, $3, $4, $5, $6, $7, $8, $10, $9, $28
            FROM capacity_ok
            ON CONFLICT DO NOTHING
            RETURNING tenant, invocation_id
        ),
        ins_pending AS (
            INSERT INTO bifrost_allocation.workflow_pending
                (tenant, invocation_id, pool, priority, virtual_time, dispatch_key, dispatch_stripe, dispatch_rank, dispatch_scope, dispatch_generation, dispatch_deadline)
            SELECT ii.tenant, ii.invocation_id, $5, $23, v.vt, $24, $25, coalesce(v.vt, -$23::bigint), $3, $4, $10
            FROM ins_intent AS ii
            CROSS JOIN (SELECT CASE WHEN $26 THEN (EXTRACT(EPOCH FROM clock_timestamp()) * 1000000)::bigint + $27::bigint END AS vt) AS v
            RETURNING 1
        )
        SELECT
            EXISTS (SELECT 1 FROM pool_ok WHERE configured IS TRUE),
            (SELECT generation FROM gen_ok),
            EXISTS (SELECT 1 FROM capacity_ok),
            EXISTS (SELECT 1 FROM ins_pending)
        """;

    internal static async Task<CompleteLeaseBatchRow[]> CompleteLeaseBatchAsync(
        NpgsqlTransaction transaction,
        IReadOnlyList<CompleteLeaseBatchEntry> entries,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(entries);
        int count = entries.Count;
        if (count == 0)
        {
            return [];
        }

        using var columns = CompleteLeaseUnnestColumns.RentAndPack(entries);
        await using var cmd = new PlannerPinnedCommand(CompleteLeaseBatchSql, transaction.Connection!, transaction);
        columns.BindTo(cmd.Parameters);

        var rows = new CompleteLeaseBatchRow[count];
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(reader);
            int ord = row.Int32(0);
            DateTimeOffset recordedAt = row.IsNull(5) ? default : AsUtc(reader.GetDateTime(5));
            rows[ord] = new CompleteLeaseBatchRow(
                row.Int64OrNull(1),
                row.Int64OrNull(2),
                row.GuidOrNull(3),
                row.Int64OrNull(4),
                recordedAt);
        }

        return rows;
    }

    internal static async Task<Dictionary<int, DateTimeOffset>> HandOffFreedSlotsBatchAsync(
        NpgsqlTransaction transaction,
        string pool,
        WorkflowPendingLimits pending,
        AllocationLimits limits,
        TimeSpan leaseDuration,
        IReadOnlyList<DirectLeaseCandidate> candidates,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        ArgumentNullException.ThrowIfNull(candidates);
        var leased = new Dictionary<int, DateTimeOffset>(candidates.Count);
        int count = candidates.Count;
        if (count == 0)
        {
            return leased;
        }

        using var columns = DirectLeaseUnnestColumns.RentAndPack(candidates);
        await using var pinned = new PlannerPinnedCommand(HandOffFreedSlotsBatchSql, transaction.Connection!, transaction);
        columns.BindHandOffFreedSlotsTo(pinned.Parameters, pool, pending, limits, leaseDuration);

        await using var reader = await pinned.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            leased[reader.GetInt32(0)] = AsUtc(reader.GetDateTime(1));
        }

        return leased;
    }

    internal static async Task<IntentStatus?> TryRecordConfiguredBatchWorkflowIntentFastAsync(
        NpgsqlTransaction transaction,
        AllocationRequest request,
        WorkflowPendingLimits pending,
        int priority,
        AllocationLimits limits,
        CancellationToken cancellationToken)
    {
        if (limits.Capacity is not null)
        {
            return null;
        }

        var topology = limits.RelaxedPriority?.Bind();
        var fairness = limits.FairnessKey;
        var rank = limits.VirtualPriority;
        ValidateFairnessPolicyInputs(request, fairness);

        int relaxedVersion = topology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion;
        int sizingInput = topology?.SizingInput ?? 0;
        bool explicitSizing = topology?.ExplicitSizing ?? false;
        int stripeCount = topology?.StripeCount ?? 0;
        string orderingIdentity = limits.OrderingIdentity;
        string laneKey = request.FairnessKey ?? string.Empty;
        int initialStripe = ComputeInitialStripe(limits, stripeCount);

        await using var cmd = Command(transaction, RecordConfiguredBatchWorkflowIntentFastSql);
        AddTextParam(cmd, request.Tenant);
        AddGuidParam(cmd, request.InvocationId);
        AddTextParam(cmd, request.Scope);
        AddLongParam(cmd, request.Generation);
        AddTextParam(cmd, request.Pool);
        AddTextParam(cmd, request.OperationKey);
        AddByteaParam(cmd, Fingerprint(request));
        AddTextParam(cmd, request.Payload);
        AddFairnessKey(cmd, request.FairnessKey);
        AddTimestampParam(cmd, request.Deadline);
        AddIntParam(cmd, pending.Pool);
        AddIntParam(cmd, pending.PerTenant);
        AddIntParam(cmd, relaxedVersion);
        AddIntParam(cmd, sizingInput);
        AddBoolParam(cmd, explicitSizing);
        AddIntParam(cmd, stripeCount);
        AddTextParam(cmd, orderingIdentity);
        AddIntParam(cmd, fairness?.Pending ?? 0);
        AddIntParam(cmd, fairness?.Concurrency ?? 0);
        AddIntParam(cmd, pending.PoolCeiling(request.WorkClass));
        AddIntParam(cmd, pending.TenantCeiling(request.WorkClass));
        AddIntParam(cmd, fairness?.Pending ?? 0);
        AddIntParam(cmd, priority);
        AddTextParam(cmd, laneKey);
        AddIntParam(cmd, initialStripe);
        AddBoolParam(cmd, rank is not null);
        AddLongParam(cmd, rank?.Offset(request.WorkClass) ?? 0L);
        AddNullableTimestampParam(cmd, request.FirstGrantAfter);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        if (!row.Boolean(0))
        {
            return null;
        }

        if (row.Int64OrNull(1) != request.Generation)
        {
            return null;
        }

        if (!row.Boolean(2))
        {
            return IntentStatus.PendingOverloaded;
        }

        return row.Boolean(3) ? IntentStatus.Recorded : null;
    }

    private const string BatchAcquireFreshProducerGenerationsSql = """
        WITH input AS (
            SELECT ord, hashtextextended(lock_key, 0) AS lock_id, tenant, scope
            FROM unnest($1::int[], $2::text[], $3::text[], $4::text[])
                AS u(ord, lock_key, tenant, scope)
        ),
        locks AS MATERIALIZED (
            SELECT pg_advisory_xact_lock(d.lock_id)
            FROM (SELECT DISTINCT lock_id FROM input ORDER BY lock_id) AS d
        ),
        inserted AS (
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            SELECT inp.tenant, inp.scope, 1
            FROM input AS inp
            CROSS JOIN (SELECT count(*) FROM locks) AS lk
            ORDER BY inp.tenant COLLATE "C", inp.scope COLLATE "C"
            ON CONFLICT (tenant, scope) DO NOTHING
            RETURNING tenant, scope, clock_timestamp() AS now
        )
        SELECT inp.ord, ins.now
        FROM input AS inp
        LEFT JOIN inserted AS ins ON ins.tenant = inp.tenant AND ins.scope = inp.scope
        ORDER BY inp.ord
        """;

    private const string RecordConfiguredBatchWorkflowIntentsMultiSql = """
        WITH pool_ok AS MATERIALIZED (
            SELECT (workflow_capacity = $14 AND workflow_tenant_capacity = $15
                AND COALESCE(virtual_policy, '') = $20
                AND (relaxed_version, relaxed_sizing_input, relaxed_explicit, relaxed_stripes) = ($16, $17, $18, $19)
                AND coalesce(fairness_pending, 0) = 0 AND coalesce(fairness_concurrency, 0) = 0) AS configured,
                (SELECT count(*)::int FROM (
                    SELECT 1 FROM bifrost_allocation.workflow_pending AS wp
                    WHERE wp.pool = $1 LIMIT $21) AS c1) AS existing_pool_pending
            FROM bifrost_allocation.pool
            WHERE pool = $1
            FOR KEY SHARE
        ),
        candidates AS (
            SELECT u.ord, u.tenant, u.invocation_id, u.scope, u.generation, u.op_key, u.fingerprint, u.payload,
                   u.deadline, u.priority, u.lane_key, u.initial_stripe, u.has_rank, u.rank_offset, u.first_grant_after,
                   row_number() OVER (ORDER BY u.ord) AS pool_rank,
                   row_number() OVER (PARTITION BY u.tenant ORDER BY u.ord) AS tenant_rank
            FROM unnest(
                $2::int[], $3::text[], $4::uuid[], $5::text[], $6::bigint[], $7::text[], $8::bytea[], $9::text[],
                $10::timestamptz[], $11::int[], $12::text[], $13::int[], $23::bool[], $24::bigint[], $25::timestamptz[])
                AS u(ord, tenant, invocation_id, scope, generation, op_key, fingerprint, payload, deadline, priority, lane_key, initial_stripe, has_rank, rank_offset, first_grant_after)
        ),
        tenant_pending AS MATERIALIZED (
            SELECT dt.tenant,
                   (SELECT count(*)::int FROM (
                       SELECT 1 FROM bifrost_allocation.workflow_pending AS tp
                       WHERE tp.pool = $1 AND tp.tenant = dt.tenant LIMIT $22) AS c2) AS existing_cnt
            FROM (SELECT DISTINCT tenant FROM candidates) AS dt
        ),
        gen_ok AS MATERIALIZED (
            SELECT g.tenant, g.scope, g.generation
            FROM bifrost_allocation.generation AS g
            JOIN (SELECT DISTINCT tenant, scope FROM candidates) AS dg
              ON g.tenant = dg.tenant AND g.scope = dg.scope
            ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
            FOR SHARE OF g
        ),
        eligible AS MATERIALIZED (
            SELECT c.*
            FROM candidates AS c
            CROSS JOIN pool_ok AS po
            JOIN tenant_pending AS tp ON tp.tenant = c.tenant
            JOIN gen_ok AS go ON go.tenant = c.tenant AND go.scope = c.scope AND go.generation = c.generation
            WHERE po.configured IS TRUE
              AND po.existing_pool_pending + c.pool_rank <= $21
              AND tp.existing_cnt + c.tenant_rank <= $22
        ),
        ins_intent AS (
            INSERT INTO bifrost_allocation.intent
                (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline, first_grant_after)
            SELECT e.tenant, e.invocation_id, e.scope, e.generation, $1, e.op_key, e.fingerprint, e.payload, e.deadline, e.first_grant_after
            FROM eligible AS e
            ON CONFLICT DO NOTHING
            RETURNING tenant, invocation_id
        ),
        ins_pending AS (
            INSERT INTO bifrost_allocation.workflow_pending
                (tenant, invocation_id, pool, priority, virtual_time, dispatch_key, dispatch_stripe, dispatch_rank, dispatch_scope, dispatch_generation, dispatch_deadline)
            SELECT e.tenant, e.invocation_id, $1, e.priority,
                   CASE WHEN e.has_rank THEN (EXTRACT(EPOCH FROM clock_timestamp()) * 1000000)::bigint + e.rank_offset END,
                   e.lane_key, e.initial_stripe,
                   coalesce(CASE WHEN e.has_rank THEN (EXTRACT(EPOCH FROM clock_timestamp()) * 1000000)::bigint + e.rank_offset END, -e.priority::bigint),
                   e.scope, e.generation, e.deadline
            FROM eligible AS e
            JOIN ins_intent AS ii ON ii.tenant = e.tenant AND ii.invocation_id = e.invocation_id
            RETURNING tenant, invocation_id
        )
        SELECT c.ord,
               EXISTS (SELECT 1 FROM pool_ok WHERE configured IS TRUE),
               EXISTS (SELECT 1 FROM ins_pending AS ip WHERE ip.tenant = c.tenant AND ip.invocation_id = c.invocation_id)
        FROM candidates AS c
        ORDER BY c.ord
        """;

    internal static async Task<DateTimeOffset?[]> BatchAcquireFreshProducerGenerationsAsync(
        NpgsqlTransaction transaction,
        IReadOnlyList<(string LockKey, string Tenant, string Scope)> entries,
        CancellationToken cancellationToken)
    {
        int count = entries.Count;
        var results = new DateTimeOffset?[count];
        if (count == 0)
        {
            return results;
        }

        using var ords = PooledUnnestColumn<int>.Rent(count);
        using var lockKeys = PooledUnnestColumn<string>.Rent(count);
        using var tenants = PooledUnnestColumn<string>.Rent(count);
        using var scopes = PooledUnnestColumn<string>.Rent(count);
        for (int i = 0; i < count; i++)
        {
            ords[i] = i;
            lockKeys[i] = entries[i].LockKey;
            tenants[i] = entries[i].Tenant;
            scopes[i] = entries[i].Scope;
        }

        await using var cmd = Command(transaction, BatchAcquireFreshProducerGenerationsSql);
        PgParamBuilder.For(cmd.Parameters)
            .Array(NpgsqlDbType.Integer, ords)
            .Array(NpgsqlDbType.Text, lockKeys)
            .Array(NpgsqlDbType.Text, tenants)
            .Array(NpgsqlDbType.Text, scopes);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(reader);
            int ord = row.Int32(0);
            results[ord] = row.IsNull(1) ? null : AsUtc(reader.GetDateTime(1));
        }

        return results;
    }

    internal static async Task<(bool PoolConfigured, HashSet<int> Inserted)> TryRecordConfiguredBatchWorkflowIntentsMultiAsync(
        NpgsqlTransaction transaction,
        string pool,
        WorkflowPendingLimits pending,
        AllocationLimits limits,
        IReadOnlyList<BatchPendingIntentCandidate> items,
        CancellationToken cancellationToken)
    {
        var inserted = new HashSet<int>(items.Count);
        int count = items.Count;
        if (count == 0 || limits.Capacity is not null || limits.FairnessKey is not null || pending.ClassWatermarks is not null || pending.TenantClassWatermarks is not null)
        {
            return (false, inserted);
        }

        var topology = limits.RelaxedPriority?.Bind();
        int relaxedVersion = topology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion;
        int sizingInput = topology?.SizingInput ?? 0;
        bool explicitSizing = topology?.ExplicitSizing ?? false;
        int stripeCount = topology?.StripeCount ?? 0;
        string orderingIdentity = limits.OrderingIdentity;

        using var ords = PooledUnnestColumn<int>.Rent(count);
        using var tenants = PooledUnnestColumn<string>.Rent(count);
        using var invocations = PooledUnnestColumn<Guid>.Rent(count);
        using var scopes = PooledUnnestColumn<string>.Rent(count);
        using var generations = PooledUnnestColumn<long>.Rent(count);
        using var opKeys = PooledUnnestColumn<string>.Rent(count);
        using var fingerprints = PooledUnnestColumn<byte[]>.Rent(count);
        using var payloads = PooledUnnestColumn<string>.Rent(count);
        using var deadlines = PooledUnnestColumn<DateTimeOffset>.Rent(count);
        using var priorities = PooledUnnestColumn<int>.Rent(count);
        using var laneKeys = PooledUnnestColumn<string>.Rent(count);
        using var stripes = PooledUnnestColumn<int>.Rent(count);
        using var hasRanks = PooledUnnestColumn<bool>.Rent(count);
        using var rankOffsets = PooledUnnestColumn<long>.Rent(count);
        using var firstGrantAfters = PooledUnnestColumn<DateTimeOffset?>.Rent(count);

        for (int i = 0; i < count; i++)
        {
            var item = items[i];
            var req = item.Request;
            ords[i] = i;
            tenants[i] = req.Tenant;
            invocations[i] = req.InvocationId;
            scopes[i] = req.Scope;
            generations[i] = req.Generation;
            opKeys[i] = req.OperationKey;
            fingerprints[i] = Fingerprint(req);
            payloads[i] = req.Payload;
            deadlines[i] = req.Deadline.ToUniversalTime();
            priorities[i] = item.Priority;
            laneKeys[i] = item.LaneKey;
            stripes[i] = item.InitialStripe;
            hasRanks[i] = item.HasVirtualRank;
            rankOffsets[i] = item.RankOffset;
            firstGrantAfters[i] = req.FirstGrantAfter?.ToUniversalTime();
        }

        await using var cmd = Command(transaction, RecordConfiguredBatchWorkflowIntentsMultiSql);
        PgParamBuilder.For(cmd.Parameters)
            .Text(pool)
            .Array(NpgsqlDbType.Integer, ords)
            .Array(NpgsqlDbType.Text, tenants)
            .Array(NpgsqlDbType.Uuid, invocations)
            .Array(NpgsqlDbType.Text, scopes)
            .Array(NpgsqlDbType.Bigint, generations)
            .Array(NpgsqlDbType.Text, opKeys)
            .Array(NpgsqlDbType.Bytea, fingerprints)
            .Array(NpgsqlDbType.Text, payloads)
            .Array(NpgsqlDbType.TimestampTz, deadlines)
            .Array(NpgsqlDbType.Integer, priorities)
            .Array(NpgsqlDbType.Text, laneKeys)
            .Array(NpgsqlDbType.Integer, stripes)
            .Int(pending.Pool)
            .Int(pending.PerTenant)
            .Int(relaxedVersion)
            .Int(sizingInput)
            .Bool(explicitSizing)
            .Int(stripeCount)
            .Text(orderingIdentity)
            .Int(pending.Pool)
            .Int(pending.RoutePerTenant ?? pending.PerTenant)
            .Array(NpgsqlDbType.Boolean, hasRanks)
            .Array(NpgsqlDbType.Bigint, rankOffsets)
            .Array(NpgsqlDbType.TimestampTz, firstGrantAfters);

        bool poolConfigured = false;
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            int ord = reader.GetInt32(0);
            if (reader.GetBoolean(1))
            {
                poolConfigured = true;
            }

            if (reader.GetBoolean(2))
            {
                inserted.Add(ord);
            }
        }

        return (poolConfigured, inserted);
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private struct CompleteLeaseUnnestColumns(
        PooledUnnestColumn<int> ords,
        PooledUnnestColumn<string> tenants,
        PooledUnnestColumn<string> scopes,
        PooledUnnestColumn<long> generations,
        PooledUnnestColumn<Guid> invocations,
        PooledUnnestColumn<Guid> workIds,
        PooledUnnestColumn<Guid> leaseIds,
        PooledUnnestColumn<int> kinds,
        PooledUnnestColumn<string> resultRefs,
        PooledUnnestColumn<string> reasons) : IDisposable
    {
        private PooledUnnestColumn<int> ords = ords;
        private PooledUnnestColumn<string> tenants = tenants;
        private PooledUnnestColumn<string> scopes = scopes;
        private PooledUnnestColumn<long> generations = generations;
        private PooledUnnestColumn<Guid> invocations = invocations;
        private PooledUnnestColumn<Guid> workIds = workIds;
        private PooledUnnestColumn<Guid> leaseIds = leaseIds;
        private PooledUnnestColumn<int> kinds = kinds;
        private PooledUnnestColumn<string> resultRefs = resultRefs;
        private PooledUnnestColumn<string> reasons = reasons;

        public static CompleteLeaseUnnestColumns RentAndPack(IReadOnlyList<CompleteLeaseBatchEntry> entries)
        {
            int count = entries.Count;
            return Populate(
                new CompleteLeaseUnnestColumns(
                    PooledUnnestColumn<int>.Rent(count),
                    PooledUnnestColumn<string>.Rent(count),
                    PooledUnnestColumn<string>.Rent(count),
                    PooledUnnestColumn<long>.Rent(count),
                    PooledUnnestColumn<Guid>.Rent(count),
                    PooledUnnestColumn<Guid>.Rent(count),
                    PooledUnnestColumn<Guid>.Rent(count),
                    PooledUnnestColumn<int>.Rent(count),
                    PooledUnnestColumn<string>.Rent(count),
                    PooledUnnestColumn<string>.Rent(count)),
                entries);
        }

        private static CompleteLeaseUnnestColumns Populate(
            CompleteLeaseUnnestColumns cols,
            IReadOnlyList<CompleteLeaseBatchEntry> entries)
        {
            try
            {
                for (int i = 0; i < entries.Count; i++)
                {
                    var entry = entries[i];
                    cols.ords[i] = i;
                    cols.tenants[i] = entry.Address.Tenant;
                    cols.scopes[i] = entry.Address.Scope;
                    cols.generations[i] = entry.Address.Generation;
                    cols.invocations[i] = entry.Address.InvocationId;
                    cols.workIds[i] = entry.WorkId;
                    cols.leaseIds[i] = entry.LeaseId;
                    cols.kinds[i] = (int)entry.OutcomeKind;
                    cols.resultRefs[i] = entry.ResultReference ?? string.Empty;
                    cols.reasons[i] = entry.Reason ?? string.Empty;
                }

                return cols;
            }
            catch
            {
                cols.Dispose();
                throw;
            }
        }

        public readonly void BindTo(NpgsqlParameterCollection parameters) =>
            PgParamBuilder.For(parameters)
                .Array(NpgsqlDbType.Integer, this.ords)
                .Array(NpgsqlDbType.Text, this.tenants)
                .Array(NpgsqlDbType.Text, this.scopes)
                .Array(NpgsqlDbType.Bigint, this.generations)
                .Array(NpgsqlDbType.Uuid, this.invocations)
                .Array(NpgsqlDbType.Uuid, this.workIds)
                .Array(NpgsqlDbType.Uuid, this.leaseIds)
                .Array(NpgsqlDbType.Integer, this.kinds)
                .Array(NpgsqlDbType.Text, this.resultRefs)
                .Array(NpgsqlDbType.Text, this.reasons);

        public void Dispose()
        {
            this.ords.Dispose();
            this.tenants.Dispose();
            this.scopes.Dispose();
            this.generations.Dispose();
            this.invocations.Dispose();
            this.workIds.Dispose();
            this.leaseIds.Dispose();
            this.kinds.Dispose();
            this.resultRefs.Dispose();
            this.reasons.Dispose();
        }
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private struct DirectLeaseUnnestColumns(
        PooledUnnestColumn<int> ords,
        PooledUnnestColumn<string> tenants,
        PooledUnnestColumn<Guid> invocations,
        PooledUnnestColumn<string> scopes,
        PooledUnnestColumn<long> generations,
        PooledUnnestColumn<string> opKeys,
        PooledUnnestColumn<byte[]> fingerprints,
        PooledUnnestColumn<string> payloads,
        PooledUnnestColumn<DateTimeOffset> deadlines,
        PooledUnnestColumn<Guid> workIds,
        PooledUnnestColumn<Guid> leaseIds) : IDisposable
    {
        private PooledUnnestColumn<int> ords = ords;
        private PooledUnnestColumn<string> tenants = tenants;
        private PooledUnnestColumn<Guid> invocations = invocations;
        private PooledUnnestColumn<string> scopes = scopes;
        private PooledUnnestColumn<long> generations = generations;
        private PooledUnnestColumn<string> opKeys = opKeys;
        private PooledUnnestColumn<byte[]> fingerprints = fingerprints;
        private PooledUnnestColumn<string> payloads = payloads;
        private PooledUnnestColumn<DateTimeOffset> deadlines = deadlines;
        private PooledUnnestColumn<Guid> workIds = workIds;
        private PooledUnnestColumn<Guid> leaseIds = leaseIds;

        public static DirectLeaseUnnestColumns RentAndPack(IReadOnlyList<DirectLeaseCandidate> candidates)
        {
            int count = candidates.Count;
            return Populate(
                new DirectLeaseUnnestColumns(
                    PooledUnnestColumn<int>.Rent(count),
                    PooledUnnestColumn<string>.Rent(count),
                    PooledUnnestColumn<Guid>.Rent(count),
                    PooledUnnestColumn<string>.Rent(count),
                    PooledUnnestColumn<long>.Rent(count),
                    PooledUnnestColumn<string>.Rent(count),
                    PooledUnnestColumn<byte[]>.Rent(count),
                    PooledUnnestColumn<string>.Rent(count),
                    PooledUnnestColumn<DateTimeOffset>.Rent(count),
                    PooledUnnestColumn<Guid>.Rent(count),
                    PooledUnnestColumn<Guid>.Rent(count)),
                candidates);
        }

        private static DirectLeaseUnnestColumns Populate(
            DirectLeaseUnnestColumns cols,
            IReadOnlyList<DirectLeaseCandidate> candidates)
        {
            try
            {
                for (int i = 0; i < candidates.Count; i++)
                {
                    var candidate = candidates[i];
                    var req = candidate.Request;
                    cols.ords[i] = i;
                    cols.tenants[i] = req.Tenant;
                    cols.invocations[i] = req.InvocationId;
                    cols.scopes[i] = req.Scope;
                    cols.generations[i] = req.Generation;
                    cols.opKeys[i] = req.OperationKey;
                    cols.fingerprints[i] = Fingerprint(req);
                    cols.payloads[i] = req.Payload;
                    cols.deadlines[i] = req.Deadline.ToUniversalTime();
                    cols.workIds[i] = candidate.WorkId;
                    cols.leaseIds[i] = candidate.LeaseId;
                }

                return cols;
            }
            catch
            {
                cols.Dispose();
                throw;
            }
        }

        public readonly void BindTryRecordAndLeaseTo(
            NpgsqlParameterCollection parameters,
            string pool,
            WorkflowPendingLimits pending,
            AllocationLimits limits,
            TimeSpan leaseDuration) =>
            PgParamBuilder.For(parameters)
                .Text(pool)
                .Array(NpgsqlDbType.Integer, this.ords)
                .Array(NpgsqlDbType.Text, this.tenants)
                .Array(NpgsqlDbType.Uuid, this.invocations)
                .Array(NpgsqlDbType.Text, this.scopes)
                .Array(NpgsqlDbType.Bigint, this.generations)
                .Array(NpgsqlDbType.Text, this.opKeys)
                .Array(NpgsqlDbType.Bytea, this.fingerprints)
                .Array(NpgsqlDbType.Text, this.payloads)
                .Int(pending.Pool)
                .Int(pending.PerTenant)
                .Int(limits.Pool)
                .Int(limits.PerTenant)
                .Bool(limits.FirstInFirstOut)
                .Array(NpgsqlDbType.TimestampTz, this.deadlines)
                .Array(NpgsqlDbType.Uuid, this.workIds)
                .Array(NpgsqlDbType.Uuid, this.leaseIds)
                .Interval(leaseDuration)
                .Text(limits.OrderingIdentity)
                .Interval(limits.ReceiptRetention ?? TimeSpan.Zero);

        public readonly void BindHandOffFreedSlotsTo(
            NpgsqlParameterCollection parameters,
            string pool,
            WorkflowPendingLimits pending,
            AllocationLimits limits,
            TimeSpan leaseDuration) =>
            PgParamBuilder.For(parameters)
                .Text(pool)
                .Array(NpgsqlDbType.Integer, this.ords)
                .Array(NpgsqlDbType.Text, this.tenants)
                .Array(NpgsqlDbType.Uuid, this.invocations)
                .Array(NpgsqlDbType.Text, this.scopes)
                .Array(NpgsqlDbType.Bigint, this.generations)
                .Array(NpgsqlDbType.Text, this.opKeys)
                .Array(NpgsqlDbType.Bytea, this.fingerprints)
                .Array(NpgsqlDbType.Text, this.payloads)
                .Int(pending.Pool)
                .Int(pending.PerTenant)
                .Array(NpgsqlDbType.TimestampTz, this.deadlines)
                .Array(NpgsqlDbType.Uuid, this.workIds)
                .Array(NpgsqlDbType.Uuid, this.leaseIds)
                .Interval(leaseDuration)
                .Text(limits.OrderingIdentity)
                .Interval(limits.ReceiptRetention ?? TimeSpan.Zero);

        public void Dispose()
        {
            this.ords.Dispose();
            this.tenants.Dispose();
            this.invocations.Dispose();
            this.scopes.Dispose();
            this.generations.Dispose();
            this.opKeys.Dispose();
            this.fingerprints.Dispose();
            this.payloads.Dispose();
            this.deadlines.Dispose();
            this.workIds.Dispose();
            this.leaseIds.Dispose();
        }
    }
}
