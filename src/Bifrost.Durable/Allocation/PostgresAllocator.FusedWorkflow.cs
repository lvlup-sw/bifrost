// =============================================================================
// <copyright file="PostgresAllocator.FusedWorkflow.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Execution;
using Bifrost.Execution.Continuation;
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
                   p.active_count + (SELECT count(*)::int FROM (
                       SELECT 1 FROM bifrost_allocation.open_work AS oi
                       WHERE oi.pool = p.pool
                       LIMIT $12::int) AS po) AS open_pool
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
                   CASE WHEN $13::int >= $12::int THEN 0 ELSE (
                       coalesce((SELECT pta.active_count FROM bifrost_allocation.pool_tenant_active AS pta WHERE pta.pool = $1::text AND pta.tenant = dt.tenant), 0)
                       + (SELECT count(*)::int FROM (
                           SELECT 1 FROM bifrost_allocation.open_work AS ti
                           WHERE ti.pool = $1::text AND ti.tenant = dt.tenant
                             AND (ti.supervisor_retry_at IS NULL OR ti.supervisor_retry_at <= clock_timestamp())
                           LIMIT $13::int) AS trows)
                   ) END AS open_cnt
            FROM (SELECT DISTINCT c.tenant FROM candidates AS c) AS dt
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
            RETURNING tenant, invocation_id, admitted_at AS adm
        )
        SELECT c.ord, ins.adm
        FROM candidates AS c
        JOIN inserted AS ins ON ins.tenant = c.tenant AND ins.invocation_id = c.invocation_id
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

        int[] ords = new int[count];
        string[] tenants = new string[count];
        Guid[] invocations = new Guid[count];
        string[] scopes = new string[count];
        long[] generations = new long[count];
        string[] opKeys = new string[count];
        byte[][] fingerprints = new byte[count][];
        string[] payloads = new string[count];
        DateTimeOffset[] deadlines = new DateTimeOffset[count];
        Guid[] workIds = new Guid[count];
        Guid[] leaseIds = new Guid[count];

        for (int i = 0; i < count; i++)
        {
            var candidate = candidates[i];
            var req = candidate.Request;
            ords[i] = i;
            tenants[i] = req.Tenant;
            invocations[i] = req.InvocationId;
            scopes[i] = req.Scope;
            generations[i] = req.Generation;
            opKeys[i] = req.OperationKey;
            fingerprints[i] = Fingerprint(req);
            payloads[i] = req.Payload;
            deadlines[i] = req.Deadline.ToUniversalTime();
            workIds[i] = candidate.WorkId;
            leaseIds[i] = candidate.LeaseId;
        }

        // Collects the parameters with the shared helpers; the statement itself runs in the pinned batch below.
        await using var cmd = new NpgsqlCommand();
        AddTextParam(cmd, pool);
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = ords });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = tenants });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = invocations });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopes });
        cmd.Parameters.Add(new NpgsqlParameter<long[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, TypedValue = generations });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = opKeys });
        cmd.Parameters.Add(new NpgsqlParameter<byte[][]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea, TypedValue = fingerprints });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = payloads });
        AddIntParam(cmd, pending.Pool);
        AddIntParam(cmd, pending.PerTenant);
        AddIntParam(cmd, limits.Pool);
        AddIntParam(cmd, limits.PerTenant);
        AddBoolParam(cmd, limits.FirstInFirstOut);
        cmd.Parameters.Add(new NpgsqlParameter<DateTimeOffset[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz, TypedValue = deadlines });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = workIds });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = leaseIds });
        AddIntervalParam(cmd, leaseDuration);
        AddTextParam(cmd, limits.OrderingIdentity);
        AddIntervalParam(cmd, limits.ReceiptRetention ?? TimeSpan.Zero);

        bool releasing = releasesFirst is { Count: > 0 } && transaction is not null;
        await using var batch = new NpgsqlBatch(connection, transaction);
        PlannerPinnedCommand.AddPin(batch);
        if (releasing)
        {
            var release = new NpgsqlBatchCommand(CompleteLeaseBatchSql);
            AddCompleteLeaseBatchParameters(release.Parameters, releasesFirst!);
            batch.BatchCommands.Add(release);
        }

        var lease = new NpgsqlBatchCommand(TryRecordAndLeaseDirectBatchSql);
        foreach (NpgsqlParameter parameter in cmd.Parameters)
        {
            lease.Parameters.Add(parameter.Clone());
        }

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
            if (!keys.Add((r.Tenant, r.InvocationId)) || !opKeySet.Add((r.Tenant, r.Scope, r.OperationKey)))
            {
                return false;
            }
        }

        int initialStripe = limits.FirstInFirstOut
            ? -10002
            : limits.VirtualPriority?.PoolWide == true
                ? -10001
                : 0;

        int[] ords = new int[count];
        string[] tenants = new string[count];
        Guid[] invocations = new Guid[count];
        string[] scopes = new string[count];
        long[] generations = new long[count];
        string[] opKeys = new string[count];
        byte[][] fingerprints = new byte[count][];
        string[] payloads = new string[count];
        DateTimeOffset[] deadlines = new DateTimeOffset[count];

        for (int i = 0; i < count; i++)
        {
            var req = requests[i];
            if (req.FirstGrantAfter is not null || !string.IsNullOrEmpty(req.FairnessKey))
            {
                return false;
            }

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
        AddTextParam(cmd, pool);
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = ords });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = tenants });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = invocations });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopes });
        cmd.Parameters.Add(new NpgsqlParameter<long[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, TypedValue = generations });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = opKeys });
        cmd.Parameters.Add(new NpgsqlParameter<byte[][]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea, TypedValue = fingerprints });
        AddIntParam(cmd, pending.Pool);
        AddIntParam(cmd, pending.PerTenant);
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = payloads });
        cmd.Parameters.Add(new NpgsqlParameter<DateTimeOffset[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz, TypedValue = deadlines });
        AddTextParam(cmd, limits.OrderingIdentity);
        AddIntParam(cmd, initialStripe);

        int inserted = (int)(await cmd.ExecuteScalarAsync(cancellationToken))!;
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
            RETURNING tenant, invocation_id, admitted_at AS adm
        )
        SELECT c.ord, ins.adm
        FROM candidates AS c
        JOIN inserted AS ins ON ins.tenant = c.tenant AND ins.invocation_id = c.invocation_id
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

    private static void AddCompleteLeaseBatchParameters(NpgsqlParameterCollection parameters, IReadOnlyList<CompleteLeaseBatchEntry> entries)
    {
        int count = entries.Count;
        int[] ords = new int[count];
        string[] tenants = new string[count];
        string[] scopes = new string[count];
        long[] generations = new long[count];
        Guid[] invocations = new Guid[count];
        Guid[] workIds = new Guid[count];
        Guid[] leaseIds = new Guid[count];
        int[] kinds = new int[count];
        string[] resultRefs = new string[count];
        string[] reasons = new string[count];

        for (int i = 0; i < count; i++)
        {
            var entry = entries[i];
            ords[i] = i;
            tenants[i] = entry.Address.Tenant;
            scopes[i] = entry.Address.Scope;
            generations[i] = entry.Address.Generation;
            invocations[i] = entry.Address.InvocationId;
            workIds[i] = entry.WorkId;
            leaseIds[i] = entry.LeaseId;
            kinds[i] = (int)entry.OutcomeKind;
            resultRefs[i] = entry.ResultReference ?? string.Empty;
            reasons[i] = entry.Reason ?? string.Empty;
        }

        parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = ords });
        parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = tenants });
        parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopes });
        parameters.Add(new NpgsqlParameter<long[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, TypedValue = generations });
        parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = invocations });
        parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = workIds });
        parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = leaseIds });
        parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = kinds });
        parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = resultRefs });
        parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = reasons });
    }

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

        await using var cmd = new PlannerPinnedCommand(CompleteLeaseBatchSql, transaction.Connection!, transaction);
        AddCompleteLeaseBatchParameters(cmd.Parameters, entries);

        var rows = new CompleteLeaseBatchRow[count];
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            int ord = reader.GetInt32(0);
            long? activeGen = await reader.IsDBNullAsync(1, cancellationToken) ? null : reader.GetInt64(1);
            long? visitGen = await reader.IsDBNullAsync(2, cancellationToken) ? null : reader.GetInt64(2);
            Guid? actualWorkId = await reader.IsDBNullAsync(3, cancellationToken) ? null : reader.GetGuid(3);
            long? appliedRevision = await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetInt64(4);
            DateTimeOffset recordedAt = await reader.IsDBNullAsync(5, cancellationToken) ? default : AsUtc(reader.GetDateTime(5));
            rows[ord] = new CompleteLeaseBatchRow(activeGen, visitGen, actualWorkId, appliedRevision, recordedAt);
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

        int[] ords = new int[count];
        string[] tenants = new string[count];
        Guid[] invocations = new Guid[count];
        string[] scopes = new string[count];
        long[] generations = new long[count];
        string[] opKeys = new string[count];
        byte[][] fingerprints = new byte[count][];
        string[] payloads = new string[count];
        DateTimeOffset[] deadlines = new DateTimeOffset[count];
        Guid[] workIds = new Guid[count];
        Guid[] leaseIds = new Guid[count];

        for (int i = 0; i < count; i++)
        {
            var candidate = candidates[i];
            var req = candidate.Request;
            ords[i] = i;
            tenants[i] = req.Tenant;
            invocations[i] = req.InvocationId;
            scopes[i] = req.Scope;
            generations[i] = req.Generation;
            opKeys[i] = req.OperationKey;
            fingerprints[i] = Fingerprint(req);
            payloads[i] = req.Payload;
            deadlines[i] = req.Deadline.ToUniversalTime();
            workIds[i] = candidate.WorkId;
            leaseIds[i] = candidate.LeaseId;
        }

        await using var cmd = new NpgsqlCommand();
        AddTextParam(cmd, pool);
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = ords });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = tenants });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = invocations });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopes });
        cmd.Parameters.Add(new NpgsqlParameter<long[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, TypedValue = generations });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = opKeys });
        cmd.Parameters.Add(new NpgsqlParameter<byte[][]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea, TypedValue = fingerprints });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = payloads });
        AddIntParam(cmd, pending.Pool);
        AddIntParam(cmd, pending.PerTenant);
        cmd.Parameters.Add(new NpgsqlParameter<DateTimeOffset[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz, TypedValue = deadlines });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = workIds });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = leaseIds });
        AddIntervalParam(cmd, leaseDuration);
        AddTextParam(cmd, limits.OrderingIdentity);
        AddIntervalParam(cmd, limits.ReceiptRetention ?? TimeSpan.Zero);

        await using var pinned = new PlannerPinnedCommand(HandOffFreedSlotsBatchSql, transaction.Connection!, transaction);
        foreach (NpgsqlParameter parameter in cmd.Parameters)
        {
            pinned.Parameters.Add(parameter.Clone());
        }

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
        int initialStripe = limits.FirstInFirstOut ? -10002
            : limits.VirtualPriority?.PoolWide == true ? -10001
            : stripeCount > 1 ? -stripeCount : 0;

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

        bool poolConfigured = reader.GetBoolean(0);
        if (!poolConfigured)
        {
            return null;
        }

        long? activeGen = await reader.IsDBNullAsync(1, cancellationToken) ? null : reader.GetInt64(1);
        if (activeGen != request.Generation)
        {
            return null;
        }

        bool hadCapacity = reader.GetBoolean(2);
        if (!hadCapacity)
        {
            return IntentStatus.PendingOverloaded;
        }

        bool inserted = reader.GetBoolean(3);
        return inserted ? IntentStatus.Recorded : null;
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

        int[] ords = new int[count];
        string[] lockKeys = new string[count];
        string[] tenants = new string[count];
        string[] scopes = new string[count];
        for (int i = 0; i < count; i++)
        {
            ords[i] = i;
            lockKeys[i] = entries[i].LockKey;
            tenants[i] = entries[i].Tenant;
            scopes[i] = entries[i].Scope;
        }

        await using var cmd = Command(transaction, BatchAcquireFreshProducerGenerationsSql);
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = ords });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = lockKeys });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = tenants });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopes });

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            int ord = reader.GetInt32(0);
            results[ord] = await reader.IsDBNullAsync(1, cancellationToken) ? null : AsUtc(reader.GetDateTime(1));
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
        if (count == 0 || limits.FairnessKey is not null || pending.ClassWatermarks is not null || pending.TenantClassWatermarks is not null)
        {
            return (false, inserted);
        }

        var topology = limits.RelaxedPriority?.Bind();
        int relaxedVersion = topology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion;
        int sizingInput = topology?.SizingInput ?? 0;
        bool explicitSizing = topology?.ExplicitSizing ?? false;
        int stripeCount = topology?.StripeCount ?? 0;
        string orderingIdentity = limits.OrderingIdentity;

        int[] ords = new int[count];
        string[] tenants = new string[count];
        Guid[] invocations = new Guid[count];
        string[] scopes = new string[count];
        long[] generations = new long[count];
        string[] opKeys = new string[count];
        byte[][] fingerprints = new byte[count][];
        string[] payloads = new string[count];
        DateTimeOffset[] deadlines = new DateTimeOffset[count];
        int[] priorities = new int[count];
        string[] laneKeys = new string[count];
        int[] stripes = new int[count];
        bool[] hasRanks = new bool[count];
        long[] rankOffsets = new long[count];
        DateTimeOffset?[] firstGrantAfters = new DateTimeOffset?[count];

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
        AddTextParam(cmd, pool);
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = ords });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = tenants });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = invocations });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopes });
        cmd.Parameters.Add(new NpgsqlParameter<long[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, TypedValue = generations });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = opKeys });
        cmd.Parameters.Add(new NpgsqlParameter<byte[][]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea, TypedValue = fingerprints });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = payloads });
        cmd.Parameters.Add(new NpgsqlParameter<DateTimeOffset[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz, TypedValue = deadlines });
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = priorities });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = laneKeys });
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = stripes });
        AddIntParam(cmd, pending.Pool);
        AddIntParam(cmd, pending.PerTenant);
        AddIntParam(cmd, relaxedVersion);
        AddIntParam(cmd, sizingInput);
        AddBoolParam(cmd, explicitSizing);
        AddIntParam(cmd, stripeCount);
        AddTextParam(cmd, orderingIdentity);
        AddIntParam(cmd, pending.Pool);
        AddIntParam(cmd, pending.RoutePerTenant ?? pending.PerTenant);
        cmd.Parameters.Add(new NpgsqlParameter<bool[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Boolean, TypedValue = hasRanks });
        cmd.Parameters.Add(new NpgsqlParameter<long[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, TypedValue = rankOffsets });
        cmd.Parameters.Add(new NpgsqlParameter<DateTimeOffset?[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz, TypedValue = firstGrantAfters });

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
}
