// =============================================================================
// <copyright file="WorkflowKernel.Recovery.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;
using Bifrost.Execution.Continuation;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Kernel;

internal abstract partial class WorkflowKernel
{
    private protected int pendingQueuedStarts;
    private protected int pendingTimedWaits;

    internal void RecordTimedWaitParked() => Interlocked.Increment(ref this.pendingTimedWaits);

    internal void RecordQueuedWaiterAdded() => Interlocked.Increment(ref this.pendingQueuedStarts);

    internal bool HasPotentialQueuedWaiters =>
        Volatile.Read(ref this.pendingQueuedStarts) > 0;

    internal bool HasPotentialTimedWaits =>
        Volatile.Read(ref this.pendingTimedWaits) > 0;

    internal void ClearPotentialTimedWaits() => Volatile.Write(ref this.pendingTimedWaits, 0);

    internal void RecordQueuedStartsClaimed(int count)
    {
        if (count <= 0)
        {
            return;
        }

        while (true)
        {
            int current = Volatile.Read(ref this.pendingQueuedStarts);
            int next = count >= current ? 0 : current - count;
            if (Interlocked.CompareExchange(ref this.pendingQueuedStarts, next, current) == current)
            {
                return;
            }
        }
    }

    protected virtual void OnTimedWaitScheduled(string pool, DateTimeOffset wakeAtUtc)
    {
    }

    private const string RotateKernelLeaseForRetrySql = """
        WITH locked AS MATERIALIZED (
            SELECT run_id, lease_expires_at
            FROM bifrost_server.workflow_run
            WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
              AND active_work_id = $5 AND lease_id = $6 AND status = 'Running'
            FOR NO KEY UPDATE
        ),
        timing AS MATERIALIZED (
            SELECT locked.*, clock_timestamp() AS now FROM locked
        ),
        rotated AS MATERIALIZED (
            UPDATE bifrost_server.workflow_run AS wr
            SET lease_id = $7,
                lease_expires_at = t.now + $8,
                attempt = wr.attempt + 1
            FROM timing AS t
            WHERE wr.run_id = t.run_id AND t.lease_expires_at > t.now
            RETURNING wr.lease_expires_at, wr.attempt, t.now, wr.run_id, wr.revision
        ),
        journal AS (
            INSERT INTO bifrost_server.workflow_attempt_event (tenant, work_id, attempt, recorded_at, run_id, revision)
            SELECT $1, $5, 1,
                   COALESCE((SELECT s.taken_at FROM bifrost_server.workflow_slot AS s WHERE s.tenant = $1 AND s.work_id = $5 LIMIT 1), r.now), r.run_id, r.revision
            FROM rotated AS r
            WHERE r.attempt = 1
            UNION ALL
            SELECT $1, $5, r.attempt + 1, r.now, r.run_id, r.revision
            FROM rotated AS r
            ON CONFLICT (tenant, work_id, attempt) DO NOTHING
        )
        SELECT r.lease_expires_at
        FROM rotated AS r
        """;

    private const string EndKernelAttemptSql = """
        WITH locked AS MATERIALIZED (
            SELECT run_id, lease_expires_at
            FROM bifrost_server.workflow_run
            WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
              AND active_work_id = $5 AND lease_id = $6 AND status = 'Running'
            FOR NO KEY UPDATE
        ),
        timing AS MATERIALIZED (
            SELECT locked.*, clock_timestamp() AS now FROM locked
        )
        UPDATE bifrost_server.workflow_run AS wr
        SET lease_id = $7,
            lease_expires_at = t.now + $8
        FROM timing AS t
        WHERE wr.run_id = t.run_id AND t.lease_expires_at > t.now
        RETURNING wr.lease_expires_at
        """;

    /// <summary>
    /// Locks the run of a kernel claim in a statement of its own. The update that follows in the same transaction takes its
    /// snapshot after the lock, so the tuple id that it looks up names the current version of the run. In one statement a
    /// renewal that commits during the call moves the run, and an update by tuple id finds nothing.
    /// </summary>
    private const string LockYieldedRunSql = """
        SELECT 1
        FROM bifrost_server.workflow_run AS wr
        WHERE wr.tenant = $1
          AND wr.workflow_name = $2
          AND wr.workflow_version = $3
          AND wr.scope >= $4
          AND wr.scope <= $4
          AND wr.active_work_id = $5
          AND wr.lease_id = $6
          AND wr.status = 'Running'
        ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
        LIMIT 1
        FOR NO KEY UPDATE
        """;

    private const string YieldKernelLeaseSql = """
        WITH timing AS MATERIALIZED (
            SELECT clock_timestamp() AS now
        )
        UPDATE bifrost_server.workflow_run AS wr
        SET lease_id = NULL,
            lease_expires_at = $7
        FROM timing AS t
        WHERE wr.ctid = (
            SELECT k.ctid
            FROM bifrost_server.workflow_run AS k
            WHERE k.tenant = $1
              AND k.workflow_name = $2
              AND k.workflow_version = $3
              AND k.scope >= $4
              AND k.scope <= $4
            ORDER BY k.tenant COLLATE "C", k.workflow_name COLLATE "C", k.workflow_version, k.scope COLLATE "C"
            LIMIT 1
        )
          AND wr.active_work_id = $5
          AND wr.lease_id = $6
          AND wr.status = 'Running'
          AND wr.lease_expires_at > t.now
        RETURNING 1
        """;

    /// <summary>Locks the run of an unused kernel lease, as <see cref="LockYieldedRunSql"/> does, through the slot of its work.</summary>
    private const string LockUnusedRunSql = """
        SELECT 1
        FROM bifrost_server.workflow_slot AS s
        CROSS JOIN LATERAL (
            SELECT 1
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = s.tenant
              AND wr.workflow_name = s.workflow_name
              AND wr.workflow_version = s.workflow_version
              AND wr.scope >= s.scope
              AND wr.scope <= s.scope
              AND wr.active_work_id = $2
              AND wr.lease_id = $3
              AND wr.status = 'Running'
            ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
            LIMIT 1
            FOR NO KEY UPDATE OF wr
        ) AS held
        WHERE s.tenant = $1
          AND s.work_id = $2
        """;

    private const string ReleaseUnusedKernelLeaseSql = """
        WITH timing AS MATERIALIZED (
            SELECT clock_timestamp() AS now
        )
        UPDATE bifrost_server.workflow_run AS wr
        SET lease_expires_at = t.now - interval '1 millisecond'
        FROM timing AS t
        WHERE wr.ctid = (
            SELECT held.tid
            FROM bifrost_server.workflow_slot AS s
            CROSS JOIN LATERAL (
                SELECT k.ctid AS tid
                FROM bifrost_server.workflow_run AS k
                WHERE k.tenant = s.tenant
                  AND k.workflow_name = s.workflow_name
                  AND k.workflow_version = s.workflow_version
                  AND k.scope >= s.scope
                  AND k.scope <= s.scope
                ORDER BY k.tenant COLLATE "C", k.workflow_name COLLATE "C", k.workflow_version, k.scope COLLATE "C"
                LIMIT 1
            ) AS held
            WHERE s.tenant = $1
              AND s.work_id = $2
        )
          AND wr.active_work_id = $2
          AND wr.lease_id = $3
          AND wr.status = 'Running'
          AND wr.lease_expires_at > t.now
        RETURNING 1
        """;

    internal sealed record RecoveredStep(
        AllocatedWorkGrant Grant,
        Run Run,
        int Attempt,
        int Revision,
        string? CurrentNode,
        string? EffectScope,
        string StateJson,
        string LoopsJson,
        string? StagedJson,
        string? RunOriginJson = null,
        short QueueKind = 0);

    /// <summary>Claims expired or due kernel leases across every registered kernel pool using keyset paging.</summary>
    internal async Task<List<RecoveredStep>> ClaimExpiredLeasesAsync(
        CancellationToken cancellationToken,
        int pageSize = 64,
        int? maxTotal = null,
        Action<RecoveredStep>? onClaimed = null)
    {
        int effectivePageSize = Math.Max(1, pageSize);
        int remaining = maxTotal ?? int.MaxValue;
        var taken = new List<RecoveredStep>();
        var pools = this.GetRegisteredPools();

        await using var conn = await this.DataSource.OpenConnectionAsync(cancellationToken);
        for (int p = 0; p < pools.Count && remaining > 0; p++)
        {
            string pool = pools[p];
            string? afterTenant = null;
            string? afterWfName = null;
            int? afterWfVer = null;
            string? afterScope = null;

            while (remaining > 0)
            {
                cancellationToken.ThrowIfCancellationRequested();
                int limit = Math.Min(effectivePageSize, remaining);
                await using var cmd = new NpgsqlCommand(ClaimExpiredLeasesCallSql, conn);
                cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = pool });
                cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Interval, TypedValue = this.StepLeaseDuration });
                cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, TypedValue = limit });
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)afterTenant ?? DBNull.Value });
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)afterWfName ?? DBNull.Value });
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = afterWfVer is { } v ? v : DBNull.Value });
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)afterScope ?? DBNull.Value });
                cmd.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Boolean, TypedValue = !this.PrefixGenerationScope });
                cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = this.ServiceSchema });

                int pageStart = taken.Count;
                int pageCount = 0;
                await using var call = await this.EnterFenceAsync(cancellationToken);
                await using (var fenced = await call.ReadFunctionAsync(cmd, cancellationToken))
                {
                    var reader = fenced.Reader;
                    while (await reader.ReadAsync(cancellationToken))
                    {
                        var step = await this.ReadClaimedStepRowAsync(reader, recovered: true, cancellationToken);
                        taken.Add(step);
                        afterTenant = step.Grant.Tenant;
                        afterWfName = step.Run.WorkflowName;
                        afterWfVer = step.Run.WorkflowVersion;
                        afterScope = step.Run.Scope;
                        pageCount++;
                    }
                }

                if (onClaimed is not null)
                {
                    for (int i = pageStart; i < taken.Count; i++)
                    {
                        onClaimed(taken[i]);
                    }
                }

                remaining -= pageCount;
                if (pageCount < limit)
                {
                    break;
                }
            }
        }

        return taken;
    }

    internal async Task<List<RecoveredStep>> ClaimQueuedLeasesOnConnectionAsync(
        NpgsqlConnection conn,
        string pool,
        WorkflowPendingLimits pendingLimits,
        AllocationLimits allocationLimits,
        int limit,
        CancellationToken cancellationToken)
    {
        var claimed = new List<RecoveredStep>();
        if (limit <= 0)
        {
            return claimed;
        }

        await using var cmd = new NpgsqlCommand(ClaimQueuedLeasesCallSql, conn);
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = pool });
        cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, TypedValue = pendingLimits.Pool });
        cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, TypedValue = pendingLimits.PerTenant });
        cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, TypedValue = allocationLimits.Pool });
        cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, TypedValue = allocationLimits.PerTenant });
        cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Interval, TypedValue = this.StepLeaseDuration });
        cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, TypedValue = limit });
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = this.VirtualPolicy });
        cmd.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Boolean, TypedValue = !this.PrefixGenerationScope });
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = this.ServiceSchema });

        await using var call = await this.EnterFenceAsync(cancellationToken);
        await using var fenced = await call.ReadFunctionAsync(cmd, cancellationToken);
        var reader = fenced.Reader;
        while (await reader.ReadAsync(cancellationToken))
        {
            claimed.Add(await this.ReadClaimedStepRowAsync(reader, recovered: false, cancellationToken));
        }

        return claimed;
    }

    internal async Task<List<RecoveredStep>> ClaimQueuedLeasesAsync(
        WorkflowPendingLimits defaultPendingLimits,
        AllocationLimits defaultAllocationLimits,
        int maxTotal,
        CancellationToken cancellationToken)
    {
        var all = new List<RecoveredStep>();
        if (maxTotal <= 0)
        {
            return all;
        }

        var pools = this.GetRegisteredPools();
        await using var conn = await this.DataSource.OpenConnectionAsync(cancellationToken);
        for (int p = 0; p < pools.Count && all.Count < maxTotal; p++)
        {
            string pool = pools[p];
            if (!this.TryGetRegisteredPoolLimits(pool, out var pending, out var alloc))
            {
                pending = defaultPendingLimits;
                alloc = defaultAllocationLimits;
            }

            var claimed = await this.ClaimQueuedLeasesOnConnectionAsync(
                conn,
                pool,
                pending,
                alloc,
                maxTotal - all.Count,
                cancellationToken);
            all.AddRange(claimed);
        }

        return all;
    }

    private async ValueTask<RecoveredStep> ReadClaimedStepRowAsync(
        NpgsqlDataReader reader,
        bool recovered,
        CancellationToken cancellationToken)
    {
        string tenant = reader.GetString(0);
        string workflowName = reader.GetString(1);
        int workflowVersion = reader.GetInt32(2);
        string scope = reader.GetString(3);
        Guid workId = reader.GetGuid(4);
        Guid invocationId = reader.GetGuid(5);
        DateTimeOffset takenAt = await reader.GetFieldValueAsync<DateTimeOffset>(6, cancellationToken);
        this.ObserveDatabaseTime(takenAt);
        Guid leaseId = reader.GetGuid(7);
        DateTimeOffset expiresAt = await reader.GetFieldValueAsync<DateTimeOffset>(8, cancellationToken);
        int attempt = reader.GetInt32(9);
        string deploymentId = reader.GetString(10);
        string graphDigest = reader.GetString(11);
        long generation = reader.GetInt64(12);
        int revision = reader.GetInt32(13);
        string? currentNode = await reader.IsDBNullAsync(14, cancellationToken) ? null : reader.GetString(14);
        string? effectScope = await reader.IsDBNullAsync(15, cancellationToken) ? null : reader.GetString(15);
        string state = reader.GetString(16);
        string loops = reader.GetString(17);
        string? staged = await reader.IsDBNullAsync(18, cancellationToken) ? null : reader.GetString(18);
        string? runOrigin = await reader.IsDBNullAsync(19, cancellationToken) ? null : reader.GetString(19);

        var grant = new AllocatedWorkGrant(
            tenant,
            invocationId,
            workId,
            takenAt,
            new AllocationLease(workId, leaseId, expiresAt, this.SerializeCarrierStubPayload(workflowName, workflowVersion)))
        {
            RecoveredAttempt = recovered || attempt > 0 ? attempt : null,
            KernelLease = true,
        };
        return new RecoveredStep(
            grant,
            new Run(workflowName, workflowVersion, scope, deploymentId, graphDigest, generation),
            attempt,
            revision,
            currentNode,
            effectScope,
            state,
            loops,
            staged,
            runOrigin);
    }

    /// <summary>Gives back the pool place of a kernel lease; false when the run has no slot row or another lease holds it.</summary>
    internal async ValueTask<bool> ReleaseKernelSlotAsync(string tenant, Guid workId, Guid leaseId)
    {
        await using var conn = await this.DataSource.OpenConnectionAsync(CancellationToken.None);
        await using var cmd = new NpgsqlCommand(ReleaseSlotCallSql, conn);
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, TypedValue = [tenant] });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Uuid, TypedValue = [workId] });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Uuid, TypedValue = [leaseId] });
        cmd.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Boolean, TypedValue = false });
        await using var call = await this.EnterFenceAsync(CancellationToken.None);
        return await call.ScalarFunctionAsync(cmd, CancellationToken.None) is int released && released > 0;
    }

    internal ValueTask<AllocationLease?> TryRotateKernelLeaseForRetryAsync(
        AllocatedWorkGrant grant,
        AllocationLease lease,
        Run run,
        CancellationToken cancellationToken) =>
        this.RotateKernelLeaseAsync(RotateKernelLeaseForRetrySql, grant, lease, run, cancellationToken);

    /// <summary>
    /// Ends an attempt whose result is lost: the step keeps its place under a new lease id, and it is no next attempt. The
    /// call locks the run, as the call that opens an effect permit does, so a permit is open before it or not at all.
    /// </summary>
    /// <returns>The new lease, or null when the run holds no live kernel lease with this id.</returns>
    internal ValueTask<AllocationLease?> TryEndKernelAttemptAsync(
        AllocatedWorkGrant grant,
        AllocationLease lease,
        Run run,
        CancellationToken cancellationToken) =>
        this.RotateKernelLeaseAsync(EndKernelAttemptSql, grant, lease, run, cancellationToken);

    private async ValueTask<AllocationLease?> RotateKernelLeaseAsync(
        string statement,
        AllocatedWorkGrant grant,
        AllocationLease lease,
        Run run,
        CancellationToken cancellationToken)
    {
        Guid nextLeaseId = Guid.CreateVersion7();
        await using var conn = await this.DataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(statement, conn);
        cmd.Parameters.AddWithValue(grant.Tenant);
        cmd.Parameters.AddWithValue(run.WorkflowName);
        cmd.Parameters.AddWithValue(run.WorkflowVersion);
        cmd.Parameters.AddWithValue(run.Scope);
        cmd.Parameters.AddWithValue(grant.WorkId);
        cmd.Parameters.AddWithValue(lease.LeaseId);
        cmd.Parameters.AddWithValue(nextLeaseId);
        cmd.Parameters.AddWithValue(this.StepLeaseDuration);
        await using var call = await this.EnterFenceAsync(cancellationToken, grant.Tenant, run.Scope);
        return await call.ScalarStatementAsync(cmd, cancellationToken) switch
        {
            DateTimeOffset expiresAt => new AllocationLease(grant.WorkId, nextLeaseId, expiresAt, lease.Payload),
            DateTime expiresAt => new AllocationLease(
                grant.WorkId,
                nextLeaseId,
                new DateTimeOffset(DateTime.SpecifyKind(expiresAt, DateTimeKind.Utc)),
                lease.Payload),
            _ => null,
        };
    }

    /// <summary>
    /// Marks a live kernel lease as yielded: no holder, and the sweeper takes the run at <paramref name="recheckAt"/>. An
    /// expired or replaced lease writes nothing.
    /// </summary>
    internal async ValueTask<bool> TryYieldKernelLeaseAsync(
        AllocatedWorkGrant grant,
        AllocationLease lease,
        Run run,
        DateTimeOffset recheckAt,
        CancellationToken cancellationToken)
    {
        object[] claim = [grant.Tenant, run.WorkflowName, run.WorkflowVersion, run.Scope, grant.WorkId, lease.LeaseId];
        await using var call = await this.EnterFenceAsync(cancellationToken, grant.Tenant, run.Scope);
        return await this.LockThenWriteAsync(call, LockYieldedRunSql, claim, YieldKernelLeaseSql, [.. claim, recheckAt], cancellationToken);
    }

    /// <summary>Expires a direct kernel lease immediately when the worker drain refuses admission before execution starts.</summary>
    internal async ValueTask ReleaseUnusedKernelLeaseAsync(AllocatedWorkGrant grant)
    {
        if (grant.Lease is not { } lease)
        {
            return;
        }

        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(2));
            object[] claim = [grant.Tenant, grant.WorkId, lease.LeaseId];
            await using var call = await this.EnterFenceAsync(timeout.Token);
            _ = await this.LockThenWriteAsync(call, LockUnusedRunSql, claim, ReleaseUnusedKernelLeaseSql, claim, timeout.Token);
        }
        catch (Exception error) when (error is NpgsqlException or TimeoutException or OperationCanceledException or InvalidOperationException)
        {
        }
    }

    /// <summary>
    /// Runs one lease write as a lock and an update in one fenced transaction. A lock that finds no current claim, and a
    /// write that changes no row, roll the transaction back.
    /// </summary>
    private async ValueTask<bool> LockThenWriteAsync(
        FencedCall call, string lockSql, object[] claim, string writeSql, object[] arguments, CancellationToken cancellationToken)
    {
        await using var conn = await this.DataSource.OpenConnectionAsync(cancellationToken);
        await using var tx = await conn.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken);
        await call.StageAsync(tx, cancellationToken);
        if (await RunAsync(lockSql, claim) is null || await RunAsync(writeSql, arguments) is null)
        {
            await tx.RollbackAsync(cancellationToken);
            await call.NoMutationAsync();
            return false;
        }

        await call.CommitAsync(tx, cancellationToken);
        return true;

        async ValueTask<object?> RunAsync(string sql, object[] values)
        {
            await using var command = new NpgsqlCommand(sql, conn, tx);
            foreach (object value in values)
            {
                command.Parameters.AddWithValue(value);
            }

            return await call.ScalarInTransactionAsync(command, cancellationToken);
        }
    }

    internal sealed record DueSleepCursor(
        string Tenant,
        Run Run,
        Guid CursorId,
        int Revision,
        string CurrentNode,
        string? EffectScope,
        string StateJson,
        string LoopsJson,
        string? StagedJson,
        string? RunOriginJson,
        short QueueKind = QueueKindSleepWake);

    private const string ReadEarliestDueWakeSql = """
        SELECT MIN(wq.not_before)
        FROM bifrost_server.workflow_queue AS wq
        WHERE wq.pool = $1
          AND wq.not_before IS NOT NULL
          AND EXISTS (
              SELECT 1 FROM bifrost_server.workflow_run AS wr
              WHERE wr.tenant = wq.tenant AND wr.workflow_name = wq.workflow_name
                AND wr.workflow_version = wq.workflow_version AND wr.scope = wq.scope
                AND wr.service_schema = $2)
        """;

    internal async ValueTask<DateTimeOffset?> ReadEarliestDueWakeAsync(string pool, CancellationToken cancellationToken)
    {
        await using var conn = await this.DataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new PlannerPinnedCommand(ReadEarliestDueWakeSql, conn);
        cmd.Parameters.AddWithValue(pool);
        cmd.Parameters.AddWithValue(this.ServiceSchema);
        return await cmd.ExecuteScalarAsync(cancellationToken) switch
        {
            DateTimeOffset dto => dto,
            DateTime dt => new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc)),
            _ => null,
        };
    }

    /// <summary>
    /// The one timed read of an embedded pool: the earliest due queue row, and the earliest expiry of a lease that another
    /// host holds on a running run of the pool. The host arms its one pool timer for the earlier of the two.
    /// </summary>
    /// <remarks>
    /// The lease part lets a live host take back a lease that another host lost, with no new poll (DR-15): the host reads
    /// it only where it already reads the due time, and an idle pool has no lease and no due row, so the host stays quiet.
    /// The leases of the host itself are left out, because the host renews them.
    /// </remarks>
    private const string ReadTimedHorizonSql = """
        SELECT
            (SELECT MIN(wq.not_before)
             FROM bifrost_server.workflow_queue AS wq
             WHERE wq.pool = $1
               AND wq.not_before IS NOT NULL
               AND EXISTS (
                   SELECT 1 FROM bifrost_server.workflow_run AS wr
                   WHERE wr.tenant = wq.tenant AND wr.workflow_name = wq.workflow_name
                     AND wr.workflow_version = wq.workflow_version AND wr.scope = wq.scope
                     AND wr.service_schema = $2)),
            (SELECT MIN(wr.lease_expires_at)
             FROM bifrost_server.workflow_slot AS s
             JOIN bifrost_server.workflow_run AS wr
               ON wr.tenant = s.tenant AND wr.workflow_name = s.workflow_name
              AND wr.workflow_version = s.workflow_version AND wr.scope = s.scope
              AND wr.active_work_id = s.work_id
             WHERE s.pool = $1
               AND wr.status = 'Running'
               AND wr.lease_expires_at IS NOT NULL
               AND wr.service_schema = $2
               AND NOT EXISTS (
                   SELECT 1
                   FROM unnest($3::uuid[], $4::uuid[]) AS own(work_id, lease_id)
                   WHERE own.work_id = s.work_id
                     AND own.lease_id = wr.lease_id))
        """;

    /// <summary>The result of the timed read of a pool.</summary>
    /// <param name="DueAt">The earliest due queue row, or null.</param>
    /// <param name="LeaseExpiresAt">The earliest expiry of a lease of another host, or null.</param>
    internal readonly record struct TimedHorizon(DateTimeOffset? DueAt, DateTimeOffset? LeaseExpiresAt);

    /// <summary>Reads the timed horizon of <paramref name="pool"/>, leaving out the leases of <paramref name="ownWork"/> and <paramref name="ownLeases"/>.</summary>
    internal async ValueTask<TimedHorizon> ReadTimedHorizonAsync(string pool, Guid[] ownWork, Guid[] ownLeases, CancellationToken cancellationToken)
    {
        await using var conn = await this.DataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new PlannerPinnedCommand(ReadTimedHorizonSql, conn);
        cmd.Parameters.AddWithValue(pool);
        cmd.Parameters.AddWithValue(this.ServiceSchema);
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Uuid, TypedValue = ownWork });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Uuid, TypedValue = ownLeases });
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return default;
        }

        return new TimedHorizon(
            await reader.IsDBNullAsync(0, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(0, cancellationToken),
            await reader.IsDBNullAsync(1, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(1, cancellationToken));
    }

    /// <summary>
    /// Parks a timed retry backoff. The delay goes to <c>park_timed_wait_v1</c> as a duration, and the function adds it to
    /// its own clock sample after its lock (DR-4), so no clock of the host decides the due time. The host arms its local
    /// timer for the parked instant that the function returns plus the delay.
    /// </summary>
    internal async ValueTask<bool> TryParkRetryBackoffAsync(
        AllocatedWorkGrant grant,
        AllocationLease lease,
        Run run,
        int expectedRevision,
        string targetPool,
        TimeSpan delay,
        CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(delay, TimeSpan.Zero);
        await using var conn = await this.DataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(ParkTimedWaitCallSql, conn);
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Integer, TypedValue = [0] });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, TypedValue = [targetPool] });
        cmd.Parameters.Add(new NpgsqlParameter<short[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Smallint, TypedValue = [QueueKindRetryBackoff] });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, TypedValue = [grant.Tenant] });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, TypedValue = [run.WorkflowName] });
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Integer, TypedValue = [run.WorkflowVersion] });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, TypedValue = [run.Scope] });
        cmd.Parameters.Add(new NpgsqlParameter<long[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Bigint, TypedValue = [run.Generation] });
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Integer, TypedValue = [expectedRevision] });
        cmd.Parameters.Add(new NpgsqlParameter<Guid?[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Uuid, TypedValue = [grant.WorkId] });
        cmd.Parameters.Add(new NpgsqlParameter<Guid?[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Uuid, TypedValue = [lease.LeaseId] });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Uuid, TypedValue = [grant.InvocationId] });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.TimestampTz, Value = new DateTimeOffset?[] { null } });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, TypedValue = [string.Empty] });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, TypedValue = [string.Empty] });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, TypedValue = ["{}"] });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, TypedValue = ["{}"] });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, TypedValue = [string.Empty] });
        cmd.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Boolean, TypedValue = !this.PrefixGenerationScope });
        cmd.Parameters.Add(new NpgsqlParameter<TimeSpan[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Interval, TypedValue = [delay] });

        await using var call = await this.EnterFenceAsync(cancellationToken, grant.Tenant, run.Scope);
        await using var fenced = await call.ReadFunctionAsync(cmd, cancellationToken);
        if (!await fenced.Reader.ReadAsync(cancellationToken))
        {
            return false;
        }

        DateTimeOffset parkedAt = await fenced.Reader.GetFieldValueAsync<DateTimeOffset>(1, cancellationToken);
        this.ObserveDatabaseTime(parkedAt);
        this.RecordTimedWaitParked();
        this.OnTimedWaitScheduled(targetPool, delay < DateTimeOffset.MaxValue - parkedAt ? parkedAt + delay : DateTimeOffset.MaxValue);
        return true;
    }

    internal async Task<List<DueSleepCursor>> ClaimDueWaitsAsync(
        string pool,
        int limit,
        CancellationToken cancellationToken)
    {
        var items = new List<DueSleepCursor>();
        if (limit <= 0)
        {
            return items;
        }

        await using var conn = await this.DataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(ClaimDueWaitsCallSql, conn);
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = pool });
        cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Interval, TypedValue = this.StepLeaseDuration });
        cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, TypedValue = limit });
        cmd.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Boolean, TypedValue = !this.PrefixGenerationScope });
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = this.ServiceSchema });

        await using var call = await this.EnterFenceAsync(cancellationToken);
        await using var fenced = await call.ReadFunctionAsync(cmd, cancellationToken);
        var reader = fenced.Reader;
        while (await reader.ReadAsync(cancellationToken))
        {
            short queueKind = reader.GetInt16(0);
            string tenant = reader.GetString(1);
            string wfName = reader.GetString(2);
            int wfVer = reader.GetInt32(3);
            string scope = reader.GetString(4);
            Guid cursorId = reader.GetGuid(5);
            string depId = reader.GetString(6);
            string graphDigest = reader.GetString(7);
            long generation = reader.GetInt64(8);
            int revision = reader.GetInt32(9);
            string currentNode = reader.GetString(10);
            string? effectScope = await reader.IsDBNullAsync(11, cancellationToken) ? null : reader.GetString(11);
            string stateJson = reader.GetString(12);
            string loopsJson = reader.GetString(13);
            string? stagedJson = await reader.IsDBNullAsync(14, cancellationToken) ? null : reader.GetString(14);
            string? runOriginJson = await reader.IsDBNullAsync(15, cancellationToken) ? null : reader.GetString(15);
            items.Add(new DueSleepCursor(
                tenant,
                new Run(wfName, wfVer, scope, depId, graphDigest, generation),
                cursorId,
                revision,
                currentNode,
                effectScope,
                stateJson,
                loopsJson,
                stagedJson,
                runOriginJson,
                queueKind));
        }

        return items;
    }

    /// <summary>
    /// The probe of a carrier pool: whether an intent of a kernel run waits for its grant there. It is the first statement
    /// of the grant transaction, so it carries the recovery fence and an idle pool sends nothing more.
    /// </summary>
    private const string PendingKernelIntentSql = """
        SELECT EXISTS (
            SELECT 1
            FROM bifrost_allocation.workflow_pending AS p
            JOIN bifrost_allocation.intent AS i ON i.tenant = p.tenant AND i.invocation_id = p.invocation_id
            WHERE p.pool = $1
              AND i.work_id IS NULL
              AND starts_with(i.payload, '{"bifrost.kernel.run":'))
        """;

    /// <summary>
    /// The granted intents of kernel runs in a carrier pool whose lease ended or was never taken: a host stopped while it
    /// held the carrier, or between the grant and the claim. The claim of the allocator decides under its own lock.
    /// </summary>
    private const string ExpiredKernelCarriersSql = """
        SELECT i.tenant, i.scope, i.generation, i.invocation_id, i.work_id, i.payload, COALESCE(i.admitted_at, clock_timestamp()),
               i.supervisor_retry_at IS NOT NULL, i.fairness_key
        FROM bifrost_allocation.open_work AS ow
        JOIN bifrost_allocation.intent AS i ON i.tenant = ow.tenant AND i.invocation_id = ow.invocation_id
        WHERE ow.pool = $1
          AND ($3::uuid IS NULL OR ow.work_id > $3)
          AND i.outcome_kind IS NULL
          AND (i.supervisor_retry_at IS NULL OR i.supervisor_retry_at <= clock_timestamp())
          AND (i.external_recheck_at IS NULL OR i.external_recheck_at <= clock_timestamp())
          AND (i.lease_expires_at IS NULL OR i.lease_expires_at <= clock_timestamp())
          AND starts_with(i.payload, '{"bifrost.kernel.run":')
        ORDER BY ow.work_id
        LIMIT $2
        """;

    /// <summary>
    /// The first statement of an intake: whether an intent of a kernel run waits for its grant (1 or 0), whether a carrier
    /// of a kernel run is due to be taken (1 or 0), and the earliest future instant of a carrier of a kernel run in Unix
    /// milliseconds (-1 for none). A carrier is due when its lease ended or was never taken and its parked retry or its
    /// yield is due. The future instant is the end of a live lease, or the due time of a parked retry or a yield. It carries
    /// the recovery fence, so a pool with nothing to do costs this statement and the rollback. Both reads use the same
    /// statement time so a deadline crossed during the probe is either due or still schedules a wake. Round that wake
    /// up to the first millisecond at or after the deadline.
    /// </summary>
    private const string CarrierIntakeProbeSql = """
        SELECT ARRAY[
            (EXISTS (
                SELECT 1
                FROM bifrost_allocation.workflow_pending AS p
                JOIN bifrost_allocation.intent AS i ON i.tenant = p.tenant AND i.invocation_id = p.invocation_id
                WHERE p.pool = $1
                  AND i.work_id IS NULL
                  AND starts_with(i.payload, '{"bifrost.kernel.run":')))::int::bigint,
            (EXISTS (
                SELECT 1
                FROM bifrost_allocation.open_work AS ow
                JOIN bifrost_allocation.intent AS i ON i.tenant = ow.tenant AND i.invocation_id = ow.invocation_id
                WHERE ow.pool = $1
                  AND i.outcome_kind IS NULL
                  AND (i.supervisor_retry_at IS NULL OR i.supervisor_retry_at <= statement_timestamp())
                  AND (i.external_recheck_at IS NULL OR i.external_recheck_at <= statement_timestamp())
                  AND (i.lease_expires_at IS NULL OR i.lease_expires_at <= statement_timestamp())
                  AND starts_with(i.payload, '{"bifrost.kernel.run":')))::int::bigint,
            COALESCE((
                SELECT ceil(extract(epoch FROM min(CASE
                    WHEN i.lease_expires_at > statement_timestamp() THEN i.lease_expires_at
                    ELSE i.external_recheck_at END)) * 1000)::bigint
                FROM bifrost_allocation.open_work AS ow
                JOIN bifrost_allocation.intent AS i ON i.tenant = ow.tenant AND i.invocation_id = ow.invocation_id
                WHERE ow.pool = $1
                  AND i.outcome_kind IS NULL
                  AND (i.lease_expires_at > statement_timestamp() OR (i.lease_id IS NULL AND i.external_recheck_at > statement_timestamp()))
                  AND starts_with(i.payload, '{"bifrost.kernel.run":')), -1)]
        """;

    private const string KernelIntentPayloadSql =
        "SELECT payload FROM bifrost_allocation.intent WHERE tenant = $1 AND invocation_id = $2";

    /// <summary>
    /// The run row of a carried step, with the state of its current checkpoint. The run is carried when it is running at
    /// the generation of the intent with no kernel lease, and its active work is none or the carrier.
    /// </summary>
    private const string CarriedRunSql = """
        SELECT wr.attempt, wr.deployment_id, wr.graph_digest, wr.revision, wr.current_node, wr.current_effect_scope,
               cp.state_envelope::text, cp.loop_iterations::text, wr.staged_dispatch::text, wr.run_origin::text,
               (wr.generation = $5 AND wr.status = 'Running' AND wr.lease_id IS NULL
                AND (wr.active_work_id IS NULL OR wr.active_work_id = $6)) AS carried
        FROM bifrost_server.workflow_run AS wr
        JOIN bifrost_server.workflow_checkpoint AS cp ON cp.run_id = wr.run_id AND cp.revision = wr.revision
        WHERE wr.tenant = $1 AND wr.workflow_name = $2 AND wr.workflow_version = $3 AND wr.scope = $4
        """;

    /// <summary>
    /// Gets or sets a value indicating whether the intake takes the intent at the head of the pool whatever its payload.
    /// Only a test sets it: it is the broken control of the rule that a pool kernel takes only the intents of kernel runs,
    /// so it takes the intent of a document run and the case sees it.
    /// </summary>
    internal bool CarrierIntakeTakesAnyIntent { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether the intake grants a kernel intent with no latest admission, as before task
    /// 4.1 step (v-b). Only a test sets it: it is the broken control of the pinned external-work choice, so the allocator
    /// grants a step whose external lifetime it must refuse, and the case sees it.
    /// </summary>
    internal bool CarrierIntakeIgnoresPinnedSelection { get; set; }

    /// <summary>The allocator whose grant and claim the carrier intake uses.</summary>
    private static readonly PostgresAllocator CarrierAllocator = new();

    /// <summary>
    /// A step of a kernel run that a pool which needs a carrier granted (DR-8): the claimed step, rebuilt from the run row,
    /// and the typed carrier claim that each later command of the step names (U-10, U-13).
    /// </summary>
    /// <param name="Step">The step. Its grant holds the carrier lease, so <see cref="AllocatedWorkGrant.KernelLease"/> is false.</param>
    /// <param name="Claim">The carrier work and lease of the intent row.</param>
    /// <param name="Address">The address of the intent row: the tenant, the generation scope, the generation and the invocation.</param>
    /// <param name="Selection">The choices that the step pinned at its admission, read from the payload of its intent (task 4.1 step (v-b)).</param>
    internal sealed record CarriedStep(RecoveredStep Step, CarrierLeaseClaim Claim, DispatchAddress Address, PinnedSelection Selection);

    /// <summary>
    /// What one intake of a carrier pool found: the carried steps that it took, and the earliest end of a live carrier
    /// lease of a kernel run in the pool, so the host arms the pool timer for it (DR-8 (f)).
    /// </summary>
    /// <param name="Steps">The carried steps, in the order of their grants.</param>
    /// <param name="EarliestLiveExpiry">The earliest end of a live carrier lease, or null for none.</param>
    /// <param name="Waiting">True when an intent of a kernel run waited for its grant when the intake began.</param>
    internal sealed record CarrierIntake(IReadOnlyList<CarriedStep> Steps, DateTimeOffset? EarliestLiveExpiry, bool Waiting);

    /// <summary>
    /// Takes the carried steps of kernel runs in <paramref name="pool"/>, a pool that needs a carrier (DR-8, U-12). It first
    /// claims again the granted intents of kernel runs whose carrier lease ended or was never taken. Then the allocator
    /// grants the waiting intents in the order of the pool, and the kernel takes only the intents of kernel runs: an intent
    /// of a document run at the head of the pool stops the intake, so the order of the pool holds across both kinds and
    /// only one host path grants each intent. The step is rebuilt from the run row, never from the intent. An intent whose
    /// run moved on is completed as superseded in the same transaction.
    /// </summary>
    /// <remarks>
    /// Exchanges: the probe with the fence, then the rollback when there is nothing to do. A reclaimed carrier adds the
    /// expired read, its claim and its run read to the probe transaction, and the commit. Each granted intent costs one
    /// transaction: its probe, the select, fence and grant of the allocator, the payload read, the claim, the run read and
    /// the commit; one more probe ends the loop.
    /// </remarks>
    /// <param name="pool">The pool that needs a carrier.</param>
    /// <param name="limits">The limits and dispatch policy of the pool.</param>
    /// <param name="poolCeiling">The ceiling of the pool for its admission.</param>
    /// <param name="leaseDuration">The duration of each carrier lease.</param>
    /// <param name="maxCount">The most steps to take.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The intake.</returns>
    internal async Task<CarrierIntake> ClaimCarriedStepsAsync(
        string pool,
        AllocationLimits limits,
        int poolCeiling,
        TimeSpan leaseDuration,
        int maxCount,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        var taken = new List<CarriedStep>();
        if (maxCount <= 0)
        {
            return new CarrierIntake(taken, null, false);
        }

        await using var connection = await this.DataSource.OpenConnectionAsync(cancellationToken);
        long[] probe;
        await using (var call = await this.EnterFenceAsync(cancellationToken))
        await using (var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken))
        {
            await call.StageAsync(transaction, cancellationToken);
            await using (var read = new NpgsqlCommand(CarrierIntakeProbeSql, connection, transaction))
            {
                read.Parameters.Add(new NpgsqlParameter<string> { TypedValue = pool });
                probe = (long[])(await call.ScalarInTransactionAsync(read, cancellationToken))!;
            }

            if (probe[1] == 1)
            {
                await this.ReclaimExpiredCarriersAsync(transaction, pool, limits, leaseDuration, maxCount, taken, cancellationToken);
                await call.CommitAsync(transaction, cancellationToken);
            }
            else
            {
                await transaction.RollbackAsync(cancellationToken);
                await call.NoMutationAsync();
            }
        }

        if (probe[0] == 1)
        {
            while (taken.Count < maxCount &&
                await this.GrantOneCarriedStepAsync(connection, pool, limits, poolCeiling, leaseDuration, taken, cancellationToken))
            {
            }
        }

        DateTimeOffset? earliest = probe[2] < 0 ? null : DateTimeOffset.FromUnixTimeMilliseconds(probe[2]);
        for (int i = 0; i < taken.Count; i++)
        {
            if (taken[i].Step.Grant.Lease?.ExpiresAt is { } leaseEnd &&
                (earliest is null || leaseEnd < earliest.Value))
            {
                earliest = leaseEnd;
            }
        }

        return new CarrierIntake(taken, earliest, probe[0] == 1);
    }

    /// <summary>
    /// Grants the next intent of the pool when it carries a kernel run, in one transaction. False when nothing of a kernel
    /// run waits, or the head of the pool is the intent of a document run or cannot be granted now.
    /// </summary>
    private async Task<bool> GrantOneCarriedStepAsync(
        NpgsqlConnection connection,
        string pool,
        AllocationLimits limits,
        int poolCeiling,
        TimeSpan leaseDuration,
        List<CarriedStep> taken,
        CancellationToken cancellationToken)
    {
        await using var call = await this.EnterFenceAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken);
        await call.StageAsync(transaction, cancellationToken);
        await using (var probe = new NpgsqlCommand(PendingKernelIntentSql, connection, transaction))
        {
            probe.Parameters.Add(new NpgsqlParameter<string> { TypedValue = pool });
            if (await call.ScalarInTransactionAsync(probe, cancellationToken) is not true)
            {
                await transaction.RollbackAsync(cancellationToken);
                await call.NoMutationAsync();
                return false;
            }
        }

        var (selected, result) = await CarrierAllocator.GrantAuthorizedWorkflowAsync(
            transaction,
            pool,
            limits,
            async (address, token) =>
            {
                await using var read = new NpgsqlCommand(KernelIntentPayloadSql, connection, transaction);
                read.Parameters.Add(new NpgsqlParameter<string> { TypedValue = address.Tenant });
                read.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = address.InvocationId });
                if (await read.ExecuteScalarAsync(token) is not string payload)
                {
                    return null;
                }

                if (CarrierIntent.TryReadKernelSelection(payload, out var pinned))
                {
                    return new WorkflowGrantAuthorization(
                        limits,
                        this.CarrierIntakeIgnoresPinnedSelection ? DateTimeOffset.MaxValue : pinned.LatestExternalAdmission);
                }

                return this.CarrierIntakeTakesAnyIntent ? new WorkflowGrantAuthorization(limits, DateTimeOffset.MaxValue) : null;
            },
            cancellationToken,
            poolCeiling);
        if (selected is not { } address || result.Receipt is not { } receipt)
        {
            await transaction.RollbackAsync(cancellationToken);
            await call.NoMutationAsync();
            return false;
        }

        var lease = await CarrierAllocator.ClaimAsync(transaction, address.Tenant, receipt.WorkId, leaseDuration, cancellationToken);
        if (lease is null)
        {
            await transaction.RollbackAsync(cancellationToken);
            await call.NoMutationAsync();
            return false;
        }

        var carried = await this.ReadCarriedStepAsync(transaction, address, receipt.WorkId, receipt.AdmittedAt, lease, recovered: false, cancellationToken);
        await call.CommitAsync(transaction, cancellationToken);
        if (carried is not null)
        {
            taken.Add(carried);
        }

        return true;
    }

    /// <summary>
    /// Clears the retry mark of a carrier that this transaction claimed for its due retry. The claim of the allocator
    /// already holds the row lock and cleared the recheck time, so the statement names the new lease.
    /// </summary>
    private const string ClearCarrierRetryMarkSql = """
        UPDATE bifrost_allocation.intent
        SET supervisor_retry_at = NULL
        WHERE tenant = $1 AND work_id = $2 AND lease_id = $3 AND outcome_kind IS NULL
        """;

    /// <summary>
    /// Claims again, in <paramref name="transaction"/>, the granted intents of kernel runs whose carrier lease ended, whose
    /// parked retry is due, or whose yield is due. A due retry first needs a place in the running limits of its tenant and
    /// fairness key, by the same admission rule as a due retry of the direct path (DR-8, the worked example of U-10). A
    /// claim that another host won first returns no lease and is skipped.
    /// </summary>
    private async Task ReclaimExpiredCarriersAsync(
        NpgsqlTransaction transaction,
        string pool,
        AllocationLimits limits,
        TimeSpan leaseDuration,
        int maxCount,
        List<CarriedStep> taken,
        CancellationToken cancellationToken)
    {
        Guid? afterWorkId = null;
        var candidates = new List<(DispatchAddress Address, Guid WorkId, DateTimeOffset AdmittedAt, bool Retry, string? FairnessKey)>();
        while (taken.Count < maxCount)
        {
            candidates.Clear();
            int pageLimit = Math.Max(maxCount - taken.Count, 16);
            int rowsRead = 0;
            await using (var read = new NpgsqlCommand(ExpiredKernelCarriersSql, transaction.Connection, transaction))
            {
                read.Parameters.Add(new NpgsqlParameter<string> { TypedValue = pool });
                read.Parameters.Add(new NpgsqlParameter<int> { TypedValue = pageLimit });
                read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = afterWorkId is { } cursor ? cursor : DBNull.Value });
                await using var reader = await read.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    rowsRead++;
                    Guid candidateWorkId = reader.GetGuid(4);
                    afterWorkId = candidateWorkId;
                    if (CarrierIntent.TryReadKernelPayload(reader.GetString(5), out _, out _, out _))
                    {
                        candidates.Add((
                            new DispatchAddress(reader.GetString(0), reader.GetString(1), reader.GetInt64(2), reader.GetGuid(3)),
                            candidateWorkId,
                            await reader.GetFieldValueAsync<DateTimeOffset>(6, cancellationToken),
                            reader.GetBoolean(7),
                            await reader.IsDBNullAsync(8, cancellationToken) ? null : reader.GetString(8)));
                    }
                }
            }

            foreach (var (address, workId, admittedAt, retry, fairnessKey) in candidates)
            {
                if (taken.Count >= maxCount)
                {
                    break;
                }

                if (retry &&
                    !await PostgresAllocator.DueRetryHasPlaceAsync(transaction, pool, address.Tenant, workId, fairnessKey, limits, cancellationToken))
                {
                    continue;
                }

                var lease = await CarrierAllocator.ClaimAsync(transaction, address.Tenant, workId, leaseDuration, cancellationToken);
                if (lease is null)
                {
                    continue;
                }

                if (retry)
                {
                    await using var clear = new NpgsqlCommand(ClearCarrierRetryMarkSql, transaction.Connection, transaction);
                    clear.Parameters.Add(new NpgsqlParameter<string> { TypedValue = address.Tenant });
                    clear.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = workId });
                    clear.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = lease.LeaseId });
                    await clear.ExecuteNonQueryAsync(cancellationToken);
                }

                if (await this.ReadCarriedStepAsync(transaction, address, workId, admittedAt, lease, recovered: true, cancellationToken) is { } carried)
                {
                    taken.Add(carried);
                }
            }

            if (rowsRead < pageLimit)
            {
                break;
            }
        }
    }

    /// <summary>
    /// Rebuilds the claimed step from the run row that the payload of its intent names. An intent whose run is no longer
    /// carried at its generation is completed as superseded, and null is returned.
    /// </summary>
    private async Task<CarriedStep?> ReadCarriedStepAsync(
        NpgsqlTransaction transaction,
        DispatchAddress address,
        Guid workId,
        DateTimeOffset admittedAt,
        AllocationLease lease,
        bool recovered,
        CancellationToken cancellationToken)
    {
        if (!CarrierIntent.TryReadKernelPayload(lease.Payload, out string workflowName, out int workflowVersion, out string scope))
        {
            await SupersedeCarrierAsync(transaction, address, workId, lease.LeaseId, cancellationToken);
            return null;
        }

        await using var read = new NpgsqlCommand(CarriedRunSql, transaction.Connection, transaction);
        read.Parameters.Add(new NpgsqlParameter<string> { TypedValue = address.Tenant });
        read.Parameters.Add(new NpgsqlParameter<string> { TypedValue = workflowName });
        read.Parameters.Add(new NpgsqlParameter<int> { TypedValue = workflowVersion });
        read.Parameters.Add(new NpgsqlParameter<string> { TypedValue = scope });
        read.Parameters.Add(new NpgsqlParameter<long> { TypedValue = address.Generation });
        read.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = workId });
        RecoveredStep? step = null;
        await using (var reader = await read.ExecuteReaderAsync(cancellationToken))
        {
            if (await reader.ReadAsync(cancellationToken) && reader.GetBoolean(10))
            {
                int attempt = reader.GetInt32(0);
                var grant = new AllocatedWorkGrant(address.Tenant, address.InvocationId, workId, admittedAt, lease)
                {
                    RecoveredAttempt = recovered || attempt > 0 ? attempt : null,
                    KernelLease = false,
                };
                step = new RecoveredStep(
                    grant,
                    new Run(workflowName, workflowVersion, scope, reader.GetString(1), reader.GetString(2), address.Generation),
                    attempt,
                    reader.GetInt32(3),
                    await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetString(4),
                    await reader.IsDBNullAsync(5, cancellationToken) ? null : reader.GetString(5),
                    reader.GetString(6),
                    reader.GetString(7),
                    await reader.IsDBNullAsync(8, cancellationToken) ? null : reader.GetString(8),
                    await reader.IsDBNullAsync(9, cancellationToken) ? null : reader.GetString(9));
            }
        }

        if (step is null)
        {
            await SupersedeCarrierAsync(transaction, address, workId, lease.LeaseId, cancellationToken);
            return null;
        }

        _ = CarrierIntent.TryReadKernelSelection(lease.Payload, out var selection);
        return new CarriedStep(step, new CarrierLeaseClaim(CarrierWorkId.From(workId), LeaseId.From(lease.LeaseId)), address, selection);
    }

    /// <summary>
    /// A step of a kernel run that the attempt supervisor carries (task 4.1 step (v-c)): the step rebuilt from the run row,
    /// the choices that the step pinned at its admission, and the time at which the allocator admitted its intent.
    /// </summary>
    /// <param name="Step">The step. Its grant has no lease: the supervisor holds the carrier lease in its own claim.</param>
    /// <param name="Selection">The choices that the step pinned at its admission, read from the payload of its intent.</param>
    /// <param name="AdmittedAt">The time at which the allocator granted the intent.</param>
    internal sealed record SupervisedCarrier(RecoveredStep Step, PinnedSelection Selection, DateTimeOffset AdmittedAt);

    /// <summary>The payload and the grant time of a granted intent, read by its address and its work, with no lock.</summary>
    private const string SupervisedIntentSql = """
        SELECT payload, admitted_at
        FROM bifrost_allocation.intent
        WHERE tenant = $1 AND invocation_id = $2 AND scope = $3 AND generation = $4 AND work_id = $5
        """;

    /// <summary>The pinned activation of a kernel run, read by its key with no lock, for the role check of a grant.</summary>
    private const string KernelRunPinSql = """
        SELECT deployment_id, graph_digest
        FROM bifrost_server.workflow_run
        WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
        """;

    /// <summary>
    /// Reads the step that a granted intent of a supervised pool carries (task 4.1 step (v-c)). It reads the payload of the
    /// intent with no lock, then the run row that the payload names. With <paramref name="lockRun"/> the run row is read
    /// <c>FOR KEY SHARE</c>, so the caller keeps the one lock order: it holds the generation row already, and it locks the
    /// intent after this read. Nothing is written: a run that moved on gives null, and the caller treats its claim as lost.
    /// </summary>
    /// <remarks>
    /// The run is carried when it is running at the generation of the intent with no kernel lease, and its active work is
    /// none or the carrier, as for the intake of a direct carrier pool.
    /// </remarks>
    /// <param name="connection">The open connection.</param>
    /// <param name="transaction">The transaction of the caller, or null for a read on its own.</param>
    /// <param name="address">The address of the intent.</param>
    /// <param name="workId">The carrier work of the intent.</param>
    /// <param name="lockRun">True to read the run row <c>FOR KEY SHARE</c>.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The carried step, or null when the intent carries no kernel run or the run is no longer carried.</returns>
    internal static async Task<SupervisedCarrier?> ReadSupervisedCarrierAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        DispatchAddress address,
        Guid workId,
        bool lockRun,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(address);
        string? payload;
        DateTimeOffset admittedAt;
        await using (var intent = new NpgsqlCommand(SupervisedIntentSql, connection, transaction))
        {
            intent.Parameters.Add(new NpgsqlParameter<string> { TypedValue = address.Tenant });
            intent.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = address.InvocationId });
            intent.Parameters.Add(new NpgsqlParameter<string> { TypedValue = address.Scope });
            intent.Parameters.Add(new NpgsqlParameter<long> { TypedValue = address.Generation });
            intent.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = workId });
            await using var reader = await intent.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken) || await reader.IsDBNullAsync(1, cancellationToken))
            {
                return null;
            }

            payload = await reader.IsDBNullAsync(0, cancellationToken) ? null : reader.GetString(0);
            admittedAt = await reader.GetFieldValueAsync<DateTimeOffset>(1, cancellationToken);
        }

        if (!CarrierIntent.TryReadKernelPayload(payload, out string workflowName, out int workflowVersion, out string scope) ||
            !CarrierIntent.TryReadKernelSelection(payload, out var selection))
        {
            return null;
        }

        await using var read = new NpgsqlCommand(lockRun ? CarriedRunSql + "\nFOR KEY SHARE OF wr" : CarriedRunSql, connection, transaction);
        read.Parameters.Add(new NpgsqlParameter<string> { TypedValue = address.Tenant });
        read.Parameters.Add(new NpgsqlParameter<string> { TypedValue = workflowName });
        read.Parameters.Add(new NpgsqlParameter<int> { TypedValue = workflowVersion });
        read.Parameters.Add(new NpgsqlParameter<string> { TypedValue = scope });
        read.Parameters.Add(new NpgsqlParameter<long> { TypedValue = address.Generation });
        read.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = workId });
        await using var run = await read.ExecuteReaderAsync(cancellationToken);
        if (!await run.ReadAsync(cancellationToken) || !run.GetBoolean(10))
        {
            return null;
        }

        int attempt = run.GetInt32(0);
        var grant = new AllocatedWorkGrant(address.Tenant, address.InvocationId, workId, admittedAt)
        {
            RecoveredAttempt = attempt > 0 ? attempt : null,
            KernelLease = false,
        };
        var step = new RecoveredStep(
            grant,
            new Run(workflowName, workflowVersion, scope, run.GetString(1), run.GetString(2), address.Generation),
            attempt,
            run.GetInt32(3),
            await run.IsDBNullAsync(4, cancellationToken) ? null : run.GetString(4),
            await run.IsDBNullAsync(5, cancellationToken) ? null : run.GetString(5),
            run.GetString(6),
            run.GetString(7),
            await run.IsDBNullAsync(8, cancellationToken) ? null : run.GetString(8),
            await run.IsDBNullAsync(9, cancellationToken) ? null : run.GetString(9));
        return new SupervisedCarrier(step, selection, admittedAt);
    }

    /// <summary>
    /// Reads the pinned activation of the kernel run that the payload of an intent names, with no lock: its deployment and
    /// its graph digest. The grant of a supervised pool checks them against the roles of the host before it takes the
    /// intent, as the document path checks the run of a visit.
    /// </summary>
    /// <param name="transaction">The transaction of the grant.</param>
    /// <param name="tenant">The tenant of the intent.</param>
    /// <param name="payload">The payload of the intent.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The deployment and the graph digest, or null when the payload names no kernel run or the run is gone.</returns>
    internal static async Task<(string DeploymentId, string GraphDigest)?> ReadKernelRunPinAsync(
        NpgsqlTransaction transaction,
        string tenant,
        string? payload,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        if (!CarrierIntent.TryReadKernelPayload(payload, out string workflowName, out int workflowVersion, out string scope))
        {
            return null;
        }

        await using var read = new NpgsqlCommand(KernelRunPinSql, transaction.Connection, transaction);
        read.Parameters.Add(new NpgsqlParameter<string> { TypedValue = tenant });
        read.Parameters.Add(new NpgsqlParameter<string> { TypedValue = workflowName });
        read.Parameters.Add(new NpgsqlParameter<int> { TypedValue = workflowVersion });
        read.Parameters.Add(new NpgsqlParameter<string> { TypedValue = scope });
        await using var reader = await read.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) ? (reader.GetString(0), reader.GetString(1)) : null;
    }

    /// <summary>Reads the payload of the intent at <paramref name="address"/> with no lock, or null when it has none.</summary>
    /// <param name="transaction">The transaction of the caller.</param>
    /// <param name="address">The address of the intent.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The payload, or null.</returns>
    internal static async Task<string?> ReadIntentPayloadAsync(NpgsqlTransaction transaction, DispatchAddress address, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(address);
        await using var read = new NpgsqlCommand(KernelIntentPayloadSql, transaction.Connection, transaction);
        read.Parameters.Add(new NpgsqlParameter<string> { TypedValue = address.Tenant });
        read.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = address.InvocationId });
        return await read.ExecuteScalarAsync(cancellationToken) as string;
    }

    /// <summary>
    /// Takes, in <paramref name="transaction"/>, the intent of a supervised pool that the attempt supervisor granted and
    /// claimed: as the intake of a direct carrier pool does, an intent whose run is no longer carried at its generation is
    /// completed as superseded in the same transaction, and null is returned.
    /// </summary>
    /// <param name="transaction">The transaction of the grant.</param>
    /// <param name="address">The address of the intent.</param>
    /// <param name="workId">The carrier work.</param>
    /// <param name="admittedAt">The grant time.</param>
    /// <param name="lease">The supervised lease of the carrier.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The carried step, or null when the intent was superseded.</returns>
    internal Task<CarriedStep?> TakeSupervisedGrantAsync(
        NpgsqlTransaction transaction,
        DispatchAddress address,
        Guid workId,
        DateTimeOffset admittedAt,
        AllocationLease lease,
        CancellationToken cancellationToken) =>
        this.ReadCarriedStepAsync(transaction, address, workId, admittedAt, lease, recovered: false, cancellationToken);

    /// <summary>
    /// Gets or sets a value indicating whether a carried step sends its retry rotation, park and yield to the forms of a
    /// kernel lease, as before task 4.1 step (ii). Only a test sets it: it is the broken control of the carrier forms, so
    /// a carried retry does not settle on its carrier and the case sees it.
    /// </summary>
    internal bool CarrierRetryOnRunRow { get; set; }

    private const string RotateCarrierCallSql =
        "SELECT o_code, o_lease_expires_at, o_attempt FROM bifrost_server.rotate_carrier_v1($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)";

    private const string ParkCarrierCallSql =
        "SELECT o_code, o_parked_at, o_due_at FROM bifrost_server.park_carrier_v1($1, $2, $3, $4, $5, $6, $7, $8, $9)";

    private const string YieldCarrierCallSql =
        "SELECT o_code, o_recheck_at FROM bifrost_server.yield_carrier_v1($1, $2, $3, $4, $5, $6, $7, $8, $9)";

    private const string ReleaseCarriersCallSql =
        "SELECT bifrost_server.release_carriers_v1($1, $2, $3, $4)";

    /// <summary>
    /// The expected claim of a carried step for a lease operation of its carrier (U-10, U-13): the run, its expected
    /// revision, the address of the carrier intent and the typed carrier claim. A step work id cannot stand for the carrier
    /// work, because <see cref="CarrierLeaseClaim"/> takes a <see cref="CarrierWorkId"/>.
    /// </summary>
    /// <param name="Run">The run of the carried step, at the generation of the intent.</param>
    /// <param name="ExpectedRevision">The revision of the run that the step continues.</param>
    /// <param name="Address">The address of the carrier intent: the tenant, the generation scope, the generation and the invocation.</param>
    /// <param name="Claim">The carrier work and the carrier lease that the host holds.</param>
    internal sealed record CarrierStepClaim(Run Run, int ExpectedRevision, DispatchAddress Address, CarrierLeaseClaim Claim);

    /// <summary>
    /// Gives the carrier of a carried step a new lease for the next attempt of the same step (<c>rotate_carrier_v1</c>),
    /// and adds one to the attempt of the run, so the attempt survives a restart. The function locks the run and the
    /// carrier, then samples its clock; the new expiry derives from that sample (U-10, U-16).
    /// </summary>
    /// <param name="expected">The expected claim of the step.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The new carrier lease, or null when the claim is stale and nothing changed.</returns>
    internal async ValueTask<AllocationLease?> TryRotateCarrierForRetryAsync(CarrierStepClaim expected, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(expected);
        Guid nextLeaseId = Guid.CreateVersion7();
        await using var conn = await this.DataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(RotateCarrierCallSql, conn);
        AddCarrierClaim(cmd, expected);
        cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Uuid, TypedValue = nextLeaseId });
        cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Interval, TypedValue = this.StepLeaseDuration });
        await using var call = await this.EnterFenceAsync(cancellationToken, expected.Address.Tenant, expected.Run.Scope);
        await using var fenced = await call.ReadFunctionAsync(cmd, cancellationToken);
        if (!await fenced.Reader.ReadAsync(cancellationToken) || fenced.Reader.GetInt32(0) != 1)
        {
            return null;
        }

        DateTimeOffset expiresAt = await fenced.Reader.GetFieldValueAsync<DateTimeOffset>(1, cancellationToken);
        return new AllocationLease(expected.Claim.Work.Value, nextLeaseId, expiresAt, this.SerializeCarrierStubPayload(expected.Run.WorkflowName, expected.Run.WorkflowVersion));
    }

    /// <summary>
    /// Parks the carrier of a carried step for a delayed retry (<c>park_carrier_v1</c>, the worked example of U-10 and
    /// defect B-17). The delay goes to the function as a duration, and the function adds it to its own sample after its
    /// locks, so no clock of the host decides the due time (DR-4). The function also adds one to the attempt of the run.
    /// The host arms its local timer for the due time that the function returns.
    /// </summary>
    /// <param name="expected">The expected claim of the step.</param>
    /// <param name="delay">The delay of the retry. It is more than zero.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The due time of the retry, or null when the claim is stale and nothing changed.</returns>
    internal async ValueTask<DateTimeOffset?> TryParkCarrierForRetryAsync(CarrierStepClaim expected, TimeSpan delay, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(expected);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(delay, TimeSpan.Zero);
        await using var conn = await this.DataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(ParkCarrierCallSql, conn);
        AddCarrierClaim(cmd, expected);
        cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Interval, TypedValue = delay });
        await using var call = await this.EnterFenceAsync(cancellationToken, expected.Address.Tenant, expected.Run.Scope);
        await using var fenced = await call.ReadFunctionAsync(cmd, cancellationToken);
        if (!await fenced.Reader.ReadAsync(cancellationToken) || fenced.Reader.GetInt32(0) != 1)
        {
            return null;
        }

        this.ObserveDatabaseTime(await fenced.Reader.GetFieldValueAsync<DateTimeOffset>(1, cancellationToken));
        return await fenced.Reader.GetFieldValueAsync<DateTimeOffset>(2, cancellationToken);
    }

    /// <summary>
    /// Gives the carrier of a carried step back until its recheck (<c>yield_carrier_v1</c>). The time until the recheck
    /// goes as a duration, and the function adds it to its own sample after its locks.
    /// </summary>
    /// <param name="expected">The expected claim of the step.</param>
    /// <param name="recheckAfter">The time from the sample of the function to the recheck.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The recheck instant, or null when the claim is stale and nothing changed.</returns>
    internal async ValueTask<DateTimeOffset?> TryYieldCarrierAsync(CarrierStepClaim expected, TimeSpan recheckAfter, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(expected);
        await using var conn = await this.DataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(YieldCarrierCallSql, conn);
        AddCarrierClaim(cmd, expected);
        cmd.Parameters.Add(new NpgsqlParameter<TimeSpan>
        {
            NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Interval,
            TypedValue = recheckAfter < TimeSpan.Zero ? TimeSpan.Zero : recheckAfter,
        });
        await using var call = await this.EnterFenceAsync(cancellationToken, expected.Address.Tenant, expected.Run.Scope);
        await using var fenced = await call.ReadFunctionAsync(cmd, cancellationToken);
        if (!await fenced.Reader.ReadAsync(cancellationToken) || fenced.Reader.GetInt32(0) != 1)
        {
            return null;
        }

        return await fenced.Reader.GetFieldValueAsync<DateTimeOffset>(1, cancellationToken);
    }

    /// <summary>
    /// Lets the carriers of carried steps lapse (<c>release_carriers_v1</c>), as a lost host leaves them, so the next intake
    /// of their pool takes them back (U-12). The host calls it when it gives up a carried step and when it drains. Each
    /// carrier lapses only while its claim holds a live lease after the lock (U-10).
    /// </summary>
    /// <param name="carriers">The carriers: the address of each intent and its typed claim.</param>
    /// <returns>The number of carriers that lapsed.</returns>
    internal async ValueTask<int> ReleaseCarriersAsync(IReadOnlyList<(DispatchAddress Address, CarrierLeaseClaim Claim)> carriers)
    {
        ArgumentNullException.ThrowIfNull(carriers);
        if (carriers.Count == 0)
        {
            return 0;
        }

        var tenants = new string[carriers.Count];
        var works = new Guid[carriers.Count];
        var generations = new long[carriers.Count];
        var leases = new Guid[carriers.Count];
        for (int i = 0; i < carriers.Count; i++)
        {
            tenants[i] = carriers[i].Address.Tenant;
            works[i] = carriers[i].Claim.Work.Value;
            generations[i] = carriers[i].Address.Generation;
            leases[i] = carriers[i].Claim.Lease.Value;
        }

        await using var conn = await this.DataSource.OpenConnectionAsync(CancellationToken.None);
        await using var cmd = new NpgsqlCommand(ReleaseCarriersCallSql, conn);
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, TypedValue = tenants });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Uuid, TypedValue = works });
        cmd.Parameters.Add(new NpgsqlParameter<long[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Bigint, TypedValue = generations });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Uuid, TypedValue = leases });
        await using var call = await this.EnterFenceAsync(CancellationToken.None);
        return await call.ScalarFunctionAsync(cmd, CancellationToken.None) is int lapsed ? lapsed : 0;
    }

    /// <summary>
    /// Gives the history keys to the settled children and arms that no later wake of their parent stamps (task 4.3): one
    /// fenced <c>stamp_held_settlements_v1</c> call, which takes each parent run with <c>SKIP LOCKED</c> and stamps under
    /// that lock at its current revision. A parent that another session holds is found again by the next call.
    /// </summary>
    /// <param name="limit">The most unstamped links and the most unstamped arm outcomes to look at.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The number of parents that were stamped.</returns>
    internal async ValueTask<int> StampHeldSettlementsAsync(int limit, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        await using var conn = await this.DataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand("SELECT bifrost_server.stamp_held_settlements_v1($1)", conn);
        cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, TypedValue = limit });
        await using var call = await this.EnterFenceAsync(cancellationToken);
        return await call.ScalarFunctionAsync(cmd, cancellationToken) is int stamped ? stamped : 0;
    }

    private static void AddCarrierClaim(NpgsqlCommand cmd, CarrierStepClaim expected)
    {
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = expected.Address.Tenant });
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = expected.Run.WorkflowName });
        cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, TypedValue = expected.Run.WorkflowVersion });
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = expected.Run.Scope });
        cmd.Parameters.Add(new NpgsqlParameter<long> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint, TypedValue = expected.Address.Generation });
        cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, TypedValue = expected.ExpectedRevision });
        cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Uuid, TypedValue = expected.Claim.Work.Value });
        cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Uuid, TypedValue = expected.Claim.Lease.Value });
    }

    /// <summary>
    /// The intents of kernel runs among <c>$1</c>/<c>$2</c> (tenants and invocations) that were never granted and have no
    /// outcome: the candidates of a lapsed carrier. The sweeper reads them after their pending row passed its deadline.
    /// </summary>
    private const string LapsedKernelIntentsSql = """
        SELECT i.tenant, i.invocation_id, i.pool, i.scope, i.generation, i.payload
        FROM unnest($1::text[], $2::uuid[]) AS a(tenant, invocation)
        JOIN bifrost_allocation.intent AS i ON i.tenant = a.tenant AND i.invocation_id = a.invocation
        WHERE i.work_id IS NULL
          AND i.outcome_kind IS NULL
          AND starts_with(i.payload, '{"bifrost.kernel.run":')
        """;

    /// <summary>
    /// The run that the payload of a lapsed intent names, with its current checkpoint, and whether it is still carried at
    /// the generation of the intent: running, with no lease and no active work.
    /// </summary>
    private const string LapsedCarrierRunSql = """
        SELECT wr.service_schema, wr.deployment_id, wr.graph_digest, wr.current_node, wr.current_effect_scope,
               wr.staged_dispatch::text, wr.run_origin::text, wr.started_at,
               COALESCE(cp.state_envelope::text, '{}'), COALESCE(cp.loop_iterations::text, '{}'), wr.generation, wr.revision,
               (wr.generation = $5 AND wr.status = 'Running' AND wr.lease_id IS NULL AND wr.active_work_id IS NULL) AS carried
        FROM bifrost_server.workflow_run AS wr
        LEFT JOIN bifrost_server.workflow_checkpoint AS cp ON cp.run_id = wr.run_id AND cp.revision = wr.revision
        WHERE wr.tenant = $1 AND wr.workflow_name = $2 AND wr.workflow_version = $3 AND wr.scope = $4
        """;

    /// <summary>
    /// Frees the pending row of a lapsed intent whose run is no longer carried at the generation of the intent: the run was
    /// cancelled, ended, moved to another generation or does not exist. The run row is locked first (key share), then the
    /// pending row by the delete, so the order is the one lock order (run, then intent rows). The test of the run is made
    /// after its lock. A run that is carried again, or an intent that was granted meanwhile, makes the statement write nothing.
    /// It decides on no time, so it samples no clock.
    /// </summary>
    private const string RetireLapsedCarrierSql = """
        WITH r AS MATERIALIZED (
            SELECT wr.generation, wr.status, wr.lease_id, wr.active_work_id
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = $1 AND wr.workflow_name = $3 AND wr.workflow_version = $4 AND wr.scope = $5
            FOR KEY SHARE)
        DELETE FROM bifrost_allocation.workflow_pending AS p
        USING bifrost_allocation.intent AS i
        WHERE p.tenant = $1 AND p.invocation_id = $2
          AND i.tenant = p.tenant AND i.invocation_id = p.invocation_id
          AND i.generation = $6 AND i.work_id IS NULL AND i.outcome_kind IS NULL
          AND NOT EXISTS (
              SELECT 1 FROM r
              WHERE r.generation = $6 AND r.status = 'Running' AND r.lease_id IS NULL AND r.active_work_id IS NULL)
        """;

    /// <summary>
    /// An allocator intent of a kernel run that was never granted and whose pending row passed its deadline (U-12, DR-8):
    /// the address of the intent, its pool, the run that its payload names, and the run row as it was read, with no lock.
    /// </summary>
    /// <param name="Address">The address of the intent.</param>
    /// <param name="Pool">The pool of the intent.</param>
    /// <param name="Run">The key of the run that the payload names.</param>
    /// <param name="Row">The run row, or null when no such run exists.</param>
    internal sealed record LapsedCarrier(DispatchAddress Address, string Pool, RunKey Run, LapsedCarrierRun? Row);

    /// <summary>The run row of a lapsed carrier, read with no lock. The commit decides again under its locks.</summary>
    /// <param name="ServiceSchema">The service schema of the run.</param>
    /// <param name="DeploymentId">The deployment of the run.</param>
    /// <param name="GraphDigest">The graph digest of the run.</param>
    /// <param name="CurrentNode">The current node.</param>
    /// <param name="EffectScope">The current effect scope.</param>
    /// <param name="StagedJson">The staged dispatch.</param>
    /// <param name="RunOriginJson">The run origin.</param>
    /// <param name="StartedAt">The start of the run.</param>
    /// <param name="StateJson">The state of the current checkpoint.</param>
    /// <param name="LoopsJson">The loop counters of the current checkpoint.</param>
    /// <param name="Generation">The generation of the run.</param>
    /// <param name="Revision">The revision of the run.</param>
    /// <param name="Carried">True when the run is running at the generation of the intent with no lease and no active work.</param>
    internal sealed record LapsedCarrierRun(
        string ServiceSchema,
        string DeploymentId,
        string GraphDigest,
        string? CurrentNode,
        string? EffectScope,
        string? StagedJson,
        string? RunOriginJson,
        DateTimeOffset StartedAt,
        string StateJson,
        string LoopsJson,
        long Generation,
        int Revision,
        bool Carried);

    /// <summary>
    /// Reads the lapsed carriers among <paramref name="overdue"/>: the overdue pending rows that belong to never-granted
    /// intents of kernel runs. The reads take no lock, and nothing is written.
    /// </summary>
    /// <param name="overdue">The addresses of overdue pending rows.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The lapsed carriers.</returns>
    internal async Task<IReadOnlyList<LapsedCarrier>> ReadLapsedCarriersAsync(IReadOnlyList<DispatchAddress> overdue, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(overdue);
        var found = new List<LapsedCarrier>();
        if (overdue.Count == 0)
        {
            return found;
        }

        await using var connection = await this.DataSource.OpenConnectionAsync(cancellationToken);
        var intents = new List<(DispatchAddress Address, string Pool, RunKey Run)>();
        await using (var read = new NpgsqlCommand(LapsedKernelIntentsSql, connection))
        {
            read.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, TypedValue = [.. overdue.Select(static a => a.Tenant)] });
            read.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Uuid, TypedValue = [.. overdue.Select(static a => a.InvocationId)] });
            await using var reader = await read.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                if (CarrierIntent.TryReadKernelPayload(reader.GetString(5), out string name, out int version, out string scope))
                {
                    string tenant = reader.GetString(0);
                    intents.Add((
                        new DispatchAddress(tenant, reader.GetString(3), reader.GetInt64(4), reader.GetGuid(1)),
                        reader.GetString(2),
                        RunKey.From(tenant, name, version, scope)));
                }
            }
        }

        foreach (var (address, pool, run) in intents)
        {
            await using var read = new NpgsqlCommand(LapsedCarrierRunSql, connection);
            read.Parameters.Add(new NpgsqlParameter<string> { TypedValue = run.Tenant });
            read.Parameters.Add(new NpgsqlParameter<string> { TypedValue = run.WorkflowName });
            read.Parameters.Add(new NpgsqlParameter<int> { TypedValue = run.WorkflowVersion });
            read.Parameters.Add(new NpgsqlParameter<string> { TypedValue = run.Scope });
            read.Parameters.Add(new NpgsqlParameter<long> { TypedValue = address.Generation });
            await using var reader = await read.ExecuteReaderAsync(cancellationToken);
            LapsedCarrierRun? row = null;
            if (await reader.ReadAsync(cancellationToken))
            {
                row = new LapsedCarrierRun(
                    reader.GetString(0),
                    reader.GetString(1),
                    reader.GetString(2),
                    await reader.IsDBNullAsync(3, cancellationToken) ? null : reader.GetString(3),
                    await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetString(4),
                    await reader.IsDBNullAsync(5, cancellationToken) ? null : reader.GetString(5),
                    await reader.IsDBNullAsync(6, cancellationToken) ? null : reader.GetString(6),
                    await reader.GetFieldValueAsync<DateTimeOffset>(7, cancellationToken),
                    reader.GetString(8),
                    reader.GetString(9),
                    reader.GetInt64(10),
                    reader.GetInt32(11),
                    reader.GetBoolean(12));
            }

            found.Add(new LapsedCarrier(address, pool, run, row));
        }

        return found;
    }

    /// <summary>
    /// Frees the pending row of a lapsed intent whose run is no longer carried at the generation of the intent (U-12): a
    /// cancelled or ended run, or one that moved on. The expected claim is the address of the intent and its run key.
    /// </summary>
    /// <param name="lapsed">The lapsed carrier.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>True when the pending row was freed.</returns>
    internal async ValueTask<bool> RetireLapsedCarrierAsync(LapsedCarrier lapsed, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(lapsed);
        await using var conn = await this.DataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(RetireLapsedCarrierSql, conn);
        cmd.Parameters.Add(new NpgsqlParameter<string> { TypedValue = lapsed.Address.Tenant });
        cmd.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = lapsed.Address.InvocationId });
        cmd.Parameters.Add(new NpgsqlParameter<string> { TypedValue = lapsed.Run.WorkflowName });
        cmd.Parameters.Add(new NpgsqlParameter<int> { TypedValue = lapsed.Run.WorkflowVersion });
        cmd.Parameters.Add(new NpgsqlParameter<string> { TypedValue = lapsed.Run.Scope });
        cmd.Parameters.Add(new NpgsqlParameter<long> { TypedValue = lapsed.Address.Generation });
        await using var call = await this.EnterFenceAsync(cancellationToken, lapsed.Address.Tenant, lapsed.Run.Scope);
        return await call.ExecuteStatementAsync(cmd, cancellationToken) > 0;
    }

    private static Task SupersedeCarrierAsync(NpgsqlTransaction transaction, DispatchAddress address, Guid workId, Guid leaseId, CancellationToken cancellationToken) =>
        PostgresAllocator.CompleteLeaseBatchAsync(
            transaction,
            [new CompleteLeaseBatchEntry(address, workId, leaseId, AllocationOutcomeKind.Superseded, null, "RunSettled")],
            cancellationToken);

    private const string QueuedCarrierStartsSql = """
        SELECT q.tenant, q.workflow_name, q.workflow_version, q.scope, q.invocation_id, q.queued_at,
               wr.deployment_id, wr.graph_digest, wr.generation, wr.revision, wr.current_node, wr.current_effect_scope,
               cp.state_envelope::text, cp.loop_iterations::text, cp.staged_dispatch::text, wr.run_origin::text,
               q.queue_kind
        FROM bifrost_server.workflow_queue AS q
        JOIN bifrost_server.workflow_run AS wr
          ON wr.tenant = q.tenant AND wr.workflow_name = q.workflow_name
         AND wr.workflow_version = q.workflow_version AND wr.scope = q.scope
        JOIN bifrost_server.workflow_checkpoint AS cp
          ON cp.run_id = wr.run_id AND cp.revision = wr.revision
        WHERE q.pool = $1
          AND q.queue_kind IN (0, 3)
          AND wr.service_schema = $2
          AND wr.status = 'Running'
          AND wr.active_work_id IS NULL
          AND wr.lease_id IS NULL
          AND wr.current_node IS NOT NULL
          AND wr.current_effect_scope IS NOT NULL
        ORDER BY q.queued_seq ASC
        LIMIT $3
        """;

    internal async Task<List<RecoveredStep>> ReadQueuedCarrierStartsAsync(string pool, int limit, CancellationToken cancellationToken)
    {
        var list = new List<RecoveredStep>();
        if (limit <= 0)
        {
            return list;
        }

        await using var conn = await this.DataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(QueuedCarrierStartsSql, conn);
        cmd.Parameters.Add(new NpgsqlParameter<string> { TypedValue = pool });
        cmd.Parameters.Add(new NpgsqlParameter<string> { TypedValue = this.ServiceSchema });
        cmd.Parameters.Add(new NpgsqlParameter<int> { TypedValue = limit });
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            string tenant = reader.GetString(0);
            string wfName = reader.GetString(1);
            int wfVer = reader.GetInt32(2);
            string scope = reader.GetString(3);
            Guid invocationId = reader.GetGuid(4);
            DateTimeOffset queuedAt = await reader.GetFieldValueAsync<DateTimeOffset>(5, cancellationToken);
            string deploymentId = reader.GetString(6);
            string graphDigest = reader.GetString(7);
            long generation = reader.GetInt64(8);
            int revision = reader.GetInt32(9);
            string currentNode = reader.GetString(10);
            string effectScope = reader.GetString(11);
            string stateJson = reader.GetString(12);
            string loopsJson = reader.GetString(13);
            string? stagedJson = await reader.IsDBNullAsync(14, cancellationToken) ? null : reader.GetString(14);
            string? originJson = await reader.IsDBNullAsync(15, cancellationToken) ? null : reader.GetString(15);
            short queueKind = reader.GetInt16(16);

            var grant = new AllocatedWorkGrant(tenant, invocationId, Guid.Empty, queuedAt, null)
            {
                KernelLease = false,
            };
            var run = new Run(wfName, wfVer, scope, deploymentId, graphDigest, generation);
            list.Add(new RecoveredStep(grant, run, 0, revision, currentNode, effectScope, stateJson, loopsJson, stagedJson, originJson, queueKind));
        }

        return list;
    }

    internal async ValueTask<short> TryAdmitQueuedCarrierStartAsync(
        string pool,
        string tenant,
        Run run,
        int expectedRevision,
        Guid invocationId,
        CarrierIntent carrier,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(carrier);
        await using var cmd = new NpgsqlCommand(AdmitQueuedCarrierCallSql);
        AddScalar(cmd, NpgsqlDbType.Text, this.ServiceSchema);
        AddScalar(cmd, NpgsqlDbType.Text, pool);
        AddScalar(cmd, NpgsqlDbType.Text, tenant);
        AddScalar(cmd, NpgsqlDbType.Text, run.WorkflowName);
        AddScalar(cmd, NpgsqlDbType.Integer, run.WorkflowVersion);
        AddScalar(cmd, NpgsqlDbType.Text, run.Scope);
        AddScalar(cmd, NpgsqlDbType.Bigint, run.Generation);
        AddScalar(cmd, NpgsqlDbType.Integer, expectedRevision);
        AddScalar(cmd, NpgsqlDbType.Uuid, invocationId);
        cmd.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Jsonb,
            Value = carrier.Json,
        });
        AddRecoveryEpoch(cmd, null);
        return await this.CallAsync(
            cmd,
            callerTransaction: null,
            static async (reader, ct) => await reader.ReadAsync(ct) ? reader.GetInt16(0) : (short)0,
            cancellationToken,
            this.IsBucketFencingActive ? [this.BucketIdFor(tenant, run.Scope)] : null);
    }
}
