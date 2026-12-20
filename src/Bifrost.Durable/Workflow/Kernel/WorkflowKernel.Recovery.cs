// =============================================================================
// <copyright file="WorkflowKernel.Recovery.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;
using Npgsql;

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

    private const string YieldKernelLeaseSql = """
        UPDATE bifrost_server.workflow_run
        SET lease_id = NULL,
            lease_expires_at = $7
        WHERE tenant = $1
          AND workflow_name = $2
          AND workflow_version = $3
          AND scope = $4
          AND active_work_id = $5
          AND lease_id = $6
          AND status = 'Running'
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
        string? RunOriginJson = null);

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
                await using (var reader = await cmd.ExecuteReaderAsync(cancellationToken))
                {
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

    private long queueClaimExchanges;

    /// <summary>Counts each lane claim and each poll that took work, once per statement regardless of batch size.</summary>
    internal long QueueClaimExchanges => Interlocked.Read(ref this.queueClaimExchanges);

    internal async Task<List<RecoveredStep>> ClaimQueuedLeasesOnConnectionAsync(
        NpgsqlConnection conn,
        string pool,
        WorkflowPendingLimits pendingLimits,
        AllocationLimits allocationLimits,
        int limit,
        CancellationToken cancellationToken,
        bool polling = false)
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

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            claimed.Add(await this.ReadClaimedStepRowAsync(reader, recovered: false, cancellationToken));
        }

        if (!polling || claimed.Count != 0)
        {
            Interlocked.Increment(ref this.queueClaimExchanges);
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
                cancellationToken, polling: true);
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
        return await cmd.ExecuteScalarAsync(CancellationToken.None) is int released && released > 0;
    }

    internal async ValueTask<AllocationLease?> TryRotateKernelLeaseForRetryAsync(
        AllocatedWorkGrant grant,
        AllocationLease lease,
        Run run,
        CancellationToken cancellationToken)
    {
        Guid nextLeaseId = Guid.CreateVersion7();
        await using var conn = await this.DataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(RotateKernelLeaseForRetrySql, conn);
        cmd.Parameters.AddWithValue(grant.Tenant);
        cmd.Parameters.AddWithValue(run.WorkflowName);
        cmd.Parameters.AddWithValue(run.WorkflowVersion);
        cmd.Parameters.AddWithValue(run.Scope);
        cmd.Parameters.AddWithValue(grant.WorkId);
        cmd.Parameters.AddWithValue(lease.LeaseId);
        cmd.Parameters.AddWithValue(nextLeaseId);
        cmd.Parameters.AddWithValue(this.StepLeaseDuration);
        return await cmd.ExecuteScalarAsync(cancellationToken) switch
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

    /// <summary>Marks a kernel lease as yielded: no holder, and the sweeper takes the run at <paramref name="recheckAt"/>.</summary>
    internal async ValueTask<bool> TryYieldKernelLeaseAsync(
        AllocatedWorkGrant grant,
        AllocationLease lease,
        Run run,
        DateTimeOffset recheckAt,
        CancellationToken cancellationToken)
    {
        await using var conn = await this.DataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(YieldKernelLeaseSql, conn);
        cmd.Parameters.AddWithValue(grant.Tenant);
        cmd.Parameters.AddWithValue(run.WorkflowName);
        cmd.Parameters.AddWithValue(run.WorkflowVersion);
        cmd.Parameters.AddWithValue(run.Scope);
        cmd.Parameters.AddWithValue(grant.WorkId);
        cmd.Parameters.AddWithValue(lease.LeaseId);
        cmd.Parameters.AddWithValue(recheckAt);
        return await cmd.ExecuteNonQueryAsync(cancellationToken) > 0;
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
               AND NOT (s.work_id = ANY($3)))
        """;

    /// <summary>The result of the timed read of a pool.</summary>
    /// <param name="DueAt">The earliest due queue row, or null.</param>
    /// <param name="LeaseExpiresAt">The earliest expiry of a lease of another host, or null.</param>
    internal readonly record struct TimedHorizon(DateTimeOffset? DueAt, DateTimeOffset? LeaseExpiresAt);

    /// <summary>Reads the timed horizon of <paramref name="pool"/>, leaving out the leases of <paramref name="ownWork"/>.</summary>
    internal async ValueTask<TimedHorizon> ReadTimedHorizonAsync(string pool, Guid[] ownWork, CancellationToken cancellationToken)
    {
        await using var conn = await this.DataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new PlannerPinnedCommand(ReadTimedHorizonSql, conn);
        cmd.Parameters.AddWithValue(pool);
        cmd.Parameters.AddWithValue(this.ServiceSchema);
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Uuid, TypedValue = ownWork });
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return default;
        }

        return new TimedHorizon(
            await reader.IsDBNullAsync(0, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(0, cancellationToken),
            await reader.IsDBNullAsync(1, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(1, cancellationToken));
    }

    internal async ValueTask<bool> TryParkRetryBackoffAsync(
        AllocatedWorkGrant grant,
        AllocationLease lease,
        Run run,
        int expectedRevision,
        string targetPool,
        DateTimeOffset wakeAtUtc,
        CancellationToken cancellationToken)
    {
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
        cmd.Parameters.Add(new NpgsqlParameter<DateTimeOffset[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.TimestampTz, TypedValue = [wakeAtUtc] });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, TypedValue = [string.Empty] });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, TypedValue = [string.Empty] });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, TypedValue = ["{}"] });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, TypedValue = ["{}"] });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, TypedValue = [string.Empty] });
        cmd.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Boolean, TypedValue = !this.PrefixGenerationScope });

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        bool parked = await reader.ReadAsync(cancellationToken);
        if (parked)
        {
            this.RecordTimedWaitParked();
            this.OnTimedWaitScheduled(targetPool, wakeAtUtc);
        }

        return parked;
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

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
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
}
