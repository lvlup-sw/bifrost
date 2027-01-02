// =============================================================================
// <copyright file="WorkflowKernel.Recovery.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Buffers;
using Bifrost.Concurrency;
using Bifrost.Durable.Allocation;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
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

    internal int ReadPotentialQueuedWaiters() => Volatile.Read(ref this.pendingQueuedStarts);

    internal bool TryClearPotentialQueuedWaiters(int expected) =>
        Interlocked.CompareExchange(ref this.pendingQueuedStarts, 0, expected) == expected;

    internal void EnsurePotentialQueuedWaiters() =>
        _ = Interlocked.CompareExchange(ref this.pendingQueuedStarts, 1, 0);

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

    internal async Task<bool> HasRunnableQueuedWorkAsync(string pool, CancellationToken cancellationToken)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(HasRunnableQueuedWorkSql, connScope.Connection);
        PgParamBuilder.For(cmd.Parameters).Text(pool);
        return await cmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    private const string HasRunnableQueuedWorkSql = """
        SELECT EXISTS (
            SELECT 1
            FROM bifrost_server.workflow_queue
            WHERE pool = $1
              AND not_before IS NULL
              AND queue_kind IN (0, 1, 3)
        ) OR EXISTS (
            SELECT 1
            FROM bifrost_server.workflow_queue
            WHERE pool = $1
              AND not_before IS NOT NULL
              AND not_before <= clock_timestamp()
              AND queue_kind IN (0, 1, 3)
        )
        """;

    protected virtual void OnTimedWaitScheduled(string pool, DateTimeOffset wakeAtUtc)
    {
    }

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
    internal Task<List<RecoveredStep>> ClaimExpiredLeasesAsync(
        CancellationToken cancellationToken,
        int pageSize = 64,
        int? maxTotal = null,
        Action<RecoveredStep>? onClaimed = null) =>
        this.ClaimExpiredLeasesAsync(cancellationToken, pageSize, onClaimed,
            static (callback, step) => callback?.Invoke(step), maxTotal);

    /// <summary>Passes each newly recovered step to the host with its explicit dispatch state.</summary>
    internal async Task<List<RecoveredStep>> ClaimExpiredLeasesAsync<TState>(
        CancellationToken cancellationToken,
        int pageSize,
        TState state,
        Action<TState, RecoveredStep> onClaimed,
        int? maxTotal = null)
    {
        int effectivePageSize = Math.Max(1, pageSize);
        int remaining = maxTotal ?? int.MaxValue;
        var taken = new List<RecoveredStep>();
        var pools = this.GetRegisteredPools();

        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        for (int p = 0; p < pools.Count && remaining > 0; p++)
        {
            remaining = await this.ClaimExpiredPoolLeasesAsync(
                connScope.Connection,
                pools[p],
                effectivePageSize,
                remaining,
                taken,
                state,
                onClaimed,
                cancellationToken);
        }

        return taken;
    }

    private async ValueTask<int> ClaimExpiredPoolLeasesAsync<TState>(
        NpgsqlConnection conn,
        string pool,
        int effectivePageSize,
        int remaining,
        List<RecoveredStep> taken,
        TState state,
        Action<TState, RecoveredStep> onClaimed,
        CancellationToken cancellationToken)
    {
        string? afterTenant = null;
        string? afterWfName = null;
        int? afterWfVer = null;
        string? afterScope = null;

        while (remaining > 0)
        {
            cancellationToken.ThrowIfCancellationRequested();
            int limit = Math.Min(effectivePageSize, remaining);
            int pageStart = taken.Count;
            (int pageCount, afterTenant, afterWfName, afterWfVer, afterScope) = await this.ClaimExpiredLeasePageAsync(
                conn,
                pool,
                limit,
                afterTenant,
                afterWfName,
                afterWfVer,
                afterScope,
                taken,
                cancellationToken);

            NotifyClaimedSteps(taken, pageStart, state, onClaimed);
            remaining -= pageCount;
            if (pageCount < limit)
            {
                break;
            }
        }

        return remaining;
    }

    private static void NotifyClaimedSteps<TState>(
        List<RecoveredStep> taken, int pageStart, TState state, Action<TState, RecoveredStep> onClaimed)
    {
        for (int i = pageStart; i < taken.Count; i++)
        {
            onClaimed(state, taken[i]);
        }
    }

    private async ValueTask<(int PageCount, string? AfterTenant, string? AfterWfName, int? AfterWfVer, string? AfterScope)> ClaimExpiredLeasePageAsync(
        NpgsqlConnection conn,
        string pool,
        int limit,
        string? afterTenant,
        string? afterWfName,
        int? afterWfVer,
        string? afterScope,
        List<RecoveredStep> taken,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(ClaimExpiredLeasesCallSql, conn);
        PgParamBuilder.For(cmd.Parameters)
            .Text(pool)
            .Interval(this.StepLeaseDuration)
            .Int(limit)
            .Text(afterTenant)
            .Text(afterWfName)
            .Int(afterWfVer)
            .Text(afterScope)
            .Bool(!this.PrefixGenerationScope)
            .Text(this.ServiceSchema);

        int pageCount = 0;
        await using var call = await this.EnterFenceAsync(cancellationToken);
        await using var fenced = await call.ReadFunctionAsync(cmd, cancellationToken);
        var reader = fenced.Reader;
        while (await reader.ReadAsync(cancellationToken))
        {
            var step = this.ReadClaimedStepRow(reader, recovered: true);
            taken.Add(step);
            afterTenant = step.Grant.Tenant;
            afterWfName = step.Run.WorkflowName;
            afterWfVer = step.Run.WorkflowVersion;
            afterScope = step.Run.Scope;
            pageCount++;
        }

        return (pageCount, afterTenant, afterWfName, afterWfVer, afterScope);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(pool)
            .Int(pendingLimits.Pool)
            .Int(pendingLimits.PerTenant)
            .Int(allocationLimits.Pool)
            .Int(allocationLimits.PerTenant)
            .Interval(this.StepLeaseDuration)
            .Int(limit)
            .Text(this.VirtualPolicy)
            .Bool(!this.PrefixGenerationScope)
            .Text(this.ServiceSchema);

        await using var call = await this.EnterFenceAsync(cancellationToken);
        await using var fenced = await call.ReadFunctionAsync(cmd, cancellationToken);
        var reader = fenced.Reader;
        while (await reader.ReadAsync(cancellationToken))
        {
            claimed.Add(this.ReadClaimedStepRow(reader, recovered: false));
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        for (int p = 0; p < pools.Count && all.Count < maxTotal; p++)
        {
            string pool = pools[p];
            if (!this.TryGetRegisteredPoolLimits(pool, out var pending, out var alloc))
            {
                pending = defaultPendingLimits;
                alloc = defaultAllocationLimits;
            }

            var claimed = await this.ClaimQueuedLeasesOnConnectionAsync(
                connScope.Connection,
                pool,
                pending,
                alloc,
                maxTotal - all.Count,
                cancellationToken);
            all.AddRange(claimed);
        }

        return all;
    }

    private RecoveredStep ReadClaimedStepRow(
        NpgsqlDataReader reader,
        bool recovered)
    {
        var row = PgRowReader.Over(reader);
        string tenant = row.String(0);
        string workflowName = row.String(1);
        int workflowVersion = row.Int32(2);
        string scope = row.String(3);
        Guid workId = row.Guid(4);
        Guid invocationId = row.Guid(5);
        DateTimeOffset takenAt = row.DateTimeOffset(6);
        this.ObserveDatabaseTime(takenAt);
        Guid leaseId = row.Guid(7);
        DateTimeOffset expiresAt = row.DateTimeOffset(8);
        int attempt = row.Int32(9);
        string deploymentId = row.String(10);
        string graphDigest = row.String(11);
        long generation = row.Int64(12);
        int revision = row.Int32(13);
        string? currentNode = row.StringOrNull(14);
        string? effectScope = row.StringOrNull(15);
        string state = row.String(16);
        string loops = row.String(17);
        string? staged = row.StringOrNull(18);
        string? runOrigin = row.StringOrNull(19);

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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, CancellationToken.None);
        using var columns = PooledUnnestBatch.Open();
        await using var cmd = new NpgsqlCommand(ReleaseSlotCallSql, connScope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Single<string>(NpgsqlDbType.Text, columns, tenant)
            .Single<Guid>(NpgsqlDbType.Uuid, columns, workId)
            .Single<Guid>(NpgsqlDbType.Uuid, columns, leaseId)
            .Bool(false);
        await using var call = await this.EnterFenceAsync(CancellationToken.None);
        return await call.ScalarFunctionAsync(cmd, CancellationToken.None) is int released && released > 0;
    }

    private const string RotateStepLeasesBatchCallSql =
        "SELECT o_ord, o_rotated, o_lease_expires_at FROM bifrost_server.rotate_step_leases_batch_v1($1, $2, $3, $4, $5, $6, $7, $8, $9)";

    /// <summary>Gets the optional group-commit lane owned by the host for coalesced retry lease rotations.</summary>
    protected virtual GroupCommitLane<RetryLeaseRotationRequest, AllocationLease?>? RetryRotationLane => null;

    /// <summary>Gets the number of coalesced retry-rotation SQL batches executed by this kernel.</summary>
    internal long RetryRotationBatchCount => this.RetryRotationLane?.BatchCount ?? 0;

    /// <summary>Gets the total number of retry rotations submitted to this kernel's group-commit lane.</summary>
    internal long RetryRotationSubmittedCount => this.RetryRotationLane?.SubmittedCount ?? 0;

    /// <summary>Creates a host-owned <see cref="GroupCommitLane{TIn, TOut}"/> bound to this kernel's batched retry rotation SQL.</summary>
    internal GroupCommitLane<RetryLeaseRotationRequest, AllocationLease?> CreateRetryRotationLane() =>
        new(
            this.ExecuteRetryRotationBatchAsync,
            maxBatchSize: 64,
            maxConcurrency: 2,
            minLinger: TimeSpan.FromMilliseconds(1),
            maxLinger: TimeSpan.FromMilliseconds(1));

    internal ValueTask<AllocationLease?> TryRotateKernelLeaseForRetryAsync(
        AllocatedWorkGrant grant,
        AllocationLease lease,
        Run run,
        CancellationToken cancellationToken)
    {
        var request = new RetryLeaseRotationRequest(
            grant.Tenant,
            run.WorkflowName,
            run.WorkflowVersion,
            run.Scope,
            grant.WorkId,
            lease.LeaseId,
            Guid.CreateVersion7(),
            this.StepLeaseDuration,
            lease.Payload);
        return this.RetryRotationLane is { } lane
            ? lane.EnqueueAsync(request, cancellationToken)
            : this.ExecuteSingleRetryRotationAsync(request, cancellationToken);
    }

    private async ValueTask<AllocationLease?> ExecuteSingleRetryRotationAsync(
        RetryLeaseRotationRequest request,
        CancellationToken cancellationToken)
    {
        using var inputLease = PooledArrayLease<RetryLeaseRotationRequest>.Rent(1);
        using var outputLease = PooledArrayLease<AllocationLease?>.Rent(1);
        inputLease.Span[0] = request;
        outputLease.Span[0] = null;
        await this.ExecuteRetryRotationBatchAsync(inputLease.Memory[..1], outputLease.Memory[..1], cancellationToken);
        return outputLease.Span[0];
    }

    private async ValueTask ExecuteRetryRotationBatchAsync(
        ReadOnlyMemory<RetryLeaseRotationRequest> inputs,
        Memory<AllocationLease?> outputs,
        CancellationToken cancellationToken)
    {
        int count = inputs.Length;
        using var ords = PooledUnnestColumn<int>.Rent(count);
        using var tenants = PooledUnnestColumn<string>.Rent(count);
        using var wfNames = PooledUnnestColumn<string>.Rent(count);
        using var wfVers = PooledUnnestColumn<int>.Rent(count);
        using var scopes = PooledUnnestColumn<string>.Rent(count);
        using var workIds = PooledUnnestColumn<Guid>.Rent(count);
        using var curLeases = PooledUnnestColumn<Guid>.Rent(count);
        using var nextLeases = PooledUnnestColumn<Guid>.Rent(count);
        using var durations = PooledUnnestColumn<TimeSpan>.Rent(count);

        PopulateRetryRotationArrays(
            inputs.Span,
            ords.Span,
            tenants.Span,
            wfNames.Span,
            wfVers.Span,
            scopes.Span,
            workIds.Span,
            curLeases.Span,
            nextLeases.Span,
            durations.Span);

        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(RotateStepLeasesBatchCallSql, connScope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Array(NpgsqlDbType.Integer, ords)
            .Array(NpgsqlDbType.Text, tenants)
            .Array(NpgsqlDbType.Text, wfNames)
            .Array(NpgsqlDbType.Integer, wfVers)
            .Array(NpgsqlDbType.Text, scopes)
            .Array(NpgsqlDbType.Uuid, workIds)
            .Array(NpgsqlDbType.Uuid, curLeases)
            .Array(NpgsqlDbType.Uuid, nextLeases)
            .Array(NpgsqlDbType.Interval, durations);

        await using var call = await this.EnterFenceAsync(cancellationToken, tenants.Segment, scopes.Segment);
        await using var fenced = await call.ReadFunctionAsync(cmd, cancellationToken);
        await ReadRetryRotationResultsAsync(fenced.Reader, inputs, outputs, cancellationToken);
    }

    private static void PopulateRetryRotationArrays(
        ReadOnlySpan<RetryLeaseRotationRequest> items,
        Span<int> ords,
        Span<string> tenants,
        Span<string> wfNames,
        Span<int> wfVers,
        Span<string> scopes,
        Span<Guid> workIds,
        Span<Guid> curLeases,
        Span<Guid> nextLeases,
        Span<TimeSpan> durations)
    {
        for (int i = 0; i < items.Length; i++)
        {
            var item = items[i];
            ords[i] = i;
            tenants[i] = item.Tenant;
            wfNames[i] = item.WorkflowName;
            wfVers[i] = item.WorkflowVersion;
            scopes[i] = item.Scope;
            workIds[i] = item.WorkId;
            curLeases[i] = item.CurrentLeaseId;
            nextLeases[i] = item.NextLeaseId;
            durations[i] = item.LeaseDuration;
        }
    }

    private static async ValueTask ReadRetryRotationResultsAsync(
        NpgsqlDataReader reader,
        ReadOnlyMemory<RetryLeaseRotationRequest> inputs,
        Memory<AllocationLease?> outputs,
        CancellationToken cancellationToken)
    {
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(reader);
            int ord = row.Int32(0);
            if (!row.Boolean(1) || row.IsNull(2))
            {
                outputs.Span[ord] = null;
                continue;
            }

            var item = inputs.Span[ord];
            DateTimeOffset expiresAt = row.DateTimeOffset(2);
            outputs.Span[ord] = new AllocationLease(item.WorkId, item.NextLeaseId, expiresAt, item.Payload);
        }
    }

    internal readonly record struct RetryLeaseRotationRequest(
        string Tenant,
        string WorkflowName,
        int WorkflowVersion,
        string Scope,
        Guid WorkId,
        Guid CurrentLeaseId,
        Guid NextLeaseId,
        TimeSpan LeaseDuration,
        string Payload);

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

    [Bifrost.Conventions.SingleRowStoreCommand]
    private async ValueTask<AllocationLease?> RotateKernelLeaseAsync(
        string statement,
        AllocatedWorkGrant grant,
        AllocationLease lease,
        Run run,
        CancellationToken cancellationToken)
    {
        Guid nextLeaseId = Guid.CreateVersion7();
        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(statement, connScope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(grant.Tenant)
            .Text(run.WorkflowName)
            .Int(run.WorkflowVersion)
            .Text(run.Scope)
            .Uuid(grant.WorkId)
            .Uuid(lease.LeaseId)
            .Uuid(nextLeaseId)
            .Interval(this.StepLeaseDuration);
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
        await using var lockCmd = new NpgsqlCommand(LockYieldedRunSql);
        PgParamBuilder.For(lockCmd.Parameters)
            .Text(grant.Tenant)
            .Text(run.WorkflowName)
            .Int(run.WorkflowVersion)
            .Text(run.Scope)
            .Uuid(grant.WorkId)
            .Uuid(lease.LeaseId);

        await using var writeCmd = new NpgsqlCommand(YieldKernelLeaseSql);
        PgParamBuilder.For(writeCmd.Parameters)
            .Text(grant.Tenant)
            .Text(run.WorkflowName)
            .Int(run.WorkflowVersion)
            .Text(run.Scope)
            .Uuid(grant.WorkId)
            .Uuid(lease.LeaseId)
            .TimestampTz(recheckAt);

        await using var call = await this.EnterFenceAsync(cancellationToken, grant.Tenant, run.Scope);
        return await this.LockThenWriteAsync(call, lockCmd, writeCmd, cancellationToken);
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
            _ = await DeadlineScope.ExecuteAsync(
                (kernel: this, grant, lease.LeaseId), TimeSpan.FromSeconds(2), CancellationToken.None,
                static (state, token) => state.kernel.TryReleaseUnusedLeaseAsync(state.grant, state.LeaseId, token));
        }
        catch (Exception error) when (error is NpgsqlException or TimeoutException or OperationCanceledException or InvalidOperationException)
        {
        }
    }

    private async ValueTask<bool> TryReleaseUnusedLeaseAsync(AllocatedWorkGrant grant, Guid leaseId, CancellationToken token)
    {
        await using var lockCmd = new NpgsqlCommand(LockUnusedRunSql);
        PgParamBuilder.For(lockCmd.Parameters)
            .Text(grant.Tenant)
            .Uuid(grant.WorkId)
            .Uuid(leaseId);

        await using var writeCmd = new NpgsqlCommand(ReleaseUnusedKernelLeaseSql);
        PgParamBuilder.For(writeCmd.Parameters)
            .Text(grant.Tenant)
            .Uuid(grant.WorkId)
            .Uuid(leaseId);

        await using var call = await this.EnterFenceAsync(token);
        return await this.LockThenWriteAsync(call, lockCmd, writeCmd, token);
    }

    /// <summary>
    /// Runs one lease write as a lock and an update in one fenced transaction. A lock that finds no current claim, and a
    /// write that changes no row, roll the transaction back.
    /// </summary>
    private async ValueTask<bool> LockThenWriteAsync(
        FencedCall call,
        NpgsqlCommand lockCommand,
        NpgsqlCommand writeCommand,
        CancellationToken cancellationToken)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        NpgsqlConnection conn = connScope.Connection;
        await using var tx = await conn.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken);
        lockCommand.Connection = conn;
        lockCommand.Transaction = tx;
        writeCommand.Connection = conn;
        writeCommand.Transaction = tx;

        await call.StageAsync(tx, cancellationToken);
        if (await call.ScalarInTransactionAsync(lockCommand, cancellationToken) is null ||
            await call.ScalarInTransactionAsync(writeCommand, cancellationToken) is null)
        {
            await tx.RollbackAsync(cancellationToken);
            await call.NoMutationAsync();
            return false;
        }

        await call.CommitAsync(tx, cancellationToken);
        return true;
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        await using var cmd = new PlannerPinnedCommand(ReadEarliestDueWakeSql, connScope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(pool)
            .Text(this.ServiceSchema);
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        await using var cmd = new PlannerPinnedCommand(ReadTimedHorizonSql, connScope.Connection);
        using var ownWorkCol = PooledUnnestColumn<Guid>.CopyFrom(ownWork);
        using var ownLeasesCol = PooledUnnestColumn<Guid>.CopyFrom(ownLeases);
        PgParamBuilder.For(cmd.Parameters)
            .Text(pool)
            .Text(this.ServiceSchema)
            .Array(NpgsqlDbType.Uuid, ownWorkCol)
            .Array(NpgsqlDbType.Uuid, ownLeasesCol);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return default;
        }

        var row = PgRowReader.Over(reader);
        return new TimedHorizon(row.DateTimeOffsetOrNull(0), row.DateTimeOffsetOrNull(1));
    }

    internal readonly record struct ParkRetryBackoffRequest(
        string Tenant,
        Guid WorkId,
        Guid InvocationId,
        Guid LeaseId,
        Run Run,
        int ExpectedRevision,
        string TargetPool,
        TimeSpan Delay);

    /// <summary>Gets the optional host-owned group-commit lane for coalesced retry backoff parks (<c>park_timed_wait_v1</c>).</summary>
    protected virtual GroupCommitLane<ParkRetryBackoffRequest, DateTimeOffset?>? RetryBackoffParkLane => null;

    /// <summary>Creates a host-owned <see cref="GroupCommitLane{TIn, TOut}"/> bound to <c>park_timed_wait_v1</c>.</summary>
    internal GroupCommitLane<ParkRetryBackoffRequest, DateTimeOffset?> CreateRetryBackoffParkLane() =>
        new(
            this.ExecuteParkRetryBackoffBatchAsync,
            maxBatchSize: 64,
            maxConcurrency: 2,
            minLinger: TimeSpan.Zero,
            maxLinger: TimeSpan.FromMicroseconds(500),
            lifetimeToken: this.LifetimeToken,
            isolateItemAsync: this.ExecuteSingleParkRetryBackoffAsync,
            isItemFault: static ex => ex is PostgresException { InvariantSeverity: "ERROR" } or BucketEpochFenceException);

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
        var request = new ParkRetryBackoffRequest(
            grant.Tenant,
            grant.WorkId,
            grant.InvocationId,
            lease.LeaseId,
            run,
            expectedRevision,
            targetPool,
            delay);
        DateTimeOffset? parkedAt = this.RetryBackoffParkLane is { } lane
            ? await lane.EnqueueAsync(request, cancellationToken)
            : await this.ExecuteSingleParkRetryBackoffAsync(request, cancellationToken);
        if (parkedAt is not { } instant)
        {
            return false;
        }

        this.RecordTimedWaitParked();
        this.OnTimedWaitScheduled(targetPool, delay < DateTimeOffset.MaxValue - instant ? instant + delay : DateTimeOffset.MaxValue);
        return true;
    }

    private async ValueTask<DateTimeOffset?> ExecuteSingleParkRetryBackoffAsync(
        ParkRetryBackoffRequest request,
        CancellationToken cancellationToken)
    {
        using var input = PooledArrayLease<ParkRetryBackoffRequest>.Rent(1);
        using var output = PooledArrayLease<DateTimeOffset?>.Rent(1);
        input.Span[0] = request;
        await this.ExecuteParkRetryBackoffBatchAsync(input.Memory[..1], output.Memory[..1], cancellationToken);
        return output.Span[0];
    }

    private async ValueTask ExecuteParkRetryBackoffBatchAsync(
        ReadOnlyMemory<ParkRetryBackoffRequest> inputs,
        Memory<DateTimeOffset?> outputs,
        CancellationToken cancellationToken)
    {
        outputs.Span.Clear();
        int count = inputs.Length;
        if (count == 0)
        {
            return;
        }

        using var columns = PooledUnnestBatch.Open();
        using var ords = columns.Rent<int>(count);
        using var pools = columns.Rent<string>(count);
        using var kinds = columns.Rent<short>(count);
        using var tenants = columns.Rent<string>(count);
        using var wfNames = columns.Rent<string>(count);
        using var wfVers = columns.Rent<int>(count);
        using var scopes = columns.Rent<string>(count);
        using var gens = columns.Rent<long>(count);
        using var revs = columns.Rent<int>(count);
        using var workIds = columns.Rent<Guid?>(count);
        using var leaseIds = columns.Rent<Guid?>(count);
        using var invIds = columns.Rent<Guid>(count);
        using var dueAts = columns.Rent<DateTimeOffset?>(count);
        using var nextNodes = columns.Rent<string>(count);
        using var effectScopes = columns.Rent<string>(count);
        using var states = columns.Rent<string>(count);
        using var loops = columns.Rent<string>(count);
        using var staged = columns.Rent<string>(count);
        using var delays = columns.Rent<TimeSpan>(count);
        PopulateParkRetryBackoffColumns(
            inputs.Span, ords.Span, pools.Span, kinds.Span, tenants.Span, wfNames.Span, wfVers.Span, scopes.Span,
            gens.Span, revs.Span, workIds.Span, leaseIds.Span, invIds.Span, dueAts.Span, nextNodes.Span,
            effectScopes.Span, states.Span, loops.Span, staged.Span, delays.Span);

        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(ParkTimedWaitCallSql, connScope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Array(NpgsqlDbType.Integer, ords)
            .Array(NpgsqlDbType.Text, pools)
            .Array(NpgsqlDbType.Smallint, kinds)
            .Array(NpgsqlDbType.Text, tenants)
            .Array(NpgsqlDbType.Text, wfNames)
            .Array(NpgsqlDbType.Integer, wfVers)
            .Array(NpgsqlDbType.Text, scopes)
            .Array(NpgsqlDbType.Bigint, gens)
            .Array(NpgsqlDbType.Integer, revs)
            .Array(NpgsqlDbType.Uuid, workIds)
            .Array(NpgsqlDbType.Uuid, leaseIds)
            .Array(NpgsqlDbType.Uuid, invIds)
            .Array(NpgsqlDbType.TimestampTz, dueAts)
            .Array(NpgsqlDbType.Text, nextNodes)
            .Array(NpgsqlDbType.Text, effectScopes)
            .Array(NpgsqlDbType.Text, states)
            .Array(NpgsqlDbType.Text, loops)
            .Array(NpgsqlDbType.Text, staged)
            .Bool(!this.PrefixGenerationScope)
            .Array(NpgsqlDbType.Interval, delays);

        await using var call = await this.EnterFenceAsync(cancellationToken, tenants.Segment, scopes.Segment);
        await using var fenced = await call.ReadFunctionAsync(cmd, cancellationToken);
        while (await fenced.Reader.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(fenced.Reader);
            int ord = row.Int32(0);
            DateTimeOffset parkedAt = row.DateTimeOffset(1);
            this.ObserveDatabaseTime(parkedAt);
            outputs.Span[ord] = parkedAt;
        }
    }

    private static void PopulateParkRetryBackoffColumns(
        ReadOnlySpan<ParkRetryBackoffRequest> items,
        Span<int> ords,
        Span<string> pools,
        Span<short> kinds,
        Span<string> tenants,
        Span<string> wfNames,
        Span<int> wfVers,
        Span<string> scopes,
        Span<long> gens,
        Span<int> revs,
        Span<Guid?> workIds,
        Span<Guid?> leaseIds,
        Span<Guid> invIds,
        Span<DateTimeOffset?> dueAts,
        Span<string> nextNodes,
        Span<string> effectScopes,
        Span<string> states,
        Span<string> loops,
        Span<string> staged,
        Span<TimeSpan> delays)
    {
        for (int i = 0; i < items.Length; i++)
        {
            var r = items[i];
            ords[i] = i;
            pools[i] = r.TargetPool;
            kinds[i] = QueueKindRetryBackoff;
            tenants[i] = r.Tenant;
            wfNames[i] = r.Run.WorkflowName;
            wfVers[i] = r.Run.WorkflowVersion;
            scopes[i] = r.Run.Scope;
            gens[i] = r.Run.Generation;
            revs[i] = r.ExpectedRevision;
            workIds[i] = r.WorkId;
            leaseIds[i] = r.LeaseId;
            invIds[i] = r.InvocationId;
            dueAts[i] = null;
            nextNodes[i] = string.Empty;
            effectScopes[i] = string.Empty;
            states[i] = "{}";
            loops[i] = "{}";
            staged[i] = string.Empty;
            delays[i] = r.Delay;
        }
    }

    /// <summary>The due wait cursors and trailing remaining pool horizon returned by <c>claim_due_waits_v2</c>.</summary>
    /// <param name="Items">The claimed due wait cursors.</param>
    /// <param name="Horizon">The remaining exact wake horizon for the pool.</param>
    internal readonly record struct DueWaitsPage(List<DueSleepCursor> Items, TimedHorizon Horizon);

    internal async Task<DueWaitsPage> ClaimDueWaitsWithHorizonAsync(
        string pool,
        int limit,
        Guid[] ownWork,
        Guid[] ownLeases,
        CancellationToken cancellationToken)
    {
        var items = new List<DueSleepCursor>();
        if (limit <= 0)
        {
            return new DueWaitsPage(items, default);
        }

        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(ClaimDueWaitsWithHorizonCallSql, connScope.Connection);
        using var ownWorkCol = PooledUnnestColumn<Guid>.CopyFrom(ownWork);
        using var ownLeasesCol = PooledUnnestColumn<Guid>.CopyFrom(ownLeases);
        PgParamBuilder.For(cmd.Parameters)
            .Text(pool)
            .Interval(this.StepLeaseDuration)
            .Int(limit)
            .Bool(!this.PrefixGenerationScope)
            .Text(this.ServiceSchema)
            .Array(NpgsqlDbType.Uuid, ownWorkCol)
            .Array(NpgsqlDbType.Uuid, ownLeasesCol);

        await using var call = await this.EnterFenceAsync(cancellationToken);
        await using var fenced = await call.ReadFunctionAsync(cmd, cancellationToken);
        var reader = fenced.Reader;
        TimedHorizon horizon = default;
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(reader);
            if (row.Boolean(0))
            {
                horizon = new TimedHorizon(row.DateTimeOffsetOrNull(17), row.DateTimeOffsetOrNull(18));
                continue;
            }

            items.Add(new DueSleepCursor(
                row.String(2),
                new Run(row.String(3), row.Int32(4), row.String(5), row.String(7), row.String(8), row.Int64(9)),
                row.Guid(6),
                row.Int32(10),
                row.String(11),
                row.StringOrNull(12),
                row.String(13),
                row.String(14),
                row.StringOrNull(15),
                row.StringOrNull(16),
                row.Int16(1)));
        }

        return new DueWaitsPage(items, horizon);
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

        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        NpgsqlConnection connection = connScope.Connection;
        long[] probe = await this.ProbeAndReclaimExpiredCarriersAsync(
            connection,
            pool,
            limits,
            leaseDuration,
            maxCount,
            taken,
            cancellationToken);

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

    private async ValueTask<long[]> ProbeAndReclaimExpiredCarriersAsync(
        NpgsqlConnection connection,
        string pool,
        AllocationLimits limits,
        TimeSpan leaseDuration,
        int maxCount,
        List<CarriedStep> taken,
        CancellationToken cancellationToken)
    {
        await using var call = await this.EnterFenceAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken);
        await call.StageAsync(transaction, cancellationToken);

        long[] probe;
        await using (var read = new NpgsqlCommand(CarrierIntakeProbeSql, connection, transaction))
        {
            PgParamBuilder.For(read.Parameters).Text(pool);
            probe = await call.ScalarInTransactionAsync(read, cancellationToken) as long[]
                ?? throw new InvalidOperationException("Carrier intake probe returned no result array.");
        }

        if (probe[1] == 1)
        {
            await this.ReclaimExpiredCarriersAsync(transaction, pool, limits, leaseDuration, maxCount, taken, cancellationToken);
            await call.CommitAsync(transaction, cancellationToken);
            return probe;
        }

        await transaction.RollbackAsync(cancellationToken);
        await call.NoMutationAsync();
        return probe;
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
            PgParamBuilder.For(probe.Parameters).Text(pool);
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
            (kernel: this, connection, transaction, limits),
            static (call, address, token) => call.kernel.AuthorizeCarriedWorkflowGrantAsync(
                call.connection, call.transaction, call.limits, address, token),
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

    private async ValueTask<WorkflowGrantAuthorization?> AuthorizeCarriedWorkflowGrantAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        AllocationLimits limits,
        DispatchAddress address,
        CancellationToken token)
    {
        await using var read = new NpgsqlCommand(KernelIntentPayloadSql, connection, transaction);
        PgParamBuilder.For(read.Parameters)
            .Text(address.Tenant)
            .Uuid(address.InvocationId);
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

    private readonly record struct ExpiredCarrierCandidate(
        DispatchAddress Address,
        Guid WorkId,
        DateTimeOffset AdmittedAt,
        bool Retry,
        string? FairnessKey);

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
        var candidates = new List<ExpiredCarrierCandidate>();
        while (taken.Count < maxCount)
        {
            int pageLimit = Math.Max(maxCount - taken.Count, 16);
            (int rowsRead, afterWorkId) = await ReadExpiredCarrierPageAsync(
                transaction,
                pool,
                pageLimit,
                afterWorkId,
                candidates,
                cancellationToken);

            await this.ClaimExpiredCarrierCandidatesAsync(
                transaction,
                pool,
                limits,
                leaseDuration,
                maxCount,
                candidates,
                taken,
                cancellationToken);

            if (rowsRead < pageLimit)
            {
                break;
            }
        }
    }

    private static async ValueTask<(int RowsRead, Guid? AfterWorkId)> ReadExpiredCarrierPageAsync(
        NpgsqlTransaction transaction,
        string pool,
        int pageLimit,
        Guid? afterWorkId,
        List<ExpiredCarrierCandidate> candidates,
        CancellationToken cancellationToken)
    {
        candidates.Clear();
        int rowsRead = 0;
        await using var read = new NpgsqlCommand(ExpiredKernelCarriersSql, transaction.Connection, transaction);
        PgParamBuilder.For(read.Parameters)
            .Text(pool)
            .Int(pageLimit)
            .Uuid(afterWorkId);
        await using var reader = await read.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rowsRead++;
            var row = PgRowReader.Over(reader);
            Guid candidateWorkId = row.Guid(4);
            afterWorkId = candidateWorkId;
            if (!CarrierIntent.TryReadKernelPayload(row.String(5), out _, out _, out _))
            {
                continue;
            }

            candidates.Add(new ExpiredCarrierCandidate(
                new DispatchAddress(row.String(0), row.String(1), row.Int64(2), row.Guid(3)),
                candidateWorkId,
                row.DateTimeOffset(6),
                row.Boolean(7),
                row.StringOrNull(8)));
        }

        return (rowsRead, afterWorkId);
    }

    private async ValueTask ClaimExpiredCarrierCandidatesAsync(
        NpgsqlTransaction transaction,
        string pool,
        AllocationLimits limits,
        TimeSpan leaseDuration,
        int maxCount,
        List<ExpiredCarrierCandidate> candidates,
        List<CarriedStep> taken,
        CancellationToken cancellationToken)
    {
        foreach (var candidate in candidates)
        {
            if (taken.Count >= maxCount)
            {
                break;
            }

            var carried = await this.TryReclaimSingleCarrierAsync(
                transaction,
                pool,
                limits,
                leaseDuration,
                candidate,
                cancellationToken);
            if (carried is not null)
            {
                taken.Add(carried);
            }
        }
    }

    private async ValueTask<CarriedStep?> TryReclaimSingleCarrierAsync(
        NpgsqlTransaction transaction,
        string pool,
        AllocationLimits limits,
        TimeSpan leaseDuration,
        ExpiredCarrierCandidate candidate,
        CancellationToken cancellationToken)
    {
        if (candidate.Retry &&
            !await PostgresAllocator.DueRetryHasPlaceAsync(
                transaction,
                pool,
                candidate.Address.Tenant,
                candidate.WorkId,
                candidate.FairnessKey,
                limits,
                cancellationToken))
        {
            return null;
        }

        var lease = await CarrierAllocator.ClaimAsync(
            transaction,
            candidate.Address.Tenant,
            candidate.WorkId,
            leaseDuration,
            cancellationToken);
        if (lease is null)
        {
            return null;
        }

        if (candidate.Retry)
        {
            await using var clear = new NpgsqlCommand(ClearCarrierRetryMarkSql, transaction.Connection, transaction);
            PgParamBuilder.For(clear.Parameters)
                .Text(candidate.Address.Tenant)
                .Uuid(candidate.WorkId)
                .Uuid(lease.LeaseId);
            await clear.ExecuteNonQueryAsync(cancellationToken);
        }

        return await this.ReadCarriedStepAsync(
            transaction,
            candidate.Address,
            candidate.WorkId,
            candidate.AdmittedAt,
            lease,
            recovered: true,
            cancellationToken);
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

        RecoveredStep? step = await ReadCarriedRunRowAsync(
            transaction,
            address,
            workflowName,
            workflowVersion,
            scope,
            workId,
            admittedAt,
            lease,
            recovered,
            cancellationToken);

        if (step is null)
        {
            await SupersedeCarrierAsync(transaction, address, workId, lease.LeaseId, cancellationToken);
            return null;
        }

        _ = CarrierIntent.TryReadKernelSelection(lease.Payload, out var selection);
        return new CarriedStep(step, new CarrierLeaseClaim(CarrierWorkId.From(workId), LeaseId.From(lease.LeaseId)), address, selection);
    }

    private static async ValueTask<RecoveredStep?> ReadCarriedRunRowAsync(
        NpgsqlTransaction transaction,
        DispatchAddress address,
        string workflowName,
        int workflowVersion,
        string scope,
        Guid workId,
        DateTimeOffset admittedAt,
        AllocationLease lease,
        bool recovered,
        CancellationToken cancellationToken)
    {
        await using var read = new NpgsqlCommand(CarriedRunSql, transaction.Connection, transaction);
        PgParamBuilder.For(read.Parameters)
            .Text(address.Tenant)
            .Text(workflowName)
            .Int(workflowVersion)
            .Text(scope)
            .BigInt(address.Generation)
            .Uuid(workId);
        await using var reader = await read.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        if (!row.Boolean(10))
        {
            return null;
        }

        int attempt = row.Int32(0);
        var grant = new AllocatedWorkGrant(address.Tenant, address.InvocationId, workId, admittedAt, lease)
        {
            RecoveredAttempt = recovered || attempt > 0 ? attempt : null,
            KernelLease = false,
        };
        return new RecoveredStep(
            grant,
            new Run(workflowName, workflowVersion, scope, row.String(1), row.String(2), address.Generation),
            attempt,
            row.Int32(3),
            row.StringOrNull(4),
            row.StringOrNull(5),
            row.String(6),
            row.String(7),
            row.StringOrNull(8),
            row.StringOrNull(9));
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
        if (await ReadSupervisedIntentRowAsync(connection, transaction, address, workId, cancellationToken) is not { } intentRow)
        {
            return null;
        }

        if (!CarrierIntent.TryReadKernelPayload(intentRow.Payload, out string workflowName, out int workflowVersion, out string scope) ||
            !CarrierIntent.TryReadKernelSelection(intentRow.Payload, out var selection))
        {
            return null;
        }

        await using var read = new NpgsqlCommand(lockRun ? CarriedRunSql + "\nFOR KEY SHARE OF wr" : CarriedRunSql, connection, transaction);
        PgParamBuilder.For(read.Parameters)
            .Text(address.Tenant)
            .Text(workflowName)
            .Int(workflowVersion)
            .Text(scope)
            .BigInt(address.Generation)
            .Uuid(workId);
        await using var run = await read.ExecuteReaderAsync(cancellationToken);
        if (!await run.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(run);
        if (!row.Boolean(10))
        {
            return null;
        }

        int attempt = row.Int32(0);
        var grant = new AllocatedWorkGrant(address.Tenant, address.InvocationId, workId, intentRow.AdmittedAt)
        {
            RecoveredAttempt = attempt > 0 ? attempt : null,
            KernelLease = false,
        };
        var step = new RecoveredStep(
            grant,
            new Run(workflowName, workflowVersion, scope, row.String(1), row.String(2), address.Generation),
            attempt,
            row.Int32(3),
            row.StringOrNull(4),
            row.StringOrNull(5),
            row.String(6),
            row.String(7),
            row.StringOrNull(8),
            row.StringOrNull(9));
        return new SupervisedCarrier(step, selection, intentRow.AdmittedAt);
    }

    private static async ValueTask<(string? Payload, DateTimeOffset AdmittedAt)?> ReadSupervisedIntentRowAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        DispatchAddress address,
        Guid workId,
        CancellationToken cancellationToken)
    {
        await using var intent = new NpgsqlCommand(SupervisedIntentSql, connection, transaction);
        PgParamBuilder.For(intent.Parameters)
            .Text(address.Tenant)
            .Uuid(address.InvocationId)
            .Text(address.Scope)
            .BigInt(address.Generation)
            .Uuid(workId);
        await using var reader = await intent.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        if (row.DateTimeOffsetOrNull(1) is not { } admittedAt)
        {
            return null;
        }

        return (row.StringOrNull(0), admittedAt);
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
        PgParamBuilder.For(read.Parameters)
            .Text(tenant)
            .Text(workflowName)
            .Int(workflowVersion)
            .Text(scope);
        await using var reader = await read.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        return (row.String(0), row.String(1));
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
        PgParamBuilder.For(read.Parameters)
            .Text(address.Tenant)
            .Uuid(address.InvocationId);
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(RotateCarrierCallSql, connScope.Connection);
        AddCarrierClaim(cmd, expected);
        PgParamBuilder.For(cmd.Parameters)
            .Uuid(nextLeaseId)
            .Interval(this.StepLeaseDuration);
        await using var call = await this.EnterFenceAsync(cancellationToken, expected.Address.Tenant, expected.Run.Scope);
        await using var fenced = await call.ReadFunctionAsync(cmd, cancellationToken);
        if (!await fenced.Reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(fenced.Reader);
        if (row.Int32(0) != 1)
        {
            return null;
        }

        DateTimeOffset expiresAt = row.DateTimeOffset(1);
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(ParkCarrierCallSql, connScope.Connection);
        AddCarrierClaim(cmd, expected);
        PgParamBuilder.For(cmd.Parameters).Interval(delay);
        await using var call = await this.EnterFenceAsync(cancellationToken, expected.Address.Tenant, expected.Run.Scope);
        await using var fenced = await call.ReadFunctionAsync(cmd, cancellationToken);
        if (!await fenced.Reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(fenced.Reader);
        if (row.Int32(0) != 1)
        {
            return null;
        }

        this.ObserveDatabaseTime(row.DateTimeOffset(1));
        return row.DateTimeOffset(2);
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(YieldCarrierCallSql, connScope.Connection);
        AddCarrierClaim(cmd, expected);
        PgParamBuilder.For(cmd.Parameters)
            .Interval(recheckAfter < TimeSpan.Zero ? TimeSpan.Zero : recheckAfter);
        await using var call = await this.EnterFenceAsync(cancellationToken, expected.Address.Tenant, expected.Run.Scope);
        await using var fenced = await call.ReadFunctionAsync(cmd, cancellationToken);
        if (!await fenced.Reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(fenced.Reader);
        return row.Int32(0) == 1 ? row.DateTimeOffset(1) : null;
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

        using var tenants = PooledUnnestColumn<string>.Rent(carriers.Count);
        using var works = PooledUnnestColumn<Guid>.Rent(carriers.Count);
        using var generations = PooledUnnestColumn<long>.Rent(carriers.Count);
        using var leases = PooledUnnestColumn<Guid>.Rent(carriers.Count);
        for (int i = 0; i < carriers.Count; i++)
        {
            tenants[i] = carriers[i].Address.Tenant;
            works[i] = carriers[i].Claim.Work.Value;
            generations[i] = carriers[i].Address.Generation;
            leases[i] = carriers[i].Claim.Lease.Value;
        }

        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, CancellationToken.None);
        await using var cmd = new NpgsqlCommand(ReleaseCarriersCallSql, connScope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Array(NpgsqlDbType.Text, tenants)
            .Array(NpgsqlDbType.Uuid, works)
            .Array(NpgsqlDbType.Bigint, generations)
            .Array(NpgsqlDbType.Uuid, leases);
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand("SELECT bifrost_server.stamp_held_settlements_v1($1)", connScope.Connection);
        PgParamBuilder.For(cmd.Parameters).Int(limit);
        await using var call = await this.EnterFenceAsync(cancellationToken);
        return await call.ScalarFunctionAsync(cmd, cancellationToken) is int stamped ? stamped : 0;
    }

    private static void AddCarrierClaim(NpgsqlCommand cmd, CarrierStepClaim expected)
    {
        PgParamBuilder.For(cmd.Parameters)
            .Text(expected.Address.Tenant)
            .Text(expected.Run.WorkflowName)
            .Int(expected.Run.WorkflowVersion)
            .Text(expected.Run.Scope)
            .BigInt(expected.Address.Generation)
            .Int(expected.ExpectedRevision)
            .Uuid(expected.Claim.Work.Value)
            .Uuid(expected.Claim.Lease.Value);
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

        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        NpgsqlConnection connection = connScope.Connection;
        var intents = await ReadLapsedKernelIntentsAsync(connection, overdue, cancellationToken);

        foreach (var (address, pool, run) in intents)
        {
            LapsedCarrierRun? row = await ReadLapsedCarrierRunRowAsync(connection, address, run, cancellationToken);
            found.Add(new LapsedCarrier(address, pool, run, row));
        }

        return found;
    }

    private static async ValueTask<List<(DispatchAddress Address, string Pool, RunKey Run)>> ReadLapsedKernelIntentsAsync(
        NpgsqlConnection connection,
        IReadOnlyList<DispatchAddress> overdue,
        CancellationToken cancellationToken)
    {
        var intents = new List<(DispatchAddress Address, string Pool, RunKey Run)>();
        using var tenants = PooledUnnestColumn<string>.Rent(overdue.Count);
        using var invocations = PooledUnnestColumn<Guid>.Rent(overdue.Count);
        for (int i = 0; i < overdue.Count; i++)
        {
            tenants[i] = overdue[i].Tenant;
            invocations[i] = overdue[i].InvocationId;
        }

        await using var read = new NpgsqlCommand(LapsedKernelIntentsSql, connection);
        PgParamBuilder.For(read.Parameters)
            .Array(NpgsqlDbType.Text, tenants)
            .Array(NpgsqlDbType.Uuid, invocations);
        await using var reader = await read.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(reader);
            if (!CarrierIntent.TryReadKernelPayload(row.String(5), out string name, out int version, out string scope))
            {
                continue;
            }

            string tenant = row.String(0);
            intents.Add((
                new DispatchAddress(tenant, row.String(3), row.Int64(4), row.Guid(1)),
                row.String(2),
                RunKey.From(tenant, name, version, scope)));
        }

        return intents;
    }

    private static async ValueTask<LapsedCarrierRun?> ReadLapsedCarrierRunRowAsync(
        NpgsqlConnection connection,
        DispatchAddress address,
        RunKey run,
        CancellationToken cancellationToken)
    {
        await using var read = new NpgsqlCommand(LapsedCarrierRunSql, connection);
        PgParamBuilder.For(read.Parameters)
            .Text(run.Tenant)
            .Text(run.WorkflowName)
            .Int(run.WorkflowVersion)
            .Text(run.Scope)
            .BigInt(address.Generation);
        await using var reader = await read.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        return new LapsedCarrierRun(
            row.String(0),
            row.String(1),
            row.String(2),
            row.StringOrNull(3),
            row.StringOrNull(4),
            row.StringOrNull(5),
            row.StringOrNull(6),
            row.DateTimeOffset(7),
            row.String(8),
            row.String(9),
            row.Int64(10),
            row.Int32(11),
            row.Boolean(12));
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
        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(RetireLapsedCarrierSql, connScope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(lapsed.Address.Tenant)
            .Uuid(lapsed.Address.InvocationId)
            .Text(lapsed.Run.WorkflowName)
            .Int(lapsed.Run.WorkflowVersion)
            .Text(lapsed.Run.Scope)
            .BigInt(lapsed.Address.Generation);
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

        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(QueuedCarrierStartsSql, connScope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(pool)
            .Text(this.ServiceSchema)
            .Int(limit);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(reader);
            string tenant = row.String(0);
            string wfName = row.String(1);
            int wfVer = row.Int32(2);
            string scope = row.String(3);
            Guid invocationId = row.Guid(4);
            DateTimeOffset queuedAt = row.DateTimeOffset(5);
            string deploymentId = row.String(6);
            string graphDigest = row.String(7);
            long generation = row.Int64(8);
            int revision = row.Int32(9);
            string currentNode = row.String(10);
            string effectScope = row.String(11);
            string stateJson = row.String(12);
            string loopsJson = row.String(13);
            string? stagedJson = row.StringOrNull(14);
            string? originJson = row.StringOrNull(15);
            short queueKind = row.Int16(16);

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
        PgParamBuilder.For(cmd.Parameters)
            .Text(this.ServiceSchema)
            .Text(pool)
            .Text(tenant)
            .Text(run.WorkflowName)
            .Int(run.WorkflowVersion)
            .Text(run.Scope)
            .BigInt(run.Generation)
            .Int(expectedRevision)
            .Uuid(invocationId)
            .Jsonb(carrier.Json);
        AddRecoveryEpoch(cmd, null);
        return await this.CallAsync(
            cmd,
            callerTransaction: null,
            ReadAdmitQueuedCarrierCodeAsync,
            cancellationToken,
            this.IsBucketFencingActive ? [this.BucketIdFor(tenant, run.Scope)] : null);
    }

    private static async ValueTask<short> ReadAdmitQueuedCarrierCodeAsync(NpgsqlDataReader reader, CancellationToken ct) =>
        await reader.ReadAsync(ct) ? PgRowReader.Over(reader).Int16(0) : (short)0;

    /// <summary>The claim fence checked by <c>bifrost_server.record_no_progress_fault_v1</c>.</summary>
    internal enum NoProgressClaimKind : short
    {
        /// <summary>A kernel step lease in <c>workflow_slot</c>.</summary>
        StepLease = 0,

        /// <summary>A due timer row in <c>workflow_queue</c> (kinds 2, 4 or 5).</summary>
        DueTimer = 1,

        /// <summary>A parent-wake run-ready row in <c>workflow_queue</c> (kind 6).</summary>
        ParentWake = 2,

        /// <summary>A carrier lease in <c>bifrost_allocation.intent</c>.</summary>
        CarrierLease = 3,
    }

    /// <summary>Result of recording one non-database host fault against a run revision.</summary>
    /// <param name="Applied">True when the run and active claim fence matched and the counter updated.</param>
    /// <param name="MovedToReview">True when the fault reached the limit and moved the run to <c>ReviewRequired</c>.</param>
    /// <param name="FaultCount">The updated consecutive no-progress fault count for the revision.</param>
    internal readonly record struct NoProgressFaultOutcome(bool Applied, bool MovedToReview, int FaultCount);

    private const string RecordNoProgressFaultCallSql =
        "SELECT applied, moved_to_review, fault_count FROM bifrost_server.record_no_progress_fault_v1($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)";

    /// <summary>
    /// Atomically increments the stored turns-without-progress counter for a run revision under its active
    /// claim fence, moving the run to <c>ReviewRequired</c> with evidence once <paramref name="faultLimit"/> is reached (#708, U-12).
    /// </summary>
    internal async ValueTask<NoProgressFaultOutcome> RecordNoProgressFaultAsync(
        string tenant,
        Run run,
        int expectedRevision,
        NoProgressClaimKind claimKind,
        Guid? workId,
        Guid? leaseId,
        short? queueKind,
        string errorText,
        string? nodeKey,
        string? inputId,
        int faultLimit,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(RecordNoProgressFaultCallSql);
        PgParamBuilder.For(cmd.Parameters)
            .Text(this.ServiceSchema)
            .Text(tenant)
            .Text(run.WorkflowName)
            .Int(run.WorkflowVersion)
            .Text(run.Scope)
            .BigInt(run.Generation)
            .Int(expectedRevision)
            .SmallInt((short)claimKind)
            .Uuid(workId)
            .Uuid(leaseId)
            .SmallInt(queueKind)
            .Text(errorText)
            .Text(nodeKey)
            .Text(inputId)
            .Int(faultLimit);
        return await this.CallAsync(
            cmd,
            callerTransaction: null,
            ReadNoProgressFaultOutcomeAsync,
            cancellationToken,
            this.IsBucketFencingActive ? [this.BucketIdFor(tenant, run.Scope)] : null);
    }

    private static async ValueTask<NoProgressFaultOutcome> ReadNoProgressFaultOutcomeAsync(NpgsqlDataReader reader, CancellationToken ct)
    {
        if (!await reader.ReadAsync(ct))
        {
            return default;
        }

        var row = PgRowReader.Over(reader);
        return new NoProgressFaultOutcome(row.Boolean(0), row.Boolean(1), row.Int32(2));
    }
}
