// =============================================================================
// <copyright file="ServerWorkflowRuntime.GroupCommit.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Data;
using System.Diagnostics;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Server;

/// <summary>
/// Set-based <c>UNNEST</c> leader-follower group-commit batchers and <c>W3</c> fused outcome-to-continuation
/// slot handoff for <see cref="ServerWorkflowRuntime"/>.
/// </summary>
public sealed partial class ServerWorkflowRuntime
{
    private const int MaxGroupCommitBatchSize = 128;

    private readonly ConcurrentDictionary<(string Tenant, string Scope), byte> ensuredGenerationScopes = new(concurrencyLevel: 64, capacity: 64);
    private readonly ConcurrentDictionary<(string Tenant, string WorkflowName, int WorkflowVersion, string Scope), byte> knownStartedRuns = new(concurrencyLevel: 64, capacity: 32_768);
    private int knownStartedRunCount;

    private readonly Lock jobAdmissionGate = new();
    private readonly Queue<PendingJobAdmission> jobAdmissionQueue = new();
    private bool jobAdmissionActive;
    private long jobWindowStartTicks;
    private int jobWindowCount;
    private int previousJobWindowCount;

    private int directSessionWarmed;

    private string SharedStandaloneJobScope => $"jobs:{this.options.DefaultPool}";

    private async ValueTask EnsureScopeCachedAsync(string tenant, string scope, CancellationToken cancellationToken)
    {
        if (!this.ensuredGenerationScopes.ContainsKey((tenant, scope)))
        {
            await this.EnsureGenerationScopesAsync(tenant, [scope], cancellationToken);
            this.ensuredGenerationScopes.TryAdd((tenant, scope), 1);
        }

        if (this.directClaimSession is not null && Interlocked.Exchange(ref this.directSessionWarmed, 1) == 0)
        {
            await this.directClaimSession.WarmAsync(cancellationToken);
        }
    }

    private static readonly bool[] SingleDeferredMask = [true];

    private async Task<(IntentStatus Status, Action? DeferredDispatch)> EnqueueStandaloneJobAdmissionAsync(
        string tenant,
        string scope,
        AllocationRequest allocation,
        byte[] payloadUtf8,
        bool deferLocalWorkerDispatch,
        CancellationToken cancellationToken)
    {
        long nowTicks = Stopwatch.GetTimestamp();
        PendingJobAdmission? followerEntry = null;
        bool leader = false;
        bool sparseDirect = false;
        lock (this.jobAdmissionGate)
        {
            var elapsedWindow = this.jobWindowStartTicks == 0
                ? TimeSpan.MaxValue
                : Stopwatch.GetElapsedTime(this.jobWindowStartTicks, nowTicks);
            if (elapsedWindow > TimeSpan.FromMilliseconds(50))
            {
                this.previousJobWindowCount = 0;
                this.jobWindowStartTicks = nowTicks;
                this.jobWindowCount = 1;
            }
            else if (elapsedWindow > TimeSpan.FromMilliseconds(25))
            {
                this.previousJobWindowCount = this.jobWindowCount;
                this.jobWindowStartTicks = nowTicks;
                this.jobWindowCount = 1;
            }
            else
            {
                this.jobWindowCount++;
            }

            if ((this.previousJobWindowCount + this.jobWindowCount) <= 6 &&
                !this.jobAdmissionActive &&
                this.jobAdmissionQueue.Count == 0 &&
                this.directClaimSession is not null &&
                this.allocationLimits.FirstInFirstOut &&
                string.IsNullOrEmpty(allocation.FairnessKey) &&
                allocation.FirstGrantAfter is null)
            {
                sparseDirect = true;
            }
            else if (!this.jobAdmissionActive)
            {
                this.jobAdmissionActive = true;
                leader = true;
            }
            else
            {
                var followerTcs = new TaskCompletionSource<(IntentStatus Status, Action? DeferredDispatch)>(TaskCreationOptions.RunContinuationsAsynchronously);
                followerEntry = new PendingJobAdmission(tenant, scope, allocation, deferLocalWorkerDispatch, followerTcs);
                this.jobAdmissionQueue.Enqueue(followerEntry);
            }
        }

        if (sparseDirect)
        {
            if (!this.ensuredGenerationScopes.ContainsKey((tenant, scope)) || Volatile.Read(ref this.directSessionWarmed) == 0)
            {
                await this.EnsureScopeCachedAsync(tenant, scope, cancellationToken);
            }

            if (this.dispatcher.TryReserveSingleDirectSlot(out var runToken))
            {
                bool handedOff = false;
                try
                {
                    var workId = Guid.CreateVersion7();
                    var leaseId = Guid.CreateVersion7();
                    byte[] fp = SHA256.HashData(payloadUtf8);
                    DateTimeOffset? admittedAt = await this.directClaimSession!.TryClaimSingleFifoAsync(
                        this.options.DefaultPool,
                        allocation,
                        fp,
                        workId,
                        leaseId,
                        this.pendingLimits,
                        this.allocationLimits.Pool,
                        this.options.StepLeaseDuration,
                        cancellationToken);
                    if (admittedAt is { } admitted)
                    {
                        var lease = new AllocationLease(
                            workId,
                            leaseId,
                            admitted + this.options.StepLeaseDuration,
                            allocation.Payload);
                        var grant = new AllocatedWorkGrant(
                            allocation.Tenant,
                            allocation.InvocationId,
                            workId,
                            admitted,
                            lease);
                        if (deferLocalWorkerDispatch)
                        {
                            var capturedToken = runToken!;
                            handedOff = true;
                            return (IntentStatus.Recorded, () =>
                            {
                                if (!this.dispatcher.TryDispatchReservedDirectGrant(capturedToken, grant))
                                {
                                    this.dispatcher.ReleaseReservedDirectSlot(capturedToken);
                                }
                            });
                        }

                        if (this.dispatcher.TryDispatchReservedDirectGrant(runToken!, grant))
                        {
                            handedOff = true;
                            return (IntentStatus.Recorded, null);
                        }
                    }
                }
                finally
                {
                    if (!handedOff)
                    {
                        this.dispatcher.ReleaseReservedDirectSlot(runToken!);
                    }
                }
            }

            if (await this.IsIdempotentStandaloneJobReplayAsync(
                tenant, scope, allocation.InvocationId, allocation.OperationKey,
                SHA256.HashData(payloadUtf8), allocation.FairnessKey, cancellationToken))
            {
                return (IntentStatus.Duplicate, null);
            }

            var (_, sparseOutcomes, sparseDeferred) = await this.dispatcher.StartAndClaimWithDeferredOutcomesAsync(
                [allocation],
                this.pendingLimits,
                deferLocalWorkerDispatch ? SingleDeferredMask : null,
                cancellationToken);
            return (
                sparseOutcomes.Count > 0 ? sparseOutcomes[0] : IntentStatus.Recorded,
                sparseDeferred is { Length: > 0 } ? sparseDeferred[0] : null);
        }

        if (!leader)
        {
            try
            {
                return await followerEntry!.Tcs.Task.WaitAsync(cancellationToken);
            }
            catch (OperationCanceledException)
            {
                int prior = Interlocked.CompareExchange(
                    ref followerEntry!.DeliveryState,
                    PendingJobAdmission.AbandonedByFollower,
                    PendingJobAdmission.Waiting);
                if (prior == PendingJobAdmission.CompletedByLeader)
                {
                    Volatile.Read(ref followerEntry.CommittedDeferredDispatch)?.Invoke();
                }

                throw;
            }
        }

        try
        {
            if (!this.ensuredGenerationScopes.ContainsKey((tenant, scope)) || Volatile.Read(ref this.directSessionWarmed) == 0)
            {
                await this.EnsureScopeCachedAsync(tenant, scope, cancellationToken);
            }

            List<PendingJobAdmission>? followers = null;
            lock (this.jobAdmissionGate)
            {
                while ((followers?.Count ?? 0) < MaxGroupCommitBatchSize - 1 &&
                       this.jobAdmissionQueue.TryDequeue(out var next))
                {
                    (followers ??= new List<PendingJobAdmission>(32)).Add(next);
                }
            }

            if ((followers?.Count ?? 0) < 15)
            {
                await Task.Yield();
                lock (this.jobAdmissionGate)
                {
                    while ((followers?.Count ?? 0) < MaxGroupCommitBatchSize - 1 &&
                           this.jobAdmissionQueue.TryDequeue(out var next))
                    {
                        (followers ??= new List<PendingJobAdmission>(32)).Add(next);
                    }
                }
            }

            if (followers is null)
            {
                var (_, singleOutcomes, singleDeferred) = await this.dispatcher.StartAndClaimWithDeferredOutcomesAsync(
                    [allocation],
                    this.pendingLimits,
                    deferLocalWorkerDispatch ? SingleDeferredMask : null,
                    cancellationToken);
                return (
                    singleOutcomes.Count > 0 ? singleOutcomes[0] : IntentStatus.Recorded,
                    singleDeferred is { Length: > 0 } ? singleDeferred[0] : null);
            }
            else
            {
                int batchLen = 1 + followers.Count;
                var allocations = new AllocationRequest[batchLen];
                allocations[0] = allocation;
                bool[]? deferMask = null;
                if (deferLocalWorkerDispatch)
                {
                    deferMask = new bool[batchLen];
                    deferMask[0] = true;
                }

                try
                {
                    for (int i = 0; i < followers.Count; i++)
                    {
                        var entry = followers[i];
                        if (!this.ensuredGenerationScopes.ContainsKey((entry.Tenant, entry.Scope)))
                        {
                            await this.EnsureScopeCachedAsync(entry.Tenant, entry.Scope, CancellationToken.None);
                        }

                        allocations[1 + i] = entry.Allocation;
                        if (entry.DeferLocalWorkerDispatch)
                        {
                            deferMask ??= new bool[batchLen];
                            deferMask[1 + i] = true;
                        }
                    }

                    var (_, groupOutcomes, groupDeferred) = await this.dispatcher.StartAndClaimWithDeferredOutcomesAsync(
                        allocations,
                        this.pendingLimits,
                        deferMask,
                        CancellationToken.None);
                    for (int i = 0; i < followers.Count; i++)
                    {
                        IntentStatus status = (1 + i) < groupOutcomes.Count ? groupOutcomes[1 + i] : IntentStatus.Recorded;
                        Action? followerDeferred = groupDeferred is not null && (1 + i) < groupDeferred.Length
                            ? groupDeferred[1 + i]
                            : null;
                        CompleteFollower(followers[i], status, followerDeferred);
                    }

                    return (
                        groupOutcomes.Count > 0 ? groupOutcomes[0] : IntentStatus.Recorded,
                        groupDeferred is { Length: > 0 } ? groupDeferred[0] : null);
                }
                catch (Exception error)
                {
                    for (int i = 0; i < followers.Count; i++)
                    {
                        FailFollower(followers[i], error);
                    }

                    throw;
                }
            }
        }
        finally
        {
            bool moreFollowers = false;
            lock (this.jobAdmissionGate)
            {
                if (this.jobAdmissionQueue.Count > 0)
                {
                    moreFollowers = true;
                }
                else
                {
                    this.jobAdmissionActive = false;
                }
            }

            if (moreFollowers)
            {
                _ = this.DrainJobAdmissionsAsync();
            }
        }
    }

    private async Task DrainJobAdmissionsAsync()
    {
        var batch = new List<PendingJobAdmission>(MaxGroupCommitBatchSize);
        while (true)
        {
            batch.Clear();
            lock (this.jobAdmissionGate)
            {
                while (batch.Count < MaxGroupCommitBatchSize && this.jobAdmissionQueue.TryDequeue(out var next))
                {
                    batch.Add(next);
                }

                if (batch.Count == 0)
                {
                    this.jobAdmissionActive = false;
                    return;
                }
            }

            if (batch.Count < 16)
            {
                await Task.Yield();
                lock (this.jobAdmissionGate)
                {
                    while (batch.Count < MaxGroupCommitBatchSize && this.jobAdmissionQueue.TryDequeue(out var next))
                    {
                        batch.Add(next);
                    }
                }
            }

            try
            {
                for (int i = 0; i < batch.Count; i++)
                {
                    var entry = batch[i];
                    if (!this.ensuredGenerationScopes.ContainsKey((entry.Tenant, entry.Scope)))
                    {
                        await this.EnsureScopeCachedAsync(entry.Tenant, entry.Scope, CancellationToken.None);
                    }
                }

                var allocations = new AllocationRequest[batch.Count];
                bool[]? deferMask = null;
                for (int i = 0; i < batch.Count; i++)
                {
                    allocations[i] = batch[i].Allocation;
                    if (batch[i].DeferLocalWorkerDispatch)
                    {
                        deferMask ??= new bool[batch.Count];
                        deferMask[i] = true;
                    }
                }

                var (_, outcomes, deferred) = await this.dispatcher.StartAndClaimWithDeferredOutcomesAsync(
                    allocations,
                    this.pendingLimits,
                    deferMask,
                    CancellationToken.None);
                for (int i = 0; i < batch.Count; i++)
                {
                    IntentStatus status = i < outcomes.Count ? outcomes[i] : IntentStatus.Recorded;
                    Action? deferredAction = deferred is not null && i < deferred.Length ? deferred[i] : null;
                    CompleteFollower(batch[i], status, deferredAction);
                }
            }
            catch (Exception error)
            {
                for (int i = 0; i < batch.Count; i++)
                {
                    FailFollower(batch[i], error);
                }
            }
        }
    }

    private static void CompleteFollower(PendingJobAdmission follower, IntentStatus status, Action? followerDeferred)
    {
        Volatile.Write(ref follower.CommittedDeferredDispatch, followerDeferred);
        follower.Tcs.TrySetResult((status, followerDeferred));
        if (Interlocked.CompareExchange(
                ref follower.DeliveryState,
                PendingJobAdmission.CompletedByLeader,
                PendingJobAdmission.Waiting) == PendingJobAdmission.AbandonedByFollower)
        {
            followerDeferred?.Invoke();
        }
    }

    private static void FailFollower(PendingJobAdmission follower, Exception error)
    {
        if (Interlocked.CompareExchange(
                ref follower.DeliveryState,
                PendingJobAdmission.CompletedByLeader,
                PendingJobAdmission.Waiting) == PendingJobAdmission.Waiting)
        {
            follower.Tcs.TrySetException(error);
        }
    }

    private sealed class PendingJobAdmission(
        string tenant,
        string scope,
        AllocationRequest allocation,
        bool deferLocalWorkerDispatch,
        TaskCompletionSource<(IntentStatus Status, Action? DeferredDispatch)> tcs)
    {
        public const int Waiting = 0;
        public const int CompletedByLeader = 1;
        public const int AbandonedByFollower = 2;

        public int DeliveryState;

        public Action? CommittedDeferredDispatch;

        public string Tenant { get; } = tenant;

        public string Scope { get; } = scope;

        public AllocationRequest Allocation { get; } = allocation;

        public bool DeferLocalWorkerDispatch { get; } = deferLocalWorkerDispatch;

        public TaskCompletionSource<(IntentStatus Status, Action? DeferredDispatch)> Tcs { get; } = tcs;
    }
}

internal sealed class ServerDirectClaimSession : IAsyncDisposable
{
    private const string TryClaimSingleFifoSql = """
        WITH pool_ok AS MATERIALIZED (
            SELECT p.pool
            FROM bifrost_allocation.pool AS p
            WHERE p.pool = $1::text
              AND p.workflow_capacity = $9::integer
              AND p.workflow_tenant_capacity = $10::integer
              AND COALESCE(p.virtual_policy, '') = 'fifo:1'
              AND p.relaxed_version = 0
              AND coalesce(p.fairness_pending, 0) = 0
              AND coalesce(p.fairness_concurrency, 0) = 0
              AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $1::text)
              AND bifrost_allocation.locked_open_work_count(p.pool, $11::integer) < $11::integer
            FOR NO KEY UPDATE OF p
        ),
        gen_ok AS MATERIALIZED (
            SELECT g.generation
            FROM bifrost_allocation.generation AS g
            WHERE g.tenant = $2::text AND g.scope = $3::text AND g.generation = $4::bigint
            FOR SHARE OF g
        ),
        timing AS MATERIALIZED (
            SELECT clock_timestamp() AS now
        )
        INSERT INTO bifrost_allocation.intent (
            tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload,
            deadline, work_id, admitted_at, lease_id, lease_expires_at, ever_leased, fast_claim, fast_lease_id)
        SELECT $2::text, $5::uuid, $3::text, $4::bigint, $1::text, $6::text, $7::bytea, $8::text,
               $12::timestamptz, $13::uuid, t.now, $14::uuid, t.now + $15::interval, TRUE, TRUE, $14::uuid
        FROM pool_ok
        CROSS JOIN gen_ok
        CROSS JOIN timing AS t
        WHERE t.now < $12::timestamptz
        ON CONFLICT DO NOTHING
        RETURNING admitted_at
        """;

    private const string CompleteSingleFifoSucceededSql = """
        /* complete_workflow_batch */
        WITH timing AS (SELECT clock_timestamp() AS now),
        upd AS MATERIALIZED (
            UPDATE bifrost_allocation.intent AS i
            SET external_recheck_at = NULL,
                outcome_kind = 1,
                revision = i.revision + 1,
                lease_id = NULL,
                lease_expires_at = NULL,
                completed_at = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN timing.now ELSE i.completed_at END,
                result_reference = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN NULLIF($4::text, '') ELSE i.result_reference END,
                outcome_reason = NULL
            FROM timing
            WHERE i.tenant = $1::text
              AND i.work_id = $2::uuid
              AND i.lease_id = $3::uuid
              AND i.outcome_kind IS NULL
              AND i.lease_expires_at > timing.now
              AND EXISTS (
                  SELECT 1
                  FROM bifrost_allocation.generation AS g
                  WHERE g.tenant = i.tenant
                    AND g.scope = i.scope
                    AND g.generation = i.generation)
            RETURNING i.tenant, i.work_id, i.revision, i.fast_claim, i.fast_lease_id, timing.now
        ),
        written AS (
            INSERT INTO bifrost_allocation.outcome
                (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
            SELECT tenant, work_id, revision, 1, NULLIF($4::text, ''), NULL, $3::uuid, now
            FROM upd
            WHERE NOT (fast_claim AND fast_lease_id IS NOT NULL AND revision = 1)
        )
        SELECT count(*)::int FROM upd
        """;

    private readonly ConcurrentBag<NpgsqlConnection> workflowBatchConnections = [];
    private int retainedBatchConnections;
    private int disposed;
    private readonly NpgsqlDataSource dataSource;
    private readonly ClaimLane[] claimLanes;
    private readonly CompleteLane[] completeLanes;
    private int claimCursor;
    private int completeCursor;

    public ServerDirectClaimSession(NpgsqlDataSource dataSource)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        this.dataSource = dataSource;
        int maxPoolSize = ResolveMaxPoolSize(dataSource);
        int retainedLanes = maxPoolSize < 16 ? 0 : Math.Clamp((maxPoolSize - 8) / 4, 1, 4);
        this.claimLanes = new ClaimLane[retainedLanes];
        this.completeLanes = new CompleteLane[retainedLanes];
        for (int i = 0; i < retainedLanes; i++)
        {
            this.claimLanes[i] = new ClaimLane(dataSource);
            this.completeLanes[i] = new CompleteLane(dataSource);
        }
    }

    public int RetainedLaneCount => this.claimLanes.Length;

    public async Task WarmAsync(CancellationToken cancellationToken)
    {
        for (int i = 0; i < this.claimLanes.Length; i++)
        {
            await this.claimLanes[i].WarmAsync(cancellationToken);
            await this.completeLanes[i].WarmAsync(cancellationToken);
        }
    }

    public ValueTask<DateTimeOffset?> TryClaimSingleFifoAsync(
        string pool,
        AllocationRequest request,
        byte[] fingerprint,
        Guid workId,
        Guid leaseId,
        WorkflowPendingLimits pendingLimits,
        int poolCap,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken)
    {
        int laneCount = this.claimLanes.Length;
        if (laneCount == 0)
        {
            return this.ExecuteEphemeralClaimAsync(
                pool,
                request,
                fingerprint,
                workId,
                leaseId,
                pendingLimits,
                poolCap,
                leaseDuration,
                cancellationToken);
        }

        uint start = (uint)Interlocked.Increment(ref this.claimCursor);
        for (uint offset = 0; offset < (uint)laneCount; offset++)
        {
            var lane = this.claimLanes[(int)((start + offset) % (uint)laneCount)];
            if (lane.TryEnter())
            {
                return lane.ExecuteEnteredAsync(
                    pool,
                    request,
                    fingerprint,
                    workId,
                    leaseId,
                    pendingLimits,
                    poolCap,
                    leaseDuration,
                    cancellationToken);
            }
        }

        return this.claimLanes[(int)(start % (uint)laneCount)].ExecuteQueuedAsync(
            pool,
            request,
            fingerprint,
            workId,
            leaseId,
            pendingLimits,
            poolCap,
            leaseDuration,
            cancellationToken);
    }

    public ValueTask<bool> TryCompleteSingleSucceededAsync(
        string tenant,
        Guid workId,
        Guid leaseId,
        string resultReference,
        CancellationToken cancellationToken)
    {
        int laneCount = this.completeLanes.Length;
        if (laneCount == 0)
        {
            return this.ExecuteEphemeralCompleteAsync(tenant, workId, leaseId, resultReference, cancellationToken);
        }

        uint start = (uint)Interlocked.Increment(ref this.completeCursor);
        for (uint offset = 0; offset < (uint)laneCount; offset++)
        {
            var lane = this.completeLanes[(int)((start + offset) % (uint)laneCount)];
            if (lane.TryEnter())
            {
                return lane.ExecuteEnteredAsync(tenant, workId, leaseId, resultReference, cancellationToken);
            }
        }

        return this.completeLanes[(int)(start % (uint)laneCount)].ExecuteQueuedAsync(
            tenant,
            workId,
            leaseId,
            resultReference,
            cancellationToken);
    }

    public async ValueTask<NpgsqlConnection> RentWorkflowBatchConnectionAsync()
    {
        if (this.claimLanes.Length == 0)
        {
            return await this.dataSource.OpenConnectionAsync(CancellationToken.None);
        }

        while (this.workflowBatchConnections.TryTake(out var cached))
        {
            Interlocked.Decrement(ref this.retainedBatchConnections);
            if (cached.State == ConnectionState.Open && Volatile.Read(ref this.disposed) == 0)
            {
                return cached;
            }

            await cached.DisposeAsync();
        }

        return await this.dataSource.OpenConnectionAsync(CancellationToken.None);
    }

    /// <summary>Reuse only idle connections up to the retained lane ceiling, and drain any late return that races disposal.</summary>
    public async ValueTask ReturnWorkflowBatchConnectionAsync(NpgsqlConnection connection, bool faulted)
    {
        int maxRetained = this.claimLanes.Length;
        if (maxRetained == 0 || faulted || connection.FullState != ConnectionState.Open || Volatile.Read(ref this.disposed) != 0)
        {
            await connection.DisposeAsync();
            return;
        }

        while (true)
        {
            int current = Volatile.Read(ref this.retainedBatchConnections);
            if (current >= maxRetained)
            {
                await connection.DisposeAsync();
                return;
            }

            if (Interlocked.CompareExchange(ref this.retainedBatchConnections, current + 1, current) == current)
            {
                break;
            }
        }

        this.workflowBatchConnections.Add(connection);
        Thread.MemoryBarrier();
        if (Volatile.Read(ref this.disposed) != 0)
        {
            while (this.workflowBatchConnections.TryTake(out var conn))
            {
                Interlocked.Decrement(ref this.retainedBatchConnections);
                await conn.DisposeAsync();
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        Interlocked.Exchange(ref this.disposed, 1);
        while (this.workflowBatchConnections.TryTake(out var conn))
        {
            Interlocked.Decrement(ref this.retainedBatchConnections);
            await conn.DisposeAsync();
        }

        for (int i = 0; i < this.claimLanes.Length; i++)
        {
            await this.claimLanes[i].DisposeAsync();
            await this.completeLanes[i].DisposeAsync();
        }
    }

    private static int ResolveMaxPoolSize(NpgsqlDataSource source)
    {
        try
        {
            var builder = new NpgsqlConnectionStringBuilder(source.ConnectionString);
            return builder.Pooling ? builder.MaxPoolSize : 0;
        }
        catch (ArgumentException)
        {
            return 100;
        }
    }

    private async ValueTask<DateTimeOffset?> ExecuteEphemeralClaimAsync(
        string pool,
        AllocationRequest request,
        byte[] fingerprint,
        Guid workId,
        Guid leaseId,
        WorkflowPendingLimits pendingLimits,
        int poolCap,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken)
    {
        try
        {
            await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
            await using var cmd = new NpgsqlCommand(TryClaimSingleFifoSql, conn);
            cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
            cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = request.Tenant });
            cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = request.Scope });
            cmd.Parameters.Add(new NpgsqlParameter<long> { NpgsqlDbType = NpgsqlDbType.Bigint, TypedValue = request.Generation });
            cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = request.InvocationId });
            cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = request.OperationKey });
            cmd.Parameters.Add(new NpgsqlParameter<byte[]> { NpgsqlDbType = NpgsqlDbType.Bytea, TypedValue = fingerprint });
            cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = request.Payload });
            cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = pendingLimits.Pool });
            cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = pendingLimits.PerTenant });
            cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = poolCap });
            cmd.Parameters.Add(new NpgsqlParameter<DateTime> { NpgsqlDbType = NpgsqlDbType.TimestampTz, TypedValue = DateTime.SpecifyKind(request.Deadline.UtcDateTime, DateTimeKind.Utc) });
            cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = workId });
            cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = leaseId });
            cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = leaseDuration });

            object? scalar = await cmd.ExecuteScalarAsync(cancellationToken);
            return scalar switch
            {
                DateTimeOffset dto => dto,
                DateTime dt => new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc)),
                _ => null,
            };
        }
        catch (NpgsqlException)
        {
            return null;
        }
    }

    private async ValueTask<bool> ExecuteEphemeralCompleteAsync(
        string tenant,
        Guid workId,
        Guid leaseId,
        string resultReference,
        CancellationToken cancellationToken)
    {
        try
        {
            await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
            await using var cmd = new NpgsqlCommand(CompleteSingleFifoSucceededSql, conn);
            cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = tenant });
            cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = workId });
            cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = leaseId });
            cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = resultReference });
            object? scalar = await cmd.ExecuteScalarAsync(cancellationToken);
            return scalar is int applied && applied == 1;
        }
        catch (NpgsqlException)
        {
            return false;
        }
    }

    private sealed class ClaimLane(NpgsqlDataSource laneDataSource) : IAsyncDisposable
    {
        private readonly SemaphoreSlim gate = new(1, 1);
        private NpgsqlConnection? connection;
        private NpgsqlCommand? command;
        private NpgsqlParameter<string>? poolParam;
        private NpgsqlParameter<string>? tenantParam;
        private NpgsqlParameter<string>? scopeParam;
        private NpgsqlParameter<long>? genParam;
        private NpgsqlParameter<Guid>? invParam;
        private NpgsqlParameter<string>? opKeyParam;
        private NpgsqlParameter<byte[]>? fpParam;
        private NpgsqlParameter<string>? payloadParam;
        private NpgsqlParameter<int>? wfCapParam;
        private NpgsqlParameter<int>? wfTenantCapParam;
        private NpgsqlParameter<int>? poolCapParam;
        private NpgsqlParameter<DateTime>? deadlineParam;
        private NpgsqlParameter<Guid>? workIdParam;
        private NpgsqlParameter<Guid>? leaseIdParam;
        private NpgsqlParameter<TimeSpan>? leaseDurParam;

        public bool TryEnter() => this.gate.Wait(0);

        public async Task WarmAsync(CancellationToken cancellationToken)
        {
            await this.gate.WaitAsync(cancellationToken);
            try
            {
                if (this.connection is null || this.connection.State != ConnectionState.Open || this.command is null)
                {
                    await this.ResetAsync(cancellationToken);
                }
            }
            finally
            {
                this.gate.Release();
            }
        }

        public async ValueTask<DateTimeOffset?> ExecuteQueuedAsync(
            string pool,
            AllocationRequest request,
            byte[] fingerprint,
            Guid workId,
            Guid leaseId,
            WorkflowPendingLimits pendingLimits,
            int poolCap,
            TimeSpan leaseDuration,
            CancellationToken cancellationToken)
        {
            await this.gate.WaitAsync(cancellationToken);
            return await this.ExecuteEnteredAsync(
                pool,
                request,
                fingerprint,
                workId,
                leaseId,
                pendingLimits,
                poolCap,
                leaseDuration,
                cancellationToken);
        }

        public async ValueTask<DateTimeOffset?> ExecuteEnteredAsync(
            string pool,
            AllocationRequest request,
            byte[] fingerprint,
            Guid workId,
            Guid leaseId,
            WorkflowPendingLimits pendingLimits,
            int poolCap,
            TimeSpan leaseDuration,
            CancellationToken cancellationToken)
        {
            try
            {
                if (this.connection is null || this.connection.State != ConnectionState.Open || this.command is null)
                {
                    await this.ResetAsync(cancellationToken);
                }

                this.poolParam!.TypedValue = pool;
                this.tenantParam!.TypedValue = request.Tenant;
                this.scopeParam!.TypedValue = request.Scope;
                this.genParam!.TypedValue = request.Generation;
                this.invParam!.TypedValue = request.InvocationId;
                this.opKeyParam!.TypedValue = request.OperationKey;
                this.fpParam!.TypedValue = fingerprint;
                this.payloadParam!.TypedValue = request.Payload;
                this.wfCapParam!.TypedValue = pendingLimits.Pool;
                this.wfTenantCapParam!.TypedValue = pendingLimits.PerTenant;
                this.poolCapParam!.TypedValue = poolCap;
                this.deadlineParam!.TypedValue = DateTime.SpecifyKind(request.Deadline.UtcDateTime, DateTimeKind.Utc);
                this.workIdParam!.TypedValue = workId;
                this.leaseIdParam!.TypedValue = leaseId;
                this.leaseDurParam!.TypedValue = leaseDuration;

                object? scalar = await this.command!.ExecuteScalarAsync(cancellationToken);
                return scalar switch
                {
                    DateTimeOffset dto => dto,
                    DateTime dt => new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc)),
                    _ => null,
                };
            }
            catch (NpgsqlException)
            {
                await this.CloseQuietlyAsync();
                return null;
            }
            finally
            {
                this.gate.Release();
            }
        }

        public async ValueTask DisposeAsync()
        {
            await this.gate.WaitAsync();
            try
            {
                await this.CloseQuietlyAsync();
            }
            finally
            {
                this.gate.Release();
                this.gate.Dispose();
            }
        }

        private async Task ResetAsync(CancellationToken cancellationToken)
        {
            await this.CloseQuietlyAsync();
            var conn = await laneDataSource.OpenConnectionAsync(cancellationToken);
            var cmd = new NpgsqlCommand(TryClaimSingleFifoSql, conn);
            this.poolParam = new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = string.Empty };
            this.tenantParam = new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = string.Empty };
            this.scopeParam = new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = string.Empty };
            this.genParam = new NpgsqlParameter<long> { NpgsqlDbType = NpgsqlDbType.Bigint, TypedValue = 1L };
            this.invParam = new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = Guid.Empty };
            this.opKeyParam = new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = string.Empty };
            this.fpParam = new NpgsqlParameter<byte[]> { NpgsqlDbType = NpgsqlDbType.Bytea, TypedValue = [] };
            this.payloadParam = new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = string.Empty };
            this.wfCapParam = new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 };
            this.wfTenantCapParam = new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 };
            this.poolCapParam = new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 };
            this.deadlineParam = new NpgsqlParameter<DateTime> { NpgsqlDbType = NpgsqlDbType.TimestampTz, TypedValue = DateTime.UtcNow };
            this.workIdParam = new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = Guid.Empty };
            this.leaseIdParam = new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = Guid.Empty };
            this.leaseDurParam = new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = TimeSpan.FromMinutes(1) };

            cmd.Parameters.Add(this.poolParam);
            cmd.Parameters.Add(this.tenantParam);
            cmd.Parameters.Add(this.scopeParam);
            cmd.Parameters.Add(this.genParam);
            cmd.Parameters.Add(this.invParam);
            cmd.Parameters.Add(this.opKeyParam);
            cmd.Parameters.Add(this.fpParam);
            cmd.Parameters.Add(this.payloadParam);
            cmd.Parameters.Add(this.wfCapParam);
            cmd.Parameters.Add(this.wfTenantCapParam);
            cmd.Parameters.Add(this.poolCapParam);
            cmd.Parameters.Add(this.deadlineParam);
            cmd.Parameters.Add(this.workIdParam);
            cmd.Parameters.Add(this.leaseIdParam);
            cmd.Parameters.Add(this.leaseDurParam);

            try
            {
                await cmd.PrepareAsync(cancellationToken);
            }
            catch (Exception)
            {
                await cmd.DisposeAsync();
                await conn.DisposeAsync();
                throw;
            }

            this.connection = conn;
            this.command = cmd;
        }

        private async Task CloseQuietlyAsync()
        {
            if (this.command is { } cmd)
            {
                this.command = null;
                await cmd.DisposeAsync();
            }

            if (this.connection is { } conn)
            {
                this.connection = null;
                await conn.DisposeAsync();
            }
        }
    }

    private sealed class CompleteLane(NpgsqlDataSource laneDataSource) : IAsyncDisposable
    {
        private readonly SemaphoreSlim gate = new(1, 1);
        private NpgsqlConnection? connection;
        private NpgsqlCommand? command;
        private NpgsqlParameter<string>? tenantParam;
        private NpgsqlParameter<Guid>? workIdParam;
        private NpgsqlParameter<Guid>? leaseIdParam;
        private NpgsqlParameter<string>? resultParam;

        public bool TryEnter() => this.gate.Wait(0);

        public async Task WarmAsync(CancellationToken cancellationToken)
        {
            await this.gate.WaitAsync(cancellationToken);
            try
            {
                if (this.connection is null || this.connection.State != ConnectionState.Open || this.command is null)
                {
                    await this.ResetAsync(cancellationToken);
                }
            }
            finally
            {
                this.gate.Release();
            }
        }

        public async ValueTask<bool> ExecuteQueuedAsync(
            string tenant,
            Guid workId,
            Guid leaseId,
            string resultReference,
            CancellationToken cancellationToken)
        {
            await this.gate.WaitAsync(cancellationToken);
            return await this.ExecuteEnteredAsync(tenant, workId, leaseId, resultReference, cancellationToken);
        }

        public async ValueTask<bool> ExecuteEnteredAsync(
            string tenant,
            Guid workId,
            Guid leaseId,
            string resultReference,
            CancellationToken cancellationToken)
        {
            try
            {
                if (this.connection is null || this.connection.State != ConnectionState.Open || this.command is null)
                {
                    await this.ResetAsync(cancellationToken);
                }

                this.tenantParam!.TypedValue = tenant;
                this.workIdParam!.TypedValue = workId;
                this.leaseIdParam!.TypedValue = leaseId;
                this.resultParam!.TypedValue = resultReference;

                object? scalar = await this.command!.ExecuteScalarAsync(cancellationToken);
                return scalar is int applied && applied == 1;
            }
            catch (NpgsqlException)
            {
                await this.CloseQuietlyAsync();
                return false;
            }
            finally
            {
                this.gate.Release();
            }
        }

        public async ValueTask DisposeAsync()
        {
            await this.gate.WaitAsync();
            try
            {
                await this.CloseQuietlyAsync();
            }
            finally
            {
                this.gate.Release();
                this.gate.Dispose();
            }
        }

        private async Task ResetAsync(CancellationToken cancellationToken)
        {
            await this.CloseQuietlyAsync();
            var conn = await laneDataSource.OpenConnectionAsync(cancellationToken);
            var cmd = new NpgsqlCommand(CompleteSingleFifoSucceededSql, conn);
            this.tenantParam = new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = string.Empty };
            this.workIdParam = new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = Guid.Empty };
            this.leaseIdParam = new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = Guid.Empty };
            this.resultParam = new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = string.Empty };
            cmd.Parameters.Add(this.tenantParam);
            cmd.Parameters.Add(this.workIdParam);
            cmd.Parameters.Add(this.leaseIdParam);
            cmd.Parameters.Add(this.resultParam);
            try
            {
                await cmd.PrepareAsync(cancellationToken);
            }
            catch (Exception)
            {
                await cmd.DisposeAsync();
                await conn.DisposeAsync();
                throw;
            }

            this.connection = conn;
            this.command = cmd;
        }

        private async Task CloseQuietlyAsync()
        {
            if (this.command is { } cmd)
            {
                this.command = null;
                await cmd.DisposeAsync();
            }

            if (this.connection is { } conn)
            {
                this.connection = null;
                await conn.DisposeAsync();
            }
        }
    }
}
