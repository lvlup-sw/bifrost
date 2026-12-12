// =============================================================================
// <copyright file="ServerWorkflowRuntime.GroupCommit.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Data;
using System.Diagnostics;
using System.Security.Cryptography;
using Bifrost.Durable.Allocation;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Server;

/// <summary>Direct admission and completion for standalone jobs.</summary>
public sealed partial class ServerWorkflowRuntime
{
    private readonly ConcurrentDictionary<(string Tenant, string Scope), byte> ensuredGenerationScopes = new();
    private readonly ConcurrentDictionary<string, byte> knownStartedRuns = new(StringComparer.Ordinal);

    private readonly ConcurrentQueue<PendingDirectJobClaim> directClaimQueue = new();
    private readonly ConcurrentQueue<PendingDirectJobComplete> directCompleteQueue = new();

    private int directSessionWarmed;
    private int directUnifiedLaneActive;
    private long lastDirectLaneCommitTicks;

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

    private async Task<(IntentStatus Status, Action? DeferredDispatch)> EnqueueStandaloneJobAdmissionAsync(
        string tenant,
        string scope,
        AllocationRequest allocation,
        byte[] payloadUtf8,
        bool deferLocalWorkerDispatch,
        CancellationToken cancellationToken)
    {
        if (!this.ensuredGenerationScopes.ContainsKey((tenant, scope)) || Volatile.Read(ref this.directSessionWarmed) == 0)
        {
            await this.EnsureScopeCachedAsync(tenant, scope, cancellationToken);
        }

        if (this.directClaimSession is null ||
            !string.IsNullOrEmpty(allocation.FairnessKey) ||
            allocation.FirstGrantAfter is not null)
        {
            await this.dispatcher.StartAndClaimAsync([allocation], this.pendingLimits, cancellationToken);
            return null;
        }

        byte[] fingerprint = SHA256.HashData(payloadUtf8);
        var waiter = new PendingDirectJobClaim(
            allocation,
            fingerprint,
            deferLocalWorkerDispatch,
            new TaskCompletionSource<Action?>(TaskCreationOptions.RunContinuationsAsynchronously));
        this.directClaimQueue.Enqueue(waiter);
        this.EnsureDirectUnifiedLaneRunning();
        return await waiter.Tcs.Task.WaitAsync(cancellationToken);
    }

    internal async ValueTask AdmitDirectOrSpillBatchAsync(
        AllocationRequest[] allocations,
        byte[][] fingerprints,
        CancellationToken cancellationToken)
    {
        int total = allocations.Length;
        if (total == 0)
        {
            return;
        }

        if (this.directClaimSession is null)
        {
            await this.dispatcher.StartAndClaimAsync(allocations, this.pendingLimits, cancellationToken);
            return;
        }

        int maxDirectAttempt = Math.Min(ServerDirectClaimSession.MaxDirectLaneBatchSize, total);
        int reserved = this.dispatcher.TryReserveDirectSlots(maxDirectAttempt, out var runToken);
        bool[]? leasedFlags = null;
        int leasedCount = 0;

        if (reserved > 0)
        {
            leasedFlags = new bool[reserved];
            var workIds = new Guid[reserved];
            var leaseIds = new Guid[reserved];
            for (int i = 0; i < reserved; i++)
            {
                workIds[i] = Guid.CreateVersion7();
                leaseIds[i] = Guid.CreateVersion7();
            }

            try
            {
                DateTimeOffset?[] admittedAts = await this.directClaimSession.TryClaimBatchFifoAsync(
                    this.options.DefaultPool,
                    allocations.AsMemory(0, reserved),
                    fingerprints.AsMemory(0, reserved),
                    workIds,
                    leaseIds,
                    this.pendingLimits,
                    this.allocationLimits.Pool,
                    this.allocationLimits.PerTenant,
                    this.options.StepLeaseDuration,
                    cancellationToken);

                for (int i = 0; i < reserved; i++)
                {
                    if (admittedAts[i] is not { } admitted)
                    {
                        continue;
                    }

                    var req = allocations[i];
                    var lease = new AllocationLease(
                        workIds[i],
                        leaseIds[i],
                        admitted + this.options.StepLeaseDuration,
                        req.Payload);
                    var grant = new AllocatedWorkGrant(
                        req.Tenant,
                        req.InvocationId,
                        workIds[i],
                        admitted,
                        lease);
                    if (this.dispatcher.TryDispatchReservedDirectGrant(runToken!, grant))
                    {
                        leasedFlags[i] = true;
                        leasedCount++;
                    }
                    else
                    {
                        reserved--;
                    }
                }
            }
            finally
            {
                int unused = reserved - leasedCount;
                if (unused > 0)
                {
                    this.dispatcher.ReleaseReservedDirectSlots(runToken!, unused);
                }
            }
        }

        if (leasedCount == total)
        {
            return;
        }

        if (leasedCount == 0)
        {
            await this.dispatcher.StartAndClaimAsync(allocations, this.pendingLimits, cancellationToken);
            return;
        }

        var overflow = new AllocationRequest[total - leasedCount];
        int outIdx = 0;
        for (int i = 0; i < total; i++)
        {
            if (i < (leasedFlags?.Length ?? 0) && leasedFlags![i])
            {
                continue;
            }

            overflow[outIdx++] = allocations[i];
        }

        await this.dispatcher.StartAndClaimAsync(overflow, this.pendingLimits, cancellationToken);
    }

    internal async ValueTask<bool> CompleteDirectJobSucceededAsync(
        object directRunToken,
        string tenant,
        Guid workId,
        Guid leaseId,
        string resultReference,
        CancellationToken cancellationToken)
    {
        if (this.directClaimSession is null)
        {
            return false;
        }

        var waiter = new PendingDirectJobComplete(
            directRunToken,
            tenant,
            workId,
            leaseId,
            resultReference,
            new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously));
        this.directCompleteQueue.Enqueue(waiter);
        this.EnsureDirectUnifiedLaneRunning();
        return await waiter.Tcs.Task.WaitAsync(cancellationToken);
    }

    private void EnsureDirectUnifiedLaneRunning()
    {
        if (Interlocked.CompareExchange(ref this.directUnifiedLaneActive, 1, 0) == 0)
        {
            _ = this.DrainUnifiedDirectLaneAsync();
        }
    }

    private async Task DrainUnifiedDirectLaneAsync()
    {
        var completes = new List<PendingDirectJobComplete>(32);
        var claims = new List<PendingDirectJobClaim>(32);
        try
        {
            while (true)
            {
                completes.Clear();
                claims.Clear();

                long prevCommit = Volatile.Read(ref this.lastDirectLaneCommitTicks);
                bool highRate = prevCommit != 0 && Stopwatch.GetElapsedTime(prevCommit) < TimeSpan.FromMilliseconds(6);

                await Task.Yield();
                if (highRate && (this.directClaimQueue.Count + this.directCompleteQueue.Count) < 4)
                {
                    long coalesceStart = Stopwatch.GetTimestamp();
                    while ((this.directClaimQueue.Count + this.directCompleteQueue.Count) < 4 &&
                           Stopwatch.GetElapsedTime(coalesceStart) < TimeSpan.FromMicroseconds(200))
                    {
                        await Task.Yield();
                    }
                }

                while (completes.Count < ServerDirectClaimSession.MaxDirectLaneBatchSize &&
                       this.directCompleteQueue.TryDequeue(out var nextComplete))
                {
                    completes.Add(nextComplete);
                }

                while (claims.Count < ServerDirectClaimSession.MaxDirectLaneBatchSize &&
                       this.directClaimQueue.TryDequeue(out var nextClaim))
                {
                    claims.Add(nextClaim);
                }

                if (completes.Count == 0 && claims.Count == 0)
                {
                    Interlocked.Exchange(ref this.directUnifiedLaneActive, 0);
                    if ((!this.directClaimQueue.IsEmpty || !this.directCompleteQueue.IsEmpty) &&
                        Interlocked.CompareExchange(ref this.directUnifiedLaneActive, 1, 0) == 0)
                    {
                        continue;
                    }

                    return;
                }

                for (int i = 0; i < claims.Count; i++)
                {
                    var item = claims[i];
                    if (!this.ensuredGenerationScopes.ContainsKey((item.Allocation.Tenant, item.Allocation.Scope)))
                    {
                        await this.EnsureScopeCachedAsync(item.Allocation.Tenant, item.Allocation.Scope, CancellationToken.None);
                    }
                }

                if (completes.Count > 0 && claims.Count > 0)
                {
                    int reserved = this.dispatcher.TryReserveDirectSlots(claims.Count, out var runToken);
                    if (reserved > 0)
                    {
                        await this.FlushFusedCompletesAndClaimsAsync(completes, claims, reserved, runToken!);
                    }
                    else
                    {
                        await this.FlushDirectCompletesBatchAsync(completes);
                        await this.FlushDirectClaimsBatchAsync(claims);
                    }
                }
                else if (completes.Count > 0)
                {
                    await this.FlushDirectCompletesBatchAsync(completes);
                }
                else
                {
                    await this.FlushDirectClaimsBatchAsync(claims);
                }

                Volatile.Write(ref this.lastDirectLaneCommitTicks, Stopwatch.GetTimestamp());
            }
        }
        finally
        {
            if (Volatile.Read(ref this.directUnifiedLaneActive) != 0)
            {
                Interlocked.Exchange(ref this.directUnifiedLaneActive, 0);
                if (!this.directClaimQueue.IsEmpty || !this.directCompleteQueue.IsEmpty)
                {
                    this.EnsureDirectUnifiedLaneRunning();
                }
            }
        }
    }

    private async Task FlushDirectCompletesBatchAsync(List<PendingDirectJobComplete> batch)
    {
        int count = batch.Count;
        var tenants = new string[count];
        var workIds = new Guid[count];
        var leaseIds = new Guid[count];
        var results = new string[count];
        for (int i = 0; i < count; i++)
        {
            var item = batch[i];
            tenants[i] = item.Tenant;
            workIds[i] = item.WorkId;
            leaseIds[i] = item.LeaseId;
            results[i] = item.ResultReference;
        }

        try
        {
            bool[] applied = await this.directClaimSession!.ExecuteCompleteBatchAsync(
                tenants,
                workIds,
                leaseIds,
                results,
                CancellationToken.None);

            for (int i = 0; i < count; i++)
            {
                if (applied[i])
                {
                    this.dispatcher.RecordDirectSingleCompletion(batch[i].RunToken);
                }
            }

            for (int i = 0; i < count; i++)
            {
                batch[i].Tcs.TrySetResult(applied[i]);
            }
        }
        catch (Exception error)
        {
            for (int i = 0; i < count; i++)
            {
                batch[i].Tcs.TrySetException(error);
            }
        }
    }

    private async Task FlushDirectClaimsBatchAsync(List<PendingDirectJobClaim> batch)
    {
        int count = batch.Count;
        var requests = new AllocationRequest[count];
        var fingerprints = new byte[count][];
        var defers = new bool[count];
        for (int i = 0; i < count; i++)
        {
            var item = batch[i];
            requests[i] = item.Allocation;
            fingerprints[i] = item.Fingerprint;
            defers[i] = item.DeferLocalWorkerDispatch;
        }

        try
        {
            var (actions, overflow) = await this.TryClaimDirectBatchCoreAsync(
                requests,
                fingerprints,
                defers,
                CancellationToken.None);
            if (overflow is null)
            {
                for (int i = 0; i < count; i++)
                {
                    batch[i].Tcs.TrySetResult(actions[i]);
                }
            }
            else
            {
                _ = this.CompleteOverflowDirectClaimBatchAsync(batch.ToList(), actions, overflow);
            }
        }
        catch (Exception error)
        {
            for (int i = 0; i < count; i++)
            {
                batch[i].Tcs.TrySetException(error);
            }
        }
    }

    private async Task FlushFusedCompletesAndClaimsAsync(
        List<PendingDirectJobComplete> completes,
        List<PendingDirectJobClaim> claims,
        int reserved,
        object runToken)
    {
        int compCount = completes.Count;
        var compTenants = new string[compCount];
        var compWorkIds = new Guid[compCount];
        var compLeaseIds = new Guid[compCount];
        var compResults = new string[compCount];
        for (int i = 0; i < compCount; i++)
        {
            var c = completes[i];
            compTenants[i] = c.Tenant;
            compWorkIds[i] = c.WorkId;
            compLeaseIds[i] = c.LeaseId;
            compResults[i] = c.ResultReference;
        }

        int claimTotal = claims.Count;
        var claimRequests = new AllocationRequest[claimTotal];
        var claimFps = new byte[claimTotal][];
        var claimDefers = new bool[claimTotal];
        for (int i = 0; i < claimTotal; i++)
        {
            var cl = claims[i];
            claimRequests[i] = cl.Allocation;
            claimFps[i] = cl.Fingerprint;
            claimDefers[i] = cl.DeferLocalWorkerDispatch;
        }

        var workIds = new Guid[reserved];
        var leaseIds = new Guid[reserved];
        for (int i = 0; i < reserved; i++)
        {
            workIds[i] = Guid.CreateVersion7();
            leaseIds[i] = Guid.CreateVersion7();
        }

        var actions = new Action?[claimTotal];
        var handedOff = new bool[reserved];
        int handedOffCount = 0;

        try
        {
            var (compApplied, admittedAts) = await this.directClaimSession!.ExecuteCompleteAndClaimBatchAsync(
                this.options.DefaultPool,
                claimRequests.AsMemory(0, reserved),
                claimFps.AsMemory(0, reserved),
                workIds,
                leaseIds,
                this.pendingLimits,
                this.allocationLimits.Pool,
                this.allocationLimits.PerTenant,
                this.options.StepLeaseDuration,
                compTenants,
                compWorkIds,
                compLeaseIds,
                compResults,
                CancellationToken.None);

            for (int i = 0; i < compCount; i++)
            {
                if (compApplied[i])
                {
                    this.dispatcher.RecordDirectSingleCompletion(completes[i].RunToken);
                }
            }

            for (int i = 0; i < compCount; i++)
            {
                completes[i].Tcs.TrySetResult(compApplied[i]);
            }

            for (int i = 0; i < reserved; i++)
            {
                if (admittedAts[i] is not { } admitted)
                {
                    continue;
                }

                var req = claimRequests[i];
                var lease = new AllocationLease(
                    workIds[i],
                    leaseIds[i],
                    admitted + this.options.StepLeaseDuration,
                    req.Payload);
                var grant = new AllocatedWorkGrant(
                    req.Tenant,
                    req.InvocationId,
                    workIds[i],
                    admitted,
                    lease);
                if (claimDefers[i])
                {
                    var capturedToken = runToken;
                    var capturedGrant = grant;
                    actions[i] = () =>
                    {
                        _ = this.dispatcher.TryDispatchReservedDirectGrant(capturedToken, capturedGrant);
                    };
                    handedOff[i] = true;
                    handedOffCount++;
                }
                else if (this.dispatcher.TryDispatchReservedDirectGrant(runToken, grant))
                {
                    handedOff[i] = true;
                    handedOffCount++;
                }
                else
                {
                    reserved--;
                }
            }
        }
        catch (Exception error)
        {
            for (int i = 0; i < compCount; i++)
            {
                completes[i].Tcs.TrySetException(error);
            }

            for (int i = 0; i < claimTotal; i++)
            {
                claims[i].Tcs.TrySetException(error);
            }

            return;
        }
        finally
        {
            int unused = reserved - handedOffCount;
            if (unused > 0)
            {
                this.dispatcher.ReleaseReservedDirectSlots(runToken, unused);
            }
        }

        if (handedOffCount == claimTotal)
        {
            for (int i = 0; i < claimTotal; i++)
            {
                claims[i].Tcs.TrySetResult(actions[i]);
            }

            return;
        }

        var overflow = new AllocationRequest[claimTotal - handedOffCount];
        int outIdx = 0;
        for (int i = 0; i < claimTotal; i++)
        {
            if (i < handedOff.Length && handedOff[i])
            {
                continue;
            }

            overflow[outIdx++] = claimRequests[i];
        }

        _ = this.CompleteOverflowDirectClaimBatchAsync(claims.ToList(), actions, overflow);
    }

    private async Task CompleteOverflowDirectClaimBatchAsync(
        List<PendingDirectJobClaim> batch,
        Action?[] actions,
        AllocationRequest[] overflow)
    {
        try
        {
            await this.dispatcher.StartAndClaimAsync(overflow, this.pendingLimits, CancellationToken.None);
            for (int i = 0; i < batch.Count; i++)
            {
                batch[i].Tcs.TrySetResult(actions[i]);
            }
        }
        catch (Exception error)
        {
            for (int i = 0; i < batch.Count; i++)
            {
                batch[i].Tcs.TrySetException(error);
            }
        }
    }

    private async Task<(Action?[] Actions, AllocationRequest[]? Overflow)> TryClaimDirectBatchCoreAsync(
        AllocationRequest[] requests,
        byte[][] fingerprints,
        bool[] deferDispatch,
        CancellationToken cancellationToken)
    {
        int count = requests.Length;
        var actions = new Action?[count];
        int reserved = this.dispatcher.TryReserveDirectSlots(count, out var runToken);
        bool[]? handedOff = null;
        int handedOffCount = 0;

        if (reserved > 0)
        {
            handedOff = new bool[reserved];
            var workIds = new Guid[reserved];
            var leaseIds = new Guid[reserved];
            for (int i = 0; i < reserved; i++)
            {
                workIds[i] = Guid.CreateVersion7();
                leaseIds[i] = Guid.CreateVersion7();
            }

            try
            {
                DateTimeOffset?[] admittedAts = await this.directClaimSession!.TryClaimBatchFifoAsync(
                    this.options.DefaultPool,
                    requests.AsMemory(0, reserved),
                    fingerprints.AsMemory(0, reserved),
                    workIds,
                    leaseIds,
                    this.pendingLimits,
                    this.allocationLimits.Pool,
                    this.allocationLimits.PerTenant,
                    this.options.StepLeaseDuration,
                    cancellationToken);

                for (int i = 0; i < reserved; i++)
                {
                    if (admittedAts[i] is not { } admitted)
                    {
                        continue;
                    }

                    var req = requests[i];
                    var lease = new AllocationLease(
                        workIds[i],
                        leaseIds[i],
                        admitted + this.options.StepLeaseDuration,
                        req.Payload);
                    var grant = new AllocatedWorkGrant(
                        req.Tenant,
                        req.InvocationId,
                        workIds[i],
                        admitted,
                        lease);
                    if (deferDispatch[i])
                    {
                        var capturedToken = runToken!;
                        var capturedGrant = grant;
                        actions[i] = () =>
                        {
                            _ = this.dispatcher.TryDispatchReservedDirectGrant(capturedToken, capturedGrant);
                        };
                        handedOff[i] = true;
                        handedOffCount++;
                    }
                    else if (this.dispatcher.TryDispatchReservedDirectGrant(runToken!, grant))
                    {
                        handedOff[i] = true;
                        handedOffCount++;
                    }
                    else
                    {
                        reserved--;
                    }
                }
            }
            finally
            {
                int unused = reserved - handedOffCount;
                if (unused > 0)
                {
                    this.dispatcher.ReleaseReservedDirectSlots(runToken!, unused);
                }
            }
        }

        if (handedOffCount == count)
        {
            return (actions, null);
        }

        if (handedOffCount == 0)
        {
            return (actions, requests);
        }

        var overflow = new AllocationRequest[count - handedOffCount];
        int outIdx = 0;
        for (int i = 0; i < count; i++)
        {
            if (i < (handedOff?.Length ?? 0) && handedOff![i])
            {
                continue;
            }

            overflow[outIdx++] = requests[i];
        }

        return (actions, overflow);
    }

    private sealed record PendingDirectJobClaim(
        AllocationRequest Allocation,
        byte[] Fingerprint,
        bool DeferLocalWorkerDispatch,
        TaskCompletionSource<Action?> Tcs);

    private sealed record PendingDirectJobComplete(
        object RunToken,
        string Tenant,
        Guid WorkId,
        Guid LeaseId,
        string ResultReference,
        TaskCompletionSource<bool> Tcs);
}

internal sealed class ServerDirectClaimSession : IAsyncDisposable
{
    public const int MaxDirectLaneBatchSize = 128;

    private readonly ConcurrentBag<NpgsqlConnection> workflowBatchConnections = [];
    private readonly UnifiedDirectLane lane = new(dataSource);
    private int disposed;

    public Task WarmAsync(CancellationToken cancellationToken) =>
        this.lane.WarmAsync(cancellationToken);

    public ValueTask<DateTimeOffset?[]> TryClaimBatchFifoAsync(
        string pool,
        ReadOnlyMemory<AllocationRequest> requests,
        ReadOnlyMemory<byte[]> fingerprints,
        ReadOnlyMemory<Guid> workIds,
        ReadOnlyMemory<Guid> leaseIds,
        WorkflowPendingLimits pendingLimits,
        int poolCap,
        int tenantCap,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken) =>
        this.lane.ExecuteClaimBatchAsync(
            pool,
            requests,
            fingerprints,
            workIds,
            leaseIds,
            pendingLimits,
            poolCap,
            tenantCap,
            leaseDuration,
            cancellationToken);

    public ValueTask<bool[]> ExecuteCompleteBatchAsync(
        ReadOnlyMemory<string> tenants,
        ReadOnlyMemory<Guid> workIds,
        ReadOnlyMemory<Guid> leaseIds,
        ReadOnlyMemory<string> resultReferences,
        CancellationToken cancellationToken) =>
        this.lane.ExecuteCompleteBatchAsync(
            tenants,
            workIds,
            leaseIds,
            resultReferences,
            cancellationToken);

    public ValueTask<(bool[] Completed, DateTimeOffset?[] Admitted)> ExecuteCompleteAndClaimBatchAsync(
        string pool,
        ReadOnlyMemory<AllocationRequest> requests,
        ReadOnlyMemory<byte[]> fingerprints,
        ReadOnlyMemory<Guid> workIds,
        ReadOnlyMemory<Guid> leaseIds,
        WorkflowPendingLimits pendingLimits,
        int poolCap,
        int tenantCap,
        TimeSpan leaseDuration,
        ReadOnlyMemory<string> completeTenants,
        ReadOnlyMemory<Guid> completeWorkIds,
        ReadOnlyMemory<Guid> completeLeaseIds,
        ReadOnlyMemory<string> completeResults,
        CancellationToken cancellationToken) =>
        this.lane.ExecuteCompleteAndClaimBatchAsync(
            pool,
            requests,
            fingerprints,
            workIds,
            leaseIds,
            pendingLimits,
            poolCap,
            tenantCap,
            leaseDuration,
            completeTenants,
            completeWorkIds,
            completeLeaseIds,
            completeResults,
            cancellationToken);

    public async ValueTask<NpgsqlConnection> RentWorkflowBatchConnectionAsync()
    {
        while (this.workflowBatchConnections.TryTake(out var cached))
        {
            if (cached.State == ConnectionState.Open && Volatile.Read(ref this.disposed) == 0)
            {
                return cached;
            }

            await cached.DisposeAsync();
        }

        return await dataSource.OpenConnectionAsync(CancellationToken.None);
    }

    /// <summary>Reuse only idle connections. FullState also reports any reader or command still in flight.</summary>
    public async ValueTask ReturnWorkflowBatchConnectionAsync(NpgsqlConnection connection, bool faulted)
    {
        if (faulted || connection.FullState != ConnectionState.Open || Volatile.Read(ref this.disposed) != 0)
        {
            await connection.DisposeAsync();
            return;
        }

        this.workflowBatchConnections.Add(connection);
    }

    public async ValueTask DisposeAsync()
    {
        Interlocked.Exchange(ref this.disposed, 1);
        while (this.workflowBatchConnections.TryTake(out var conn))
        {
            await conn.DisposeAsync();
        }

        await this.lane.DisposeAsync();
    }

    private sealed class UnifiedDirectLane(NpgsqlDataSource laneDataSource) : IAsyncDisposable
    {
        private readonly SemaphoreSlim gate = new(1, 1);
        private readonly int[] claimOrdsBuffer = new int[MaxDirectLaneBatchSize];
        private readonly string[] claimTenantsBuffer = new string[MaxDirectLaneBatchSize];
        private readonly string[] claimScopesBuffer = new string[MaxDirectLaneBatchSize];
        private readonly long[] claimGensBuffer = new long[MaxDirectLaneBatchSize];
        private readonly Guid[] claimInvsBuffer = new Guid[MaxDirectLaneBatchSize];
        private readonly string[] claimOpKeysBuffer = new string[MaxDirectLaneBatchSize];
        private readonly byte[][] claimFpsBuffer = new byte[MaxDirectLaneBatchSize][];
        private readonly string[] claimPayloadsBuffer = new string[MaxDirectLaneBatchSize];
        private readonly DateTime[] claimDeadlinesBuffer = new DateTime[MaxDirectLaneBatchSize];
        private readonly Guid[] claimWorkIdsBuffer = new Guid[MaxDirectLaneBatchSize];
        private readonly Guid[] claimLeaseIdsBuffer = new Guid[MaxDirectLaneBatchSize];

        private readonly int[] compOrdsBuffer = new int[MaxDirectLaneBatchSize];
        private readonly string[] compTenantsBuffer = new string[MaxDirectLaneBatchSize];
        private readonly Guid[] compWorkIdsBuffer = new Guid[MaxDirectLaneBatchSize];
        private readonly Guid[] compLeaseIdsBuffer = new Guid[MaxDirectLaneBatchSize];
        private readonly string[] compResultsBuffer = new string[MaxDirectLaneBatchSize];

        private NpgsqlConnection? connection;
        private PlannerPinnedCommand? claimCommand;
        private PlannerPinnedCommand? completeCommand;
        private PlannerPinnedCommand? fusedCommand;
        private int lastClaimCount;
        private int lastCompCount;

        public async Task WarmAsync(CancellationToken cancellationToken)
        {
            await this.gate.WaitAsync(cancellationToken);
            try
            {
                if (this.connection is null || this.connection.State != ConnectionState.Open || this.claimCommand is null)
                {
                    await this.ResetAsync(cancellationToken);
                }
            }
            finally
            {
                this.gate.Release();
            }
        }

        public async ValueTask<DateTimeOffset?[]> ExecuteClaimBatchAsync(
            string pool,
            ReadOnlyMemory<AllocationRequest> requests,
            ReadOnlyMemory<byte[]> fingerprints,
            ReadOnlyMemory<Guid> workIds,
            ReadOnlyMemory<Guid> leaseIds,
            WorkflowPendingLimits pendingLimits,
            int poolCap,
            int tenantCap,
            TimeSpan leaseDuration,
            CancellationToken cancellationToken)
        {
            int count = requests.Length;
            var admitted = new DateTimeOffset?[count];
            if (count == 0)
            {
                return admitted;
            }

            await this.gate.WaitAsync(cancellationToken);
            try
            {
                if (this.connection is null || this.connection.State != ConnectionState.Open || this.claimCommand is null)
                {
                    await this.ResetAsync(cancellationToken);
                }

                this.BindClaimBuffers(requests.Span, fingerprints.Span, workIds.Span, leaseIds.Span);
                BindClaimParameters(
                    this.claimCommand!,
                    pool,
                    count,
                    this.claimOrdsBuffer,
                    this.claimTenantsBuffer,
                    this.claimScopesBuffer,
                    this.claimGensBuffer,
                    this.claimInvsBuffer,
                    this.claimOpKeysBuffer,
                    this.claimFpsBuffer,
                    pendingLimits,
                    poolCap,
                    this.claimPayloadsBuffer,
                    this.claimDeadlinesBuffer,
                    this.claimWorkIdsBuffer,
                    this.claimLeaseIdsBuffer,
                    leaseDuration,
                    tenantCap);

                await using var reader = await this.claimCommand!.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    int ord = reader.GetInt32(0);
                    DateTime dt = reader.GetDateTime(1);
                    admitted[ord] = new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc));
                }

                return admitted;
            }
            catch (NpgsqlException)
            {
                await this.CloseQuietlyAsync();
                return new DateTimeOffset?[count];
            }
            finally
            {
                this.gate.Release();
            }
        }

        public async ValueTask<bool[]> ExecuteCompleteBatchAsync(
            ReadOnlyMemory<string> tenants,
            ReadOnlyMemory<Guid> workIds,
            ReadOnlyMemory<Guid> leaseIds,
            ReadOnlyMemory<string> resultReferences,
            CancellationToken cancellationToken)
        {
            int count = tenants.Length;
            var applied = new bool[count];
            if (count == 0)
            {
                return applied;
            }

            await this.gate.WaitAsync(cancellationToken);
            try
            {
                if (this.connection is null || this.connection.State != ConnectionState.Open || this.completeCommand is null)
                {
                    await this.ResetAsync(cancellationToken);
                }

                this.BindCompBuffers(tenants.Span, workIds.Span, leaseIds.Span, resultReferences.Span);
                BindCompParameters(
                    this.completeCommand!,
                    0,
                    count,
                    this.compOrdsBuffer,
                    this.compTenantsBuffer,
                    this.compWorkIdsBuffer,
                    this.compLeaseIdsBuffer,
                    this.compResultsBuffer);

                await using var reader = await this.completeCommand!.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    applied[reader.GetInt32(0)] = true;
                }

                return applied;
            }
            catch (NpgsqlException)
            {
                await this.CloseQuietlyAsync();
                return new bool[count];
            }
            finally
            {
                this.gate.Release();
            }
        }

        public async ValueTask<(bool[] Completed, DateTimeOffset?[] Admitted)> ExecuteCompleteAndClaimBatchAsync(
            string pool,
            ReadOnlyMemory<AllocationRequest> requests,
            ReadOnlyMemory<byte[]> fingerprints,
            ReadOnlyMemory<Guid> workIds,
            ReadOnlyMemory<Guid> leaseIds,
            WorkflowPendingLimits pendingLimits,
            int poolCap,
            int tenantCap,
            TimeSpan leaseDuration,
            ReadOnlyMemory<string> completeTenants,
            ReadOnlyMemory<Guid> completeWorkIds,
            ReadOnlyMemory<Guid> completeLeaseIds,
            ReadOnlyMemory<string> completeResults,
            CancellationToken cancellationToken)
        {
            int claimCount = requests.Length;
            int compCount = completeTenants.Length;
            var completed = new bool[compCount];
            var admitted = new DateTimeOffset?[claimCount];
            if (claimCount == 0 && compCount == 0)
            {
                return (completed, admitted);
            }

            await this.gate.WaitAsync(cancellationToken);
            try
            {
                if (this.connection is null || this.connection.State != ConnectionState.Open || this.fusedCommand is null)
                {
                    await this.ResetAsync(cancellationToken);
                }

                this.BindClaimBuffers(requests.Span, fingerprints.Span, workIds.Span, leaseIds.Span);
                this.BindCompBuffers(completeTenants.Span, completeWorkIds.Span, completeLeaseIds.Span, completeResults.Span);

                BindClaimParameters(
                    this.fusedCommand!,
                    pool,
                    claimCount,
                    this.claimOrdsBuffer,
                    this.claimTenantsBuffer,
                    this.claimScopesBuffer,
                    this.claimGensBuffer,
                    this.claimInvsBuffer,
                    this.claimOpKeysBuffer,
                    this.claimFpsBuffer,
                    pendingLimits,
                    poolCap,
                    this.claimPayloadsBuffer,
                    this.claimDeadlinesBuffer,
                    this.claimWorkIdsBuffer,
                    this.claimLeaseIdsBuffer,
                    leaseDuration,
                    tenantCap);
                BindCompParameters(
                    this.fusedCommand!,
                    17,
                    compCount,
                    this.compOrdsBuffer,
                    this.compTenantsBuffer,
                    this.compWorkIdsBuffer,
                    this.compLeaseIdsBuffer,
                    this.compResultsBuffer);

                await using var reader = await this.fusedCommand!.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    bool isComplete = reader.GetBoolean(0);
                    int ord = reader.GetInt32(1);
                    if (isComplete)
                    {
                        completed[ord] = true;
                    }
                    else
                    {
                        DateTime dt = reader.GetDateTime(2);
                        admitted[ord] = new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc));
                    }
                }

                return (completed, admitted);
            }
            catch (NpgsqlException)
            {
                await this.CloseQuietlyAsync();
                return (new bool[compCount], new DateTimeOffset?[claimCount]);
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

        private static void AddClaimParameters(PlannerPinnedCommand cmd)
        {
            cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = string.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<int>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = ArraySegment<int>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = ArraySegment<string>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = ArraySegment<string>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<long>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, TypedValue = ArraySegment<long>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<Guid>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = ArraySegment<Guid>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = ArraySegment<string>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<byte[]>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea, TypedValue = ArraySegment<byte[]>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 });
            cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 });
            cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = ArraySegment<string>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<DateTime>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz, TypedValue = ArraySegment<DateTime>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<Guid>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = ArraySegment<Guid>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<Guid>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = ArraySegment<Guid>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = TimeSpan.FromMinutes(1) });
            cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 });
        }

        private static void AddCompParameters(PlannerPinnedCommand cmd)
        {
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<int>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = ArraySegment<int>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = ArraySegment<string>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<Guid>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = ArraySegment<Guid>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<Guid>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = ArraySegment<Guid>.Empty });
            cmd.Parameters.Add(new NpgsqlParameter<ArraySegment<string>> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = ArraySegment<string>.Empty });
        }

        private static void BindClaimParameters(
            PlannerPinnedCommand cmd,
            string pool,
            int count,
            int[] ords,
            string[] tenants,
            string[] scopes,
            long[] gens,
            Guid[] invs,
            string[] opKeys,
            byte[][] fps,
            WorkflowPendingLimits pendingLimits,
            int poolCap,
            string[] payloads,
            DateTime[] deadlines,
            Guid[] workIds,
            Guid[] leaseIds,
            TimeSpan leaseDuration,
            int tenantCap)
        {
            ((NpgsqlParameter<string>)cmd.Parameters[0]).TypedValue = pool;
            ((NpgsqlParameter<ArraySegment<int>>)cmd.Parameters[1]).TypedValue = new ArraySegment<int>(ords, 0, count);
            ((NpgsqlParameter<ArraySegment<string>>)cmd.Parameters[2]).TypedValue = new ArraySegment<string>(tenants, 0, count);
            ((NpgsqlParameter<ArraySegment<string>>)cmd.Parameters[3]).TypedValue = new ArraySegment<string>(scopes, 0, count);
            ((NpgsqlParameter<ArraySegment<long>>)cmd.Parameters[4]).TypedValue = new ArraySegment<long>(gens, 0, count);
            ((NpgsqlParameter<ArraySegment<Guid>>)cmd.Parameters[5]).TypedValue = new ArraySegment<Guid>(invs, 0, count);
            ((NpgsqlParameter<ArraySegment<string>>)cmd.Parameters[6]).TypedValue = new ArraySegment<string>(opKeys, 0, count);
            ((NpgsqlParameter<ArraySegment<byte[]>>)cmd.Parameters[7]).TypedValue = new ArraySegment<byte[]>(fps, 0, count);
            ((NpgsqlParameter<int>)cmd.Parameters[8]).TypedValue = pendingLimits.Pool;
            ((NpgsqlParameter<int>)cmd.Parameters[9]).TypedValue = pendingLimits.PerTenant;
            ((NpgsqlParameter<int>)cmd.Parameters[10]).TypedValue = poolCap;
            ((NpgsqlParameter<ArraySegment<string>>)cmd.Parameters[11]).TypedValue = new ArraySegment<string>(payloads, 0, count);
            ((NpgsqlParameter<ArraySegment<DateTime>>)cmd.Parameters[12]).TypedValue = new ArraySegment<DateTime>(deadlines, 0, count);
            ((NpgsqlParameter<ArraySegment<Guid>>)cmd.Parameters[13]).TypedValue = new ArraySegment<Guid>(workIds, 0, count);
            ((NpgsqlParameter<ArraySegment<Guid>>)cmd.Parameters[14]).TypedValue = new ArraySegment<Guid>(leaseIds, 0, count);
            ((NpgsqlParameter<TimeSpan>)cmd.Parameters[15]).TypedValue = leaseDuration;
            ((NpgsqlParameter<int>)cmd.Parameters[16]).TypedValue = tenantCap;
        }

        private static void BindCompParameters(
            PlannerPinnedCommand cmd,
            int offset,
            int count,
            int[] ords,
            string[] tenants,
            Guid[] workIds,
            Guid[] leaseIds,
            string[] results)
        {
            ((NpgsqlParameter<ArraySegment<int>>)cmd.Parameters[offset]).TypedValue = new ArraySegment<int>(ords, 0, count);
            ((NpgsqlParameter<ArraySegment<string>>)cmd.Parameters[offset + 1]).TypedValue = new ArraySegment<string>(tenants, 0, count);
            ((NpgsqlParameter<ArraySegment<Guid>>)cmd.Parameters[offset + 2]).TypedValue = new ArraySegment<Guid>(workIds, 0, count);
            ((NpgsqlParameter<ArraySegment<Guid>>)cmd.Parameters[offset + 3]).TypedValue = new ArraySegment<Guid>(leaseIds, 0, count);
            ((NpgsqlParameter<ArraySegment<string>>)cmd.Parameters[offset + 4]).TypedValue = new ArraySegment<string>(results, 0, count);
        }

        private void BindClaimBuffers(
            ReadOnlySpan<AllocationRequest> reqSpan,
            ReadOnlySpan<byte[]> fpSpan,
            ReadOnlySpan<Guid> widSpan,
            ReadOnlySpan<Guid> lidSpan)
        {
            int count = reqSpan.Length;
            for (int i = 0; i < count; i++)
            {
                var req = reqSpan[i];
                this.claimOrdsBuffer[i] = i;
                this.claimTenantsBuffer[i] = req.Tenant;
                this.claimScopesBuffer[i] = req.Scope;
                this.claimGensBuffer[i] = req.Generation;
                this.claimInvsBuffer[i] = req.InvocationId;
                this.claimOpKeysBuffer[i] = req.OperationKey;
                this.claimFpsBuffer[i] = fpSpan[i];
                this.claimPayloadsBuffer[i] = req.Payload;
                this.claimDeadlinesBuffer[i] = DateTime.SpecifyKind(req.Deadline.UtcDateTime, DateTimeKind.Utc);
                this.claimWorkIdsBuffer[i] = widSpan[i];
                this.claimLeaseIdsBuffer[i] = lidSpan[i];
            }

            if (count < this.lastClaimCount)
            {
                int tail = this.lastClaimCount - count;
                this.claimTenantsBuffer.AsSpan(count, tail).Clear();
                this.claimScopesBuffer.AsSpan(count, tail).Clear();
                this.claimOpKeysBuffer.AsSpan(count, tail).Clear();
                this.claimFpsBuffer.AsSpan(count, tail).Clear();
                this.claimPayloadsBuffer.AsSpan(count, tail).Clear();
            }

            this.lastClaimCount = count;
        }

        private void BindCompBuffers(
            ReadOnlySpan<string> tSpan,
            ReadOnlySpan<Guid> widSpan,
            ReadOnlySpan<Guid> lidSpan,
            ReadOnlySpan<string> resSpan)
        {
            int count = tSpan.Length;
            for (int i = 0; i < count; i++)
            {
                this.compOrdsBuffer[i] = i;
                this.compTenantsBuffer[i] = tSpan[i];
                this.compWorkIdsBuffer[i] = widSpan[i];
                this.compLeaseIdsBuffer[i] = lidSpan[i];
                this.compResultsBuffer[i] = resSpan[i];
            }

            if (count < this.lastCompCount)
            {
                int tail = this.lastCompCount - count;
                this.compTenantsBuffer.AsSpan(count, tail).Clear();
                this.compResultsBuffer.AsSpan(count, tail).Clear();
            }

            this.lastCompCount = count;
        }

        private async Task ResetAsync(CancellationToken cancellationToken)
        {
            await this.CloseQuietlyAsync();
            var conn = await laneDataSource.OpenConnectionAsync(cancellationToken);

            var claimCmd = new PlannerPinnedCommand(PostgresAllocator.TryClaimBatchFifoUnnestSql, conn);
            AddClaimParameters(claimCmd);
            await claimCmd.PrepareAsync(cancellationToken);

            var compCmd = new PlannerPinnedCommand(PostgresAllocator.CompleteBatchFifoSucceededUnnestSql, conn);
            AddCompParameters(compCmd);
            await compCmd.PrepareAsync(cancellationToken);

            var fusedCmd = new PlannerPinnedCommand(PostgresAllocator.CompleteAndClaimBatchFifoUnnestSql, conn);
            AddClaimParameters(fusedCmd);
            AddCompParameters(fusedCmd);
            await fusedCmd.PrepareAsync(cancellationToken);

            this.connection = conn;
            this.claimCommand = claimCmd;
            this.completeCommand = compCmd;
            this.fusedCommand = fusedCmd;
        }

        private async Task CloseQuietlyAsync()
        {
            if (this.claimCommand is { } claimCmd)
            {
                this.claimCommand = null;
                await claimCmd.DisposeAsync();
            }

            if (this.completeCommand is { } compCmd)
            {
                this.completeCommand = null;
                await compCmd.DisposeAsync();
            }

            if (this.fusedCommand is { } fusedCmd)
            {
                this.fusedCommand = null;
                await fusedCmd.DisposeAsync();
            }

            if (this.connection is { } conn)
            {
                this.connection = null;
                await conn.DisposeAsync();
            }
        }
    }
}
