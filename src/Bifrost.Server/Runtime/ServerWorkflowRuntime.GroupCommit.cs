// =============================================================================
// <copyright file="ServerWorkflowRuntime.GroupCommit.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using System.Diagnostics;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Bifrost.Caching;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using BitFaster.Caching;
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

    /// <summary>
    /// The most allocator scopes and started runs that this host remembers. Both caches hold hints.
    /// A scope miss repeats an idempotent insert. A start miss can repeat binding evaluation. If that fails,
    /// the stored run still decides replay and conflict (U-17).
    /// </summary>
    internal const int MaxRememberedScopes = 65_536;

    private readonly ICache<(string Tenant, string Scope), byte> ensuredGenerationScopes =
        BoundedCache.Lru<(string Tenant, string Scope), byte>(MaxRememberedScopes);

    private readonly ICache<(string Tenant, string WorkflowName, int WorkflowVersion, string Scope), byte> knownStartedRuns =
        BoundedCache.Lru<(string Tenant, string WorkflowName, int WorkflowVersion, string Scope), byte>(MaxRememberedScopes);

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
        if (!this.ensuredGenerationScopes.TryGet((tenant, scope), out _))
        {
            await this.EnsureGenerationScopesAsync(tenant, [scope], cancellationToken);
            this.ensuredGenerationScopes.AddOrUpdate((tenant, scope), 1);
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
            return await this.AdmitSparseJobAsync(tenant, scope, allocation, payloadUtf8, deferLocalWorkerDispatch, cancellationToken);
        }

        if (!leader)
        {
            return await followerEntry!.WaitAsync(cancellationToken);
        }

        using var leadership = new JobAdmissionLeadership(this);
        return await this.AdmitJobBatchAsync(tenant, scope, allocation, deferLocalWorkerDispatch, cancellationToken);
    }

    private async ValueTask<(IntentStatus Status, Action? DeferredDispatch)> AdmitJobBatchAsync(
        string tenant,
        string scope,
        AllocationRequest allocation,
        bool deferLocalWorkerDispatch,
        CancellationToken cancellationToken)
    {
        if (!this.ensuredGenerationScopes.TryGet((tenant, scope), out _) || Volatile.Read(ref this.directSessionWarmed) == 0)
        {
            await this.EnsureScopeCachedAsync(tenant, scope, cancellationToken);
        }

        List<PendingJobAdmission>? followers = null;
        lock (this.jobAdmissionGate)
        {
            FillBatch(ref followers);
        }

        if ((followers?.Count ?? 0) < 15)
        {
            await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
            lock (this.jobAdmissionGate)
            {
                FillBatch(ref followers);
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
                await EnsureFollowerScopeAsync(entry);

                allocations[1 + i] = entry.Allocation;
                if (!entry.DeferLocalWorkerDispatch)
                {
                    continue;
                }

                deferMask ??= new bool[batchLen];
                deferMask[1 + i] = true;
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

        void FillBatch(ref List<PendingJobAdmission>? followers)
        {
            while ((followers?.Count ?? 0) < MaxGroupCommitBatchSize - 1 &&
                   this.jobAdmissionQueue.TryDequeue(out var next))
            {
                (followers ??= new List<PendingJobAdmission>(32)).Add(next);
            }
        }

        async ValueTask EnsureFollowerScopeAsync(PendingJobAdmission entry)
        {
            if (!this.ensuredGenerationScopes.TryGet((entry.Tenant, entry.Scope), out _))
            {
                await this.EnsureScopeCachedAsync(entry.Tenant, entry.Scope, CancellationToken.None);
            }
        }
    }

    [Bifrost.Conventions.ResourcePrimitive]
    private readonly struct JobAdmissionLeadership(ServerWorkflowRuntime owner) : IDisposable
    {
        public void Dispose()
        {
            lock (owner.jobAdmissionGate)
            {
                if (owner.jobAdmissionQueue.Count == 0)
                {
                    owner.jobAdmissionActive = false;
                    return;
                }
            }

            owner.Detached.Track(owner.DrainJobAdmissionsAsync());
        }
    }

    private async ValueTask<(IntentStatus Status, Action? DeferredDispatch)> AdmitSparseJobAsync(
        string tenant,
        string scope,
        AllocationRequest allocation,
        byte[] payloadUtf8,
        bool deferLocalWorkerDispatch,
        CancellationToken cancellationToken)
    {
        if (!this.ensuredGenerationScopes.TryGet((tenant, scope), out _) || Volatile.Read(ref this.directSessionWarmed) == 0)
        {
            await this.EnsureScopeCachedAsync(tenant, scope, cancellationToken);
        }

        var direct = await this.TryAdmitDirectJobAsync(allocation, payloadUtf8, deferLocalWorkerDispatch, cancellationToken);
        if (direct is { } claimed)
        {
            return claimed;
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

    private async ValueTask<(IntentStatus Status, Action? DeferredDispatch)?> TryAdmitDirectJobAsync(
        AllocationRequest allocation, byte[] payloadUtf8, bool deferLocalWorkerDispatch, CancellationToken cancellationToken)
    {
        using var reservation = this.dispatcher.ReserveDirectSlots(1);
        if (reservation.IsEmpty)
        {
            return null;
        }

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
        if (admittedAt is not { } admitted)
        {
            return null;
        }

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
            var deferred = new DeferredJob(this.dispatcher, reservation.Transfer(1), grant);
            return (IntentStatus.Recorded, deferred.Dispatch);
        }

        return this.dispatcher.TryDispatchReservedDirectGrant(reservation, grant) ? (IntentStatus.Recorded, null) : null;
    }

    private sealed class DeferredJob(PostgresWorkDispatcher dispatcher, object token, AllocatedWorkGrant grant)
    {
        private object? held = token;

        internal void Dispatch()
        {
            if (Interlocked.Exchange(ref this.held, null) is not { } captured)
            {
                return;
            }

            using var reservation = new Bifrost.Durable.Workflow.SlotReservation(dispatcher, captured, 1);
            _ = dispatcher.TryDispatchReservedDirectGrant(reservation, grant);
        }
    }

    private async Task DrainJobAdmissionsAsync()
    {
        var batch = new List<PendingJobAdmission>(MaxGroupCommitBatchSize);
        while (true)
        {
            if (await ProcessBatchAsync(batch))
            {
                return;
            }
        }

        async ValueTask<bool> ProcessBatchAsync(List<PendingJobAdmission> batch)
        {
            batch.Clear();
            lock (this.jobAdmissionGate)
            {
                FillBatch(batch);

                if (batch.Count == 0)
                {
                    this.jobAdmissionActive = false;
                    return true;
                }
            }

            if (batch.Count < 16)
            {
                await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
                lock (this.jobAdmissionGate)
                {
                    FillBatch(batch);
                }
            }

            try
            {
                for (int i = 0; i < batch.Count; i++)
                {
                    var entry = batch[i];
                    if (this.ensuredGenerationScopes.TryGet((entry.Tenant, entry.Scope), out _))
                    {
                        continue;
                    }

                    await this.EnsureScopeCachedAsync(entry.Tenant, entry.Scope, CancellationToken.None);
                }

                var allocations = new AllocationRequest[batch.Count];
                bool[]? deferMask = null;
                for (int i = 0; i < batch.Count; i++)
                {
                    allocations[i] = batch[i].Allocation;
                    if (!batch[i].DeferLocalWorkerDispatch)
                    {
                        continue;
                    }

                    deferMask ??= new bool[batch.Count];
                    deferMask[i] = true;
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

            return false;

            void FillBatch(List<PendingJobAdmission> batch)
            {
                while (batch.Count < MaxGroupCommitBatchSize && this.jobAdmissionQueue.TryDequeue(out var next))
                {
                    batch.Add(next);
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

        internal async ValueTask<(IntentStatus Status, Action? DeferredDispatch)> WaitAsync(CancellationToken cancellationToken)
        {
            try
            {
                return await this.Tcs.Task.WaitAsync(cancellationToken);
            }
            catch (OperationCanceledException)
            {
                if (Interlocked.CompareExchange(ref this.DeliveryState, AbandonedByFollower, Waiting) == CompletedByLeader)
                {
                    Volatile.Read(ref this.CommittedDeferredDispatch)?.Invoke();
                }

                throw;
            }
        }
    }
}
