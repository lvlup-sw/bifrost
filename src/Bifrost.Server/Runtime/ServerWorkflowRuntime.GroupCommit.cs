// =============================================================================
// <copyright file="ServerWorkflowRuntime.GroupCommit.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Security.Cryptography;
using Bifrost.Caching;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using BitFaster.Caching;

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

    private readonly Lock sparseArrivalGate = new();
    private readonly GroupCommitLane<StandaloneJobAdmissionItem, StandaloneJobAdmissionResult> jobAdmissionLane;
    private long jobWindowStartTicks;
    private int jobWindowCount;
    private int previousJobWindowCount;

    private int directSessionWarmed;

    private string SharedStandaloneJobScope => $"jobs:{this.options.DefaultPool}";

    private readonly record struct StandaloneJobAdmissionItem(
        string Tenant,
        string Scope,
        AllocationRequest Allocation,
        bool DeferLocalWorkerDispatch);

    private readonly record struct StandaloneJobAdmissionResult(
        IntentStatus Status,
        Action? DeferredDispatch);

    private GroupCommitLane<StandaloneJobAdmissionItem, StandaloneJobAdmissionResult> CreateJobAdmissionLane() =>
        new(
            this.ExecuteStandaloneJobAdmissionBatchAsync,
            this.clock,
            maxBatchSize: MaxGroupCommitBatchSize,
            maxConcurrency: 1,
            minLinger: TimeSpan.Zero,
            maxLinger: TimeSpan.FromMicroseconds(50),
            lifetimeToken: this.resources.StopToken);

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

    private async ValueTask<(IntentStatus Status, Action? DeferredDispatch)> EnqueueStandaloneJobAdmissionAsync(
        string tenant,
        string scope,
        AllocationRequest allocation,
        byte[] payloadUtf8,
        bool deferLocalWorkerDispatch,
        CancellationToken cancellationToken)
    {
        if (this.IsSparseStandaloneArrival(allocation))
        {
            return await this.AdmitSparseJobAsync(tenant, scope, allocation, payloadUtf8, deferLocalWorkerDispatch, cancellationToken);
        }

        var result = await this.jobAdmissionLane.EnqueueAsync(
            new StandaloneJobAdmissionItem(tenant, scope, allocation, deferLocalWorkerDispatch),
            cancellationToken);
        return (result.Status, result.DeferredDispatch);
    }

    private bool IsSparseStandaloneArrival(AllocationRequest allocation)
    {
        long nowTicks = this.clock.GetTimestamp();
        int recentCount;
        lock (this.sparseArrivalGate)
        {
            var elapsedWindow = this.jobWindowStartTicks == 0
                ? TimeSpan.MaxValue
                : this.clock.GetElapsedTime(this.jobWindowStartTicks, nowTicks);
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

            recentCount = this.previousJobWindowCount + this.jobWindowCount;
        }

        return recentCount <= 6 &&
            this.jobAdmissionLane.IsIdle &&
            this.directClaimSession is not null &&
            this.allocationLimits.FirstInFirstOut &&
            string.IsNullOrEmpty(allocation.FairnessKey) &&
            allocation.FirstGrantAfter is null;
    }

    private async ValueTask ExecuteStandaloneJobAdmissionBatchAsync(
        ReadOnlyMemory<StandaloneJobAdmissionItem> inputs,
        Memory<StandaloneJobAdmissionResult> outputs,
        CancellationToken cancellationToken)
    {
        int count = inputs.Length;
        for (int i = 0; i < count; i++)
        {
            var item = inputs.Span[i];
            if (!this.ensuredGenerationScopes.TryGet((item.Tenant, item.Scope), out _) ||
                Volatile.Read(ref this.directSessionWarmed) == 0)
            {
                await this.EnsureScopeCachedAsync(item.Tenant, item.Scope, cancellationToken);
            }
        }

        var allocations = new AllocationRequest[count];
        bool[]? deferMask = null;
        if (count == 1)
        {
            var single = inputs.Span[0];
            allocations[0] = single.Allocation;
            deferMask = single.DeferLocalWorkerDispatch ? SingleDeferredMask : null;
        }
        else
        {
            PopulateAdmissionBatch(inputs.Span, allocations, out deferMask);
        }

        var (_, outcomes, deferred) = await this.dispatcher.StartAndClaimWithDeferredOutcomesAsync(
            allocations,
            this.pendingLimits,
            deferMask,
            cancellationToken);
        WriteAdmissionOutputs(outcomes, deferred, outputs.Span);
    }

    private static void PopulateAdmissionBatch(
        ReadOnlySpan<StandaloneJobAdmissionItem> items,
        AllocationRequest[] allocations,
        out bool[]? deferMask)
    {
        deferMask = null;
        for (int i = 0; i < items.Length; i++)
        {
            allocations[i] = items[i].Allocation;
            if (!items[i].DeferLocalWorkerDispatch)
            {
                continue;
            }

            deferMask ??= new bool[items.Length];
            deferMask[i] = true;
        }
    }

    private static void WriteAdmissionOutputs(
        IReadOnlyList<IntentStatus> outcomes,
        Action?[]? deferred,
        Span<StandaloneJobAdmissionResult> outputs)
    {
        for (int i = 0; i < outputs.Length; i++)
        {
            IntentStatus status = i < outcomes.Count ? outcomes[i] : IntentStatus.Recorded;
            Action? deferredAction = deferred is not null && i < deferred.Length ? deferred[i] : null;
            outputs[i] = new StandaloneJobAdmissionResult(status, deferredAction);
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
}
