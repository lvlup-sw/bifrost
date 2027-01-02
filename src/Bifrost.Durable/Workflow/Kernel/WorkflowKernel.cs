// =============================================================================
// <copyright file="WorkflowKernel.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using Bifrost.Durable.Allocation;
using Npgsql;

namespace Bifrost.Durable.Workflow.Kernel;

/// <summary>PostgreSQL persistence shared by workflow hosts. Each host supplies its pool and lease settings.</summary>
internal abstract partial class WorkflowKernel
{
    private readonly ConcurrentDictionary<string, (WorkflowPendingLimits Pending, AllocationLimits Allocation)?> registeredPools =
        new(StringComparer.Ordinal);
    private long nonFusedCheckpointWriteCount;
    private long firstPureFusedStartUtcTicks;

    internal long NonFusedCheckpointWriteCount => Volatile.Read(ref this.nonFusedCheckpointWriteCount);

    internal void RecordNonFusedCheckpointWrite() => Interlocked.Increment(ref this.nonFusedCheckpointWriteCount);

    internal void RecordPureFusedStartTimestamp(DateTimeOffset startedAtUtc)
    {
        if (Volatile.Read(ref this.firstPureFusedStartUtcTicks) != 0 ||
            Volatile.Read(ref this.nonFusedCheckpointWriteCount) != 0)
        {
            return;
        }

        long ticks = startedAtUtc.UtcDateTime.Ticks;
        if (ticks > 0)
        {
            _ = Interlocked.CompareExchange(ref this.firstPureFusedStartUtcTicks, ticks, 0);
        }
    }

    internal bool TryGetFirstPureFusedStartUtc(out DateTimeOffset startedAtUtc)
    {
        long ticks = Volatile.Read(ref this.firstPureFusedStartUtcTicks);
        if (ticks > 0)
        {
            startedAtUtc = new DateTimeOffset(ticks, TimeSpan.Zero);
            return true;
        }

        startedAtUtc = default;
        return false;
    }

    protected abstract NpgsqlDataSource DataSource { get; }

    protected abstract string DefaultPool { get; }

    protected abstract TimeSpan StepLeaseDuration { get; }

    protected virtual string ServiceSchema => string.Empty;

    protected virtual string VirtualPolicy => "fifo:1";

    protected virtual bool PrefixGenerationScope => true;

    protected virtual int InProcessStartTargetWaitMicroseconds => 0;

    protected virtual bool SignalLoadedStartBatches => false;

    protected virtual int InProcessRoundCapMilliseconds => LaneRoundCapMilliseconds;

    protected virtual int EffectiveLowDepthBypassThreshold => LaneRoundMinimumStarts;

    protected virtual int EffectiveRoundCouplingMinimumStarts => LaneRoundMinimumStarts;

    protected abstract string SerializeCarrierStubPayload(string workflowName, int workflowVersion);

    /// <summary>
    /// Takes a clock sample that a kernel function returned. A host that plans with the database clock (U-16) keeps the
    /// newest sample and the monotonic time since then, so its recorded instant of a plan does not follow the host clock.
    /// </summary>
    /// <param name="at">The <c>clock_timestamp()</c> sample of the function.</param>
    protected virtual void ObserveDatabaseTime(DateTimeOffset at)
    {
    }

    internal sealed class QueueFullException(string pool, string tenant)
        : InvalidOperationException($"Workflow queue capacity reached for pool '{pool}' and tenant '{tenant}'.")
    {
        internal string Pool { get; } = pool;

        internal string Tenant { get; } = tenant;
    }

    internal void RegisterPool(
        string pool,
        WorkflowPendingLimits? pendingLimits = null,
        AllocationLimits? allocationLimits = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        (WorkflowPendingLimits, AllocationLimits)? custom = pendingLimits is { } p && allocationLimits is { } a
            ? (p, a)
            : null;
        this.registeredPools[pool] = custom;
    }

    internal IReadOnlyList<string> GetRegisteredPools()
    {
        if (this.registeredPools.IsEmpty)
        {
            return [this.DefaultPool];
        }

        var pools = new List<string>(1 + this.registeredPools.Count) { this.DefaultPool };
        foreach (var pair in this.registeredPools)
        {
            if (!string.Equals(pair.Key, this.DefaultPool, StringComparison.Ordinal))
            {
                pools.Add(pair.Key);
            }
        }

        pools.Sort(StringComparer.Ordinal);
        return pools;
    }

    internal bool TryGetRegisteredPoolLimits(
        string pool,
        out WorkflowPendingLimits pendingLimits,
        out AllocationLimits allocationLimits)
    {
        if (this.registeredPools.TryGetValue(pool, out var limits) && limits is { } pair)
        {
            pendingLimits = pair.Pending;
            allocationLimits = pair.Allocation;
            return true;
        }

        pendingLimits = default;
        allocationLimits = default;
        return false;
    }

    internal readonly record struct Run(
        string WorkflowName,
        int WorkflowVersion,
        string Scope,
        string DeploymentId,
        string GraphDigest,
        long Generation)
    {
        /// <summary>
        /// Gets the run of a claimed row as a later snapshot shows it. An operator can move the run to another deployment
        /// and generation after the claim. Its successor and its new children must have the pins of the snapshot, because
        /// the commit checks only the revision of the snapshot.
        /// </summary>
        /// <param name="stored">The snapshot that the plan reads.</param>
        /// <returns>The run with the generation, the deployment and the graph of the snapshot.</returns>
        internal Run PinnedAs(RunSnapshot stored) =>
            this with { Generation = stored.Generation.Value, DeploymentId = stored.DeploymentId, GraphDigest = stored.GraphDigest };
    }

    /// <summary>
    /// Gets or sets how long a lane's queue must stay unchanged before the lane flushes, in microseconds. Zero flushes at
    /// once.
    /// </summary>
    internal static int LanePaceQuietMicroseconds { get; set; } = 50;

    /// <summary>Gets or sets the longest time a lane waits for its queue to fill before it flushes, in microseconds.</summary>
    internal static int LanePaceCapMicroseconds { get; set; } = 1000;

    /// <summary>
    /// Gets or sets the number of starts in a slot-lane flush from which the step lane waits for that flush before it
    /// takes its own batch. Zero turns the wait off.
    /// </summary>
    /// <remarks>
    /// A flush with many starts releases as many first steps when it commits. The step lane waits for it, so one
    /// step-lane flush carries those hand-offs together with the ones it already holds (#533 DR-5).
    /// </remarks>
    internal static int LaneRoundMinimumStarts { get; set; } = 4;

    /// <summary>Gets or sets the default round wait and the recovery cap in milliseconds. Zero disables coupling.</summary>
    internal static int LaneRoundCapMilliseconds { get; set; } = 2;
}
