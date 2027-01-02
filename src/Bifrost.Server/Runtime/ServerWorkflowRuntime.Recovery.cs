// =============================================================================
// <copyright file="ServerWorkflowRuntime.Recovery.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Data;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.ExceptionServices;
using System.Text.Json;
using Bifrost.Concurrency;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Services;
using Npgsql;

namespace Bifrost.Server;

/// <summary>
/// Post-crash, physical PITR, and <c>pg_promote</c> primary-failover recovery sweeper for <see cref="ServerWorkflowRuntime"/>.
/// Reclaims expired or yielded workflow step leases with inline memo hydration, quarantines unconfirmed external
/// effects into <see cref="ServerWorkflowRunStatus.ReviewRequired"/> (<c>I-4</c>), and re-enqueues committed
/// <c>Running</c> workflow checkpoints whose dispatch transaction was interrupted before admission.
/// </summary>
public sealed partial class ServerWorkflowRuntime
{
    private static readonly TimeSpan UnlisteningUnadmittedScanInterval = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan PeriodicUnadmittedSafetyScanInterval = TimeSpan.FromMinutes(5);

    /// <summary>The longest time between two reads of the free places while a queued run waits for one. The read costs no exchange.</summary>
    private static readonly TimeSpan PlaceRecheckInterval = TimeSpan.FromSeconds(1);

    /// <summary>The delay of the sweep after a place becomes free. It limits the sweeps of a pool that stays full.</summary>
    private static readonly TimeSpan PlaceSweepDelay = TimeSpan.FromMilliseconds(15);

    private readonly ConcurrentDictionary<Guid, RecoveredGrant> activeRecoveredTasks = new();
    internal bool HasActiveRecovery => !this.activeRecoveredTasks.IsEmpty;
    internal TimeSpan CheckpointGrace => TimeSpan.FromMilliseconds(Math.Clamp(this.options.StepLeaseDuration.TotalMilliseconds, 250.0, 2000.0));
    internal TimeSpan PlaceRecheckTimeout { get; set; } = PlaceRecheckInterval;
    internal Func<bool>? DropPeerWakeProbe { get; set; }
    internal long PeerPlaceWakeCount => Volatile.Read(ref this.peerPlaceWakeCount);

    private long peerPlaceWakeCount;
    private long nonFusedCheckpointWriteEpoch = 1;
    private long scannedNonFusedCheckpointEpoch;
    private long lastUnadmittedScanTicks = Stopwatch.GetTimestamp();

    [Bifrost.Conventions.TestSeam(Reason = "Read-only inspection of in-memory place-wake epoch counter for wake verification tests.")]
    internal long ReadPlaceWakeEpoch()
    {
        var notifier = PostgresWakeNotifier.Shared(this.dataSource).Notifier;
        long total = 0;
        foreach (var lane in this.lanes)
        {
            total += notifier.ReadEpoch(lane.PlaceWakeKey);
        }

        return total;
    }

    [Bifrost.Conventions.TestSeam(Reason = "Read-only completion counter wait probe for deterministic server integration tests.")]
    internal static Task<long> WaitForDispatcherCompletedCountAsync(
        PostgresWorkDispatcher dispatcher,
        long targetCount,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(dispatcher);
        return dispatcher.WaitForCompletedCountAsync(targetCount, cancellationToken);
    }

    internal async Task WaitForRecoveredTasksAsync(CancellationToken cancellationToken)
    {
        var grants = this.activeRecoveredTasks.Values;
        if (grants.Count == 0)
        {
            return;
        }

        var snapshot = new Task[grants.Count];
        int index = 0;
        foreach (var grant in grants)
        {
            snapshot[index++] = grant.Completion.Task;
        }

        await Task.WhenAll(snapshot).WaitAsync(cancellationToken);
    }

    /// <exception cref="DueWaitNotServedException">The pass is complete, and one due wait stays for a later sweep.</exception>
    internal Task RecoverInFlightWorkflowsAsync(CancellationToken cancellationToken) =>
        this.RecoverInFlightWorkflowsAsync(cancellationToken, pageSize: 64);

    private long lastIdleQueueDrainTicks = Stopwatch.GetTimestamp();

    internal async Task RecoverInFlightWorkflowsAsync(CancellationToken cancellationToken, int pageSize)
    {
        cancellationToken.ThrowIfCancellationRequested();
        int effectivePageSize = Math.Max(1, pageSize);
        bool explicitSweep = !cancellationToken.CanBeCanceled;
        DueWaitNotServedException? unserved = null;
        if (explicitSweep || this.AnyLaneHasQueuedWaiters() || Stopwatch.GetElapsedTime(this.lastWaitScanTicks) >= TimeSpan.FromSeconds(1))
        {
            this.lastWaitScanTicks = Stopwatch.GetTimestamp();
            try
            {
                await this.DrainDueTimedWaitsAsync(cancellationToken, refreshHorizon: true);
            }
            catch (DueWaitNotServedException error)
            {
                unserved = error;
            }
        }

        TimeSpan idleQueueInterval = TimeSpan.FromMilliseconds(
            Math.Clamp(this.options.StepLeaseDuration.TotalMilliseconds * 0.5, 100.0, 2500.0));
        bool idleQueueDue = Stopwatch.GetElapsedTime(Volatile.Read(ref this.lastIdleQueueDrainTicks)) >= idleQueueInterval;
        if (idleQueueDue)
        {
            Volatile.Write(ref this.lastIdleQueueDrainTicks, Stopwatch.GetTimestamp());
        }

        foreach (var lane in this.lanes)
        {
            await this.RecoverKernelLeasesAsync(lane, cancellationToken, effectivePageSize);
            if (lane.Kernel.HasPotentialQueuedWaiters || (lane.Kernel.QueueDeniedStarts && (explicitSweep || idleQueueDue)))
            {
                await this.DrainQueuedKernelRunsAsync(lane, cancellationToken);
            }
        }

        string[] pools = this.RecoverablePools();

        var wakeNotifier = PostgresWakeNotifier.Shared(this.dataSource).Notifier;
        long currentNonFusedEpoch = Volatile.Read(ref this.nonFusedCheckpointWriteEpoch)
            + this.LaneNonFusedCheckpointWrites()
            + NonFusedStagedCheckpointEpoch
            + wakeNotifier.ReadEpoch(UnadmittedCheckpointWakeKey);
        long previouslyScannedEpoch = Volatile.Read(ref this.scannedNonFusedCheckpointEpoch);
        TimeSpan unadmittedFallbackInterval = wakeNotifier.IsListening
            ? PeriodicUnadmittedSafetyScanInterval
            : UnlisteningUnadmittedScanInterval;
        bool periodicUnadmittedDue = Stopwatch.GetElapsedTime(Volatile.Read(ref this.lastUnadmittedScanTicks)) >= unadmittedFallbackInterval;
        bool shouldScanUnadmitted = explicitSweep ||
            this.AdmitThroughAllocatorOnly ||
            currentNonFusedEpoch != previouslyScannedEpoch ||
            periodicUnadmittedDue;

        DateTimeOffset? unadmittedStartedBeforeUtc = null;
        if (shouldScanUnadmitted &&
            !explicitSweep &&
            !this.AdmitThroughAllocatorOnly &&
            !periodicUnadmittedDue &&
            previouslyScannedEpoch == 0 &&
            currentNonFusedEpoch == 1 &&
            this.kernel.TryGetFirstPureFusedStartUtc(out DateTimeOffset firstFusedUtc))
        {
            unadmittedStartedBeforeUtc = firstFusedUtc;
        }

        var (candidates, sawFreshUnadmitted) = await ServerWorkflowStore.ScanRecoverableWorkflowCandidatesAsync(
            this.dataSource,
            pools,
            effectivePageSize,
            shouldScanUnadmitted,
            this.CheckpointGrace,
            unadmittedStartedBeforeUtc,
            cancellationToken);

        foreach (var candidate in candidates)
        {
            await this.ProcessRecoveryCandidateAsync(candidate, cancellationToken);
        }

        if (shouldScanUnadmitted)
        {
            Volatile.Write(ref this.lastUnadmittedScanTicks, Stopwatch.GetTimestamp());
            if (!sawFreshUnadmitted && !this.AdmitThroughAllocatorOnly)
            {
                Interlocked.Exchange(ref this.scannedNonFusedCheckpointEpoch, currentNonFusedEpoch);
            }
        }

        if (unserved is not null)
        {
            ExceptionDispatchInfo.Throw(unserved);
        }
    }

    private async ValueTask ProcessRecoveryCandidateAsync(
        RecoverableWorkflowCandidate candidate,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (candidate.LeaseRecoverable &&
            candidate.InvocationId is { } invocationId &&
            candidate.WorkId is { } workId)
        {
            await this.ProcessLeaseRecoverableCandidateAsync(candidate, invocationId, workId, cancellationToken);
            return;
        }

        if (!string.IsNullOrWhiteSpace(candidate.CheckpointStagedJson) &&
            !string.IsNullOrWhiteSpace(candidate.CheckpointNodeKey) &&
            !string.IsNullOrWhiteSpace(candidate.CheckpointEffectScope) &&
            !string.IsNullOrWhiteSpace(candidate.CheckpointStateJson))
        {
            await this.RecoverUnadmittedCheckpointIsolatedAsync(candidate, cancellationToken);
        }
    }

    private ValueTask ProcessLeaseRecoverableCandidateAsync(
        RecoverableWorkflowCandidate candidate,
        Guid invocationId,
        Guid workId,
        CancellationToken cancellationToken)
    {
        if (this.activeRecoveredTasks.TryGetValue(workId, out var active))
        {
            if (!active.Completion.Task.IsCompleted)
            {
                return ValueTask.CompletedTask;
            }

            this.activeRecoveredTasks.TryRemove(KeyValuePair.Create(workId, active));
        }

        return new ValueTask(this.RecoverExpiredOrYieldedIntentAsync(candidate, invocationId, workId, cancellationToken));
    }

    private async ValueTask RecoverUnadmittedCheckpointIsolatedAsync(
        RecoverableWorkflowCandidate candidate,
        CancellationToken cancellationToken)
    {
        try
        {
            await this.RecoverUnadmittedCheckpointAsync(candidate, cancellationToken);
        }
        catch (Exception error) when (error is InvalidOperationException or JsonException)
        {
            CheckpointReconstructionDeferred(
                this.Logger,
                candidate.Tenant,
                candidate.WorkflowName,
                candidate.WorkflowVersion,
                candidate.Scope,
                error);
        }
    }

    /// <summary>
    /// Takes over kernel leases that expired or whose yield time passed, and runs their steps (#533 DR-10).
    /// </summary>
    /// <remarks>
    /// The store takes each lease over in place: it sets a new lease id on the run row and leaves the slot row, so the
    /// pool place does not move. The step is rebuilt from the run row. A run with a kernel lease never has an effect
    /// permit, because a permit first gives the run a carrier lease; this path therefore needs no quarantine test.
    /// A run row that has no step to run gets no resident payload: its grant finds none and gives the pool place
    /// back. The attempt count of the store seeds the count in memory, and the executor adds one for the attempt it
    /// starts. Each served pool takes over the leases of its own steps, with its own kernel, and runs them in its own
    /// lanes (DR-12).
    /// </remarks>
    private async Task RecoverKernelLeasesAsync(ServerPoolLane lane, CancellationToken cancellationToken, int pageSize)
    {
        _ = await lane.Kernel.ClaimExpiredLeasesAsync(
            cancellationToken,
            pageSize,
            (owner: this, cancellationToken, lane),
            onClaimed: static (state, step) =>
            {
                var grant = step.Grant;
                grant.ResidentPayload = state.owner.TryHydrateClaimedKernelStepPayload(step, hydratePriorMemos: true);
                Guid leaseId = grant.Lease!.LeaseId;
                state.owner.StartRecoveredGrantTask(leaseId, grant, leaseId, state.cancellationToken, state.lane);
            });
    }

    /// <summary>Gets the number of checkpoints that the lanes of all served pools wrote with no fused dispatch.</summary>
    private long LaneNonFusedCheckpointWrites()
    {
        long total = 0;
        foreach (var lane in this.lanes)
        {
            total += lane.Kernel.NonFusedCheckpointWriteCount;
        }

        return total;
    }

    /// <summary>Tells if a served pool may have a queued step or start that waits for a place.</summary>
    private bool AnyLaneHasQueuedWaiters()
    {
        foreach (var lane in this.lanes)
        {
            if (lane.Kernel.HasPotentialQueuedWaiters)
            {
                return true;
            }
        }

        return false;
    }

    private enum QueuedClaimFollowUp
    {
        None,
        MoreWorkReady,
        LocalSlotsFull,
        DatabaseCapacityBlocked,
    }

    /// <summary>
    /// Claims the queued steps of one served pool, up to the free places of its dispatcher, with the limits of that pool,
    /// and runs them on its dispatcher (DR-12). When a full page leaves local places free, the next sweep runs after
    /// <see cref="PlaceSweepDelay"/>; when local or peer places ended the claim, the next free place sweeps again.
    /// </summary>
    private async Task DrainQueuedKernelRunsAsync(ServerPoolLane lane, CancellationToken cancellationToken)
    {
        if (this.AdmitThroughAllocatorOnly)
        {
            return;
        }

        long placeEpoch = PostgresWakeNotifier.Shared(this.dataSource).Notifier.ReadEpoch(lane.PlaceWakeKey);
        switch (await this.ClaimQueuedKernelRunsAsync(lane, cancellationToken))
        {
            case QueuedClaimFollowUp.MoreWorkReady:
                lane.Kernel.EnsurePotentialQueuedWaiters();
                this.ArmLocalWakeTimer(this.clock.GetUtcNow() + PlaceSweepDelay, notifyPeers: false);
                break;
            case QueuedClaimFollowUp.LocalSlotsFull:
                this.SweepWhenPlaceFrees(lane, placeEpoch, waitForPeerWake: false);
                break;
            case QueuedClaimFollowUp.DatabaseCapacityBlocked:
                this.SweepWhenPlaceFrees(lane, placeEpoch, waitForPeerWake: true);
                break;
        }
    }

    /// <summary>Claims queued steps for the free places of the dispatcher and starts them.</summary>
    /// <returns>
    /// The follow-up required: <see cref="QueuedClaimFollowUp.MoreWorkReady"/> when a full claim page leaves local places
    /// free, <see cref="QueuedClaimFollowUp.LocalSlotsFull"/> when local places are exhausted,
    /// <see cref="QueuedClaimFollowUp.DatabaseCapacityBlocked"/> when runnable queued rows remain blocked by another
    /// host's database capacity, or <see cref="QueuedClaimFollowUp.None"/> when the queue has no runnable work.
    /// </returns>
    private async Task<QueuedClaimFollowUp> ClaimQueuedKernelRunsAsync(ServerPoolLane lane, CancellationToken cancellationToken)
    {
        int freeSlots = lane.Dispatcher.AvailableDirectSlots;
        if (freeSlots == 0)
        {
            return QueuedClaimFollowUp.LocalSlotsFull;
        }

        int claimLimit = freeSlots < 0 ? 64 : Math.Min(64, freeSlots);
        using var reservation = freeSlots > 0 ? lane.Dispatcher.ReserveDirectSlots(claimLimit) : default;
        if (freeSlots > 0)
        {
            if (reservation.IsEmpty)
            {
                return QueuedClaimFollowUp.LocalSlotsFull;
            }

            claimLimit = reservation.Count;
        }

        var claimed = await lane.Kernel.ClaimQueuedLeasesAsync(
            lane.PendingLimits,
            lane.AllocationLimits,
            claimLimit,
            cancellationToken);
        lane.Kernel.RecordQueuedStartsClaimed(claimed.Count(static step => step.Attempt == 0));
        foreach (var step in claimed)
        {
            await ProcessStepAsync(lane, cancellationToken, reservation, step);
        }

        if (claimed.Count >= claimLimit)
        {
            return lane.Dispatcher.AvailableDirectSlots == 0
                ? QueuedClaimFollowUp.LocalSlotsFull
                : QueuedClaimFollowUp.MoreWorkReady;
        }

        int waitersSnapshot = lane.Kernel.ReadPotentialQueuedWaiters();
        if (claimed.Count > 0 || waitersSnapshot <= 0)
        {
            return QueuedClaimFollowUp.None;
        }

        if (await lane.Kernel.HasRunnableQueuedWorkAsync(lane.Name, cancellationToken))
        {
            return QueuedClaimFollowUp.DatabaseCapacityBlocked;
        }

        _ = lane.Kernel.TryClearPotentialQueuedWaiters(waitersSnapshot);
        return QueuedClaimFollowUp.None;

        async ValueTask ProcessStepAsync(
            ServerPoolLane lane,
            CancellationToken cancellationToken,
            Durable.Workflow.SlotReservation reservation,
            WorkflowKernel.RecoveredStep step)
        {
            step.Grant.ResidentPayload = this.TryHydrateClaimedKernelStepPayload(step, hydratePriorMemos: step.Attempt > 0);
            if (!reservation.IsEmpty)
            {
                await TryDispatchReservedDirectGrantAsync(lane, cancellationToken, reservation, step);
                return;
            }

            if (step.Grant.Lease is { } directLease)
            {
                this.StartRecoveredGrantTask(directLease.LeaseId, step.Grant, directLease.LeaseId, cancellationToken, lane);
            }

            async ValueTask TryDispatchReservedDirectGrantAsync(
                ServerPoolLane lane,
                CancellationToken cancellationToken,
                Durable.Workflow.SlotReservation reservation,
                WorkflowKernel.RecoveredStep step)
            {
                if (lane.Dispatcher.TryDispatchReservedDirectGrant(reservation, step.Grant))
                {
                    return;
                }

                if (this.Drain is { IsAccepting: false })
                {
                    await lane.Kernel.ReleaseUnusedKernelLeaseAsync(step.Grant);
                }
                else if (step.Grant.Lease is { } recoveredLease)
                {
                    this.StartRecoveredGrantTask(recoveredLease.LeaseId, step.Grant, recoveredLease.LeaseId, cancellationToken, lane);
                }
            }
        }
    }

    /// <summary>
    /// Keeps the hint of the queued runs that a sweep left because no local or database place was free. One wait per pool
    /// watches the local dispatcher when local places are full, or the peer place-release notification on
    /// <see cref="PostgresWakeNotifier"/> when another host holds the pool capacity.
    /// </summary>
    private void SweepWhenPlaceFrees(ServerPoolLane lane, long observedPlaceEpoch, bool waitForPeerWake)
    {
        if (!lane.Kernel.HasPotentialQueuedWaiters || !lane.TryBeginPlaceWait())
        {
            return;
        }

        if (!this.Detached.Run(
            (Owner: this, Lane: lane, ObservedPlaceEpoch: observedPlaceEpoch, WaitForPeerWake: waitForPeerWake),
            static (state, _) => state.Owner.SweepAfterPlaceReleaseAsync(state.Lane, state.ObservedPlaceEpoch, state.WaitForPeerWake)))
        {
            lane.EndPlaceWait();
        }
    }

    private async Task SweepAfterPlaceReleaseAsync(ServerPoolLane lane, long observedPlaceEpoch, bool waitForPeerWake)
    {
        CancellationToken stopToken = this.resources.StopToken;
        bool wokenByPeer = await this.WaitForPlaceReleaseAsync(lane, observedPlaceEpoch, waitForPeerWake, stopToken);
        lane.EndPlaceWait();
        if (wokenByPeer)
        {
            Interlocked.Increment(ref this.peerPlaceWakeCount);
        }

        if (!lane.Kernel.HasPotentialQueuedWaiters)
        {
            return;
        }

        var wakeAt = wokenByPeer ? this.clock.GetUtcNow() : this.clock.GetUtcNow() + PlaceSweepDelay;
        this.ArmLocalWakeTimer(wakeAt, notifyPeers: false);
    }

    private async Task<bool> WaitForPlaceReleaseAsync(
        ServerPoolLane lane,
        long observedPlaceEpoch,
        bool waitForPeerWake,
        CancellationToken stopToken)
    {
        if (stopToken.IsCancellationRequested || !lane.Kernel.HasPotentialQueuedWaiters)
        {
            return false;
        }

        if (waitForPeerWake && lane.Dispatcher.AvailableDirectSlots != 0)
        {
            var notifier = PostgresWakeNotifier.Shared(this.dataSource).Notifier;
            bool notified = await notifier.WaitForWakeAsync(lane.PlaceWakeKey, observedPlaceEpoch, this.PlaceRecheckTimeout, stopToken);
            if (notified && this.DropPeerWakeProbe?.Invoke() == true)
            {
                return await notifier.WaitForWakeAsync(lane.PlaceWakeKey, notifier.ReadEpoch(lane.PlaceWakeKey), this.PlaceRecheckTimeout, stopToken);
            }

            return notified;
        }

        while (!stopToken.IsCancellationRequested &&
               lane.Kernel.HasPotentialQueuedWaiters &&
               lane.Dispatcher.AvailableDirectSlots == 0)
        {
            await lane.Dispatcher.WaitForDirectSlotReleaseAsync(this.PlaceRecheckTimeout, stopToken);
        }

        return false;
    }

    private long lastWaitScanTicks;

    /// <summary>Serves the due waits and the queued steps of each served pool. One sweep of the host runs at a time.</summary>
    /// <param name="cancellationToken">A token that stops the sweep.</param>
    /// <param name="refreshHorizon">True arms the wake timer for the next due wait.</param>
    /// <returns>A task that completes when the sweep is done, or at once when another sweep of this host runs.</returns>
    /// <exception cref="DueWaitNotServedException">The sweep is done and served each other wait, but not this one.</exception>
    internal async Task DrainDueTimedWaitsAsync(CancellationToken cancellationToken, bool refreshHorizon = true)
    {
        if (Volatile.Read(ref this.resources.TimersDisposed) ||
            cancellationToken.IsCancellationRequested ||
            this.Drain is { IsAccepting: false })
        {
            return;
        }

        Interlocked.Exchange(ref this.pendingTimedResweep, 1);
        do
        {
            try
            {
                if (await this.SweepDueWaitsAsync(cancellationToken, refreshHorizon))
                {
                    return;
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return;
            }
            catch (ObjectDisposedException) when (Volatile.Read(ref this.resources.TimersDisposed))
            {
                return;
            }
        }
        while (Volatile.Read(ref this.pendingTimedResweep) != 0 &&
               !Volatile.Read(ref this.resources.TimersDisposed) &&
               !cancellationToken.IsCancellationRequested);
    }

    private async ValueTask<bool> SweepDueWaitsAsync(CancellationToken cancellationToken, bool refreshHorizon)
    {
        using var sweep = this.Drain is null ? null : await this.Drain.BeginSweepAsync(cancellationToken);
        if (Volatile.Read(ref this.resources.TimersDisposed) ||
            cancellationToken.IsCancellationRequested ||
            (this.Drain is not null && sweep is null))
        {
            Interlocked.Exchange(ref this.pendingTimedResweep, 0);
            return true;
        }

        Exception? unserved = null;
        bool anyAcquired = false;
        do
        {
            Interlocked.Exchange(ref this.pendingTimedResweep, 0);
            var (roundAcquired, roundFailure) = await this.SweepAllLanesOnceAsync(refreshHorizon, cancellationToken);
            anyAcquired |= roundAcquired;
            unserved ??= roundFailure;
            if (refreshHorizon && roundAcquired && !Volatile.Read(ref this.resources.TimersDisposed))
            {
                this.ArmAggregatedWakeHorizon();
            }
        }
        while (anyAcquired &&
               Volatile.Read(ref this.pendingTimedResweep) != 0 &&
               !Volatile.Read(ref this.resources.TimersDisposed) &&
               !cancellationToken.IsCancellationRequested);

        if (unserved is not null)
        {
            throw new DueWaitNotServedException(unserved);
        }

        return !anyAcquired;
    }

    private async ValueTask<(bool AnyAcquired, Exception? Failure)> SweepAllLanesOnceAsync(
        bool refreshHorizon,
        CancellationToken cancellationToken)
    {
        if (this.lanes.Length == 1)
        {
            return await this.SweepSingleLaneDueWaitsAsync(this.lanes[0], refreshHorizon, cancellationToken);
        }

        var tasks = new Task<(bool Acquired, Exception? Failure)>[this.lanes.Length];
        for (int i = 0; i < this.lanes.Length; i++)
        {
            tasks[i] = this.SweepSingleLaneDueWaitsAsync(this.lanes[i], refreshHorizon, cancellationToken).AsTask();
        }

        var results = await Task.WhenAll(tasks);
        bool anyAcquired = false;
        Exception? unserved = null;
        for (int i = 0; i < results.Length; i++)
        {
            anyAcquired |= results[i].Acquired;
            unserved ??= results[i].Failure;
        }

        return (anyAcquired, unserved);
    }

    private async ValueTask<(bool Acquired, Exception? Failure)> SweepSingleLaneDueWaitsAsync(
        ServerPoolLane lane,
        bool refreshHorizon,
        CancellationToken cancellationToken)
    {
        if (!this.resources.PoolSweeps.TryAcquire(lane.Name, out var acquired))
        {
            return (false, null);
        }

        using var lease = acquired;
        var (failure, horizon) = await this.DrainDueSleepsCoreAsync(lane, cancellationToken);
        bool drainedQueue = false;
        if (lane.Kernel.HasPotentialQueuedWaiters || lane.RetryDue)
        {
            await this.DrainQueuedKernelRunsAsync(lane, cancellationToken);
            drainedQueue = true;
        }

        if (refreshHorizon && !Volatile.Read(ref this.resources.TimersDisposed))
        {
            await this.UpdateLaneWakeHorizonAsync(lane, horizon, drainedQueue, cancellationToken);
        }

        return (true, failure);
    }

    /// <summary>
    /// A sweep served its other due waits and could not serve one, for example because the worker of its deployment is
    /// down. The wait keeps its row, and a sweep claims it again when this claim ends.
    /// </summary>
    internal sealed class DueWaitNotServedException(Exception cause)
        : InvalidOperationException("The server could not serve a due wait. A sweep claims it again when its claim ends.", cause);

    /// <summary>
    /// Claims the due wakes of one served pool and serves each page. A claim is its own commit, so no lock is held
    /// while a worker evaluates, and each timer input commits with the successor of its run. Each pool claims only its
    /// own timed waits (DR-12) and returns the trailing horizon reported by <c>claim_due_waits_v2</c>.
    /// </summary>
    /// <returns>The first failure of an item that stays for a later sweep, and the last observed pool wake horizon.</returns>
    private async Task<(Exception? Unserved, WorkflowKernel.TimedHorizon? Horizon)> DrainDueSleepsCoreAsync(
        ServerPoolLane lane,
        CancellationToken cancellationToken)
    {
        const int PageSize = 256;
        Exception? unserved = null;
        WorkflowKernel.TimedHorizon? lastHorizon = null;
        while (!cancellationToken.IsCancellationRequested)
        {
            var page = await lane.Kernel.ClaimDueWaitsWithHorizonAsync(lane.Name, PageSize, [], [], cancellationToken);
            lastHorizon = page.Horizon;
            if (page.Items.Count == 0)
            {
                break;
            }

            var waitPage = new DueWaitPage(this, cancellationToken);
            await waitPage.ServeAsync(page.Items);
            unserved ??= waitPage.Unserved;
            if (page.Items.Count < PageSize)
            {
                break;
            }
        }

        return (unserved, lastHorizon);
    }

    private async ValueTask UpdateLaneWakeHorizonAsync(
        ServerPoolLane lane,
        WorkflowKernel.TimedHorizon? claimedHorizon,
        bool drainedQueue,
        CancellationToken cancellationToken)
    {
        DateTimeOffset now = this.clock.GetUtcNow();
        DateTimeOffset? candidate = claimedHorizon?.DueAt;
        if (claimedHorizon is null || (drainedQueue && candidate is { } priorDue && priorDue <= now))
        {
            candidate = await lane.Kernel.ReadEarliestDueWakeAsync(lane.Name, cancellationToken);
        }

        if (candidate is not { } laneDue)
        {
            lane.Kernel.ClearPotentialTimedWaits();
            lane.RetryDue = false;
            lane.KnownWakeHorizon = null;
            return;
        }

        lane.Kernel.RecordTimedWaitParked();
        bool due = laneDue <= now;
        if (due && !lane.RetryDue)
        {
            Interlocked.Exchange(ref this.pendingTimedResweep, 1);
        }

        lane.RetryDue = due;
        lane.KnownWakeHorizon = laneDue;
    }

    /// <summary>
    /// Arms the one wake timer of the host at the earliest due wake of the served pools from their in-memory horizons.
    /// A wake that is due after the sleeps of its pool were claimed is a delayed retry, so the sweep runs once more and
    /// claims from the queue of that pool too. A retry that finds no free place stays due, and the host then looks again less often.
    /// </summary>
    private void ArmAggregatedWakeHorizon()
    {
        DateTimeOffset now = this.clock.GetUtcNow();
        bool retryWaits = false;
        DateTimeOffset? earliest = null;
        for (int i = 0; i < this.lanes.Length; i++)
        {
            var lane = this.lanes[i];
            if (lane.KnownWakeHorizon is not { } laneDue)
            {
                continue;
            }

            retryWaits |= laneDue <= now && lane.RetryDue;
            earliest = earliest is { } known && known <= laneDue ? known : laneDue;
        }

        if (earliest is not { } dueAt)
        {
            return;
        }

        DateTimeOffset target = WakeHorizonPolicy.AfterSweep(dueAt, now, retryWaits);
        this.ArmLocalWakeTimer(target, notifyPeers: false);
    }

    private void StartRecoveredGrantTask(
        Guid taskKey,
        AllocatedWorkGrant grant,
        Guid initialLeaseId,
        CancellationToken cancellationToken,
        ServerPoolLane? lane = null)
    {
        var execution = new RecoveredGrant(this, taskKey, lane ?? this.defaultLane, grant, initialLeaseId, cancellationToken);
        this.activeRecoveredTasks[taskKey] = execution;
        if (!this.Detached.Run(execution, static (recovered, _) => recovered.RunAsync()))
        {
            execution.Finish();
        }
    }

    /// <summary>Registers a recovered lease before starting it. Replacing a lease cannot remove its replacement.</summary>
    private sealed class RecoveredGrant(
        ServerWorkflowRuntime owner,
        Guid taskKey,
        ServerPoolLane lane,
        AllocatedWorkGrant grant,
        Guid initialLeaseId,
        CancellationToken cancellationToken)
    {
        public TaskCompletionSource Completion { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async Task RunAsync()
        {
            try
            {
                await owner.RunRecoveredGrantAsync(lane, grant, initialLeaseId, cancellationToken);
            }
            catch (OperationCanceledException error) when (cancellationToken.IsCancellationRequested || error.CancellationToken.IsCancellationRequested)
            {
                this.Completion.TrySetCanceled(error.CancellationToken);
            }
            catch (Exception error)
            {
                this.Completion.TrySetException(error);
                this.Finish();
                StepFaulted(owner.Logger, grant.InvocationId, this.Completion.Task.Exception);
                return;
            }

            this.Finish();
        }

        public void Finish()
        {
            owner.activeRecoveredTasks.TryRemove(KeyValuePair.Create(taskKey, this));
            this.Completion.TrySetResult();
        }
    }

    internal DispatchedGrantPayload? TryHydrateClaimedKernelStepPayload(
        Bifrost.Durable.Workflow.Kernel.WorkflowKernel.RecoveredStep step,
        bool hydratePriorMemos)
    {
        var (workflowName, workflowVersion, scope, deploymentId, graphDigest, generation) = step.Run;
        var (currentNode, effectScope, revision) = (step.CurrentNode, step.EffectScope, step.Revision);
        Guid invocationId = step.Grant.InvocationId;
        var state = DeserializeStoredStateEnvelope(step.StateJson);
        var loops = JsonSerializer.Deserialize<Dictionary<string, int>>(step.LoopsJson, WireOptions)
            ?? new Dictionary<string, int>(StringComparer.Ordinal);
        bool needsProgramInput = false;
        var staged = step.StagedJson is { } json
            ? DeserializeStoredStagedDispatch(json, state?.Payload, out needsProgramInput, hasState: state is not null)
            : null;
        if (currentNode is null || state is null || staged is null)
        {
            return state is not null && ServerProgramPlanner.IsProgramDeployment(deploymentId)
                ? RestingPayload(step.Run, currentNode, revision, state, loops)
                : null;
        }

        return new DispatchedGrantPayload
        {
            Kind = "workflow-step",
            DeploymentId = deploymentId,
            GraphDigest = graphDigest,
            WorkflowName = workflowName,
            WorkflowVersion = workflowVersion,
            WorkflowScope = scope,
            Generation = generation,
            JobName = staged.JobName,
            JobVersion = staged.JobVersion,
            OperationKey = staged.OperationKey,
            RequestSchemaId = staged.RequestSchemaId,
            EffectScope = effectScope ?? invocationId.ToString("N"),
            HydratePriorMemos = hydratePriorMemos,
            Input = ToJsonElement(staged.Request),
            NeedsProgramInputReconstruction = needsProgramInput,
            AdmissionDeadlineUtc = AuthoredDeadlineOf(deploymentId, staged),
            Rollback = RollbackStepOf(step.StagedJson),
            ContinuationContext = new StepContinuationContextV1
            {
                WorkflowName = workflowName,
                WorkflowVersion = workflowVersion,
                Scope = scope,
                DeploymentId = deploymentId,
                GraphDigest = graphDigest,
                CurrentNode = currentNode,
                ExpectedRunRevision = revision,
                CurrentState = state,
                LoopIterations = loops,
            },
        };
    }

    private async ValueTask<AllocationLease?> TryRotateStepLeaseForRetryAsync(
        string tenant,
        Guid workId,
        Guid currentLeaseId,
        string payloadJson,
        DispatchedGrantPayload? workflowPayload,
        CancellationToken cancellationToken)
    {
        Guid nextLeaseId = Guid.CreateVersion7();
        string? wfName = null;
        int wfVersion = 0;
        string? wfScope = null;
        long wfGeneration = 0;
        if (workflowPayload is { WorkflowName: { } candidateName } &&
            (workflowPayload.WorkflowScope ?? workflowPayload.ContinuationContext?.Scope) is { } candidateScope)
        {
            wfName = candidateName;
            wfVersion = workflowPayload.EffectiveWorkflowVersion;
            wfScope = candidateScope;
            wfGeneration = Math.Max(1L, workflowPayload.EffectiveGeneration);
        }

        return await ServerWorkflowStore.TryRotateStepLeaseForRetryAsync(
            this.dataSource,
            tenant,
            workId,
            currentLeaseId,
            nextLeaseId,
            this.options.StepLeaseDuration,
            payloadJson,
            wfName,
            wfVersion,
            wfScope,
            wfGeneration,
            cancellationToken);
    }

    private async Task RecoverExpiredOrYieldedIntentAsync(
        RecoverableWorkflowCandidate candidate,
        Guid invocationId,
        Guid workId,
        CancellationToken cancellationToken)
    {
        bool wasEmptyPayload = string.IsNullOrWhiteSpace(candidate.IntentPayloadJson);
        DispatchedGrantPayload? parsed;
        if (wasEmptyPayload)
        {
            parsed = new DispatchedGrantPayload
            {
                Kind = "workflow-step",
                WorkflowName = candidate.WorkflowName,
                WorkflowVersion = candidate.WorkflowVersion,
                WorkflowScope = candidate.Scope,
                DeploymentId = candidate.DeploymentId,
                GraphDigest = candidate.GraphDigest,
                Generation = candidate.Generation,
            };
        }
        else
        {
            try
            {
                parsed = DeserializeAndHydrateGrantPayload(candidate.IntentPayloadJson!, invocationId, candidate.Scope);
            }
            catch (JsonException)
            {
                return;
            }
        }

        if (parsed is null)
        {
            return;
        }

        if (string.Equals(parsed.Kind, "workflow-step", StringComparison.Ordinal))
        {
            var checkpoint = RestoreCheckpoint(candidate, invocationId, parsed);
            if (wasEmptyPayload && checkpoint is null)
            {
                return;
            }

            parsed = checkpoint ?? parsed;
        }

        string updatedPayload;
        if (wasEmptyPayload)
        {
            updatedPayload = string.Empty;
        }
        else
        {
            var compactRecovered = CreateCompactGrantPayload(
                kind: parsed.Kind,
                deploymentId: parsed.DeploymentId,
                graphDigest: parsed.EffectiveGraphDigest,
                workflowName: parsed.WorkflowName,
                workflowVersion: parsed.EffectiveWorkflowVersion,
                workflowScope: parsed.WorkflowScope,
                generation: parsed.EffectiveGeneration,
                jobName: parsed.JobName,
                jobVersion: parsed.JobVersion,
                operationKey: parsed.OperationKey,
                requestSchemaId: parsed.RequestSchemaId,
                effectScope: parsed.EffectScope,
                hydratePriorMemos: true,
                input: parsed.Input,
                continuationContext: parsed.ContinuationContext,
                invocationId: invocationId,
                intentScope: candidate.Scope) with
            {
                WorkflowStart = parsed.WorkflowStart,
                Rollback = parsed.Rollback,
                NeedsProgramInputReconstruction = parsed.NeedsProgramInputReconstruction,
            };
            updatedPayload = JsonSerializer.Serialize(compactRecovered, WireOptions);
        }

        Guid newLeaseId = Guid.CreateVersion7();
        var claimResult = await ServerWorkflowStore.TryClaimOrQuarantineRecoveredIntentAsync(
            this.dataSource,
            candidate,
            invocationId,
            workId,
            newLeaseId,
            this.options.StepLeaseDuration,
            updatedPayload,
            cancellationToken);
        if (claimResult.Kind == ServerWorkflowStore.RecoveredIntentClaimKind.Quarantined)
        {
            this.PulseAttachWaiters(candidate.Tenant, candidate.WorkflowName, candidate.WorkflowVersion, candidate.Scope);
            return;
        }

        if (claimResult.Kind != ServerWorkflowStore.RecoveredIntentClaimKind.Claimed)
        {
            return;
        }

        var grant = new AllocatedWorkGrant(
            candidate.Tenant,
            invocationId,
            workId,
            claimResult.AdmittedAt,
            new AllocationLease(workId, newLeaseId, claimResult.ExpiresAt, updatedPayload))
        {
            ResidentPayload = wasEmptyPayload ? parsed : null,
            RecoveredAttempt = claimResult.RecoveredAttempt,
        };

        this.StartRecoveredGrantTask(workId, grant, newLeaseId, cancellationToken, this.LaneOf(candidate.IntentPool));

        static DispatchedGrantPayload? RestoreCheckpoint(RecoverableWorkflowCandidate candidate, Guid invocationId, DispatchedGrantPayload parsed)
        {
            if (string.IsNullOrWhiteSpace(candidate.CheckpointStagedJson) ||
                string.IsNullOrWhiteSpace(candidate.CheckpointStateJson) ||
                string.IsNullOrWhiteSpace(candidate.CheckpointNodeKey))
            {
                return null;
            }

            var state = DeserializeStoredStateEnvelope(candidate.CheckpointStateJson);
            var staged = DeserializeStoredStagedDispatch(candidate.CheckpointStagedJson, state?.Payload, out bool needsProgramInput, hasState: state is not null);
            var loops = !string.IsNullOrWhiteSpace(candidate.CheckpointLoopsJson)
                ? JsonSerializer.Deserialize<Dictionary<string, int>>(candidate.CheckpointLoopsJson, WireOptions) ?? new Dictionary<string, int>(StringComparer.Ordinal)
                : new Dictionary<string, int>(StringComparer.Ordinal);
            if (staged is null || state is null)
            {
                return null;
            }

            return parsed with
            {
                DeploymentId = candidate.DeploymentId,
                GraphDigest = candidate.GraphDigest,
                WorkflowName = candidate.WorkflowName,
                WorkflowVersion = candidate.WorkflowVersion,
                WorkflowScope = candidate.Scope,
                Generation = candidate.Generation,
                JobName = staged.JobName,
                JobVersion = staged.JobVersion,
                OperationKey = staged.OperationKey,
                RequestSchemaId = staged.RequestSchemaId,
                EffectScope = candidate.CheckpointEffectScope ?? invocationId.ToString("N"),
                HydratePriorMemos = true,
                Input = ToJsonElement(staged.Request),
                NeedsProgramInputReconstruction = needsProgramInput,
                Rollback = RollbackStepOf(candidate.CheckpointStagedJson),
                ContinuationContext = new StepContinuationContextV1
                {
                    WorkflowName = candidate.WorkflowName,
                    WorkflowVersion = candidate.WorkflowVersion,
                    Scope = candidate.Scope,
                    DeploymentId = candidate.DeploymentId,
                    GraphDigest = candidate.GraphDigest,
                    CurrentNode = candidate.CheckpointNodeKey,
                    ExpectedRunRevision = candidate.Revision,
                    CurrentState = state,
                    LoopIterations = loops,
                },
            };
        }
    }

    /// <summary>
    /// Gives the pools whose expired and unadmitted work the recovery sweep of this host scans: the pools of the default
    /// kernel and every other pool that this host serves (DR-12, task 5.5). Work in a served pool is run in the lane of
    /// that pool, so a step that a stopped peer held in an extra pool has a recovery path on each standby.
    /// </summary>
    private string[] RecoverablePools()
    {
        var registered = this.kernel.GetRegisteredPools();
        return this.lanes.Length == 1
            ? [.. registered]
            : [.. registered.Concat(this.ServedPools).Distinct(StringComparer.Ordinal)];
    }

    private async Task RunRecoveredGrantAsync(
        ServerPoolLane lane,
        AllocatedWorkGrant grant,
        Guid initialLeaseId,
        CancellationToken cancellationToken)
    {
        AllocationOutcome outcome;
        try
        {
            outcome = await this.ExecuteLaneGrantAsync(lane, grant, cancellationToken, fromDispatcherWorker: false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return;
        }

        if (grant.CompletedInline || outcome.Kind == AllocationOutcomeKind.None)
        {
            return;
        }

        var (doneWorkId, doneLeaseId) = grant.ActiveLeaseOverride ?? (grant.WorkId, initialLeaseId);
        short kindCode = (short)outcome.Kind;
        string? resultRef = outcome.Kind == AllocationOutcomeKind.Succeeded
            ? (string.IsNullOrEmpty(outcome.ResultReference) ? "{}" : outcome.ResultReference)
            : null;
        string? reason = outcome.Kind == AllocationOutcomeKind.Succeeded
            ? null
            : (string.IsNullOrWhiteSpace(outcome.Reason) ? "RecoveredStepFailed" : outcome.Reason);

        await ServerWorkflowStore.CompleteRecoveredIntentAsync(
            this.dataSource,
            grant.Tenant,
            doneWorkId,
            doneLeaseId,
            kindCode,
            resultRef,
            reason);
    }

    private async Task RecoverUnadmittedCheckpointAsync(
        RecoverableWorkflowCandidate candidate,
        CancellationToken cancellationToken)
    {
        var stateEnvelope = DeserializeStoredStateEnvelope(candidate.CheckpointStateJson!);
        var staged = DeserializeStoredStagedDispatch(candidate.CheckpointStagedJson!, stateEnvelope?.Payload, out bool needsProgramInput, hasState: stateEnvelope is not null);
        if (staged is null || stateEnvelope is null)
        {
            return;
        }

        if (needsProgramInput)
        {
            staged = await this.ReconstructProgramStagedDispatchAsync(
                candidate.Tenant,
                candidate.DeploymentId,
                candidate.GraphDigest,
                candidate.WorkflowName,
                candidate.WorkflowVersion,
                candidate.Scope,
                candidate.Generation,
                candidate.CheckpointNodeKey,
                stateEnvelope.Payload,
                staged,
                cancellationToken);
        }

        var loops = !string.IsNullOrWhiteSpace(candidate.CheckpointLoopsJson)
            ? JsonSerializer.Deserialize<Dictionary<string, int>>(candidate.CheckpointLoopsJson, WireOptions) ?? new Dictionary<string, int>(StringComparer.Ordinal)
            : new Dictionary<string, int>(StringComparer.Ordinal);

        string allocatorOperationKey = candidate.Generation > 1
            ? string.Create(CultureInfo.InvariantCulture, $"{staged.OperationKey}:g{candidate.Generation}")
            : staged.OperationKey;
        string allocatorScope = FormatWorkflowAllocatorScope(candidate.WorkflowName, candidate.WorkflowVersion, candidate.Scope);

        var existingCheck = await ServerWorkflowStore.CheckExistingUnadmittedIntentAsync(
            this.dataSource,
            candidate,
            candidate.IntentPool is null ? this.RecoverablePools() : [],
            this.options.DefaultPool,
            allocatorScope,
            allocatorOperationKey,
            cancellationToken);
        if (existingCheck == ServerWorkflowStore.UnadmittedCheckResult.Quarantined)
        {
            this.PulseAttachWaiters(candidate.Tenant, candidate.WorkflowName, candidate.WorkflowVersion, candidate.Scope);
            return;
        }

        if (existingCheck == ServerWorkflowStore.UnadmittedCheckResult.Exists)
        {
            return;
        }

        await this.EnsureScopeCachedAsync(candidate.Tenant, allocatorScope, cancellationToken);
        await this.EnqueueWorkflowDispatchAsync(
            candidate.Tenant,
            candidate.WorkflowName,
            candidate.WorkflowVersion,
            candidate.Scope,
            candidate.DeploymentId,
            candidate.GraphDigest,
            candidate.Generation,
            candidate.Revision,
            candidate.CheckpointNodeKey!,
            candidate.CheckpointEffectScope!,
            stateEnvelope,
            loops,
            staged,
            cancellationToken,
            hydratePriorMemos: true,
            rollback: RollbackStepOf(candidate.CheckpointStagedJson));
    }

    internal sealed record RecoverableWorkflowCandidate(
        string Tenant,
        string WorkflowName,
        int WorkflowVersion,
        string Scope,
        string DeploymentId,
        string GraphDigest,
        long Generation,
        int Revision,
        Guid? InvocationId,
        Guid? WorkId,
        Guid? PriorLeaseId,
        DateTimeOffset? AdmittedAt,
        string? IntentPayloadJson,
        string? IntentPool,
        bool LeaseRecoverable,
        string? CheckpointNodeKey,
        string? CheckpointEffectScope,
        string? CheckpointStateJson,
        string? CheckpointLoopsJson,
        string? CheckpointStagedJson);
    private const int AdoptionPageSize = 64;

    private const string AdoptionReasonPrefix = "Adoption: ";

    /// <summary>
    /// Gets or sets a probe that runs after each run that the adoption committed, with the number of runs adopted so far
    /// in this pass. A test stops the host there, as a host that is killed between two commits.
    /// </summary>
    internal Func<int, CancellationToken, ValueTask>? AfterRunAdoptedProbe { get; set; }

    /// <summary>
    /// Adopts the server runs that a 4.1.0 server left in <c>Waiting</c> with no visit, once, at the start of the host
    /// (DR-10). The host starts no run and applies no input before this ends, because a run that is not adopted has no
    /// recovery binding (U-12).
    /// </summary>
    /// <remarks>
    /// <para>
    /// Each run is adopted in its own commit through <c>register_wait_v1</c>, with the generation and the revision that
    /// the scan read and no claim. The new visit, or the reason of the move to review, is the marker of the adoption: the
    /// scan does not find the run again, and a host that read the same run first makes the second call stale, so it
    /// writes nothing. A host that stops in the middle leaves each run adopted or not adopted, and the next start goes on.
    /// </para>
    /// <para>
    /// A signal wait or an approval of the node table gets its visit. Its deadline is the authored timeout after
    /// <c>updated_at</c>, the time of the transition into the wait, so the timeout does not start again. A sleep of
    /// the node table with a fixed duration counts that duration from the same time. Any other sleep gets its duration
    /// from the pinned worker, as a resume asks it, and counts from the same time. A worker graph with no
    /// node table gets the unnamed signal wait, as its new runs do, when its worker says that the node is not a sleep.
    /// A run whose worker does not answer, or whose node the server cannot run for a legacy graph, moves to
    /// <c>ReviewRequired</c> with the reason.
    /// </para>
    /// </remarks>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The number of runs that got a visit, a sleep and a review.</returns>
    internal async Task<ServerAdoptionReport> AdoptReleasedRunsAsync(CancellationToken cancellationToken)
    {
        var report = default(ServerAdoptionReport);
        (string Tenant, string Name, int Version, string Scope) after = (string.Empty, string.Empty, int.MinValue, string.Empty);
        while (true)
        {
            var page = await this.ReadUnadoptedPageAsync(after, cancellationToken);
            foreach (var run in page)
            {
                after = (run.Tenant, run.Run.WorkflowName, run.Run.WorkflowVersion, run.Run.Scope);
                short? adopted = await this.AdoptRunAsync(run, cancellationToken);
                if (adopted is not { } kind)
                {
                    continue;
                }

                report = report.Add(kind);
                if (this.AfterRunAdoptedProbe is not { } probe)
                {
                    continue;
                }

                await probe(report.Total, cancellationToken);
            }

            if (page.Count < AdoptionPageSize)
            {
                return report;
            }
        }
    }

    /// <summary>
    /// Offers the stored signals of each server run that waits on the unnamed signal wait, after the host has started.
    /// An adopted run of a worker graph with no node table can have a signal that a 4.1.0 server stored, and only an
    /// offer of the stored signals moves it. It runs once for each start, not as a standing scan.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The number of runs that got an offer.</returns>
    internal async Task<int> OfferSignalsOfUnnamedWaitsAsync(CancellationToken cancellationToken)
    {
        var runs = await ServerWorkflowStore.ScanUnnamedWaitsWithSignalsAsync(
            this.dataSource,
            UntypedSignalWaitName,
            cancellationToken);

        foreach (var (tenant, name, version, scope) in runs)
        {
            await this.OfferStoredSignalsAsync(tenant, name, version, scope, cancellationToken);
        }

        return runs.Count;
    }

    private Task<List<UnadoptedWait>> ReadUnadoptedPageAsync(
        (string Tenant, string Name, int Version, string Scope) after,
        CancellationToken cancellationToken) =>
        ServerWorkflowStore.ReadUnadoptedPageAsync(this.dataSource, after, AdoptionPageSize, cancellationToken);

    /// <summary>
    /// Adopts one run: it decides the wait and commits it with the generation and the revision of the scan.
    /// </summary>
    /// <returns>The wait kind that was committed, or null when the run moved and nothing was written.</returns>
    private async Task<short?> AdoptRunAsync(UnadoptedWait unadopted, CancellationToken cancellationToken)
    {
        var run = unadopted.Run;
        string node = unadopted.Node ?? string.Empty;
        WorkflowKernel.WaitTarget wait = unadopted.Node is null || unadopted.StateJson is null
            ? Review(node, "the run has no node or no checkpoint at its revision.")
            : await this.DecideAdoptedWaitAsync(unadopted, unadopted.Node, unadopted.StateJson, cancellationToken);
        var result = await this.kernel.RegisterWaitAsync(
            new WorkflowKernel.WaitRegistration
            {
                Run = KeyOf(unadopted.Tenant, run.WorkflowName, run.WorkflowVersion, run.Scope),
                Generation = WorkflowKernel.RunGeneration.From(run.Generation),
                Revision = WorkflowKernel.RunRevision.From(unadopted.Revision),
                Claim = null,
                Wait = wait,
                Node = node.Length == 0 ? "adoption" : node,
                StateJson = unadopted.StateJson ?? "{}",
                LoopsJson = unadopted.LoopsJson,
                Pool = this.options.DefaultPool,
            },
            cancellationToken);
        bool applied = result.Match(
            applied: static _ => true,
            stale: static _ => false,
            busy: static _ => false,
            notFound: static _ => false,
            superseded: static _ => false,
            terminal: static _ => false,
            invalid: static invalid => Refuse<bool>(invalid.Reason));
        return applied ? wait.Kind : null;

        static WorkflowKernel.WaitTarget Review(string node, string reason) =>
            WorkflowKernel.WaitTarget.Review(
                WorkflowKernel.VisitId.From(Guid.CreateVersion7()),
                WorkflowKernel.DecisionFailure.Of(AdoptionReasonPrefix + reason, WorkflowKernel.DecisionInputKind.Position, node, "adoption"));
    }

    /// <summary>
    /// Decides the wait of an adopted run from the node table of its pinned deployment and, for a sleep or a graph with
    /// no table, from its worker. Each deadline counts from the time of the transition into the wait.
    /// </summary>
    private async ValueTask<WorkflowKernel.WaitTarget> DecideAdoptedWaitAsync(
        UnadoptedWait unadopted,
        string node,
        string stateJson,
        CancellationToken cancellationToken)
    {
        var run = unadopted.Run;
        var visit = WorkflowKernel.VisitId.From(Guid.CreateVersion7());
        var publishedProgram = await this.ResolveProgramAsync(
            unadopted.Tenant,
            run.DeploymentId,
            run.GraphDigest,
            cancellationToken);
        var binding = publishedProgram is not null
            ? new RegisteredWorkflowBinding(run.DeploymentId, run.GraphDigest, publishedProgram.Table(run.WorkflowName, run.WorkflowVersion))
            : await this.ReadWorkflowBindingAsync(unadopted.Tenant, run.WorkflowName, run.WorkflowVersion, run.DeploymentId, cancellationToken);
        NodeDefinition? authored = binding.Table is { } table && table.Nodes.TryGetValue(node, out var found) ? found : null;
        WorkflowKernel.WaitDeadline? timeout = authored?.Timeout is { } authoredTimeout
            ? WorkflowKernel.WaitDeadline.At(unadopted.EnteredAt + ClampDelay(authoredTimeout))
            : null;
        WorkflowKernel.WakeToken? token = timeout is null ? null : WorkflowKernel.WakeToken.From(Guid.CreateVersion7());
        switch (authored?.Kind)
        {
            case NodeKind.Approval:
                return WorkflowKernel.WaitTarget.Approval(visit, token, authored.ApprovalGrant, prompt: null, timeout);
            case NodeKind.Signal when authored.Signal is { } signal:
                return WorkflowKernel.WaitTarget.Signal(visit, signal.SignalName, token, signal.PayloadSchema, timeout);
            case NodeKind.Sleep when timeout is { } authoredSleep:
                return WorkflowKernel.WaitTarget.Sleep(visit, authoredSleep);
            case null or NodeKind.Sleep:
                break;
            default:
                return Failed(node, $"the node '{node}' is a {authored.Kind} node, and a legacy graph cannot wait there on this server.");
        }

        if (publishedProgram is not null && authored?.Kind == NodeKind.Sleep)
        {
            var storedState = DeserializeStoredStateEnvelope(stateJson);
            if (storedState is null)
            {
                return Failed(node, "the checkpoint of the run has no state.");
            }

            var programRun = publishedProgram.Run(run.Scope, run.Generation, run.WorkflowName, run.WorkflowVersion);
            return publishedProgram.TryEvaluateSleepDurationOutcome(
                programRun,
                node,
                UnwrapOrSerializeJsonElement(storedState.Payload),
                unadopted.EnteredAt).Match(
                (Visit: visit, EnteredAt: unadopted.EnteredAt, Node: node),
                static (ctx, programSleep) => programSleep is { } evaluatedDuration
                    ? WorkflowKernel.WaitTarget.Sleep(
                        ctx.Visit,
                        WorkflowKernel.WaitDeadline.At(ctx.EnteredAt + ClampDelay(evaluatedDuration)))
                    : Failed(ctx.Node, $"the program gave no duration for the sleep '{ctx.Node}'."),
                static (ctx, failure) => Failed(ctx.Node, $"the program failed to evaluate the sleep '{ctx.Node}': {failure.Exception.Message}"));
        }

        var (sleep, failure) = await this.AskSleepDurationAsync(unadopted, node, stateJson, cancellationToken);
        if (failure is not null)
        {
            return Failed(node, failure);
        }

        if (sleep is { } duration)
        {
            return WorkflowKernel.WaitTarget.Sleep(visit, WorkflowKernel.WaitDeadline.At(unadopted.EnteredAt + ClampDelay(duration)));
        }

        return authored is null
            ? WorkflowKernel.WaitTarget.Signal(visit, UntypedSignalWaitName, wakeToken: null)
            : Failed(node, $"the worker gave no duration for the sleep '{node}'.");

        static WorkflowKernel.WaitTarget Failed(string node, string reason) =>
            WorkflowKernel.WaitTarget.Review(
                WorkflowKernel.VisitId.From(Guid.CreateVersion7()),
                WorkflowKernel.DecisionFailure.Of(AdoptionReasonPrefix + reason, WorkflowKernel.DecisionInputKind.Position, node, "adoption"));
    }

    /// <summary>
    /// Asks the pinned worker of an adopted run for the duration of the sleep at its node, with the
    /// <c>upcast_and_prepare</c> item that a resume sends. The answer is a duration when the worker keeps the run at the
    /// node with no dispatch and a sleep duration, no duration when it keeps the run there with none, and a failure when
    /// the worker does not answer, refuses, or moves the run.
    /// </summary>
    private async ValueTask<(TimeSpan? Sleep, string? Failure)> AskSleepDurationAsync(
        UnadoptedWait unadopted,
        string node,
        string stateJson,
        CancellationToken cancellationToken)
    {
        var run = unadopted.Run;
        var state = DeserializeStoredStateEnvelope(stateJson);
        if (state is null)
        {
            return (null, "the checkpoint of the run has no state.");
        }

        var loops = JsonSerializer.Deserialize<Dictionary<string, int>>(unadopted.LoopsJson, WireOptions)
            ?? new Dictionary<string, int>(StringComparer.Ordinal);
        BindingEvaluateResultV1 answer;
        try
        {
            answer = await this.remoteBindings.EvaluateItemAsync(
                unadopted.Tenant,
                run.DeploymentId,
                run.GraphDigest,
                new BindingEvaluateItemV1
                {
                    ItemId = Guid.CreateVersion7().ToString("N"),
                    EvaluateKind = BindingEvaluateKindV1.UpcastAndPrepare,
                    WorkflowName = run.WorkflowName,
                    WorkflowVersion = run.WorkflowVersion,
                    CurrentNode = node,
                    ExpectedRunRevision = unadopted.Revision,
                    CurrentState = state,
                    Arguments = [],
                    LoopIterations = loops,
                    EvaluatedAtUtc = this.clock.GetUtcNow().ToString("O", CultureInfo.InvariantCulture),
                },
                cancellationToken);
        }
        catch (Exception error) when (error is HttpRequestException or TimeoutException or InvalidOperationException or JsonException
                                          || (error is OperationCanceledException && !cancellationToken.IsCancellationRequested))
        {
            return (null, $"the worker of deployment '{run.DeploymentId}' is not available: {error.GetType().Name}.");
        }

        if (!answer.Succeeded || answer.Continuation is not { } continuation)
        {
            return (null, $"the worker of deployment '{run.DeploymentId}' did not answer for the node '{node}' ({answer.ErrorCode}).");
        }

        if (continuation.NextDispatch is not null || !string.Equals(continuation.NextNode, node, StringComparison.Ordinal))
        {
            return (null, $"the worker of deployment '{run.DeploymentId}' moved the run from the node '{node}'.");
        }

        return (continuation.SleepDurationMs is { } ms ? TimeSpan.FromMilliseconds(Math.Max(0, ms)) : null, null);
    }

    /// <summary>One server run that waits with no visit, as the adoption scan read it.</summary>
    /// <param name="Tenant">The tenant.</param>
    /// <param name="Run">The run, with its pinned deployment and generation.</param>
    /// <param name="Revision">The revision that the scan read.</param>
    /// <param name="Node">The node of the wait.</param>
    /// <param name="EnteredAt">The time of the transition into the wait.</param>
    /// <param name="StateJson">The state of the checkpoint at the revision.</param>
    /// <param name="LoopsJson">The loop counters of the checkpoint.</param>
    internal sealed record UnadoptedWait(
        string Tenant,
        WorkflowKernel.Run Run,
        int Revision,
        string? Node,
        DateTimeOffset EnteredAt,
        string? StateJson,
        string LoopsJson);
}

/// <summary>The counts of one adoption pass: runs that got a visit, a sleep, or a review.</summary>
/// <param name="Visits">The runs that got a signal wait or an approval.</param>
/// <param name="Sleeps">The runs that got a sleep with a wake time from their worker.</param>
/// <param name="Reviews">The runs that moved to review with a reason.</param>
internal readonly record struct ServerAdoptionReport(int Visits, int Sleeps, int Reviews)
{
    /// <summary>Gets the number of runs that this pass adopted.</summary>
    internal int Total => this.Visits + this.Sleeps + this.Reviews;

    /// <summary>Counts one adopted run of the given wait kind.</summary>
    /// <param name="kind">The wait kind that the store committed.</param>
    /// <returns>The new counts.</returns>
    internal ServerAdoptionReport Add(short kind) => kind switch
    {
        WorkflowKernel.WaitKindSleep => this with { Sleeps = this.Sleeps + 1 },
        WorkflowKernel.WaitKindReview => this with { Reviews = this.Reviews + 1 },
        _ => this with { Visits = this.Visits + 1 },
    };
}
