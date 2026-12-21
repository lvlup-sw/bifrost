// =============================================================================
// <copyright file="ServerWorkflowRuntime.Recovery.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Data;
using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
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

    private readonly ConcurrentDictionary<Guid, Task> activeRecoveredTasks = new();
    private long nonFusedCheckpointWriteEpoch = 1;
    private long scannedNonFusedCheckpointEpoch;
    private long lastUnadmittedScanTicks = Stopwatch.GetTimestamp();

    internal static Task<long> WaitForDispatcherCompletedCountAsync(
        PostgresWorkDispatcher dispatcher,
        long targetCount,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(dispatcher);
        return dispatcher.WaitForCompletedCountAsync(targetCount, cancellationToken);
    }

    internal void RecordNonFusedCheckpointWrite() =>
        Interlocked.Increment(ref this.nonFusedCheckpointWriteEpoch);

    internal async Task WaitForRecoveredTasksAsync(CancellationToken cancellationToken)
    {
        Task[] snapshot = this.activeRecoveredTasks.Values.ToArray();
        if (snapshot.Length == 0)
        {
            return;
        }

        await Task.WhenAll(snapshot).WaitAsync(cancellationToken);
    }

    internal Task RecoverInFlightWorkflowsAsync(CancellationToken cancellationToken) =>
        this.RecoverInFlightWorkflowsAsync(cancellationToken, pageSize: 64);

    internal async Task RecoverInFlightWorkflowsAsync(CancellationToken cancellationToken, int pageSize)
    {
        cancellationToken.ThrowIfCancellationRequested();
        int effectivePageSize = Math.Max(1, pageSize);
        bool explicitSweep = !cancellationToken.CanBeCanceled;
        if (explicitSweep || this.AnyLaneHasQueuedWaiters() || Stopwatch.GetElapsedTime(this.lastWaitScanTicks) >= TimeSpan.FromSeconds(1))
        {
            this.lastWaitScanTicks = Stopwatch.GetTimestamp();
            await this.DrainDueTimedWaitsAsync(cancellationToken, refreshHorizon: true);
        }

        foreach (var lane in this.lanes)
        {
            await this.RecoverKernelLeasesAsync(lane, cancellationToken, effectivePageSize);
            if (lane.Kernel.QueueDeniedStarts || lane.Kernel.HasPotentialQueuedWaiters)
            {
                await this.DrainQueuedKernelRunsAsync(lane, cancellationToken);
            }
        }

        var candidates = new List<RecoverableWorkflowCandidate>();
        HashSet<(string Tenant, string Name, int Version, string Scope)>? seenRunKeys = null;
        TimeSpan checkpointGrace = TimeSpan.FromMilliseconds(Math.Clamp(this.options.StepLeaseDuration.TotalMilliseconds, 250.0, 2000.0));
        string[] pools = this.RecoverablePools();

        var wakeNotifier = PostgresWakeNotifier.SharedFor(this.dataSource);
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

        bool sawFreshUnadmitted = false;
        await using (var conn = await this.dataSource.OpenConnectionAsync(cancellationToken))
        {
            string? afterCarrierTenant = null;
            Guid afterCarrierWorkId = Guid.Empty;
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                await using var carrierCmd = ServerStepStore.ScanCarriers(conn, pools, afterCarrierTenant, afterCarrierWorkId, effectivePageSize);

                int pageRows = 0;
                await using (var reader = await carrierCmd.ExecuteReaderAsync(cancellationToken))
                {
                    while (await reader.ReadAsync(cancellationToken))
                    {
                        pageRows++;
                        var (candidate, _, _) = await ReadRecoverableCandidateRowAsync(reader, cancellationToken);
                        afterCarrierTenant = candidate.Tenant;
                        afterCarrierWorkId = candidate.WorkId ?? Guid.Empty;
                        (seenRunKeys ??= []).Add((candidate.Tenant, candidate.WorkflowName, candidate.WorkflowVersion, candidate.Scope));
                        candidates.Add(candidate);
                    }
                }

                if (pageRows < effectivePageSize)
                {
                    break;
                }
            }

            if (shouldScanUnadmitted)
            {
                string? afterTenant = null;
                string? afterWfName = null;
                int? afterWfVer = null;
                string? afterScope = null;

                while (true)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    await using var cmd = ServerStepStore.ScanCheckpoints(
                        conn,
                        pools,
                        checkpointGrace,
                        afterTenant,
                        afterWfName,
                        afterWfVer,
                        afterScope,
                        effectivePageSize,
                        unadmittedStartedBeforeUtc);

                    int pageRows = 0;
                    await using (var reader = await cmd.ExecuteReaderAsync(cancellationToken))
                    {
                        while (await reader.ReadAsync(cancellationToken))
                        {
                            pageRows++;
                            var (candidate, checkpointStale, hasOpenIntent) = await ReadRecoverableCandidateRowAsync(reader, cancellationToken);
                            afterTenant = candidate.Tenant;
                            afterWfName = candidate.WorkflowName;
                            afterWfVer = candidate.WorkflowVersion;
                            afterScope = candidate.Scope;

                            if (hasOpenIntent || !checkpointStale)
                            {
                                sawFreshUnadmitted = true;
                                continue;
                            }

                            if (seenRunKeys is not null &&
                                !seenRunKeys.Add((candidate.Tenant, candidate.WorkflowName, candidate.WorkflowVersion, candidate.Scope)))
                            {
                                continue;
                            }

                            candidates.Add(candidate);
                        }
                    }

                    if (pageRows < effectivePageSize)
                    {
                        break;
                    }
                }
            }
        }

        foreach (var candidate in candidates)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (candidate.LeaseRecoverable &&
                candidate.InvocationId is { } invocationId &&
                candidate.WorkId is { } workId)
            {
                if (this.activeRecoveredTasks.TryGetValue(workId, out var activeTask))
                {
                    if (!activeTask.IsCompleted)
                    {
                        continue;
                    }

                    this.activeRecoveredTasks.TryRemove(new KeyValuePair<Guid, Task>(workId, activeTask));
                }

                await this.RecoverExpiredOrYieldedIntentAsync(candidate, invocationId, workId, cancellationToken);
            }
            else if (!string.IsNullOrWhiteSpace(candidate.CheckpointStagedJson) &&
                     !string.IsNullOrWhiteSpace(candidate.CheckpointNodeKey) &&
                     !string.IsNullOrWhiteSpace(candidate.CheckpointEffectScope) &&
                     !string.IsNullOrWhiteSpace(candidate.CheckpointStateJson))
            {
                await this.RecoverUnadmittedCheckpointAsync(candidate, cancellationToken);
            }
        }

        if (shouldScanUnadmitted)
        {
            Volatile.Write(ref this.lastUnadmittedScanTicks, Stopwatch.GetTimestamp());
            if (!sawFreshUnadmitted && !this.AdmitThroughAllocatorOnly)
            {
                Interlocked.Exchange(ref this.scannedNonFusedCheckpointEpoch, currentNonFusedEpoch);
            }
        }
    }

    private static async ValueTask<(RecoverableWorkflowCandidate Candidate, bool CheckpointStale, bool HasOpenIntent)> ReadRecoverableCandidateRowAsync(
        NpgsqlDataReader reader,
        CancellationToken cancellationToken)
    {
        string tenant = reader.GetString(0);
        string workflowName = reader.GetString(1);
        int workflowVersion = reader.GetInt32(2);
        string scope = reader.GetString(3);
        string deploymentId = reader.GetString(4);
        string graphDigest = reader.GetString(5);
        long generation = reader.GetInt64(6);
        int revision = reader.GetInt32(7);
        bool checkpointStale = reader.GetBoolean(8);
        Guid? invocationId = await reader.IsDBNullAsync(9, cancellationToken) ? null : reader.GetGuid(9);
        Guid? workId = await reader.IsDBNullAsync(10, cancellationToken) ? null : reader.GetGuid(10);
        Guid? priorLeaseId = await reader.IsDBNullAsync(11, cancellationToken) ? null : reader.GetGuid(11);
        DateTimeOffset? admittedAt = await reader.IsDBNullAsync(12, cancellationToken)
            ? null
            : await reader.GetFieldValueAsync<DateTimeOffset>(12, cancellationToken);
        string? intentPayloadJson = await reader.IsDBNullAsync(13, cancellationToken) ? null : reader.GetString(13);
        bool leaseRecoverable = !await reader.IsDBNullAsync(14, cancellationToken) && reader.GetBoolean(14);
        bool hasOpenIntent = !await reader.IsDBNullAsync(15, cancellationToken) && reader.GetBoolean(15);
        string? checkpointNodeKey = await reader.IsDBNullAsync(16, cancellationToken) ? null : reader.GetString(16);
        string? checkpointEffectScope = await reader.IsDBNullAsync(17, cancellationToken) ? null : reader.GetString(17);
        string? checkpointStateJson = await reader.IsDBNullAsync(18, cancellationToken) ? null : reader.GetString(18);
        string? checkpointLoopsJson = await reader.IsDBNullAsync(19, cancellationToken) ? null : reader.GetString(19);
        string? checkpointStagedJson = await reader.IsDBNullAsync(20, cancellationToken) ? null : reader.GetString(20);
        string? intentPool = await reader.IsDBNullAsync(21, cancellationToken) ? null : reader.GetString(21);

        var candidate = new RecoverableWorkflowCandidate(
            Tenant: tenant,
            WorkflowName: workflowName,
            WorkflowVersion: workflowVersion,
            Scope: scope,
            DeploymentId: deploymentId,
            GraphDigest: graphDigest,
            Generation: generation,
            Revision: revision,
            InvocationId: invocationId,
            WorkId: workId,
            PriorLeaseId: priorLeaseId,
            AdmittedAt: admittedAt,
            IntentPayloadJson: intentPayloadJson,
            IntentPool: intentPool,
            LeaseRecoverable: leaseRecoverable,
            CheckpointNodeKey: checkpointNodeKey,
            CheckpointEffectScope: checkpointEffectScope,
            CheckpointStateJson: checkpointStateJson,
            CheckpointLoopsJson: checkpointLoopsJson,
            CheckpointStagedJson: checkpointStagedJson);
        return (candidate, checkpointStale, hasOpenIntent);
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
            onClaimed: step =>
            {
                var grant = step.Grant;
                grant.ResidentPayload = this.TryHydrateClaimedKernelStepPayload(step, hydratePriorMemos: true);
                Guid leaseId = grant.Lease!.LeaseId;
                this.StartRecoveredGrantTask(leaseId, grant, leaseId, cancellationToken, lane);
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

    /// <summary>
    /// Claims the queued steps of one served pool, up to the free places of its dispatcher, with the limits of that pool,
    /// and runs them on its dispatcher (DR-12).
    /// </summary>
    private async Task DrainQueuedKernelRunsAsync(ServerPoolLane lane, CancellationToken cancellationToken)
    {
        if (this.AdmitThroughAllocatorOnly)
        {
            return;
        }

        int freeSlots = lane.Dispatcher.AvailableDirectSlots;
        if (freeSlots == 0)
        {
            return;
        }

        object? reservedRunToken = null;
        int reserved = 0;
        int claimLimit = freeSlots < 0 ? 64 : Math.Min(64, freeSlots);
        if (freeSlots > 0)
        {
            reserved = lane.Dispatcher.TryReserveDirectSlots(claimLimit, out reservedRunToken);
            if (reserved <= 0)
            {
                return;
            }

            claimLimit = reserved;
        }

        int used = 0;
        try
        {
            var claimed = await lane.Kernel.ClaimQueuedLeasesAsync(
                lane.PendingLimits,
                lane.AllocationLimits,
                claimLimit,
                cancellationToken);
            lane.Kernel.RecordQueuedStartsClaimed(claimed.Count);
            foreach (var step in claimed)
            {
                step.Grant.ResidentPayload = this.TryHydrateClaimedKernelStepPayload(step, hydratePriorMemos: false);
                if (reservedRunToken is not null && used < reserved)
                {
                    used++;
                    _ = lane.Dispatcher.TryDispatchReservedDirectGrant(reservedRunToken, step.Grant);
                    continue;
                }

                Guid leaseId = step.Grant.Lease!.LeaseId;
                this.StartRecoveredGrantTask(leaseId, step.Grant, leaseId, cancellationToken, lane);
            }
        }
        finally
        {
            int unused = reserved - used;
            if (unused > 0 && reservedRunToken is not null)
            {
                lane.Dispatcher.ReleaseReservedDirectSlots(reservedRunToken, unused);
            }
        }
    }

    private long lastWaitScanTicks;

    internal async Task DrainDueTimedWaitsAsync(CancellationToken cancellationToken, bool refreshHorizon = true)
    {
        if (Volatile.Read(ref this.timersDisposed) || cancellationToken.IsCancellationRequested)
        {
            return;
        }

        try
        {
            Interlocked.Exchange(ref this.pendingTimedResweep, 1);
            if (!await this.timedSweepGate.WaitAsync(0, cancellationToken))
            {
                return;
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return;
        }

        while (true)
        {
            try
            {
                if (Volatile.Read(ref this.timersDisposed) || cancellationToken.IsCancellationRequested)
                {
                    return;
                }

                do
                {
                    Interlocked.Exchange(ref this.pendingTimedResweep, 0);
                    foreach (var lane in this.lanes)
                    {
                        await this.DrainDueSleepsCoreAsync(lane, cancellationToken);
                        if (lane.Kernel.QueueDeniedStarts || lane.Kernel.HasPotentialQueuedWaiters)
                        {
                            await this.DrainQueuedKernelRunsAsync(lane, cancellationToken);
                        }
                    }

                    if (refreshHorizon && !Volatile.Read(ref this.timersDisposed))
                    {
                        await this.RefreshServerTimedWakeHorizonAsync(cancellationToken);
                    }
                }
                while (Volatile.Read(ref this.pendingTimedResweep) != 0 &&
                       !Volatile.Read(ref this.timersDisposed) &&
                       !cancellationToken.IsCancellationRequested);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }
            catch (ObjectDisposedException) when (Volatile.Read(ref this.timersDisposed))
            {
            }
            finally
            {
                this.timedSweepGate.Release();
            }

            if (Volatile.Read(ref this.pendingTimedResweep) == 0 ||
                Volatile.Read(ref this.timersDisposed) ||
                cancellationToken.IsCancellationRequested ||
                !await this.timedSweepGate.WaitAsync(0, cancellationToken))
            {
                break;
            }
        }
    }

    /// <summary>
    /// Claims the due wakes of one served pool and serves each one. A claim is its own commit, so no lock is held
    /// while a worker evaluates, and each timer input commits with the successor of its run. Each pool claims only its
    /// own timed waits (DR-12).
    /// </summary>
    private async Task DrainDueSleepsCoreAsync(ServerPoolLane lane, CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            var dueWaits = await lane.Kernel.ClaimDueWaitsAsync(lane.Name, 64, cancellationToken);
            if (dueWaits.Count == 0)
            {
                break;
            }

            for (int i = 0; i < dueWaits.Count; i++)
            {
                await this.ServeDueWaitAsync(dueWaits[i], cancellationToken);
            }

            if (dueWaits.Count < 64)
            {
                break;
            }
        }
    }

    /// <summary>Arms the one wake timer of the host at the earliest due wake of the served pools.</summary>
    private async Task RefreshServerTimedWakeHorizonAsync(CancellationToken cancellationToken)
    {
        DateTimeOffset? earliest = null;
        foreach (var lane in this.lanes)
        {
            if (await lane.Kernel.ReadEarliestDueWakeAsync(lane.Name, cancellationToken) is not { } laneDue)
            {
                lane.Kernel.ClearPotentialTimedWaits();
                continue;
            }

            lane.Kernel.RecordTimedWaitParked();
            earliest = earliest is { } known && known <= laneDue ? known : laneDue;
        }

        if (earliest is not { } dueAt)
        {
            return;
        }

        DateTimeOffset now = this.clock.GetUtcNow();
        DateTimeOffset target = dueAt <= now ? now + TimeSpan.FromMilliseconds(15) : dueAt;
        this.ArmLocalWakeTimer(target, notifyPeers: false);
    }

    private void StartRecoveredGrantTask(
        Guid taskKey,
        AllocatedWorkGrant grant,
        Guid initialLeaseId,
        CancellationToken cancellationToken,
        ServerPoolLane? lane = null)
    {
        Task? workerTask = null;
        var pending = new Task<Task>(
            async () =>
            {
                try
                {
                    await this.RunRecoveredGrantAsync(lane ?? this.defaultLane, grant, initialLeaseId, cancellationToken);
                }
                finally
                {
                    this.activeRecoveredTasks.TryRemove(new KeyValuePair<Guid, Task>(taskKey, workerTask!));
                }
            },
            CancellationToken.None);
        workerTask = pending.Unwrap();
        this.activeRecoveredTasks[taskKey] = workerTask;
        pending.Start(TaskScheduler.Default);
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
        Durable.Workflow.EmbeddedKernelStagedDispatch? compensation = null;
        var staged = step.StagedJson is { } json ? DeserializeStoredStagedDispatch(json, out compensation) : null;
        if (currentNode is null || state is null || staged is null)
        {
            return null;
        }

        return new DispatchedGrantPayload
        {
            Kind = "workflow-step",
            Compensation = compensation,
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

        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = ServerStepStore.RotateRetryLease(
            conn,
            tenant,
            workId,
            currentLeaseId,
            nextLeaseId,
            this.options.StepLeaseDuration,
            wfName,
            wfVersion,
            wfScope,
            wfGeneration);
        object? scalar = await cmd.ExecuteScalarAsync(cancellationToken);
        return scalar switch
        {
            DateTimeOffset expiresAt => new AllocationLease(workId, nextLeaseId, expiresAt, payloadJson),
            DateTime dt => new AllocationLease(workId, nextLeaseId, new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc)), payloadJson),
            _ => null,
        };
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
            if (string.IsNullOrWhiteSpace(candidate.CheckpointStagedJson) ||
                string.IsNullOrWhiteSpace(candidate.CheckpointStateJson) ||
                string.IsNullOrWhiteSpace(candidate.CheckpointNodeKey))
            {
                if (wasEmptyPayload)
                {
                    return;
                }
            }
            else
            {
                var staged = DeserializeStoredStagedDispatch(candidate.CheckpointStagedJson);
                var state = DeserializeStoredStateEnvelope(candidate.CheckpointStateJson);
                var loops = !string.IsNullOrWhiteSpace(candidate.CheckpointLoopsJson)
                    ? JsonSerializer.Deserialize<Dictionary<string, int>>(candidate.CheckpointLoopsJson, WireOptions) ?? new Dictionary<string, int>(StringComparer.Ordinal)
                    : new Dictionary<string, int>(StringComparer.Ordinal);
                if (staged is not null && state is not null)
                {
                    parsed = parsed with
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
                else if (wasEmptyPayload)
                {
                    return;
                }
            }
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
            };
            updatedPayload = JsonSerializer.Serialize(compactRecovered, WireOptions);
        }

        Guid newLeaseId = Guid.CreateVersion7();
        DateTimeOffset admittedAt;
        DateTimeOffset expiresAt;
        int recoveredAttempt = 1;

        await using (var conn = await this.dataSource.OpenConnectionAsync(cancellationToken))
        await using (var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken))
        {
            await using (var lockRunCmd = ServerStepStore.LockRecoveryRun(
                conn,
                tx,
                candidate.Tenant,
                candidate.WorkflowName,
                candidate.WorkflowVersion,
                candidate.Scope,
                candidate.Generation,
                candidate.Revision))
            {
                if (await lockRunCmd.ExecuteScalarAsync(cancellationToken) is null)
                {
                    await tx.RollbackAsync(cancellationToken);
                    return;
                }
            }

            await using (var lockCmd = ServerStepStore.LockRecoveryIntent(conn, tx, candidate.Tenant, workId, candidate.PriorLeaseId))
            {
                await using var lockReader = await lockCmd.ExecuteReaderAsync(cancellationToken);
                if (!await lockReader.ReadAsync(cancellationToken))
                {
                    await tx.RollbackAsync(cancellationToken);
                    return;
                }
            }

            bool unconfirmed = await ServerStepStore.HasUnconfirmedExternalEffectsInTransactionAsync(
                tx,
                candidate.Tenant,
                invocationId,
                workId,
                cancellationToken);
            if (unconfirmed)
            {
                await this.QuarantineRecoveredWorkflowInTransactionAsync(tx, candidate, workId, cancellationToken);
                await tx.CommitAsync(cancellationToken);
                this.PulseAttachWaiters(candidate.Tenant, candidate.WorkflowName, candidate.WorkflowVersion, candidate.Scope);
                return;
            }

            await using (var claimCmd = ServerStepStore.ClaimRecoveryIntent(
                conn,
                tx,
                candidate.Tenant,
                workId,
                newLeaseId,
                this.options.StepLeaseDuration,
                updatedPayload))
            {
                await using var reader = await claimCmd.ExecuteReaderAsync(cancellationToken);
                if (!await reader.ReadAsync(cancellationToken))
                {
                    await tx.RollbackAsync(cancellationToken);
                    return;
                }

                admittedAt = await reader.GetFieldValueAsync<DateTimeOffset>(0, cancellationToken);
                expiresAt = await reader.GetFieldValueAsync<DateTimeOffset>(1, cancellationToken);
            }

            await using (var bumpRunAttemptCmd = ServerStepStore.IncrementRecoveryAttempt(
                conn,
                tx,
                candidate.Tenant,
                candidate.WorkflowName,
                candidate.WorkflowVersion,
                candidate.Scope,
                candidate.Generation,
                candidate.Revision))
            {
                if (await bumpRunAttemptCmd.ExecuteScalarAsync(cancellationToken) is int storedAttempt)
                {
                    recoveredAttempt = storedAttempt;
                }
            }

            await tx.CommitAsync(cancellationToken);
        }

        var grant = new AllocatedWorkGrant(
            candidate.Tenant,
            invocationId,
            workId,
            admittedAt,
            new AllocationLease(workId, newLeaseId, expiresAt, updatedPayload))
        {
            ResidentPayload = wasEmptyPayload ? parsed : null,
            RecoveredAttempt = recoveredAttempt,
        };

        this.StartRecoveredGrantTask(workId, grant, newLeaseId, cancellationToken, this.LaneOf(candidate.IntentPool));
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

        await using var conn = await this.dataSource.OpenConnectionAsync(CancellationToken.None);
        await using var cmd = ServerStepStore.CompleteRecoveredIntent(conn, grant.Tenant, doneWorkId, doneLeaseId, kindCode, resultRef, reason);
        await cmd.ExecuteNonQueryAsync(CancellationToken.None);
    }

    private async Task QuarantineRecoveredWorkflowInTransactionAsync(
        NpgsqlTransaction tx,
        RecoverableWorkflowCandidate candidate,
        Guid workId,
        CancellationToken cancellationToken)
    {
        var conn = tx.Connection!;

        await using (var quarantineIntent = ServerStepStore.QuarantineIntent(conn, tx, candidate.Tenant, workId, candidate.PriorLeaseId))
        {
            await quarantineIntent.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var quarantineRun = ServerStepStore.QuarantineRun(
            conn,
            tx,
            candidate.Tenant,
            candidate.WorkflowName,
            candidate.WorkflowVersion,
            candidate.Scope,
            candidate.Generation))
        {
            await quarantineRun.ExecuteNonQueryAsync(cancellationToken);
        }
    }

    private async Task RecoverUnadmittedCheckpointAsync(
        RecoverableWorkflowCandidate candidate,
        CancellationToken cancellationToken)
    {
        var staged = DeserializeStoredStagedDispatch(candidate.CheckpointStagedJson!);
        var stateEnvelope = DeserializeStoredStateEnvelope(candidate.CheckpointStateJson!);
        if (staged is null || stateEnvelope is null)
        {
            return;
        }

        var loops = !string.IsNullOrWhiteSpace(candidate.CheckpointLoopsJson)
            ? JsonSerializer.Deserialize<Dictionary<string, int>>(candidate.CheckpointLoopsJson, WireOptions) ?? new Dictionary<string, int>(StringComparer.Ordinal)
            : new Dictionary<string, int>(StringComparer.Ordinal);

        string allocatorOperationKey = candidate.Generation > 1
            ? string.Create(CultureInfo.InvariantCulture, $"{staged.OperationKey}:g{candidate.Generation}")
            : staged.OperationKey;
        string allocatorScope = FormatWorkflowAllocatorScope(candidate.WorkflowName, candidate.WorkflowVersion, candidate.Scope);

        await using (var conn = await this.dataSource.OpenConnectionAsync(cancellationToken))
        {
            await using var existsCmd = ServerStepStore.FindIntentPool(
                conn,
                candidate.Tenant,
                candidate.IntentPool,
                this.RecoverablePools(),
                allocatorScope,
                allocatorOperationKey);
            if (await existsCmd.ExecuteScalarAsync(cancellationToken) is string matchedPool)
            {
                await this.CheckForStrandedSuccessAsync(
                    conn,
                    candidate,
                    candidate.IntentPool ?? matchedPool,
                    allocatorScope,
                    allocatorOperationKey,
                    cancellationToken);
                return;
            }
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
            hydratePriorMemos: true);
    }

    // A pre-commit HTTP/2 wake could finish the intent before the remote continuation saw
    // its lease. The result alone cannot reconstruct the worker's speculative continuation.
    // Preserve the successful intent and the checkpoint, and surface one operator decision.
    private async Task CheckForStrandedSuccessAsync(
        NpgsqlConnection connection,
        RecoverableWorkflowCandidate candidate,
        string pool,
        string allocatorScope,
        string operationKey,
        CancellationToken cancellationToken)
    {
        if (candidate.WorkId is not Guid workId || candidate.InvocationId is not Guid invocationId ||
            candidate.IntentPayloadJson is null)
        {
            return;
        }

        await using var command = ServerStepStore.MarkStrandedSuccess(
            connection,
            candidate.Tenant,
            string.IsNullOrEmpty(pool) ? (candidate.IntentPool ?? this.options.DefaultPool) : pool,
            allocatorScope,
            operationKey,
            candidate.Generation,
            invocationId,
            workId,
            candidate.WorkflowName,
            candidate.WorkflowVersion,
            candidate.Scope,
            candidate.Revision,
            candidate.CheckpointEffectScope!);
        if (await command.ExecuteNonQueryAsync(cancellationToken) == 1)
        {
            this.PulseAttachWaiters(candidate.Tenant, candidate.WorkflowName, candidate.WorkflowVersion, candidate.Scope);
        }
    }

    private sealed record RecoverableWorkflowCandidate(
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
    /// Reads one page of the server runs that wait with no visit: the <c>Waiting</c> rows that a 4.1.0 server wrote. A
    /// run of this release always commits its wait with a visit, a timer, a join barrier or a child link at the same
    /// generation and revision, so it never appears here. The page is in key order after the key of the last row. The
    /// planner is pinned, as for the other recovery scans, so the scan reads the run table through its key and never
    /// scans it in full.
    /// </summary>

    /// <summary>
    /// Reads the server runs that wait on the unnamed signal wait and have a stored signal that no input consumed. The
    /// function of a named wait stages a run-ready row for such a signal; the unnamed wait has no name to match.
    /// </summary>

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
                if (this.AfterRunAdoptedProbe is { } probe)
                {
                    await probe(report.Total, cancellationToken);
                }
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
        var runs = new List<(string Tenant, string Name, int Version, string Scope)>();
        await using (var conn = await this.dataSource.OpenConnectionAsync(cancellationToken))
        await using (var cmd = ServerStepStore.ScanUnnamedWaits(conn, UntypedSignalWaitName))
        {
            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                runs.Add((reader.GetString(0), reader.GetString(1), reader.GetInt32(2), reader.GetString(3)));
            }
        }

        foreach (var (tenant, name, version, scope) in runs)
        {
            await this.OfferStoredSignalsAsync(tenant, name, version, scope, cancellationToken);
        }

        return runs.Count;
    }

    private async Task<List<UnadoptedWait>> ReadUnadoptedPageAsync(
        (string Tenant, string Name, int Version, string Scope) after,
        CancellationToken cancellationToken)
    {
        var page = new List<UnadoptedWait>(AdoptionPageSize);
        await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = ServerStepStore.ScanUnadoptedWaits(conn, after.Tenant, after.Name, after.Version, after.Scope, AdoptionPageSize);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            page.Add(new UnadoptedWait(
                reader.GetString(0),
                new WorkflowKernel.Run(reader.GetString(1), reader.GetInt32(2), reader.GetString(3), reader.GetString(4), reader.GetString(5), reader.GetInt64(6)),
                reader.GetInt32(7),
                await reader.IsDBNullAsync(8, cancellationToken) ? null : reader.GetString(8),
                await reader.GetFieldValueAsync<DateTimeOffset>(9, cancellationToken),
                await reader.IsDBNullAsync(10, cancellationToken) ? null : reader.GetString(10),
                await reader.IsDBNullAsync(11, cancellationToken) ? "{}" : reader.GetString(11)));
        }

        return page;
    }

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
        return result.Match<short?>(
            applied: _ => wait.Kind,
            stale: static _ => null,
            busy: static _ => null,
            notFound: static _ => null,
            superseded: static _ => null,
            terminal: static _ => null,
            invalid: static invalid => Refuse<short?>(invalid.Reason));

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
        var binding = await this.ReadWorkflowBindingAsync(unadopted.Tenant, run.WorkflowName, run.WorkflowVersion, run.DeploymentId, cancellationToken);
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
    private sealed record UnadoptedWait(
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
