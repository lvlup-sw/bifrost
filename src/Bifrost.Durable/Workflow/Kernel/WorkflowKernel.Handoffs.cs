// =============================================================================
// <copyright file="WorkflowKernel.Handoffs.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using Bifrost.Durable.Allocation;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Kernel;

internal abstract partial class WorkflowKernel<TPayload, TSnapshot> : WorkflowKernel
    where TPayload : class
    where TSnapshot : class
{
    internal Task<FusedNextStepGrant?> EnqueueFusedStepHandoffAsync(
        AllocatedWorkGrant currentGrant,
        AllocationLease currentLease,
        Run run,
        Transition continuation,
        CancellationToken cancellationToken)
    {
        var tcs = new TaskCompletionSource<FusedNextStepGrant?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var item = new PendingFusedStepHandoff(
            currentGrant,
            currentLease,
            run,
            continuation,
            tcs);
        bool spawnWorker = false;
        lock (this.fusedHandoffGate)
        {
            this.fusedHandoffQueue.Enqueue(item);
            if (!this.fusedHandoffActive)
            {
                this.fusedHandoffActive = true;
                spawnWorker = true;
            }
        }

        if (spawnWorker)
        {
            _ = this.DrainFusedStepHandoffsAsync();
        }

        return tcs.Task.WaitAsync(cancellationToken);
    }

    private async Task DrainFusedStepHandoffsAsync()
    {
        var batch = new List<PendingFusedStepHandoff>(MaxGroupCommitBatchSize);
        var deferred = new List<PendingFusedStepHandoff>();
        var seenKeys = new HashSet<(string, string, int, string)>();
        while (true)
        {
            if (!this.IsActiveAndQueuedBelowRoundCoupling())
            {
                Task? roundTask = Volatile.Read(ref this.slotRound)?.Task;
                if (roundTask is { IsCompleted: false } && this.HasQueuedHandoffs())
                {
                    await Task.WhenAny(roundTask, Task.Delay(LaneRoundCapMilliseconds));
                }
            }

            if (!this.IsActiveAndQueuedBelowRoundMinimum())
            {
                await this.PaceLaneAsync(static runtime =>
                {
                    lock (runtime.fusedHandoffGate)
                    {
                        return runtime.fusedHandoffQueue.Count;
                    }
                });
            }

            batch.Clear();
            deferred.Clear();
            seenKeys.Clear();
            lock (this.fusedHandoffGate)
            {
                while (batch.Count < MaxGroupCommitBatchSize && this.fusedHandoffQueue.TryDequeue(out var next))
                {
                    var key = (
                        next.CurrentGrant.Tenant,
                        next.Run.WorkflowName,
                        next.Run.WorkflowVersion,
                        next.Run.Scope);
                    if (seenKeys.Add(key))
                    {
                        batch.Add(next);
                    }
                    else
                    {
                        deferred.Add(next);
                    }
                }

                for (int i = 0; i < deferred.Count; i++)
                {
                    this.fusedHandoffQueue.Enqueue(deferred[i]);
                }

                if (batch.Count == 0)
                {
                    this.fusedHandoffActive = false;
                    return;
                }
            }

            try
            {
                await this.FlushFusedStepHandoffBatchAsync(batch);
            }
            catch (Exception error)
            {
                for (int i = 0; i < batch.Count; i++)
                {
                    batch[i].Tcs.TrySetException(error);
                }
            }
        }
    }

    /// <summary>Commits one step-lane flush: every hand-off of the batch (#533 DR-5, DR-10).</summary>
    /// <remarks>
    /// The batch is sorted by run key, as in the slot lane, so hosts lock the same runs in one order. Hand-offs of
    /// kernel leases are one call of <see cref="HandOffLeaseCallSql"/>. Hand-offs of carrier leases are one call of
    /// <see cref="HandOffCallSql"/>, which also takes each kernel hand-off that was not applied: an effect permit
    /// gives a run a carrier lease with the same ids, and another host can answer the permit, so only the store knows
    /// the form. A hand-off that the carrier call applies makes the next grant a carrier grant.
    /// The current worker receives the payload through FusedNextStepGrant. A cache entry would
    /// outlive that worker and could shadow a later dispatch of the same invocation.
    /// </remarks>
    private async Task FlushFusedStepHandoffBatchAsync(List<PendingFusedStepHandoff> batch)
    {
        int count = batch.Count;

        if (count > 1)
        {
            batch.Sort(static (a, b) => CompareRunKeys(
                a.CurrentGrant.Tenant,
                a.Run.WorkflowName,
                a.Run.WorkflowVersion,
                a.Run.Scope,
                b.CurrentGrant.Tenant,
                b.Run.WorkflowName,
                b.Run.WorkflowVersion,
                b.Run.Scope));
        }

        var ords = new int[count];
        var tenants = new string[count];
        var wfNames = new string[count];
        var wfVers = new int[count];
        var scopes = new string[count];
        var expectedGens = new long[count];
        var expectedRevs = new int[count];
        var invocationIds = new Guid[count];
        var carrierWorkIds = new Guid[count];
        var prevLeaseIds = new Guid[count];
        var nextNodes = new string[count];
        var stateJsons = new string[count];
        var loopsJsons = new string[count];
        var nextEffectScopes = new string[count];
        var stagedJsons = new string[count];
        var nextLeaseIds = new Guid[count];
        DateTimeOffset[]? nextDeadlines = null;
        var nextPayloadObjects = new TPayload[count];
        var rotatedTimes = new DateTimeOffset?[count];
        var asCarrier = new bool[count];
        List<int>? carrierRows = null;
        List<int>? kernelRows = null;
        DateTimeOffset approxNowUtc = DateTimeOffset.UtcNow;

        DateTimeOffset ParseCarrierDeadline(int index) =>
            DateTimeOffset.TryParse(batch[index].Continuation.DeadlineUtc, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsedDeadline)
                ? parsedDeadline
                : approxNowUtc.AddHours(1);

        for (int i = 0; i < count; i++)
        {
            var entry = batch[i];
            if (entry.CurrentGrant.KernelLease)
            {
                kernelRows?.Add(i);
            }
            else
            {
                if (carrierRows is null)
                {
                    carrierRows = new List<int>(count);
                    kernelRows = new List<int>(count);
                    nextDeadlines = new DateTimeOffset[count];
                    for (int earlier = 0; earlier < i; earlier++)
                    {
                        kernelRows.Add(earlier);
                    }
                }

                carrierRows.Add(i);
                asCarrier[i] = true;
                nextDeadlines![i] = ParseCarrierDeadline(i);
            }

            string nextNode = entry.Continuation.NextNode!;
            string wfName = entry.Run.WorkflowName;
            int wfVer = entry.Run.WorkflowVersion;
            string scope = entry.Run.Scope;
            long gen = entry.Run.Generation;
            int expectedRev = entry.Continuation.ExpectedRunRevision;
            Guid carrierInvId = entry.CurrentGrant.InvocationId;
            Guid carrierWorkId = entry.CurrentGrant.WorkId;
            Guid nextEffectId = Guid.CreateVersion7();
            string nextEffectScope = nextEffectId.ToString("N");
            var hydratedNextPayload = entry.Continuation.CreatePayload(entry.Run, expectedRev + 1, carrierInvId, nextEffectId, nextEffectScope);

            ords[i] = i;
            tenants[i] = entry.CurrentGrant.Tenant;
            wfNames[i] = wfName;
            wfVers[i] = wfVer;
            scopes[i] = scope;
            expectedGens[i] = gen;
            expectedRevs[i] = expectedRev;
            invocationIds[i] = carrierInvId;
            carrierWorkIds[i] = carrierWorkId;
            prevLeaseIds[i] = entry.CurrentLease.LeaseId;
            nextNodes[i] = nextNode;
            stateJsons[i] = entry.Continuation.StateJson;
            loopsJsons[i] = entry.Continuation.LoopsJson;
            nextEffectScopes[i] = nextEffectScope;
            stagedJsons[i] = entry.Continuation.StagedJson;
            nextLeaseIds[i] = Guid.CreateVersion7();
            nextPayloadObjects[i] = hydratedNextPayload;
        }

        int appliedCount = 0;

        void CompleteRotatedWaiters(bool completeUnappliedAsNull)
        {
            if (appliedCount > 0)
            {
                this.WorkerPool.RecordFusedCompletions(appliedCount);
                appliedCount = 0;
            }

            for (int i = 0; i < count; i++)
            {
                var entry = batch[i];
                if (rotatedTimes[i] is { } rotatedAt)
                {
                    rotatedTimes[i] = null;
                    var nextLease = new AllocationLease(
                        carrierWorkIds[i],
                        nextLeaseIds[i],
                        rotatedAt + this.StepLeaseDuration,
                        entry.CurrentLease.Payload);
                    var nextGrant = new AllocatedWorkGrant(
                        tenants[i],
                        entry.CurrentGrant.InvocationId,
                        carrierWorkIds[i],
                        entry.CurrentGrant.AdmittedAt,
                        nextLease)
                    {
                        DirectSingleSlotRunToken = entry.CurrentGrant.DirectSingleSlotRunToken,
                        KernelLease = !asCarrier[i],
                    };
                    entry.Tcs.TrySetResult(new FusedNextStepGrant(nextGrant, nextLease, nextPayloadObjects[i]));
                }
                else if (completeUnappliedAsNull)
                {
                    this.RecordNonFusedCheckpointWrite();
                    entry.Tcs.TrySetResult(null);
                }
            }
        }

        var (connection, rented) = await this.OpenWorkflowBatchConnectionAsync();
        try
        {
            async Task SendAsync(bool kernel, List<int>? rows)
            {
                await using var cmd = new NpgsqlCommand(kernel ? HandOffLeaseCallSql : HandOffCallSql, connection);
                cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = rows is null ? ords : [.. rows] });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = rows is null ? tenants : Pick(tenants, rows) });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = rows is null ? wfNames : Pick(wfNames, rows) });
                cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = rows is null ? wfVers : Pick(wfVers, rows) });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = rows is null ? scopes : Pick(scopes, rows) });
                cmd.Parameters.Add(new NpgsqlParameter<long[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, TypedValue = rows is null ? expectedGens : Pick(expectedGens, rows) });
                cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = rows is null ? expectedRevs : Pick(expectedRevs, rows) });
                cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = rows is null ? carrierWorkIds : Pick(carrierWorkIds, rows) });
                cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = rows is null ? prevLeaseIds : Pick(prevLeaseIds, rows) });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = rows is null ? nextNodes : Pick(nextNodes, rows) });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = rows is null ? stateJsons : Pick(stateJsons, rows) });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = rows is null ? loopsJsons : Pick(loopsJsons, rows) });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = rows is null ? nextEffectScopes : Pick(nextEffectScopes, rows) });
                cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = rows is null ? stagedJsons : Pick(stagedJsons, rows) });
                cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = rows is null ? nextLeaseIds : Pick(nextLeaseIds, rows) });
                if (!kernel)
                {
                    cmd.Parameters.Add(new NpgsqlParameter<DateTimeOffset[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz, TypedValue = rows is null ? nextDeadlines! : Pick(nextDeadlines!, rows) });
                }

                cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = this.StepLeaseDuration });
                if (kernel)
                {
                    cmd.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = !this.PrefixGenerationScope });
                }
                else
                {
                    cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = rows is null ? invocationIds : Pick(invocationIds, rows) });
                }

                if (kernel)
                {
                    await using var reader = await cmd.ExecuteReaderAsync(CancellationToken.None);
                    while (await reader.ReadAsync(CancellationToken.None))
                    {
                        int ord = reader.GetInt32(0);
                        rotatedTimes[ord] = await reader.GetFieldValueAsync<DateTimeOffset>(1, CancellationToken.None);
                        appliedCount++;
                    }
                }
                else
                {
                    await using var tx = await LockCarriersAsync(cmd);
                    var stagedRotations = new List<(int Ord, DateTimeOffset RotatedAt)>(rows?.Count ?? count);
                    await using var reader = await cmd.ExecuteReaderAsync(CancellationToken.None);
                    while (await reader.ReadAsync(CancellationToken.None))
                    {
                        int ord = reader.GetInt32(0);
                        DateTimeOffset rotatedAt = await reader.GetFieldValueAsync<DateTimeOffset>(1, CancellationToken.None);
                        stagedRotations.Add((ord, rotatedAt));
                    }

                    await reader.CloseAsync();
                    await tx.CommitAsync();
                    for (int r = 0; r < stagedRotations.Count; r++)
                    {
                        var (ord, rotatedAt) = stagedRotations[r];
                        rotatedTimes[ord] = rotatedAt;
                        appliedCount++;
                    }
                }
            }

            bool allKernel = kernelRows is null;
            int expectedKernelCount = allKernel ? count : kernelRows!.Count;
            if (expectedKernelCount > 0)
            {
                await SendAsync(kernel: true, kernelRows);

                if (appliedCount < expectedKernelCount)
                {
                    nextDeadlines ??= new DateTimeOffset[count];
                    for (int i = 0; i < count; i++)
                    {
                        if (rotatedTimes[i] is null && !asCarrier[i])
                        {
                            (carrierRows ??= []).Add(i);
                            asCarrier[i] = true;
                            nextDeadlines[i] = ParseCarrierDeadline(i);
                        }
                    }

                    carrierRows?.Sort();
                }
            }

            if (carrierRows is { Count: > 0 })
            {
                await SendAsync(kernel: false, carrierRows);
            }

            await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: false);
        }
        catch (Exception)
        {
            try
            {
                await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: true);
            }
            finally
            {
                CompleteRotatedWaiters(completeUnappliedAsNull: false);
            }

            throw;
        }

        CompleteRotatedWaiters(completeUnappliedAsNull: true);
    }
}
