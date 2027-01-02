// =============================================================================
// <copyright file="AdaptiveLaneAndRecoveryServiceTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using Bifrost.Durable.Workflow.Kernel;

namespace Bifrost.Durable.Tests;

/// <summary>
/// Acceptance tests for Issue #652 Item 5 (adaptive lane filling boundaries)
/// and Item 4 (recovery service guarantee under sustained ordinary load and host takeover).
/// </summary>
public sealed class AdaptiveLaneAndRecoveryServiceTests
{
    [Test]
    public async Task AdaptiveFillingProbesAllBoundaries(CancellationToken ct)
    {
        var policy = new AdaptiveLanePolicy(
            HardCap: 128,
            LowTarget: 4,
            QuietMicroseconds: 50,
            HorizonMicroseconds: 1000,
            OrdinaryAgeCutoffMicroseconds: 600,
            RecoveryAgeCutoffMicroseconds: 200,
            TotalAdmissionCapacity: 256,
            RecoveryAdmissionReserve: 32,
            RecoverySelectionFloor: 8).Validated();

        int[] prevCounts = [0, 1, 2, 3, 4, 32, 64, 65, 128, 500];
        int[] expectedTargets = [4, 4, 4, 6, 8, 64, 128, 128, 128, 128];
        for (int i = 0; i < prevCounts.Length; i++)
        {
            await Assert.That(policy.ComputeTarget(prevCounts[i])).IsEqualTo(expectedTargets[i]);
        }

        const int previous = 8;
        var boundaryCases = new (AdaptiveLaneSample Sample, bool ExpectedWait)[]
        {
            (new AdaptiveLaneSample(15, 10, 10, 10, 10), true),
            (new AdaptiveLaneSample(16, 10, 10, 10, 10), false),
            (new AdaptiveLaneSample(17, 10, 10, 10, 10), false),
            (new AdaptiveLaneSample(2, 999, 0, 100, 50), true),
            (new AdaptiveLaneSample(2, 1000, 0, 100, 50), false),
            (new AdaptiveLaneSample(2, 1001, 0, 100, 50), false),
            (new AdaptiveLaneSample(2, 49, 49, 49, 49), true),
            (new AdaptiveLaneSample(2, 50, 50, 50, 50), false),
            (new AdaptiveLaneSample(2, 51, 51, 51, 51), false),
            (new AdaptiveLaneSample(2, 100, 0, 599, 10), true),
            (new AdaptiveLaneSample(2, 100, 0, 600, 10), false),
            (new AdaptiveLaneSample(2, 100, 0, 601, 10), false),
            (new AdaptiveLaneSample(2, 100, 0, 100, 199), true),
            (new AdaptiveLaneSample(2, 100, 0, 100, 200), false),
            (new AdaptiveLaneSample(2, 100, 0, 100, 201), false),
        };

        var capturedFrames = new List<int[]>();
        foreach (var (sample, expectedWait) in boundaryCases)
        {
            bool actualWait = policy.ShouldWait(previous, sample);
            await Assert.That(actualWait).IsEqualTo(expectedWait);
            capturedFrames.Add(
            [
                sample.Depth,
                (int)sample.ElapsedMicroseconds,
                (int)sample.QuietMicroseconds,
                (int)sample.OrdinaryHeadAgeMicroseconds,
                (int)sample.RecoveryHeadAgeMicroseconds,
                actualWait ? 0 : 1,
            ]);
        }

        if (Environment.GetEnvironmentVariable("BIFROST_MODEL_CAPTURE") is not { Length: > 0 } captureDir)
        {
            return;
        }

        capturedFrames.Add([expectedTargets[0], expectedTargets[3], expectedTargets[4], expectedTargets[5], expectedTargets[6], 1]);
        await File.WriteAllTextAsync(
            Path.Combine(captureDir, "adaptive_r14.json"),
            JsonSerializer.Serialize(capturedFrames) + "\n",
            ct);
    }

    [Test]
    public async Task RecoveryFloorGuaranteesBoundedServiceUnderSustainedOrdinarySaturationAndTakeover(CancellationToken ct)
    {
        var policy = new AdaptiveLanePolicy(
            HardCap: 10,
            LowTarget: 2,
            QuietMicroseconds: 50,
            HorizonMicroseconds: 1000,
            OrdinaryAgeCutoffMicroseconds: 1000,
            RecoveryAgeCutoffMicroseconds: 200,
            TotalAdmissionCapacity: 64,
            RecoveryAdmissionReserve: 24,
            RecoverySelectionFloor: 3).Validated();

        var queueHost1 = new AdaptiveLaneAdmissionQueue<(Guid OpId, string Label, string? Tenant)>(policy);
        int ordinarySeq = 0;
        for (int i = 0; i < 50; i++)
        {
            bool admitted = queueHost1.TryAdmit(LaneWorkClass.Ordinary, (Guid.CreateVersion7(), $"ord-{++ordinarySeq}", $"t-{i % 3}"), nowMicroseconds: i);
            await Assert.That(admitted).IsEqualTo(i < 40);
        }

        var repairIds = new List<Guid>(10);
        for (int k = 0; k < 10; k++)
        {
            Guid id = Guid.CreateVersion7();
            repairIds.Add(id);
            await Assert.That(queueHost1.TryAdmit(LaneWorkClass.Recovery, (id, $"repair-{k}", null), nowMicroseconds: 100 + k)).IsTrue();
        }

        var (servedRepairOrder, repairDrainObserved, ordinaryServed, captureRows) =
            DrainWithTakeover(policy, queueHost1, repairIds.Count, ref ordinarySeq);

        await Assert.That(servedRepairOrder).IsEquivalentTo(repairIds);
        for (int k = 0; k < repairIds.Count; k++)
        {
            int observedDrain = repairDrainObserved[repairIds[k]];
            int maxAllowedDrain = policy.MaxQualifyingDrainsForRecovery(k);
            await Assert.That(observedDrain).IsLessThanOrEqualTo(maxAllowedDrain);
        }

        await Assert.That(ordinaryServed).IsGreaterThanOrEqualTo(28);

        var recoveryOnlyQueue = new AdaptiveLaneAdmissionQueue<(Guid OpId, string Label)>(policy);
        for (int i = 0; i < 10; i++)
        {
            await Assert.That(recoveryOnlyQueue.TryAdmit(LaneWorkClass.Recovery, (Guid.CreateVersion7(), $"rec-only-{i}"), nowMicroseconds: 900 + i)).IsTrue();
        }

        var (ordEmpty, recFull) = recoveryOnlyQueue.TakeBatch();
        await Assert.That(ordEmpty.Count).IsEqualTo(0);
        await Assert.That(recFull.Count).IsEqualTo(10);
        recoveryOnlyQueue.ConfirmDrained(0, recFull.Count);

        if (Environment.GetEnvironmentVariable("BIFROST_MODEL_CAPTURE") is not { Length: > 0 } captureDir)
        {
            return;
        }

        await File.WriteAllTextAsync(
            Path.Combine(captureDir, "recovery_floor_r14.json"),
            JsonSerializer.Serialize(captureRows) + "\n",
            ct);
    }

    private static (List<Guid> ServedOrder, Dictionary<Guid, int> DrainObserved, int OrdinaryServed, List<int[]> CaptureRows) DrainWithTakeover(
        AdaptiveLanePolicy policy,
        AdaptiveLaneAdmissionQueue<(Guid OpId, string Label, string? Tenant)> queueHost1,
        int targetRepairs,
        ref int ordinarySeq)
    {
        int qualifyingDrains = 0;
        int ordinaryServed = 0;
        var repairDrainObserved = new Dictionary<Guid, int>();
        var servedRepairOrder = new List<Guid>();
        var captureRows = new List<int[]>();
        var activeQueue = queueHost1;

        while (repairDrainObserved.Count < targetRepairs)
        {
            FillOrdinary(activeQueue, ref ordinarySeq);
            if (qualifyingDrains == 2 && ReferenceEquals(activeQueue, queueHost1))
            {
                activeQueue = TakeOverQueue(policy, activeQueue);
            }

            var (ordBatch, recBatch) = activeQueue.TakeBatch();
            activeQueue.ConfirmDrained(ordBatch.Count, recBatch.Count);
            qualifyingDrains++;
            ordinaryServed += ordBatch.Count;
            RecordRepairs(recBatch, qualifyingDrains, servedRepairOrder, repairDrainObserved);
            captureRows.Add([qualifyingDrains, ordBatch.Count, recBatch.Count, targetRepairs - repairDrainObserved.Count]);
        }

        return (servedRepairOrder, repairDrainObserved, ordinaryServed, captureRows);
    }

    private static void FillOrdinary(
        AdaptiveLaneAdmissionQueue<(Guid OpId, string Label, string? Tenant)> queue,
        ref int ordinarySeq)
    {
        while (queue.TryAdmit(LaneWorkClass.Ordinary, (Guid.CreateVersion7(), $"ord-{++ordinarySeq}", $"t-{ordinarySeq % 3}"), nowMicroseconds: 200 + ordinarySeq))
        {
        }
    }

    private static AdaptiveLaneAdmissionQueue<(Guid OpId, string Label, string? Tenant)> TakeOverQueue(
        AdaptiveLanePolicy policy,
        AdaptiveLaneAdmissionQueue<(Guid OpId, string Label, string? Tenant)> activeQueue)
    {
        var queueHost2 = new AdaptiveLaneAdmissionQueue<(Guid OpId, string Label, string? Tenant)>(policy);
        var (remOrd, remRec) = activeQueue.TakeBatch(batchCap: 100);
        activeQueue.ConfirmDrained(remOrd.Count, remRec.Count);
        foreach (var o in remOrd)
        {
            _ = queueHost2.TryAdmit(LaneWorkClass.Ordinary, o, nowMicroseconds: 500);
        }

        foreach (var r in remRec)
        {
            _ = queueHost2.TryAdmit(LaneWorkClass.Recovery, r, nowMicroseconds: 500);
        }

        return queueHost2;
    }

    private static void RecordRepairs(
        List<(Guid OpId, string Label, string? Tenant)> recBatch,
        int qualifyingDrains,
        List<Guid> servedRepairOrder,
        Dictionary<Guid, int> repairDrainObserved)
    {
        foreach (var r in recBatch)
        {
            servedRepairOrder.Add(r.OpId);
            repairDrainObserved[r.OpId] = qualifyingDrains;
        }
    }
}
