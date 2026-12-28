// =============================================================================
// <copyright file="SlotReservationAndConservationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Threading.Tasks;
using Bifrost.Concurrency;
using Bifrost.Conventions.Shared;
using Bifrost.Durable.Workflow;
using TUnit.Core;

namespace Bifrost.Durable.Tests;

/// <summary>
/// Verifies zero-allocation RAII capacity conservation for <see cref="SlotReservation"/> and
/// nested pool reentrancy detection via <see cref="PoolReentrancyDetector"/> (DR-27, BFI006, BFI011).
/// </summary>
public sealed class SlotReservationAndConservationTests
{
    [Test]
    public async Task SlotReservation_ReleasesExactRemainderOnPartialConsumptionAndException()
    {
        var owner = new CountingOwner();
        var token = new object();

        using (var reservation = new SlotReservation(owner, token, 5))
        {
            await Assert.That(reservation.Count).IsEqualTo(5);
            await Assert.That(reservation.Transfer(2)).IsSameReferenceAs(token);
            await Assert.That(reservation.Count).IsEqualTo(3);
        }

        await Assert.That(owner.ReleasedTotal).IsEqualTo(3);

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
        {
            using var reservation = new SlotReservation(owner, token, 4);
            _ = reservation.Transfer(1);
            throw new InvalidOperationException("Simulated failure after partial dispatch.");
        });

        await Assert.That(owner.ReleasedTotal).IsEqualTo(6);
    }

    [Test]
    public async Task AReturnedReservationCannotTouchTheNextRental()
    {
        var slots = new DirectPoolSlotTracker(4);
        using var first = slots.Reserve(2);
        var stale = first;
        first.Dispose();
        using var next = slots.Reserve(4);
        stale.Dispose();
        var transferred = stale.TransferAll();
        var remaining = next.Count;
        var inFlight = slots.InFlight;

        await Assert.That(stale.Count).IsZero();
        await Assert.That(stale.Token).IsNull();
        await Assert.That(transferred).IsNull();
        await Assert.That(remaining).IsEqualTo(4);
        await Assert.That(inFlight).IsEqualTo(4);
        Assert.Throws<InvalidOperationException>(() => stale.Transfer());
        next.Dispose();
        await Assert.That(slots.AvailableSlots).IsEqualTo(4);
    }

    [Test]
    public async Task HandoffWakeFollowsTheReaderGenerationAndRetainsSlotReturns()
    {
        var slots = new DirectPoolSlotTracker(1);
        using var first = new AsyncMonotonicWakeSignal();
        using var initial = new DirectPoolSlotTracker.HandoffSubscription(slots, first);
        initial.Dispose();

        using var current = new AsyncMonotonicWakeSignal();
        using var active = new DirectPoolSlotTracker.HandoffSubscription(slots, current);
        initial.Dispose();
        long observed = current.Observe();
        using var reserved = slots.Reserve(1);
        reserved.Dispose();

        await Assert.That(await current.WaitForNextBoundedAsync(observed, TimeSpan.FromSeconds(1))).IsTrue();
        await Assert.That(first.Observe()).IsZero();
        active.Dispose();
        long after = current.Observe();
        slots.NotifyHandoff();
        await Assert.That(current.Observe()).IsEqualTo(after);
    }

    [Test]
    public async Task DirectSlotsReleaseOnlyUnstartedClaimsAndWakeBothWaiters()
    {
        var slots = new DirectPoolSlotTracker(3);
        using var reserved = slots.Reserve(5);
        var pump = slots.WaitForReleaseAsync(TimeSpan.FromSeconds(30), CancellationToken.None);
        var handoff = slots.WaitForReleaseAsync(TimeSpan.FromSeconds(30), CancellationToken.None);
        reserved.Transfer(2);
        reserved.Dispose();
        await Task.WhenAll(pump, handoff).WaitAsync(TimeSpan.FromSeconds(10));

        await Assert.That(slots.InFlight).IsEqualTo(2);
        slots.Release(2);
        await Assert.That(slots.AvailableSlots).IsEqualTo(3);
    }

    [Test]
    public async Task SlotReservation_FullConsumptionReleasesZeroAndSteadyStateAllocatesZeroBytes()
    {
        var owner = new CountingOwner();
        var token = new object();

        using (var warmup = new SlotReservation(owner, token, 1))
        {
            _ = warmup.Transfer(1);
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 64; i++)
        {
            using var reservation = new SlotReservation(owner, token, 2);
            _ = reservation.Transfer(1);
            _ = reservation.Transfer(1);
        }

        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        await Assert.That(owner.ReleasedTotal).IsEqualTo(0);
        await Assert.That(allocated).IsEqualTo(0L);
    }

    [Test]
    [NotInParallel]
    public async Task PoolReentrancyDetector_ThrowsOnSamePoolAndAllowsDistinctPools()
    {
        bool previous = PoolReentrancyDetector.Enabled;
        PoolReentrancyDetector.Enabled = true;
        try
        {
            await ProcessPoolReentrancyDetectorAsync();
        }
        finally
        {
            PoolReentrancyDetector.Enabled = previous;
        }

        static async ValueTask ProcessPoolReentrancyDetectorAsync()
        {
            using var outer = PoolReentrancyDetector.Enter("pool-a");
            using (var distinct = PoolReentrancyDetector.Enter("pool-b"))
            {
                await Assert.ThrowsAsync<PoolReentrancyException>(() =>
                {
                    using var nested = PoolReentrancyDetector.Enter("pool-a");
                    return Task.CompletedTask;
                });
            }
        }
    }

    private sealed class CountingOwner : ISlotReservationOwner
    {
        public int ReleasedTotal { get; private set; }

        public void ReleaseReservedDirectSlots(object runToken, int count) => this.ReleasedTotal += count;
    }
}
