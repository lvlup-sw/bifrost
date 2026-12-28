// =============================================================================
// <copyright file="SlotReservationAndConservationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Threading.Tasks;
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
