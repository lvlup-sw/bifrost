// =============================================================================
// <copyright file="BufferCapacityTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Concurrency;

namespace Bifrost.Tests.Concurrency;

/// <summary>
/// Verifies buffer capacity resolution: explicit values in [0, 16] are honored, while the default
/// enables buffering (capacity 8) on multi-stripe queues and disables it (capacity 0) on single-stripe queues.
/// </summary>
public class BufferCapacityTests
{
    /// <summary>Explicit buffer capacities in [0, 16] are honored as configured.</summary>
    [Test]
    [Arguments(0, 0)]
    [Arguments(1, 1)]
    [Arguments(8, 8)]
    [Arguments(16, 16)]
    public async Task Create_BufferCapacity_HonorsExplicitValue(int requested, int expected)
    {
        var queue = ConcurrentPriorityQueue<int, int>.Create(new() { BufferCapacity = requested });

        await Assert.That(queue.BufferCapacity).IsEqualTo(expected);
        await Assert.That(queue.BufferCapacityForTest).IsEqualTo(expected);
    }

    /// <summary>Default construction enables capacity-8 buffering on multi-stripe queues and 0 on single-stripe queues.</summary>
    [Test]
    public async Task Create_DefaultBufferCapacity_EnablesOnMultiStripeAndDisablesOnSingleStripe()
    {
        var defaultQueue = new ConcurrentPriorityQueue<int, int>();
        await Assert.That(defaultQueue.BufferCapacity).IsEqualTo(8);

        var singleStripe = ConcurrentPriorityQueue<int, int>.Create(new() { StripeCount = 1 });
        await Assert.That(singleStripe.BufferCapacity).IsEqualTo(0);

        var explicitSingleStripeBuffered = ConcurrentPriorityQueue<int, int>.Create(new() { StripeCount = 1, BufferCapacity = 16 });
        await Assert.That(explicitSingleStripeBuffered.BufferCapacity).IsEqualTo(16);
    }

    /// <summary>Out-of-range buffer capacities throw ArgumentOutOfRangeException.</summary>
    [Test]
    [Arguments(-1)]
    [Arguments(17)]
    public async Task Create_InvalidBufferCapacity_Throws(int invalid)
    {
        await Assert.That(() => ConcurrentPriorityQueue<int, int>.Create(new() { BufferCapacity = invalid }))
            .Throws<ArgumentOutOfRangeException>();
    }
}
