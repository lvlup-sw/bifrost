// =============================================================================
// <copyright file="ChannelCoalesceReader.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Bifrost.Conventions;

namespace Bifrost.Concurrency;

/// <summary>
/// Bounded coalescing batch reader over <see cref="ChannelReader{T}"/> using <see cref="DeadlineScope"/>
/// so micro-batch coalesce windows pay zero <see cref="CancellationTokenSource"/> heap allocations in steady state (BFI023).
/// </summary>
[ResourcePrimitive]
internal static class ChannelCoalesceReader
{
    /// <summary>
    /// Waits for at least one item on <paramref name="reader"/>, then drains up to <paramref name="maxBatchSize"/>
    /// items—optionally coalescing additional arrivals within <paramref name="coalesceWindow"/>.
    /// </summary>
    /// <typeparam name="T">The channel item type.</typeparam>
    /// <param name="reader">The source channel reader.</param>
    /// <param name="destination">The list cleared or appended with drained items.</param>
    /// <param name="maxBatchSize">The maximum items to collect in one batch.</param>
    /// <param name="coalesceWindow">Optional micro-batch window for additional arrivals (<see cref="TimeSpan.Zero"/> disables timed coalescing).</param>
    /// <param name="cancellationToken">The caller cancellation token.</param>
    /// <param name="timeProvider">Optional clock provider.</param>
    /// <returns><see langword="true"/> when one or more items were collected; <see langword="false"/> when the channel completed empty.</returns>
    public static async ValueTask<bool> ReadCoalescedBatchAsync<T>(
        ChannelReader<T> reader,
        List<T> destination,
        int maxBatchSize,
        TimeSpan coalesceWindow,
        CancellationToken cancellationToken,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(reader);
        ArgumentNullException.ThrowIfNull(destination);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBatchSize);

        if (!await WaitForFirstItemAsync(reader, destination, cancellationToken))
        {
            return false;
        }

        DrainImmediatelyAvailable(reader, destination, maxBatchSize);
        if (destination.Count >= maxBatchSize || coalesceWindow <= TimeSpan.Zero)
        {
            return true;
        }

        await FillWithinWindowAsync(reader, destination, maxBatchSize, coalesceWindow, cancellationToken, timeProvider);
        return true;
    }

    /// <summary>Waits up to <paramref name="timeout"/> for <paramref name="reader"/> to become readable without throwing on timeout.</summary>
    /// <typeparam name="T">The channel item type.</typeparam>
    /// <param name="reader">The source channel reader.</param>
    /// <param name="timeout">The bounded wait duration.</param>
    /// <param name="cancellationToken">The caller cancellation token.</param>
    /// <param name="timeProvider">Optional clock provider.</param>
    /// <returns><see langword="true"/> if readable before <paramref name="timeout"/>; <see langword="false"/> on timeout or channel completion.</returns>
    public static async ValueTask<bool> WaitToReadBoundedAsync<T>(
        ChannelReader<T> reader,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(reader);
        using var deadline = DeadlineScope.Start(cancellationToken, timeout, timeProvider, reuseSource: true);
        try
        {
            return await reader.WaitToReadAsync(deadline.Token);
        }
        catch (OperationCanceledException ex) when (deadline.IsTimeout(ex))
        {
            if (deadline.IsDeadlineExpired)
            {
                return false;
            }

            throw deadline.Translate(ex);
        }
    }

    private static async ValueTask<bool> WaitForFirstItemAsync<T>(
        ChannelReader<T> reader,
        List<T> destination,
        CancellationToken cancellationToken)
    {
        while (await reader.WaitToReadAsync(cancellationToken))
        {
            if (!reader.TryRead(out T? item))
            {
                continue;
            }

            destination.Add(item);
            return true;
        }

        return false;
    }

    /// <summary>Appends already queued items up to the batch limit, without starting a timer.</summary>
    internal static void DrainImmediatelyAvailable<T>(ChannelReader<T> reader, List<T> destination, int maxBatchSize)
    {
        while (destination.Count < maxBatchSize && reader.TryRead(out T? item))
        {
            destination.Add(item);
        }
    }

    private static async ValueTask FillWithinWindowAsync<T>(
        ChannelReader<T> reader,
        List<T> destination,
        int maxBatchSize,
        TimeSpan coalesceWindow,
        CancellationToken cancellationToken,
        TimeProvider? timeProvider)
    {
        using var deadline = DeadlineScope.Start(cancellationToken, coalesceWindow, timeProvider, reuseSource: true);
        try
        {
            while (destination.Count < maxBatchSize)
            {
                if (!await reader.WaitToReadAsync(deadline.Token))
                {
                    return;
                }

                DrainImmediatelyAvailable(reader, destination, maxBatchSize);
            }
        }
        catch (OperationCanceledException ex) when (deadline.IsTimeout(ex))
        {
            if (deadline.IsDeadlineExpired)
            {
                return;
            }

            throw deadline.Translate(ex);
        }
    }
}
