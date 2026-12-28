// =============================================================================
// <copyright file="LifecycleAndDrain.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace Bifrost.Durable.Workflow;

/// <summary>
/// Isolated batch drain runner ensuring one poison item never aborts processing of subsequent
/// valid items in the same batch (DR-28, BFI008).
/// </summary>
internal static class BatchDrainRunner
{
    /// <summary>Processes every item in <paramref name="items"/> with per-item exception isolation.</summary>
    /// <typeparam name="T">The item type.</typeparam>
    /// <param name="items">The batch items to drain.</param>
    /// <param name="handleItem">The asynchronous handler for one item.</param>
    /// <param name="onItemError">Structured error callback invoked when an individual item throws.</param>
    /// <param name="cancellationToken">Cancellation token aborting the drain loop.</param>
    /// <returns>Counts of succeeded and failed items.</returns>
    public static async ValueTask<(int Succeeded, int Failed)> ForEachIsolatedAsync<T>(
        IEnumerable<T> items,
        Func<T, CancellationToken, ValueTask> handleItem,
        Action<T, Exception> onItemError,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(items);
        ArgumentNullException.ThrowIfNull(handleItem);
        ArgumentNullException.ThrowIfNull(onItemError);

        int succeeded = 0;
        int failed = 0;
        foreach (var item in items)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                await handleItem(item, cancellationToken);
                succeeded++;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                failed++;
                onItemError(item, ex);
            }
        }

        return (succeeded, failed);
    }
}
