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
/// Generation-fenced owner for background loops (DR-28, BFI008).
/// Replaces detached <c>Task.Run</c> launches so every loop is tied to an explicit lifecycle
/// generation, cancelled together, and deterministically awaited on <see cref="StopAsync"/> or
/// <see cref="DisposeAsync"/>.
/// </summary>
internal sealed class TrackedLoopOwner : IAsyncDisposable
{
    private readonly Lock gate = new();
    private readonly List<Task> loops = [];
    private CancellationTokenSource? generationCts;
    private long generation;
    private bool disposed;

    /// <summary>Gets the current monotonic lifecycle generation.</summary>
    public long Generation => Volatile.Read(ref this.generation);

    /// <summary>Gets the number of active tracked loops.</summary>
    public int ActiveLoopCount
    {
        get
        {
            lock (this.gate)
            {
                return this.loops.Count;
            }
        }
    }

    /// <summary>Starts a tracked loop under the current lifecycle generation.</summary>
    /// <param name="loopBody">The loop delegate receiving the generation cancellation token.</param>
    /// <param name="outerCancellation">Optional outer cancellation token linked into the generation token.</param>
    /// <returns>The tracked task representing the loop lifetime.</returns>
    public Task StartLoop(Func<CancellationToken, Task> loopBody, CancellationToken outerCancellation = default)
    {
        ArgumentNullException.ThrowIfNull(loopBody);
        CancellationToken token;
        lock (this.gate)
        {
            ObjectDisposedException.ThrowIf(this.disposed, this);
            if (this.generationCts is null || this.generationCts.IsCancellationRequested)
            {
                this.generationCts?.Dispose();
                this.generationCts = outerCancellation.CanBeCanceled
                    ? CancellationTokenSource.CreateLinkedTokenSource(outerCancellation)
                    : new CancellationTokenSource();
                Interlocked.Increment(ref this.generation);
            }

            token = this.generationCts.Token;
        }

        var task = Task.Run(() => loopBody(token), CancellationToken.None);
        lock (this.gate)
        {
            if (this.disposed)
            {
                this.generationCts?.Cancel();
            }

            this.loops.Add(task);
        }

        return task;
    }

    /// <summary>Cancels the current generation and awaits completion of all tracked loops.</summary>
    /// <returns>A task that completes when every tracked loop has exited.</returns>
    public async Task StopAsync()
    {
        CancellationTokenSource? cts;
        Task[] snapshot;
        lock (this.gate)
        {
            cts = this.generationCts;
            this.generationCts = null;
            snapshot = [.. this.loops];
            this.loops.Clear();
        }

        if (cts is not null)
        {
            try
            {
                await cts.CancelAsync();
            }
            finally
            {
                cts.Dispose();
            }
        }

        if (snapshot.Length > 0)
        {
            await Task.WhenAll(snapshot);
        }
    }

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        lock (this.gate)
        {
            if (this.disposed)
            {
                return;
            }

            this.disposed = true;
        }

        await this.StopAsync();
    }
}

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
