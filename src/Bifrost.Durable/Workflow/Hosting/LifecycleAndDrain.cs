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
    private Task stopping = Task.CompletedTask;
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
        return this.StartLoop(loopBody, static (body, token) => body(token), outerCancellation);
    }

    /// <summary>Registers a loop and its explicit state in one atomic admission step.</summary>
    public Task StartLoop<TState>(
        TState state,
        Func<TState, CancellationToken, Task> loopBody,
        CancellationToken outerCancellation = default)
    {
        ArgumentNullException.ThrowIfNull(loopBody);
        lock (this.gate)
        {
            ObjectDisposedException.ThrowIf(this.disposed, this);
            var token = this.GetGenerationToken(outerCancellation);
            var task = Task.Factory.StartNew(
                static boxed =>
                {
                    var (input, body, ct) = ((TState, Func<TState, CancellationToken, Task>, CancellationToken))boxed!;
                    return body(input, ct);
                },
                (state, loopBody, token),
                CancellationToken.None,
                TaskCreationOptions.DenyChildAttach,
                TaskScheduler.Default).Unwrap();
            this.loops.Add(task);
            return task;
        }
    }

    /// <summary>Cancels the current generation and awaits completion of all tracked loops.</summary>
    /// <returns>A task that completes when every tracked loop has exited.</returns>
    public Task StopAsync()
    {
        lock (this.gate)
        {
            return this.StopGeneration();
        }
    }

    /// <inheritdoc/>
    public ValueTask DisposeAsync()
    {
        lock (this.gate)
        {
            this.disposed = true;
            return new ValueTask(this.StopGeneration());
        }
    }

    private CancellationToken GetGenerationToken(CancellationToken outerCancellation)
    {
        if (this.generationCts is { IsCancellationRequested: false } active)
        {
            return active.Token;
        }

        if (this.generationCts is not null)
        {
            _ = this.StopGeneration();
        }

        this.generationCts = outerCancellation.CanBeCanceled
            ? CancellationTokenSource.CreateLinkedTokenSource(outerCancellation)
            : new CancellationTokenSource();
        Interlocked.Increment(ref this.generation);
        return this.generationCts.Token;
    }

    private Task StopGeneration()
    {
        if (this.generationCts is not { } source)
        {
            return this.stopping;
        }

        this.generationCts = null;
        this.loops.Add(this.stopping);
        var snapshot = this.loops.ToArray();
        this.loops.Clear();
        this.stopping = CancelAndDrainAsync(source, snapshot);
        return this.stopping;
    }

    private static async Task CancelAndDrainAsync(CancellationTokenSource source, Task[] snapshot)
    {
        using var lifetime = source;
        await Task.WhenAll(lifetime.CancelAsync(), Task.WhenAll(snapshot));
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
