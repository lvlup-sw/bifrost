// =============================================================================
// <copyright file="TrackedLoopOwner.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace Bifrost.Concurrency;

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
    private int pruneAt = 16;

    /// <summary>
    /// Publishes one shutdown task before invoking its callbacks. Concurrent callers join the same
    /// operation, including the original cancellation token and every fault reported by the drain.
    /// The caller serializes the decision to stop with admission.
    /// </summary>
    internal static Task StopOnceAsync<TState>(
        ref TaskCompletionSource? completion, TState state, Func<TState, Task> stop) =>
        GetOrStartStop(ref completion, state, stop).Task;

    private static TaskCompletionSource GetOrStartStop<TState>(
        ref TaskCompletionSource? completion, TState state, Func<TState, Task> stop)
    {
        ArgumentNullException.ThrowIfNull(stop);
        if (Volatile.Read(ref completion) is { } stopping)
        {
            return stopping;
        }

        var signal = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        if (Interlocked.CompareExchange(ref completion, signal, null) is { } published)
        {
            return published;
        }

        InvokeAndPublish(signal, state, stop);
        return signal;
    }

    /// <summary>
    /// Registers an inline operation before the producer runs. Shutdown sees the reservation even
    /// when the producer calls back into the owner before returning its task.
    /// </summary>
    internal bool TryStartInline<TState>(TState state, Func<TState, Task> start, CancellationToken lifetime)
    {
        ArgumentNullException.ThrowIfNull(start);
        TaskCompletionSource signal;
        lock (this.gate)
        {
            if (this.disposed || lifetime.IsCancellationRequested)
            {
                return false;
            }

            _ = this.GetGenerationToken(default);
            signal = new(TaskCreationOptions.RunContinuationsAsynchronously);
            this.AddTask(signal.Task);
        }

        InvokeAndPublish(signal, state, start);
        return true;
    }

    private static void InvokeAndPublish<TState>(TaskCompletionSource signal, TState state, Func<TState, Task> start)
    {
        try
        {
            var pending = start(state);
            if (pending.IsCompleted)
            {
                signal.SetFromTask(pending);
                return;
            }

            _ = pending.ContinueWith(static (task, target) => ((TaskCompletionSource)target!).SetFromTask(task),
                signal, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        }
        catch (OperationCanceledException error) when (error.CancellationToken.IsCancellationRequested)
        {
            signal.SetCanceled(error.CancellationToken);
        }
        catch (Exception failure)
        {
            signal.SetException(failure);
        }
    }

    /// <summary>Releases a cancellation source or other late resource when its last task finishes, on the default scheduler.</summary>
    internal static void DisposeAfter(Task pending, IDisposable owner)
    {
        if (pending.IsCompleted)
        {
            owner.Dispose();
            return;
        }

        _ = pending.ContinueWith(static (_, state) => ((IDisposable)state!).Dispose(),
            owner, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
    }

    /// <summary>Publishes the outcome of a run to its readers without tying their waits to the producer's lifetime.</summary>
    internal static void Publish<TResult>(TaskCompletionSource<TResult> target, Task<TResult> pending)
    {
        if (pending.IsCompleted)
        {
            target.SetFromTask(pending);
            return;
        }

        _ = pending.ContinueWith(static (task, destination) => ((TaskCompletionSource<TResult>)destination!).SetFromTask(task),
            target, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
    }

    /// <summary>Gets the current monotonic lifecycle generation.</summary>
    public long Generation => Volatile.Read(ref this.generation);

    /// <summary>Gets the number of active tracked loops.</summary>
    public int ActiveLoopCount
    {
        get
        {
            lock (this.gate)
            {
                int active = 0;
                foreach (Task task in this.loops)
                {
                    active += task.IsCompleted ? 0 : 1;
                }

                return active;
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
            this.AddTask(task);
            return task;
        }
    }

    /// <summary>
    /// Adopts a pending operation started inline by a producer in this generation. The producer
    /// owns its cancellation or completion signal and must release it before draining the owner.
    /// </summary>
    public void TrackPending(Task task)
    {
        ArgumentNullException.ThrowIfNull(task);
        lock (this.gate)
        {
            ObjectDisposedException.ThrowIf(this.disposed, this);
            _ = this.GetGenerationToken(default);
            this.AddTask(task);
        }
    }

    /// <summary>Joins the current snapshot without cancelling the generation or closing admission.</summary>
    /// <remarks>An empty generation shares the published stop task. A single loop needs no aggregate
    /// once the previous generation has drained successfully.</remarks>
    internal Task WhenAllAsync()
    {
        lock (this.gate)
        {
            return this.loops.Count switch
            {
                0 => this.stopping,
                1 when this.stopping.IsCompletedSuccessfully => this.loops[0],
                1 => Task.WhenAll(this.stopping, this.loops[0]),
                _ when this.stopping.IsCompletedSuccessfully => Task.WhenAll(this.loops),
                _ => Task.WhenAll(this.stopping, Task.WhenAll(this.loops)),
            };
        }
    }

    /// <summary>
    /// After the producer closes external admission, join its remaining work, including any retries
    /// registered before their parent completes. Cancellation stays with the owner.
    /// </summary>
    internal async Task DrainAsync()
    {
        while (true)
        {
            await this.WhenAllAsync().ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            if (this.CompletedDrain() is not { } completed)
            {
                continue;
            }

            await completed;
            return;
        }
    }

    /// <summary>Include finished retries as well as their parents when reporting faults.</summary>
    private Task? CompletedDrain()
    {
        lock (this.gate)
        {
            this.loops.RemoveAll(static operation => operation.IsCompletedSuccessfully);
            return this.loops.Exists(static operation => !operation.IsCompleted) ? null : this.WhenAllAsync();
        }
    }

    /// <summary>Starts every disposal even if an earlier owner fails before returning its value task.</summary>
    internal static Task DisposeAllAsync<T>(IEnumerable<T> owners)
        where T : IAsyncDisposable =>
        Task.WhenAll(owners.Select(static async owner => await owner.DisposeAsync()));

    /// <summary>
    /// Waits for a free slot before a single producer starts another operation. A completed fault
    /// stops admission and remains observable when the owner drains. The producer owns admission order.
    /// </summary>
    internal async ValueTask WaitForCapacityAsync(int capacity)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        Task<Task> next;
        lock (this.gate)
        {
            ObjectDisposedException.ThrowIf(this.disposed, this);
            this.loops.RemoveAll(static operation => operation.IsCompletedSuccessfully);
            var stopped = this.loops.Find(static operation => operation.IsFaulted || operation.IsCanceled);
            if (stopped is null && this.loops.Count < capacity)
            {
                return;
            }

            next = stopped is null ? Task.WhenAny(this.loops) : Task.FromResult(stopped);
        }

        var completed = await next;
        await completed;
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

    /// <summary>
    /// Reclaim successful operations during admission. Retain faults and cancellations for the drain.
    /// Grow the scan interval with the active set to keep bulk admission linear.
    /// </summary>
    private void AddTask(Task task)
    {
        if (this.loops.Count >= this.pruneAt)
        {
            this.loops.RemoveAll(static loop => loop.IsCompletedSuccessfully);
            this.pruneAt = Math.Max(16, this.loops.Count * 2);
        }

        this.loops.Add(task);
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
        this.pruneAt = 16;
        this.stopping = CancelAndDrainAsync(source, snapshot);
        return this.stopping;
    }

    private static async Task CancelAndDrainAsync(CancellationTokenSource source, Task[] snapshot)
    {
        using var lifetime = source;
        await Task.WhenAll(lifetime.CancelAsync(), Task.WhenAll(snapshot));
    }
}
