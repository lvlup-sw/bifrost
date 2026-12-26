// =============================================================================
// <copyright file="AsyncResourceStack.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;

namespace Bifrost.Tests.Shared;

/// <summary>
/// LIFO asynchronous teardown stack for test fixtures (DR-31, BFI013).
/// Registers cleanup callbacks before running migrations, role grants, or process/app startup
/// so partial fixture initialization never leaks databases, roles, processes, or hosts.
/// </summary>
internal sealed class AsyncResourceStack : IAsyncDisposable
{
    private readonly Stack<Func<ValueTask>> teardowns = new();
    private int disposed;

    /// <summary>Registers an asynchronous cleanup callback to run on disposal in LIFO order.</summary>
    /// <param name="teardown">The cleanup delegate.</param>
    public void Push(Func<ValueTask> teardown)
    {
        ArgumentNullException.ThrowIfNull(teardown);
        if (Volatile.Read(ref this.disposed) != 0)
        {
            throw new ObjectDisposedException(nameof(AsyncResourceStack));
        }

        lock (this.teardowns)
        {
            this.teardowns.Push(teardown);
        }
    }

    /// <summary>Registers a synchronous <see cref="IDisposable"/> resource for LIFO disposal.</summary>
    /// <typeparam name="T">The disposable resource type.</typeparam>
    /// <param name="resource">The resource to track.</param>
    /// <returns>The tracked resource.</returns>
    public T Track<T>(T resource)
        where T : IDisposable
    {
        ArgumentNullException.ThrowIfNull(resource);
        this.Push(() =>
        {
            resource.Dispose();
            return ValueTask.CompletedTask;
        });
        return resource;
    }

    /// <summary>Registers an <see cref="IAsyncDisposable"/> resource for LIFO disposal.</summary>
    /// <typeparam name="T">The async-disposable resource type.</typeparam>
    /// <param name="resource">The resource to track.</param>
    /// <returns>The tracked resource.</returns>
    public T TrackAsync<T>(T resource)
        where T : IAsyncDisposable
    {
        ArgumentNullException.ThrowIfNull(resource);
        this.Push(resource.DisposeAsync);
        return resource;
    }

    /// <summary>
    /// Starts a child process and immediately registers kill + disposal cleanup on the stack before
    /// any readiness checks run.
    /// </summary>
    /// <param name="startInfo">The process start info.</param>
    /// <returns>The started process.</returns>
    public Process StartProcess(ProcessStartInfo startInfo)
    {
        ArgumentNullException.ThrowIfNull(startInfo);
        var process = Process.Start(startInfo)
            ?? throw new InvalidOperationException($"Failed to start process '{startInfo.FileName}'.");
        this.Push(async () =>
        {
            try
            {
                if (!process.HasExited)
                {
                    process.Kill(entireProcessTree: true);
                    using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                    await process.WaitForExitAsync(cts.Token);
                }
            }
            catch (InvalidOperationException)
            {
                // Process already exited before Kill was invoked.
            }
            catch (OperationCanceledException)
            {
                // Exit wait timed out after SIGKILL; dispose handle regardless.
            }
            finally
            {
                process.Dispose();
            }
        });
        return process;
    }

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref this.disposed, 1) != 0)
        {
            return;
        }

        List<Func<ValueTask>> actions;
        lock (this.teardowns)
        {
            actions = new List<Func<ValueTask>>(this.teardowns);
            this.teardowns.Clear();
        }

        List<Exception>? errors = null;
        foreach (var action in actions)
        {
            try
            {
                await action();
            }
            catch (Exception ex)
            {
                errors ??= new List<Exception>();
                errors.Add(ex);
            }
        }

        if (errors is { Count: 1 })
        {
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(errors[0]).Throw();
        }
        else if (errors is { Count: > 1 })
        {
            throw new AggregateException("One or more test fixture teardown actions failed.", errors);
        }
    }
}
