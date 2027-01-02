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
/// LIFO asynchronous teardown stack for test fixtures (DR-31, BFI013, U-24).
/// Registers cleanup callbacks before running migrations, role grants, or process/app startup
/// so partial fixture initialization never leaks databases, roles, processes, or hosts.
/// Strips coverage profiler and startup-hook environment variables from all child processes
/// by construction so subprocesses never inherit parent CLR profiler overhead.
/// </summary>
internal sealed partial class AsyncResourceStack : IAsyncDisposable
{
    private static readonly string[] ProfilerEnvironmentKeys =
    [
        "CORECLR_ENABLE_PROFILING",
        "CORECLR_PROFILER",
        "CORECLR_PROFILER_PATH",
        "CORECLR_PROFILER_PATH_32",
        "CORECLR_PROFILER_PATH_64",
        "DOTNET_STARTUP_HOOKS",
    ];

    private readonly Stack<Func<ValueTask>> teardowns = new();
    private int disposed;

    /// <summary>
    /// Removes CLR profiler, startup-hook, and code-coverage environment variables from
    /// <paramref name="startInfo"/> so child processes do not inherit parent coverage instrumentation.
    /// </summary>
    /// <param name="startInfo">The process start info to sanitize.</param>
    public static void StripProfilerEnvironment(ProcessStartInfo startInfo)
    {
        ArgumentNullException.ThrowIfNull(startInfo);
        foreach (var key in ProfilerEnvironmentKeys)
        {
            startInfo.Environment.Remove(key);
        }

        List<string>? coverageKeys = null;
        foreach (var key in startInfo.Environment.Keys)
        {
            if (!key.StartsWith("Microsoft_CodeCoverage_", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            coverageKeys ??= new List<string>();
            coverageKeys.Add(key);
        }

        if (coverageKeys is null)
        {
            return;
        }

        foreach (var key in coverageKeys)
        {
            startInfo.Environment.Remove(key);
        }
    }

    /// <summary>Starts a tracked child process through <see cref="AsyncResourceStack"/> with profiler variables stripped.</summary>
    /// <param name="startInfo">The process start info.</param>
    /// <returns>The started process, or <see langword="null"/> if the OS did not create a new process.</returns>
    public static Process? StartTrackedProcess(ProcessStartInfo startInfo)
    {
        ArgumentNullException.ThrowIfNull(startInfo);
        StripProfilerEnvironment(startInfo);
        return Process.Start(startInfo);
    }

    /// <summary>Starts an already-configured child <see cref="Process"/> instance through <see cref="AsyncResourceStack"/> with profiler variables stripped.</summary>
    /// <param name="process">The configured process instance.</param>
    /// <returns><see langword="true"/> if a process resource was started.</returns>
    public static bool StartTrackedProcess(Process process)
    {
        ArgumentNullException.ThrowIfNull(process);
        StripProfilerEnvironment(process.StartInfo);
        return process.Start();
    }

    /// <summary>
    /// Runs a child process to completion with profiler variables stripped, stdout/stderr captured,
    /// and a mandatory bounded timeout. Kills the entire process tree on timeout or cancellation.
    /// </summary>
    /// <param name="startInfo">The process start info.</param>
    /// <param name="timeout">Mandatory positive wall-clock timeout.</param>
    /// <param name="cancellationToken">Optional caller cancellation token.</param>
    /// <returns>The process exit code and captured stdout/stderr streams.</returns>
    public static async Task<(int ExitCode, string StandardOutput, string StandardError)> RunProcessAsync(
        ProcessStartInfo startInfo,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(startInfo);
        if (timeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(timeout), "Process timeout must be positive.");
        }

        startInfo.UseShellExecute = false;
        startInfo.RedirectStandardOutput = true;
        startInfo.RedirectStandardError = true;
        StripProfilerEnvironment(startInfo);

        await using var stack = new AsyncResourceStack();
        var process = stack.StartProcess(startInfo);
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(timeout);

        try
        {
            var stdoutTask = process.StandardOutput.ReadToEndAsync(deadline.Token);
            var stderrTask = process.StandardError.ReadToEndAsync(deadline.Token);
            await process.WaitForExitAsync(deadline.Token);
            var stdout = await stdoutTask;
            var stderr = await stderrTask;
            return (process.ExitCode, stdout, stderr);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException(
                $"Process '{startInfo.FileName} {startInfo.Arguments}' exceeded its {timeout.TotalSeconds:F1}s timeout.");
        }
    }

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
    /// Starts a child process with profiler variables stripped and immediately registers kill + disposal
    /// cleanup on the stack before any readiness checks run.
    /// </summary>
    /// <param name="startInfo">The process start info.</param>
    /// <returns>The started process.</returns>
    public Process StartProcess(ProcessStartInfo startInfo)
    {
        ArgumentNullException.ThrowIfNull(startInfo);
        StripProfilerEnvironment(startInfo);
        var process = Process.Start(startInfo)
            ?? throw new InvalidOperationException($"Failed to start process '{startInfo.FileName}'.");
        this.Push(async () =>
        {
            try
            {
                if (process.HasExited)
                {
                    return;
                }

                process.Kill(entireProcessTree: true);
                using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                await process.WaitForExitAsync(cts.Token);
            }
            catch (InvalidOperationException)
            {
            }
            catch (OperationCanceledException)
            {
            }
            finally
            {
                process.Dispose();
            }
        });
        return process;
    }

    /// <summary>
    /// Starts a background test loop with a linked cancellation token and registers unconditional
    /// cancel-and-await teardown on the LIFO stack so it always exits before earlier host or database cleanup.
    /// </summary>
    /// <param name="loop">The background loop delegate.</param>
    /// <param name="parentToken">The test cancellation token.</param>
    /// <returns>The running background task.</returns>
    public Task StartBackgroundTask(Func<CancellationToken, Task> loop, CancellationToken parentToken = default)
    {
        ArgumentNullException.ThrowIfNull(loop);
        var linked = CancellationTokenSource.CreateLinkedTokenSource(parentToken);
        Task background = loop(linked.Token);
        this.Push(async () =>
        {
            try
            {
                await linked.CancelAsync();
#pragma warning disable VSTHRD003
                await background;
#pragma warning restore VSTHRD003
            }
            catch (OperationCanceledException) when (linked.IsCancellationRequested)
            {
            }
            finally
            {
                linked.Dispose();
            }
        });
        return background;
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

        if (errors is { Count: > 1 })
        {
            throw new AggregateException("One or more test fixture teardown actions failed.", errors);
        }
    }
}
