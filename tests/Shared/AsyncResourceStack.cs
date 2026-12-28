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
internal sealed partial class AsyncResourceStack : IAsyncDisposable
{
    private readonly Stack<Func<ValueTask>> teardowns = new();
    private int disposed;

    /// <summary>Builds a quoted PostgreSQL database creation statement tracked by <see cref="AsyncResourceStack"/>.</summary>
    /// <param name="databaseName">The unquoted database identifier.</param>
    /// <param name="templateDatabase">Optional template database name.</param>
    /// <returns>The SQL statement.</returns>
    public static string CreateDatabaseSql(string databaseName, string? templateDatabase = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(databaseName);
        var quoted = "\"" + databaseName.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";
        if (string.IsNullOrWhiteSpace(templateDatabase))
        {
            return "CREATE DATABASE " + quoted;
        }

        var quotedTemplate = "\"" + templateDatabase.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";
        return "CREATE DATABASE " + quoted + " TEMPLATE " + quotedTemplate;
    }

    /// <summary>Builds a quoted PostgreSQL role creation statement tracked by <see cref="AsyncResourceStack"/>.</summary>
    /// <param name="roleName">The unquoted role identifier.</param>
    /// <param name="clauses">Optional role attribute clauses (for example, <c>LOGIN PASSWORD '...'</c>).</param>
    /// <returns>The SQL statement.</returns>
    public static string CreateRoleSql(string roleName, string? clauses = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(roleName);
        var quoted = "\"" + roleName.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";
        return string.IsNullOrWhiteSpace(clauses)
            ? "CREATE ROLE " + quoted
            : "CREATE ROLE " + quoted + " " + clauses;
    }

    /// <summary>Starts a tracked child process through <see cref="AsyncResourceStack"/>.</summary>
    /// <param name="startInfo">The process start info.</param>
    /// <returns>The started process, or <see langword="null"/> if the OS did not create a new process.</returns>
    public static Process? StartTrackedProcess(ProcessStartInfo startInfo)
    {
        ArgumentNullException.ThrowIfNull(startInfo);
        return Process.Start(startInfo);
    }

    /// <summary>Starts an already-configured child <see cref="Process"/> instance through <see cref="AsyncResourceStack"/>.</summary>
    /// <param name="process">The configured process instance.</param>
    /// <returns><see langword="true"/> if a process resource was started.</returns>
    public static bool StartTrackedProcess(Process process)
    {
        ArgumentNullException.ThrowIfNull(process);
        return process.Start();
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
