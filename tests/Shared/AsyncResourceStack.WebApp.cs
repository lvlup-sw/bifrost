// =============================================================================
// <copyright file="AsyncResourceStack.WebApp.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Bifrost.Tests.Shared;

internal sealed partial class AsyncResourceStack
{
    internal static readonly TimeSpan DefaultWebApplicationShutdownTimeout = TimeSpan.FromSeconds(2);

    [ModuleInitializer]
    internal static void DisableTestHostConfigReloadWatchers()
    {
        if (string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DOTNET_HOSTBUILDER__RELOADCONFIGONCHANGE")))
        {
            Environment.SetEnvironmentVariable("DOTNET_HOSTBUILDER__RELOADCONFIGONCHANGE", "false");
        }
    }

    /// <summary>
    /// Configures a bounded <see cref="HostOptions.ShutdownTimeout"/> on a test <see cref="WebApplicationBuilder"/>
    /// so a leaked request fails fast instead of hanging for the 30-second ASP.NET Core default.
    /// </summary>
    /// <param name="builder">The web application builder.</param>
    /// <param name="timeout">Optional shutdown timeout override; defaults to 2 seconds.</param>
    public static void ConfigureBoundedShutdown(WebApplicationBuilder builder, TimeSpan? timeout = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        TimeSpan effective = timeout ?? DefaultWebApplicationShutdownTimeout;
        builder.Services.Configure<HostOptions>(options => options.ShutdownTimeout = effective);
    }

    /// <summary>
    /// Starts a <see cref="WebApplication"/> test host through <see cref="AsyncResourceStack"/>.
    /// </summary>
    /// <param name="app">The web application instance.</param>
    /// <param name="cancellationToken">Optional cancellation token.</param>
    /// <returns>A task completing when the web application has started.</returns>
    public static Task StartWebApplicationAsync(WebApplication app, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(app);
        return app.StartAsync(cancellationToken);
    }

    /// <summary>
    /// Stops a <see cref="WebApplication"/> test host under an explicit <see cref="ShutdownMode"/> budget.
    /// </summary>
    /// <param name="app">The web application instance to stop.</param>
    /// <param name="mode">Whether to stop gracefully within a bounded budget or simulate an immediate crash.</param>
    /// <param name="timeout">Optional timeout override for <see cref="ShutdownMode.GracefulBounded"/>; defaults to 2 seconds.</param>
    /// <returns>A task completing when the web application has stopped.</returns>
    public static Task StopWebApplicationAsync(
        WebApplication app,
        ShutdownMode mode = ShutdownMode.GracefulBounded,
        TimeSpan? timeout = null)
    {
        ArgumentNullException.ThrowIfNull(app);
        if (mode == ShutdownMode.SimulatedCrash)
        {
            return StopSimulatedCrashAsync(app);
        }

        return StopGracefulBoundedAsync(app, timeout ?? DefaultWebApplicationShutdownTimeout);
    }

    /// <summary>
    /// Stops and disposes a <see cref="WebApplication"/> test host, guaranteeing disposal even if bounded shutdown times out.
    /// </summary>
    /// <param name="app">The web application instance to stop and dispose.</param>
    /// <param name="mode">Whether to stop gracefully within a bounded budget or simulate an immediate crash.</param>
    /// <param name="timeout">Optional timeout override for <see cref="ShutdownMode.GracefulBounded"/>; defaults to 2 seconds.</param>
    /// <returns>A value task completing after stop and disposal.</returns>
    public static async ValueTask StopAndDisposeWebApplicationAsync(
        WebApplication app,
        ShutdownMode mode = ShutdownMode.GracefulBounded,
        TimeSpan? timeout = null)
    {
        ArgumentNullException.ThrowIfNull(app);
        try
        {
            await StopWebApplicationAsync(app, mode, timeout);
        }
        finally
        {
            await app.DisposeAsync();
        }
    }

    /// <summary>
    /// Starts a <see cref="WebApplication"/> and registers LIFO asynchronous stop + disposal on this stack.
    /// </summary>
    /// <param name="app">The web application instance.</param>
    /// <param name="cancellationToken">Optional cancellation token.</param>
    /// <returns>The started web application.</returns>
    public async Task<WebApplication> StartAndTrackWebApplicationAsync(WebApplication app, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(app);
        this.Push(async () =>
        {
            try
            {
                await StopWebApplicationAsync(app, ShutdownMode.GracefulBounded);
            }
            finally
            {
                await app.DisposeAsync();
            }
        });
        await app.StartAsync(cancellationToken);
        return app;
    }

    private static async Task StopSimulatedCrashAsync(WebApplication app)
    {
        try
        {
            await app.StopAsync(new CancellationToken(canceled: true));
        }
        catch (OperationCanceledException)
        {
        }
    }

    private static async Task StopGracefulBoundedAsync(WebApplication app, TimeSpan budget)
    {
        using var cts = new CancellationTokenSource(budget);
        try
        {
            await app.StopAsync(cts.Token).WaitAsync(budget + TimeSpan.FromSeconds(1));
        }
        catch (TimeoutException ex)
        {
            throw new TimeoutException(
                $"WebApplication shutdown exceeded bounded budget of {budget.TotalMilliseconds:F0}ms.",
                ex);
        }
        catch (OperationCanceledException ex) when (cts.IsCancellationRequested)
        {
            throw new TimeoutException(
                $"WebApplication shutdown exceeded bounded budget of {budget.TotalMilliseconds:F0}ms.",
                ex);
        }

        if (cts.IsCancellationRequested)
        {
            throw new TimeoutException(
                $"WebApplication shutdown exceeded bounded budget of {budget.TotalMilliseconds:F0}ms.");
        }
    }
}

/// <summary>
/// Controls how a test <see cref="WebApplication"/> host is stopped.
/// </summary>
internal enum ShutdownMode
{
    /// <summary>Stops gracefully within a bounded timeout and throws <see cref="TimeoutException"/> on hang.</summary>
    GracefulBounded,

    /// <summary>Aborts host shutdown immediately with an already-canceled token to simulate a host crash.</summary>
    SimulatedCrash,
}
