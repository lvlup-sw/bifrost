// =============================================================================
// <copyright file="AsyncResourceStack.WebApp.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;

namespace Bifrost.Tests.Shared;

internal sealed partial class AsyncResourceStack
{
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
                await app.StopAsync(CancellationToken.None);
            }
            finally
            {
                await app.DisposeAsync();
            }
        });
        await app.StartAsync(cancellationToken);
        return app;
    }
}
