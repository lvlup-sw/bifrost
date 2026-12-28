// =============================================================================
// <copyright file="McpToolSourceLifetimeTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Agents.Exceptions;

namespace Bifrost.Agents.Mcp.Tests;

public sealed class McpToolSourceLifetimeTests
{
    private static readonly Uri Endpoint = new("https://mcp.example.test/tools");

    [Test]
    public async Task DiscoveryDeadlineSurfacesAsAnMcpTimeout()
    {
        using var client = new HttpClient(new PendingHandler());
        await using var source = McpToolSource.ForHttpEndpoint(Endpoint, TimeSpan.FromMilliseconds(100), client);

        var error = await Assert.ThrowsAsync<AgentMcpException>(() => source.GetToolsAsync(CancellationToken.None));

        await Assert.That(error!.InnerException is TimeoutException).IsTrue();
    }

    [Test]
    public async Task DisposalDrainsAnAdmittedHandshakeWithoutMaskingCallerCancellation()
    {
        var handler = new PendingHandler();
        using var client = new HttpClient(handler);
        await using var source = McpToolSource.ForHttpEndpoint(Endpoint, TimeSpan.FromSeconds(30), client);
        using var caller = new CancellationTokenSource();

        var handshake = source.GetToolsAsync(caller.Token);
        await handler.Started.Task.WaitAsync(TimeSpan.FromSeconds(20));
        var waiting = source.GetToolsAsync(CancellationToken.None);
        var disposal = source.DisposeAsync();
        await caller.CancelAsync();

        await ((Task)handshake).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        await ((Task)waiting).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        await disposal;
        await Assert.That(handshake.IsCanceled).IsTrue();
        await Assert.That(waiting.Exception?.InnerException is ObjectDisposedException).IsTrue();
        await Assert.ThrowsAsync<ObjectDisposedException>(() => source.GetToolsAsync(CancellationToken.None));
    }

    private sealed class PendingHandler : HttpMessageHandler
    {
        public TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Started.TrySetResult();
            return new TaskCompletionSource<HttpResponseMessage>(TaskCreationOptions.RunContinuationsAsynchronously)
                .Task.WaitAsync(cancellationToken);
        }
    }
}
