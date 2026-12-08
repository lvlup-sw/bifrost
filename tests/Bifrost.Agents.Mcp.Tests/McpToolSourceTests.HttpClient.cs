// =============================================================================
// <copyright file="McpToolSourceTests.HttpClient.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Net;
using Bifrost.Agents.Exceptions;

namespace Bifrost.Agents.Mcp.Tests;

/// <summary>Covers MCP tool sources that send through a caller-supplied <see cref="HttpClient"/>.</summary>
public sealed class McpToolSourceHttpClientTests
{
    /// <summary>The caller's handlers see every request and the adapter leaves the client open.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task ForHttpEndpoint_WithHttpClient_SendsThroughTheCallerClientAndNeverDisposesIt()
    {
        var handler = new RecordingHandler();
        using var client = new HttpClient(handler);
        var source = McpToolSource.ForHttpEndpoint(new Uri("https://mcp.example.com/v1"), TimeSpan.FromSeconds(5), client);

        await Assert.ThrowsAsync<AgentMcpException>(async () => await source.GetToolsAsync(CancellationToken.None));
        await source.DisposeAsync();

        await Assert.That(handler.Requests).IsGreaterThan(0);
        await Assert.That(handler.LastAuthorization).IsEqualTo("Bearer host-token");
        using var afterDispose = await client.GetAsync(new Uri("https://mcp.example.com/health"));
        await Assert.That(afterDispose.StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);
    }

    /// <summary>The caller-client overload keeps the endpoint rules of the default one.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task ForHttpEndpoint_WithHttpClient_RejectsRemoteCleartextAndNullClient()
    {
        using var client = new HttpClient();

        await Assert.That(() => McpToolSource.ForHttpEndpoint(new Uri("http://mcp.example.com/v1"), TimeSpan.FromSeconds(2), client))
            .Throws<ArgumentException>();
        await Assert.That(() => McpToolSource.ForHttpEndpoint(new Uri("https://mcp.example.com/v1"), TimeSpan.FromSeconds(2), null!))
            .Throws<ArgumentNullException>();
    }

    private sealed class RecordingHandler : HttpMessageHandler
    {
        private int requests;

        public int Requests => Volatile.Read(ref this.requests);

        public string? LastAuthorization { get; private set; }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref this.requests);
            request.Headers.Authorization ??= new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer", "host-token");
            this.LastAuthorization = request.Headers.Authorization.ToString();
            return Task.FromResult(new HttpResponseMessage(HttpStatusCode.Unauthorized) { RequestMessage = request });
        }
    }
}
