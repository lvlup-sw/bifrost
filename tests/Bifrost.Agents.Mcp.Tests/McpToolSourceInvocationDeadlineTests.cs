// =============================================================================
// <copyright file="McpToolSourceInvocationDeadlineTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.IO.Pipelines;
using System.Text.Json;
using Microsoft.Extensions.AI;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using Bifrost.Tests.Shared;

namespace Bifrost.Agents.Mcp.Tests;

/// <summary>
/// A scoped tool call that never returns ends in one of two ways: the timeout of the source surfaces as a
/// <see cref="TimeoutException"/>, and the cancellation of the caller surfaces as a cancellation.
/// </summary>
public sealed class McpToolSourceInvocationDeadlineTests
{
    [Test]
    public async Task AHungToolCallTimesOutWithoutLookingLikeCallerCancellation()
    {
        await using var peer = new HungPeer(TimeSpan.FromSeconds(2));
        var tools = await peer.Source.GetToolsAsync(CancellationToken.None);
        using var caller = new CancellationTokenSource();

        var call = tools[0].InvokeAsync(new AIFunctionArguments(), caller.Token).AsTask();
        await peer.CallStarted.WaitAsync(TimeSpan.FromSeconds(20));
        var timeout = await Assert.ThrowsAsync<TimeoutException>(() => call.WaitAsync(TimeSpan.FromSeconds(20)));

        await Assert.That(timeout?.Message ?? string.Empty).Contains("search_docs");
        await Assert.That(timeout?.InnerException is OperationCanceledException).IsTrue();
        await Assert.That(caller.IsCancellationRequested).IsFalse();
    }

    [Test]
    public async Task CancelingTheCallerOfAHungToolCallIsNotATimeout()
    {
        await using var peer = new HungPeer(TimeSpan.FromMinutes(5));
        var tools = await peer.Source.GetToolsAsync(CancellationToken.None);
        using var caller = new CancellationTokenSource();

        var call = tools[0].InvokeAsync(new AIFunctionArguments(), caller.Token).AsTask();
        await peer.CallStarted.WaitAsync(TimeSpan.FromSeconds(20));
        await caller.CancelAsync();

        await Assert.That(() => call.WaitAsync(TimeSpan.FromSeconds(20))).Throws<OperationCanceledException>();
        await Assert.That(call.IsCanceled).IsTrue();
    }

    private sealed class HungPeer : IAsyncDisposable
    {
        private readonly DeterministicLatch started = new();
        private readonly CancellationTokenSource stop = new();
        private readonly StreamServerTransport transport;
        private readonly McpServer server;

        public HungPeer(TimeSpan timeout)
        {
            var clientToServer = new Pipe();
            var serverToClient = new Pipe();
            var schema = JsonSerializer.SerializeToElement(new { type = "object" });
            this.transport = new StreamServerTransport(clientToServer.Reader.AsStream(), serverToClient.Writer.AsStream());
            this.server = McpServer.Create(this.transport, new McpServerOptions
            {
                ServerInfo = new Implementation { Name = "hung-peer", Version = "1.0" },
                Handlers = new McpServerHandlers
                {
                    ListToolsHandler = (_, _) => ValueTask.FromResult(new ListToolsResult
                    {
                        Tools = [new Tool { Name = "search_docs", Description = "docs", InputSchema = schema, OutputSchema = schema }],
                    }),
                    CallToolHandler = (_, token) => this.HangAsync(token),
                },
            });
            _ = this.server.RunAsync(this.stop.Token);
            var scope = new McpPeerScope("tenant-1", "actor-1", ["docs.search"]);
            this.Source = McpToolSource.ForScopedPeer(
                "hung-peer",
                "1.0",
                timeout,
                (_, _) => new StreamClientTransport(clientToServer.Writer.AsStream(), serverToClient.Reader.AsStream()),
                scope,
                () => scope,
                new Dictionary<string, McpApprovedTool>(StringComparer.Ordinal)
                {
                    ["search_docs"] = new("docs.search", schema, schema, static _ => true, static _ => true),
                });
        }

        public McpToolSource Source { get; }

        public DeterministicLatch CallStarted => this.started;

        public async ValueTask DisposeAsync()
        {
            await this.Source.DisposeAsync();
            await this.stop.CancelAsync();
            await this.server.DisposeAsync();
            await this.transport.DisposeAsync();
            this.stop.Dispose();
        }

        private async ValueTask<CallToolResult> HangAsync(CancellationToken token)
        {
            this.started.Release();
            await DeterministicLatch.WaitUntilCanceledAsync(token);
            return new CallToolResult();
        }
    }
}
