using System.IO.Pipelines;
using System.Text.Json;

using Microsoft.Extensions.AI;

using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

namespace Strategos.Agents.Mcp.Tests;

public sealed class ScopedMcpToolSourceTests
{
    [Test]
    public async Task ForScopedPeer_FiltersDiscoveryAndRechecksAccessBeforeInvoking()
    {
        var clientToServer = new Pipe();
        var serverToClient = new Pipe();
        await using var serverTransport = new StreamServerTransport(
            clientToServer.Reader.AsStream(), serverToClient.Writer.AsStream());

        int calls = 0;
        var schema = JsonSerializer.SerializeToElement(new { type = "object" });
        var options = new McpServerOptions
        {
            ServerInfo = new Implementation { Name = "peer-test", Version = "1" },
            Handlers = new McpServerHandlers
            {
                ListToolsHandler = (_, _) => ValueTask.FromResult(new ListToolsResult
                {
                    Tools = [new Tool { Name = "allowed", InputSchema = schema }, new Tool { Name = "unlisted", InputSchema = schema }],
                }),
                CallToolHandler = (_, _) =>
                {
                    Interlocked.Increment(ref calls);
                    return ValueTask.FromResult(new CallToolResult
                    {
                        ResultType = "complete",
                        Content = [new TextContentBlock { Text = "executed" }],
                    });
                },
            },
        };
        await using var server = McpServer.Create(serverTransport, options);
        var serverRun = server.RunAsync();

        int connections = 0;
        McpPeerScope? connectionScope = null;
        McpPeerScope current = new("north", "operator", []);
        await using var source = McpToolSource.ForScopedPeer(
            "peer-test",
            TimeSpan.FromSeconds(5),
            (scope, _) =>
            {
                connectionScope = scope;
                connections++;
                return new StreamClientTransport(clientToServer.Writer.AsStream(), serverToClient.Reader.AsStream());
            },
            new McpPeerScope("north", "operator", ["read"]),
            () => current,
            new Dictionary<string, string> { ["allowed"] = "read" });

        await Assert.That(await source.GetToolsAsync(CancellationToken.None)).IsEmpty();
        await Assert.That(connections).IsEqualTo(0);

        current = new McpPeerScope("north", "operator", ["read"]);
        var tool = (await source.GetToolsAsync(CancellationToken.None)).Single();
        await Assert.That(tool.Name).IsEqualTo("allowed");
        await Assert.That(connectionScope?.TenantId).IsEqualTo("north");
        await Assert.That(connectionScope?.ActorId).IsEqualTo("operator");

        await tool.InvokeAsync(new AIFunctionArguments());
        await Assert.That(Volatile.Read(ref calls)).IsEqualTo(1);

        foreach (var denied in new[]
        {
            new McpPeerScope("north", "operator", []),
            new McpPeerScope("south", "operator", ["read"]),
            new McpPeerScope("north", "other", ["read"]),
        })
        {
            current = denied;
            await Assert.ThrowsAsync<UnauthorizedAccessException>(
                () => tool.InvokeAsync(new AIFunctionArguments()).AsTask());
            await Assert.That(await source.GetToolsAsync(CancellationToken.None)).IsEmpty();
        }

        await Assert.That(Volatile.Read(ref calls)).IsEqualTo(1);
        await Assert.That(connections).IsEqualTo(1);
        await Assert.That(serverRun.IsFaulted).IsFalse();
    }
}
