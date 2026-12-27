using System.IO.Pipelines;
using System.Text.Json;

using Microsoft.Extensions.AI;

using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

using Bifrost.Agents.Exceptions;

namespace Bifrost.Agents.Mcp.Tests;

public sealed class ScopedMcpToolSourceTests
{
    [Test]
    [Arguments("1")]
    [Arguments("unexpected-version")]
    public async Task ScopedPeerRequiresApprovedIdentitySchemaAndGrants(string expectedVersion)
    {
        var clientToServer = new Pipe();
        var serverToClient = new Pipe();
        await using var serverTransport = new StreamServerTransport(
            clientToServer.Reader.AsStream(), serverToClient.Writer.AsStream());

        int calls = 0;
        bool schemaChanged = false;
        bool invalidOutput = false;
        var schema = JsonSerializer.SerializeToElement(new { type = "object" });
        var alternate = JsonSerializer.SerializeToElement(new { type = "object", additionalProperties = false });
        var valid = JsonSerializer.SerializeToElement(new { value = "executed" });
        var invalid = JsonSerializer.SerializeToElement(new { value = 42 });
        var options = new McpServerOptions
        {
            ServerInfo = new Implementation { Name = "peer-test", Version = "1" },
            Handlers = new McpServerHandlers
            {
                ListToolsHandler = (_, _) => ValueTask.FromResult(new ListToolsResult
                {
                    Tools =
                    [
                        new Tool { Name = "allowed", InputSchema = schemaChanged ? alternate : schema, OutputSchema = schema },
                        new Tool { Name = "unlisted", InputSchema = schema, OutputSchema = schema },
                    ],
                }),
                CallToolHandler = (_, _) =>
                {
                    Interlocked.Increment(ref calls);
                    return ValueTask.FromResult(new CallToolResult
                    {
                        ResultType = "complete",
                        StructuredContent = invalidOutput ? invalid : valid,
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
            expectedVersion,
            TimeSpan.FromSeconds(5),
            (scope, _) =>
            {
                connectionScope = scope;
                connections++;
                return new StreamClientTransport(clientToServer.Writer.AsStream(), serverToClient.Reader.AsStream());
            },
            new McpPeerScope("north", "operator", ["read"]),
            () => current,
            new Dictionary<string, McpApprovedTool>
            {
                ["allowed"] = new("read", schema, schema,
                    input => !input.EnumerateObject().Any(),
                    output => output.TryGetProperty("value", out var value) && value.ValueKind == JsonValueKind.String),
            });

        await Assert.That(await source.GetToolsAsync(CancellationToken.None)).IsEmpty();
        await Assert.That(connections).IsEqualTo(0);

        current = new McpPeerScope("north", "operator", ["read"]);
        if (expectedVersion != "1")
        {
            await Assert.ThrowsAsync<AgentMcpException>(() => source.GetToolsAsync(CancellationToken.None));
            await Assert.That(Volatile.Read(ref calls)).IsEqualTo(0);
            return;
        }

        var tool = (await source.GetToolsAsync(CancellationToken.None)).Single();
        await Assert.That(tool.Name).IsEqualTo("allowed");
        await Assert.That(connectionScope?.TenantId).IsEqualTo("north");
        await Assert.That(connectionScope?.ActorId).IsEqualTo("operator");

        var result = (JsonElement)((await tool.InvokeAsync(new AIFunctionArguments())) ?? throw new InvalidOperationException("Expected non-null value."));
        await Assert.That(result.GetProperty("value").GetString()).IsEqualTo("executed");
        await Assert.That(Volatile.Read(ref calls)).IsEqualTo(1);

        await Assert.ThrowsAsync<ArgumentException>(() =>
            tool.InvokeAsync(new AIFunctionArguments { ["extra"] = true }).AsTask());
        schemaChanged = true;
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => tool.InvokeAsync(new AIFunctionArguments()).AsTask());
        await Assert.That(Volatile.Read(ref calls)).IsEqualTo(1);

        schemaChanged = false;
        invalidOutput = true;
        await Assert.ThrowsAsync<InvalidOperationException>(() => tool.InvokeAsync(new AIFunctionArguments()).AsTask());
        await Assert.That(Volatile.Read(ref calls)).IsEqualTo(2);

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

        await Assert.That(Volatile.Read(ref calls)).IsEqualTo(2);
        await Assert.That(connections).IsEqualTo(1);
        await Assert.That(serverRun.IsFaulted).IsFalse();
    }
}
