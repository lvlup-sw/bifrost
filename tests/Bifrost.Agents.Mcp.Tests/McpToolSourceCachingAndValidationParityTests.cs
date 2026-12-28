// =============================================================================
// <copyright file="McpToolSourceCachingAndValidationParityTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.IO.Pipelines;
using System.Text.Json;
using Microsoft.Extensions.AI;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

namespace Bifrost.Agents.Mcp.Tests;

/// <summary>
/// Parity tests for cached <see cref="McpToolSource"/> tool wrappers, large tool-catalog
/// duplicate suppression, non-empty argument forwarding, and zero-copy duplicate JSON key rejection.
/// </summary>
public sealed class McpToolSourceCachingAndValidationParityTests
{
    [Test]
    public async Task ScopedPeer_CachesWrapperAcrossTurns_RefreshesOnDescriptionChange_AndRejectsDuplicateJsonKeys()
    {
        var clientToServer = new Pipe();
        var serverToClient = new Pipe();
        await using var serverTransport = new StreamServerTransport(
            clientToServer.Reader.AsStream(),
            serverToClient.Writer.AsStream());

        var schema = JsonSerializer.SerializeToElement(new { type = "object" });
        string currentDescription = "v1-description";
        bool emitDuplicateTools = false;
        string rawResponseJson = "{\"value\":\"ok\"}";
        string? observedQueryArg = null;
        OperationCanceledException? providerFailure = null;

        var serverOptions = new McpServerOptions
        {
            ServerInfo = new Implementation { Name = "parity-peer", Version = "2.0" },
            Handlers = new McpServerHandlers
            {
                ListToolsHandler = (_, _) =>
                {
                    var tools = new List<Tool>(40)
                    {
                        new() { Name = "search_docs", Description = currentDescription, InputSchema = schema, OutputSchema = schema },
                    };
                    if (emitDuplicateTools)
                    {
                        tools.Add(new Tool { Name = "search_docs", Description = currentDescription, InputSchema = schema, OutputSchema = schema });
                    }

                    for (int i = 0; i < 36; i++)
                    {
                        tools.Add(new Tool { Name = $"unapproved_{i}", Description = "noise", InputSchema = schema, OutputSchema = schema });
                    }

                    return ValueTask.FromResult(new ListToolsResult { Tools = tools });
                },
                CallToolHandler = (req, _) =>
                {
                    if (req.Params?.Arguments is { } args && args.TryGetValue("query", out var q))
                    {
                        observedQueryArg = q.GetString();
                    }

                    using var parsed = JsonDocument.Parse(rawResponseJson);
                    return ValueTask.FromResult(new CallToolResult
                    {
                        ResultType = "complete",
                        StructuredContent = parsed.RootElement.Clone(),
                    });
                },
            },
        };

        await using var server = McpServer.Create(serverTransport, serverOptions);
        using var serverCts = new CancellationTokenSource();
        var serverRun = server.RunAsync(serverCts.Token);

        var scope = new McpPeerScope("tenant-1", "actor-1", ["docs.search"]);
        await using var source = McpToolSource.ForScopedPeer(
            "parity-peer",
            "2.0",
            TimeSpan.FromSeconds(5),
            (_, _) => new StreamClientTransport(clientToServer.Writer.AsStream(), serverToClient.Reader.AsStream()),
            scope,
            () => scope,
            new Dictionary<string, McpApprovedTool>(StringComparer.Ordinal)
            {
                ["search_docs"] = new(
                    "docs.search",
                    schema,
                    schema,
                    static input => input.ValueKind == JsonValueKind.Object,
                    output => providerFailure is not null
                        ? throw providerFailure
                        : output.TryGetProperty("value", out var v) && v.ValueKind == JsonValueKind.String),
            });

        var firstTools = await source.GetToolsAsync(CancellationToken.None);
        var secondTools = await source.GetToolsAsync(CancellationToken.None);
        await Assert.That(firstTools.Count).IsEqualTo(1);
        await Assert.That(ReferenceEquals(firstTools[0], secondTools[0])).IsTrue();

        providerFailure = new TaskCanceledException("Validation timed out.", new TimeoutException(), new CancellationToken(true));
        var timeout = await Assert.ThrowsAsync<TimeoutException>(
            () => firstTools[0].InvokeAsync(new AIFunctionArguments()).AsTask());
        await Assert.That(timeout!.InnerException).IsSameReferenceAs(providerFailure);

        providerFailure = new OperationCanceledException();
        await Assert.ThrowsAsync<OperationCanceledException>(
            () => firstTools[0].InvokeAsync(new AIFunctionArguments()).AsTask());
        providerFailure = null;

        currentDescription = "v2-description";
        var updatedTools = await source.GetToolsAsync(CancellationToken.None);
        await Assert.That(ReferenceEquals(firstTools[0], updatedTools[0])).IsFalse();
        await Assert.That(updatedTools[0].Description).IsEqualTo("v2-description");

        var callOutput = (JsonElement)(await updatedTools[0].InvokeAsync(new AIFunctionArguments { ["query"] = "raft-quorum" }))!;
        await Assert.That(observedQueryArg).IsEqualTo("raft-quorum");
        await Assert.That(callOutput.GetProperty("value").GetString()).IsEqualTo("ok");

        rawResponseJson = "{\"value\":\"parent\",\"child\":{\"value\":\"nested\"}}";
        var nestedSharedWithRoot = (JsonElement)(await updatedTools[0].InvokeAsync(new AIFunctionArguments()))!;
        await Assert.That(nestedSharedWithRoot.GetProperty("child").GetProperty("value").GetString()).IsEqualTo("nested");

        rawResponseJson = "{\"value\":\"siblings\",\"a\":{\"id\":1},\"b\":{\"id\":2}}";
        var siblingNested = (JsonElement)(await updatedTools[0].InvokeAsync(new AIFunctionArguments()))!;
        await Assert.That(siblingNested.GetProperty("b").GetProperty("id").GetInt32()).IsEqualTo(2);

        rawResponseJson = "{\"value\":\"array-items\",\"items\":[{\"id\":1},{\"id\":2}]}";
        var arrayNested = (JsonElement)(await updatedTools[0].InvokeAsync(new AIFunctionArguments()))!;
        await Assert.That(arrayNested.GetProperty("items").GetArrayLength()).IsEqualTo(2);

        rawResponseJson = "{\"value\":\"bad-array\",\"items\":[{\"id\":1,\"id\":2}]}";
        await Assert.ThrowsAsync<InvalidOperationException>(
            () => updatedTools[0].InvokeAsync(new AIFunctionArguments()).AsTask());

        rawResponseJson = "{\"value\":\"first\",\"value\":\"duplicate\"}";
        await Assert.ThrowsAsync<InvalidOperationException>(
            () => updatedTools[0].InvokeAsync(new AIFunctionArguments()).AsTask());

        rawResponseJson = "{\"val\\u0075e\":\"first\",\"value\":\"escaped-duplicate\"}";
        await Assert.ThrowsAsync<InvalidOperationException>(
            () => updatedTools[0].InvokeAsync(new AIFunctionArguments()).AsTask());

        rawResponseJson = "{\"value\":\"ok\",\"nested\":{\"k\":1,\"k\":2}}";
        await Assert.ThrowsAsync<InvalidOperationException>(
            () => updatedTools[0].InvokeAsync(new AIFunctionArguments()).AsTask());

        rawResponseJson = "{\"value\":\"recovered\"}";
        emitDuplicateTools = true;
        var ambiguousDiscovery = await source.GetToolsAsync(CancellationToken.None);
        await Assert.That(ambiguousDiscovery).IsEmpty();
        await Assert.ThrowsAsync<UnauthorizedAccessException>(
            () => updatedTools[0].InvokeAsync(new AIFunctionArguments()).AsTask());

        serverCts.Cancel();
        try
        {
            await serverRun;
        }
        catch (OperationCanceledException)
        {
        }
    }
}
