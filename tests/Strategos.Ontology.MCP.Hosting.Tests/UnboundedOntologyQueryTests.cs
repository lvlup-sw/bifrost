using System.IO.Pipelines;
using System.Text.Json;

using Microsoft.Extensions.DependencyInjection;

using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

using Strategos.Ontology.Actions;
using Strategos.Ontology.MCP;
using Strategos.Ontology.MCP.Hosting;
using Strategos.Ontology.ObjectSets;

namespace Strategos.Ontology.MCP.Hosting.Tests;

/// <summary>
/// A client that can call <c>ontology_query</c> supplies only an object type.
/// The call must not come back with every stored document, and a result that
/// stops early has to carry a continuation cursor. The same cap applies to a
/// batch <c>ontology_action</c> that reads the object set before it dispatches.
/// </summary>
public sealed class UnboundedOntologyQueryTests
{
    private const int MaximumPageSize = 100;

    private const int StoredRows = MaximumPageSize + 1;

    [Test]
    public async Task OntologyQuery_WithoutFilter_DoesNotReturnEveryStoredDocument()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var objectSets = new InMemoryObjectSetProvider(graph);
        for (var i = 0; i < StoredRows; i++)
        {
            var id = $"private-record-{i:000}";
            objectSets.Seed(new TestPosition { Id = id, Symbol = id, Quantity = i }, id);
        }

        var services = new ServiceCollection();
        services.AddSingleton(graph);
        services.AddSingleton<IObjectSetProvider>(objectSets);
        services.AddMcpServer().AddOntologyTools(graph);

        var (client, disposables, serverRun) = await ConnectAsync(services);
        try
        {
            var result = await client.CallToolAsync(
                "ontology_query",
                new Dictionary<string, object?> { ["objectType"] = "TestPosition" });

            await AssertBoundedQueryResult(result);
            await Assert.That(serverRun.IsFaulted).IsFalse();
        }
        finally
        {
            foreach (var disposable in disposables)
            {
                await disposable.DisposeAsync();
            }
        }
    }

    [Test]
    public async Task OntologyAction_BatchWithoutFilter_DoesNotDispatchEveryStoredDocument()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var objectSets = new InMemoryObjectSetProvider(graph);
        for (var i = 0; i < StoredRows; i++)
        {
            var id = $"private-record-{i:000}";
            objectSets.Seed(new TestPosition { Id = id, Symbol = id, Quantity = i }, id);
        }

        var dispatched = 0;
        var dispatcher = Substitute.For<IActionDispatcher>();
        dispatcher
            .DispatchAsync(Arg.Any<ActionContext>(), Arg.Any<object>(), Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                dispatched++;
                return new ActionResult(true);
            });

        var tool = new OntologyActionTool(graph, dispatcher, objectSets);
        var result = await tool.ExecuteAsync(
            principal: new ActionPrincipal("User", "caller-1"),
            objectType: "TestPosition",
            action: "execute_trade",
            request: new TestTradeExecutionRequest { Symbol = "ACME", Quantity = 1 },
            domain: "trading");

        await Assert.That(dispatched).IsLessThanOrEqualTo(MaximumPageSize);
        await Assert.That(dispatched).IsLessThan(StoredRows);

        if (dispatched == 0)
        {
            var errors = string.Join(" ", result.Results.Select(item => item.Error));
            await Assert.That(errors).DoesNotContain("not found");
            await Assert.That(errors).DoesNotContain("authenticated");
        }
    }

    private static async Task AssertBoundedQueryResult(CallToolResult result)
    {
        var body = ResultBody(result);
        if (result.IsError is true)
        {
            await Assert.That(body).DoesNotContain("private-record-000");
            await Assert.That(body).DoesNotContain($"private-record-{StoredRows - 1:000}");
            return;
        }

        await Assert.That(result.StructuredContent.HasValue).IsTrue();
        var structured = result.StructuredContent!.Value;
        var items = structured.GetProperty("items");
        await Assert.That(items.GetArrayLength()).IsLessThanOrEqualTo(MaximumPageSize);
        await Assert.That(items.GetArrayLength()).IsLessThan(StoredRows);
        await Assert.That(body).Contains("nextCursor");
        await Assert.That(FindCursor(structured) ?? FindCursorInText(body)).IsNotNull().And.IsNotEmpty();
    }

    private static string ResultBody(CallToolResult result)
    {
        var text = string.Concat(result.Content.Select(block => block switch
        {
            TextContentBlock textBlock => textBlock.Text,
            _ => block.ToString(),
        }));
        var structured = result.StructuredContent?.GetRawText() ?? string.Empty;
        return text + structured;
    }

    private static string? FindCursor(JsonElement element)
    {
        switch (element.ValueKind)
        {
            case JsonValueKind.Object:
                foreach (var property in element.EnumerateObject())
                {
                    if (property.NameEquals("nextCursor")
                        && property.Value.ValueKind == JsonValueKind.String
                        && !string.IsNullOrEmpty(property.Value.GetString()))
                    {
                        return property.Value.GetString();
                    }

                    var nested = FindCursor(property.Value);
                    if (nested is not null)
                    {
                        return nested;
                    }
                }

                return null;
            case JsonValueKind.Array:
                foreach (var item in element.EnumerateArray())
                {
                    var nested = FindCursor(item);
                    if (nested is not null)
                    {
                        return nested;
                    }
                }

                return null;
            default:
                return null;
        }
    }

    private static string? FindCursorInText(string body)
    {
        const string marker = "\"nextCursor\"";
        var index = body.IndexOf(marker, StringComparison.Ordinal);
        if (index < 0)
        {
            return null;
        }

        var valueStart = body.IndexOf('"', index + marker.Length);
        if (valueStart < 0 || valueStart + 1 >= body.Length)
        {
            return null;
        }

        var valueEnd = body.IndexOf('"', valueStart + 1);
        if (valueEnd <= valueStart)
        {
            return null;
        }

        var value = body[(valueStart + 1)..valueEnd];
        return string.IsNullOrEmpty(value) ? null : value;
    }

    private static async Task<(McpClient Client, IAsyncDisposable[] Disposables, Task ServerRun)> ConnectAsync(
        ServiceCollection services)
    {
        var provider = services.BuildServiceProvider();
        var serverOptions = provider.GetRequiredService<Microsoft.Extensions.Options.IOptions<McpServerOptions>>().Value;

        var clientToServer = new Pipe();
        var serverToClient = new Pipe();

        var serverTransport = new StreamServerTransport(
            clientToServer.Reader.AsStream(),
            serverToClient.Writer.AsStream(),
            serverName: "ontology-test-server",
            loggerFactory: null);

        var server = McpServer.Create(
            serverTransport,
            serverOptions,
            loggerFactory: null,
            serviceProvider: provider);

        var serverRun = server.RunAsync();

        var clientTransport = new StreamClientTransport(
            serverInput: clientToServer.Writer.AsStream(),
            serverOutput: serverToClient.Reader.AsStream(),
            loggerFactory: null);

        var client = await McpClient.CreateAsync(clientTransport);
        return (client, [client, server, serverTransport, provider], serverRun);
    }
}
