using System.IO.Pipelines;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

using Strategos.Ontology.MCP.Hosting;
using Strategos.Ontology.ObjectSets;

namespace Strategos.Ontology.MCP.Hosting.Tests;

/// <summary>
/// A structural <c>ontology_query</c> with no semantic query must not materialize every
/// stored object of the requested type. Callers omit any row maximum today, and both
/// the tool and the providers return the whole partition.
/// </summary>
public sealed class UncappedStructuralQueryTests
{
    /// <summary>
    /// Largest structural page these tests accept when the caller supplies no maximum.
    /// Matches <see cref="Strategos.Ontology.MCP.OntologyTraverseTool.RowBudget"/>.
    /// </summary>
    private const int MaxStructuralRows = 100;

    private const int SeededRows = MaxStructuralRows + 1;

    [Test]
    public async Task OntologyQuery_WithoutSemanticQuery_DoesNotReturnEveryStoredObject()
    {
        await AssertStructuralQueryIsBounded(
            new Dictionary<string, object?> { ["objectType"] = "TestPosition" });
    }

    [Test]
    public async Task OntologyQuery_WithDomainAndInclude_DoesNotReturnEveryStoredObject()
    {
        await AssertStructuralQueryIsBounded(new Dictionary<string, object?>
        {
            ["objectType"] = "TestPosition",
            ["domain"] = "trading",
            ["include"] = "Properties",
        });
    }

    [Test]
    public async Task OntologyQuery_WithFilter_DoesNotFailOpenIntoTheFullPartition()
    {
        var (client, disposables, _) = await ConnectSeededServerAsync();
        try
        {
            CallToolResult result;
            try
            {
                result = await client.CallToolAsync(
                    "ontology_query",
                    new Dictionary<string, object?>
                    {
                        ["objectType"] = "TestPosition",
                        ["filter"] = "Symbol == 'absent'",
                    });
            }
            catch (Exception)
            {
                // The Postgres and in-memory translators reject a raw filter string.
                // Refusing the call is bounded. Swallowing that rejection and returning
                // the partition is not.
                return;
            }

            if (result.IsError ?? false)
            {
                return;
            }

            await Assert.That(ItemCount(result)).IsLessThan(SeededRows);
        }
        finally
        {
            await DisposeAsync(disposables);
        }
    }

    private static async Task AssertStructuralQueryIsBounded(Dictionary<string, object?> arguments)
    {
        var (client, disposables, _) = await ConnectSeededServerAsync();
        try
        {
            CallToolResult result;
            try
            {
                result = await client.CallToolAsync("ontology_query", arguments);
            }
            catch (Exception)
            {
                // Rejecting a structural read that omits a maximum is the required behavior.
                return;
            }

            if (result.IsError ?? false)
            {
                return;
            }

            await Assert.That(ItemCount(result)).IsLessThanOrEqualTo(MaxStructuralRows);
        }
        finally
        {
            await DisposeAsync(disposables);
        }
    }

    private static int ItemCount(CallToolResult result)
    {
        var structured = result.StructuredContent!.Value;
        return structured.GetProperty("items").GetArrayLength();
    }

    private static async Task<(McpClient Client, IAsyncDisposable[] Disposables, Task ServerRun)> ConnectSeededServerAsync()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var objectSets = new InMemoryObjectSetProvider(graph);
        for (var i = 0; i < SeededRows; i++)
        {
            objectSets.Seed(
                new TestPosition { Id = "P-" + i, Symbol = "ACME", Quantity = i },
                "seeded position " + i);
        }

        var services = new ServiceCollection();
        services.AddSingleton(graph);
        services.AddSingleton<IObjectSetProvider>(objectSets);
        services.AddMcpServer().AddOntologyTools(graph);

        var provider = services.BuildServiceProvider();
        var serverOptions = provider.GetRequiredService<IOptions<McpServerOptions>>().Value;

        var clientToServer = new Pipe();
        var serverToClient = new Pipe();

        var serverTransport = new StreamServerTransport(
            clientToServer.Reader.AsStream(),
            serverToClient.Writer.AsStream(),
            serverName: "ontology-uncapped-query",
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

    private static async Task DisposeAsync(IAsyncDisposable[] disposables)
    {
        foreach (var disposable in disposables)
        {
            await disposable.DisposeAsync();
        }
    }
}
