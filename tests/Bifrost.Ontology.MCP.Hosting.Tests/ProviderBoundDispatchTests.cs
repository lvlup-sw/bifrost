using System.IO.Pipelines;
using System.Linq.Expressions;
using System.Security.Claims;
using System.Security.Cryptography;
using System.Text.Json;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

using ModelContextProtocol;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

using Bifrost.Ontology;
using Bifrost.Ontology.Actions;
using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.Knowledge;
using Bifrost.Ontology.MCP.Hosting;
using Bifrost.Ontology.ObjectSets;

namespace Bifrost.Ontology.MCP.Hosting.Tests;

/// <summary>
/// DR-14 (#113): the ontology MCP tools registered by <see cref="OntologyMcpServerBuilderExtensions"/>
/// must dispatch against the DI-resolved <see cref="IObjectSetProvider"/>, not a stub. These tests
/// drive the tool end-to-end over the in-memory MCP duplex transport against an in-memory provider
/// double (NO live database).
/// </summary>
public sealed partial class ProviderBoundDispatchTests
{
    /// <summary>
    /// Boots an MCP client/server pair over an in-memory duplex transport with the ontology tools
    /// registered against the supplied <paramref name="services"/>. The caller seeds DI before
    /// invoking. Returns the connected client; the returned disposables keep the transport alive.
    /// </summary>
    private static async Task<(McpClient Client, IAsyncDisposable[] Disposables, Task ServerRun)> ConnectAsync(
        ServiceCollection services)
    {
        var provider = services.BuildServiceProvider();
        var (client, disposables, run) = await ConnectAsync(provider);
        return (client, [.. disposables, provider], run);
    }

    private static async Task<(McpClient Client, IAsyncDisposable[] Disposables, Task ServerRun)> ConnectAsync(
        IServiceProvider provider)
    {
        var serverOptions = provider.GetRequiredService<IOptions<McpServerOptions>>().Value;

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

        return (client, [client, server, serverTransport], serverRun);
    }

    // Arrange — a graph-aware in-memory provider seeded with one TestPosition row.
    //
    // Act — call ontology_query for the seeded type.
    //
    // Assert — the handler is NOT the stub. The stub echoed {"tool":"ontology_query"}
    // with no provider contact; a provider-bound handler returns the seeded row's symbol.
    //
    // The server loop must not have faulted while serving the call — a faulted
    // ServerRun would otherwise be silently discarded.
    [Test]
    public async Task AddOntologyTools_RegistersProviderBoundHandlers_NotStub()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var objectSets = new InMemoryObjectSetProvider(graph);
        objectSets.Seed(new TestPosition { Id = "P-1", Symbol = "ACME", Quantity = 10m }, "ACME position");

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

            await Assert.That(result.IsError ?? false).IsFalse();
            var text = string.Concat(result.Content.OfType<TextContentBlock>().Select(c => c.Text));
            await Assert.That(text).DoesNotContain("\"tool\":\"ontology_query\"");
            await Assert.That(text).Contains("ACME");

            await Assert.That(serverRun.IsFaulted).IsFalse();
        }
        finally
        {
            foreach (var d in disposables)
            {
                await d.DisposeAsync();
            }
        }
    }

    // Arrange — seed two rows into the configured in-memory provider.
    //
    // Act
    //
    // Assert — structured content carries the two seeded rows plus the INV-3 _meta envelope.
    //
    // INV-3: every tool result preserves the _meta envelope (ontologyVersion).
    //
    // The real rows came back — both seeded symbols are present.
    //
    // The server loop must not have faulted while serving the call.
    [Test]
    public async Task Query_ExecutesAgainstConfiguredProvider_ReturnsRealRows()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var objectSets = new InMemoryObjectSetProvider(graph);
        objectSets.Seed(new TestPosition { Id = "P-1", Symbol = "ACME", Quantity = 10m }, "ACME position");
        objectSets.Seed(new TestPosition { Id = "P-2", Symbol = "WIDGET", Quantity = 5m }, "WIDGET position");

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

            await Assert.That(result.IsError ?? false).IsFalse();
            await Assert.That(result.ResultType)
                .IsEqualTo(OntologyServerToolFactory.CompletedResultType);
            await Assert.That(result.StructuredContent.HasValue).IsTrue();

            var structured = result.StructuredContent!.Value;
            var items = structured.GetProperty("items");
            await Assert.That(items.GetArrayLength()).IsEqualTo(2);

            await Assert.That(structured.TryGetProperty("_meta", out var meta)).IsTrue();
            await Assert.That(meta.TryGetProperty("ontologyVersion", out _)).IsTrue();

            var raw = structured.GetRawText();
            await Assert.That(raw).Contains("ACME");
            await Assert.That(raw).Contains("WIDGET");

            await Assert.That(serverRun.IsFaulted).IsFalse();
        }
        finally
        {
            foreach (var d in disposables)
            {
                await d.DisposeAsync();
            }
        }
    }

    // Arrange — the DI-resolved overload reads the OntologyGraph registered in the same
    // service collection, so the host configures everything (graph + provider) via DI.
    //
    // The server loop must not have faulted while serving the call.
    [Test]
    public async Task AddOntologyTools_NoArgs_ResolvesGraphFromDiAndDispatches()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var objectSets = new InMemoryObjectSetProvider(graph);
        objectSets.Seed(new TestPosition { Id = "P-1", Symbol = "ACME", Quantity = 10m }, "ACME position");

        var services = new ServiceCollection();
        services.AddSingleton(graph);
        services.AddSingleton<IObjectSetProvider>(objectSets);
        services.AddMcpServer().AddOntologyTools();

        var (client, disposables, serverRun) = await ConnectAsync(services);

        try
        {
            var result = await client.CallToolAsync(
                "ontology_query",
                new Dictionary<string, object?> { ["objectType"] = "TestPosition" });

            await Assert.That(result.IsError ?? false).IsFalse();
            var raw = result.StructuredContent!.Value.GetRawText();
            await Assert.That(raw).Contains("ACME");

            await Assert.That(serverRun.IsFaulted).IsFalse();
        }
        finally
        {
            foreach (var d in disposables)
            {
                await d.DisposeAsync();
            }
        }
    }

    // The DI-resolved overload requires an OntologyGraph in the collection; absent one, it
    // fails loudly at registration rather than silently shipping uncallable tools.
    [Test]
    public async Task AddOntologyTools_NoArgs_WithoutRegisteredGraph_Throws()
    {
        var services = new ServiceCollection();
        var builder = services.AddMcpServer();

        await Assert.That(() => builder.AddOntologyTools()).Throws<InvalidOperationException>();
    }

    [Test]
    [Arguments(KnowledgeSearchMode.Lexical)]
    [Arguments(KnowledgeSearchMode.Hybrid)]
    public async Task ScopedCatalog_AppliesTenantAndActorPolicyBeforeReadsAndBeforeBothActionShapes(KnowledgeSearchMode searchMode)
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var rows = new InMemoryObjectSetProvider(graph, new FixtureEmbedding());
        await SeedScopedRowsAsync(rows);
        await SeedAssociationsAsync(rows);
        await VerifyScopedCatalogAsync(graph, rows, searchMode);
        await VerifyScopedRankedLinksAsync(graph, rows, rows, searchMode);
    }

    [Test]
    public async Task ScopedContinuationSurvivesNewSessionsWithinItsCatalog()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var rows = new InMemoryObjectSetProvider(graph);
        await SeedScopedRowsAsync(rows);
        await using var originalCatalog = Catalog();
        await using var replacementCatalog = Catalog();

        var (first, firstConnection, _) = await ConnectAsync(originalCatalog);
        Dictionary<string, object?> continuation;
        try
        {
            continuation = await VerifyScopedContinuationAsync(first);
        }
        finally
        {
            foreach (var disposable in firstConnection)
            {
                await disposable.DisposeAsync();
            }
        }

        var (sameCatalog, secondConnection, _) = await ConnectAsync(originalCatalog);
        var connections = new List<IAsyncDisposable>(secondConnection);
        try
        {
            var (differentCatalog, thirdConnection, _) = await ConnectAsync(replacementCatalog);
            connections.AddRange(thirdConnection);
            var page = (await sameCatalog.CallToolAsync("ontology_query", continuation)).StructuredContent!.Value;
            await Assert.That(page.GetProperty("items").GetArrayLength()).IsEqualTo(5);
            await Assert.ThrowsAsync<McpProtocolException>(() => differentCatalog.CallToolAsync("ontology_query", continuation).AsTask());
            var restart = new Dictionary<string, object?>(continuation);
            restart.Remove("cursor");
            var restartedPage = (await differentCatalog.CallToolAsync("ontology_query", restart)).StructuredContent!.Value;
            await Assert.That(restartedPage.GetProperty("items").GetArrayLength()).IsEqualTo(100);
        }
        finally
        {
            foreach (var disposable in connections)
            {
                await disposable.DisposeAsync();
            }
        }

        ServiceProvider Catalog()
        {
            var services = new ServiceCollection();
            services.AddSingleton(graph);
            services.AddSingleton<IObjectSetProvider>(rows);
            services.AddSingleton<IScopedOntologyToolAuthorizer, LiveGrants>();
            services.AddKnowledgeQueries<RowVisibility>();
            services.AddMcpServer()
                .AddScopedOntologyTools(graph, new Dictionary<string, string> { ["ontology_query"] = "read" },
                    static (provider, _, _) => provider)
                .WithMessageFilters(filters => filters.AddIncomingFilter(next => (request, token) =>
                {
                    request.User = Principal("north", "read");
                    return next(request, token);
                }));
            return services.BuildServiceProvider();
        }
    }

    [Test]
    public async Task ScopedContinuationSurvivesIndependentCatalogRegistrationWithSharedKey()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var rows = new InMemoryObjectSetProvider(graph);
        await SeedScopedRowsAsync(rows);
        await VerifySharedCursorCatalogAsync(graph, rows);
    }

    private static async Task VerifySharedCursorCatalogAsync(OntologyGraph graph, IObjectSetProvider rows)
    {
        const string catalog = "fixture-knowledge";
        var key = RandomNumberGenerator.GetBytes(32);
        var grants = new LiveGrants();
        var originalCaller = Principal("north", "read");
        var caller = originalCaller;
        var continuation = await InCatalogAsync(catalog, key, VerifyScopedContinuationAsync);

        await InCatalogAsync(catalog, key, async client =>
        {
            var replacementPage = await client.CallToolAsync("ontology_query", continuation);
            await Assert.That(replacementPage.StructuredContent!.Value.GetProperty("items").GetArrayLength()).IsEqualTo(5);
            caller = ScopedPrincipal("north", "second", "read");
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", continuation).AsTask());
            caller = originalCaller;
            grants.Revoked = "read";
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", continuation).AsTask());
            grants.Revoked = null;
            return true;
        });

        await RejectAsync("different-knowledge", key);
        await RejectAsync(catalog, RandomNumberGenerator.GetBytes(32));
        await Assert.ThrowsAsync<ArgumentException>(() =>
            InCatalogAsync(catalog, new byte[16], VerifyScopedContinuationAsync));

        Task<bool> RejectAsync(string name, byte[] providedKey) => InCatalogAsync(name, providedKey, async client =>
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", continuation).AsTask());
            var firstPage = new Dictionary<string, object?>(continuation);
            firstPage.Remove("cursor");
            var response = await client.CallToolAsync("ontology_query", firstPage);
            await Assert.That(response.StructuredContent!.Value.GetProperty("items").GetArrayLength()).IsEqualTo(100);
            return true;
        });

        async Task<T> InCatalogAsync<T>(string name, byte[] providedKey, Func<McpClient, Task<T>> run)
        {
            var registeredGraph = TestOntologyGraphFactory.CreateTradingGraph();
            await Assert.That(registeredGraph.Version).IsEqualTo(graph.Version);
            var services = new ServiceCollection();
            services.AddSingleton(registeredGraph);
            services.AddSingleton<IObjectSetProvider>(rows);
            services.AddSingleton<IScopedOntologyToolAuthorizer>(grants);
            services.AddKnowledgeQueries<RowVisibility>();

            var registrationKey = providedKey.ToArray();
            services.AddMcpServer()
                .AddScopedOntologyTools(registeredGraph, new Dictionary<string, string> { ["ontology_query"] = "read" },
                    static (provider, _, _) => provider, name, registrationKey)
                .WithMessageFilters(filters => filters.AddIncomingFilter(next => (request, token) =>
                {
                    request.User = caller;
                    return next(request, token);
                }));
            CryptographicOperations.ZeroMemory(registrationKey);

            var (client, connections, _) = await ConnectAsync(services);
            try
            {
                return await run(client);
            }
            finally
            {
                foreach (var connection in connections)
                {
                    await connection.DisposeAsync();
                }
            }
        }
    }

    private static async Task VerifyScopedRankedLinksAsync(
        OntologyGraph graph, IObjectSetProvider provider, IObjectSetWriter rows, KnowledgeSearchMode mode)
    {
        await rows.StoreAsync(new TestPosition { Id = "rank-source", Symbol = "SELECTED", Tenant = "north", Owner = "reviewer" });
        await rows.StoreAsync(new TestPosition { Id = "rank-private-root", Symbol = "PRIVATE", Tenant = "north", Owner = "second" });
        await rows.StoreAsync(new TestPosition { Id = "rank-other-visible-root", Symbol = "ALTERNATE", Tenant = "north", Owner = "reviewer" });
        await rows.StoreAsync(new TestOrder
        {
            OrderId = "rank-visible", Tenant = "north", Owner = "reviewer", SearchText = "endpoint",
            Embedding = [0.8f, 0.6f, 0],
        });
        await rows.RelateAsync(new RelateRequest { SourceDescriptor = nameof(TestPosition), SourceId = "rank-source", LinkName = "Orders", TargetDescriptor = nameof(TestOrder), TargetId = "rank-visible" });

        foreach (var (id, source, tenant, actor) in new[]
        {
            ("rank-private-target", "rank-source", "north", "second"),
            ("rank-external-target", "rank-source", "south", "reviewer"),
            ("rank-from-private-root", "rank-private-root", "north", "reviewer"),
            ("rank-from-other-visible-root", "rank-other-visible-root", "north", "reviewer"),
        })
        {
            await rows.StoreAsync(new TestOrder
            {
                OrderId = id, Tenant = tenant, Owner = actor, SearchText = "endpoint endpoint", Embedding = [1, 0, 0],
            });
            await rows.RelateAsync(new RelateRequest { SourceDescriptor = nameof(TestPosition), SourceId = source, LinkName = "Orders", TargetDescriptor = nameof(TestOrder), TargetId = id });
        }

        var grants = new LiveGrants();
        var visibility = new RowVisibility();
        var services = new ServiceCollection();
        services.AddSingleton(graph);
        services.AddSingleton<IObjectSetProvider>(provider);
        services.AddSingleton<IScopedOntologyToolAuthorizer>(grants);
        services.AddSingleton<IKnowledgeAccessPolicy>(visibility);
        services.AddKnowledgeQueries<RowVisibility>();
        services.AddScopedOntologySearch<TestOrder>(
            new ActionSubject("trading", nameof(TestOrder)), new("orders-v1", "snapshot-1", "fixture-embedding"),
            mode, row => row.SearchText, topK: 1);
        services.AddMcpServer()
            .AddScopedOntologyTools(graph, new Dictionary<string, string> { ["ontology_query"] = "read" },
                static (registered, _, _) => registered)
            .WithMessageFilters(filters => filters.AddIncomingFilter(next => (request, token) =>
            {
                request.User = Principal("north", "read");
                return next(request, token);
            }));

        var (client, connections, _) = await ConnectAsync(services);
        try
        {
            var query = new Dictionary<string, object?>
            {
                ["objectType"] = nameof(TestPosition), ["domain"] = "trading", ["traverseLink"] = "Orders",
                ["filter"] = "Symbol == 'SELECTED'", ["semanticQuery"] = "endpoint", ["include"] = "Properties",
            };
            var ranked = await Lookup(query);
            await Assert.That(ranked.GetProperty("objectType").GetString()).IsEqualTo(nameof(TestPosition));
            await Assert.That(ranked.GetProperty("traverseLink").GetString()).IsEqualTo("Orders");
            await Assert.That(ranked.GetProperty("topK").GetInt32()).IsEqualTo(1);
            await Assert.That(ranked.GetProperty("items").EnumerateArray().Single().GetProperty("orderId").GetString())
                .IsEqualTo("rank-visible");
            await Assert.That(ranked.GetProperty("scores").EnumerateArray().Single().GetDouble())
                .IsEqualTo(mode == KnowledgeSearchMode.Lexical ? 1d : 2d / 61);

            var broad = await Lookup(new(query) { ["filter"] = null });
            await Assert.That(broad.GetProperty("items").EnumerateArray().Single().GetProperty("orderId").GetString())
                .IsEqualTo("rank-from-other-visible-root");

            var hiddenRoot = await Lookup(new(query) { ["filter"] = "Symbol == 'PRIVATE'" });
            await Assert.That(hiddenRoot.GetProperty("items").GetArrayLength()).IsEqualTo(0);
            await Assert.ThrowsAsync<McpProtocolException>(() => Lookup(new(query) { ["topK"] = 2 }));
            await Assert.ThrowsAsync<McpProtocolException>(() => Lookup(new(query) { ["traverseLink"] = "PositionOrderEdges" }));
            await Assert.ThrowsAsync<McpProtocolException>(() => Lookup(new(query) { ["traverseLink"] = null }));
            await Assert.ThrowsAsync<McpProtocolException>(() => Lookup(new(query) { ["interfaceName"] = "Searchable" }));
            await Assert.ThrowsAsync<McpProtocolException>(() => Lookup(new(query) { ["cursor"] = "invalid-page" }));

            visibility.DenyPositions = true;
            await Assert.ThrowsAsync<McpProtocolException>(() => Lookup(query));
            visibility.DenyPositions = false;
            visibility.DenyOrders = true;
            await Assert.ThrowsAsync<McpProtocolException>(() => Lookup(query));
            visibility.DenyOrders = false;
            grants.Revoked = "read";
            await Assert.ThrowsAsync<McpProtocolException>(() => Lookup(query));
        }
        finally
        {
            foreach (var connection in connections)
            {
                await connection.DisposeAsync();
            }
        }

        async Task<JsonElement> Lookup(Dictionary<string, object?> args) =>
            (await client.CallToolAsync("ontology_query", args)).StructuredContent!.Value;
    }

    private static async Task SeedScopedRowsAsync(IObjectSetWriter rows)
    {
        await rows.StoreAsync("TestPosition", new TestPosition
            { Id = "P-1", Symbol = "NORTH-REVIEWER", Quantity = 10.25m, Tenant = "north", Owner = "reviewer" });
        await rows.StoreAsync("TestPosition", new TestPosition
            { Id = "P-2", Symbol = "NORTH-SECOND", Quantity = 100m, Tenant = "north", Owner = "second" });
        await rows.StoreAsync("TestPosition", new TestPosition
            { Id = "P-3", Symbol = "SOUTH-REVIEWER", Quantity = 100m, Tenant = "south", Owner = "reviewer" });
        await rows.StoreAsync("TestPosition", new TestPosition
            { Id = "P-4", Symbol = "NORTH-BLOCKED-MUTATION", Quantity = 12m, Tenant = "north", Owner = "reviewer" });
        await rows.StoreAsync("TestOrder", new TestOrder
            { OrderId = "ORDER-ALLOWED", Amount = 3.5m, Tenant = "north", Owner = "reviewer" });
        await rows.StoreAsync("TestOrder", new TestOrder
            { OrderId = "ORDER-WRONG-ACTOR", Amount = 100m, Tenant = "north", Owner = "second" });
        await rows.StoreAsync("TestOrder", new TestOrder
            { OrderId = "ORDER-WRONG-ROOT", Tenant = "north", Owner = "reviewer" });
        await rows.RelateAsync(new RelateRequest { SourceDescriptor = "TestPosition", SourceId = "P-1", LinkName = "Orders", TargetDescriptor = "TestOrder", TargetId = "ORDER-WRONG-ACTOR" });
        await rows.RelateAsync(new RelateRequest { SourceDescriptor = "TestPosition", SourceId = "P-1", LinkName = "Orders", TargetDescriptor = "TestOrder", TargetId = "ORDER-ALLOWED" });
        await rows.RelateAsync(new RelateRequest { SourceDescriptor = "TestPosition", SourceId = "P-3", LinkName = "Orders", TargetDescriptor = "TestOrder", TargetId = "ORDER-WRONG-ROOT" });

        await rows.StoreAsync("TestOrder", new TestOrder
            { OrderId = "ORDER-WRONG-TENANT", Amount = 100m, Tenant = "south", Owner = "reviewer" });
        await rows.RelateAsync(new RelateRequest { SourceDescriptor = "TestPosition", SourceId = "P-1", LinkName = "Orders", TargetDescriptor = "TestOrder", TargetId = "ORDER-WRONG-TENANT" });
        for (int index = 0; index < 11; index++)
        {
            var id = $"ORDER-LINKED-{index:D2}";
            await rows.StoreAsync("TestOrder", new TestOrder { OrderId = id, Tenant = "north", Owner = "reviewer" });
            await rows.RelateAsync(new RelateRequest { SourceDescriptor = "TestPosition", SourceId = "P-4", LinkName = "Orders", TargetDescriptor = "TestOrder", TargetId = id });
        }

        var documents = Enumerable.Range(0, 105)
            .Select(index => new PageDocument($"page-{index:D3}", "north", "reviewer", "primary"))
            .Append(new PageDocument("page-!other-tenant", "south", "reviewer", "primary"))
            .Append(new PageDocument("page-!other-actor", "north", "second", "primary"))
            .Append(new PageDocument("page-!other-filter", "north", "reviewer", "(compound && literal) || value != x"))
            .Append(new PageDocument("page-!null-label", "north", "reviewer", null))
            .Append(new PageDocument("page-!other-tenant-null", "south", "reviewer", null))
            .ToArray();
        await rows.StoreBatchAsync("PageDocument", documents);
        foreach (var document in documents)
        {
            await rows.RelateAsync(new RelateRequest { SourceDescriptor = "TestPosition", SourceId = "P-4", LinkName = "Documents", TargetDescriptor = "PageDocument", TargetId = document.Id });
            await rows.RelateAsync(new RelateRequest { SourceDescriptor = "TestOrder", SourceId = "ORDER-ALLOWED", LinkName = "Documents", TargetDescriptor = "PageDocument", TargetId = document.Id });
        }

        await rows.RelateAsync(new RelateRequest { SourceDescriptor = "TestOrder", SourceId = "ORDER-LINKED-00", LinkName = "Documents", TargetDescriptor = "PageDocument", TargetId = "page-000" });
        await rows.StoreAsync("PageDocument", new PageDocument("page-only-hidden-order", "north", "reviewer", "private branch"));
        await rows.RelateAsync(new RelateRequest { SourceDescriptor = "TestOrder", SourceId = "ORDER-WRONG-ACTOR", LinkName = "Documents", TargetDescriptor = "PageDocument", TargetId = "page-only-hidden-order" });

        var notes = Enumerable.Range(0, 105).Select(i => new PageNote($"note-{i:D3}", "north", "reviewer", "visible")).ToArray();
        await rows.StoreBatchAsync("PageNote", notes);
        for (int i = 0; i < notes.Length; i++)
        {
            await rows.RelateAsync(new RelateRequest { SourceDescriptor = "PageDocument", SourceId = $"page-{i:D3}", LinkName = "Notes", TargetDescriptor = "PageNote", TargetId = notes[i].Id });
        }

        await rows.RelateAsync(new RelateRequest { SourceDescriptor = "PageDocument", SourceId = "page-001", LinkName = "Notes", TargetDescriptor = "PageNote", TargetId = "note-000" });
        await StoreNoteAsync("page-!other-actor", new PageNote("note-!hidden-branch", "north", "reviewer", "visible"));
        await StoreNoteAsync("page-000", new PageNote("note-!other-tenant", "south", "reviewer", "visible"));
        await StoreNoteAsync("page-000", new PageNote("note-!other-actor", "north", "second", "visible"));
        await StoreNoteAsync("page-000", new PageNote("note-!unmatched", "north", "reviewer", "different"));
        await SeedRecursivePathAsync(rows);

        async Task StoreNoteAsync(string document, PageNote note)
        {
            await rows.StoreAsync("PageNote", note);
            await rows.RelateAsync(new RelateRequest { SourceDescriptor = "PageDocument", SourceId = document, LinkName = "Notes", TargetDescriptor = "PageNote", TargetId = note.Id });
        }
    }

    private static async Task SeedRecursivePathAsync(IObjectSetWriter rows)
    {
        var relays = Enumerable.Range(0, 105).Select(i => new PageNote($"relay-{i:D3}", "north", "reviewer", "relay")).ToArray();
        var terminals = Enumerable.Range(0, 105).Select(i => new PageNote($"terminal-{i:D3}", "north", "reviewer", "finish")).ToArray();
        await rows.StoreBatchAsync("PageNote", relays);
        await rows.StoreBatchAsync("PageNote", terminals);
        for (int i = 0; i < terminals.Length; i++)
        {
            await LinkAsync($"note-{i:D3}", relays[i].Id);
            await LinkAsync(relays[i].Id, terminals[i].Id);
        }

        await LinkAsync("note-001", "relay-000");
        await LinkAsync("relay-001", "terminal-000");
        await LinkAsync("relay-000", "note-000");
        await rows.StoreAsync("PageNote", new PageNote("relay-private", "north", "second", "relay"));
        await rows.StoreAsync("PageNote", new PageNote("terminal-private-branch", "north", "reviewer", "finish"));
        await rows.StoreAsync("PageNote", new PageNote("terminal-south", "south", "reviewer", "finish"));
        await LinkAsync("note-000", "relay-private");
        await LinkAsync("relay-private", "terminal-private-branch");
        await LinkAsync("relay-000", "terminal-south");

        Task LinkAsync(string origin, string target) => rows.RelateAsync(new RelateRequest { SourceDescriptor = "PageNote", SourceId = origin, LinkName = "FollowUp", TargetDescriptor = "PageNote", TargetId = target });
    }

    private static async Task VerifyScopedCatalogAsync(
        OntologyGraph graph, IObjectSetProvider rows, KnowledgeSearchMode searchMode)
    {
        var mutations = new RecordingDispatcher();
        var authority = new AuthorityAuthorizationActionDispatcher(mutations, graph);
        var currentGrants = new LiveGrants();
        var services = new ServiceCollection();
        services.AddSingleton(graph);
        services.AddSingleton<IObjectSetProvider>(rows);
        services.AddSingleton<IActionDispatcher>(mutations);
        services.AddSingleton<IScopedOntologyToolAuthorizer>(currentGrants);
        services.AddSingleton<IScopedOntologyActionDispatcher>(new ScopedFixtureDispatcher(authority));
        var visibility = new RowVisibility();
        services.AddSingleton<IKnowledgeAccessPolicy>(visibility);
        services.AddKnowledgeQueries<RowVisibility>();
        services.AddScopedOntologySearch<TestPosition>(
            new ActionSubject("trading", "TestPosition"), new KnowledgeRetrievalProfile("positions-v1", "snapshot-1", "fixture-embedding"),
            searchMode, row => row.Symbol, topK: 2);

        var knowledge = new KnowledgeQuery(graph, rows, visibility);
        ClaimsPrincipal current = Principal("north", "read", "act", "advanced");
        services.AddMcpServer()
            .AddScopedOntologyTools(
                graph,
                new Dictionary<string, string>
                {
                    ["ontology_query"] = "read", ["ontology_action"] = "act",
                    ["ontology_validate"] = "advanced", ["ontology_traverse"] = "advanced",
                },
                static (provider, _, _) => provider)
            .WithMessageFilters(filters => filters.AddIncomingFilter(next => (request, token) =>
            {
                request.User = current;
                return next(request, token);
            }));

        var (client, disposables, _) = await ConnectAsync(services);
        try
        {
            var tools = await client.ListToolsAsync();
            string[] expected = ["ontology_query", "ontology_action", "ontology_traverse"];
            await Assert.That(tools.Select(tool => tool.Name)).IsEquivalentTo(expected);
            var queryTool = tools.Single(tool => tool.Name == "ontology_query");
            await Assert.That(queryTool.Description).Contains("Symbol == 'AAPL'").And.Contains("Amount > 0").And.Contains("&& or ||");
            await Assert.That(queryTool.ProtocolTool.InputSchema.GetProperty("properties").TryGetProperty("topK", out _)).IsTrue();

            var associationContinuation = await VerifyAssociationReadsAsync(client, visibility);
            var associationCaller = current;
            currentGrants.Revoked = "advanced";
            await Assert.ThrowsAsync<McpProtocolException>(
                () => client.CallToolAsync("ontology_traverse", associationContinuation).AsTask());
            currentGrants.Revoked = null;
            current = ScopedPrincipal("north", "second", "read", "act", "advanced");
            await Assert.ThrowsAsync<McpProtocolException>(
                () => client.CallToolAsync("ontology_traverse", associationContinuation).AsTask());
            current = Principal("south", "read", "act", "advanced");
            await Assert.ThrowsAsync<McpProtocolException>(
                () => client.CallToolAsync("ontology_traverse", associationContinuation).AsTask());
            current = associationCaller;

            await Assert.ThrowsAsync<McpProtocolException>(
                () => client.CallToolAsync("ontology_validate", new Dictionary<string, object?>()).AsTask());

            var args = new Dictionary<string, object?> { ["objectType"] = "TestPosition" };
            var response = await client.CallToolAsync("ontology_query", args);
            await Assert.That(response.StructuredContent!.Value.GetRawText()).Contains("NORTH-REVIEWER");
            await Assert.That(response.StructuredContent!.Value.GetRawText()).DoesNotContain("NORTH-SECOND");
            await Assert.That(response.StructuredContent!.Value.GetRawText()).DoesNotContain("SOUTH-REVIEWER");
            await AssertSameAgentReadAsync(knowledge, "north", "reviewer", response.StructuredContent.Value);

            var link = await client.CallToolAsync("ontology_query", new Dictionary<string, object?>(args) { ["traverseLink"] = "Orders" });
            var linked = link.StructuredContent!.Value.GetRawText();
            await Assert.That(linked).Contains("ORDER-ALLOWED");
            await Assert.That(linked).DoesNotContain("ORDER-WRONG-ACTOR");
            await Assert.That(linked).DoesNotContain("ORDER-WRONG-ROOT");

            await VerifyScopedQueryOptionsAsync(client, args);
            await VerifyScopedDecimalFiltersAsync(client, args);
            await VerifyScopedCompoundFiltersAsync(client, args);
            await VerifyScopedInterfaceAsync(client, args, visibility);
            await VerifyScopedLinkedInclusionAsync(client, args, visibility, currentGrants);
            await VerifyScopedTopKAsync(client, args, searchMode);

            var continuation = await VerifyScopedContinuationAsync(client);
            var targetContinuation = await VerifyScopedPostHopAsync(client, args, visibility);
            var twoLinkContinuation = await VerifyScopedTwoLinkPathAsync(client, args, visibility);
            var linkPathContinuation = await VerifyScopedLinkPathAsync(client, args, visibility);
            var recursiveContinuation = await VerifyScopedRecursivePathAsync(client, visibility);
            var originalCaller = current;
            try
            {
                current = ScopedPrincipal("north", "second", "read", "act", "advanced");
                await VerifyVerifyScopedCatalogAsync(client, continuation);
                await HandleVerifyVerifyScopedCatalogAsync(client, targetContinuation);
                await HandleVerifyVerifyScopedCatalog2Async(client, twoLinkContinuation);
                await HandleVerifyVerifyScopedCatalog3Async(client, linkPathContinuation);
                await HandleVerifyVerifyScopedCatalog4Async(client, recursiveContinuation);
                current = Principal("south", "read", "act", "advanced");
                await HandleVerifyVerifyScopedCatalog5Async(client, continuation);
                await HandleVerifyVerifyScopedCatalog6Async(client, targetContinuation);
                await HandleVerifyVerifyScopedCatalog7Async(client, twoLinkContinuation);
                await HandleVerifyVerifyScopedCatalog8Async(client, linkPathContinuation);
                await HandleVerifyVerifyScopedCatalog9Async(client, recursiveContinuation);
                current = Principal("north", "read");
                await HandleVerifyVerifyScopedCatalog10Async(client, continuation);
                await HandleVerifyVerifyScopedCatalog11Async(client, targetContinuation);
                await HandleVerifyVerifyScopedCatalog12Async(client, twoLinkContinuation);
                await HandleVerifyVerifyScopedCatalog13Async(client, linkPathContinuation);
                await HandleVerifyVerifyScopedCatalog14Async(client, recursiveContinuation);
                current = originalCaller;
                currentGrants.Revoked = "read";
                await HandleVerifyVerifyScopedCatalog15Async(client, continuation);
                await HandleVerifyVerifyScopedCatalog16Async(client, targetContinuation);
                await HandleVerifyVerifyScopedCatalog17Async(client, twoLinkContinuation);
                await HandleVerifyVerifyScopedCatalog18Async(client, linkPathContinuation);
                await HandleVerifyVerifyScopedCatalog19Async(client, recursiveContinuation);
            }
            finally
            {
                currentGrants.Revoked = null;
                current = originalCaller;
            }

            var search = await client.CallToolAsync("ontology_query",
                new Dictionary<string, object?>(args) { ["semanticQuery"] = "NORTH-REVIEWER", ["topK"] = 1 });
            var ranked = search.StructuredContent!.Value;
            await Assert.That(ranked.GetProperty("resultKind").GetString()).IsEqualTo("semantic");
            await Assert.That(ranked.GetProperty("items").GetArrayLength()).IsEqualTo(1);
            await Assert.That(ranked.GetProperty("items")[0].GetRawText()).Contains("NORTH-REVIEWER");
            await Assert.That(ranked.GetProperty("scores").GetArrayLength()).IsEqualTo(1);
            if (searchMode == KnowledgeSearchMode.Hybrid)
            {
                await GetPropertyAsync(client, args, ranked);
            }
            else
            {
                await Assert.That(ranked.GetProperty("_meta").TryGetProperty("hybrid", out _)).IsFalse();
            }

            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query",
                new Dictionary<string, object?> { ["objectType"] = "TestOrder", ["semanticQuery"] = "anything" }).AsTask());
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query",
                new Dictionary<string, object?>(args) { ["semanticQuery"] = "anything", ["traverseLink"] = "Orders" }).AsTask());

            foreach (string unavailable in new[] { "P-2", "P-3", "P-4" })
            {
                var denied = await client.CallToolAsync("ontology_action", ActionArgs(unavailable));
                await Assert.That(denied.StructuredContent!.Value.GetRawText()).Contains("Action target unavailable.");
            }

            await Assert.That(mutations.Targets).IsEmpty();
            var allowed = await client.CallToolAsync("ontology_action", ActionArgs("P-1"));
            await Assert.That(allowed.StructuredContent!.Value.GetRawText()).Contains("P-1");
            var filtered = ActionArgs();
            filtered["filter"] = "unlowered caller filter";
            await Assert.ThrowsAsync<McpProtocolException>(
                () => client.CallToolAsync("ontology_action", filtered).AsTask());
            await Assert.That(mutations.Targets).IsEquivalentTo(new[] { "P-1" });
            await client.CallToolAsync("ontology_action", ActionArgs());
            await Assert.That(mutations.Targets).IsEquivalentTo(new[] { "P-1", "P-1" });

            currentGrants.Revoked = "act";
            await Assert.ThrowsAsync<McpProtocolException>(
                () => client.CallToolAsync("ontology_action", ActionArgs("P-1")).AsTask());
            await Assert.That(mutations.Targets).IsEquivalentTo(new[] { "P-1", "P-1" });

            current = ScopedPrincipal("north", "second", "read");
            response = await client.CallToolAsync("ontology_query", args);
            await Assert.That(response.StructuredContent!.Value.GetRawText()).Contains("NORTH-SECOND");
            await Assert.That(response.StructuredContent!.Value.GetRawText()).DoesNotContain("NORTH-REVIEWER");
            await AssertSameAgentReadAsync(knowledge, "north", "second", response.StructuredContent.Value);
            var secondarySearch = await client.CallToolAsync("ontology_query",
                new Dictionary<string, object?>(args) { ["semanticQuery"] = "NORTH-SECOND" });
            var secondaryRanking = secondarySearch.StructuredContent!.Value.GetProperty("items");
            await Assert.That(secondaryRanking.GetArrayLength()).IsEqualTo(1);
            await Assert.That(secondaryRanking[0].GetRawText()).Contains("NORTH-SECOND");

            current = Principal("south", "read");
            response = await client.CallToolAsync("ontology_query", args);
            await Assert.That(response.StructuredContent!.Value.GetRawText()).Contains("SOUTH-REVIEWER");
            await Assert.That(response.StructuredContent!.Value.GetRawText()).DoesNotContain("NORTH-REVIEWER");
            await AssertSameAgentReadAsync(knowledge, "south", "reviewer", response.StructuredContent.Value);
            currentGrants.Revoked = "read";
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query",
                new Dictionary<string, object?>(args)
                { ["semanticQuery"] = "SOUTH-REVIEWER", ["topK"] = 1, ["interfaceName"] = "Searchable" }).AsTask());
            currentGrants.Revoked = null;

            current = Principal("north", "read");
            ((ClaimsIdentity)current.Identity!).AddClaim(new Claim("sub", "conflicting-actor"));
            await Assert.That(await client.ListToolsAsync()).IsEmpty();
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", args).AsTask());
        }
        finally
        {
            foreach (var disposable in disposables)
            {
                await disposable.DisposeAsync();
            }
        }

        static async ValueTask GetPropertyAsync(McpClient client, Dictionary<string, object?> args, JsonElement ranked)
        {
            var hybrid = ranked.GetProperty("_meta").GetProperty("hybrid");
            await Assert.That(hybrid.GetProperty("hybrid").GetBoolean()).IsTrue();
            await Assert.That(hybrid.GetProperty("fusionMethod").GetString()).IsEqualTo("reciprocal");
            await Assert.That(hybrid.GetProperty("denseTopScore").GetDouble()).IsEqualTo(1d);
            await Assert.That(hybrid.GetProperty("sparseTopScore").GetDouble()).IsEqualTo(2d);
            await Assert.That(ranked.GetProperty("scores")[0].GetDouble()).IsEqualTo(2d / 61);

            var fallback = await client.CallToolAsync("ontology_query",
                new Dictionary<string, object?>(args) { ["semanticQuery"] = "SOUTH", ["topK"] = 1 });
            var dense = fallback.StructuredContent!.Value;
            await Assert.That(dense.GetProperty("items").GetArrayLength()).IsEqualTo(1);
            await Assert.That(dense.GetProperty("items")[0].GetRawText()).Contains("NORTH-REVIEWER");
            await Assert.That(dense.GetProperty("scores")[0].GetDouble()).IsEqualTo(1d);

            var degradation = dense.GetProperty("_meta").GetProperty("hybrid");
            await Assert.That(degradation.EnumerateObject().Select(property => property.Name))
                .IsEquivalentTo(new[] { "hybrid", "degraded" });
            await Assert.That(degradation.GetProperty("hybrid").GetBoolean()).IsFalse();
            await Assert.That(degradation.GetProperty("degraded").GetString()).IsEqualTo("sparse-empty");
        }

        static async ValueTask VerifyVerifyScopedCatalogAsync(McpClient? client, Dictionary<string, object?>? continuation)
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", continuation).AsTask());
        }

        static async ValueTask HandleVerifyVerifyScopedCatalogAsync(
            McpClient? client,
            Dictionary<string, object?>? targetContinuation)
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", targetContinuation).AsTask());
        }

        static async ValueTask HandleVerifyVerifyScopedCatalog2Async(
            McpClient? client,
            Dictionary<string, object?>? twoLinkContinuation)
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", twoLinkContinuation).AsTask());
        }

        static async ValueTask HandleVerifyVerifyScopedCatalog3Async(
            McpClient? client,
            Dictionary<string, object?>? linkPathContinuation)
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", linkPathContinuation).AsTask());
        }

        static async ValueTask HandleVerifyVerifyScopedCatalog4Async(
            McpClient? client,
            Dictionary<string, object?>? recursiveContinuation)
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", recursiveContinuation).AsTask());
        }

        static async ValueTask HandleVerifyVerifyScopedCatalog5Async(McpClient? client, Dictionary<string, object?>? continuation)
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", continuation).AsTask());
        }

        static async ValueTask HandleVerifyVerifyScopedCatalog6Async(
            McpClient? client,
            Dictionary<string, object?>? targetContinuation)
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", targetContinuation).AsTask());
        }

        static async ValueTask HandleVerifyVerifyScopedCatalog7Async(
            McpClient? client,
            Dictionary<string, object?>? twoLinkContinuation)
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", twoLinkContinuation).AsTask());
        }

        static async ValueTask HandleVerifyVerifyScopedCatalog8Async(
            McpClient? client,
            Dictionary<string, object?>? linkPathContinuation)
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", linkPathContinuation).AsTask());
        }

        static async ValueTask HandleVerifyVerifyScopedCatalog9Async(
            McpClient? client,
            Dictionary<string, object?>? recursiveContinuation)
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", recursiveContinuation).AsTask());
        }

        static async ValueTask HandleVerifyVerifyScopedCatalog10Async(McpClient? client, Dictionary<string, object?>? continuation)
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", continuation).AsTask());
        }

        static async ValueTask HandleVerifyVerifyScopedCatalog11Async(
            McpClient? client,
            Dictionary<string, object?>? targetContinuation)
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", targetContinuation).AsTask());
        }

        static async ValueTask HandleVerifyVerifyScopedCatalog12Async(
            McpClient? client,
            Dictionary<string, object?>? twoLinkContinuation)
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", twoLinkContinuation).AsTask());
        }

        static async ValueTask HandleVerifyVerifyScopedCatalog13Async(
            McpClient? client,
            Dictionary<string, object?>? linkPathContinuation)
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", linkPathContinuation).AsTask());
        }

        static async ValueTask HandleVerifyVerifyScopedCatalog14Async(
            McpClient? client,
            Dictionary<string, object?>? recursiveContinuation)
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", recursiveContinuation).AsTask());
        }

        static async ValueTask HandleVerifyVerifyScopedCatalog15Async(McpClient? client, Dictionary<string, object?>? continuation)
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", continuation).AsTask());
        }

        static async ValueTask HandleVerifyVerifyScopedCatalog16Async(
            McpClient? client,
            Dictionary<string, object?>? targetContinuation)
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", targetContinuation).AsTask());
        }

        static async ValueTask HandleVerifyVerifyScopedCatalog17Async(
            McpClient? client,
            Dictionary<string, object?>? twoLinkContinuation)
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", twoLinkContinuation).AsTask());
        }

        static async ValueTask HandleVerifyVerifyScopedCatalog18Async(
            McpClient? client,
            Dictionary<string, object?>? linkPathContinuation)
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", linkPathContinuation).AsTask());
        }

        static async ValueTask HandleVerifyVerifyScopedCatalog19Async(
            McpClient? client,
            Dictionary<string, object?>? recursiveContinuation)
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", recursiveContinuation).AsTask());
        }
    }

    private static async Task<Dictionary<string, object?>> VerifyScopedContinuationAsync(McpClient client)
    {
        var query = new Dictionary<string, object?>
            { ["objectType"] = "PageDocument", ["domain"] = "trading", ["filter"] = "(Category == 'primary' || Category == 'unused') && Category != 'unused'" };
        var first = (await client.CallToolAsync("ontology_query", query)).StructuredContent!.Value;
        await Assert.That(first.GetProperty("truncated").GetBoolean()).IsTrue();
        await Assert.That(first.GetProperty("items").GetArrayLength()).IsEqualTo(100);
        var cursor = first.GetProperty("nextCursor").GetString();
        await Assert.That(string.IsNullOrEmpty(cursor)).IsFalse();

        var continuation = new Dictionary<string, object?>(query) { ["cursor"] = cursor };
        var second = (await client.CallToolAsync("ontology_query", continuation)).StructuredContent!.Value;
        await Assert.That(second.GetProperty("items").GetArrayLength()).IsEqualTo(5);
        await Assert.That(second.TryGetProperty("nextCursor", out _)).IsFalse();

        var ids = first.GetProperty("items").EnumerateArray().Concat(second.GetProperty("items").EnumerateArray())
            .Select(item => item.GetProperty("id").GetString()!);
        await Assert.That(ids).IsEquivalentTo(Enumerable.Range(0, 105).Select(index => $"page-{index:D3}"));

        await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query",
            new Dictionary<string, object?>(continuation) { ["filter"] = "Category == 'primary'" }).AsTask());
        return continuation;
    }

    private static async Task<Dictionary<string, object?>> VerifyScopedPostHopAsync(
        McpClient client, Dictionary<string, object?> args, RowVisibility visibility)
    {
        var query = new Dictionary<string, object?>(args)
        {
            ["domain"] = "trading",
            ["filter"] = "Quantity >= 10.25",
            ["traverseLink"] = "Orders",
            ["targetFilter"] = "Amount > 0 && Amount < 10 || Amount >= 100",
        };
        var filtered = await Query(query);
        await Assert.That(filtered.GetProperty("items").GetArrayLength()).IsEqualTo(1);
        await Assert.That(filtered.GetProperty("items")[0].GetProperty("orderId").GetString()).IsEqualTo("ORDER-ALLOWED");
        await Assert.That(filtered.GetProperty("targetFilter").GetString())
            .IsEqualTo("Amount > 0 && Amount < 10 || Amount >= 100");

        var hiddenSource = await Query(new(query) { ["filter"] = "Symbol == 'SOUTH-REVIEWER'", ["targetFilter"] = "Amount == 0" });
        await Assert.That(hiddenSource.GetProperty("items").GetArrayLength()).IsEqualTo(0);
        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(query) { ["targetFilter"] = "Quantity > 0" }));
        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(query) { ["traverseLink"] = null }));
        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(query) { ["traverseLink"] = "PositionOrderEdges" }));
        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(query) { ["include"] = "LinkedObjects" }));
        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(query) { ["semanticQuery"] = "order" }));

        visibility.DenyOrders = true;
        try
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => Query(query));
        }
        finally
        {
            visibility.DenyOrders = false;
        }

        var page = new Dictionary<string, object?>(query)
        {
            ["filter"] = "Quantity > 10.25",
            ["traverseLink"] = "Documents",
            ["targetFilter"] = "(Category == 'primary' || Category == 'secondary') && Category != 'secondary'",
        };
        var otherCategories = await Query(new(page) { ["targetFilter"] = "Category != 'primary'" });
        await Assert.That(otherCategories.GetProperty("items").EnumerateArray().Select(item => item.GetProperty("id").GetString()!))
            .IsEquivalentTo(new[] { "page-!other-filter", "page-!null-label" });

        var first = await Query(page);
        await Assert.That(first.GetProperty("items").GetArrayLength()).IsEqualTo(100);
        var continuation = new Dictionary<string, object?>(page) { ["cursor"] = first.GetProperty("nextCursor").GetString() };
        var second = await Query(continuation);
        await Assert.That(second.GetProperty("items").GetArrayLength()).IsEqualTo(5);
        await Assert.That(second.TryGetProperty("nextCursor", out _)).IsFalse();
        var ids = first.GetProperty("items").EnumerateArray().Concat(second.GetProperty("items").EnumerateArray())
            .Select(item => item.GetProperty("id").GetString()!);
        await Assert.That(ids).IsEquivalentTo(Enumerable.Range(0, 105).Select(index => $"page-{index:D3}"));

        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(continuation) { ["targetFilter"] = "Category == 'primary'" }));
        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(continuation) { ["targetFilter"] = null }));
        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(continuation) { ["filter"] = "Quantity >= 10.25" }));
        return continuation;

        async Task<JsonElement> Query(Dictionary<string, object?> request) =>
            (await client.CallToolAsync("ontology_query", request)).StructuredContent!.Value;
    }

    private static async Task<Dictionary<string, object?>> VerifyScopedTwoLinkPathAsync(
        McpClient client, Dictionary<string, object?> args, RowVisibility visibility)
    {
        var request = new Dictionary<string, object?>(args)
        {
            ["domain"] = "trading",
            ["filter"] = "Quantity >= 10.25",
            ["traverseLink"] = "Orders",
            ["thenTraverseLink"] = "Documents",
            ["targetFilter"] = "Category == 'primary'",
        };

        var first = await Query(request);
        await Assert.That(first.GetProperty("traverseLink").GetString()).IsEqualTo("Orders");
        await Assert.That(first.GetProperty("thenTraverseLink").GetString()).IsEqualTo("Documents");
        await Assert.That(first.GetProperty("items").GetArrayLength()).IsEqualTo(100);
        var continuation = new Dictionary<string, object?>(request) { ["cursor"] = first.GetProperty("nextCursor").GetString() };
        var second = await Query(continuation);
        await Assert.That(second.GetProperty("items").GetArrayLength()).IsEqualTo(5);
        await Assert.That(second.TryGetProperty("nextCursor", out _)).IsFalse();
        var ids = first.GetProperty("items").EnumerateArray().Concat(second.GetProperty("items").EnumerateArray())
            .Select(item => item.GetProperty("id").GetString()!);
        await Assert.That(ids).IsEquivalentTo(Enumerable.Range(0, 105).Select(index => $"page-{index:D3}"));

        var privateBranch = await Query(new(request) { ["targetFilter"] = "Category == 'private branch'" });
        await Assert.That(privateBranch.GetProperty("items").GetArrayLength()).IsEqualTo(0);
        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(request) { ["traverseLink"] = null }));
        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(request) { ["traverseLink"] = "PeerEdges" }));
        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(request) { ["thenTraverseLink"] = "PositionOrderEdges" }));
        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(request) { ["include"] = "LinkedObjects" }));
        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(request) { ["semanticQuery"] = "NORTH" }));
        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(continuation) { ["thenTraverseLink"] = "Position" }));
        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(continuation) { ["thenTraverseLink"] = null }));
        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(continuation) { ["targetFilter"] = "Category != 'primary'" }));

        visibility.DenyOrders = true;
        try
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => Query(continuation));
        }
        finally
        {
            visibility.DenyOrders = false;
        }

        return continuation;

        async Task<JsonElement> Query(Dictionary<string, object?> query) =>
            (await client.CallToolAsync("ontology_query", query)).StructuredContent!.Value;
    }

    private static async Task<Dictionary<string, object?>> VerifyScopedLinkPathAsync(
        McpClient client, Dictionary<string, object?> args, RowVisibility visibility)
    {
        string[] path = ["Orders", "Documents", "Notes"];
        var request = new Dictionary<string, object?>(args)
        {
            ["domain"] = "trading",
            ["filter"] = "Quantity >= 10.25",
            ["linkPath"] = path,
            ["targetFilter"] = "Topic == 'visible'",
        };

        var first = await Query(request);
        var returnedPath = first.GetProperty("linkPath").EnumerateArray().Select(link => link.GetString());
        await Assert.That(returnedPath.SequenceEqual(path)).IsTrue();
        await Assert.That(first.GetProperty("items").GetArrayLength()).IsEqualTo(100);
        var continuation = new Dictionary<string, object?>(request) { ["cursor"] = first.GetProperty("nextCursor").GetString() };
        var second = await Query(continuation);
        await Assert.That(second.GetProperty("items").GetArrayLength()).IsEqualTo(5);
        await Assert.That(second.TryGetProperty("nextCursor", out _)).IsFalse();
        var ids = first.GetProperty("items").EnumerateArray().Concat(second.GetProperty("items").EnumerateArray())
            .Select(item => item.GetProperty("id").GetString()!);
        await Assert.That(ids).IsEquivalentTo(Enumerable.Range(0, 105).Select(index => $"note-{index:D3}"));

        var pair = await Query(new(request) { ["linkPath"] = path[..2], ["targetFilter"] = "Category == 'primary'" });
        await Assert.That(pair.GetProperty("items").GetArrayLength()).IsEqualTo(100);

        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(continuation) { ["linkPath"] = path.Reverse().ToArray() }));
        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(continuation) { ["linkPath"] = path[..2] }));
        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(continuation) { ["targetFilter"] = "Topic != 'visible'" }));
        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(request) { ["linkPath"] = new[] { "Orders" } }));
        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(request) { ["linkPath"] = new[] { "Orders", "Documents", "Notes", "Extra" } }));
        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(request) { ["traverseLink"] = "Orders" }));
        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(request) { ["linkPath"] = new[] { "Orders", "PositionOrderEdges", "Notes" } }));

        visibility.DenyDocuments = true;
        try
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => Query(continuation));
        }
        finally
        {
            visibility.DenyDocuments = false;
        }

        return continuation;

        async Task<JsonElement> Query(Dictionary<string, object?> query) =>
            (await client.CallToolAsync("ontology_query", query)).StructuredContent!.Value;
    }

    private static async Task<Dictionary<string, object?>> VerifyScopedRecursivePathAsync(McpClient client, RowVisibility visibility)
    {
        string[] path = ["Documents", "Notes", "FollowUp", "FollowUp"];
        var request = new Dictionary<string, object?>
        {
            ["objectType"] = "TestOrder",
            ["domain"] = "trading",
            ["filter"] = "Amount > 0",
            ["linkPath"] = path,
            ["targetFilter"] = "Topic == 'finish'",
        };

        var first = await Query(request);
        var returnedPath = first.GetProperty("linkPath").EnumerateArray().Select(link => link.GetString());
        await Assert.That(returnedPath.SequenceEqual(path)).IsTrue();
        await Assert.That(first.GetProperty("items").GetArrayLength()).IsEqualTo(100);
        var continuation = new Dictionary<string, object?>(request) { ["cursor"] = first.GetProperty("nextCursor").GetString() };
        var second = await Query(continuation);
        await Assert.That(second.GetProperty("items").GetArrayLength()).IsEqualTo(5);
        await Assert.That(second.TryGetProperty("nextCursor", out _)).IsFalse();
        var ids = first.GetProperty("items").EnumerateArray().Concat(second.GetProperty("items").EnumerateArray())
            .Select(item => item.GetProperty("id").GetString()!);
        await Assert.That(ids).IsEquivalentTo(Enumerable.Range(0, 105).Select(index => $"terminal-{index:D3}"));

        await Assert.ThrowsAsync<McpProtocolException>(
            () => Query(new(continuation) { ["linkPath"] = new[] { "Documents", "FollowUp", "Notes", "FollowUp" } }));
        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(continuation) { ["linkPath"] = path[..3] }));
        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(request) { ["linkPath"] = path.Append("FollowUp").ToArray() }));

        visibility.DenyRelayRows = true;
        try
        {
            await Assert.That((await Query(request)).GetProperty("items").GetArrayLength()).IsEqualTo(0);
            await Assert.That((await Query(continuation)).GetProperty("items").GetArrayLength()).IsEqualTo(0);
        }
        finally
        {
            visibility.DenyRelayRows = false;
        }

        return continuation;

        async Task<JsonElement> Query(Dictionary<string, object?> query) =>
            (await client.CallToolAsync("ontology_query", query)).StructuredContent!.Value;
    }

    private static async Task VerifyScopedInterfaceAsync(
        McpClient client, Dictionary<string, object?> args, RowVisibility visibility)
    {
        var query = new Dictionary<string, object?>(args) { ["domain"] = "trading", ["interfaceName"] = "Searchable" };
        var visible = (await client.CallToolAsync("ontology_query", query)).StructuredContent!.Value;
        await Assert.That(visible.GetProperty("interfaceName").GetString()).IsEqualTo("Searchable");
        await Assert.That(visible.GetProperty("items").GetArrayLength()).IsEqualTo(2);
        await Assert.That(visible.GetProperty("items").GetRawText()).Contains("NORTH-REVIEWER").And.Contains("NORTH-BLOCKED-MUTATION");
        await Assert.That(visible.GetProperty("items").GetRawText()).DoesNotContain("NORTH-SECOND").And.DoesNotContain("SOUTH-REVIEWER");

        var semantic = new Dictionary<string, object?>(query) { ["semanticQuery"] = "REVIEWER", ["topK"] = 1 };
        var ranked = (await client.CallToolAsync("ontology_query", semantic)).StructuredContent!.Value;
        await Assert.That(ranked.GetProperty("interfaceName").GetString()).IsEqualTo("Searchable");
        await Assert.That(ranked.GetProperty("items").GetArrayLength()).IsEqualTo(1);
        await Assert.That(ranked.GetProperty("items")[0].GetRawText()).Contains("NORTH-REVIEWER");

        var differentInterface = (await client.CallToolAsync("ontology_query",
            new Dictionary<string, object?>(query) { ["interfaceName"] = "OrderDetails" })).StructuredContent!.Value;
        await Assert.That(differentInterface.GetProperty("objectType").GetString()).IsEqualTo("TestPosition");
        await Assert.That(differentInterface.GetProperty("interfaceName").GetString()).IsEqualTo("OrderDetails");
        await Assert.That(differentInterface.GetProperty("items").GetArrayLength()).IsEqualTo(0);

        var emptyRank = (await client.CallToolAsync("ontology_query",
            new Dictionary<string, object?>(semantic) { ["interfaceName"] = "OrderDetails" })).StructuredContent!.Value;
        await Assert.That(emptyRank.GetProperty("objectType").GetString()).IsEqualTo("TestPosition");
        await Assert.That(emptyRank.GetProperty("interfaceName").GetString()).IsEqualTo("OrderDetails");
        await Assert.That(emptyRank.GetProperty("items").GetArrayLength()).IsEqualTo(0);
        await Assert.That(emptyRank.GetProperty("scores").GetArrayLength()).IsEqualTo(0);
        await Assert.That(emptyRank.GetProperty("_meta").TryGetProperty("hybrid", out _)).IsFalse();

        await Assert.ThrowsAsync<McpProtocolException>(() =>
            client.CallToolAsync("ontology_query", new Dictionary<string, object?>(query) { ["interfaceName"] = "ISearchable" }).AsTask());
        await Assert.ThrowsAsync<McpProtocolException>(() =>
            client.CallToolAsync("ontology_query", new Dictionary<string, object?>(semantic) { ["interfaceName"] = "Missing" }).AsTask());
        await Assert.ThrowsAsync<McpProtocolException>(() =>
            client.CallToolAsync("ontology_query", new Dictionary<string, object?>(query) { ["traverseLink"] = "Orders" }).AsTask());

        visibility.DenyPositions = true;
        try
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", query).AsTask());
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query",
                new Dictionary<string, object?>(semantic) { ["interfaceName"] = "OrderDetails" }).AsTask());
        }
        finally
        {
            visibility.DenyPositions = false;
        }
    }

    private static async Task VerifyScopedLinkedInclusionAsync(
        McpClient client, Dictionary<string, object?> args, RowVisibility visibility, LiveGrants grants)
    {
        var query = new Dictionary<string, object?>(args)
            { ["domain"] = "trading", ["filter"] = "Id == 'P-1'", ["include"] = "LinkedObjects", ["traverseLink"] = "Orders" };
        var visible = (await client.CallToolAsync("ontology_query", query)).StructuredContent!.Value;
        await Assert.That(visible.GetProperty("resultKind").GetString()).IsEqualTo("filter");
        await Assert.That(visible.GetProperty("include").GetString()).IsEqualTo("LinkedObjects");
        await Assert.That(visible.GetProperty("items").GetArrayLength()).IsEqualTo(1);
        await Assert.That(visible.GetProperty("items")[0].GetRawText()).Contains("NORTH-REVIEWER");
        var linked = visible.GetProperty("linkedObjects");
        await Assert.That(linked.GetProperty("domain").GetString()).IsEqualTo("trading");
        await Assert.That(linked.GetProperty("objectType").GetString()).IsEqualTo("TestOrder");
        await Assert.That(linked.GetProperty("items").GetArrayLength()).IsEqualTo(1);
        await Assert.That(linked.GetProperty("items")[0].GetRawText()).Contains("ORDER-ALLOWED");
        await Assert.That(linked.GetProperty("truncated").GetBoolean()).IsFalse();

        foreach (string hidden in new[] { "P-2", "P-3" })
        {
            var denied = (await client.CallToolAsync("ontology_query",
                new Dictionary<string, object?>(query) { ["filter"] = $"Id == '{hidden}'" })).StructuredContent!.Value;
            await Assert.That(denied.GetProperty("items").GetArrayLength()).IsEqualTo(0);
            await Assert.That(denied.TryGetProperty("linkedObjects", out _)).IsFalse();
        }

        var truncated = (await client.CallToolAsync("ontology_query",
            new Dictionary<string, object?>(query) { ["filter"] = "Id == 'P-4'" })).StructuredContent!.Value.GetProperty("linkedObjects");
        await Assert.That(truncated.GetProperty("items").GetArrayLength()).IsEqualTo(10);
        await Assert.That(truncated.GetProperty("truncated").GetBoolean()).IsTrue();

        await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query",
            new Dictionary<string, object?>(query) { ["filter"] = "Symbol == 'NORTH-REVIEWER'" }).AsTask());
        await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query",
            new Dictionary<string, object?>(query) { ["traverseLink"] = "PositionOrderEdges" }).AsTask());
        await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query",
            new Dictionary<string, object?>(query) { ["semanticQuery"] = "reviewer" }).AsTask());

        visibility.DenyOrders = true;
        try
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", query).AsTask());
        }
        finally
        {
            visibility.DenyOrders = false;
        }

        grants.Revoked = "read";
        try
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_query", query).AsTask());
        }
        finally
        {
            grants.Revoked = null;
        }
    }

    private static async Task VerifyScopedTopKAsync(McpClient client, Dictionary<string, object?> args, KnowledgeSearchMode mode)
    {
        var semantic = new Dictionary<string, object?>(args) { ["semanticQuery"] = "NORTH" };
        var defaults = (await client.CallToolAsync("ontology_query", semantic)).StructuredContent!.Value;
        await Assert.That(defaults.GetProperty("topK").GetInt32()).IsEqualTo(2);
        var visible = defaults.GetProperty("items");
        await Assert.That(visible.GetArrayLength()).IsEqualTo(2);
        await Assert.That(visible.GetRawText()).Contains("NORTH-REVIEWER").And.Contains("NORTH-BLOCKED-MUTATION");
        await Assert.That(visible.GetRawText()).DoesNotContain("NORTH-SECOND").And.DoesNotContain("SOUTH-REVIEWER");

        var narrower = (await client.CallToolAsync("ontology_query",
            new Dictionary<string, object?>(semantic) { ["topK"] = 1 })).StructuredContent!.Value;
        await Assert.That(narrower.GetProperty("topK").GetInt32()).IsEqualTo(1);
        await Assert.That(narrower.GetProperty("items").GetArrayLength()).IsEqualTo(1);
        await Assert.That(narrower.GetProperty("items")[0].GetRawText()).Contains("NORTH-REVIEWER");

        if (mode == KnowledgeSearchMode.Hybrid)
        {
            var opposed = new Dictionary<string, object?>(semantic) { ["semanticQuery"] = "BLOCKED" };
            var full = (await client.CallToolAsync("ontology_query", opposed)).StructuredContent!.Value;
            await Assert.That(full.GetProperty("items")[0].GetRawText()).Contains("NORTH-BLOCKED-MUTATION");
            var bounded = (await client.CallToolAsync("ontology_query",
                new Dictionary<string, object?>(opposed) { ["topK"] = 1 })).StructuredContent!.Value;
            await Assert.That(bounded.GetProperty("items")[0].GetRawText()).Contains("NORTH-REVIEWER");
            await Assert.That(bounded.GetProperty("scores")[0].GetDouble()).IsEqualTo(1d / 61);
        }

        foreach (int invalid in new[] { 0, 3 })
        {
            await Assert.ThrowsAsync<McpProtocolException>(() =>
                client.CallToolAsync("ontology_query", new Dictionary<string, object?>(semantic) { ["topK"] = invalid }).AsTask());
        }

        await Assert.ThrowsAsync<McpProtocolException>(() =>
            client.CallToolAsync("ontology_query", new Dictionary<string, object?>(args) { ["topK"] = 1 }).AsTask());
    }

    private static async Task VerifyScopedQueryOptionsAsync(McpClient client, Dictionary<string, object?> args)
    {
        const string allowed = "Symbol == 'NORTH-REVIEWER'";
        var options = new Dictionary<string, object?>(args) { ["filter"] = allowed, ["include"] = "Properties" };
        var visible = (await client.CallToolAsync("ontology_query", options)).StructuredContent!.Value;
        await Assert.That(visible.GetProperty("filter").GetString()).IsEqualTo(allowed);
        await Assert.That(visible.GetProperty("include").GetString()).IsEqualTo("Properties");
        await Assert.That(visible.GetProperty("items").GetArrayLength()).IsEqualTo(1);
        await Assert.That(visible.GetProperty("items")[0].GetRawText()).Contains("NORTH-REVIEWER");

        var linked = (await client.CallToolAsync("ontology_query",
            new Dictionary<string, object?>(options) { ["traverseLink"] = "Orders" })).StructuredContent!.Value;
        await Assert.That(linked.GetProperty("items").GetArrayLength()).IsEqualTo(1);
        await Assert.That(linked.GetProperty("items")[0].GetRawText()).Contains("ORDER-ALLOWED");

        const string rankedFilter = "Symbol == 'NORTH-BLOCKED-MUTATION'";
        var rankedOptions = new Dictionary<string, object?>(options) { ["filter"] = rankedFilter, ["semanticQuery"] = "NORTH" };
        var ranked = (await client.CallToolAsync("ontology_query", rankedOptions)).StructuredContent!.Value;
        await Assert.That(ranked.GetProperty("filter").GetString()).IsEqualTo(rankedFilter);
        await Assert.That(ranked.GetProperty("include").GetString()).IsEqualTo("Properties");
        await Assert.That(ranked.GetProperty("items").GetArrayLength()).IsEqualTo(1);
        await Assert.That(ranked.GetProperty("items")[0].GetRawText()).Contains("NORTH-BLOCKED-MUTATION");
        await Assert.That(ranked.GetProperty("scores").GetArrayLength()).IsEqualTo(1);

        foreach (string hidden in new[] { "NORTH-SECOND", "SOUTH-REVIEWER" })
        {
            var filter = $"Symbol == '{hidden}'";
            var structural = (await client.CallToolAsync("ontology_query",
                new Dictionary<string, object?>(options) { ["filter"] = filter })).StructuredContent!.Value;
            await Assert.That(structural.GetProperty("items").GetArrayLength()).IsEqualTo(0);
            var semantic = (await client.CallToolAsync("ontology_query",
                new Dictionary<string, object?>(rankedOptions) { ["filter"] = filter })).StructuredContent!.Value;
            await Assert.That(semantic.GetProperty("items").GetArrayLength()).IsEqualTo(0);
            await Assert.That(semantic.GetProperty("scores").GetArrayLength()).IsEqualTo(0);
        }

        foreach (string invalid in new[] { "Symbol ! 'NORTH-REVIEWER'", "Quantity == '0'", "Owner == 'reviewer'", "Symbol == NORTH" })
        {
            await Assert.ThrowsAsync<McpProtocolException>(() =>
                client.CallToolAsync("ontology_query", new Dictionary<string, object?>(options) { ["filter"] = invalid }).AsTask());
        }

        await Assert.ThrowsAsync<McpProtocolException>(() =>
            client.CallToolAsync("ontology_query", new Dictionary<string, object?>(options) { ["include"] = "Full" }).AsTask());
    }

    private static async Task VerifyScopedDecimalFiltersAsync(McpClient client, Dictionary<string, object?> args)
    {
        var order = await Query(new(args) { ["objectType"] = "TestOrder", ["filter"] = "Amount > 0" });
        await Assert.That(order.GetArrayLength()).IsEqualTo(1);
        await Assert.That(order[0].GetRawText()).Contains("ORDER-ALLOWED");

        var options = new Dictionary<string, object?>(args) { ["filter"] = "Quantity > 10.25" };
        var structural = await Query(options);
        await Assert.That(structural.GetArrayLength()).IsEqualTo(1);
        await Assert.That(structural[0].GetRawText()).Contains("NORTH-BLOCKED-MUTATION");
        var ranked = await Query(new(options) { ["semanticQuery"] = "NORTH", ["topK"] = 1 });
        await Assert.That(ranked.GetArrayLength()).IsEqualTo(1);
        await Assert.That(ranked[0].GetRawText()).Contains("NORTH-BLOCKED-MUTATION");

        var inclusive = await Query(new(options) { ["filter"] = "Quantity >= 10.25" });
        await Assert.That(inclusive.GetArrayLength()).IsEqualTo(2);
        var equals = await Query(new(options) { ["filter"] = "Quantity == 10.25" });
        await Assert.That(equals.GetArrayLength()).IsEqualTo(1);
        await Assert.That(equals[0].GetRawText()).Contains("NORTH-REVIEWER");
        var smaller = await Query(new(options) { ["filter"] = "Quantity < 10.25" });
        await Assert.That(smaller.GetArrayLength()).IsEqualTo(0);
        var atMost = await Query(new(options) { ["filter"] = "Quantity <= 10.25" });
        await Assert.That(atMost.GetArrayLength()).IsEqualTo(1);
        await Assert.That(atMost[0].GetRawText()).Contains("NORTH-REVIEWER");

        var linked = await Query(new(options) { ["filter"] = "Quantity == 10.25", ["traverseLink"] = "Orders" });
        await Assert.That(linked.GetArrayLength()).IsEqualTo(1);
        await Assert.That(linked[0].GetRawText()).Contains("ORDER-ALLOWED");

        string[] allVisible =
        [
            "Quantity <= 79228162514264337593543950335",
            "Quantity >= -79228162514264337593543950335",
            "Quantity > 0.0000000000000000000000000001",
            "Quantity > -0.00000000000000000000000000000000000",
        ];
        foreach (string filter in allVisible)
        {
            var exact = await Query(new(options) { ["filter"] = filter });
            await Assert.That(exact.GetArrayLength()).IsEqualTo(2);
        }

        var padded = await Query(new(options) { ["filter"] = "Quantity == +00010.250000000000000000000000000000000000000" });
        await Assert.That(padded.GetArrayLength()).IsEqualTo(1);
        await Assert.That(padded[0].GetRawText()).Contains("NORTH-REVIEWER");

        string[] invalidFilters =
        [
            "Quantity > 10,25",
            "Quantity > 1e1",
            "Quantity > 0.00000000000000000000000000001",
            "Quantity > 79228162514264337593543950336",
            "Quantity == 10.25000000000000000000000000001",
            "Symbol > 0",
            "Quantity =",
        ];
        foreach (string invalid in invalidFilters)
        {
            await Assert.ThrowsAsync<McpProtocolException>(() =>
                client.CallToolAsync("ontology_query", new Dictionary<string, object?>(options) { ["filter"] = invalid }).AsTask());
        }

        async Task<JsonElement> Query(Dictionary<string, object?> query) =>
            (await client.CallToolAsync("ontology_query", query)).StructuredContent!.Value.GetProperty("items");
    }

    private static async Task VerifyScopedCompoundFiltersAsync(McpClient client, Dictionary<string, object?> args)
    {
        var query = new Dictionary<string, object?>(args)
        {
            ["filter"] = "Symbol == 'NORTH-BLOCKED-MUTATION' || Symbol == 'NORTH-REVIEWER' && Quantity > 13 || Quantity >= 100",
        };
        var visible = await Query(query);
        await Assert.That(visible.GetArrayLength()).IsEqualTo(1);
        await Assert.That(visible[0].GetProperty("symbol").GetString()).IsEqualTo("NORTH-BLOCKED-MUTATION");

        var ranked = await Query(new(query) { ["semanticQuery"] = "NORTH", ["topK"] = 1 });
        await Assert.That(ranked.GetArrayLength()).IsEqualTo(1);
        await Assert.That(ranked[0].GetProperty("symbol").GetString()).IsEqualTo("NORTH-BLOCKED-MUTATION");

        var grouped = new Dictionary<string, object?>(query)
        {
            ["filter"] = "((Symbol == 'NORTH-REVIEWER' || Quantity >= 100) && Quantity > 11) || Symbol != 'NORTH-REVIEWER' && Quantity < 13",
        };
        var compound = await Query(grouped);
        await Assert.That(compound.GetArrayLength()).IsEqualTo(1);
        await Assert.That(compound[0].GetProperty("symbol").GetString()).IsEqualTo("NORTH-BLOCKED-MUTATION");
        var focused = await Query(new(grouped) { ["semanticQuery"] = "NORTH", ["topK"] = 1 });
        await Assert.That(focused.GetArrayLength()).IsEqualTo(1);
        await Assert.That(focused[0].GetProperty("symbol").GetString()).IsEqualTo("NORTH-BLOCKED-MUTATION");

        var quoted = await Query(new(query)
        {
            ["objectType"] = "PageDocument",
            ["filter"] = "Category == '(compound && literal) || value != x' || Category == 'unused'",
        });
        await Assert.That(quoted.GetArrayLength()).IsEqualTo(1);
        await Assert.That(quoted[0].GetProperty("id").GetString()).IsEqualTo("page-!other-filter");

        var optional = await Query(new(query) { ["objectType"] = "PageDocument", ["filter"] = "Category != 'primary'" });
        await Assert.That(optional.EnumerateArray().Select(item => item.GetProperty("id").GetString()!))
            .IsEquivalentTo(new[] { "page-!other-filter", "page-!null-label", "page-only-hidden-order" });

        string deepest = new string('(', 16) + "Quantity >= 10.25" + new string(')', 16);
        await Assert.That((await Query(new(query) { ["filter"] = deepest })).GetArrayLength()).IsEqualTo(2);

        string[] invalidFilters =
        [
            "(" + deepest + ")",
            "()",
            "!(Quantity < 100)",
            "Quantity > 10.25 & Quantity < 100",
            "Quantity > 10.25 &&& Quantity < 100",
            "Quantity > 10.25 ||",
            "Quantity > 10.25 || (Quantity < 100",
            "(Quantity < 100))",
            "(Quantity < 100)(Quantity > 0)",
            "Quantity != 10.25",
            "Quantity > 10.25 || (Owner == 'reviewer')",
        ];
        foreach (var filter in invalidFilters)
        {
            await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(query) { ["filter"] = filter }));
        }

        await Assert.ThrowsAsync<McpProtocolException>(() => Query(new(query)
        {
            ["filter"] = "Id == 'P-1' || Id == 'P-4'",
            ["traverseLink"] = "Orders",
            ["include"] = "LinkedObjects",
        }));

        async Task<JsonElement> Query(Dictionary<string, object?> request) =>
            (await client.CallToolAsync("ontology_query", request)).StructuredContent!.Value.GetProperty("items");
    }

    [Test]
    public async Task ScopedCatalog_DoesNotFallBackToRawServices()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var services = new ServiceCollection();
        services.AddSingleton<IObjectSetProvider>(new InMemoryObjectSetProvider(graph));
        services.AddSingleton<IActionDispatcher, RecordingDispatcher>();
        services.AddSingleton<IScopedOntologyToolAuthorizer, LiveGrants>();
        services.AddMcpServer()
            .AddScopedOntologyTools(graph,
                new Dictionary<string, string> { ["ontology_query"] = "read", ["ontology_action"] = "act" },
                static (provider, _, _) => provider)
            .WithMessageFilters(filters => filters.AddIncomingFilter(next => (request, token) =>
            {
                request.User = Principal("north", "read", "act");
                return next(request, token);
            }));

        var (client, disposables, _) = await ConnectAsync(services);
        try
        {
            await Assert.That(await client.ListToolsAsync()).IsEmpty();
            await Assert.ThrowsAsync<McpProtocolException>(() =>
                client.CallToolAsync("ontology_query", new Dictionary<string, object?> { ["objectType"] = "TestPosition" }).AsTask());
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_action", ActionArgs("P-1")).AsTask());
        }
        finally
        {
            foreach (var disposable in disposables)
            {
                await disposable.DisposeAsync();
            }
        }
    }

    private static Dictionary<string, object?> ActionArgs(string? objectId = null) => new()
    {
        ["objectType"] = "TestPosition",
        ["objectId"] = objectId,
        ["action"] = "execute_trade",
        ["request"] = new TestTradeExecutionRequest { Symbol = "fixture", Quantity = 1 },
    };

    [Test]
    public async Task ScopedCatalog_RejectsAdditionalSdkTools()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var services = new ServiceCollection();
        services.AddMcpServer()
            .AddScopedOntologyTools(graph, new Dictionary<string, string>(), static (provider, _, _) => provider)
            .AddOntologyTools(graph);
        await using var provider = services.BuildServiceProvider();

        Assert.Throws<OptionsValidationException>(
            () => _ = provider.GetRequiredService<IOptions<McpServerOptions>>().Value);
    }

    private static ClaimsPrincipal Principal(string tenant, params string[] grants) => ScopedPrincipal(tenant, "reviewer", grants);

    private static ClaimsPrincipal ScopedPrincipal(string tenant, string actor, params string[] grants) => new(new ClaimsIdentity(
        new[]
        {
            new Claim(ActionPrincipalClaimTypes.Tenant, tenant),
            new Claim(ActionPrincipalClaimTypes.PrincipalType, "User"),
            new Claim(ClaimTypes.NameIdentifier, actor),
        }.Concat(grants.Select(grant => new Claim(ActionPrincipalClaimTypes.Authority, grant))),
        authenticationType: "test-transport"));

    private sealed class LiveGrants : IScopedOntologyToolAuthorizer
    {
        internal string? Revoked { get; set; }

        public ValueTask<bool> HasGrantAsync(KnowledgeScope scope, string grant, CancellationToken cancellationToken) =>
            ValueTask.FromResult(grant != this.Revoked);
    }

    private sealed class RowVisibility : IKnowledgeAccessPolicy
    {
        internal bool DenyPositions { get; set; }

        internal bool DenyOrders { get; set; }

        internal bool DenyDocuments { get; set; }

        internal bool DenyRelayRows { get; set; }

        internal bool DenyPositionOrderEdges { get; set; }

        public Expression<Func<T, bool>>? ReadFilter<T>(KnowledgeScope scope, ActionSubject subject) where T : class
        {
            var tenant = scope.TenantId;
            var owner = scope.Actor.PrincipalId;
            if (typeof(T) == typeof(TestPosition))
            {
                Expression<Func<TestPosition, bool>> filter = row => row.Tenant == tenant && row.Owner == owner;
                return this.DenyPositions ? null : (Expression<Func<T, bool>>)(object)filter;
            }

            if (typeof(T) == typeof(TestOrder))
            {
                Expression<Func<TestOrder, bool>> filter = row => row.Tenant == tenant && row.Owner == owner;
                return this.DenyOrders ? null : (Expression<Func<T, bool>>)(object)filter;
            }

            if (typeof(T) == typeof(TestPositionOrder))
            {
                Expression<Func<TestPositionOrder, bool>> filter = row => row.Tenant == tenant && row.Owner == owner;
                return this.DenyPositionOrderEdges ? null : (Expression<Func<T, bool>>)(object)filter;
            }

            if (typeof(T) == typeof(PageDocument))
            {
                Expression<Func<PageDocument, bool>> filter = row => row.Tenant == tenant && row.Owner == owner;
                return this.DenyDocuments ? null : (Expression<Func<T, bool>>)(object)filter;
            }

            if (typeof(T) == typeof(PageNote))
            {
                Expression<Func<PageNote, bool>> filter = this.DenyRelayRows
                    ? row => row.Tenant == tenant && row.Owner == owner && row.Topic != "relay"
                    : row => row.Tenant == tenant && row.Owner == owner;
                return (Expression<Func<T, bool>>)(object)filter;
            }

            if (!(typeof(T) == typeof(TestPositionPeer)))
            {
                return null;
            }

            Expression<Func<TestPositionPeer, bool>> filter = row => row.Tenant == tenant && row.Owner == owner;
            return (Expression<Func<T, bool>>)(object)filter;
        }
    }

    private sealed class ScopedFixtureDispatcher(IActionDispatcher pipeline) : IScopedOntologyActionDispatcher
    {
        public Task<ActionResult> DispatchAsync(KnowledgeScope scope, string grant, ActionContext context, object request, CancellationToken cancellationToken) =>
            grant == "act" && scope.TenantId == "north" && scope.Actor.PrincipalId == "reviewer" && context.ObjectId == "P-1"
                ? pipeline.DispatchAsync(context, request, cancellationToken)
                : Task.FromResult(new ActionResult(false, Error: "Action target unavailable."));
    }

    private sealed class RecordingDispatcher : IActionDispatcher
    {
        internal List<string> Targets { get; } = [];

        public Task<ActionResult> DispatchAsync(ActionContext context, object request, CancellationToken ct = default)
        {
            this.Targets.Add(context.ObjectId);
            return Task.FromResult(new ActionResult(true, new TestTradeExecutionResult { Success = true, TradeId = context.ObjectId }));
        }
    }
}
