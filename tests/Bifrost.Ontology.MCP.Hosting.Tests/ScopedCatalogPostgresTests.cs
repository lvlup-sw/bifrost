using Bifrost.Postgres;
using global::Npgsql;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

using ModelContextProtocol;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;

using Bifrost.Ontology.Configuration;
using Bifrost.Ontology.Embeddings;
using Bifrost.Ontology.Knowledge;
using Bifrost.Ontology.Npgsql;
using Bifrost.Ontology.ObjectSets;
using Bifrost.Tests.Shared;

using TUnit.Core;

namespace Bifrost.Ontology.MCP.Hosting.Tests;

public sealed partial class ProviderBoundDispatchTests
{
    [Test]
    [SkipIfNoPostgres]
    public async Task ScopedCatalog_UsesTheSamePolicyOnTheSharedPostgresStore()
    {
        var connection = Environment.GetEnvironmentVariable(SkipIfNoPostgresAttribute.ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value.");
        var schema = $"mcp_scope_{Guid.NewGuid():N}";
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
        await using var create = source.CreateCommand($"CREATE SCHEMA {PgIdentifier.Quote(schema)};");
        await create.ExecuteNonQueryAsync();
        try
        {
            var services = new ServiceCollection();
            services.AddSingleton<IEmbeddingProvider, FixtureEmbedding>();
            services.AddSingleton<ILogger<PgVectorObjectSetProvider>>(NullLogger<PgVectorObjectSetProvider>.Instance);
            services.AddOntology(options => options.AddDomain<TestTradingDomainOntology>().UsePgVector(connection));
            services.Configure<PgVectorOptions>(options => options.Schema = schema);

            await using var provider = services.BuildServiceProvider();
            var store = provider.GetRequiredService<PgVectorObjectSetProvider>();
            await store.EnsureAllSchemasAsync();
            var rows = provider.GetRequiredService<IObjectSetWriter>();
            await SeedScopedRowsAsync(rows);
            await SeedAssociationsAsync(rows, includeHistoricalSeed: true);
            await using var expire = source.CreateCommand($"""
                UPDATE {PgIdentifier.Quote(schema)}.test_position_order SET valid_from = now() - interval '2 days', valid_to = now() - interval '1 day'
                WHERE data->>'Id' = 'expired-edge';
                """);
            await expire.ExecuteNonQueryAsync();
            var graph = provider.GetRequiredService<OntologyGraph>();
            await VerifyScopedCatalogAsync(graph, store, KnowledgeSearchMode.Hybrid);
            await VerifyScopedRankedLinksAsync(graph, store, rows, KnowledgeSearchMode.Hybrid);
            await VerifySharedCursorCatalogAsync(graph, store);
        }
        finally
        {
            await using var drop = source.CreateCommand($"DROP SCHEMA {PgIdentifier.Quote(schema)} CASCADE;");
            await drop.ExecuteNonQueryAsync();
        }
    }

    private static Dictionary<string, object?> AssociationArgs(string sourceId = "P-1") => new()
    {
        ["objectType"] = "TestPosition", ["objectId"] = sourceId, ["domain"] = "trading", ["linkName"] = "PositionOrderEdges",
    };

    private static async Task SeedAssociationsAsync(IObjectSetWriter rows, bool includeHistoricalSeed = false)
    {
        await AddAsync("P-1", "ORDER-ALLOWED", "visible-a", "north", "reviewer");
        await AddAsync("P-1", "ORDER-WRONG-ROOT", "visible-b", "north", "reviewer");
        await AddAsync("P-1", await AddTargetAsync("TENANT-EDGE"), "hidden-edge-tenant", "south", "reviewer");
        await AddAsync("P-1", await AddTargetAsync("ACTOR-EDGE"), "hidden-edge-actor", "north", "second");
        if (includeHistoricalSeed)
        {
            await AddAsync("P-1", await AddTargetAsync("EXPIRED-EDGE"), "expired-edge", "north", "reviewer");
        }

        await AddAsync("P-1", "ORDER-WRONG-ACTOR", "hidden-target", "north", "reviewer");
        await AddAsync("P-3", "ORDER-ALLOWED", "hidden-source", "north", "reviewer");
        await AddPeerAsync("P-1", "P-4", "visible-first");
        await AddPeerAsync("P-4", "P-1", "visible-final");
        await AddPeerAsync("P-1", "P-2", "hidden-intermediate");
        await AddPeerAsync("P-2", "P-4", "hidden-final");
        await rows.RelateAsync(
            new RelateRequest { SourceDescriptor = "TestPosition", SourceId = "P-4", LinkName = "AlternatePeerEdges", TargetDescriptor = "TestPosition", TargetId = "P-1" },
            "AlternatePositionPeer",
            new AlternatePositionPeer("visible-first", new TestPosition { Id = "P-4" }, new TestPosition { Id = "P-1" }));
        for (var i = 0; i < 101; i++)
        {
            await AddAsync("P-4", await AddTargetAsync($"PAGE-{i}"), $"page-{i}", "north", "reviewer");
        }

        await AddAsync("P-4", "ORDER-WRONG-ACTOR", "hidden-page-target", "north", "reviewer");
        await AddAsync("P-4", await AddTargetAsync("PAGE-HIDDEN-EDGE"), "hidden-page-edge", "south", "reviewer");

        Task AddAsync(string source, string target, string note, string tenant, string actor) =>
            rows.RelateAsync(
                new RelateRequest { SourceDescriptor = "TestPosition", SourceId = source, LinkName = "PositionOrderEdges", TargetDescriptor = "TestOrder", TargetId = target },
                "TestPositionOrder",
                new TestPositionOrder(note, tenant, actor, new TestPosition { Id = source }, new TestOrder { OrderId = target }, note));

        Task AddPeerAsync(string source, string target, string note) =>
            rows.RelateAsync(
                new RelateRequest { SourceDescriptor = "TestPosition", SourceId = source, LinkName = "PeerEdges", TargetDescriptor = "TestPosition", TargetId = target },
                "TestPositionPeer",
                new TestPositionPeer(note, "north", "reviewer", new TestPosition { Id = source }, new TestPosition { Id = target }, note));

        async Task<string> AddTargetAsync(string id)
        {
            await rows.StoreAsync("TestOrder", new TestOrder { OrderId = id, Tenant = "north", Owner = "reviewer" });
            return id;
        }
    }

    private static async Task<Dictionary<string, object?>> VerifyAssociationReadsAsync(McpClient client, RowVisibility visibility)
    {
        var response = await client.CallToolAsync("ontology_traverse", AssociationArgs());
        var endpoints = (response.StructuredContent ?? throw new InvalidOperationException("Expected non-null value.")).GetProperty("endpoints");
        await Assert.That(endpoints.EnumerateArray().Select(row => $"{row.GetProperty("destinationId").GetString()}:{ReadNote(row)}"))
            .IsEquivalentTo(new[] { "ORDER-ALLOWED:visible-a", "ORDER-WRONG-ROOT:visible-b" });

        response = await client.CallToolAsync("ontology_traverse", new Dictionary<string, object?>(AssociationArgs())
            { ["edgeFilter"] = new Dictionary<string, string> { ["Note"] = "visible-b" } });
        await Assert.That(TestValue.Required(response.StructuredContent).GetProperty("endpoints").EnumerateArray().Select(ReadNote))
            .IsEquivalentTo(new[] { "visible-b" });

        response = await client.CallToolAsync("ontology_traverse", AssociationArgs("P-3"));
        await Assert.That(TestValue.Required(response.StructuredContent).GetProperty("endpoints").GetArrayLength()).IsEqualTo(0);

        response = await client.CallToolAsync("ontology_traverse", new Dictionary<string, object?>(AssociationArgs())
            { ["linkName"] = "Orders" });
        await Assert.That(response.IsError).IsTrue();

        foreach (var (depth, note) in new[] { (2, "visible-final"), (3, "visible-first") })
        {
            response = await client.CallToolAsync("ontology_traverse", new Dictionary<string, object?>(AssociationArgs())
                { ["linkName"] = "PeerEdges", ["depth"] = depth });
            await Assert.That(TestValue.Required(response.StructuredContent).GetProperty("endpoints").EnumerateArray().Select(ReadNote))
                .IsEquivalentTo(new[] { note });
        }

        response = await client.CallToolAsync("ontology_traverse", new Dictionary<string, object?>(AssociationArgs("ORDER-ALLOWED"))
            { ["objectType"] = "TestOrder", ["direction"] = "ToSource", ["edgeFilter"] = new Dictionary<string, string> { ["Note"] = "visible-a" } });
        await Assert.That(TestValue.Required(response.StructuredContent).GetProperty("endpoints")[0].GetProperty("destinationId").GetString()).IsEqualTo("P-1");

        response = await client.CallToolAsync("ontology_traverse", AssociationArgs("P-4"));
        var firstPage = TestValue.Required(response.StructuredContent);
        await Assert.That(firstPage.GetProperty("endpoints").GetArrayLength()).IsEqualTo(100);
        var cursor = firstPage.GetProperty("nextCursor").GetString()!;
        await Assert.That(response.Content.OfType<ResourceLinkBlock>().Single().Uri)
            .EndsWith(cursor);
        var continuation = new Dictionary<string, object?>(AssociationArgs("P-4")) { ["cursor"] = cursor };
        response = await client.CallToolAsync("ontology_traverse", continuation);
        var secondPage = TestValue.Required(response.StructuredContent).GetProperty("endpoints");
        await Assert.That(secondPage.GetArrayLength()).IsEqualTo(1);
        await Assert.That(response.StructuredContent.Value.TryGetProperty("nextCursor", out _)).IsFalse();
        var allNotes = firstPage.GetProperty("endpoints").EnumerateArray().Concat(secondPage.EnumerateArray()).Select(ReadNote);
        await Assert.That(allNotes).IsEquivalentTo(Enumerable.Range(0, 101).Select(index => $"page-{index}"));

        foreach (var change in new Dictionary<string, object?>
        {
            ["objectId"] = "P-1",
            ["objectType"] = "TestOrder",
            ["domain"] = null,
            ["linkName"] = "PeerEdges",
            ["direction"] = "ToSource",
            ["depth"] = 2,
            ["edgeFilter"] = new Dictionary<string, string> { ["Note"] = "page-0" },
        })
        {
            await RejectAsync(new(continuation) { [change.Key] = change.Value });
        }

        visibility.DenyPositions = true;
        await RejectAsync(continuation);
        visibility.DenyPositions = false;
        visibility.DenyPositionOrderEdges = true;
        await RejectAsync(continuation);
        visibility.DenyPositionOrderEdges = false;
        visibility.DenyOrders = true;
        await RejectAsync(continuation);
        visibility.DenyOrders = false;
        await Assert.That(TestValue.Required((await client.CallToolAsync("ontology_traverse", continuation)).StructuredContent)
            .GetProperty("endpoints").GetArrayLength()).IsEqualTo(1);
        return continuation;

        async Task RejectAsync(Dictionary<string, object?> args) =>
            await Assert.ThrowsAsync<McpProtocolException>(() => client.CallToolAsync("ontology_traverse", args).AsTask());

        static string ReadNote(System.Text.Json.JsonElement row) => row.GetProperty("edgeAttributes").GetProperty("Note").GetString()!;
    }

    private sealed class FixtureEmbedding : IEmbeddingProvider
    {
        public int Dimensions => 3;

        public Task<float[]> EmbedAsync(string text, CancellationToken ct = default) =>
            Task.FromResult<float[]>([1, 0, 0]);

        public Task<IReadOnlyList<float[]>> EmbedBatchAsync(IReadOnlyList<string> texts, CancellationToken ct = default) =>
            Task.FromResult<IReadOnlyList<float[]>>(texts.Select(_ => new float[] { 1, 0, 0 }).ToArray());
    }

    internal sealed class SkipIfNoPostgresAttribute() : SkipAttribute("Requires the scoped PostgreSQL test database.")
    {
        public const string ConnectionVariable = "BIFROST_PG_TEST_CONN";

        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(ConnectionVariable)));
    }
}
