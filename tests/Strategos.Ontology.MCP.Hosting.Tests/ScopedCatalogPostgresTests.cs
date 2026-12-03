using global::Npgsql;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

using Strategos.Ontology.Configuration;
using Strategos.Ontology.Embeddings;
using Strategos.Ontology.Knowledge;
using Strategos.Ontology.Npgsql;
using Strategos.Ontology.ObjectSets;

using TUnit.Core;

namespace Strategos.Ontology.MCP.Hosting.Tests;

public sealed partial class ProviderBoundDispatchTests
{
    [Test]
    [SkipIfNoPostgres]
    public async Task ScopedCatalog_UsesTheSamePolicyOnTheSharedPostgresStore()
    {
        var connection = Environment.GetEnvironmentVariable(SkipIfNoPostgresAttribute.ConnectionVariable)!;
        var schema = $"mcp_scope_{Guid.NewGuid():N}";
        await using var source = NpgsqlDataSource.Create(connection);
        await using var create = source.CreateCommand($"CREATE SCHEMA \"{schema}\";");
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
            await SeedScopedRowsAsync(provider.GetRequiredService<IObjectSetWriter>());
            await VerifyScopedCatalogAsync(provider.GetRequiredService<OntologyGraph>(), store, KnowledgeSearchMode.Hybrid);
        }
        finally
        {
            await using var drop = source.CreateCommand($"DROP SCHEMA \"{schema}\" CASCADE;");
            await drop.ExecuteNonQueryAsync();
        }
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
        public const string ConnectionVariable = "STRATEGOS_PG_TEST_CONN";

        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(ConnectionVariable)));
    }
}
