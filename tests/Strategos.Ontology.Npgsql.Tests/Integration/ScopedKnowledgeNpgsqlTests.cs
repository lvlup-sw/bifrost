using global::Npgsql;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Strategos.Ontology.Knowledge;
using Strategos.Ontology.ObjectSets;
using Strategos.Ontology.Tests.Knowledge;

namespace Strategos.Ontology.Npgsql.Tests.Integration;

public sealed class ScopedKnowledgeNpgsqlTests
{
    [Test]
    [SkipIfNoPostgres]
    public async Task RankingAndTraversalApplyTenantAndActorScopeBeforeTopK()
    {
        var connectionString = Environment.GetEnvironmentVariable(SkipIfNoPostgresAttribute.ConnectionEnvVar);
        var schema = $"knowledge_{Guid.NewGuid():N}";
        await using var bootstrap = NpgsqlDataSource.Create(connectionString!);
        await using var create = bootstrap.CreateCommand($"CREATE SCHEMA \"{schema}\";");
        await create.ExecuteNonQueryAsync();
        try
        {
            var dataSourceBuilder = new NpgsqlDataSourceBuilder(connectionString);
            dataSourceBuilder.UseVector();
            await using var source = dataSourceBuilder.Build();
            var graph = ScopedKnowledgeFixture.Graph();
            var provider = new PgVectorObjectSetProvider(
                source,
                new ScopedKnowledgeFixture.Embedding(),
                Options.Create(new PgVectorOptions { Schema = schema, IterativeScan = new() { Mode = IterativeScanMode.StrictOrder } }),
                NullLogger<PgVectorObjectSetProvider>.Instance,
                graph);
            await provider.EnsureAllSchemasAsync();
            await ScopedKnowledgeFixture.SeedAsync(provider);

            var policy = new ScopedKnowledgeFixture.Visibility();
            var query = new KnowledgeQuery(graph, provider, policy);
            await ScopedKnowledgeFixture.VerifyAsync(query);

            // Regression for the existing optional ANN path: an out-of-scope nearest
            // neighbor must not consume the only slot in the scoped result.
            var root = new RootExpression(typeof(ScopedKnowledgeFixture.Document), ScopedKnowledgeFixture.Subject.ObjectTypeName);
            var filter = policy.ReadFilter<ScopedKnowledgeFixture.Document>(
                ScopedKnowledgeFixture.GrantedScope(), ScopedKnowledgeFixture.Subject)!;
            var vector = await provider.ExecuteSimilarityAsync<ScopedKnowledgeFixture.Document>(
                new SimilarityExpression(new FilterExpression(root, filter), "alpha", topK: 1, minRelevance: 0.7));
            await Assert.That(vector.Items.Select(item => item.Id)).IsEquivalentTo(new[] { "allowed" });
        }
        finally
        {
            await using var drop = bootstrap.CreateCommand($"DROP SCHEMA \"{schema}\" CASCADE;");
            await drop.ExecuteNonQueryAsync();
        }
    }
}
