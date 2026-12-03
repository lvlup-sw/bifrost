using global::Npgsql;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Strategos.Ontology.Configuration;
using Strategos.Ontology.Embeddings;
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
            var services = new ServiceCollection();
            services.AddSingleton<IEmbeddingProvider>(new ScopedKnowledgeFixture.Embedding());
            services.AddSingleton<ILogger<PgVectorObjectSetProvider>>(NullLogger<PgVectorObjectSetProvider>.Instance);
            services.AddOntology(options => options
                .AddDomain<ScopedKnowledgeFixture.DocumentOntology>()
                .UsePgVector(connectionString!));
            services.Configure<PgVectorOptions>(options =>
            {
                options.Schema = schema;
                options.IterativeScan = new() { Mode = IterativeScanMode.StrictOrder };
            });
            services.AddKnowledgeQueries<ScopedKnowledgeFixture.Visibility>();

            await using var host = services.BuildServiceProvider();
            await using var scope = host.CreateAsyncScope();
            var provider = scope.ServiceProvider.GetRequiredService<PgVectorObjectSetProvider>();
            await provider.EnsureAllSchemasAsync();
            await ScopedKnowledgeFixture.SeedAsync(scope.ServiceProvider.GetRequiredService<IObjectSetWriter>());

            var policy = scope.ServiceProvider.GetRequiredService<IKnowledgeAccessPolicy>();
            var query = scope.ServiceProvider.GetRequiredService<KnowledgeQuery>();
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
