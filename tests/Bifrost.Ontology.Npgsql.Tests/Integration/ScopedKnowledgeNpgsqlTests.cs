using Bifrost.Postgres;
using global::Npgsql;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Bifrost.Ontology.Configuration;
using Bifrost.Ontology.Embeddings;
using Bifrost.Ontology.Knowledge;
using Bifrost.Ontology.Npgsql.Internal;
using Bifrost.Ontology.ObjectSets;
using Bifrost.Ontology.Tests.Knowledge;

namespace Bifrost.Ontology.Npgsql.Tests.Integration;

public sealed class ScopedKnowledgeNpgsqlTests
{
    // Regression for the existing optional ANN path: an out-of-scope nearest
    // neighbor must not consume the only slot in the scoped result.
    [Test]
    [SkipIfNoPostgres]
    public async Task RankingAndTraversalApplyTenantAndActorScopeBeforeTopK()
    {
        var connectionString = Environment.GetEnvironmentVariable(SkipIfNoPostgresAttribute.ConnectionEnvVar);
        var schema = $"knowledge_{Guid.NewGuid():N}";
        await using var bootstrap = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString!);
        await using var create = bootstrap.CreateCommand($"CREATE SCHEMA {Bifrost.Postgres.PgIdentifier.Quote(schema)};");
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

            var root = new RootExpression(typeof(ScopedKnowledgeFixture.Document), ScopedKnowledgeFixture.Subject.ObjectTypeName);
            var filter = policy.ReadFilter<ScopedKnowledgeFixture.Document>(
                ScopedKnowledgeFixture.GrantedScope(), ScopedKnowledgeFixture.Subject)!;
            var vector = await provider.ExecuteSimilarityAsync<ScopedKnowledgeFixture.Document>(
                new SimilarityExpression(new FilterExpression(root, filter), "alpha", topK: 1, minRelevance: 0.7));
            await Assert.That(vector.Items.Select(item => item.Id)).IsEquivalentTo(new[] { "allowed" });

            await ScopedKnowledgeFixture.SeedRankingTiesAsync(scope.ServiceProvider.GetRequiredService<IObjectSetWriter>());
            var table = Bifrost.Postgres.PgIdentifier.Quote(SqlGenerator.ObjectTableName(ScopedKnowledgeFixture.Subject.ObjectTypeName));
            await using var orderStorageIds = bootstrap.CreateCommand($"""
                UPDATE {Bifrost.Postgres.PgIdentifier.Quote(schema)}.{table}
                   SET id = CASE data ->> 'Id'
                       WHEN 'tie-z' THEN '00000000-0000-4000-8000-000000000001'::uuid
                       WHEN 'tie-a' THEN '00000000-0000-4000-8000-000000000002'::uuid
                   END
                 WHERE data ->> 'Id' IN ('tie-a', 'tie-z')
                """);
            await Assert.That(await orderStorageIds.ExecuteNonQueryAsync()).IsEqualTo(2);
            await ScopedKnowledgeFixture.VerifyRankingTiesAsync(query);
            await ScopedKnowledgeFixture.VerifyLexicalTermsAsync(scope.ServiceProvider.GetRequiredService<IObjectSetWriter>(), query);
            await ScopedKnowledgeFixture.VerifyLinkedRankingAsync(scope.ServiceProvider.GetRequiredService<IObjectSetWriter>(), query);
        }
        finally
        {
            await using var drop = bootstrap.CreateCommand($"DROP SCHEMA {Bifrost.Postgres.PgIdentifier.Quote(schema)} CASCADE;");
            await drop.ExecuteNonQueryAsync();
        }
    }
}
