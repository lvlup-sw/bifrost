using Bifrost.Ontology.ObjectSets;
using Bifrost.Postgres;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Bifrost.Ontology.Npgsql.Tests.Integration;

public sealed class StreamingObjectSetNpgsqlTests
{
    [Test]
    [SkipIfNoPostgres]
    public async Task StreamAsyncReadsJsonAcrossBuffersAndResumesAtTheNextRow()
    {
        var connectionString = Environment.GetEnvironmentVariable(SkipIfNoPostgresAttribute.ConnectionEnvVar)
            ?? throw new InvalidOperationException("The streaming test needs a PostgreSQL connection.");
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
        var schema = $"stream_{Guid.NewGuid():N}";
        var quoted = PgIdentifier.Quote(schema);
        await using var create = source.CreateCommand($"""
            CREATE SCHEMA {quoted};
            CREATE TABLE {quoted}.documents AS
                SELECT 1 AS id, jsonb_build_object('Content', repeat('x', 65536)) AS data
                UNION ALL SELECT 2, jsonb_build_object('Content', 'last');
            """);
        await create.ExecuteNonQueryAsync();

        try
        {
            var provider = new PgVectorObjectSetProvider(
                source, Substitute.For<IEmbeddingProvider>(), Options.Create(new PgVectorOptions { Schema = schema }),
                NullLogger<PgVectorObjectSetProvider>.Instance);
            var root = new RootExpression(typeof(DocumentChunk), "documents");
            var rows = await provider.StreamAsync<DocumentChunk>(root).ToListAsync();

            await Assert.That(rows.Count).IsEqualTo(2);
            await Assert.That(rows[0].Content).IsEqualTo(new string('x', 65536));
            await Assert.That(rows[1].Content).IsEqualTo("last");
            await Assert.That(async () => await provider.StreamAsync<DocumentChunk>(root, new CancellationToken(canceled: true))
                .ToListAsync()).Throws<OperationCanceledException>();
        }
        finally
        {
            await using var drop = source.CreateCommand($"DROP SCHEMA {quoted} CASCADE;");
            await drop.ExecuteNonQueryAsync();
        }
    }
}
