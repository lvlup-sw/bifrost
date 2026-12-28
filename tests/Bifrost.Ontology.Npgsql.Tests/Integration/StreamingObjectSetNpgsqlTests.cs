using System.Linq.Expressions;
using System.Text.Json;
using Bifrost.Ontology.ObjectSets;
using Bifrost.Postgres;
using global::Npgsql;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Bifrost.Ontology.Npgsql.Tests.Integration;

public sealed class StreamingObjectSetNpgsqlTests
{
    // Keep the temporary table local to one physical session.
    [Test]
    [SkipIfNoPostgres]
    public async Task DateFilterMatchesUnzonedJsonInTheSessionTimeZone()
    {
        var connectionString = Environment.GetEnvironmentVariable(SkipIfNoPostgresAttribute.ConnectionEnvVar)
            ?? throw new InvalidOperationException("The date filter test needs a PostgreSQL connection.");
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(connectionString)
        {
            Timezone = "America/New_York",
            Pooling = true,
            MinPoolSize = 0,
            MaxPoolSize = 1,
            NoResetOnClose = true,
        });
        var noon = new DateTime(2025, 1, 1, 12, 0, 0, DateTimeKind.Unspecified);
        var document = new DatedDocument(noon);
        await using var create = source.CreateCommand("CREATE TEMP TABLE documents AS SELECT 1 AS id, $1 AS data");
        PgParamBuilder.For(create.Parameters).Jsonb(JsonSerializer.Serialize(document));
        await create.ExecuteNonQueryAsync();

        var provider = new PgVectorObjectSetProvider(
            source, Substitute.For<IEmbeddingProvider>(), Options.Create(new PgVectorOptions { Schema = "pg_temp" }),
            NullLogger<PgVectorObjectSetProvider>.Instance);
        var root = new RootExpression(typeof(DatedDocument), "documents");
        Expression<Func<DatedDocument, bool>> predicate = row => row.Created == noon;
        var rows = await provider.StreamAsync<DatedDocument>(new FilterExpression(root, predicate)).ToListAsync();

        await Assert.That(rows.Count).IsEqualTo(1);
        await Assert.That(rows[0]).IsEqualTo(document);
    }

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

    internal sealed record DatedDocument(DateTime Created);
}
