using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

using Npgsql;

using Strategos.Ontology;
using Strategos.Ontology.Builder;
using Strategos.Ontology.Events;
using Strategos.Ontology.MCP;
using Strategos.Ontology.Npgsql;
using Strategos.Ontology.Npgsql.Internal;
using Strategos.Ontology.ObjectSets;

namespace Strategos.Ontology.Npgsql.Tests.Integration;

/// <summary>
/// Drives <see cref="OntologyQueryTool"/> and <see cref="PgVectorObjectSetProvider"/>
/// against Postgres. One structural call with no filter and no semantic query must
/// not read and return every stored JSON document. Execute and stream share
/// <c>LowerSelect</c>.
/// </summary>
public sealed class UnboundedOntologyQueryExecutionTests
{
    private const int MaximumPageSize = 100;

    private const int StoredRows = MaximumPageSize + 1;

    [Test]
    [SkipIfNoPostgres]
    public async Task StructuralQuery_AgainstPgVector_DoesNotReturnEveryStoredDocument()
    {
        var connectionString = Environment.GetEnvironmentVariable(SkipIfNoPostgresAttribute.ConnectionEnvVar)!;
        var graph = new OntologyGraphBuilder().AddDomain<RecordsDomain>().Build();
        await using var dataSource = NpgsqlDataSource.Create(connectionString);
        var schema = "unbounded_" + Guid.NewGuid().ToString("N");
        var root = new RootExpression(typeof(StoredRecord), nameof(StoredRecord));
        var table = PgVectorObjectSetProvider.ResolveTableName(root);

        await CreateTableAsync(dataSource, schema, table);
        try
        {
            await InsertRecordsAsync(dataSource, schema, table);

            var provider = new PgVectorObjectSetProvider(
                dataSource,
                Substitute.For<IEmbeddingProvider>(),
                Options.Create(new PgVectorOptions { Schema = schema }),
                NullLogger<PgVectorObjectSetProvider>.Instance,
                graph);

            var typed = await provider.ExecuteAsync<StoredRecord>(root);

            var streamed = new List<StoredRecord>();
            await foreach (var record in provider.StreamAsync<StoredRecord>(root))
            {
                streamed.Add(record);
            }

            var tool = new OntologyQueryTool(
                graph,
                provider,
                Substitute.For<IEventStreamProvider>(),
                NullLogger<OntologyQueryTool>.Instance);
            var query = (QueryResult)await tool.QueryAsync(
                objectType: nameof(StoredRecord),
                domain: "records");

            var sample = query.Items.Count == 0
                ? string.Empty
                : System.Text.Json.JsonSerializer.Serialize(query.Items[0]);
            var observed =
                $"execute={typed.Items.Count};stream={streamed.Count};query={query.Items.Count};sample={sample}";
            var bounded = typed.Items.Count <= MaximumPageSize
                && typed.Items.Count < StoredRows
                && streamed.Count <= MaximumPageSize
                && streamed.Count < StoredRows
                && query.Items.Count <= MaximumPageSize
                && query.Items.Count < StoredRows;
            await Assert.That(bounded ? "bounded" : observed).IsEqualTo("bounded");
        }
        finally
        {
            await DropSchemaAsync(dataSource, schema);
        }
    }

    private static async Task CreateTableAsync(NpgsqlDataSource dataSource, string schema, string table)
    {
        await using var command = dataSource.CreateCommand(
            $"""
            CREATE SCHEMA "{schema}";
            CREATE TABLE "{schema}"."{table}" (
                id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
                data jsonb NOT NULL
            );
            """);
        await command.ExecuteNonQueryAsync();
    }

    private static async Task InsertRecordsAsync(NpgsqlDataSource dataSource, string schema, string table)
    {
        await using var command = dataSource.CreateCommand(
            $"""INSERT INTO "{schema}"."{table}" (data) VALUES (@data::jsonb);""");
        var parameter = command.Parameters.Add("data", NpgsqlTypes.NpgsqlDbType.Jsonb);
        for (var i = 0; i < StoredRows; i++)
        {
            parameter.Value = "{\"Id\":\"" + $"rec-{i:000}" + "\",\"Body\":\"" + BodyFor(i) + "\"}";
            await command.ExecuteNonQueryAsync();
        }
    }

    private static async Task DropSchemaAsync(NpgsqlDataSource dataSource, string schema)
    {
        await using var command = dataSource.CreateCommand($"""DROP SCHEMA IF EXISTS "{schema}" CASCADE;""");
        await command.ExecuteNonQueryAsync();
    }

    private static string BodyFor(int index) => $"private-record-{index:000}";

    private sealed class RecordsDomain : DomainOntology
    {
        public override string DomainName => "records";

        protected override void Define(IOntologyBuilder builder)
        {
            builder.Object<StoredRecord>(obj =>
            {
                obj.Key(record => record.Id);
                obj.Property(record => record.Body);
            });
        }
    }

    private sealed class StoredRecord
    {
        public string Id { get; set; } = "";

        public string Body { get; set; } = "";
    }
}
