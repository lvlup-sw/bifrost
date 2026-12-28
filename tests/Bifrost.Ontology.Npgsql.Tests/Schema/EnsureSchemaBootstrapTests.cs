using System.Linq.Expressions;
using Bifrost.Postgres;
using global::Npgsql;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Bifrost.Ontology;
using Bifrost.Ontology.Builder;
using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.Npgsql.Internal;
using Bifrost.Ontology.Npgsql.Schema;
using Bifrost.Ontology.Npgsql.Tests.Integration;
using Bifrost.Ontology.ObjectSets;

namespace Bifrost.Ontology.Npgsql.Tests.Schema;

/// <summary>
/// G-7 / CL-7 (#132): the BATCH/SAFE schema-bootstrap API that removes the
/// multi-registration startup footgun. Before this, a host wanting to stand up a
/// multi-registered carrier type's tables had to hand-roll a loop over
/// <see cref="Query.IOntologyQuery.GetObjectTypeNames{T}"/> and call the
/// single-descriptor <c>EnsureSchema</c> once per name, because
/// <see cref="PgVectorObjectSetProvider.EnsureSchemaAsync{T}(string?, CancellationToken)"/>
/// with a null name THROWS for a multi-registered type. The two new entry points
/// — <see cref="IObjectSetProvider.EnsureSchemaAsync{T}(CancellationToken)"/> (ensure
/// ALL descriptors for T) and
/// <see cref="IObjectSetProvider.EnsureAllSchemasAsync(CancellationToken)"/> (ensure
/// every object descriptor in the graph) — bootstrap the layout in one call.
/// </summary>
/// <remarks>
/// These are DB-GATED via <see cref="SkipIfNoPostgresAttribute"/>: there is no
/// Postgres in the default dev/CI lane, so they SKIP (not fail) unless
/// BIFROST_PG_TEST_CONN names a reachable database. INV-2: raw Npgsql/pgvector
/// only (no Marten/Wolverine). INV-8: descriptors are resolved by name, never
/// <c>typeof</c>.
/// </remarks>
public class EnsureSchemaBootstrapTests
{
    // ----- Task 7.1 -------------------------------------------------------
    // SAFE EnsureSchemaAsync<T>(ct): a multi-registered type ensures BOTH
    // descriptor tables, instead of throwing on the ambiguous default overload.
    // ----------------------------------------------------------------------

    // Doc is registered under TWO descriptors: "a" and "b". The pre-#132
    // EnsureSchemaAsync<Doc>(null) throws "has multiple registrations"; the
    // new safe overload ensures both.
    [Test]
    [SkipIfNoPostgres]
    public async Task EnsureSchemaAsync_MultiRegisteredType_EnsuresAllDescriptorTables()
    {
        var conn = RequireConn();

        var graph = new OntologyGraphBuilder()
            .AddDomain<DocMultiRegistrationOntology>()
            .Build();

        await using var harness = await BootstrapHarness.CreateAsync(conn, graph);

        await harness.Provider.EnsureSchemaAsync<Doc>(CancellationToken.None);

        await Assert.That(await harness.TableExistsAsync("a")).IsTrue();
        await Assert.That(await harness.TableExistsAsync("b")).IsTrue();
    }

    // ----- Task 7.2 -------------------------------------------------------
    // Graph-wide EnsureAllSchemasAsync(ct): every object descriptor in the graph
    // gets a vertex table after ONE call.
    // ----------------------------------------------------------------------

    // A graph with three distinct object descriptors across two CLR types.
    [Test]
    [SkipIfNoPostgres]
    public async Task EnsureAllSchemasAsync_Graph_CreatesTableForEveryObjectDescriptor()
    {
        var conn = RequireConn();

        var graph = new OntologyGraphBuilder()
            .AddDomain<DocMultiRegistrationOntology>()
            .AddDomain<NoteOntology>()
            .Build();

        await using var harness = await BootstrapHarness.CreateAsync(conn, graph);

        await harness.Provider.EnsureAllSchemasAsync(CancellationToken.None);

        await Assert.That(await harness.TableExistsAsync("a")).IsTrue();
        await Assert.That(await harness.TableExistsAsync("b")).IsTrue();
        await Assert.That(await harness.TableExistsAsync("note")).IsTrue();
    }

    // ----- Task 7.3 -------------------------------------------------------
    // Validation corpus: the reported basileus scenario — a shared content carrier
    // registered under two collection partitions — bootstraps cleanly under BOTH
    // new entry points.
    // ----------------------------------------------------------------------

    // SemanticDocument is the shared content carrier; it is registered under
    // two collection partitions (trading_documents / knowledge_documents),
    // exactly the shape that tripped the multi-registration footgun.
    //
    // (1) Graph-wide entry point bootstraps every partition in one call.
    //
    // (2) Safe per-type entry point ensures BOTH partitions for the carrier,
    //     no throw on the multi-registration.
    [Test]
    [SkipIfNoPostgres]
    public async Task EnsureAllSchemasAsync_BasileusMultiRegistrationScenario_BootstrapsCleanly()
    {
        var conn = RequireConn();

        var graph = new OntologyGraphBuilder()
            .AddDomain<BasileusDocumentOntology>()
            .Build();

        await using (var harness = await BootstrapHarness.CreateAsync(conn, graph))
        {
            await harness.Provider.EnsureAllSchemasAsync(CancellationToken.None);

            await Assert.That(await harness.TableExistsAsync("trading_documents")).IsTrue();
            await Assert.That(await harness.TableExistsAsync("knowledge_documents")).IsTrue();
        }

        await using (var harness = await BootstrapHarness.CreateAsync(conn, graph))
        {
            await harness.Provider.EnsureSchemaAsync<SemanticDocument>(
                CancellationToken.None);

            await Assert.That(await harness.TableExistsAsync("trading_documents")).IsTrue();
            await Assert.That(await harness.TableExistsAsync("knowledge_documents")).IsTrue();
        }
    }

    [Test]
    public async Task BuildGraphSchemaDdl_UsesReadAndWriteTablesForDeclaredLinks()
    {
        var graph = BuildEdgeGraph();
        var options = new PgVectorOptions { Schema = "bootstrap" };
        var association = graph.ObjectTypes.Single(descriptor => descriptor.Kind == ObjectKind.Association);
        var plain = PgVectorObjectSetProvider.ResolveRelateJunction(graph, "Doc", "Notes", "Note");
        var polymorphic = PgVectorObjectSetProvider.ResolveRelateJunction(graph, "Doc", "References", "ImportedNote");

        var statements = PgVectorObjectSetProvider.BuildGraphSchemaDdl(graph, options, dimensions: 3);

        await Assert.That(statements.Count).IsEqualTo(6);
        await Assert.That(statements[2]).Contains("CREATE TABLE IF NOT EXISTS \"bootstrap\".\"imported_note\"");
        await Assert.That(statements[3]).IsEqualTo(SqlGenerator.BuildAssociationObjectTableDdl(options.Schema, association));
        await Assert.That(statements[4]).IsEqualTo(SqlGenerator.BuildJunctionTableDdlForResolvedTargets(options.Schema, [plain]).Single());
        await Assert.That(statements[5]).IsEqualTo(SqlGenerator.BuildJunctionTableDdlForResolvedTargets(options.Schema, [polymorphic]).Single());
        await Assert.That(statements[5]).Contains("doc_references_imported_note");
    }

    [Test]
    public async Task BuildGraphSchemaDdl_JunctionAndObjectSharePhysicalName_RejectsCollision()
    {
        var graph = BuildEdgeGraph(importedDescriptorName: "DocNotes");
        var options = new PgVectorOptions { Schema = "bootstrap" };

        await Assert.That(() => PgVectorObjectSetProvider.BuildGraphSchemaDdl(graph, options, dimensions: 3))
            .Throws<OntologySchemaIdentifierException>();
    }

    // Two startup callers share the database and must agree on one set of tables.
    [Test]
    [SkipIfNoPostgres]
    public async Task EnsureAllSchemasAsync_FreshGraph_CreatesEdgesUsedByRelateAndTraverse()
    {
        var graph = BuildEdgeGraph();
        await using var harness = await BootstrapHarness.CreateAsync(RequireConn(), graph);
        var provider = harness.Provider;

        await Task.WhenAll(provider.EnsureAllSchemasAsync(), provider.EnsureAllSchemasAsync());

        await provider.StoreAsync("Doc", new Doc { Id = "source" });
        await provider.StoreAsync("Note", new Note { Id = "target" });
        await provider.RelateAsync(new RelateRequest { SourceDescriptor = "Doc", SourceId = "source", LinkName = "Notes", TargetDescriptor = "Note", TargetId = "target" });
        await provider.RelateAsync(
            new RelateRequest { SourceDescriptor = "Doc", SourceId = "source", LinkName = "Notes", TargetDescriptor = "Note", TargetId = "target" },
            "DocNote",
            new BootstrapAssociation("association"));

        await provider.EnsureAllSchemasAsync();

        Expression<Func<Doc, bool>> predicate = doc => doc.Id == "source";
        var source = new FilterExpression(new RootExpression(typeof(Doc), "Doc"), predicate);
        var traversal = new TraverseLinkExpression(source, "Notes", typeof(Note), targetDescriptorName: null);
        var targets = await provider.ExecuteAsync<Note>(traversal);
        await Assert.That(targets.Items.Select(note => note.Id).ToArray()).IsEquivalentTo(["target"]);

        var associations = await provider.ExecuteAsync<BootstrapAssociation>(
            new RootExpression(typeof(BootstrapAssociation), "DocNote"));
        await Assert.That(associations.Items.Select(edge => edge.Id).ToArray()).IsEquivalentTo(["association"]);
        await Assert.That(await harness.TableExistsAsync("doc_references_imported_note")).IsTrue();
    }

    [Test]
    [SkipIfNoPostgres]
    public async Task EnsureAllSchemasAsync_LegacyAssociationTable_RollsBackNewTables()
    {
        var graph = BuildEdgeGraph();
        await using var harness = await BootstrapHarness.CreateAsync(RequireConn(), graph);
        var provider = harness.Provider;
        await provider.EnsureSchemaAsync<BootstrapAssociation>("DocNote");
        await provider.StoreAsync("DocNote", new BootstrapAssociation("legacy"));

        await Assert.That(async () => await provider.EnsureAllSchemasAsync()).Throws<PostgresException>();

        var associations = await provider.ExecuteAsync<BootstrapAssociation>(
            new RootExpression(typeof(BootstrapAssociation), "DocNote"));
        await Assert.That(associations.Items.Select(edge => edge.Id).ToArray()).IsEquivalentTo(["legacy"]);
        await Assert.That(await harness.TableExistsAsync("doc")).IsFalse();
    }

    private static OntologyGraph BuildEdgeGraph(string importedDescriptorName = "ImportedNote")
    {
        var key = new PropertyDescriptor("Id", typeof(string));
        var noteInterface = new InterfaceDescriptor("NoteReference", typeof(object));
        var association = new ObjectTypeDescriptor("DocNote", typeof(BootstrapAssociation), "edges")
        {
            Kind = ObjectKind.Association,
            KeyProperty = key,
            AssociationEndpoints = [new("Document", "Doc"), new("Note", "Note")],
        };
        var doc = new ObjectTypeDescriptor("Doc", typeof(Doc), "edges")
        {
            KeyProperty = key,
            Links =
            [
                new("Notes", string.Empty, LinkCardinality.OneToMany) { TargetSymbolKey = "edge-note" },
                new("References", noteInterface.Name, LinkCardinality.OneToMany),
            ],
        };
        var note = new ObjectTypeDescriptor("Note", typeof(Note), "edges")
        {
            KeyProperty = key,
            SymbolKey = "edge-note",
        };
        var imported = new ObjectTypeDescriptor
        {
            Name = importedDescriptorName,
            DomainName = "edges",
            SymbolKey = "edge-imported-note",
            KeyProperty = key,
            ImplementedInterfaces = [noteInterface],
        };

        ObjectTypeDescriptor[] objects = [association, doc, note, imported];
        return new OntologyGraph(
            domains: [new DomainDescriptor("edges") { ObjectTypes = objects }],
            objectTypes: objects,
            interfaces: [noteInterface],
            crossDomainLinks: [],
            workflowChains: []);
    }

    private sealed record BootstrapAssociation(string Id);

    private static string RequireConn()
    {
        var conn = Environment.GetEnvironmentVariable(SkipIfNoPostgresAttribute.ConnectionEnvVar);
        if (string.IsNullOrWhiteSpace(conn))
        {
            throw new InvalidOperationException(
                $"{SkipIfNoPostgresAttribute.ConnectionEnvVar} is not set; the gated test should "
                + "have been skipped.");
        }

        return conn;
    }

    /// <summary>
    /// A minimal live-DB harness for the schema-bootstrap tests. Mirrors
    /// <c>EdgeFailureModeNpgsqlHarness</c>'s posture: a UNIQUE per-instance schema
    /// (the bootstrap tests run in parallel against a SHARED Postgres, so a shared
    /// schema would race the catalog on concurrent CREATE TABLE), the PRODUCTION
    /// <see cref="PgVectorObjectSetProvider"/> as the unit under test, and a CASCADE
    /// drop of the per-instance schema on dispose so a long-lived shared Postgres
    /// does not accumulate orphaned schemas.
    /// </summary>
    private sealed class BootstrapHarness : IAsyncDisposable
    {
        private readonly NpgsqlDataSource _dataSource;
        private readonly string _schema = $"bootstrap_{Guid.NewGuid():N}";

        private BootstrapHarness(NpgsqlDataSource dataSource, OntologyGraph graph)
        {
            _dataSource = dataSource;
            var embedding = Substitute.For<IEmbeddingProvider>();
            embedding.Dimensions.Returns(3);
            Provider = new PgVectorObjectSetProvider(
                dataSource,
                embedding,
                Options.Create(new PgVectorOptions { Schema = _schema }),
                NullLogger<PgVectorObjectSetProvider>.Instance,
                graph);
        }

        public PgVectorObjectSetProvider Provider { get; }

        public static async Task<BootstrapHarness> CreateAsync(string connectionString, OntologyGraph graph)
        {
            var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
            var harness = new BootstrapHarness(dataSource, graph);
            try
            {
                await harness.ExecuteAsync($"CREATE SCHEMA IF NOT EXISTS \"{harness._schema}\";");
            }
            catch
            {
                await dataSource.DisposeAsync();
                throw;
            }

            return harness;
        }

        /// <summary>
        /// True when a relation named <paramref name="table"/> exists in this
        /// harness's per-instance schema. Uses <c>to_regclass</c>, which returns
        /// NULL for an absent relation rather than raising.
        /// </summary>
        public async Task<bool> TableExistsAsync(string table)
        {
            await using var cmd = _dataSource.CreateCommand("SELECT to_regclass(@qualified) IS NOT NULL;");
            PgParamBuilder.For(cmd.Parameters).Text("qualified", Bifrost.Postgres.PgIdentifier.Qualify(_schema, table).Sql);
            var scalar = await cmd.ExecuteScalarAsync();
            return scalar is true;
        }

        // Best-effort cleanup; a failed drop must not mask a test result.
        public async ValueTask DisposeAsync()
        {
            try
            {
                await ExecuteAsync($"DROP SCHEMA IF EXISTS \"{_schema}\" CASCADE;");
            }
            catch (NpgsqlException)
            {
            }

            await _dataSource.DisposeAsync();
        }

        private async Task ExecuteAsync(string sql)
        {
            await using var cmd = _dataSource.CreateCommand(sql);
            await cmd.ExecuteNonQueryAsync();
        }
    }
}

// ---------------------------------------------------------------------------
// Test fixtures — top-level + public so OntologyGraphBuilder.AddDomain<T>() can
// instantiate them (requires a public parameterless constructor).
// ---------------------------------------------------------------------------

public sealed class Doc
{
    public string Id { get; set; } = string.Empty;
}

public sealed class Note
{
    public string Id { get; set; } = string.Empty;
}

/// <summary>
/// Standalone SemanticDocument-like content carrier for the basileus
/// multi-registration corpus (Task 7.3). A single CLR type registered under
/// multiple COLLECTION partitions — the exact shape that triggered #132.
/// </summary>
public sealed class SemanticDocument
{
    public string Id { get; set; } = string.Empty;

    public string Content { get; set; } = string.Empty;
}

public class DocMultiRegistrationOntology : DomainOntology
{
    public override string DomainName => "doc-multi";

    protected override void Define(IOntologyBuilder builder)
    {
        builder.Object<Doc>("a", obj => obj.Key(f => f.Id));
        builder.Object<Doc>("b", obj => obj.Key(f => f.Id));
    }
}

public class NoteOntology : DomainOntology
{
    public override string DomainName => "note";

    protected override void Define(IOntologyBuilder builder)
    {
        builder.Object<Note>("note", obj => obj.Key(f => f.Id));
    }
}

public class BasileusDocumentOntology : DomainOntology
{
    public override string DomainName => "basileus-docs";

    protected override void Define(IOntologyBuilder builder)
    {
        builder.Object<SemanticDocument>("trading_documents", obj => obj.Key(f => f.Id));
        builder.Object<SemanticDocument>("knowledge_documents", obj => obj.Key(f => f.Id));
    }
}
