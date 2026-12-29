using System;
using System.Text.Json;
using System.Threading.Tasks;
using Bifrost.Postgres;
using global::Npgsql;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using NSubstitute;
using Bifrost.Ontology;
using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.Embeddings;
using Bifrost.Ontology.Npgsql;
using Bifrost.Ontology.Npgsql.Internal;
using Bifrost.Ontology.ObjectSets;

namespace Bifrost.Ontology.Npgsql.Tests.Integration;

// ---------------------------------------------------------------------------
// DR-8 (t14): cross-provider FAILURE-MODE MATRIX — the NPGSQL half.
//
// The companion in-memory half lives in
// Bifrost.Ontology.Tests/Integration/EdgeFailureModeMatrixTests. This file
// asserts the same four modes against the PRODUCTION PgVectorObjectSetProvider.
// Modes 1-3 fail IDENTICALLY across backends (same typed errors, same empty-set
// posture, no silent drops). Modes 4 and 5 are SAFE on both backends but DIVERGE
// on HOW (review M2 / undeclared-link hardening) — this file does not claim parity
// for them.
// Every mode here is DB-GATED via [SkipIfNoPostgres]: there is no local Postgres
// in the default lane, so these SKIP unless BIFROST_PG_TEST_CONN names a
// reachable database (they run + assert in a provisioned DB lane / Docker).
//
//   1. Relate_NonExistentEndpoint_ThrowsTypedError — the provider's eager
//      SELECT EXISTS (T9) surfaces a typed RelationEndpointNotFoundException and
//      writes NO junction row. IDENTICAL to in-memory.
//   2. SelfLoop_WhenLinkDisallows_ThrowsTypedError_NeverSilentDrop — the provider
//      refuses (x, link, x) with the SAME typed SelfLoopNotAllowedException the
//      in-memory provider raises (parity), and writes NO row. IDENTICAL.
//   3. Traverse_ZeroRelations_ReturnsEmpty_NotAllTargets — instance-anchored
//      traversal from a node with no junction rows returns EMPTY, never all
//      target-type rows (#114). IDENTICAL to in-memory.
//   4. Traverse_AmbiguousMultiRegistrationWithoutOverride_ThrowsAtRuntime — the
//      provider's graph-first hop resolver (ResolveHopTargetDescriptorName)
//      REFUSES an unresolvable hop target with a typed InvalidOperationException
//      rather than mis-routing. This DIVERGES from the in-memory provider, which
//      degrades to the relation row's own stored far-node target (no throw) — the
//      SQL junction table records only a surrogate target_id, not a
//      TargetDescriptor name, so there is nothing to degrade to and the provider
//      refuses instead. Both are SAFE (neither mis-routes); they are NOT
//      identical. KNOWN divergence, tracked for the #128 follow-up. (Compile-time
//      half: AONT211 / T5.)
//   5. Relate_UndeclaredLink_ThrowsTypedError_NeverLateSqlFailure — the plain
//      relate path derives the junction table from the link name, so the provider
//      REFUSES an undeclared link with a typed InvalidOperationException before any
//      SQL. DIVERGES from the in-memory provider, which stores a harmless dead row
//      keyed by the raw link name (no throw). Both SAFE; non-corrupting divergence.
//
// INV-2: raw Npgsql throughout — no Marten/Wolverine. INV-8: identity by
// descriptor name, never typeof.
// ---------------------------------------------------------------------------
public class EdgeFailureModeMatrixNpgsqlTests
{
    private const string NodeDescriptor = "FmNode";
    private const string LinkName = "links_to";
    private const string KeyField = "Id";

    // -----------------------------------------------------------------------
    // Mode 1 — non-existent endpoint (DB-GATED)
    // -----------------------------------------------------------------------

    // only the source exists
    //
    // No dangling junction row survives the failed relate.
    [Test]
    [SkipIfNoPostgres]
    public async Task Relate_NonExistentEndpoint_ThrowsTypedError()
    {
        var conn = RequireConn();
        var graph = BuildGraph(allowsSelfLoop: false);
        await using var harness = await EdgeFailureModeNpgsqlHarness.CreateAsync(conn, graph);
        await harness.SeedNodeAsync("a");

        IObjectSetWriter writer = harness.Provider;

        await Assert.That(async () =>
                await writer.RelateAsync(new RelateRequest { SourceDescriptor = NodeDescriptor, SourceId = "a", LinkName = LinkName, TargetDescriptor = NodeDescriptor, TargetId = "ghost" }))
            .Throws<RelationEndpointNotFoundException>();

        await Assert.That(await harness.JunctionRowCountAsync()).IsEqualTo(0);
    }

    // -----------------------------------------------------------------------
    // Mode 2 — self-loop (DB-GATED). The PARITY mode: pre-t14 the Npgsql provider
    // had NO self-loop guard, so this is the test that drove the provider fix.
    // -----------------------------------------------------------------------

    // Parity with the in-memory provider: a disallowed self-loop is REFUSED
    // with the SAME typed error, never silently written.
    [Test]
    [SkipIfNoPostgres]
    public async Task SelfLoop_WhenLinkDisallows_ThrowsTypedError_NeverSilentDrop()
    {
        var conn = RequireConn();
        var graph = BuildGraph(allowsSelfLoop: false);
        await using var harness = await EdgeFailureModeNpgsqlHarness.CreateAsync(conn, graph);
        await harness.SeedNodeAsync("a");

        IObjectSetWriter writer = harness.Provider;

        await Assert.That(async () =>
                await writer.RelateAsync(new RelateRequest { SourceDescriptor = NodeDescriptor, SourceId = "a", LinkName = LinkName, TargetDescriptor = NodeDescriptor, TargetId = "a" }))
            .Throws<SelfLoopNotAllowedException>();

        await Assert.That(await harness.JunctionRowCountAsync()).IsEqualTo(0);
    }

    // When the link permits self-loops, (x, link, x) is a legitimate row.
    [Test]
    [SkipIfNoPostgres]
    public async Task SelfLoop_WhenLinkAllows_CreatesRow()
    {
        var conn = RequireConn();
        var graph = BuildGraph(allowsSelfLoop: true);
        await using var harness = await EdgeFailureModeNpgsqlHarness.CreateAsync(conn, graph);
        await harness.SeedNodeAsync("a");

        IObjectSetWriter writer = harness.Provider;

        await writer.RelateAsync(new RelateRequest { SourceDescriptor = NodeDescriptor, SourceId = "a", LinkName = LinkName, TargetDescriptor = NodeDescriptor, TargetId = "a" });

        await Assert.That(await harness.JunctionRowCountAsync()).IsEqualTo(1);
    }

    // -----------------------------------------------------------------------
    // Mode 3 — zero relations (DB-GATED)
    // -----------------------------------------------------------------------

    // Relate a -> b, then traverse from "c", which has NO junction rows.
    //
    // Empty — never the whole FmNode table (the #114 type-level-fetch defect).
    [Test]
    [SkipIfNoPostgres]
    public async Task Traverse_ZeroRelations_ReturnsEmpty_NotAllTargets()
    {
        var conn = RequireConn();
        var graph = BuildGraph(allowsSelfLoop: true);
        await using var harness = await EdgeFailureModeNpgsqlHarness.CreateAsync(conn, graph);
        await harness.SeedNodeAsync("a");
        await harness.SeedNodeAsync("b");
        await harness.SeedNodeAsync("c");

        await harness.Provider.RelateAsync(new RelateRequest { SourceDescriptor = NodeDescriptor, SourceId = "a", LinkName = LinkName, TargetDescriptor = NodeDescriptor, TargetId = "b" });

        var count = await harness.TraverseTargetCountAsync("c");

        await Assert.That(count).IsEqualTo(0);
    }

    // -----------------------------------------------------------------------
    // Mode 4 — ambiguous / unresolvable hop target without override (DB-GATED).
    //
    // M2 (honest parity): this asserts the Npgsql provider's ACTUAL behavior,
    // which DIVERGES from the in-memory provider's for this mode. The in-memory
    // evaluator degrades to the relation row's OWN stored far-node target and does
    // NOT throw (it records a TargetDescriptor per row); the Npgsql junction table
    // has no such stored descriptor (only a surrogate target_id FK), so its hop
    // resolver REFUSES the unresolvable target with a typed
    // InvalidOperationException. Both are SAFE (neither mis-routes), but they are
    // NOT identical — the matrix no longer claims parity for Mode 4. KNOWN
    // divergence, tracked for the #128 follow-up.
    // -----------------------------------------------------------------------

    // A link whose target is NOT graph-resolvable: empty TargetTypeName, no
    // TargetSymbolKey, no override. The provider's graph-first hop resolver
    // (ResolveHopTargetDescriptorName, reached via ResolveTraversalHop) must
    // REFUSE with a typed InvalidOperationException rather than mis-route to a
    // first-CLR-match partition. This refusal is DB-free (the resolver throws
    // before any SQL), so the live connection is only the gate.
    [Test]
    [SkipIfNoPostgres]
    public async Task Traverse_AmbiguousMultiRegistrationWithoutOverride_ThrowsAtRuntime()
    {
        var conn = RequireConn();

        await Assert.That(conn).IsNotNull();

        var graph = BuildUnresolvableTargetGraph();

        await Assert.That(() => PgVectorObjectSetProvider.ResolveTraversalHop(
                graph,
                sourceDescriptorName: NodeDescriptor,
                linkName: LinkName,
                targetDescriptorOverride: null))
            .Throws<InvalidOperationException>();
    }

    // -----------------------------------------------------------------------
    // Mode 5 — relate under an UNDECLARED link (DB-GATED).
    //
    // The plain relate/unrelate path derives the physical junction table from the
    // link name, so a typo'd/undeclared link would otherwise fail LATE with an
    // opaque Postgres "relation does not exist". The provider now REFUSES up front
    // with a typed InvalidOperationException (graph-first, before any SQL) and
    // writes NO row. This is an Npgsql-side hardening: it DIVERGES from the
    // in-memory provider, which keys its relate-store by the raw link name and
    // stores a harmless never-traversed dead row (no throw). Both are SAFE (neither
    // corrupts); the divergence mirrors Mode 4 and is the accepted posture for a
    // non-corrupting backend difference.
    // -----------------------------------------------------------------------

    // The link is not declared on the source descriptor — refuse before SQL.
    [Test]
    [SkipIfNoPostgres]
    public async Task Relate_UndeclaredLink_ThrowsTypedError_NeverLateSqlFailure()
    {
        var conn = RequireConn();
        var graph = BuildGraph(allowsSelfLoop: false);
        await using var harness = await EdgeFailureModeNpgsqlHarness.CreateAsync(conn, graph);
        await harness.SeedNodeAsync("a");
        await harness.SeedNodeAsync("b");

        IObjectSetWriter writer = harness.Provider;

        await Assert.That(async () =>
                await writer.RelateAsync(new RelateRequest { SourceDescriptor = NodeDescriptor, SourceId = "a", LinkName = "not_a_declared_link", TargetDescriptor = NodeDescriptor, TargetId = "b" }))
            .Throws<InvalidOperationException>();

        await Assert.That(await harness.JunctionRowCountAsync()).IsEqualTo(0);
    }

    // -----------------------------------------------------------------------
    // Graph builders — CLR-free (SymbolKey-only) so the hop/endpoint resolution
    // can only go through the graph (INV-8), mirroring the rationale corpus.
    // -----------------------------------------------------------------------

    // A self-targeting link (target = FmNode via its SymbolKey) so the
    // self-loop policy is exercisable end-to-end.
    private static OntologyGraph BuildGraph(bool allowsSelfLoop)
    {
        var node = new ObjectTypeDescriptor
        {
            Name = NodeDescriptor,
            DomainName = "fm",
            ClrType = null,
            SymbolKey = "scip . . fm/node#FmNode",
            LanguageId = "typescript",
            Source = DescriptorSource.Ingested,
            SourceId = "fm-source",
            IdAccessor = instance => ((FmNodeRow)instance).Id,
            KeyProperty = new PropertyDescriptor(KeyField, typeof(string)),
            Links =
            [
                new LinkDescriptor(LinkName, string.Empty, LinkCardinality.OneToMany)
                {
                    TargetSymbolKey = "scip . . fm/node#FmNode",
                    Source = DescriptorSource.Ingested,
                    AllowsSelfLoop = allowsSelfLoop,
                },
            ],
        };

        var objectTypes = new[] { node };
        return new OntologyGraph(
            domains: [new DomainDescriptor("fm") { ObjectTypes = objectTypes }],
            objectTypes: objectTypes,
            interfaces: [],
            crossDomainLinks: [],
            workflowChains: []);
    }

    // Target names NOTHING the graph can resolve: empty TargetTypeName,
    // no TargetSymbolKey, no override -> the hop resolver must refuse.
    private static OntologyGraph BuildUnresolvableTargetGraph()
    {
        var node = new ObjectTypeDescriptor
        {
            Name = NodeDescriptor,
            DomainName = "fm",
            ClrType = null,
            SymbolKey = "scip . . fm/node#FmNode",
            LanguageId = "typescript",
            Source = DescriptorSource.Ingested,
            SourceId = "fm-source",
            IdAccessor = instance => ((FmNodeRow)instance).Id,
            KeyProperty = new PropertyDescriptor(KeyField, typeof(string)),
            Links =
            [
                new LinkDescriptor(LinkName, string.Empty, LinkCardinality.OneToMany)
                {
                    Source = DescriptorSource.Ingested,
                },
            ],
        };

        var objectTypes = new[] { node };
        return new OntologyGraph(
            domains: [new DomainDescriptor("fm") { ObjectTypes = objectTypes }],
            objectTypes: objectTypes,
            interfaces: [],
            crossDomainLinks: [],
            workflowChains: []);
    }

    // The skip attribute guarantees this only runs with a connection
    // string; assert defensively so a misconfigured lane fails loud.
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

    /// <summary>A minimal CLR-free node carrier; identity flows through Id only.</summary>
    internal sealed record FmNodeRow(string Id);
}

/// <summary>
/// DR-8 (t14) DB-GATED harness for the Npgsql failure-mode matrix. Provisions a
/// CLEAN node table + self-link junction table for the failure-mode graph via the
/// SAME <see cref="SqlGenerator"/> DDL the provider's schema path uses, and exposes
/// a PRODUCTION <see cref="PgVectorObjectSetProvider"/> so the matrix drives the
/// real relate/traverse SQL paths (where the failure modes live). INV-2: raw
/// Npgsql only.
/// </summary>
internal sealed class EdgeFailureModeNpgsqlHarness : IAsyncDisposable
{
    private const string NodeDescriptor = "FmNode";
    private const string LinkName = "links_to";

    private readonly NpgsqlDataSource _dataSource;
    private readonly OntologyGraph _graph;

    // A UNIQUE schema per harness instance. The failure modes run in parallel
    // against the SAME shared Postgres, so a shared schema would race the
    // catalog on the concurrent DROP/CREATE TABLE (pg_type duplicate-key). An
    // isolated schema makes each mode hermetic without serializing the suite.
    private readonly string _schema = $"fm_{Guid.NewGuid():N}";

    private EdgeFailureModeNpgsqlHarness(NpgsqlDataSource dataSource, OntologyGraph graph)
    {
        _dataSource = dataSource;
        _graph = graph;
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

    // CreateSchemaAsync failed before the harness was handed to the caller,
    // so its DisposeAsync will never run — dispose the data source here so
    // the connection pool is not leaked.
    public static async Task<EdgeFailureModeNpgsqlHarness> CreateAsync(
        string connectionString, OntologyGraph graph)
    {
        var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
        var harness = new EdgeFailureModeNpgsqlHarness(dataSource, graph);
        try
        {
            await harness.CreateSchemaAsync();
        }
        catch
        {
            await dataSource.DisposeAsync();
            throw;
        }

        return harness;
    }

    // Serialize rather than interpolate so an id carrying quotes or backslashes
    // still produces valid JSON.
    public async Task SeedNodeAsync(string id)
    {
        var table = TableName();
        var json = JsonSerializer.Serialize(new { Id = id });
        await ExecuteAsync(
            $"INSERT INTO \"{_schema}\".\"{table}\" (data) VALUES (@data::jsonb);",
            ("data", json));
    }

    public async Task<long> JunctionRowCountAsync()
    {
        var junction = SqlGenerator.JunctionTableName(TableName(), LinkName);
        await using var cmd = _dataSource.CreateCommand(
            $"SELECT count(*) FROM {Bifrost.Postgres.PgIdentifier.Qualify(_schema, junction)};");
        var scalar = await cmd.ExecuteScalarAsync();
        return Convert.ToInt64(scalar);
    }

    // Instance-anchored traversal SQL (the SAME shape the provider's read path
    // emits): count the targets reachable from the anchor along the link.
    public async Task<long> TraverseTargetCountAsync(string sourceId)
    {
        var hop = PgVectorObjectSetProvider.ResolveTraversalHop(
            _graph, NodeDescriptor, LinkName, targetDescriptorOverride: null);
        var sql = SqlGenerator.BuildInstanceAnchoredTraversalSql(
            _schema, hop.SourceTable, hop.SourceKeyProperty, hop.JunctionTable, hop.TargetTable);

        await using var cmd = _dataSource.CreateCommand(sql);
        PgParamBuilder.For(cmd.Parameters).Text("srcId", sourceId);
        await using var reader = await cmd.ExecuteReaderAsync();
        long count = 0;
        while (await reader.ReadAsync())
        {
            count++;
        }

        return count;
    }

    // Drop the per-instance schema (and everything in it) before tearing down
    // the data source, so a long-lived shared Postgres does not accumulate
    // orphaned per-run schemas.
    //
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

    // Self-link junction (source table == target table).
    private async Task CreateSchemaAsync()
    {
        await ExecuteAsync($"CREATE SCHEMA IF NOT EXISTS \"{_schema}\";");

        var table = TableName();
        await ExecuteAsync(
            $"CREATE TABLE \"{_schema}\".\"{table}\" "
            + "(id uuid PRIMARY KEY DEFAULT gen_random_uuid(), data jsonb NOT NULL);");

        var ddl = SqlGenerator.BuildJunctionTableDdl(_schema, table, LinkName, table);
        await ExecuteAsync(ddl);
    }

    private static string TableName() => TypeMapper.ToSnakeCase(NodeDescriptor);

    private async Task ExecuteAsync(string sql, params (string Name, object Value)[] parameters)
    {
        await using var cmd = _dataSource.CreateCommand(sql);
        foreach (var (name, value) in parameters)
        {
            PgParamBuilder.For(cmd.Parameters).Dynamic(name, value);
        }

        await cmd.ExecuteNonQueryAsync();
    }
}
