using global::Npgsql;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Bifrost.Ontology;
using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.Npgsql.Internal;
using Bifrost.Ontology.Npgsql.Tests.Integration;
using Bifrost.Ontology.ObjectSets;

namespace Bifrost.Ontology.Npgsql.Tests.Relate;

/// <summary>
/// DR-13 (R4, #130): the plain + attributed relate is collapsed from THREE
/// commands (two eager <c>SELECT EXISTS</c> probes + one <c>INSERT</c>, each on
/// its own connection round-trip and no shared snapshot) into a SINGLE
/// self-validating statement issued as one <see cref="NpgsqlBatch"/>. The
/// statement resolves both endpoints, performs the idempotent insert in a
/// data-modifying CTE (which Postgres executes exactly once), and RETURNS the two
/// endpoint-existence flags — read back to surface the typed
/// <see cref="RelationEndpointNotFoundException"/>. Because all CTE sub-statements
/// share ONE snapshot (a single statement), the pre-DR-13 TOCTOU window between
/// the probes and the insert is closed: a concurrent endpoint delete can no longer
/// turn an expected typed error into a silent no-op.
/// </summary>
/// <remarks>
/// <see cref="RelateAsync_IssuesSingleBatch"/> is a SQL-SHAPE test (no DB). The
/// concurrency test is DB-GATED via <see cref="SkipIfNoPostgresAttribute"/> — it
/// runs only in a provisioned Postgres lane.
/// </remarks>
public class RelateBatchTests
{
    // The relate is ONE self-validating statement: resolve both endpoints,
    // insert in a data-modifying CTE, and return the existence flags. One
    // statement => one snapshot => no probe/insert TOCTOU gap, and one batch
    // round-trip instead of three.
    //
    // Endpoint resolution is folded into the SAME statement (CTEs), not a
    // separate probe round-trip.
    //
    // The insert is a data-modifying CTE (executed exactly once, same snapshot
    // as the existence probe), still idempotent on the junction unique key.
    //
    // The statement RETURNS the two endpoint-existence flags so the typed error
    // is sourced from the probe rows of the SAME atomic statement.
    //
    // Parameterized — business ids never interpolated.
    //
    // INV-2: raw Npgsql/pgvector only.
    [Test]
    public async Task RelateAsync_IssuesSingleBatch()
    {
        var sql = SqlGenerator.BuildValidatingRelateInsertSql(
            schema: "public",
            junctionTableName: "document_written_by",
            sourceTableName: "document",
            sourceKeyProperty: "Id",
            targetTableName: "author",
            targetKeyProperty: "Id");

        await Assert.That(sql).Contains("data->>'Id' = @srcId");
        await Assert.That(sql).Contains("data->>'Id' = @tgtId");

        await Assert.That(sql).Contains("INSERT INTO \"public\".\"document_written_by\" (source_id, target_id)");
        await Assert.That(sql).Contains("ON CONFLICT (source_id, target_id) DO NOTHING");

        await Assert.That(sql).Contains("AS src_exists");
        await Assert.That(sql).Contains("AS tgt_exists");

        await Assert.That(sql).Contains("@srcId");
        await Assert.That(sql).Contains("@tgtId");

        await Assert.That(sql).DoesNotContain("Marten");
        await Assert.That(sql).DoesNotContain("Wolverine");
    }

    // Seed only the source. The target is ABSENT at relate time — the
    // single-statement relate's existence flags must surface the typed error
    // rather than the pre-DR-13 silent no-op (the insert's subquery resolving
    // zero rows). This is the static stand-in for the concurrent-delete race;
    // under the single-snapshot statement the two are indistinguishable.
    //
    // And no dangling junction row was written.
    [Test]
    [SkipIfNoPostgres]
    public async Task RelateAsync_ConcurrentEndpointDelete_RaisesTypedError_NotSilentNoOp()
    {
        var conn = RequireConn();
        var graph = BuildGraph();
        await using var harness = await EdgeFailureModeNpgsqlHarness.CreateAsync(conn, graph);

        await harness.SeedNodeAsync("a");

        IObjectSetWriter writer = harness.Provider;

        await Assert.That(async () =>
                await writer.RelateAsync(new RelateRequest { SourceDescriptor = "FmNode", SourceId = "a", LinkName = "links_to", TargetDescriptor = "FmNode", TargetId = "ghost" }))
            .Throws<RelationEndpointNotFoundException>();

        await Assert.That(await harness.JunctionRowCountAsync()).IsEqualTo(0);
    }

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

    private static OntologyGraph BuildGraph()
    {
        var node = new ObjectTypeDescriptor
        {
            Name = "FmNode",
            DomainName = "fm",
            ClrType = null,
            SymbolKey = "scip . . fm/node#FmNode",
            LanguageId = "typescript",
            Source = DescriptorSource.Ingested,
            SourceId = "fm-source",
            IdAccessor = instance => ((FmNodeRow)instance).Id,
            KeyProperty = new PropertyDescriptor("Id", typeof(string)),
            Links =
            [
                new LinkDescriptor("links_to", string.Empty, LinkCardinality.OneToMany)
                {
                    TargetSymbolKey = "scip . . fm/node#FmNode",
                    Source = DescriptorSource.Ingested,
                    AllowsSelfLoop = true,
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

    private sealed record FmNodeRow(string Id);
}
