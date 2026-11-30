using System.Reflection;

using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

using NSubstitute;

using Npgsql;

using Strategos.Ontology.Builder;
using Strategos.Ontology.Embeddings;
using Strategos.Ontology.Events;
using Strategos.Ontology.MCP;
using Strategos.Ontology.Npgsql.Internal;
using Strategos.Ontology.ObjectSets;

namespace Strategos.Ontology.Npgsql.Tests;

/// <summary>
/// The structural expression <see cref="OntologyQueryTool.QueryAsync"/> submits must not
/// lower to <c>SELECT id, data</c> with no row limit. <see cref="PgVectorObjectSetProvider"/>
/// reads every row that statement returns into one list.
/// </summary>
public sealed class UncappedStructuralSelectTests
{
    private const int MaxStructuralRows = 100;

    [Test]
    public async Task StructuralQuery_LowersToABoundedSelect()
    {
        await AssertSubmittedSelectIsBounded(static tool => tool.QueryAsync("CustomerRecord"));
    }

    [Test]
    public async Task StructuralQuery_WithInclude_LowersToABoundedSelect()
    {
        await AssertSubmittedSelectIsBounded(tool => tool.QueryAsync("CustomerRecord", include: "Properties"));
    }

    [Test]
    public async Task StructuralQuery_WithDomain_LowersToABoundedSelect()
    {
        await AssertSubmittedSelectIsBounded(tool => tool.QueryAsync(
            "CustomerRecord",
            domain: "customers"));
    }

    [Test]
    public async Task StructuralQuery_WithFilter_DoesNotLowerToAnUnfilteredUnlimitedSelect()
    {
        var captured = new CapturingProvider();
        var tool = CreateTool(captured);

        try
        {
            await tool.QueryAsync("CustomerRecord", filter: "Id == 'one'");
        }
        catch (NotSupportedException)
        {
            return;
        }

        if (captured.Expression is null)
        {
            return;
        }

        try
        {
            var sql = LowerSelect(captured.Expression);
            await Assert.That(IsUnfilteredUnlimitedSelect(sql)).IsFalse();
        }
        catch (NotSupportedException)
        {
            // The translator rejects the raw filter instead of dropping it.
        }
    }

    private static async Task AssertSubmittedSelectIsBounded(
        Func<OntologyQueryTool, Task> call)
    {
        var captured = new CapturingProvider();
        var tool = CreateTool(captured);

        try
        {
            await call(tool);
        }
        catch (Exception)
        {
            // Rejecting the structural call before a read is bounded.
            return;
        }

        await Assert.That(captured.Expression).IsNotNull();
        var sql = LowerSelect(captured.Expression!);
        await Assert.That(HasRowLimitAtMost(sql, MaxStructuralRows))
            .IsTrue()
            .Because($"the structural select was: {sql}");
    }

    private static OntologyQueryTool CreateTool(CapturingProvider captured)
    {
        var graph = new OntologyGraphBuilder().AddDomain<CustomerDomain>().Build();
        return new OntologyQueryTool(
            graph,
            captured,
            Substitute.For<IEventStreamProvider>(),
            NullLogger<OntologyQueryTool>.Instance);
    }

    private static string LowerSelect(ObjectSetExpression expression)
    {
        using var dataSource = NpgsqlDataSource.Create(
            "Host=127.0.0.1;Database=strategos;Username=strategos");
        var provider = new PgVectorObjectSetProvider(
            dataSource,
            Substitute.For<IEmbeddingProvider>(),
            Options.Create(new PgVectorOptions()),
            NullLogger<PgVectorObjectSetProvider>.Instance);

        var method = typeof(PgVectorObjectSetProvider).GetMethod(
            "LowerSelect",
            BindingFlags.Instance | BindingFlags.NonPublic)
            ?? throw new InvalidOperationException("PgVectorObjectSetProvider.LowerSelect is missing.");

        try
        {
            var lowered = method.Invoke(provider, [expression]);
            return (string)lowered!.GetType().GetField("Item1")!.GetValue(lowered)!;
        }
        catch (TargetInvocationException exception) when (exception.InnerException is not null)
        {
            throw exception.InnerException;
        }
    }

    private static bool HasRowLimitAtMost(string sql, int maximum)
    {
        var match = System.Text.RegularExpressions.Regex.Match(
            sql,
            @"\bLIMIT\s+(?<bound>\d+)\b",
            System.Text.RegularExpressions.RegexOptions.IgnoreCase
                | System.Text.RegularExpressions.RegexOptions.CultureInvariant);
        return match.Success
            && int.TryParse(match.Groups["bound"].Value, out var bound)
            && bound > 0
            && bound <= maximum;
    }

    private static bool IsUnfilteredUnlimitedSelect(string sql)
    {
        var hasWhere = sql.Contains("WHERE", StringComparison.OrdinalIgnoreCase);
        return !hasWhere && !HasRowLimitAtMost(sql, MaxStructuralRows);
    }

    private sealed class CapturingProvider : IObjectSetProvider
    {
        public ObjectSetExpression? Expression { get; private set; }

        public Task<ObjectSetResult<T>> ExecuteAsync<T>(ObjectSetExpression expression, CancellationToken ct = default)
            where T : class
        {
            Expression = expression;
            return Task.FromResult(new ObjectSetResult<T>([], 0, ObjectSetInclusion.Properties));
        }

        public IAsyncEnumerable<T> StreamAsync<T>(ObjectSetExpression expression, CancellationToken ct = default)
            where T : class
            => throw new NotSupportedException();

        public Task<ScoredObjectSetResult<T>> ExecuteSimilarityAsync<T>(
            SimilarityExpression expression,
            CancellationToken ct = default)
            where T : class
            => throw new NotSupportedException();

        public Task EnsureSchemaAsync<T>(CancellationToken ct = default)
            where T : class
            => throw new NotSupportedException();

        public Task EnsureAllSchemasAsync(CancellationToken ct = default)
            => throw new NotSupportedException();
    }

    private sealed record CustomerRecord
    {
        public string Id { get; init; } = string.Empty;
    }

    private sealed class CustomerDomain : DomainOntology
    {
        public override string DomainName => "customers";

        protected override void Define(IOntologyBuilder builder)
        {
            builder.Object<CustomerRecord>(objectType => objectType.Key(item => item.Id));
        }
    }
}
