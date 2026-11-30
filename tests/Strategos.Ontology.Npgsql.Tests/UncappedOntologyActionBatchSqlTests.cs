using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;

using global::Npgsql;

using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

using Strategos.Ontology.Actions;
using Strategos.Ontology.Builder;
using Strategos.Ontology.MCP;
using Strategos.Ontology.ObjectSets;

namespace Strategos.Ontology.Npgsql.Tests;

/// <summary>
/// The object-set read behind an <c>ontology_action</c> call that omits the object id
/// is the provider select used by <see cref="PgVectorObjectSetProvider.ExecuteAsync{T}"/>.
/// That select must bound the rows before dispatch, or the tool must not issue it.
/// </summary>
public sealed class UncappedOntologyActionBatchSqlTests
{
    private const int MaxObjectsPerCall = OntologyTraverseTool.RowBudget;

    private const int StoredObjects = MaxObjectsPerCall + 1;

    [Test]
    public async Task OmittedObjectId_PostgresSelectIsBoundedBeforeDispatch()
    {
        var graph = new OntologyGraphBuilder().AddDomain<BatchDomain>().Build();
        var memory = new InMemoryObjectSetProvider(graph);
        for (var i = 0; i < StoredObjects; i++)
        {
            var id = "row-" + i.ToString();
            memory.Seed(new BatchRow { Id = id }, id, nameof(BatchRow));
        }

        var store = new CountingObjectSetProvider(memory);
        var handler = new CountingDispatcher();
        var dispatcher = new AuthorityAuthorizationActionDispatcher(
            new RelationAuthorizationActionDispatcher(
                handler,
                graph,
                new ObjectSetActionRelationResolver(graph, store)),
            graph);
        var tool = new OntologyActionTool(graph, dispatcher, store);

        await tool.ExecuteAsync(
            new ActionPrincipal("User", "user-1") { GrantedAuthorities = ["writer"] },
            nameof(BatchRow),
            "archive",
            request: new { reason = "check" },
            domain: "batch",
            objectId: null);

        if (store.ExecuteCalls == 0)
        {
            await Assert.That(handler.EnteredObjectIds.Count).IsEqualTo(0);
            return;
        }

        await Assert.That(store.LastExpression).IsNotNull();
        var lowered = LowerSelect(store.LastExpression!);
        await Assert.That(lowered.Sql).Contains("LIMIT");
        var cap = ReadRowCap(lowered.Sql, lowered.Parameters);
        await Assert.That(cap).IsNotNull();
        await Assert.That(cap!.Value).IsLessThanOrEqualTo(MaxObjectsPerCall);
        await Assert.That(store.LastMaterializedCount).IsLessThanOrEqualTo(MaxObjectsPerCall);
        await Assert.That(handler.EnteredObjectIds.Count).IsLessThanOrEqualTo(MaxObjectsPerCall);
        await Assert.That(handler.EnteredObjectIds.Count).IsLessThan(StoredObjects);
    }

    private static (string Sql, IReadOnlyList<(string Name, object? Value)> Parameters) LowerSelect(ObjectSetExpression expression)
    {
        // ExecuteAsync<T> calls this private lowering for every non-traversal read.
        using var dataSource = NpgsqlDataSource.Create(
            "Host=127.0.0.1;Database=none;Username=none");
        var provider = new PgVectorObjectSetProvider(
            dataSource,
            Substitute.For<IEmbeddingProvider>(),
            Options.Create(new PgVectorOptions { Schema = "public" }),
            NullLogger<PgVectorObjectSetProvider>.Instance);

        var method = typeof(PgVectorObjectSetProvider).GetMethod(
            "LowerSelect",
            BindingFlags.Instance | BindingFlags.NonPublic);
        var lowered = method!.Invoke(provider, [expression]);
        var tuple = (ITuple)lowered!;
        var sql = (string)tuple[0]!;
        var parameters = new List<(string Name, object? Value)>();
        foreach (var parameter in (System.Collections.IEnumerable)tuple[1]!)
        {
            var type = parameter.GetType();
            parameters.Add((
                (string)type.GetProperty("Name")!.GetValue(parameter)!,
                type.GetProperty("Value")!.GetValue(parameter)));
        }

        return (sql, parameters);
    }

    private static int? ReadRowCap(string sql, IReadOnlyList<(string Name, object? Value)> parameters)
    {
        var match = Regex.Match(
            sql,
            @"\bLIMIT\s+(?:@(?<name>[A-Za-z0-9_]+)|(?<num>\d+))|\bFETCH\s+FIRST\s+(?<num>\d+)\s+ROWS\s+ONLY",
            RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);
        if (!match.Success)
        {
            return null;
        }

        if (match.Groups["num"].Success)
        {
            return int.Parse(match.Groups["num"].Value, System.Globalization.CultureInfo.InvariantCulture);
        }

        var name = match.Groups["name"].Value;
        foreach (var parameter in parameters)
        {
            var parameterName = parameter.Name.TrimStart('@');
            if (!string.Equals(parameterName, name, StringComparison.Ordinal))
            {
                continue;
            }

            return Convert.ToInt32(parameter.Value, System.Globalization.CultureInfo.InvariantCulture);
        }

        return null;
    }

    private sealed class CountingDispatcher : IActionDispatcher
    {
        public List<string> EnteredObjectIds { get; } = [];

        public Task<ActionResult> DispatchAsync(ActionContext context, object request, CancellationToken ct = default)
        {
            EnteredObjectIds.Add(context.ObjectId);
            return Task.FromResult(new ActionResult(true));
        }
    }

    private sealed class CountingObjectSetProvider : IObjectSetProvider
    {
        private readonly InMemoryObjectSetProvider _inner;

        public CountingObjectSetProvider(InMemoryObjectSetProvider inner)
        {
            _inner = inner;
        }

        public int ExecuteCalls { get; private set; }

        public int LastMaterializedCount { get; private set; }

        public ObjectSetExpression? LastExpression { get; private set; }

        public async Task<ObjectSetResult<T>> ExecuteAsync<T>(ObjectSetExpression expression, CancellationToken ct = default)
            where T : class
        {
            ExecuteCalls++;
            LastExpression = expression;
            var result = await _inner.ExecuteAsync<T>(expression, ct).ConfigureAwait(false);
            LastMaterializedCount = result.Items.Count;
            return result;
        }

        public IAsyncEnumerable<T> StreamAsync<T>(ObjectSetExpression expression, CancellationToken ct = default)
            where T : class =>
            _inner.StreamAsync<T>(expression, ct);

        public Task<ScoredObjectSetResult<T>> ExecuteSimilarityAsync<T>(SimilarityExpression expression, CancellationToken ct = default)
            where T : class =>
            _inner.ExecuteSimilarityAsync<T>(expression, ct);

        public Task EnsureSchemaAsync<T>(CancellationToken ct = default)
            where T : class =>
            _inner.EnsureSchemaAsync<T>(ct);

        public Task EnsureAllSchemasAsync(CancellationToken ct = default) =>
            _inner.EnsureAllSchemasAsync(ct);
    }

    private sealed record BatchRow
    {
        public string Id { get; init; } = string.Empty;
    }

    private sealed class BatchDomain : DomainOntology
    {
        public override string DomainName => "batch";

        protected override void Define(IOntologyBuilder builder)
        {
            builder.AuthorityAxis("access", "write");
            builder.Authority("writer").At("access", "write");
            builder.Object<BatchRow>(row =>
            {
                row.Key(item => item.Id);
                row.Action("archive").Description("Archive the row").RequiresAuthority("writer");
            });
        }
    }
}
