using System.Collections;
using System.Globalization;
using System.IO.Pipelines;
using System.Reflection;
using System.Text;
using System.Text.RegularExpressions;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

using Npgsql;

using Strategos.Ontology;
using Strategos.Ontology.Embeddings;
using Strategos.Ontology.MCP.Hosting;
using Strategos.Ontology.Npgsql;
using Strategos.Ontology.ObjectSets;

namespace Strategos.Ontology.MCP.Hosting.Tests;

/// <summary>
/// A caller of <c>ontology_query</c> must not be able to turn a continuation cursor
/// into an unbounded <c>OFFSET</c> on the pgvector read. These tests fail while a
/// cursor the server did not have to issue still lowers to a skip larger than
/// <see cref="MaximumAcceptedSkip"/> rows.
/// </summary>
public sealed class UncappedOntologyQueryOffsetTests
{
    /// <summary>
    /// Largest skip a structural page may ask the database for: one hundred pages.
    /// The attack cursor decodes to <see cref="int.MaxValue"/>, which is far above this.
    /// </summary>
    private const int MaximumAcceptedSkip = OntologyQueryTool.MaxPageSize * 100;

    // filter, traverseLink, and interfaceName share the cursor decoder. The pgvector
    // translator currently throws while lowering those shapes, before OFFSET is
    // appended. The assertion fails if that refusal disappears and the crafted
    // skip is still written into the statement.
    [Test]
    [Arguments("filter", "Symbol == 'AAPL'")]
    [Arguments("traverseLink", "Orders")]
    [Arguments("interfaceName", "Searchable")]
    public async Task SiblingArguments_DoNotLowerCraftedCursorToUnboundedOffset(string argument, string value)
    {
        var cursor = EncodeOffsetCursor(int.MaxValue);
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var recorder = new RecordingObjectSetProvider();
        var arguments = new Dictionary<string, object?>
        {
            ["objectType"] = "TestPosition",
            ["domain"] = "trading",
            ["cursor"] = cursor,
            [argument] = value,
        };

        await CallOntologyQueryAsync(graph, recorder, arguments);

        foreach (var expression in recorder.Submitted)
        {
            if (!TryLower(graph, expression, out var sql, out var skip))
            {
                continue;
            }

            await Assert.That(skip).IsLessThanOrEqualTo(MaximumAcceptedSkip);
            await Assert.That(sql).DoesNotContain(int.MaxValue.ToString(CultureInfo.InvariantCulture));
        }
    }

    [Test]
    [Arguments(int.MaxValue, null)]
    [Arguments(int.MaxValue, "Properties")]
    [Arguments(1_000_000_000, null)]
    [Arguments(10_001, null)]
    public async Task OntologyQuery_CraftedCursor_DoesNotLowerToUnboundedOffset(int requestedOffset, string? include)
    {
        var cursor = EncodeOffsetCursor(requestedOffset);
        await Assert.That(cursor.Length).IsLessThanOrEqualTo(24);

        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var recorder = new RecordingObjectSetProvider();
        var arguments = new Dictionary<string, object?>
        {
            ["objectType"] = "TestPosition",
            ["domain"] = "trading",
            ["cursor"] = cursor,
        };
        if (include is not null)
        {
            arguments["include"] = include;
        }

        await CallOntologyQueryAsync(graph, recorder, arguments);

        // Refusing before any read is a fix. A read that was attempted must not
        // carry a skip past the cap into the statement the provider would execute.
        foreach (var expression in recorder.Submitted)
        {
            if (!TryLower(graph, expression, out var sql, out var skip))
            {
                continue;
            }

            await Assert.That(skip).IsLessThanOrEqualTo(MaximumAcceptedSkip);
            await Assert.That(sql).DoesNotContain(requestedOffset.ToString(CultureInfo.InvariantCulture));
        }
    }

    private static string EncodeOffsetCursor(int offset) =>
        Convert.ToBase64String(Encoding.UTF8.GetBytes(
            "query:" + offset.ToString(CultureInfo.InvariantCulture)));

    private static async Task CallOntologyQueryAsync(
        OntologyGraph graph,
        RecordingObjectSetProvider recorder,
        Dictionary<string, object?> arguments)
    {
        var services = new ServiceCollection();
        services.AddSingleton(graph);
        services.AddSingleton<IObjectSetProvider>(recorder);
        services.AddMcpServer().AddOntologyTools(graph);

        await using var provider = services.BuildServiceProvider();
        var serverOptions = provider.GetRequiredService<IOptions<McpServerOptions>>().Value;

        var clientToServer = new Pipe();
        var serverToClient = new Pipe();

        await using var serverTransport = new StreamServerTransport(
            clientToServer.Reader.AsStream(),
            serverToClient.Writer.AsStream(),
            serverName: "ontology-offset-test-server",
            loggerFactory: null);

        await using var server = McpServer.Create(
            serverTransport,
            serverOptions,
            loggerFactory: null,
            serviceProvider: provider);

        var serverRun = server.RunAsync();
        var clientTransport = new StreamClientTransport(
            serverInput: clientToServer.Writer.AsStream(),
            serverOutput: serverToClient.Reader.AsStream(),
            loggerFactory: null);

        await using var client = await McpClient.CreateAsync(clientTransport);
        try
        {
            await client.CallToolAsync("ontology_query", arguments);
            await Assert.That(serverRun.IsFaulted).IsFalse();
        }
        catch (Exception) when (recorder.Submitted.Count == 0)
        {
            // The tool refused the cursor before asking the provider to read.
        }
    }

    /// <summary>
    /// Lowers <paramref name="expression"/> through the pgvector provider's read
    /// path. Returns false when that path refuses before producing a statement.
    /// </summary>
    private static bool TryLower(
        OntologyGraph graph,
        ObjectSetExpression expression,
        out string sql,
        out long skip)
    {
        sql = string.Empty;
        skip = 0;

        using var dataSource = NpgsqlDataSource.Create(
            "Host=127.0.0.1;Port=1;Database=unused;Username=unused;Password=unused");
        var pgProvider = new PgVectorObjectSetProvider(
            dataSource,
            new UnusedEmbeddingProvider(),
            Options.Create(new PgVectorOptions()),
            NullLogger<PgVectorObjectSetProvider>.Instance,
            graph);

        var lowerRead = typeof(PgVectorObjectSetProvider).GetMethod(
            "LowerRead",
            BindingFlags.Instance | BindingFlags.NonPublic);
        if (lowerRead is null)
        {
            throw new InvalidOperationException("PgVectorObjectSetProvider.LowerRead is missing.");
        }

        object? lowered;
        try
        {
            lowered = lowerRead.Invoke(pgProvider, [expression]);
        }
        catch (TargetInvocationException)
        {
            return false;
        }

        if (lowered is null)
        {
            return false;
        }

        var resultType = lowered.GetType();
        sql = (string)resultType.GetField("Item1")!.GetValue(lowered)!;
        var parameters = (IEnumerable)resultType.GetField("Item2")!.GetValue(lowered)!;
        skip = ReadSkip(sql, parameters);
        return true;
    }

    private static long ReadSkip(string sql, IEnumerable parameters)
    {
        var literal = Regex.Match(sql, @"OFFSET\s+(\d+)", RegexOptions.CultureInvariant);
        if (literal.Success)
        {
            return long.Parse(literal.Groups[1].Value, CultureInfo.InvariantCulture);
        }

        var named = Regex.Match(sql, @"OFFSET\s+(@\w+)", RegexOptions.CultureInvariant);
        if (!named.Success)
        {
            return 0;
        }

        foreach (var parameter in parameters)
        {
            var parameterType = parameter.GetType();
            var name = (string)parameterType.GetProperty("Name")!.GetValue(parameter)!;
            if (!string.Equals(name, named.Groups[1].Value, StringComparison.Ordinal))
            {
                continue;
            }

            return parameterType.GetProperty("Value")!.GetValue(parameter) switch
            {
                int value => value,
                long value => value,
                _ => 0,
            };
        }

        return 0;
    }

    private sealed class RecordingObjectSetProvider : IObjectSetProvider
    {
        public List<ObjectSetExpression> Submitted { get; } = [];

        public Task<ObjectSetResult<T>> ExecuteAsync<T>(
            ObjectSetExpression expression, CancellationToken ct = default) where T : class
        {
            Submitted.Add(expression);
            return Task.FromResult(new ObjectSetResult<T>([], 0, ObjectSetInclusion.Properties));
        }

        public IAsyncEnumerable<T> StreamAsync<T>(
            ObjectSetExpression expression, CancellationToken ct = default) where T : class
        {
            Submitted.Add(expression);
            return new EmptyAsyncEnumerable<T>();
        }

        public Task<ScoredObjectSetResult<T>> ExecuteSimilarityAsync<T>(
            SimilarityExpression expression, CancellationToken ct = default) where T : class =>
            Task.FromResult(new ScoredObjectSetResult<T>([], 0, ObjectSetInclusion.Properties, []));

        public Task EnsureSchemaAsync<T>(CancellationToken ct = default) where T : class =>
            Task.CompletedTask;

        public Task EnsureAllSchemasAsync(CancellationToken ct = default) => Task.CompletedTask;
    }

    private sealed class EmptyAsyncEnumerable<T> : IAsyncEnumerable<T>
    {
        public IAsyncEnumerator<T> GetAsyncEnumerator(CancellationToken cancellationToken = default) =>
            new Enumerator();

        private sealed class Enumerator : IAsyncEnumerator<T>
        {
            public T Current => throw new InvalidOperationException();

            public ValueTask<bool> MoveNextAsync() => new(false);

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }

    private sealed class UnusedEmbeddingProvider : IEmbeddingProvider
    {
        public int Dimensions => 1;

        public Task<float[]> EmbedAsync(string text, CancellationToken ct = default) =>
            Task.FromResult(Array.Empty<float>());

        public Task<IReadOnlyList<float[]>> EmbedBatchAsync(
            IReadOnlyList<string> texts, CancellationToken ct = default) =>
            Task.FromResult<IReadOnlyList<float[]>>([]);
    }
}
