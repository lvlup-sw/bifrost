using System.Security.Claims;
using System.Text.Json;

using Microsoft.Extensions.DependencyInjection;

using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

using Strategos.Ontology.Actions;
using Strategos.Ontology.Builder;
using Strategos.Ontology.Configuration;
using Strategos.Ontology.MCP.Hosting;
using Strategos.Ontology.ObjectSets;

namespace Strategos.Ontology.MCP.Hosting.Tests;

/// <summary>
/// An authenticated <c>ontology_action</c> call that omits <c>objectId</c> must not
/// materialize every stored object of that type and must not enter the host action
/// handler once per row. The call is refused before any read, or both the read and
/// the handler entries stop at <see cref="OntologyTraverseTool.RowBudget"/>.
/// </summary>
public sealed class UncappedOntologyActionBatchTests
{
    private const int MaxObjectsPerCall = OntologyTraverseTool.RowBudget;

    private const int StoredObjects = MaxObjectsPerCall + 1;

    [Test]
    public async Task OmittedObjectId_NoRequiredAuthority_DoesNotDispatchEveryRow()
    {
        var harness = await BatchHarness.StartAsync(grantWriter: false);
        try
        {
            var text = await harness.CallActionAsync("note", objectId: null);
            await AssertReachedAuthenticatedTool(text);
            await AssertBounded(harness);
        }
        finally
        {
            await harness.DisposeAsync();
        }
    }

    [Test]
    public async Task OmittedObjectId_WithTypeLevelAuthority_DoesNotEnterHandlerForEveryRow()
    {
        var harness = await BatchHarness.StartAsync(grantWriter: true);
        try
        {
            var text = await harness.CallActionAsync("archive", objectId: null);
            await AssertReachedAuthenticatedTool(text);
            await AssertBounded(harness);
        }
        finally
        {
            await harness.DisposeAsync();
        }
    }

    [Test]
    public async Task OmittedObjectId_WithoutRequiredAuthority_StillDoesNotLoadEveryRow()
    {
        var harness = await BatchHarness.StartAsync(grantWriter: false);
        try
        {
            var text = await harness.CallActionAsync("archive", objectId: null);
            await AssertReachedAuthenticatedTool(text);
            await Assert.That(harness.Handler.EnteredObjectIds.Count).IsEqualTo(0);
            await Assert.That(harness.Store.LastMaterializedCount).IsLessThanOrEqualTo(MaxObjectsPerCall);
            await Assert.That(harness.Store.LastMaterializedCount).IsLessThan(StoredObjects);
        }
        finally
        {
            await harness.DisposeAsync();
        }
    }

    [Test]
    public async Task ExplicitObjectId_DispatchesOnlyThatObject()
    {
        var harness = await BatchHarness.StartAsync(grantWriter: true);
        try
        {
            await harness.CallActionAsync("archive", objectId: "row-0");

            await Assert.That(harness.Store.ExecuteCalls).IsEqualTo(0);
            await Assert.That(harness.Handler.EnteredObjectIds).IsEquivalentTo(new[] { "row-0" });
        }
        finally
        {
            await harness.DisposeAsync();
        }
    }

    [Test]
    public async Task UnauthenticatedCaller_DoesNotReadOrDispatch()
    {
        var harness = await BatchHarness.StartAsync(grantWriter: false, authenticate: false);
        try
        {
            var text = await harness.CallActionAsync("note", objectId: null);

            await Assert.That(text).Contains("authenticated action principal");
            await Assert.That(harness.Store.ExecuteCalls).IsEqualTo(0);
            await Assert.That(harness.Handler.EnteredObjectIds.Count).IsEqualTo(0);
        }
        finally
        {
            await harness.DisposeAsync();
        }
    }

    private static async Task AssertReachedAuthenticatedTool(string text)
    {
        await Assert.That(text).DoesNotContain("authenticated action principal");
        await Assert.That(text).DoesNotContain("missing a value for the required parameter");
    }

    private static async Task AssertBounded(BatchHarness harness)
    {
        await Assert.That(harness.OmittedObjectIdOnWire).IsTrue();
        await Assert.That(harness.Store.LastMaterializedCount).IsLessThanOrEqualTo(MaxObjectsPerCall);
        await Assert.That(harness.Store.LastMaterializedCount).IsLessThan(StoredObjects);
        await Assert.That(harness.Handler.EnteredObjectIds.Count).IsLessThanOrEqualTo(MaxObjectsPerCall);
        await Assert.That(harness.Handler.EnteredObjectIds.Count).IsLessThan(StoredObjects);
    }

    private sealed class BatchHarness : IAsyncDisposable
    {
        private readonly IAsyncDisposable[] _disposables;

        private BatchHarness(
            McpClient client,
            CountingObjectSetProvider store,
            CountingDispatcher handler,
            IAsyncDisposable[] disposables,
            Func<bool> objectIdWasOmitted)
        {
            Client = client;
            Store = store;
            Handler = handler;
            _disposables = disposables;
            _objectIdWasOmitted = objectIdWasOmitted;
        }

        private sealed class Omission
        {
            public bool ObjectIdWasOmitted { get; set; }
        }

        public McpClient Client { get; }

        public CountingObjectSetProvider Store { get; }

        public CountingDispatcher Handler { get; }

        public bool OmittedObjectIdOnWire { get; private set; }

        private readonly Func<bool> _objectIdWasOmitted;

        public static async Task<BatchHarness> StartAsync(bool grantWriter, bool authenticate = true)
        {
            var graphForStore = new OntologyGraphBuilder().AddDomain<BatchDomain>().Build();
            var memory = new InMemoryObjectSetProvider(graphForStore);
            for (var i = 0; i < StoredObjects; i++)
            {
                var id = "row-" + i.ToString();
                memory.Seed(new BatchRow { Id = id }, id, nameof(BatchRow));
            }

            var store = new CountingObjectSetProvider(memory);
            var handler = new CountingDispatcher();
            var omission = new Omission();

            var services = new ServiceCollection();
            services.AddOntology(options =>
            {
                options.AddDomain<BatchDomain>();
                options.AddServiceRegistration(registrations =>
                {
                    registrations.AddSingleton(handler);
                    registrations.AddSingleton<IActionDispatcher>(handler);
                    registrations.AddSingleton<IObjectSetProvider>(store);
                });
            });

            var principal = authenticate ? CreatePrincipal(grantWriter) : null;
            services.AddMcpServer(serverOptions =>
            {
                if (principal is null)
                {
                    return;
                }

                // The HTTP transport copies an authenticated ClaimsPrincipal onto the
                // JSON-RPC message before the tool runs. This in-memory pipe does not,
                // so the test applies that same assignment and nothing else.
                serverOptions.Filters.Request.CallToolFilters.Add(next => async (context, cancellationToken) =>
                {
                    var arguments = context.Params?.Arguments;
                    omission.ObjectIdWasOmitted = arguments is null || !arguments.ContainsKey("objectId");
                    context.User = principal;
                    return await next(context, cancellationToken).ConfigureAwait(false);
                });
            }).AddOntologyTools();

            var provider = services.BuildServiceProvider();
            var serverOptions = provider.GetRequiredService<Microsoft.Extensions.Options.IOptions<McpServerOptions>>().Value;
            var clientToServer = new System.IO.Pipelines.Pipe();
            var serverToClient = new System.IO.Pipelines.Pipe();
            var serverTransport = new StreamServerTransport(
                clientToServer.Reader.AsStream(),
                serverToClient.Writer.AsStream(),
                "ontology-action-batch",
                loggerFactory: null);
            var server = McpServer.Create(serverTransport, serverOptions, loggerFactory: null, serviceProvider: provider);
            _ = server.RunAsync();
            var clientTransport = new StreamClientTransport(
                clientToServer.Writer.AsStream(),
                serverToClient.Reader.AsStream(),
                loggerFactory: null);
            var client = await McpClient.CreateAsync(clientTransport).ConfigureAwait(false);

            return new BatchHarness(
                client,
                store,
                handler,
                [client, server, serverTransport, provider],
                () => omission.ObjectIdWasOmitted);
        }

        public async Task<string> CallActionAsync(string action, string? objectId)
        {
            var arguments = new Dictionary<string, object?>
            {
                ["objectType"] = nameof(BatchRow),
                ["action"] = action,
                ["request"] = JsonSerializer.SerializeToElement(new { reason = "check" }),
            };
            if (objectId is not null)
            {
                arguments["objectId"] = objectId;
            }

            var result = await Client.CallToolAsync("ontology_action", arguments).ConfigureAwait(false);
            if (objectId is null)
            {
                OmittedObjectIdOnWire = _objectIdWasOmitted();
            }

            return string.Concat(result.Content.OfType<TextContentBlock>().Select(block => block.Text));
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var disposable in _disposables)
            {
                await disposable.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private static ClaimsPrincipal CreatePrincipal(bool grantWriter)
    {
        var claims = new List<Claim>
        {
            new(ActionPrincipalClaimTypes.PrincipalType, "User"),
            new(ClaimTypes.NameIdentifier, "user-1"),
        };
        if (grantWriter)
        {
            claims.Add(new Claim(ActionPrincipalClaimTypes.Authority, "writer"));
        }

        return new ClaimsPrincipal(new ClaimsIdentity(claims, authenticationType: "test"));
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

        public async Task<ObjectSetResult<T>> ExecuteAsync<T>(ObjectSetExpression expression, CancellationToken ct = default)
            where T : class
        {
            ExecuteCalls++;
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
                row.Action("note").Description("Record a note");
                row.Action("archive").Description("Archive the row").RequiresAuthority("writer");
            });
        }
    }
}
