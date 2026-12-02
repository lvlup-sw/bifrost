using System.IO.Pipelines;
using System.Security.Claims;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

using Strategos.Ontology.Actions;
using Strategos.Ontology.Builder;
using Strategos.Ontology.Configuration;
using Strategos.Ontology.Descriptors;
using Strategos.Ontology.Events;
using Strategos.Ontology.MCP.Hosting;
using Strategos.Ontology.ObjectSets;
using Strategos.Ontology.Query;

namespace Strategos.Ontology.MCP.Hosting.Tests;

/// <summary>
/// Hard property, link, and custom preconditions must fail closed before the inner action runs.
/// A caller-supplied request body cannot stand in for authoritative facts, and a later fact
/// read cannot overrule an earlier unsatisfied or unknown result for the same target.
/// </summary>
public sealed class HardPreconditionDispatchBypassTests
{
    private const string Denial = "hard requirements were unsatisfied or indeterminate";

    private const string ClosedId = "closed-1";

    private const string OpenId = "open-1";

    [Test]
    public async Task Dispatcher_DefaultOptions_UnsatisfiedProperty_DoesNotMutate()
    {
        await using var harness = await Harness.StartAsync();
        harness.Facts.FirstThen(ClosedId, AccountFactScript.Closed(), AccountFactScript.Open());

        var result = await harness.Dispatcher.DispatchAsync(
            Context("Relate", ClosedId),
            SpoofedRequest());

        await AssertDeniedWithoutMutation(harness, result);
    }

    [Test]
    public async Task Dispatcher_DefaultOptions_UnsatisfiedLink_DoesNotMutate()
    {
        await using var harness = await Harness.StartAsync();

        var result = await harness.Dispatcher.DispatchAsync(
            Context("AttachOwner", ClosedId),
            SpoofedRequest());

        await AssertDeniedWithoutMutation(harness, result);
    }

    [Test]
    public async Task Dispatcher_DefaultOptions_MissingLinkFact_DoesNotMutate()
    {
        await using var harness = await Harness.StartAsync();
        harness.Facts.Always(ClosedId, AccountFactScript.ClosedWithoutLink());

        var result = await harness.Dispatcher.DispatchAsync(
            Context("AttachOwner", ClosedId),
            SpoofedRequest());

        await AssertDeniedWithoutMutation(harness, result);
    }

    [Test]
    public async Task Dispatcher_DefaultOptions_UnsatisfiedCustomPredicate_DoesNotMutate()
    {
        await using var harness = await Harness.StartAsync();

        var result = await harness.Dispatcher.DispatchAsync(
            Context("Approve", ClosedId),
            SpoofedRequest());

        await AssertDeniedWithoutMutation(harness, result);
    }

    [Test]
    public async Task Dispatcher_DefaultOptions_NullFacts_DoesNotMutate()
    {
        await using var harness = await Harness.StartAsync();
        harness.Facts.Always(ClosedId, null);

        var result = await harness.Dispatcher.DispatchAsync(
            Context("Relate", ClosedId),
            SpoofedRequest());

        await AssertDeniedWithoutMutation(harness, result);
    }

    [Test]
    public async Task Dispatcher_DefaultOptions_MissingFactResolver_DoesNotMutate()
    {
        await using var harness = await Harness.StartAsync(includeFactResolver: false);

        var result = await harness.Dispatcher.DispatchAsync(
            Context("Relate", ClosedId),
            SpoofedRequest());

        await AssertDeniedWithoutMutation(harness, result);
    }

    [Test]
    public async Task Dispatcher_SatisfiedProperty_MutatesOnlyThatObject()
    {
        await using var harness = await Harness.StartAsync();

        var result = await harness.Dispatcher.DispatchAsync(
            Context("Relate", OpenId),
            SpoofedRequest());

        await Assert.That(string.Join(',', harness.Log.Mutations)).IsEqualTo(OpenId);
        await Assert.That(result.IsSuccess).IsTrue();
    }

    [Test]
    public async Task Dispatcher_SoftPrecondition_DoesNotBlock()
    {
        await using var harness = await Harness.StartAsync();

        var result = await harness.Dispatcher.DispatchAsync(
            Context("Advise", ClosedId),
            SpoofedRequest());

        await Assert.That(string.Join(',', harness.Log.Mutations)).IsEqualTo(ClosedId);
        await Assert.That(result.IsSuccess).IsTrue();
    }

    [Test]
    public async Task Dispatcher_ExplicitOptOut_SkipsNonRelationHardPrecondition()
    {
        await using var harness = await Harness.StartAsync();

        var result = await harness.Dispatcher.DispatchAsync(
            Context("Relate", ClosedId, new ActionDispatchOptions { EnforcePreconditions = false }),
            SpoofedRequest());

        await Assert.That(string.Join(',', harness.Log.Mutations)).IsEqualTo(ClosedId);
        await Assert.That(result.IsSuccess).IsTrue();
    }

    [Test]
    public async Task Dispatcher_RelationPrecondition_StillBlocksWithoutGeneralEnforcement()
    {
        await using var harness = await Harness.StartAsync();

        var result = await harness.Dispatcher.DispatchAsync(
            Context("Transfer", ClosedId),
            SpoofedRequest());

        await AssertDeniedWithoutMutation(harness, result);
    }

    [Test]
    public async Task McpSingle_UnsatisfiedProperty_DoesNotMutate()
    {
        await using var harness = await Harness.StartAsync(mcp: true);
        harness.Facts.FirstThen(ClosedId, AccountFactScript.Closed(), AccountFactScript.Open());

        var result = await CallAsync(harness, "Relate", ClosedId);

        await AssertDeniedWithoutMutation(harness, result);
    }

    [Test]
    public async Task McpSingle_UnsatisfiedLink_DoesNotMutate()
    {
        await using var harness = await Harness.StartAsync(mcp: true);

        var result = await CallAsync(harness, "AttachOwner", ClosedId);

        await AssertDeniedWithoutMutation(harness, result);
    }

    [Test]
    public async Task McpSingle_NullFacts_DoesNotMutate()
    {
        await using var harness = await Harness.StartAsync(mcp: true);
        harness.Facts.Always(ClosedId, null);

        var result = await CallAsync(harness, "Relate", ClosedId);

        await AssertDeniedWithoutMutation(harness, result);
    }

    [Test]
    public async Task McpBatch_MutatesOnlyTheObjectWhoseHardPreconditionHolds()
    {
        await using var harness = await Harness.StartAsync(mcp: true);

        var result = await CallAsync(harness, "Relate", objectId: null);

        await Assert.That(string.Join(',', harness.Log.Mutations)).IsEqualTo(OpenId);
        await Assert.That(Payload(result)).Contains(Denial);
        await Assert.That(harness.ServerRun!.IsFaulted).IsFalse();
    }

    [Test]
    public async Task ObjectSetApply_UnsatisfiedProperty_DoesNotMutate()
    {
        await using var harness = await Harness.StartAsync();
        harness.Facts.FirstThen(ClosedId, AccountFactScript.Closed(), AccountFactScript.Open());

        var results = await harness.Accounts
            .Where(account => account.Id == ClosedId)
            .ApplyAsync(Principal(), "Relate", SpoofedRequest());

        await Assert.That(harness.Log.Mutations).Count().IsEqualTo(0);
        await Assert.That(results.Single().IsSuccess).IsFalse();
        await Assert.That(results.Single().Error).Contains(Denial);
    }

    [Test]
    public async Task ObjectSetApply_UnsatisfiedLink_DoesNotMutate()
    {
        await using var harness = await Harness.StartAsync();

        var results = await harness.Accounts
            .Where(account => account.Id == ClosedId)
            .ApplyAsync(Principal(), "AttachOwner", SpoofedRequest());

        await Assert.That(harness.Log.Mutations).Count().IsEqualTo(0);
        await Assert.That(results.Single().IsSuccess).IsFalse();
        await Assert.That(results.Single().Error).Contains(Denial);
    }

    [Test]
    public async Task ObjectSetApply_MutatesOnlyTheObjectWhoseHardPreconditionHolds()
    {
        await using var harness = await Harness.StartAsync();

        var results = await harness.Accounts.ApplyAsync(Principal(), "Relate", SpoofedRequest());

        await Assert.That(string.Join(',', harness.Log.Mutations)).IsEqualTo(OpenId);
        await Assert.That(results.Single(result => !result.IsSuccess).Error).Contains(Denial);
    }

    private static async Task AssertDeniedWithoutMutation(Harness harness, ActionResult result)
    {
        await Assert.That(string.Join(',', harness.Log.Mutations)).IsEqualTo(string.Empty);
        await Assert.That(result.IsSuccess).IsFalse();
        await Assert.That(result.Error).Contains(Denial);
    }

    private static async Task AssertDeniedWithoutMutation(Harness harness, CallToolResult result)
    {
        await Assert.That(string.Join(',', harness.Log.Mutations)).IsEqualTo(string.Empty);
        await Assert.That(Payload(result)).Contains(Denial);
        await Assert.That(harness.ServerRun!.IsFaulted).IsFalse();
    }

    private static async Task<CallToolResult> CallAsync(Harness harness, string action, string? objectId)
    {
        var arguments = new Dictionary<string, object?>
        {
            ["objectType"] = nameof(LedgerAccount),
            ["action"] = action,
            ["domain"] = "ledger",
            ["request"] = SpoofedRequest(),
        };
        if (objectId is not null)
        {
            arguments["objectId"] = objectId;
        }

        return await harness.Client!.CallToolAsync("ontology_action", arguments);
    }

    private static ActionContext Context(string action, string objectId, ActionDispatchOptions? options = null) =>
        new(Principal(), "ledger", nameof(LedgerAccount), objectId, action, options);

    private static ActionPrincipal Principal() => new("User", "user-1");

    private static Dictionary<string, object?> SpoofedRequest() => new()
    {
        ["status"] = "Open",
        ["owner"] = true,
    };

    private static string Payload(CallToolResult result)
    {
        var text = string.Concat(result.Content.OfType<TextContentBlock>().Select(block => block.Text));
        var structured = result.StructuredContent?.GetRawText() ?? string.Empty;
        return text + structured;
    }

    private static ClaimsPrincipal AuthenticatedCaller() =>
        new(new ClaimsIdentity(
            [
                new Claim(ClaimTypes.NameIdentifier, "user-1"),
                new Claim(ActionPrincipalClaimTypes.PrincipalType, "User"),
            ],
            authenticationType: "test"));

    private sealed class Harness : IAsyncDisposable
    {
        private readonly ServiceProvider provider;
        private readonly IAsyncDisposable[] disposables;

        private Harness(
            ServiceProvider provider,
            MutationLog log,
            AccountFactScript facts,
            McpClient? client,
            Task? serverRun,
            IAsyncDisposable[] disposables)
        {
            this.provider = provider;
            Log = log;
            Facts = facts;
            Client = client;
            ServerRun = serverRun;
            this.disposables = disposables;
        }

        public MutationLog Log { get; }

        public AccountFactScript Facts { get; }

        public McpClient? Client { get; }

        public Task? ServerRun { get; }

        public IActionDispatcher Dispatcher => provider.GetRequiredService<IActionDispatcher>();

        public ObjectSet<LedgerAccount> Accounts =>
            provider.GetRequiredService<IOntologyQuery>().GetObjectSet<LedgerAccount>(nameof(LedgerAccount));

        public static async Task<Harness> StartAsync(bool includeFactResolver = true, bool mcp = false)
        {
            var facts = new AccountFactScript();
            facts.Always(ClosedId, AccountFactScript.Closed());
            facts.Always(OpenId, AccountFactScript.Open());
            var log = new MutationLog();
            var services = new ServiceCollection();
            services.AddSingleton(facts);
            services.AddSingleton(log);
            services.AddSingleton(sp => new InMemoryObjectSetProvider(sp.GetRequiredService<OntologyGraph>()));
            services.AddSingleton<IObjectSetProvider>(sp => sp.GetRequiredService<InMemoryObjectSetProvider>());
            services.AddSingleton<IEventStreamProvider, SilentEventStream>();
            services.AddOntology(options =>
            {
                options.AddDomain<LedgerOntology>();
                options.UseActionDispatcher<RecordingActionDispatcher>();
                if (includeFactResolver)
                {
                    options.UseActionFactResolver<LedgerFactResolver>();
                }

                options.AddCustomActionPredicateEvaluator<DenyingCreditEvaluator>();
            });

            if (mcp)
            {
                services.AddMcpServer()
                    .WithRequestFilters(filters => filters.AddCallToolFilter(next => (context, cancellationToken) =>
                    {
                        // StreamableHttpHandler.ReadJsonRpcMessageAsync copies HttpContext.User onto the
                        // JSON-RPC message when that principal is authenticated. This pipe transport has no
                        // HTTP user, so the filter assigns the same authenticated principal before the tool.
                        context.User = AuthenticatedCaller();
                        return next(context, cancellationToken);
                    }))
                    .AddOntologyTools();
            }

            var provider = services.BuildServiceProvider();
            var sets = provider.GetRequiredService<InMemoryObjectSetProvider>();
            sets.Seed(new LedgerAccount { Id = ClosedId, Status = "Closed" }, "closed account");
            sets.Seed(new LedgerAccount { Id = OpenId, Status = "Open" }, "open account");

            if (!mcp)
            {
                return new Harness(provider, log, facts, client: null, serverRun: null, [provider]);
            }

            var serverOptions = provider.GetRequiredService<IOptions<McpServerOptions>>().Value;
            var clientToServer = new Pipe();
            var serverToClient = new Pipe();
            var serverTransport = new StreamServerTransport(
                clientToServer.Reader.AsStream(),
                serverToClient.Writer.AsStream(),
                serverName: "ontology-precondition-test",
                loggerFactory: null);
            var server = McpServer.Create(
                serverTransport,
                serverOptions,
                loggerFactory: null,
                serviceProvider: provider);
            var serverRun = server.RunAsync();
            var clientTransport = new StreamClientTransport(
                serverInput: clientToServer.Writer.AsStream(),
                serverOutput: serverToClient.Reader.AsStream(),
                loggerFactory: null);
            var client = await McpClient.CreateAsync(clientTransport);
            return new Harness(
                provider,
                log,
                facts,
                client,
                serverRun,
                [client, server, serverTransport, provider]);
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var disposable in disposables)
            {
                await disposable.DisposeAsync();
            }
        }
    }
}

/// <summary>Authoritative facts for one action target, keyed by the id the dispatcher asks for.</summary>
public sealed class AccountFactScript
{
    private readonly Dictionary<string, Queue<ActionFacts?>> scripted = new(StringComparer.Ordinal);
    private readonly Dictionary<string, ActionFacts?> sticky = new(StringComparer.Ordinal);

    public void Always(string objectId, ActionFacts? facts)
    {
        scripted.Remove(objectId);
        sticky[objectId] = facts;
    }

    public void FirstThen(string objectId, ActionFacts? first, ActionFacts? thereafter)
    {
        scripted[objectId] = new Queue<ActionFacts?>([first]);
        sticky[objectId] = thereafter;
    }

    public ActionFacts? Next(string objectId)
    {
        if (scripted.TryGetValue(objectId, out var queued) && queued.Count > 0)
        {
            return queued.Dequeue();
        }

        if (sticky.TryGetValue(objectId, out var facts))
        {
            return facts;
        }

        // An id the caller did not name is a different object. Its facts must not
        // satisfy a check for the target that was actually dispatched.
        return Open();
    }

    public static ActionFacts Open() => Facts("Open", owner: true);

    public static ActionFacts Closed() => Facts("Closed", owner: false);

    public static ActionFacts ClosedWithoutLink() => new(
        properties: [KeyValuePair.Create("Status", PredicateLiteral.String("Closed"))]);

    private static ActionFacts Facts(string status, bool owner) => new(
        properties: [KeyValuePair.Create("Status", PredicateLiteral.String(status))],
        links: [KeyValuePair.Create("Owner", owner)]);
}

/// <summary>Records object ids the inner action handler mutated.</summary>
public sealed class MutationLog
{
    public List<string> Mutations { get; } = [];
}

/// <summary>Inner handler that records the target id before reporting success.</summary>
public sealed class RecordingActionDispatcher(MutationLog log) : IActionDispatcher
{
    public Task<ActionResult> DispatchAsync(ActionContext context, object request, CancellationToken ct = default)
    {
        log.Mutations.Add(context.ObjectId);
        return Task.FromResult(new ActionResult(true, Result: context.ObjectId));
    }
}

/// <summary>Returns the scripted facts for the object id on the action context.</summary>
public sealed class LedgerFactResolver(AccountFactScript script) : IActionFactResolver
{
    public ValueTask<ActionFacts?> ResolveAsync(ActionContext context, CancellationToken ct = default) =>
        ValueTask.FromResult(script.Next(context.ObjectId));
}

/// <summary>Hard custom predicate that is unsatisfied for every target.</summary>
public sealed class DenyingCreditEvaluator : ICustomActionPredicateEvaluator
{
    public string EvaluatorKey => "credit-check";

    public ValueTask<PredicateTruthValue> EvaluateAsync(
        CustomActionPredicateContext context,
        CancellationToken ct = default) =>
        ValueTask.FromResult(PredicateTruthValue.Unsatisfied);
}

/// <summary>Ledger domain whose relate and attach actions are guarded by hard state.</summary>
public sealed class LedgerOntology : DomainOntology
{
    public override string DomainName => "ledger";

    protected override void Define(IOntologyBuilder builder)
    {
        builder.Object<Counterparty>(counterparty =>
        {
            counterparty.Key(item => item.Id);
        });

        builder.Object<LedgerAccount>(account =>
        {
            account.Key(item => item.Id);
            account.Property(item => item.Status);
            account.HasOne<Counterparty>("Owner");
            account.Action("Relate").Requires(item => item.Status == "Open");
            account.Action("AttachOwner").RequiresLink("Owner");
            account.Action("Approve").Requires(ActionPredicate.Custom("credit-check"));
            account.Action("Advise").RequiresSoft(item => item.Status == "Open");
            account.Action("Transfer").Requires(ActionPredicate.RelationHolds("owner"));
        });
    }
}

/// <summary>Account row. <see cref="ToString"/> is the id the batch tool copies onto the action context.</summary>
public sealed class LedgerAccount
{
    public string Id { get; init; } = string.Empty;

    public string Status { get; init; } = string.Empty;

    public override string ToString() => Id;
}

/// <summary>Link target for the owner precondition.</summary>
public sealed class Counterparty
{
    public string Id { get; init; } = string.Empty;
}

/// <summary>Event stream required to construct an object set. Action tests never read it.</summary>
public sealed class SilentEventStream : IEventStreamProvider
{
    public IAsyncEnumerable<OntologyEvent> QueryEventsAsync(EventQuery query, CancellationToken ct = default) =>
        AsyncEnumerable.Empty<OntologyEvent>();
}
