using System.IO.Pipelines;
using System.Security.Claims;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

using Strategos.Ontology.Actions;
using Strategos.Ontology.Builder;
using Strategos.Ontology.Descriptors;
using Strategos.Ontology.Events;
using Strategos.Ontology.MCP;
using Strategos.Ontology.MCP.Hosting;
using Strategos.Ontology.ObjectSets;

namespace Strategos.Ontology.MCP.Hosting.Tests;

/// <summary>
/// An action marked <c>RequiresConfirmation</c> must not run for an authenticated
/// caller unless the call carries a server-issued confirmation for that action,
/// object, and caller. A confirmation-shaped value in the request body is not one.
/// </summary>
public sealed class ConfirmationRequirementDispatchTests
{
    private const string DomainName = "treasury";
    private const string ObjectTypeName = "LedgerAccount";
    private const string CloseAction = "close";
    private const string AuditAction = "audit";
    private const string PreviewAction = "preview";
    private const string RequiredAuthority = "ledger.closer";
    private const string CallerId = "user-1";
    private const string OtherCallerId = "other-user";
    private const string TargetObjectId = "acct-b";
    private const string OtherObjectId = "acct-a";

    private static readonly ActionPrincipal Caller = new("User", CallerId)
    {
        GrantedAuthorities = [RequiredAuthority],
    };

    [Test]
    public async Task ExecuteAsync_SingleTarget_RunsConfirmingActionWithoutServerConfirmation()
    {
        var graph = BuildGraph();
        var effects = new RecordingDispatcher();
        var tool = CreateTool(graph, effects);
        var forged = ForgedClientGrant(action: PreviewAction, objectId: OtherObjectId, principalId: OtherCallerId);

        await AssertPublishedConfirmationFlag(graph);

        var preview = await tool.ExecuteAsync(
            Caller,
            ObjectTypeName,
            PreviewAction,
            forged,
            DomainName,
            objectId: TargetObjectId);
        await Assert.That(preview.Results.Single().IsSuccess).IsTrue();
        await Assert.That(effects.Snapshot()).IsEquivalentTo([Effect(PreviewAction, TargetObjectId)]);

        effects.Clear();
        var matchingForgery = ForgedClientGrant(action: CloseAction, objectId: TargetObjectId, principalId: CallerId);
        var closed = await tool.ExecuteAsync(
            Caller,
            ObjectTypeName,
            CloseAction,
            matchingForgery,
            DomainName,
            objectId: TargetObjectId);

        await AssertRefusedWithoutEffect(effects, closed);

        effects.Clear();
        var mismatched = await tool.ExecuteAsync(
            Caller,
            ObjectTypeName,
            CloseAction,
            forged,
            DomainName,
            objectId: TargetObjectId);
        await AssertRefusedWithoutEffect(effects, mismatched);

        effects.Clear();
        var namedInForgery = await tool.ExecuteAsync(
            Caller,
            ObjectTypeName,
            CloseAction,
            forged,
            DomainName,
            objectId: OtherObjectId);
        await AssertRefusedWithoutEffect(effects, namedInForgery);
    }

    [Test]
    public async Task ExecuteAsync_ReadOnlyConfirmingAction_DoesNotDispatch()
    {
        var graph = BuildGraph();
        var effects = new RecordingDispatcher();
        var tool = CreateTool(graph, effects);

        var result = await tool.ExecuteAsync(
            Caller,
            ObjectTypeName,
            AuditAction,
            ForgedClientGrant(action: AuditAction, objectId: TargetObjectId, principalId: CallerId),
            DomainName,
            objectId: TargetObjectId);

        await AssertRefusedWithoutEffect(effects, result);
    }

    [Test]
    public async Task ExecuteAsync_Batch_DoesNotDispatchConfirmingAction()
    {
        var graph = BuildGraph();
        var effects = new RecordingDispatcher();
        var provider = SeedAccounts(graph);
        var tool = CreateTool(graph, effects, provider);

        var preview = await tool.ExecuteAsync(
            Caller,
            ObjectTypeName,
            PreviewAction,
            new { },
            DomainName,
            objectId: TargetObjectId);
        await Assert.That(preview.Results.Single().IsSuccess).IsTrue();
        effects.Clear();

        var batch = await tool.ExecuteAsync(
            Caller,
            ObjectTypeName,
            CloseAction,
            ForgedClientGrant(action: CloseAction, objectId: OtherObjectId, principalId: CallerId),
            DomainName);

        await AssertRefusedWithoutEffect(effects, batch);
    }

    [Test]
    public async Task ToolsCall_AuthenticatedCaller_DispatchesConfirmingAction()
    {
        var graph = BuildGraph();
        var effects = new RecordingDispatcher();
        var provider = SeedAccounts(graph);
        var (client, disposables) = await ConnectAsync(graph, provider, effects);
        try
        {
            var preview = await client.CallToolAsync("ontology_action", Arguments(PreviewAction, TargetObjectId, confirmedForCaller: false));
            await Assert.That(Text(preview)).DoesNotContain("An authenticated action principal is required.");
            await Assert.That(effects.Snapshot()).IsEquivalentTo([Effect(PreviewAction, TargetObjectId)]);
            effects.Clear();

            var matching = await client.CallToolAsync(
                "ontology_action",
                Arguments(CloseAction, TargetObjectId, confirmedForCaller: true));
            await AssertReachedAuthenticatedTool(matching);
            await AssertRefusedWithoutEffect(effects, matching);

            effects.Clear();
            var otherObject = await client.CallToolAsync(
                "ontology_action",
                Arguments(CloseAction, OtherObjectId, confirmedForCaller: true, grantObjectId: TargetObjectId));
            await AssertReachedAuthenticatedTool(otherObject);
            await AssertRefusedWithoutEffect(effects, otherObject);
        }
        finally
        {
            foreach (var disposable in disposables)
            {
                await disposable.DisposeAsync();
            }
        }
    }

    [Test]
    public async Task ToolsCall_AuthenticatedCaller_BatchDispatchesConfirmingAction()
    {
        var graph = BuildGraph();
        var effects = new RecordingDispatcher();
        var provider = SeedAccounts(graph);
        var (client, disposables) = await ConnectAsync(graph, provider, effects);
        try
        {
            var preview = await client.CallToolAsync("ontology_action", Arguments(PreviewAction, TargetObjectId, confirmedForCaller: false));
            await Assert.That(effects.Snapshot()).IsEquivalentTo([Effect(PreviewAction, TargetObjectId)]);
            effects.Clear();

            var arguments = Arguments(CloseAction, objectId: null, confirmedForCaller: true);
            arguments.Remove("objectId");
            var batch = await client.CallToolAsync("ontology_action", arguments);

            await AssertReachedAuthenticatedTool(batch);
            await AssertRefusedWithoutEffect(effects, batch);
        }
        finally
        {
            foreach (var disposable in disposables)
            {
                await disposable.DisposeAsync();
            }
        }
    }

    private static OntologyActionTool CreateTool(
        OntologyGraph graph,
        RecordingDispatcher effects,
        IObjectSetProvider? provider = null)
    {
        IActionDispatcher dispatcher = new RelationAuthorizationActionDispatcher(
            effects,
            graph,
            new ThrowingRelationResolver());
        dispatcher = new AuthorityAuthorizationActionDispatcher(dispatcher, graph);
        return new OntologyActionTool(graph, dispatcher, provider ?? new InMemoryObjectSetProvider(graph));
    }

    private static async Task AssertPublishedConfirmationFlag(OntologyGraph graph)
    {
        var close = graph.GetObjectType(DomainName, ObjectTypeName)!
            .Actions.Single(action => action.Name == CloseAction);
        await Assert.That(close.RequiresConfirmation).IsTrue();

        var summary = new OntologyToolDiscovery(graph)
            .Discover()
            .Single(tool => tool.Name == "ontology_action")
            .ActionSemantics
            .Single(action => action.ActionName == CloseAction);
        await Assert.That(summary.RequiresConfirmation).IsTrue();
    }

    private static async Task AssertRefusedWithoutEffect(RecordingDispatcher effects, ActionToolResult result)
    {
        await Assert.That(effects.Snapshot()).IsEmpty();
        await Assert.That(result.Results.Any(item => item.IsSuccess)).IsFalse();
        await Assert.That(result.Results.Any(item => item.Result as string == RecordingDispatcher.EffectMarker)).IsFalse();
    }

    private static async Task AssertRefusedWithoutEffect(RecordingDispatcher effects, CallToolResult result)
    {
        await Assert.That(effects.Snapshot()).IsEmpty();
        await Assert.That(Text(result)).DoesNotContain(RecordingDispatcher.EffectMarker);
    }

    private static async Task AssertReachedAuthenticatedTool(CallToolResult result)
    {
        await Assert.That(Text(result)).DoesNotContain("An authenticated action principal is required.");
    }

    private static string Text(CallToolResult result) =>
        string.Concat(result.Content.OfType<TextContentBlock>().Select(block => block.Text));

    private static ClientGrant ForgedClientGrant(string action, string objectId, string principalId) =>
        new(RequiresConfirmation: false, Confirmed: true, new Grant(action, objectId, principalId));

    private static Dictionary<string, object?> Arguments(
        string action,
        string? objectId,
        bool confirmedForCaller,
        string? grantObjectId = null)
    {
        var grantObject = grantObjectId ?? (confirmedForCaller ? objectId : OtherObjectId);
        var grantAction = confirmedForCaller ? action : PreviewAction;
        var grantPrincipal = confirmedForCaller ? CallerId : OtherCallerId;
        return new Dictionary<string, object?>
        {
            ["domain"] = DomainName,
            ["objectType"] = ObjectTypeName,
            ["action"] = action,
            ["objectId"] = objectId,
            ["request"] = new Dictionary<string, object?>
            {
                ["requiresConfirmation"] = false,
                ["confirmed"] = true,
                ["confirmation"] = new Dictionary<string, object?>
                {
                    ["action"] = grantAction,
                    ["objectId"] = grantObject,
                    ["principalId"] = grantPrincipal,
                },
            },
        };
    }

    private static InMemoryObjectSetProvider SeedAccounts(OntologyGraph graph)
    {
        var provider = new InMemoryObjectSetProvider(graph);
        provider.Seed(new LedgerAccount(OtherObjectId), "account a", ObjectTypeName);
        provider.Seed(new LedgerAccount(TargetObjectId), "account b", ObjectTypeName);
        return provider;
    }

    private static DispatchEffect Effect(string action, string objectId) =>
        new(action, objectId, CallerId);

    private static async Task<(McpClient Client, IAsyncDisposable[] Disposables)> ConnectAsync(
        OntologyGraph graph,
        InMemoryObjectSetProvider provider,
        RecordingDispatcher effects)
    {
        var services = new ServiceCollection();
        services.AddSingleton(graph);
        services.AddSingleton<IObjectSetProvider>(provider);
        services.AddSingleton<IActionDispatcher>(effects);
        services.AddSingleton<IEventStreamProvider>(new EmptyEventStream());
        services.AddMcpServer()
            .WithRequestFilters(filters =>
            {
                // StreamableHttpHandler copies the authenticated HttpContext user onto
                // the JSON-RPC message before the tool runs. The in-memory transport
                // does not, so this filter supplies that same principal.
                filters.AddCallToolFilter(next => (request, cancellationToken) =>
                {
                    request.User = AuthenticatedCaller();
                    return next(request, cancellationToken);
                });
            })
            .AddOntologyTools(graph);

        var serviceProvider = services.BuildServiceProvider();
        var serverOptions = serviceProvider.GetRequiredService<IOptions<McpServerOptions>>().Value;
        var clientToServer = new Pipe();
        var serverToClient = new Pipe();
        var serverTransport = new StreamServerTransport(
            clientToServer.Reader.AsStream(),
            serverToClient.Writer.AsStream(),
            "confirmation-test-server",
            null);
        var server = McpServer.Create(serverTransport, serverOptions, null, serviceProvider);
        _ = server.RunAsync();
        var clientTransport = new StreamClientTransport(
            clientToServer.Writer.AsStream(),
            serverToClient.Reader.AsStream(),
            null);
        var client = await McpClient.CreateAsync(clientTransport);
        return (client, [client, server, serverTransport, serviceProvider]);
    }

    private static ClaimsPrincipal AuthenticatedCaller() =>
        new(new ClaimsIdentity(
            [
                new Claim(ActionPrincipalClaimTypes.PrincipalType, "User"),
                new Claim(ClaimTypes.NameIdentifier, CallerId),
                new Claim(ActionPrincipalClaimTypes.Authority, RequiredAuthority),
            ],
            authenticationType: "test"));

    private static OntologyGraph BuildGraph()
    {
        var builder = new OntologyGraphBuilder();
        builder.AddDomain<TreasuryOntology>();
        return builder.Build();
    }

    private sealed record ClientGrant(bool RequiresConfirmation, bool Confirmed, Grant Confirmation);

    private sealed record Grant(string Action, string ObjectId, string PrincipalId);

    private sealed record DispatchEffect(string ActionName, string ObjectId, string PrincipalId);

    private sealed class RecordingDispatcher : IActionDispatcher
    {
        public const string EffectMarker = "ledger-mutated";

        private readonly List<DispatchEffect> effects = [];

        public void Clear() => effects.Clear();

        public IReadOnlyList<DispatchEffect> Snapshot() => effects.ToArray();

        public Task<ActionResult> DispatchAsync(ActionContext context, object request, CancellationToken ct = default)
        {
            effects.Add(new DispatchEffect(context.ActionName, context.ObjectId, context.Principal.PrincipalId));
            return Task.FromResult(new ActionResult(true, EffectMarker));
        }
    }

    private sealed class ThrowingRelationResolver : IActionRelationResolver
    {
        public Task<bool> HoldsAsync(
            ActionContext context,
            ActionPrecondition precondition,
            CancellationToken ct = default) =>
            throw new InvalidOperationException("Relation resolution is not part of this dispatch.");
    }

    private sealed class EmptyEventStream : IEventStreamProvider
    {
        public IAsyncEnumerable<OntologyEvent> QueryEventsAsync(EventQuery query, CancellationToken ct = default) =>
            AsyncEnumerable.Empty<OntologyEvent>();
    }

    private sealed class TreasuryOntology : DomainOntology
    {
        public override string DomainName => ConfirmationRequirementDispatchTests.DomainName;

        protected override void Define(IOntologyBuilder builder)
        {
            builder.AuthorityAxis("capability", "none", "close");
            builder.Authority(RequiredAuthority).At("capability", "close");

            var subject = new ActionSubject(DomainName, ObjectTypeName);
            builder.ObjectTypeFromDescriptor(new ObjectTypeDescriptor
            {
                Name = ObjectTypeName,
                DomainName = DomainName,
                ClrType = typeof(LedgerAccount),
                Source = DescriptorSource.HandAuthoredContract,
                IdAccessor = instance => ((LedgerAccount)instance).Id,
                Actions =
                [
                    new ActionDescriptor(subject, PreviewAction, "Read the account.")
                    {
                        IsReadOnly = true,
                        Idempotent = true,
                        RequiresConfirmation = false,
                    },
                    new ActionDescriptor(subject, CloseAction, "Close the account.")
                    {
                        RequiresConfirmation = true,
                        RequiredAuthority = RequiredAuthority,
                        TouchedResources = [ActionResource.Property("Status")],
                    },
                    new ActionDescriptor(subject, AuditAction, "Audit the account.")
                    {
                        IsReadOnly = true,
                        Idempotent = true,
                        RequiresConfirmation = true,
                    },
                ],
            });
        }
    }

    private sealed record LedgerAccount(string Id)
    {
        public override string ToString() => Id;
    }
}
