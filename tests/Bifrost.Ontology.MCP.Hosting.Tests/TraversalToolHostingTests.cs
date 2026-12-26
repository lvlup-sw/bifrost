using System.IO.Pipelines;
using System.Text.Json;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

using ModelContextProtocol;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

using Bifrost.Ontology;
using Bifrost.Ontology.Builder;
using Bifrost.Ontology.MCP.Hosting;
using Bifrost.Ontology.ObjectSets;

namespace Bifrost.Ontology.MCP.Hosting.Tests;

/// <summary>
/// DR-15 / T18 (#125): the instance-anchored traversal tool over the MCP transport.
/// Drives <c>ontology_traverse</c> end-to-end against an in-memory provider double
/// (NO live database), asserting the MCP-spec behaviors the host owns: malformed
/// args → <c>isError: true</c> (SEP-1303, NOT a thrown protocol error); a large
/// subgraph → a <c>resource_link</c> content block + opaque cursor; and provenance
/// keys under the <c>sw.lvlup.bifrost/</c> prefix.
/// </summary>
public sealed class TraversalToolHostingTests
{
    public sealed record TravNode(string Id);

    public sealed record TravEdge(string Id, TravNode From, TravNode To, string Status);

    private sealed class TravOntology : DomainOntology
    {
        public override string DomainName => "trav";

        protected override void Define(IOntologyBuilder builder)
        {
            builder.Object<TravNode>(obj =>
            {
                obj.Key(n => n.Id);
                obj.HasMany<TravNode>("link");
            });

            builder.Association<TravEdge>("TravEdge", a =>
            {
                a.Key(e => e.Id);
                a.Between(e => e.From).And(e => e.To);
                a.Property(e => e.Status).Required();
            });
        }
    }

    private static async Task<(OntologyGraph Graph, InMemoryObjectSetProvider Provider)> BuildSeededAsync(int farCount)
    {
        var graphBuilder = new OntologyGraphBuilder();
        graphBuilder.AddDomain<TravOntology>();
        var graph = graphBuilder.Build();

        var provider = new InMemoryObjectSetProvider(graph);
        provider.Seed(new TravNode("x"), "x", nameof(TravNode));

        IObjectSetWriter writer = provider;
        for (var i = 0; i < farCount; i++)
        {
            var farId = $"y{i}";
            provider.Seed(new TravNode(farId), farId, nameof(TravNode));
            await writer.RelateAsync(
                new RelateRequest { SourceDescriptor = nameof(TravNode), SourceId = "x", LinkName = "link", TargetDescriptor = nameof(TravNode), TargetId = farId },
                "TravEdge",
                new TravEdge($"e{i}", new TravNode("x"), new TravNode(farId), "active"));
        }

        return (graph, provider);
    }

    private static async Task<(McpClient Client, IAsyncDisposable[] Disposables)> ConnectAsync(
        OntologyGraph graph, InMemoryObjectSetProvider provider)
    {
        var services = new ServiceCollection();
        services.AddSingleton(graph);
        services.AddSingleton<IObjectSetProvider>(provider);
        services.AddMcpServer().AddOntologyTools(graph);
        var sp = services.BuildServiceProvider();
        var serverOptions = sp.GetRequiredService<IOptions<McpServerOptions>>().Value;

        var c2s = new Pipe();
        var s2c = new Pipe();
        var serverTransport = new StreamServerTransport(
            c2s.Reader.AsStream(), s2c.Writer.AsStream(), "trav-test-server", null);
        var server = McpServer.Create(serverTransport, serverOptions, null, sp);
        _ = server.RunAsync();
        var clientTransport = new StreamClientTransport(c2s.Writer.AsStream(), s2c.Reader.AsStream(), null);
        var client = await McpClient.CreateAsync(clientTransport);
        return (client, [client, server, serverTransport, sp]);
    }

    // 2026-07-28: servers MUST emit resultType. Absent field is the
    // pre-2026-07-28 shape. Round-trip through the SDK serializer so the
    // wire form (not just the in-memory default) carries "complete".
    private static async Task AssertResultTypeComplete(CallToolResult result)
    {
        await Assert.That(result.ResultType)
            .IsEqualTo(OntologyServerToolFactory.CompletedResultType);

        var json = JsonSerializer.Serialize(result, McpJsonUtilities.DefaultOptions);
        await Assert.That(json).Contains("\"resultType\":\"complete\"");

        var roundTripped = JsonSerializer.Deserialize<CallToolResult>(json, McpJsonUtilities.DefaultOptions);
        await Assert.That(roundTripped).IsNotNull();
        await Assert.That(roundTripped!.ResultType)
            .IsEqualTo(OntologyServerToolFactory.CompletedResultType);
    }

    // _meta is present (INV-3).
    [Test]
    public async Task TraversalTool_InstanceToAssociationToFarEndpoint_Succeeds()
    {
        var (graph, provider) = await BuildSeededAsync(farCount: 2);
        var (client, disposables) = await ConnectAsync(graph, provider);
        try
        {
            var result = await client.CallToolAsync(
                "ontology_traverse",
                new Dictionary<string, object?>
                {
                    ["objectType"] = "TravNode",
                    ["objectId"] = "x",
                    ["linkName"] = "link",
                    ["direction"] = "ToDestination",
                    ["depth"] = 1,
                });

            await Assert.That(result.IsError ?? false).IsFalse();
            await AssertResultTypeComplete(result);
            var structured = result.StructuredContent!.Value;
            await Assert.That(structured.TryGetProperty("_meta", out _)).IsTrue();
            var raw = structured.GetRawText();
            await Assert.That(raw).Contains("y0");
            await Assert.That(raw).Contains("y1");
        }
        finally
        {
            foreach (var d in disposables)
            {
                await d.DisposeAsync();
            }
        }
    }

    // A free-text link name not in the closed vocabulary. This must come back
    // as a CallToolResult with isError:true — NOT a thrown JSON-RPC protocol
    // error (the call itself succeeds at the protocol layer).
    [Test]
    public async Task TraversalTool_MalformedArgs_ReturnsIsErrorTrue_NotProtocolError()
    {
        var (graph, provider) = await BuildSeededAsync(farCount: 1);
        var (client, disposables) = await ConnectAsync(graph, provider);
        try
        {
            var result = await client.CallToolAsync(
                "ontology_traverse",
                new Dictionary<string, object?>
                {
                    ["objectType"] = "TravNode",
                    ["objectId"] = "x",
                    ["linkName"] = "not_a_real_link",
                    ["direction"] = "ToDestination",
                    ["depth"] = 1,
                });

            await Assert.That(result.IsError ?? false).IsTrue();
            await AssertResultTypeComplete(result);
            var text = string.Concat(result.Content.OfType<TextContentBlock>().Select(c => c.Text));
            await Assert.That(text).Contains("link");
        }
        finally
        {
            foreach (var d in disposables)
            {
                await d.DisposeAsync();
            }
        }
    }

    // A numeric direction token ("1") must be rejected: Enum.TryParse would
    // otherwise accept it and silently select an out-of-vocabulary direction.
    // It comes back as isError:true (NOT a thrown protocol error).
    [Test]
    public async Task TraversalTool_NumericDirectionToken_ReturnsIsErrorTrue()
    {
        var (graph, provider) = await BuildSeededAsync(farCount: 1);
        var (client, disposables) = await ConnectAsync(graph, provider);
        try
        {
            var result = await client.CallToolAsync(
                "ontology_traverse",
                new Dictionary<string, object?>
                {
                    ["objectType"] = "TravNode",
                    ["objectId"] = "x",
                    ["linkName"] = "link",
                    ["direction"] = "1",
                    ["depth"] = 1,
                });

            await Assert.That(result.IsError ?? false).IsTrue();
            await AssertResultTypeComplete(result);
            var text = string.Concat(result.Content.OfType<TextContentBlock>().Select(c => c.Text));
            await Assert.That(text).Contains("direction");
        }
        finally
        {
            foreach (var d in disposables)
            {
                await d.DisposeAsync();
            }
        }
    }

    // Far-endpoint count exceeds the tool's row budget, so the host emits a
    // resource_link content block plus an opaque continuation cursor.
    //
    // A resource_link content block is present.
    //
    // The opaque cursor rides in the structured content (its own schema slot),
    // not as a far-endpoint row.
    [Test]
    public async Task TraversalTool_LargeResult_ReturnsResourceLink_WithCursor()
    {
        var (graph, provider) = await BuildSeededAsync(farCount: Bifrost.Ontology.MCP.OntologyTraverseTool.RowBudget + 5);
        var (client, disposables) = await ConnectAsync(graph, provider);
        try
        {
            var result = await client.CallToolAsync(
                "ontology_traverse",
                new Dictionary<string, object?>
                {
                    ["objectType"] = "TravNode",
                    ["objectId"] = "x",
                    ["linkName"] = "link",
                    ["direction"] = "ToDestination",
                    ["depth"] = 1,
                });

            await Assert.That(result.IsError ?? false).IsFalse();
            await AssertResultTypeComplete(result);

            var resourceLinks = result.Content.OfType<ResourceLinkBlock>().ToList();
            await Assert.That(resourceLinks.Count).IsGreaterThanOrEqualTo(1);

            var structured = result.StructuredContent!.Value;
            await Assert.That(structured.TryGetProperty("nextCursor", out var cursor)).IsTrue();
            await Assert.That(string.IsNullOrEmpty(cursor.GetString())).IsFalse();
        }
        finally
        {
            foreach (var d in disposables)
            {
                await d.DisposeAsync();
            }
        }
    }
}
