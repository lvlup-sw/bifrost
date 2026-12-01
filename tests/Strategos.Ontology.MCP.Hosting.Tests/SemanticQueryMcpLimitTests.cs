using System.IO.Pipelines;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

using Strategos.Ontology;
using Strategos.Ontology.Builder;
using Strategos.Ontology.Embeddings;
using Strategos.Ontology.Embeddings.Tests;
using Strategos.Ontology.ObjectSets;

namespace Strategos.Ontology.MCP.Hosting.Tests;

/// <summary>
/// The MCP <c>ontology_query</c> tool is the entry an external client uses.
/// A <c>semanticQuery</c> longer than <see cref="MaxCharacters"/> must be refused
/// before the embedding HTTP request. A query of exactly that length is embedded
/// in full and the call succeeds. The backing store is the in-memory provider
/// with a stored vector, so the call takes the cosine path into
/// <see cref="OpenAiCompatibleEmbeddingProvider"/>.
/// </summary>
public sealed class SemanticQueryMcpLimitTests
{
    /// <summary>Maximum accepted semantic query length. Must match the embedding input limit.</summary>
    public const int MaxCharacters = 4096;

    [Test]
    public async Task OntologyQuery_SemanticQueryAtLimit_EmbedsTheFullText()
    {
        await using var server = LoopbackEmbeddingServer.Start();
        var (client, disposables) = await ConnectAsync(server.Endpoint);
        var text = new string('a', MaxCharacters);

        try
        {
            var result = await client.CallToolAsync(
                "ontology_query",
                new Dictionary<string, object?>
                {
                    ["objectType"] = nameof(EmbeddedNote),
                    ["domain"] = "notes",
                    ["semanticQuery"] = text,
                });

            await Assert.That(server.RequestCount).IsEqualTo(1);
            await Assert.That(server.Bodies[0]).Contains(text);
            await Assert.That(result.IsError ?? false).IsFalse();
        }
        finally
        {
            await DisposeAsync(disposables);
        }
    }

    [Test]
    public async Task OntologyQuery_SemanticQueryAboveLimit_DoesNotEmbed()
    {
        await using var server = LoopbackEmbeddingServer.Start();
        var (client, disposables) = await ConnectAsync(server.Endpoint);
        var text = new string('a', MaxCharacters + 1);

        try
        {
            CallToolResult? result = null;
            Exception? thrown = null;
            try
            {
                result = await client.CallToolAsync(
                    "ontology_query",
                    new Dictionary<string, object?>
                    {
                        ["objectType"] = nameof(EmbeddedNote),
                        ["domain"] = "notes",
                        ["semanticQuery"] = text,
                    });
            }
            catch (Exception ex)
            {
                thrown = ex;
            }

            // The tool must refuse the text, and the refusal must happen before the
            // embedding provider is asked to post it. A protocol error and an
            // isError tool result are both refusals; a successful result is not.
            await Assert.That(server.RequestCount).IsEqualTo(0);
            var refused = thrown is not null || result?.IsError == true;
            await Assert.That(refused).IsTrue();
        }
        finally
        {
            await DisposeAsync(disposables);
        }
    }

    private static async Task<(McpClient Client, IAsyncDisposable[] Disposables)> ConnectAsync(string endpoint)
    {
        var graph = new OntologyGraphBuilder().AddDomain<EmbeddedNoteOntology>().Build();
        var objects = new InMemoryObjectSetProvider(Embedding(endpoint));
        objects.Seed(new EmbeddedNote("n1", [1f, 0f]), "note", nameof(EmbeddedNote));

        var services = new ServiceCollection();
        services.AddSingleton(graph);
        services.AddSingleton<IObjectSetProvider>(objects);
        services.AddMcpServer().AddOntologyTools(graph);

        var provider = services.BuildServiceProvider();
        var serverOptions = provider.GetRequiredService<IOptions<McpServerOptions>>().Value;
        var clientToServer = new Pipe();
        var serverToClient = new Pipe();
        var serverTransport = new StreamServerTransport(
            clientToServer.Reader.AsStream(),
            serverToClient.Writer.AsStream(),
            serverName: "ontology-limit-test",
            loggerFactory: null);
        var mcpServer = McpServer.Create(serverTransport, serverOptions, loggerFactory: null, serviceProvider: provider);
        var serverRun = mcpServer.RunAsync();
        var clientTransport = new StreamClientTransport(
            serverInput: clientToServer.Writer.AsStream(),
            serverOutput: serverToClient.Reader.AsStream(),
            loggerFactory: null);
        var client = await McpClient.CreateAsync(clientTransport);
        _ = serverRun;
        return (client, [client, mcpServer, serverTransport, provider]);
    }

    private static OpenAiCompatibleEmbeddingProvider Embedding(string endpoint)
    {
        var http = new HttpClient { Timeout = TimeSpan.FromSeconds(5) };
        return new OpenAiCompatibleEmbeddingProvider(
            http,
            Options.Create(new OpenAiEmbeddingOptions
            {
                Endpoint = endpoint,
                ApiKey = "placeholder",
                Model = "text-embedding-3-small",
                Dimensions = 2,
                Timeout = TimeSpan.FromSeconds(5),
            }),
            NullLogger<OpenAiCompatibleEmbeddingProvider>.Instance);
    }

    private static async Task DisposeAsync(IAsyncDisposable[] disposables)
    {
        foreach (var disposable in disposables)
        {
            await disposable.DisposeAsync();
        }
    }

    private sealed class EmbeddedNote : Strategos.Ontology.ObjectSets.ISearchable
    {
        public EmbeddedNote(string id, float[] embedding)
        {
            Id = id;
            Embedding = embedding;
        }

        public string Id { get; }

        public float[] Embedding { get; }
    }

    private sealed class EmbeddedNoteOntology : DomainOntology
    {
        public override string DomainName => "notes";

        protected override void Define(IOntologyBuilder builder)
        {
            builder.Object<EmbeddedNote>(obj =>
            {
                obj.Key(note => note.Id);
            });
        }
    }
}
