using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Agents.Workers;
using Bifrost.Builders;
using Bifrost.Ontology.Actions;
using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.Knowledge;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Ontology.MCP.Hosting.Tests;

public sealed partial class ProviderBoundDispatchTests
{
    private static readonly AgentWorkerBinding PositionBinding = CreatePositionBinding();
    private static readonly JsonTypeInfo<string> PositionEvidenceJson =
        (JsonTypeInfo<string>)JsonSerializerOptions.Default.GetTypeInfo(typeof(string));
    private static readonly JsonTypeInfo<string[]> PositionResultJson =
        (JsonTypeInfo<string[]>)JsonSerializerOptions.Default.GetTypeInfo(typeof(string[]));

    private static async Task AssertSameAgentReadAsync(KnowledgeQuery knowledge, string tenant, string actor, JsonElement mcp)
    {
        var worker = new AgentWorker<string, string, string[]>(PositionBinding, new ScopedPositionProvider(), new AgentLimits { EvidenceItems = 10, EvidenceBytes = 4096, ToolCalls = 0 },
            PositionEvidenceJson, PositionResultJson, [new ScopedPositionSource(knowledge)]);
        var attempt = new AgentAttempt(PositionBinding.Identity, new() { Tenant = tenant, Actor = actor, Grants = ["read"] },
            Guid.NewGuid().ToString("N"), 1, Guid.NewGuid().ToString("N"));
        var candidate = await worker.RunAsync("position summary", attempt);
        var visibleSymbols = ReadProperty(mcp, "items").EnumerateArray()
            .Select(row => ReadProperty(row, "symbol").GetString()!).ToArray();

        await Assert.That((candidate ?? throw new InvalidOperationException("Expected non-null value.")).ReadOutput(PositionResultJson) ?? throw new InvalidOperationException("Expected non-null value.")).IsEquivalentTo(visibleSymbols);
        await Assert.That(candidate.Evidence.Length).IsEqualTo(visibleSymbols.Length);
    }

    private static JsonElement ReadProperty(JsonElement item, string name) =>
        item.EnumerateObject().Single(property => string.Equals(property.Name, name, StringComparison.OrdinalIgnoreCase)).Value;

    private static AgentWorkerBinding CreatePositionBinding()
    {
        var service = Service.Create("scoped-positions");
        var job = service.Job("summarize", 1, new Schema<string>("position.request"), new Schema<string[]>("position.result"))
            .In(service.Pool("inference")).Handler("positions.inference");
        return AgentWorkerBinding.FromManifest((ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.")).Worker, job.Key);
    }

    private sealed class ScopedPositionProvider : IAgentProvider<string, string, string[]>
    {
        public string ModelId => "fixture-position-summary";

        public ValueTask<AgentInferenceResult<string[]>> InferAsync(
            AgentContext<string, string> context, CancellationToken cancellationToken) =>
            ValueTask.FromResult<AgentInferenceResult<string[]>>(new AgentFinal<string[]>([.. context.Evidence.Select(item => item.Value)]));
    }

    private sealed class ScopedPositionSource(KnowledgeQuery knowledge) : IAgentEvidenceSource<string, string>
    {
        public async IAsyncEnumerable<AgentEvidence<string>> ReadAsync(
            AgentEvidenceRequest<string> request, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            var scope = new KnowledgeScope(request.Authority.Tenant, new ActionPrincipal("User", request.Authority.Actor)
            {
                GrantedAuthorities = [.. request.Authority.Grants],
            });
            var page = await knowledge.For<TestPosition>(scope, new ActionSubject("trading", nameof(TestPosition)))
                .ReadAsync(request.MaximumItems, cancellationToken: cancellationToken);
            foreach (var row in page.Items)
            {
                yield return new(row.Symbol, row.Id, "fixture-snapshot-v1");
            }
        }
    }
}
