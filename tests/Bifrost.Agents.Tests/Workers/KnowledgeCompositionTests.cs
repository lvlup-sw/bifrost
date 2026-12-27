using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;
using Bifrost.Agents.Workers;
using Bifrost.Ontology;
using Bifrost.Ontology.Actions;
using Bifrost.Ontology.Builder;
using Bifrost.Ontology.Configuration;
using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.Knowledge;
using Bifrost.Ontology.ObjectSets;

namespace Bifrost.Agents.Tests.Workers;

public sealed class KnowledgeCompositionTests
{
    private static ActionSubject Subject { get; } = new("notes", nameof(Note));
    private static KnowledgeRetrievalProfile Profile { get; } = new("notes-lexical-v1", "index-v3");

    [Test]
    public async Task OptionalKnowledgeEvidencePreservesScopeAndFinalProvenance()
    {
        var binding = InferenceWorkerTests.Binding;
        var services = new ServiceCollection();
        services.AddOntology(options => options.AddDomain<NoteOntology>().UseObjectSetProvider<InMemoryObjectSetProvider>());
        services.AddKnowledgeQueries<Visibility>();
        services.AddInferenceWorker<string, string, string>(
            binding, new AgentLimits { EvidenceItems = 2, EvidenceBytes = 1024, ToolCalls = 0 }, FixtureJson.Default.String, FixtureJson.Default.String,
            _ => new InferenceWorkerTests.FixtureProvider(context => new AgentFinal<string>(context.Evidence.Single().Value)),
            scope => [new ScopedNoteEvidence(scope.GetRequiredService<KnowledgeQuery>())]);
        await using var host = services.BuildServiceProvider();
        await using var scope = host.CreateAsyncScope();

        var writer = scope.ServiceProvider.GetRequiredService<IObjectSetWriter>();
        await writer.StoreAsync(new Note("visible", "tenant-a", "alice", "alpha visible", "r1"));
        await writer.StoreAsync(new Note("other-tenant", "tenant-b", "alice", "alpha confidential", "r2"));
        await writer.StoreAsync(new Note("other-actor", "tenant-a", "bob", "alpha confidential", "r3"));

        var worker = scope.ServiceProvider.GetRequiredKeyedService<AgentWorker<string, string, string>>(binding.Identity);
        var attempt = new AgentAttempt(binding.Identity, new() { Tenant = "tenant-a", Actor = "alice", Grants = ["notes.read"] }, "visit-1", 1, "claim-1");
        var candidate = await worker.RunAsync("alpha", attempt);
        await Assert.That((candidate ?? throw new InvalidOperationException("Expected non-null value.")).ReadOutput(FixtureJson.Default.String)).IsEqualTo("alpha visible");
        await Assert.That(candidate.ModelId).IsEqualTo("fixture-model-v1");
        var evidence = candidate.Evidence.Single();
        await Assert.That(evidence.Source).IsEqualTo("visible");
        await Assert.That(evidence.Revision).IsEqualTo("r1");
        await Assert.That(evidence.IndexVersion).IsEqualTo("index-v3");
        await Assert.That(evidence.RetrievalProfile).IsEqualTo("notes-lexical-v1");
        await Assert.That(evidence.Sha256.Length).IsEqualTo(64);

        var denied = new AgentAttempt(binding.Identity, new() { Tenant = "tenant-a", Actor = "alice", Grants = [] }, "visit-2", 1, "claim-2");
        await Assert.That(async () => await worker.RunAsync("alpha", denied)).Throws<UnauthorizedAccessException>();
    }

    private sealed class ScopedNoteEvidence(KnowledgeQuery query) : IAgentEvidenceSource<string, string>
    {
        public async IAsyncEnumerable<AgentEvidence<string>> ReadAsync(
            AgentEvidenceRequest<string> request, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            var identity = request.Authority;
            var actor = new ActionPrincipal("User", identity.Actor) { GrantedAuthorities = [.. identity.Grants] };
            var scope = new KnowledgeScope(identity.Tenant, actor);
            var matches = await query.For<Note>(scope, Subject)
                .SearchAsync(Profile, KnowledgeSearchMode.Lexical, request.Input, request.MaximumItems, note => note.Text, cancellationToken: cancellationToken);
            foreach (var hit in matches.Hits)
            {
                yield return new(hit.Item.Text, hit.ObjectId, hit.Item.Revision, matches.Profile.IndexVersion,
                    matches.Profile.ProfileId, matches.Profile.EmbeddingModel);
            }
        }
    }

    private sealed class Visibility : IKnowledgeAccessPolicy
    {
        public Expression<Func<T, bool>>? ReadFilter<T>(KnowledgeScope scope, ActionSubject subject) where T : class
        {
            if (typeof(T) != typeof(Note) || subject != Subject || !scope.Actor.GrantedAuthorities.Contains("notes.read"))
            {
                return null;
            }

            Expression<Func<Note, bool>> visible =
                note => note.Tenant == scope.TenantId && note.Author == scope.Actor.PrincipalId;
            return (Expression<Func<T, bool>>)(object)visible;
        }
    }

    private sealed class NoteOntology : DomainOntology
    {
        public override string DomainName => Subject.DomainName;

        protected override void Define(IOntologyBuilder builder) =>
            builder.Object<Note>(definition => definition.Key(note => note.Id));
    }

    private sealed record Note(string Id, string Tenant, string Author, string Text, string Revision);
}
