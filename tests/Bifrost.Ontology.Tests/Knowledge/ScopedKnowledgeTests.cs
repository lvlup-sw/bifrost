using System.Linq.Expressions;
using Microsoft.Extensions.DependencyInjection;
using Bifrost.Ontology.Actions;
using Bifrost.Ontology.Builder;
using Bifrost.Ontology.Chunking;
using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.Embeddings;
using Bifrost.Ontology.Ingestion;
using Bifrost.Ontology.Knowledge;
using Bifrost.Ontology.ObjectSets;

namespace Bifrost.Ontology.Tests.Knowledge;

public sealed class ScopedKnowledgeTests
{
    [Test]
    public async Task QueryOnlyHostAppliesVisibilityWithoutActionDispatcherOrPgVector()
    {
        var graph = ScopedKnowledgeFixture.Graph();
        var provider = new InMemoryObjectSetProvider(graph, new ScopedKnowledgeFixture.Embedding());
        await ScopedKnowledgeFixture.SeedAsync(provider);

        var services = new ServiceCollection();
        services.AddSingleton(graph);
        services.AddSingleton<IObjectSetProvider>(provider);
        services.AddKnowledgeQueries<ScopedKnowledgeFixture.Visibility>();
        using var host = services.BuildServiceProvider();
        using var serviceScope = host.CreateScope();
        var query = serviceScope.ServiceProvider.GetRequiredService<KnowledgeQuery>();

        await ScopedKnowledgeFixture.VerifyAsync(query);
        await ScopedKnowledgeFixture.SeedRankingTiesAsync(provider);
        await ScopedKnowledgeFixture.VerifyRankingTiesAsync(query);
        await ScopedKnowledgeFixture.VerifyLexicalTermsAsync(provider, query);
        await ScopedKnowledgeFixture.VerifyLinkedRankingAsync(provider, query);
        await Assert.That(host.GetService<IActionDispatcher>()).IsNull();
    }

    [Test]
    public async Task MissingAccessPolicyForScopeDeniesBeforeStorage()
    {
        var graph = ScopedKnowledgeFixture.Graph();
        var provider = Substitute.For<IObjectSetProvider>();
        var query = new KnowledgeQuery(graph, provider, new ScopedKnowledgeFixture.Visibility());
        var scope = new KnowledgeScope("tenant-a", new ActionPrincipal("User", "no-grant"));

        await Assert.That(() => query.For<ScopedKnowledgeFixture.Document>(scope, ScopedKnowledgeFixture.Subject))
            .Throws<UnauthorizedAccessException>();
        await Assert.That(provider.ReceivedCalls()).IsEmpty();
    }

    [Test]
    public async Task VectorSearchExcludesUnembeddedRowsEvenAtZeroRelevance()
    {
        var graph = ScopedKnowledgeFixture.Graph();
        var provider = new InMemoryObjectSetProvider(graph, new ScopedKnowledgeFixture.Embedding());
        await provider.StoreAsync(new ScopedKnowledgeFixture.Document("no-vector", "tenant-a", "alice", "alpha", []));
        await provider.StoreAsync(new ScopedKnowledgeFixture.Document("with-vector", "tenant-a", "alice", "alpha", [0, 1, 0]));

        var query = new KnowledgeQuery(graph, provider, new ScopedKnowledgeFixture.Visibility());
        var source = query.For<ScopedKnowledgeFixture.Document>(ScopedKnowledgeFixture.GrantedScope(), ScopedKnowledgeFixture.Subject);
        var result = await source.SearchAsync(
            new("profile-v1", "index-v1", "model-v1"), KnowledgeSearchMode.Vector, "alpha", 2, minimumVectorRelevance: 0);
        await Assert.That(result.Hits.Select(hit => hit.ObjectId)).IsEquivalentTo(new[] { "with-vector" });
    }

    [Test]
    public async Task OnlyAuthorizedActionIngestsIntoTheCallerScope()
    {
        var graph = ScopedKnowledgeFixture.Graph();
        var embedding = new ScopedKnowledgeFixture.Embedding();
        var provider = new InMemoryObjectSetProvider(graph, embedding);
        var scope = ScopedKnowledgeFixture.GrantedScope();
        var query = new KnowledgeQuery(graph, provider, new ScopedKnowledgeFixture.Visibility());
        var subject = ScopedKnowledgeFixture.Subject;
        var inner = new IngestionAction(scope.TenantId, provider, embedding);
        var dispatcher = new AuthorityAuthorizationActionDispatcher(inner, graph);
        var context = new ActionContext(scope.Actor, subject.DomainName, subject.ObjectTypeName, "incoming", "ingest");

        var denied = await dispatcher.DispatchAsync(context, "alpha");
        await Assert.That(denied.IsSuccess).IsFalse();
        await Assert.That((await query.For<ScopedKnowledgeFixture.Document>(scope, subject).ReadAsync(1)).Items).IsEmpty();

        var writer = scope.Actor with { GrantedAuthorities = ["knowledge.write"] };
        var accepted = await dispatcher.DispatchAsync(context with { Principal = writer }, "alpha");
        await Assert.That(accepted.IsSuccess).IsTrue();
        var visible = await query.For<ScopedKnowledgeFixture.Document>(scope, subject).ReadAsync(1);
        await Assert.That(visible.Items.Select(item => item.Id)).IsEquivalentTo(new[] { "incoming" });
        var otherTenant = new KnowledgeScope("tenant-b", scope.Actor);
        await Assert.That((await query.For<ScopedKnowledgeFixture.Document>(otherTenant, subject).ReadAsync(1)).Items).IsEmpty();
    }

    private sealed class IngestionAction(string tenantId, IObjectSetWriter writer, IEmbeddingProvider embedding) : IActionDispatcher
    {
        public async Task<ActionResult> DispatchAsync(ActionContext context, object request, CancellationToken ct = default)
        {
            var pipeline = IngestionPipeline<ScopedKnowledgeFixture.Document>.Create()
                .Chunk(new FixedSizeChunker())
                .Embed(embedding)
                .Map((chunk, vector) => new(context.ObjectId, tenantId, context.Principal.PrincipalId, chunk.Content, vector))
                .WriteTo(writer, context.ObjectType)
                .Build();
            await pipeline.ExecuteAsync([(string)request], ct);
            return new(true);
        }
    }
}

public static class ScopedKnowledgeFixture
{
    public static ActionSubject Subject { get; } = new("test-knowledge", nameof(Document));
    private static ActionSubject FolderSubject { get; } = new(Subject.DomainName, nameof(Folder));

    public static OntologyGraph Graph() =>
        new OntologyGraphBuilder().AddDomain<DocumentOntology>().Build();

    public sealed class DocumentOntology : DomainOntology
    {
        public override string DomainName => Subject.DomainName;

        protected override void Define(IOntologyBuilder builder)
        {
            builder.AuthorityAxis("access", "read", "write");
            builder.Authority("knowledge.read").At("access", "read");
            builder.Authority("knowledge.write").At("access", "write").Implies("knowledge.read");
            builder.Object<Folder>(folder =>
            {
                folder.Key(item => item.Slug);
                folder.HasMany<Document>("contains");
            });
            builder.Object<Document>(document =>
            {
                document.Key(item => item.Id);
                document.HasMany<Document>("related");
                document.Action("read").RequiresAuthority("knowledge.read");
                document.Action("ingest").RequiresAuthority("knowledge.write");
            });
        }
    }

    public static KnowledgeScope GrantedScope() =>
        new("tenant-a", new ActionPrincipal("User", "alice") { GrantedAuthorities = ["knowledge.read"] });

    public static async Task SeedAsync(IObjectSetWriter writer)
    {
        await writer.StoreAsync(nameof(Document), new Document("allowed", "tenant-a", "alice", "alpha public", [0.8f, 0.6f, 0]));
        await writer.StoreAsync(nameof(Document), new Document("other-actor", "tenant-a", "bob", "alpha alpha alpha", [1, 0, 0]));
        await writer.StoreAsync(nameof(Document), new Document("other-tenant", "tenant-b", "alice", "alpha alpha alpha", [1, 0, 0]));
        await writer.StoreAsync(nameof(Document), new Document("source", "tenant-a", "alice", "root", [0, 1, 0]));
        await writer.StoreAsync(nameof(Document), new Document("hidden-source-child", "tenant-a", "alice", "hidden", [0, 1, 0]));
        await writer.RelateAsync(new RelateRequest { SourceDescriptor = nameof(Document), SourceId = "source", LinkName = "related", TargetDescriptor = nameof(Document), TargetId = "allowed" });
        await writer.RelateAsync(new RelateRequest { SourceDescriptor = nameof(Document), SourceId = "source", LinkName = "related", TargetDescriptor = nameof(Document), TargetId = "other-tenant" });
        await writer.RelateAsync(new RelateRequest { SourceDescriptor = nameof(Document), SourceId = "source", LinkName = "related", TargetDescriptor = nameof(Document), TargetId = "other-actor" });
        await writer.RelateAsync(new RelateRequest { SourceDescriptor = nameof(Document), SourceId = "other-actor", LinkName = "related", TargetDescriptor = nameof(Document), TargetId = "hidden-source-child" });
    }

    public static async Task SeedRankingTiesAsync(IObjectSetWriter writer)
    {
        await writer.StoreAsync(nameof(Document), new Document("tie-z", "tenant-a", "alice", "equalrank", [1, 0, 0]));
        await writer.StoreAsync(nameof(Document), new Document("tie-a", "tenant-a", "alice", "equalrank", [1, 0, 0]));
        await writer.StoreAsync(nameof(Document), new Document("tie-\uE000", "tenant-a", "alice", "unicode", [1, 0, 0]));
        await writer.StoreAsync(nameof(Document), new Document("tie-\U00010000", "tenant-a", "alice", "unicode", [1, 0, 0]));
    }

    public static async Task VerifyLinkedRankingAsync(IObjectSetWriter writer, KnowledgeQuery query)
    {
        await writer.StoreAsync(nameof(Folder), new Folder("visible", "tenant-a", "alice"));
        await writer.StoreAsync(nameof(Folder), new Folder("hidden-root", "tenant-a", "bob"));
        await writer.StoreAsync(nameof(Folder), new Folder("hidden-tenant-root", "tenant-b", "alice"));
        await writer.StoreAsync(nameof(Document), new Document("linked-visible", "tenant-a", "alice", "endpoint visible", [0.8f, 0.6f, 0]));
        await writer.StoreAsync(nameof(Document), new Document("wrong-actor", "tenant-a", "bob", "endpoint endpoint", [1, 0, 0]));
        await writer.StoreAsync(nameof(Document), new Document("wrong-tenant", "tenant-b", "alice", "endpoint endpoint", [1, 0, 0]));
        await writer.StoreAsync(nameof(Document), new Document("hidden-parent", "tenant-a", "alice", "endpoint endpoint", [1, 0, 0]));
        await writer.StoreAsync(nameof(Document), new Document("hidden-tenant-parent", "tenant-a", "alice", "endpoint endpoint", [1, 0, 0]));
        await writer.StoreAsync(nameof(Document), new Document("unlinked", "tenant-a", "alice", "endpoint endpoint", [1, 0, 0]));
        foreach (var (source, target) in new[]
        {
            ("visible", "linked-visible"),
            ("visible", "wrong-actor"),
            ("visible", "wrong-tenant"),
            ("hidden-root", "hidden-parent"),
            ("hidden-tenant-root", "hidden-tenant-parent"),
        })
        {
            await writer.RelateAsync(new RelateRequest { SourceDescriptor = nameof(Folder), SourceId = source, LinkName = "contains", TargetDescriptor = nameof(Document), TargetId = target });
        }

        var root = query.For<Folder>(GrantedScope(), FolderSubject);
        var linked = root.TraverseLink<Document>("contains");
        var profile = new KnowledgeRetrievalProfile("default-v1", "index-v5", "test-model-v2");
        foreach (var (mode, score) in new[]
        {
            (KnowledgeSearchMode.Lexical, 1d),
            (KnowledgeSearchMode.Vector, 0.8),
            (KnowledgeSearchMode.Hybrid, 2d / 61),
        })
        {
            var result = await linked.SearchAsync(profile, mode, "endpoint", 1, item => item.Text);
            await Assert.That(result.Subject).IsEqualTo(Subject);
            var winner = result.Hits.Single();
            await Assert.That(winner.ObjectId).IsEqualTo("linked-visible");
            await Assert.That(winner.Score).IsBetween(score - 0.0001, score + 0.0001);

            var hiddenSource = root.Where(item => item.Slug == "hidden-root").TraverseLink<Document>("contains");
            await Assert.That((await hiddenSource.SearchAsync(profile, mode, "endpoint", 1, item => item.Text)).Abstained).IsTrue();
            var hiddenTarget = linked.Where(item => item.Id == "wrong-actor");
            await Assert.That((await hiddenTarget.SearchAsync(profile, mode, "endpoint", 1, item => item.Text)).Abstained).IsTrue();
        }
    }

    public static async Task VerifyRankingTiesAsync(KnowledgeQuery query)
    {
        var root = query.For<Document>(GrantedScope(), Subject);
        var candidates = root.Where(item => item.Id == "tie-z" || item.Id == "tie-a");
        var unicodeKeys = root.Where(item => item.Id == "tie-\uE000" || item.Id == "tie-\U00010000");
        var profile = new KnowledgeRetrievalProfile("default-v1", "index-v5", "test-model-v2");
        foreach (var mode in Enum.GetValues<KnowledgeSearchMode>())
        {
            var ranked = await candidates.SearchAsync(profile, mode, "equalrank", 1, item => item.Text);
            await Assert.That(ranked.Hits.Single().ObjectId).IsEqualTo("tie-a");
            var unicode = await unicodeKeys.SearchAsync(profile, mode, "unicode", 1, item => item.Text);
            await Assert.That(unicode.Hits.Single().ObjectId).IsEqualTo("tie-\U00010000");
        }
    }

    public static async Task VerifyLexicalTermsAsync(IObjectSetWriter writer, KnowledgeQuery query)
    {
        await writer.StoreAsync(nameof(Document), new Document("twice", "tenant-a", "alice", "café; CAFÉ", [0, 1, 0]));
        await writer.StoreAsync(nameof(Document), new Document("once", "tenant-a", "alice", "molt!", [0, 1, 0]));
        await writer.StoreAsync(nameof(Document), new Document("substring", "tenant-a", "alice", "decaféiné molten", [0, 1, 0]));
        await writer.StoreAsync(nameof(Document), new Document("hidden", "tenant-b", "alice", "café molt molt", [0, 1, 0]));

        var root = query.For<Document>(GrantedScope(), Subject);
        var profile = new KnowledgeRetrievalProfile("default-v1", "index-v5");
        var result = await root.SearchAsync(profile, KnowledgeSearchMode.Lexical, "CAfé, MOLT? café", 2, item => item.Text);
        await Assert.That(result.Hits[0].ObjectId).IsEqualTo("twice");
        await Assert.That(result.Hits[0].Score).IsEqualTo(2d);
        await Assert.That(result.Hits[1].ObjectId).IsEqualTo("once");
        await Assert.That(result.Hits[1].Score).IsEqualTo(1d);

        var top = await root.SearchAsync(profile, KnowledgeSearchMode.Lexical, "café molt", 1, item => item.Text);
        await Assert.That(top.Hits.Single().ObjectId).IsEqualTo("twice");
        var noTerms = await root.SearchAsync(profile, KnowledgeSearchMode.Lexical, "...", 2, item => item.Text);
        await Assert.That(noTerms.Abstained).IsTrue();
    }

    public static async Task VerifyAsync(KnowledgeQuery query)
    {
        var root = query.For<Document>(GrantedScope(), Subject);
        var profile = new KnowledgeRetrievalProfile("default-v1", "index-v5", "test-model-v2");
        var original = await root.ReadAsync(10);
        await Assert.That(original.Items.Select(item => item.Id).Order()).IsEquivalentTo(new[] { "allowed", "hidden-source-child", "source" });

        var restricted = root.Where(item => item.Id == "other-actor");
        await Assert.That((await restricted.ReadAsync(10)).Items).IsEmpty();
        await Assert.That((await root.ReadAsync(10)).Items.Count).IsEqualTo(3);

        var traverse = root.TraverseLink<Document>("related");
        await Assert.That((await traverse.ReadAsync(10)).Items.Select(item => item.Id)).IsEquivalentTo(new[] { "allowed" });

        foreach (var mode in Enum.GetValues<KnowledgeSearchMode>())
        {
            var search = await root.SearchAsync(profile, mode, "alpha", 1, item => item.Text);
            await Assert.That(search.Hits.Select(hit => hit.ObjectId)).IsEquivalentTo(new[] { "allowed" });
            await Assert.That(search.Subject).IsEqualTo(Subject);
            await Assert.That(search.Profile).IsEqualTo(profile);
            await Assert.That(search.Abstained).IsFalse();

            var scopedTraversal = await traverse.SearchAsync(profile, mode, "alpha", 1, item => item.Text);
            await Assert.That(scopedTraversal.Hits.Select(hit => hit.ObjectId)).IsEquivalentTo(new[] { "allowed" });

            var inaccessible = await restricted.SearchAsync(profile, mode, "alpha", 1, item => item.Text);
            await Assert.That(inaccessible.Hits).IsEmpty();
            await Assert.That(inaccessible.Abstained).IsTrue();
        }

        var selected = traverse.Where(item => item.Id == "allowed");
        var embedding = new float[] { 0, 1, 0 };
        var explicitVector = await selected.SearchByEmbeddingAsync(profile, "test-model-v2", embedding, 1,
            minimumVectorRelevance: 0.5);
        var vectorHit = explicitVector.Hits.Single();
        await Assert.That(explicitVector.Mode).IsEqualTo(KnowledgeSearchMode.Vector);
        await Assert.That(vectorHit.ObjectId).IsEqualTo("allowed");
        await Assert.That(vectorHit.Score).IsBetween(0.599, 0.601);
        await Assert.That(vectorHit.Item.Source).IsEqualTo("notes");
        await Assert.That(vectorHit.Item.Revision).IsEqualTo("r1");
        await Assert.That(explicitVector.Profile).IsEqualTo(profile);

        var explicitHybrid = await selected.SearchByEmbeddingAsync(profile, "test-model-v2", embedding, 1,
            "alpha", item => item.Text, minimumVectorRelevance: 0.5);
        await Assert.That(explicitHybrid.Mode).IsEqualTo(KnowledgeSearchMode.Hybrid);
        await Assert.That(explicitHybrid.Hits.Single().Score).IsEqualTo(2.0 / 61);
        var inaccessibleVector = await restricted.SearchByEmbeddingAsync(profile, "test-model-v2", embedding, 1);
        await Assert.That(inaccessibleVector.Abstained).IsTrue();

        await Assert.That(async () => await selected.SearchByEmbeddingAsync(profile, "old-model", embedding, 1))
            .Throws<ArgumentException>();
        await Assert.That(async () => await selected.SearchByEmbeddingAsync(profile, "test-model-v2", new float[3], 1))
            .Throws<ArgumentException>();
        await Assert.That(async () => await selected.SearchByEmbeddingAsync(profile, "test-model-v2", new[] { 1f, float.NaN, 0f }, 1))
            .Throws<ArgumentException>();
        await Assert.That(async () => await selected.SearchByEmbeddingAsync(profile, "test-model-v2", new[] { 1f, 0f }, 1))
            .Throws<InvalidOperationException>();
    }

    public sealed record Folder(string Slug, string TenantId, string ActorId);

    public sealed record Document(string Id, string TenantId, string ActorId, string Text, float[] Embedding,
        string Source = "notes", string Revision = "r1") : ISearchable;

    public sealed class Visibility : IKnowledgeAccessPolicy
    {
        public Expression<Func<T, bool>>? ReadFilter<T>(KnowledgeScope scope, ActionSubject subject) where T : class
        {
            if (!scope.Actor.GrantedAuthorities.Contains("knowledge.read"))
            {
                return null;
            }

            if (subject == FolderSubject && typeof(T) == typeof(Folder))
            {
                Expression<Func<Folder, bool>> folderFilter =
                    folder => folder.TenantId == scope.TenantId && folder.ActorId == scope.Actor.PrincipalId;
                return (Expression<Func<T, bool>>)(object)folderFilter;
            }

            if (subject != Subject || typeof(T) != typeof(Document))
            {
                return null;
            }

            Expression<Func<Document, bool>> visible =
                document => document.TenantId == scope.TenantId && document.ActorId == scope.Actor.PrincipalId;
            return (Expression<Func<T, bool>>)(object)visible;
        }
    }

    public sealed class Embedding : IEmbeddingProvider
    {
        public int Dimensions => 3;

        public Task<float[]> EmbedAsync(string text, CancellationToken ct = default) =>
            Task.FromResult(new float[] { 1, 0, 0 });

        public Task<IReadOnlyList<float[]>> EmbedBatchAsync(IReadOnlyList<string> texts, CancellationToken ct = default) =>
            Task.FromResult<IReadOnlyList<float[]>>(texts.Select(_ => new float[] { 1, 0, 0 }).ToArray());
    }
}
