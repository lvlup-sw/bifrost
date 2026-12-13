using System.Security.Cryptography;
using System.Text.Json;
using Bifrost.Durable.Workflow.Supervisor.Runner;
using PrDelivery.Catalog;
using PrDelivery.Tests;

namespace Bifrost.Templates.Tests;

/// <summary>The template catalog compiles into one service, and every role derives the same activation and worker pin.</summary>
public sealed class PrDeliveryCatalogTests
{
    private static readonly PullRequestRevision Revision = new("acme/widgets", 7, new string('a', 40), new string('b', 40), 3);

    [Test]
    public async Task CompiledService_HasThePatchJobAndTheDeliveryWorkflow()
    {
        var graph = DeliveryCatalog.CompiledService.Graph;

        await Assert.That(graph.ServiceKey).IsEqualTo("pr-delivery");
        await Assert.That(graph.Jobs.Select(job => (job.Key.Name, job.Key.Version, job.Pool)))
            .IsEquivalentTo([("prepare-patch", 1, "fixers")]);
        await Assert.That(graph.Workflows.Select(flow => flow.Key.Name)).IsEquivalentTo(["deliver-pull-request"]);
        await Assert.That(DeliveryCatalog.Workflows.DeliverPullRequestV1.StateSchema).IsEqualTo(DeliveryCatalog.StateSchema);
    }

    [Test]
    public async Task Activation_IsTheSameForEveryRole_AndPinsTheWorkerDigest()
    {
        var first = DeliveryCatalog.Activation(new()).Current.Manifest;
        var second = DeliveryCatalog.Activation(new()).Current.Manifest;

        await Assert.That(second.Identity).IsEqualTo(first.Identity);
        await Assert.That(first.Workers.Single().ArtifactDigest).IsEqualTo(DeliveryCatalog.ArtifactDigest);
        await Assert.That(DeliveryCatalog.ArtifactDigest).IsEqualTo(
            DeliveryIdentity.Digest("pr-delivery", DeliveryCatalog.CompiledService.Digest, DeliveryCatalog.WorkerRevision));
    }

    [Test]
    public async Task WorkerDeployments_LoadInTheRunner_AndResolveTheIssuedJob()
    {
        const string image = "pr-delivery-worker@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        var bytes = DeliveryCatalog.WorkerDeployments("default", image);
        var path = Path.Combine(Path.GetTempPath(), $"pr-delivery-deployments-{Guid.NewGuid():N}.json");
        await File.WriteAllBytesAsync(path, bytes);

        var deployments = await PinnedWorkerIsolationDeployments.LoadAsync(path, Convert.ToHexStringLower(SHA256.HashData(bytes)));
        var resolved = deployments.Resolve(WorkerTests.Request(Revision, Revision.Scope, Revision.Generation));

        await Assert.That(resolved).IsNotNull();
        await Assert.That(resolved!.Image).IsEqualTo(image);
        await Assert.That(resolved.WorkerIdentity).IsEqualTo("65534:65534");
    }

    [Test]
    public async Task ResultReader_AcceptsOnlyAWellFormedPatch()
    {
        var reader = new DeliveryCatalog.RuntimeBindings();
        var digest = DeliveryCatalog.ComponentDigest(DeliveryCatalog.PatchSchema);
        JsonElement Patch(string path, string original) =>
            DeliveryJson.Element(new Patch(Revision, [new FileEdit(path, original, "x")]));

        await Assert.That(reader.Accepts(DeliveryCatalog.PatchSchema, digest, Patch("src/a.cs", new string('c', 64)))).IsTrue();
        await Assert.That(reader.Accepts(DeliveryCatalog.PatchSchema, digest, Patch("../a.cs", new string('c', 64)))).IsFalse();
        await Assert.That(reader.Accepts(DeliveryCatalog.PatchSchema, digest, Patch("src/a.cs", "short"))).IsFalse();
        await Assert.That(reader.Accepts(DeliveryCatalog.PatchSchema, new string('0', 64), Patch("src/a.cs", new string('c', 64)))).IsFalse();
        await Assert.That(reader.Accepts(DeliveryCatalog.RequestSchema, digest, Patch("src/a.cs", new string('c', 64)))).IsFalse();
        await Assert.That(reader.Accepts(DeliveryCatalog.PatchSchema, digest, JsonSerializer.SerializeToElement("text"))).IsFalse();
    }

    [Test]
    public async Task AttachPatch_FromAnotherRevision_IsRefused()
    {
        var state = new DeliveryState(Revision, [], DateTimeOffset.UtcNow);

        await Assert.That(() => DeliveryCatalog.AttachPatch(state, new Patch(Revision with { Generation = 4 }, [])))
            .Throws<InvalidOperationException>();
        await Assert.That(DeliveryCatalog.AttachPatch(state, new Patch(Revision, [])).Patch).IsNotNull();
    }

    [Test]
    public async Task AttachPatch_EditsOnlyGivenFilesWithTheirGivenContent()
    {
        var state = new DeliveryState(Revision, [new SourceFile("README.md", "text  "), new SourceFile("src/a.cs", "a")], DateTimeOffset.UtcNow);
        var readme = DeliveryIdentity.Sha256("text  ");
        FileEdit Edit(string path, string original) => new(path, original, "changed");

        await Assert.That(DeliveryCatalog.AttachPatch(state, new Patch(Revision, [Edit("README.md", readme)])).Patch).IsNotNull();
        await Assert.That(() => DeliveryCatalog.AttachPatch(state, new Patch(Revision, [Edit(".ci/deploy.yml", readme)])))
            .Throws<InvalidOperationException>();
        await Assert.That(() => DeliveryCatalog.AttachPatch(state, new Patch(Revision, [Edit("src/a.cs", readme)])))
            .Throws<InvalidOperationException>();
        await Assert.That(() => DeliveryCatalog.AttachPatch(state, new Patch(Revision, [Edit("README.md", readme), Edit("README.md", readme)])))
            .Throws<InvalidOperationException>();
        await Assert.That(() => DeliveryCatalog.AttachPatch(state,
                new Patch(Revision, [new FileEdit("README.md", readme, new string('x', DeliveryLimits.MaxFileBytes + 1))])))
            .Throws<InvalidOperationException>();
    }

    [Test]
    public async Task TemplateMetadata_NamesTheTemplateAndItsVersionParameter()
    {
        using var template = JsonDocument.Parse(await File.ReadAllTextAsync(TemplatePaths.Content(".template.config/template.json")));
        var root = template.RootElement;

        await Assert.That(root.GetProperty("identity").GetString()).IsEqualTo("LevelUp.Bifrost.Templates.PrDelivery");
        await Assert.That(root.GetProperty("shortName").GetString()).IsEqualTo("bifrost-pr-delivery");
        await Assert.That(root.GetProperty("sourceName").GetString()).IsEqualTo("PrDelivery");
        var version = root.GetProperty("symbols").GetProperty("BifrostVersion");
        await Assert.That(version.GetProperty("replaces").GetString()).IsEqualTo(version.GetProperty("defaultValue").GetString());
    }
}

/// <summary>Paths in the repository and in the template content.</summary>
internal static class TemplatePaths
{
    internal static string Root { get; } = FindRoot();

    internal static string Template => Path.Combine(Root, "templates", "Bifrost.Templates", "content", "bifrost-pr-delivery");

    internal static string Content(string relative) => Path.Combine(Template, relative);

    private static string FindRoot()
    {
        for (var directory = new DirectoryInfo(AppContext.BaseDirectory); directory is not null; directory = directory.Parent)
        {
            if (File.Exists(Path.Combine(directory.FullName, "bifrost.slnx")))
            {
                return directory.FullName;
            }
        }

        throw new InvalidOperationException("Run the tests inside the repository.");
    }
}
