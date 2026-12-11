using System.Collections.Immutable;
using System.Text.Json;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Supervisor.Runner;
using Bifrost.Execution.Continuation;
using PrDelivery.Catalog;
using PrDelivery.Worker;

namespace PrDelivery.Tests;

/// <summary>The worker reads the request file of the isolation protocol and writes a patch for its revision.</summary>
public sealed class WorkerTests
{
    private static readonly PullRequestRevision Revision = new("acme/widgets", 7, new string('a', 40), new string('b', 40), 1);

    [Test]
    public async Task Handler_TrailingWhitespace_ReturnsOneEditPerChangedFile()
    {
        var request = new PatchRequest(Revision, [new("src/a.txt", "one  \ntwo\t\r\nthree"), new("src/b.txt", "clean\n")]);

        var patch = await new TrimTrailingWhitespaceHandler().HandleAsync(request, null!, CancellationToken.None);

        await Assert.That(patch.Revision).IsEqualTo(Revision);
        await Assert.That(patch.Edits.Length).IsEqualTo(1);
        await Assert.That(patch.Edits[0].Path).IsEqualTo("src/a.txt");
        await Assert.That(patch.Edits[0].Content).IsEqualTo("one\ntwo\r\nthree");
        await Assert.That(patch.Edits[0].OriginalSha256).IsEqualTo(DeliveryIdentity.Sha256("one  \ntwo\t\r\nthree"));
    }

    [Test]
    public async Task Worker_RequestFile_WritesThePatchAndExitsZero()
    {
        var directory = NewDirectory();
        var requestPath = Path.Combine(directory, "request.json");
        var resultPath = Path.Combine(directory, "out", "result.json");
        await WriteRequestAsync(requestPath, Request(Revision, Revision.Scope, Revision.Generation));

        var exit = await PatchWorker.RunAsync(requestPath, resultPath);

        await Assert.That(exit).IsEqualTo(0);
        var patch = DeliveryJson.Read<Patch>(JsonSerializer.Deserialize<JsonElement>(await File.ReadAllBytesAsync(resultPath)));
        await Assert.That(patch.Revision).IsEqualTo(Revision);
        await Assert.That(patch.Edits.Single().Content).IsEqualTo("trailing");
    }

    [Test]
    public async Task Worker_RequestForAnotherGeneration_ExitsNonZeroWithoutAResult()
    {
        var directory = NewDirectory();
        var requestPath = Path.Combine(directory, "request.json");
        var resultPath = Path.Combine(directory, "out", "result.json");
        await WriteRequestAsync(requestPath, Request(Revision, Revision.Scope, Revision.Generation + 1));

        var exit = await PatchWorker.RunAsync(requestPath, resultPath);

        await Assert.That(exit).IsNotEqualTo(0);
        await Assert.That(File.Exists(resultPath)).IsFalse();
    }

    [Test]
    public async Task Worker_MissingRequest_ExitsNonZero()
    {
        var directory = NewDirectory();

        var exit = await PatchWorker.RunAsync(Path.Combine(directory, "missing.json"), Path.Combine(directory, "out", "result.json"));

        await Assert.That(exit).IsNotEqualTo(0);
    }

    [Test]
    [Arguments("{}")]
    [Arguments("{\"input\":null}")]
    [Arguments("{\"input\":{},\"inputSchema\":\"delivery.patch-request.v1\"}")]
    public async Task Worker_IncompleteRequest_ExitsNonZeroWithoutAResult(string json)
    {
        var directory = NewDirectory();
        var requestPath = Path.Combine(directory, "request.json");
        var resultPath = Path.Combine(directory, "out", "result.json");
        await File.WriteAllTextAsync(requestPath, json);

        var exit = await PatchWorker.RunAsync(requestPath, resultPath);

        await Assert.That(exit).IsNotEqualTo(0);
        await Assert.That(File.Exists(resultPath)).IsFalse();
    }

    /// <summary>Builds the request that the runner gives to the worker for a revision and an address.</summary>
    internal static IsolatedWorkerRequest Request(PullRequestRevision revision, string scope, long generation)
    {
        var manifest = DeliveryCatalog.Activation(new()).Current.Manifest;
        var input = DeliveryJson.Element(new PatchRequest(revision, [new("README.md", "trailing   ")]));
        return new IsolatedWorkerRequest(Guid.NewGuid(), new DispatchAddress("default", scope, generation, Guid.NewGuid()), Guid.NewGuid(),
            manifest.Identity, manifest.Workers.Single(), DeliveryCatalog.RequestSchema, DeliveryCatalog.PatchSchema, input,
            DateTimeOffset.UtcNow.AddMinutes(5), 1)
        {
            WorkId = Guid.NewGuid(),
            OperationKey = "patch." + revision.Digest(),
        };
    }

    private static async Task WriteRequestAsync(string path, IsolatedWorkerRequest request) =>
        await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(request, WorkerIsolationProtocol.Request));

    private static string NewDirectory() =>
        Directory.CreateDirectory(Path.Combine(Path.GetTempPath(), "pr-delivery-worker", Guid.NewGuid().ToString("N"))).FullName;
}
