using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Marten;

using Bifrost.Agents.Workers;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private static JsonElement InferencePins() => JsonSerializer.SerializeToElement(new
    {
        workerInference = new Dictionary<string, object>
        {
            ["execute@1"] = new { model = "model-v1", indexVersion = "index-v3", retrievalProfile = "notes-lexical-v1" },
        },
    });

    // A deployed index/provider swap cannot rewrite the evidence already supplied to inference.
    [Test]
    public async Task InferenceCompletionFencesActorAndPinsAndCommitsFinalWithItsEvidence()
    {
        await using var fixture = await Fixture.StartAsync(workerInference: InferencePins());
        var run = fixture.NewRun();
        var intent = (await fixture.Coordinator.StartAsync(run, Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(2))))!;
        var work = (await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!.WorkId;
        var lease = (await fixture.ClaimAsync(run.Tenant, work))!;
        var admission = new WorkerInferenceAdmission(intent.Address, work, lease.LeaseId, intent.Run.ActivationId!, intent.Executable!, Schema);
        var job = new CompiledJobIdentity("durable-proof", "execute", 1);
        var actor = new AgentAttempt(job, new() { Tenant = run.Tenant, Actor = "admitted", Grants = ["knowledge.read"] }, intent.InvocationId.ToString("N"),
            run.Generation, lease.LeaseId.ToString("N"));
        var impersonation = new AgentAttempt(job, new() { Tenant = run.Tenant, Actor = "other", Grants = ["knowledge.read"] }, actor.Invocation,
            actor.Generation, actor.Attempt);
        WorkerInferenceCandidate? offered = null;
        var connector = new AgentFinalOutputConnector<int>(actor, (candidate, ct) =>
        {
            offered = candidate;
            return fixture.Inference.CommitAsync(admission, candidate, ct);
        });

        var source = new FixtureInferenceSource();
        var worker = CreateInferenceWorker(job, source);

        var incomplete = CreateInferenceWorker(job, source, complete: false);
        await Assert.That(await incomplete.RunAndCommitAsync(7, actor, connector)).IsNull();
        await Assert.That(offered).IsNull();
        var wrongActor = new AgentFinalOutputConnector<int>(impersonation, (candidate, ct) => fixture.Inference.CommitAsync(admission, candidate, ct));
        await Assert.That(await worker.RunAndCommitAsync(7, impersonation, wrongActor)).IsEqualTo(AgentCommitStatus.Stale);

        var wrongModel = CreateInferenceWorker(job, source, model: "new-model");
        await Assert.That(await wrongModel.RunAndCommitAsync(7, actor, connector)).IsEqualTo(AgentCommitStatus.Stale);
        source.Index = "index-after-rebuild";
        await Assert.That(await worker.RunAndCommitAsync(7, actor, connector)).IsEqualTo(AgentCommitStatus.Stale);
        source.Index = "index-v3";
        var retained = (await worker.RunAsync(7, actor))!;
        source.Index = "replacement";
        var wrongActivation = new AgentFinalOutputConnector<int>(actor, (candidate, ct) =>
            fixture.Inference.CommitAsync(admission with { ActivationId = Digest("untrusted-activation") }, candidate, ct));
        await Assert.That(await wrongActivation.CommitFinalAsync(retained, CancellationToken.None)).IsEqualTo(AgentCommitStatus.Stale);
        var wrongReader = new AgentFinalOutputConnector<int>(actor, (candidate, ct) =>
            fixture.Inference.CommitAsync(admission with { Executable = admission.Executable with { ResultReaderDigest = Digest("wrong-reader") } }, candidate, ct));
        await Assert.That(await wrongReader.CommitFinalAsync(retained, CancellationToken.None)).IsEqualTo(AgentCommitStatus.Stale);
        var bare = await fixture.Writer.CompleteAsync(
            intent.Address, work, lease.LeaseId, new(AllocationOutcomeKind.Succeeded), new(Schema, Json(7)));
        await Assert.That(bare.Status).IsEqualTo(OutcomeStatus.Conflict);
        await Assert.That(await fixture.FindOutcomeAsync(run.Tenant, work, 1)).IsNull();

        fixture.Fault.Cut(ExecutionTransaction.Outcome, "outcome-notice");
        await Assert.ThrowsAsync<FixtureFault>(() => connector.CommitFinalAsync(retained, CancellationToken.None).AsTask());
        using (var documents = fixture.Documents.QuerySession())
        {
            await Assert.That((await SqlSupervisorAndBatchStore.ListInferenceEvidenceAsync(fixture.Documents)).Count).IsZero();
            await Assert.That(await documents.Query<WorkflowResultDocument>().AnyAsync()).IsFalse();
        }

        await Assert.That(await fixture.FindOutcomeAsync(run.Tenant, work, 1)).IsNull();
        await Assert.That(await connector.CommitFinalAsync(retained, CancellationToken.None)).IsEqualTo(AgentCommitStatus.Committed);
        await Assert.That(await connector.CommitFinalAsync(retained, CancellationToken.None)).IsEqualTo(AgentCommitStatus.Duplicate);
        source.Index = "index-v3";
        source.Revision = "altered";
        await Assert.That(await worker.RunAndCommitAsync(7, actor, connector)).IsEqualTo(AgentCommitStatus.Stale);
        {
            var proof = (await SqlSupervisorAndBatchStore.ListInferenceEvidenceAsync(fixture.Documents)).Single();
            await Assert.That(proof.Address).IsEqualTo(intent.Address);
            await Assert.That(proof.ActivationId).IsEqualTo(admission.ActivationId);
            await Assert.That(proof.Executable).IsEqualTo(admission.Executable);
            await Assert.That(proof.Provenance.Actor).IsEqualTo("admitted");
            await Assert.That(proof.Provenance.ModelId).IsEqualTo("model-v1");
            await Assert.That(proof.Provenance.Retrieval!.IndexVersion).IsEqualTo("index-v3");
            await Assert.That(proof.Provenance.Retrieval.RetrievalProfile).IsEqualTo("notes-lexical-v1");
            var evidence = proof.Provenance.Evidence.Single();
            await Assert.That(evidence.Source).IsEqualTo("notes/document");
            await Assert.That(evidence.Revision).IsEqualTo("immutable-v1");
            await Assert.That(evidence.Sha256).IsEqualTo(Digest(JsonSerializer.Serialize("readable note")));
        }

        var published = new OutcomeNotification(intent.Address, work, 1);
        await Assert.That((await fixture.Coordinator.ResumeAsync(published)).Mutation?.NextIntent).IsNotNull();
        await Assert.That((await fixture.Coordinator.ResumeAsync(published)).Disposition).IsEqualTo(ContinuationDisposition.Ignored);
    }

    private static AgentWorker<int, string, int> CreateInferenceWorker(
        CompiledJobIdentity job, FixtureInferenceSource source, bool complete = true, string model = "model-v1") =>
        new(AgentWorkerBinding.FromManifest(Compile().Worker, new(job.Job, job.Version)), new FixtureInferenceProvider(complete, model), new AgentLimits { EvidenceItems = 2, EvidenceBytes = 4096, ToolCalls = 0 },
            (JsonTypeInfo<string>)JsonSerializerOptions.Default.GetTypeInfo(typeof(string)),
            (JsonTypeInfo<int>)JsonSerializerOptions.Default.GetTypeInfo(typeof(int)), [source]);

    private sealed class FixtureInferenceAuthority : IDurableInferenceAuthority
    {
        public ValueTask<string?> FindAdmittedActorAsync(
            WorkflowTransactionContext context, DispatchIntent intent, Guid workId, CancellationToken cancellationToken) =>
            ValueTask.FromResult<string?>(intent.Run.Tenant == "tenant-test" ? "admitted" : null);
    }

    private sealed class FixtureInferenceProvider(bool complete, string model) : IAgentProvider<int, string, int>
    {
        public string ModelId => model;

        public ValueTask<AgentInferenceResult<int>> InferAsync(AgentContext<int, string> context, CancellationToken cancellationToken) =>
            ValueTask.FromResult<AgentInferenceResult<int>>(complete ? new AgentFinal<int>(context.Input) : new AgentIncomplete<int>("paused"));
    }

    private sealed class FixtureInferenceSource : IAgentEvidenceSource<int, string>
    {
        public string Index { get; set; } = "index-v3";

        public string Revision { get; set; } = "immutable-v1";

        public async IAsyncEnumerable<AgentEvidence<string>> ReadAsync(
            AgentEvidenceRequest<int> request, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await Task.CompletedTask;
            yield return new("readable note", "notes/document", this.Revision, this.Index, "notes-lexical-v1");
        }
    }
}
