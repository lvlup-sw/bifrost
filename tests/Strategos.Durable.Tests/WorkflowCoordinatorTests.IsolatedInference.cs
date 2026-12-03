using System.Text.Json;

using Marten;

using Strategos.Agents.Workers;
using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow;
using Strategos.Durable.Workflow.Supervisor;
using Strategos.Execution;
using Strategos.Execution.Continuation;
using Strategos.Services.Compilation;

namespace Strategos.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments("verified")]
    [Arguments("wrong-actor")]
    [Arguments("wrong-launch")]
    [Arguments("wrong-model")]
    [Arguments("substituted-object")]
    public async Task IsolatedInferenceCommitsOnlyTheVerifiedArtifactForTheOriginalActor(string observation)
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(),
            workerInference: InferencePins(), isolatedInference: true, terminalFirst: true);
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var run = fixture.NewRun();
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(3));
        var principal = new RemoteJobPrincipal(run.Tenant, "original-reviewer");
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => fixture.Coordinator.StartAuthenticatedAsync(
            principal with { TenantId = "other" }, run, Json(2), inputs));

        fixture.Fault.Cut(ExecutionTransaction.Request);
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Coordinator.StartAuthenticatedAsync(principal, run, Json(2), inputs));
        await Assert.That(await fixture.ReadRunAsync(run)).IsNull();
        var intent = (await fixture.Coordinator.StartAuthenticatedAsync(principal, run, Json(2), inputs))!;
        await Assert.ThrowsAsync<InvalidOperationException>(() => fixture.Coordinator.StartAuthenticatedAsync(
            principal with { ActorId = "impersonator" }, run, Json(2), inputs));
        await Assert.That((await fixture.ReadRunAsync(run))!.IngressActor).IsEqualTo(principal.ActorId);

        var workId = await fixture.WaitForAsync("authenticated visit admission", async () =>
            (await fixture.ReadVisitAsync(intent.InvocationId))?.Visit.WorkId);
        var claim = (await fixture.Supervisor.ClaimAsync(intent.Address, workId))!;
        var launched = await fixture.Supervisor.AdvanceAsync(claim);
        var request = runner.Assignment(launched.LaunchId!.Value);
        await Assert.That(request.IngressActor).IsEqualTo(principal.ActorId);
        await Assert.That(JsonSerializer.Serialize(request)).DoesNotContain(claim.LeaseId.ToString());

        var job = new CompiledJobIdentity("durable-proof", request.Executable.Job.Name, request.Executable.Job.Version);
        var actor = observation == "wrong-actor" ? "impersonator" : request.IngressActor!;
        var attemptId = observation == "wrong-launch" ? Guid.NewGuid() : request.LaunchId;
        var attempt = new AgentAttempt(job, new(request.Address.Tenant, actor, []),
            request.Address.InvocationId.ToString("N"), request.Address.Generation, attemptId.ToString("N"));
        var worker = CreateInferenceWorker(job, new FixtureInferenceSource(), model: observation == "wrong-model" ? "changed" : "model-v1");
        var connector = new AgentFinalOutputConnector<int>(attempt, (candidate, _) =>
        {
            runner.PublishInference(request.LaunchId, candidate, substituteBytes: observation == "substituted-object");
            return ValueTask.FromResult(WorkerInferenceCommitStatus.Committed);
        });
        await worker.RunAndCommitAsync(27, attempt, connector);

        if (observation == "verified")
        {
            fixture.Fault.Cut(ExecutionTransaction.Outcome, "outcome-notice");
            await Assert.ThrowsAsync<FixtureFault>(() => fixture.Supervisor.AdvanceAsync(claim));
            await Assert.That(await fixture.FindOutcomeAsync(run.Tenant, workId, 1)).IsNull();
            using var before = fixture.Documents.QuerySession();
            await Assert.That(await before.Query<WorkflowInferenceEvidenceDocument>().AnyAsync()).IsFalse();
        }

        await Assert.That((await fixture.Supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        var outcome = (await fixture.FindOutcomeAsync(run.Tenant, workId, 1))!;
        using var documents = fixture.Documents.QuerySession();
        if (observation == "verified")
        {
            await Assert.That(outcome.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Succeeded);
            var recorded = await documents.Query<WorkflowInferenceEvidenceDocument>().SingleAsync();
            await Assert.That(recorded.IsolatedLaunchId).IsEqualTo(request.LaunchId);
            await Assert.That(recorded.Provenance.Actor).IsEqualTo(principal.ActorId);
            await Assert.That(recorded.Provenance.Retrieval!.IndexVersion).IsEqualTo("index-v3");
            await Assert.That(recorded.Artifact).IsEqualTo(runner.VerifiedArtifact);
            await Assert.That(recorded.Artifact!.ObjectVersion).IsEqualTo("inference-version-one");
        }
        else
        {
            await Assert.That(outcome.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.ReviewRequired);
            await Assert.That(await documents.Query<WorkflowInferenceEvidenceDocument>().AnyAsync()).IsFalse();
        }
    }
}
