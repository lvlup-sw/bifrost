using System.Security.Claims;
using System.Text.Json;

using Bifrost.AspNetCore;

using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;

using Bifrost.Agents.Workers;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments("verified")]
    [Arguments("verified-custom-store")]
    [Arguments("wrong-actor")]
    [Arguments("wrong-launch")]
    [Arguments("wrong-model")]
    [Arguments("substituted-object")]
    [Arguments("wrong-storage-tenant")]
    [Arguments("wrong-storage-version")]
    [Arguments("missing-storage-key")]
    public async Task IsolatedInferenceCommitsOnlyTheVerifiedArtifactForTheOriginalActor(string observation)
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        bool customStore = observation == "verified-custom-store";
        bool verified = observation == "verified" || customStore;
        var authority = customStore ? null : new InferenceArtifactAuthority(runner, observation);
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(),
            workerInference: InferencePins(), isolatedInference: customStore, inferenceArtifacts: authority, terminalFirst: true);
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var run = fixture.NewRun();
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(3));
        var principal = new RemoteJobPrincipal { TenantId = run.Tenant, ActorId = "original-reviewer" };
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => fixture.Coordinator.StartAuthenticatedAsync(
            principal with { TenantId = "other" }, run, Json(2), inputs));

        fixture.Fault.Cut(ExecutionTransaction.Request);
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Coordinator.StartAuthenticatedAsync(principal, run, Json(2), inputs));
        await Assert.That(await fixture.ReadRunAsync(run)).IsNull();
        const string ingressPolicy = "workflow-review-start";
        await using var ingressServices = new ServiceCollection().AddLogging().AddBifrostWorkflowHttpIngress()
            .AddAuthorization(options => options.AddPolicy(ingressPolicy, policy => policy.RequireAuthenticatedUser()
                .RequireClaim("review-grant", "start")
                .RequireAssertion(check => check.Resource is WorkflowHttpStartResource target &&
                    target.Run == run && target.Principal == principal)))
            .BuildServiceProvider();
        var authorized = Ingress(principal, true, true);
        if (observation == "verified")
        {
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() => Ingress(principal, false, true)
                .StartBifrostWorkflowAsync(ingressPolicy, run, Json(2), inputs, fixture.Coordinator.StartAuthenticatedAsync));
            var ungranted = Ingress(principal, true, false);
            ungranted.User.AddIdentity(new ClaimsIdentity([new Claim("review-grant", "start")]));
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() => ungranted
                .StartBifrostWorkflowAsync(ingressPolicy, run, Json(2), inputs, fixture.Coordinator.StartAuthenticatedAsync));
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() => Ingress(principal with { TenantId = "other" }, true, true)
                .StartBifrostWorkflowAsync(ingressPolicy, run, Json(2), inputs, fixture.Coordinator.StartAuthenticatedAsync));
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() => Ingress(principal with { ActorId = "impersonator" }, true, true)
                .StartBifrostWorkflowAsync(ingressPolicy, run, Json(2), inputs, fixture.Coordinator.StartAuthenticatedAsync));
            var ambiguous = Ingress(principal, true, true);
            ((ClaimsIdentity)(ambiguous.User.Identity ?? throw new InvalidOperationException("Expected non-null value."))).AddClaim(new Claim(ClaimTypes.NameIdentifier, "impersonator"));
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() => ambiguous
                .StartBifrostWorkflowAsync(ingressPolicy, run, Json(2), inputs, fixture.Coordinator.StartAuthenticatedAsync));
            var otherScope = run with { Scope = "other" };
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() => authorized
                .StartBifrostWorkflowAsync(ingressPolicy, otherScope, Json(2), inputs, fixture.Coordinator.StartAuthenticatedAsync));
            await Assert.That(await fixture.ReadRunAsync(run)).IsNull();
            await Assert.That(await fixture.ReadRunAsync(otherScope)).IsNull();
        }

        var intent = (await authorized.StartBifrostWorkflowAsync(ingressPolicy, run, Json(2), inputs,
            fixture.Coordinator.StartAuthenticatedAsync)) ?? throw new InvalidOperationException("Expected non-null value.");
        var repeated = await fixture.Coordinator.StartAuthenticatedAsync(principal with { ActorId = "impersonator" }, run, Json(2), inputs);
        await Assert.That(repeated?.InvocationId).IsEqualTo(intent.InvocationId);
        await Assert.That(TestValue.Required(await fixture.ReadRunAsync(run)).IngressActor).IsEqualTo(principal.ActorId);

        var claim = await ClaimSupervisedAsync(fixture, intent);
        var workId = claim.WorkId;
        var launched = await fixture.Supervisor.AdvanceAsync(claim);
        var request = runner.Assignment(launched.LaunchId ?? throw new InvalidOperationException("Expected non-null value."));
        await Assert.That(request.IngressActor).IsEqualTo(principal.ActorId);
        await Assert.That(JsonSerializer.Serialize(request)).DoesNotContain(claim.LeaseId.ToString());

        var job = new CompiledJobIdentity("durable-proof", request.Executable.Job.Name, request.Executable.Job.Version);
        var actor = observation == "wrong-actor" ? "impersonator" : TestValue.Required(request.IngressActor);
        var attemptId = observation == "wrong-launch" ? Guid.NewGuid() : request.LaunchId;
        var attempt = new AgentAttempt(job, new() { Tenant = request.Address.Tenant, Actor = actor, Grants = [] },
            request.Address.InvocationId.ToString("N"), request.Address.Generation, attemptId.ToString("N"));
        var worker = CreateInferenceWorker(job, new FixtureInferenceSource(), model: observation == "wrong-model" ? "changed" : "model-v1");
        var connector = new AgentFinalOutputConnector<int>(attempt, (candidate, _) =>
        {
            runner.PublishInference(request.LaunchId, candidate, substituteBytes: observation == "substituted-object");
            return ValueTask.FromResult(WorkerInferenceCommitStatus.Committed);
        });
        await worker.RunAndCommitAsync(27, attempt, connector);

        if (verified)
        {
            fixture.Fault.Cut(ExecutionTransaction.Outcome, "workflow-result");
            await Assert.ThrowsAsync<FixtureFault>(() => fixture.Supervisor.AdvanceAsync(claim));
            await Assert.That(await fixture.FindOutcomeAsync(run.Tenant, workId, 1)).IsNull();
            await Assert.That((await SqlSupervisorAndBatchStore.ListInferenceEvidenceAsync(fixture.Documents)).Count).IsZero();
            await Assert.That(TestValue.Required(await fixture.ReadRunAsync(run)).TerminalOutcome).IsNull();
        }

        await Assert.That((await fixture.Supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        var outcome = TestValue.Required(await fixture.FindOutcomeAsync(run.Tenant, workId, 1));
        await Assert.That(outcome.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Succeeded);
        var saved = TestValue.Required(await fixture.ReadRunAsync(run));
        if (observation is "wrong-storage-tenant" or "wrong-storage-version")
        {
            await Assert.That(TestValue.Required(authority).Opened).IsNull();
        }
        else if (authority is not null)
        {
            await Assert.That(authority.Opened?.Version).IsEqualTo("inference-version-one");
            await Assert.That(authority.Opened?.KeyVersion).IsEqualTo("fixture-inference-key");
        }

        if (verified)
        {
            await Assert.That(saved.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(saved.State.GetInt32()).IsEqualTo(27);
            var recorded = (await SqlSupervisorAndBatchStore.ListInferenceEvidenceAsync(fixture.Documents)).Single();
            await Assert.That(recorded.IsolatedLaunchId).IsEqualTo(request.LaunchId);
            await Assert.That(recorded.Provenance.Actor).IsEqualTo(principal.ActorId);
            await Assert.That((recorded.Provenance.Retrieval ?? throw new InvalidOperationException("Expected non-null value.")).IndexVersion).IsEqualTo("index-v3");
            await Assert.That(recorded.Artifact).IsEqualTo(runner.VerifiedArtifact);
            await Assert.That(TestValue.Required(recorded.Artifact).ObjectVersion).IsEqualTo("inference-version-one");
        }
        else
        {
            await Assert.That(saved.TerminalOutcome).IsEqualTo(EdgeKind.ReviewRequired);
            await Assert.That(saved.State.GetInt32()).IsEqualTo(2);
            await Assert.That((await SqlSupervisorAndBatchStore.ListInferenceEvidenceAsync(fixture.Documents)).Count).IsZero();
        }

        DefaultHttpContext Ingress(RemoteJobPrincipal actor, bool authenticated, bool granted)
        {
            var identity = new ClaimsIdentity(
                [new(JobHttpClaimsResolver.TenantClaim, actor.TenantId), new(ClaimTypes.NameIdentifier, actor.ActorId)],
                authenticated ? "fixture" : null);
            if (granted)
            {
                identity.AddClaim(new Claim("review-grant", "start"));
            }

            return new DefaultHttpContext { RequestServices = ingressServices, User = new ClaimsPrincipal(identity) };
        }
    }

    private sealed class InferenceArtifactAuthority(SupervisorRunner runner, string observation)
        : IWorkerRecoveryArtifactSource, IRecoveryArtifactReader
    {
        private IsolatedWorkerRequest? request;
        private WorkerResultArtifact? artifact;

        public RecoveryReference? Opened { get; private set; }

        public ValueTask<WorkerRecoveryArtifact?> FindAsync(IsolatedWorkerRequest request, WorkerResultArtifact artifact,
            CancellationToken cancellationToken)
        {
            this.request = request;
            this.artifact = artifact;
            string scope = observation == "wrong-storage-tenant" ? "another-tenant" : request.Address.Tenant;
            string version = observation == "wrong-storage-version" ? "another-version" : artifact.ObjectVersion;
            return ValueTask.FromResult<WorkerRecoveryArtifact?>(new(new(scope, RecoveryReferenceKind.Object,
                artifact.Reference.Location, version, artifact.Reference.Length, artifact.Reference.Sha256,
                "fixture-inference-key"), DateTimeOffset.UtcNow.AddHours(1)));
        }

        public async ValueTask<RecoveryArtifactRead> OpenVerifiedVersionAsync(RecoveryReference reference,
            CancellationToken cancellationToken)
        {
            this.Opened = reference;
            if (observation == "missing-storage-key")
            {
                return new RecoveryArtifactRead.KeyUnavailable();
            }

            var stream = await runner.OpenAsync(this.request ?? throw new InvalidOperationException("Expected non-null value."), this.artifact ?? throw new InvalidOperationException("Expected non-null value."), cancellationToken);
            return stream is null ? new RecoveryArtifactRead.VersionUnavailable() : new RecoveryArtifactRead.Available(stream);
        }
    }
}
