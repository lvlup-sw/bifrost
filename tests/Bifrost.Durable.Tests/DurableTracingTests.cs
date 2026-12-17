using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution.Continuation;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

[NotInParallel(nameof(DurableTracingTests))]
public sealed class DurableTracingTests
{
    private const string Digest = "25fd98b1d2ec33aa4b9d96d38a614e6b5a2b3eaebbaed3d625a3dc4a92ed3ce8";

    [Test]
    public async Task SourceNameMatchesThePublishedConstant()
    {
        await Assert.That(DurableTracing.Source.Name).IsEqualTo(BifrostDurableTelemetry.ActivitySourceName);
        await Assert.That(BifrostDurableTelemetry.ActivitySourceName).IsEqualTo("Bifrost.Durable");
    }

    [Test]
    public async Task AdmissionSpanCarriesInvocationWorkAndStatusWithoutTenantOrScope()
    {
        using var capture = new Capture();
        var address = new DispatchAddress("tenant-private", "scope-private", 3, Guid.NewGuid());
        var workId = Guid.NewGuid();

        var result = await DurableTracing.TraceAdmissionAsync(address,
            () => Task.FromResult(new AdmissionResult(AdmissionStatus.Accepted, new(address.InvocationId, workId, DateTimeOffset.UtcNow))));

        await Assert.That(result.Status).IsEqualTo(AdmissionStatus.Accepted);
        var span = capture.Single(DurableTracing.Admit);
        await Assert.That(span.GetTagItem(DurableTracing.InvocationIdTag)).IsEqualTo(address.InvocationId.ToString("D"));
        await Assert.That(span.GetTagItem(DurableTracing.WorkIdTag)).IsEqualTo(workId.ToString("D"));
        await Assert.That(span.GetTagItem(DurableTracing.AdmissionTag)).IsEqualTo("Accepted");
        await Assert.That(span.TagObjects.Any(tag => tag.Value is string text && text.Contains("private", StringComparison.Ordinal))).IsFalse();
    }

    [Test]
    public async Task ClaimSpanRecordsWhetherTheLeaseWasAcquired()
    {
        using var capture = new Capture();
        var address = new DispatchAddress("tenant", "scope", 1, Guid.NewGuid());
        var workId = Guid.NewGuid();
        var lease = Guid.NewGuid();

        await DurableTracing.TraceClaimAsync(address, workId, () => Task.FromResult<SupervisedClaim?>(new(address, workId, lease)));
        await DurableTracing.TraceClaimAsync(address, workId, () => Task.FromResult<SupervisedClaim?>(null));

        var spans = capture.All(DurableTracing.Claim);
        await Assert.That(spans.Count).IsEqualTo(2);
        await Assert.That(spans[0].GetTagItem(DurableTracing.ClaimedTag) is true).IsTrue();
        await Assert.That(spans[0].GetTagItem(DurableTracing.LeaseIdTag)).IsEqualTo(lease.ToString("D"));
        await Assert.That(spans[1].GetTagItem(DurableTracing.ClaimedTag) is false).IsTrue();
        await Assert.That(spans[1].GetTagItem(DurableTracing.LeaseIdTag)).IsNull();
    }

    [Test]
    public async Task RunnerSpanCarriesLaunchEffectAndObservedState()
    {
        using var capture = new Capture();
        var launch = NewLaunch();

        await DurableTracing.TraceRunnerAsync(DurableTracing.Launch, launch,
            () => ValueTask.FromResult(new IsolatedWorkerObservation(IsolatedWorkerState.Running)));

        var span = capture.Single(DurableTracing.Launch);
        await Assert.That(span.GetTagItem(DurableTracing.LaunchIdTag)).IsEqualTo(launch.Id.ToString("D"));
        await Assert.That(span.GetTagItem(DurableTracing.EffectIdTag)).IsEqualTo(launch.Request.EffectId.ToString("D"));
        await Assert.That(span.GetTagItem(DurableTracing.WorkIdTag)).IsEqualTo(launch.WorkId.ToString("D"));
        await Assert.That(span.GetTagItem(DurableTracing.WorkerStateTag)).IsEqualTo("Running");
        await Assert.That(span.Status).IsEqualTo(ActivityStatusCode.Unset);
    }

    [Test]
    public async Task SupervisionSpanMarksErrorsAndRethrowsTheOriginalException()
    {
        using var capture = new Capture();
        var launch = NewLaunch();
        var claim = new SupervisedClaim(launch.Request.Address, launch.WorkId, Guid.NewGuid());

        var thrown = await Assert.ThrowsAsync<WorkerLaunchUncertainException>(() => DurableTracing.TraceSupervisionAsync(
            DurableTracing.Stop, claim, launch, () => Task.FromException<SupervisorResult>(new WorkerLaunchUncertainException("lost"))));

        await Assert.That(thrown!.Message).IsEqualTo("lost");
        var span = capture.Single(DurableTracing.Stop);
        await Assert.That(span.Status).IsEqualTo(ActivityStatusCode.Error);
        await Assert.That(span.GetTagItem(DurableTracing.LaunchIdTag)).IsEqualTo(launch.Id.ToString("D"));
    }

    [Test]
    public async Task SupervisionSpanRecordsTheDisposition()
    {
        using var capture = new Capture();
        var launch = NewLaunch();
        var claim = new SupervisedClaim(launch.Request.Address, launch.WorkId, Guid.NewGuid());

        await DurableTracing.TraceSupervisionAsync(DurableTracing.Finish, claim, launch,
            () => Task.FromResult(new SupervisorResult(SupervisorDisposition.Committed, launch.Id)));

        var span = capture.Single(DurableTracing.Finish);
        await Assert.That(span.GetTagItem(DurableTracing.DispositionTag)).IsEqualTo("Committed");
        await Assert.That(span.GetTagItem(DurableTracing.LeaseIdTag)).IsEqualTo(claim.LeaseId.ToString("D"));
    }

    [Test]
    public async Task WorkflowStartResumeAndEffectSpansPropagateW3CEnvelopeTraceContextWithoutLeakingTenant()
    {
        using var capture = new Capture();
        var runId = Guid.NewGuid();
        var address = new DispatchAddress("tenant-secret", "scope-secret", 2, Guid.NewGuid());
        var workId = Guid.NewGuid();
        var leaseId = Guid.NewGuid();

        string? capturedTraceParent = null;
        await DurableTracing.TraceWorkflowStartAsync("fulfill-order", 1, 2, runId, () =>
        {
            var headers = DurableTracing.CaptureOutboxHeaders();
            headers?.TryGetValue(DurableTracing.TraceParentHeader, out capturedTraceParent);
            return Task.FromResult(42);
        });

        await Assert.That(capturedTraceParent).IsNotNull();
        var startSpan = capture.Single(DurableTracing.WorkflowStart);
        await Assert.That(startSpan.GetTagItem(DurableTracing.WorkflowTag)).IsEqualTo("fulfill-order@1");
        await Assert.That(startSpan.TagObjects.Any(tag => tag.Value is string text && text.Contains("secret", StringComparison.Ordinal))).IsFalse();

        var incoming = new DurableMessageEnvelope(
            Guid.NewGuid(),
            Headers: new Dictionary<string, string?>(StringComparer.Ordinal)
            {
                [DurableTracing.TraceParentHeader] = capturedTraceParent,
            });
        var notice = new OutcomeNotification(address, workId, 1);
        var decision = await DurableTracing.TraceWorkflowResumeAsync(
            notice,
            incoming,
            () => Task.FromResult(new ContinuationDecision(ContinuationDisposition.Ignored)));

        await Assert.That(decision.Disposition).IsEqualTo(ContinuationDisposition.Ignored);
        var resumeSpan = capture.Single(DurableTracing.WorkflowResume);
        await Assert.That(resumeSpan.TraceId).IsEqualTo(startSpan.TraceId);
        await Assert.That(resumeSpan.ParentSpanId).IsEqualTo(startSpan.SpanId);
        await Assert.That(resumeSpan.TagObjects.Any(tag => tag.Value is string text && text.Contains("secret", StringComparison.Ordinal))).IsFalse();

        var effectClaim = new Bifrost.Durable.Workflow.Effects.WorkflowEffectClaim(address, workId, leaseId);
        var effectResult = await DurableTracing.TraceEffectAsync(
            DurableTracing.EffectTransactional,
            effectClaim,
            () => Task.FromResult(new Bifrost.Durable.Workflow.Effects.WorkflowEffectResult(
                Bifrost.Durable.Workflow.Effects.WorkflowEffectDisposition.Recorded)));

        await Assert.That(effectResult.Disposition).IsEqualTo(Bifrost.Durable.Workflow.Effects.WorkflowEffectDisposition.Recorded);
        var effectSpan = capture.Single(DurableTracing.EffectTransactional);
        await Assert.That(effectSpan.GetTagItem(DurableTracing.EffectDispositionTag)).IsEqualTo("Recorded");
        await Assert.That(effectSpan.TagObjects.Any(tag => tag.Value is string text && text.Contains("secret", StringComparison.Ordinal))).IsFalse();
    }

    private static WorkflowSupervisorLaunch NewLaunch()
    {
        var launchId = Guid.NewGuid();
        var address = new DispatchAddress("tenant", "scope", 1, Guid.NewGuid());
        var request = new IsolatedWorkerRequest(launchId, address, Guid.NewGuid(), Digest,
            new ActivatedJobExecutable(new("trusted-worker", 1), "worker", Digest, Digest, Digest, Digest), "input", "result",
            JsonSerializer.SerializeToElement(2), DateTimeOffset.UtcNow.AddMinutes(1), 1);
        return new(launchId, Guid.NewGuid(), "budget", 1, request, SupervisorLaunchPhase.Reserved, 1, TimeSpan.Zero);
    }

    private sealed class Capture : IDisposable
    {
        private readonly ConcurrentQueue<Activity> stopped = new();
        private readonly ActivityListener listener;

        public Capture()
        {
            this.listener = new ActivityListener
            {
                ShouldListenTo = source => source.Name == BifrostDurableTelemetry.ActivitySourceName,
                Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
                ActivityStopped = this.stopped.Enqueue,
            };
            ActivitySource.AddActivityListener(this.listener);
        }

        public List<Activity> All(string name) => this.stopped.Where(activity => activity.OperationName == name).ToList();

        public Activity Single(string name) => this.All(name).Single();

        public void Dispose() => this.listener.Dispose();
    }
}
