using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;

using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Bifrost.Conventions.LockWaitTimingControl]
    public async Task StalledAttemptUsesOwnTimeout()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        using var child = new Process { StartInfo = new ProcessStartInfo("sleep") { ArgumentList = { "90" } } };
        bool started = false;
        var runner = new SupervisorRunner
        {
            LoseResponse = false,
            StartAnswer = _ =>
            {
                started = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(child);
                return null;
            },
            StopProcess = async (_, token) =>
            {
                child.Kill();
                await child.WaitForExitAsync(token);
            },
        };
        var limits = NewSupervisorLimits() with { ExecutionTimeout = TestTiming.Deadline(TimeSpan.FromSeconds(1)) };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits);
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture, token: ct);
        try
        {
            var launch = (await supervisor.AdvanceAsync(claim, ct)).LaunchId ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(child.HasExited).IsFalse();
            var remaining = runner.RequestFor(launch).ExecutionDeadline - DateTimeOffset.UtcNow;
            await Assert.That(remaining > TimeSpan.Zero && remaining <= limits.ExecutionTimeout).IsTrue();
            await Task.Delay(remaining + TimeSpan.FromMilliseconds(50), ct);
            await Assert.That((await supervisor.AdvanceAsync(claim, ct)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
            await Assert.That(child.HasExited).IsTrue();
            await Assert.That(await supervisor.VerifyLaunchAuthorityAsync(claim, launch, ct)).IsFalse();
            var late = await fixture.Writer.CompleteAsync(claim.Address, claim.WorkId, claim.LeaseId,
                new(AllocationOutcomeKind.Succeeded), new(Schema, Json(99)));
            await Assert.That(late.Status == OutcomeStatus.Applied).IsFalse();
            await Assert.That(((await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1)) ?? throw new InvalidOperationException("Expected non-null value.")).Outcome.Kind)
                .IsEqualTo(AllocationOutcomeKind.ReviewRequired);
        }
        finally
        {
            if (started && !child.HasExited) child.Kill();
        }

        await AssertRetiredDirectAsync(false, ct);
        await AssertRetiredDirectAsync(true, ct);
    }

    /// <summary>Stages a standalone document visit because a workflow-only host has no document pump.</summary>
    private static async Task AssertRetiredDirectAsync(bool shutdown, CancellationToken ct)
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stopped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        int calls = 0;
        var compiled = Compile();
        var job = compiled.Worker.Jobs.Single();
        var key = new JobKeyV1(compiled.Worker.Header.ServiceKey, job.Key.Name, job.Key.Version);
        var budget = shutdown ? TimeSpan.FromSeconds(30) : TimeSpan.FromSeconds(2);
        await using var fixture = await Fixture.StartAsync(
            supervisedLimits: NewSupervisorLimits() with { ExecutionTimeout = budget },
            polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
            effects: true, effectPlan: new FixtureRerunEffectPlan(),
            service: compiled,
            configureProducer: services =>
            {
                services.AddBifrostWorkerDrain(TimeSpan.FromMilliseconds(250));
                services.AddSingleton<IJobStartPolicy>(new ProducerPolicy());
                services.AddSingleton(RemoteJobInput.Create(key, job.InputSchema, FixtureFairnessJson.Default.Int32));
                services.AddDurableJobStarts(compiled.JobsFor(ServiceRole.Worker));
            },
            inProcessWorker: (input, _, token) =>
            {
                Interlocked.Increment(ref calls);
                using var registration = token.Register(() => stopped.TrySetResult());
                entered.TrySetResult();
                release.Wait(ct);
                finished.TrySetResult();
                return ValueTask.FromResult(input + 10);
            });
        var run = fixture.NewRun();
        var intent = await fixture.StageDispatchAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)),
            ct, actor: "supervisor-test", wakePool: true);
        Guid work;
        try
        {
            await entered.Task.WaitAsync(ct);
            work = (await fixture.ReadAssignedWorkAsync(intent)) ?? throw new InvalidOperationException("Expected non-null value.");
            if (shutdown) fixture.Services.GetRequiredService<DurableWorkerDrain>().BeginDrain();
            await stopped.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
            await fixture.WaitForAsync("noncooperative execution to enter review",
                async () => await fixture.FindOutcomeAsync(run.Tenant, work, 1) is null ? null : work, ct);
            var receipt = TestValue.Required(await fixture.FindOutcomeAsync(run.Tenant, work, 1));
            await Assert.That(receipt.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.ReviewRequired);
            await Assert.That(finished.Task.IsCompleted).IsFalse();
        }
        finally
        {
            release.Set();
        }

        await finished.Task.WaitAsync(ct);
        await Assert.That(TestValue.Required(await fixture.FindOutcomeAsync(run.Tenant, work, 1)).Outcome.Kind)
            .IsEqualTo(AllocationOutcomeKind.ReviewRequired);
        await Assert.That(Volatile.Read(ref calls)).IsEqualTo(1);
    }
}
