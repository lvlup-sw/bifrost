using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task StalledAttemptUsesOwnTimeout()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        using var child = new Process { StartInfo = new ProcessStartInfo("sleep") { ArgumentList = { "90" } } };
        bool started = false;
        var runner = new SupervisorRunner
        {
            LoseResponse = false,
            StartAnswer = _ =>
            {
                started = child.Start();
                return null;
            },
            StopProcess = async (_, token) =>
            {
                child.Kill();
                await child.WaitForExitAsync(token);
            },
        };
        var limits = NewSupervisorLimits() with { ExecutionTimeout = TimeSpan.FromSeconds(1) };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits);
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture, token: ct);
        try
        {
            var launch = (await supervisor.AdvanceAsync(claim, ct)).LaunchId!.Value;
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
            await Assert.That((await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1))!.Outcome.Kind)
                .IsEqualTo(AllocationOutcomeKind.ReviewRequired);
        }
        finally
        {
            if (started && !child.HasExited) child.Kill();
        }

        await AssertRetiredDirectAsync(false, ct);
        await AssertRetiredDirectAsync(true, ct);
    }

    private static async Task AssertRetiredDirectAsync(bool shutdown, CancellationToken ct, bool carrier = true)
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stopped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        int calls = 0;
        var budget = shutdown ? TimeSpan.FromSeconds(30) : TimeSpan.FromSeconds(2);
        await using var fixture = await Fixture.StartAsync(
            supervisedLimits: NewSupervisorLimits() with { ExecutionTimeout = budget },
            allocationLimits: new AllocationLimits { Pool = 1, PerTenant = 1, MaximumAdmissionWindow = carrier ? TimeSpan.FromHours(1) : null },
            polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
            effects: true, effectPlan: new FixtureRerunEffectPlan(),
            configureProducer: services => services.AddBifrostWorkerDrain(TimeSpan.FromMilliseconds(250)),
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
        var intent = (await fixture.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct))!;
        Guid work;
        try
        {
            await entered.Task.WaitAsync(ct);
            work = (await fixture.ReadVisitAsync(intent.InvocationId))!.Visit.WorkId!.Value;
            if (shutdown) fixture.Services.GetRequiredService<DurableWorkerDrain>().BeginDrain();
            await stopped.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
            if (carrier)
            {
                await fixture.WaitForAsync("noncooperative execution to enter review",
                    async () => await fixture.FindOutcomeAsync(run.Tenant, work, 1) is null ? null : work, ct);
                var receipt = (await fixture.FindOutcomeAsync(run.Tenant, work, 1))!;
                await Assert.That(receipt.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.ReviewRequired);
            }
            else
            {
                await fixture.WaitForAsync("noncooperative slot to enter review",
                    async () => await KernelRunStatusAsync(run.Tenant, run.Scope) == "ReviewRequired" ? work : null, ct);
            }

            await Assert.That(finished.Task.IsCompleted).IsFalse();
        }
        finally
        {
            release.Set();
        }

        await finished.Task.WaitAsync(ct);
        if (carrier)
        {
            await Assert.That((await fixture.FindOutcomeAsync(run.Tenant, work, 1))!.Outcome.Kind)
                .IsEqualTo(AllocationOutcomeKind.ReviewRequired);
        }
        else
        {
            await Assert.That(await KernelRunStatusAsync(run.Tenant, run.Scope)).IsEqualTo("ReviewRequired");
        }

        await Assert.That(Volatile.Read(ref calls)).IsEqualTo(1);
    }
}
