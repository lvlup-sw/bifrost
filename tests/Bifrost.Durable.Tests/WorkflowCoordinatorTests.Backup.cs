using System.Text.Json;

using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Bifrost.Conventions.LockWaitTimingControl]
    public async Task RetiredBackupRejectsLateResult()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(50));
        var ct = timeout.Token;
        await using var receiver = await EffectReceiver.StartAsync(ct);
        var runner = new SupervisorRunner
        {
            LoseResponse = false,
            ReconcileEffect = async (key, token) =>
                await receiver.SendAsync(key, token) == "accepted:" + key.ToString("N")
                    ? WorkerEffectDecision.SafeToRetry : WorkerEffectDecision.Unknown,
        };
        var definition = Service.Create("durable-proof");
        var number = new Schema<int>(Schema);
        var job = definition.Job("execute", 1, number, number).In(definition.Pool("logical"));
        job.Recovery(JobRecovery.Idempotent);
        job.Handler("durable.execute");
        definition.Workflow("flow", 1, number)
            .Loop("again", 5, "diff.under30", DiffUnder30, "backup", "done")
            .Dispatch("backup", job, d => d.Request("durable.request", Project)
                .Operation("diff.opkey", DiffOpKey).Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "again"), policy => policy.Retry(2, TimeSpan.Zero))
            .End("done");
        var compiled = ServiceCompiler.Compile(definition.Build());
        var limits = NewSupervisorLimits() with { ExecutionTimeout = TimeSpan.FromSeconds(2), SpendLimit = 30 };
        await using var fixture = await Fixture.StartAsync(
            service: compiled.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiled.Diagnostics)),
            supervisedRunner: runner, supervisedLimits: limits,
            customBindings: (binding, args, context) => binding.Id switch
            {
                "durable.request" => args[0],
                "durable.reduce" => args[1],
                "durable.deadline" => context.Facts,
                "diff.under30" => JsonSerializer.SerializeToElement(args[0].GetInt32() < 30),
                "diff.opkey" => JsonSerializer.SerializeToElement($"op-{args[0].GetInt32()}"),
                _ => throw new InvalidOperationException(binding.Id),
            });
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var run = fixture.NewRun();
        var started = (await fixture.Coordinator.StartAsync(run, Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        var first = await ClaimSupervisedAsync(fixture, started, ct);
        var original = (await supervisor.AdvanceAsync(first, ct)).LaunchId ?? throw new InvalidOperationException("Expected non-null value.");
        var key = runner.EffectIdFor(original);
        await receiver.SendAsync(key, ct);
        await Task.Delay(limits.ExecutionTimeout + TimeSpan.FromMilliseconds(50), ct);
        await Assert.That((await supervisor.AdvanceAsync(first, ct)).Disposition).IsEqualTo(SupervisorDisposition.Waiting);
        await Assert.That(runner.Reconciled).IsEqualTo(1);
        var retry = TestValue.Required((await supervisor.AdvanceAsync(first, ct)).LaunchId);
        await Assert.That(retry).IsNotEqualTo(original);
        await Assert.That(runner.EffectIdFor(retry)).IsEqualTo(key);
        await receiver.SendAsync(key, ct);
        runner.Succeed(retry, 27);
        await Assert.That((await supervisor.AdvanceAsync(first, ct)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        var second = await fixture.WaitForAsync("next backup", async () =>
        {
            var current = (await fixture.ReadRunAsync(run))?.CurrentInvocation;
            return current != first.Address.InvocationId ? current : null;
        }, ct);
        var next = await ClaimSupervisedAddressAsync(fixture, first.Address with { InvocationId = second }, ct);
        var launch = TestValue.Required((await supervisor.AdvanceAsync(next, ct)).LaunchId);
        await Assert.That(runner.EffectIdFor(launch)).IsNotEqualTo(key);
        runner.Succeed(original, 27);
        await Assert.That(await supervisor.VerifyLaunchAuthorityAsync(first, original, ct)).IsFalse();
        await Assert.That((await supervisor.AdvanceAsync(first, ct)).Disposition).IsEqualTo(SupervisorDisposition.LeaseLost);
        var late = await fixture.Writer.CompleteAsync(first.Address, first.WorkId, first.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(99)));
        await Assert.That(late.Status == OutcomeStatus.Applied).IsFalse();
        await Assert.That(await fixture.FindOutcomeAsync(next.Address.Tenant, next.WorkId, 1)).IsNull();
        await Assert.That(await supervisor.VerifyLaunchAuthorityAsync(next, launch, ct)).IsTrue();
        await Assert.That(await receiver.CountAsync(ct)).IsEqualTo(1L);
        await Assert.That(receiver.Requests.Length).IsEqualTo(3);
    }
}
