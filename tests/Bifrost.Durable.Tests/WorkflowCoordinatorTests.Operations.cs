using System.Collections.Concurrent;
using System.Collections.Immutable;

using Microsoft.Extensions.DependencyInjection;

using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private static DurableJobRoute MeteredRoute(CompiledService service, DurableJobRoute route,
        DurableDependencyQuota quota, Func<int, string?>? select = null, string provider = "provider")
    {
        var handle = new JobHandle<int, int>(new(service.Worker.Header.ServiceKey, route.Job.Name, route.Job.Version), Schema, Schema);
        var selector = DurableDependencyBinding.Create(service.Digest, handle, FixtureFairnessJson.Default.Int32,
            new Dictionary<string, DurableDependencyQuota> { [provider] = quota, ["other"] = quota }, select ?? (_ => provider));
        return route with
        {
            HandlerReentryPolicy = EffectFreeReentryPlan.Policy,
            OperationBindings = ImmutableDictionary<string, DurableDependencyBinding>.Empty.Add("supplier", selector),
        };
    }

    [Test]
    [Arguments(true, false)]
    [Arguments(true, true)]
    [Arguments(false, false)]
    [Arguments(false, true)]
    public async Task AResumableStepUsesItsPinnedKernelCarrier(bool metered, bool broken)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var token = timeout.Token;
        var service = Compile(terminalFirst: true, supervisedRetry: true, operations: metered ? ["supplier"] : default);
        var quota = new DurableDependencyQuota { MaximumConcurrent = 1, Burst = 1, StartsPerSecond = 1 };
        int sends = 0;
        int runs = 0;
        await using var host = await Fixture.StartAsync(
            service: service, effects: true, productionFastPath: true, useWorkflowKernel: true,
            effectPlan: new EffectFreeReentryPlan(yieldOnce: !metered),
            supervisedLimits: NewSupervisorLimits(),
            polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
            externalWork: metered ? null : _ => new Bifrost.Core.DispatchExternalWorkOptions(TimeSpan.FromMinutes(5)),
            configureRoute: route => metered ? MeteredRoute(service, route, quota)
                : route with { HandlerReentryPolicy = EffectFreeReentryPlan.Policy },
            operationPolicy: EffectFreeReentryPlan.Policy,
            inProcessWorker: async (input, attempt, ct) =>
            {
                Interlocked.Increment(ref runs);
                return metered
                    ? await attempt.RunAsync("first", new OperationDependency("supplier"), FixtureFairnessJson.Default.Int32,
                        _ => ValueTask.FromResult(Interlocked.Increment(ref sends)), Schema, ct)
                    : input;
            });
        var kernel = host.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
        kernel.SupervisedKernelAdmissionOff = broken;
        var run = host.NewRun("t" + Guid.NewGuid().ToString("N"));
        var intent = await host.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), token);
        await Assert.That(intent).IsNotNull();
        var settled = await WaitForSettledRunAsync(host, run, useWorkflowKernel: !broken, token);
        await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Success);
        var row = await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(host.Database, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, token);
        await Assert.That(row is not null).IsEqualTo(!broken);
        await Assert.That(runs).IsEqualTo(metered ? 1 : 2);
        await Assert.That(sends).IsEqualTo(metered ? 1 : 0);
    }

    [Test]
    public async Task OperationGrantReplaysAfterDeferralWithoutChargingAgain()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(40)));
        var service = Compile(terminalFirst: true, supervisedRetry: true, operations: ["supplier"]);
        var quota = new DurableDependencyQuota { MaximumConcurrent = 1, Burst = 1, StartsPerSecond = 0.001m };
        int sends = 0;
        int runs = 0;
        await using var fixture = await Fixture.StartAsync(service: service, effects: true, effectPlan: new EffectFreeReentryPlan(),
            supervisedLimits: NewSupervisorLimits(), configureRoute: route => MeteredRoute(service, route, quota),
            operationPolicy: EffectFreeReentryPlan.Policy, inProcessWorker: async (input, attempt, token) =>
            {
                var result = await attempt.RunAsync("first", new OperationDependency("supplier"), FixtureFairnessJson.Default.Int32,
                    _ => ValueTask.FromResult(Interlocked.Increment(ref sends)), Schema, token);
                if (Interlocked.Increment(ref runs) == 1)
                {
                    return await attempt.RunAsync("second", new OperationDependency("supplier"), FixtureFairnessJson.Default.Int32,
                        _ => ValueTask.FromResult(Interlocked.Increment(ref sends)), Schema, token);
                }

                return result;
            });
        var claim = await StartSupervisedAsync(fixture);
        var first = await ObserveOperationAsync(fixture.Supervisor, claim, timeout.Token);
        await Assert.That(first.Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
        await Assert.That(sends).IsEqualTo(1);
        claim = await ReclaimDeferredAsync(fixture, fixture.Supervisor, claim, first.LaunchId!.Value);
        var next = await ObserveOperationAsync(fixture.Supervisor, claim, timeout.Token);
        await Assert.That(next.Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await Assert.That((await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1))!.Outcome.Kind)
            .IsEqualTo(AllocationOutcomeKind.Succeeded);
        await Assert.That(runs).IsEqualTo(2);
        await Assert.That(sends).IsEqualTo(1);
    }

    [Test]
    public async Task OperationUnknownSendRequiresScopedReconciliation()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(40)));
        var service = Compile(terminalFirst: true, supervisedRetry: true, operations: ["supplier"]);
        var quota = new DurableDependencyQuota { MaximumConcurrent = 1, Burst = 10, StartsPerSecond = 10 };
        int sends = 0;
        await using var fixture = await Fixture.StartAsync(service: service, effects: true, effectPlan: new EffectFreeReentryPlan(),
            supervisedLimits: NewSupervisorLimits(), configureRoute: route => MeteredRoute(service, route, quota),
            operationPolicy: EffectFreeReentryPlan.Policy, inProcessWorker: (input, attempt, token) =>
                attempt.RunAsync("send", new OperationDependency("supplier"), FixtureFairnessJson.Default.Int32,
                    _ =>
                    {
                        Interlocked.Increment(ref sends);
                        throw new IOException("lost reply");
                    }, Schema, token));
        var claim = await StartSupervisedAsync(fixture);
        var first = await ObserveOperationAsync(fixture.Supervisor, claim, timeout.Token);
        await Assert.That(first.Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await Assert.That((await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1))!.Outcome.Kind)
            .IsEqualTo(AllocationOutcomeKind.ReviewRequired);
        await using var scope = fixture.OpenEffectScope();
        var host = scope.ServiceProvider;
        var id = first.LaunchId!.Value;
        var held = (await host.GetBifrostOperationAsync(claim.Address, id, "send"))!;
        await Assert.That(held.Holding).IsTrue();
        await Assert.That(held.Reason).IsEqualTo("review");
        await Assert.That(await host.GetBifrostOperationAsync(claim.Address with { Tenant = "other" }, id, "send")).IsNull();
        await Assert.That(() => host.ReconcileBifrostOperationAsync(claim.Address, id, "send", Guid.NewGuid(), "proof", null))
            .Throws<InvalidOperationException>();
        var blocked = await StartSupervisedAsync(fixture);
        var wait = await ObserveOperationAsync(fixture.Supervisor, blocked, timeout.Token);
        await Assert.That(wait.Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
        await Assert.That(sends).IsEqualTo(1);
        await host.ReconcileBifrostOperationAsync(claim.Address, id, "send", held.Grant, "proof", Json(17));
        await host.ReconcileBifrostOperationAsync(claim.Address, id, "send", held.Grant, "proof", Json(17));
        await Assert.That((await host.GetBifrostOperationAsync(claim.Address, id, "send"))!.Holding).IsFalse();
        await Assert.That(() => host.ReconcileBifrostOperationAsync(claim.Address, id, "send", held.Grant, "proof", Json(18)))
            .Throws<InvalidOperationException>();
    }

    [Test]
    public async Task OperationTwoWorkersShareOneBucketWhileAnotherKeyProgresses()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var token = timeout.Token;
        var service = Compile(terminalFirst: true, supervisedRetry: true, operations: ["supplier"]);
        var quota = new DurableDependencyQuota { MaximumConcurrent = 2, Burst = 1, StartsPerSecond = 2 };
        Fixture? clock = null;
        var sends = new ConcurrentQueue<(Guid Effect, string Step, DateTimeOffset Sent)>();
        int active = 0;
        int violations = 0;
        var overlap = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var unrelated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var fixture = await Fixture.StartAsync(service: service, effects: true, effectPlan: new EffectFreeReentryPlan(),
            allocationLimits: new() { Pool = 3, PerTenant = 3 },
            supervisedLimits: NewSupervisorLimits() with { CpuSlots = 3, ProviderPermits = 3, SpendLimit = 12 },
            configureRoute: route => MeteredRoute(service, route, quota, input => input == 3 ? "other" : "provider"),
            operationPolicy: EffectFreeReentryPlan.Policy, inProcessWorker: async (input, attempt, ct) =>
            {
                for (int i = 0; i < (input == 3 ? 1 : 3); i++)
                {
                    string step = $"send-{i}";
                    _ = await attempt.RunAsync(step, new OperationDependency("supplier"), FixtureFairnessJson.Default.Int32,
                        async signal =>
                        {
                            sends.Enqueue((attempt.EffectId, step, await DatabaseNowAsync(clock ?? throw new InvalidOperationException())));
                            if (input == 3)
                            {
                                unrelated.TrySetResult();
                                return 3;
                            }

                            var live = Interlocked.Increment(ref active);
                            if (live > 2) Interlocked.Increment(ref violations);
                            if (live == 2) overlap.TrySetResult();
                            try
                            {
                                if (i == 0)
                                {
                                    await Task.WhenAll(unrelated.Task, overlap.Task).WaitAsync(signal);
                                }

                                await Task.Delay(TimeSpan.FromMilliseconds(i == 0 ? 1050 : 150), signal);
                                return input;
                            }
                            finally
                            {
                                Interlocked.Decrement(ref active);
                            }
                        }, Schema, ct);
                }

                return input;
            });
        clock = fixture;
        var first = await StartSupervisedAsync(fixture);
        var second = await StartSupervisedAsync(fixture);
        var intent = (await fixture.Coordinator.StartAsync(fixture.NewRun("tenant-test"), Json(3), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var work = await fixture.WaitForAsync("another key", async () => (await fixture.ReadVisitAsync(intent.InvocationId))?.Visit.WorkId);
        var third = (await fixture.Supervisor.ClaimAsync(intent.Address, work, token))!;
        await Task.WhenAll(RunAsync(first), RunAsync(second), RunAsync(third)).WaitAsync(token);
        await Assert.That(violations).IsZero();
        await Assert.That(sends.Count).IsEqualTo(7);
        var grants = (await SqlSupervisorAndBatchStore.ListOperationsAsync(fixture.Documents, cancellationToken: token))
            .OrderBy(item => item.GrantedAt).ToList();
        await Assert.That(grants.Count).IsEqualTo(7);
        foreach (var item in grants)
        {
            await Assert.That(item.Phase).IsEqualTo(OperationPhase.Completed);
            await Assert.That(item.Ordinal).IsEqualTo(1);
            var send = sends.Single(entry => entry.Effect == item.EffectId && entry.Step == item.Step);
            Console.WriteLine($"Grant {item.GrantedAt:O}, provider {send.Sent:O}, completed {item.ReleasedAt:O}");
            await Assert.That(send.Sent >= item.GrantedAt && send.Sent <= item.ReleasedAt).IsTrue();
        }

        var starts = grants.Where(item => item.Resource == "provider").Select(item => item.GrantedAt!.Value).ToArray();
        await Assert.That(starts.Length).IsEqualTo(6);
        for (int i = 1; i < starts.Length; i++)
        {
            await Assert.That(starts[i] - starts[i - 1] >= TimeSpan.FromMilliseconds(500)).IsTrue();
        }

        async Task RunAsync(SupervisedClaim current)
        {
            await using var scope = fixture.OpenEffectScope();
            var supervisor = scope.ServiceProvider.GetRequiredService<AttemptSupervisor>();
            while (true)
            {
                var outcome = await ObserveOperationAsync(supervisor, current, token);
                if (outcome.Disposition == SupervisorDisposition.Committed) return;
                if (outcome.Disposition == SupervisorDisposition.Throttled) continue;
                await Assert.That(outcome.Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
                var saved = await fixture.ReadSupervisorLaunchAsync(outcome.LaunchId!.Value);
                var delay = saved.GetProperty("RetryAt").GetDateTimeOffset() - await DatabaseNowAsync(fixture);
                if (delay > TimeSpan.Zero) await Task.Delay(delay, token);
                current = await supervisor.ClaimAsync(current.Address, current.WorkId, token)
                    ?? throw new InvalidOperationException("Expected a due deferred claim.");
            }
        }
    }

    private static async Task<SupervisorResult> ObserveOperationAsync(AttemptSupervisor supervisor, SupervisedClaim claim, CancellationToken token)
    {
        while (true)
        {
            var result = await supervisor.AdvanceAsync(claim, token);
            if (result.Disposition != SupervisorDisposition.Waiting) return result;
            await Task.Yield();
        }
    }
}
