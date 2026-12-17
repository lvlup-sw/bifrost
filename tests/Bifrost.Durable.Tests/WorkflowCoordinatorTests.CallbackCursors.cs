using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task ReplayedWaitRejectsOldCallback()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(50));
        var ct = timeout.Token;
        var service = Service.Create("durable-sleep-signal");
        var pool = service.Pool("logical");
        var schema = new Schema<int>(Schema);
        var job = service.Job("request", 1, schema, schema).In(pool).Handler("worker.request");
        const string name = "payment.captured";
        service.Workflow("flow", 1, schema)
            .Dispatch("original", job, d => d.Request("ss.req", ProjectSleepSignalRequest)
                .Deadline("ss.dl", SelectSleepSignalDeadline).OnSuccess("ss.add", ApplySleepSignalDelta, "wait"))
            .Signal("wait", name, schema, "ss.on-signal", ApplySleepSignalDelta, signaled: "done",
                timedOut: "retry", onTimedOutBinding: "ss.on-timeout", onTimedOut: NegateSleepSignalState,
                policy: p => p.Timeout(TimeSpan.FromSeconds(2)))
            .Dispatch("retry", job, d => d.Request("ss.req", ProjectSleepSignalRequest)
                .Deadline("ss.dl", SelectSleepSignalDeadline).OnSuccess("ss.add", ApplySleepSignalDelta, "again"))
            .Signal("again", name, schema, "ss.on-signal", ApplySleepSignalDelta, signaled: "done",
                policy: p => p.Timeout(TimeSpan.FromMinutes(1)))
            .End("done");
        var compiled = ServiceCompiler.Compile(service.Build());
        var provider = "p" + Guid.NewGuid().ToString("N");
        Task<Fixture> HostAsync() => Fixture.StartAsync(
            service: compiled.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiled.Diagnostics)),
            customBindings: InvokeSleepAndSignalBindings, providerSchema: provider);
        var signal = new WorkflowSignal { Name = name, DeliveryKey = "receipt", PayloadSchema = Schema };
        const string actor = "payment-provider";
        try
        {
            WorkflowRunIdentity run;
            Guid old;
            Guid current;
            await using (var host = await HostAsync())
            {
                var start = (await host.Coordinator.StartAsync(host.NewRun(), Json(4), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct))!;
                run = start.Run;
                await host.Coordinator.ResumeAsync(await CompleteDispatchAsync(host, start, true, 6), cancellationToken: ct);
                old = (await host.Coordinator.FindCallbackCursorAsync(run, name, ct))!.Value;
                var ticket = (await ReadSignalCursorAsync(host, old))!;
                var remaining = ticket.Deadline!.Value - DateTimeOffset.UtcNow;
                if (remaining > TimeSpan.Zero) await Task.Delay(remaining + TimeSpan.FromMilliseconds(25), ct);
                await Assert.That((await host.Coordinator.DeliverCallbackAsync(run, old, signal, Json(8), actor, ct)).Status)
                    .IsEqualTo(DurableSignalDeliveryStatus.Ignored);
                var expired = await host.Coordinator.ExpireSignalAsync(new(run, old, ticket.WakeToken!.Value), cancellationToken: ct);
                await Assert.That(expired.Receipt!.Outcome).IsEqualTo(DurableSignalOutcome.TimedOut);
                var rerun = expired.NextIntent!;
                await Assert.That(rerun.InvocationId).IsNotEqualTo(start.InvocationId);
                await Assert.That(rerun.Job).IsEqualTo(start.Job);
                await host.Coordinator.ResumeAsync(await CompleteDispatchAsync(host, rerun, true, 12), cancellationToken: ct);
                current = (await host.Coordinator.FindCallbackCursorAsync(run, name, ct))!.Value;
                await Assert.That(current).IsNotEqualTo(old);
            }

            await using var peer = await HostAsync();
            var coordinator = peer.Coordinator;
            await Assert.That(await coordinator.FindCallbackCursorAsync(run, name, ct)).IsEqualTo(current);
            var results = await Task.WhenAll(Enumerable.Range(0, 16).Select(i =>
                coordinator.DeliverCallbackAsync(run, i % 2 == 0 ? old : current, signal, Json(8), actor, ct)));
            await Assert.That(results.Where((_, i) => i % 2 == 0).All(x => x.Status == DurableSignalDeliveryStatus.Ignored)).IsTrue();
            await Assert.That(results.Count(x => x.Status == DurableSignalDeliveryStatus.Consumed)).IsEqualTo(1);
            await Assert.That(results.Count(x => x.Status == DurableSignalDeliveryStatus.Duplicate)).IsEqualTo(7);
            await Assert.That((await ReadSignalCursorAsync(peer, old))!.Outcome).IsEqualTo(DurableSignalOutcome.TimedOut);
            await Assert.That((await ReadSignalCursorAsync(peer, current))!.Actor).IsEqualTo(actor);
            var final = (await peer.ReadRunAsync(run))!;
            await Assert.That(final.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(final.State.GetInt32()).IsEqualTo(10);
            await Assert.That(await coordinator.FindCallbackCursorAsync(run, name, ct)).IsNull();
        }
        finally
        {
            await DropCarrierSchemasAsync(provider);
        }
    }
}
