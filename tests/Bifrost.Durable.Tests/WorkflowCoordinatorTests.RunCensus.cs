using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task RunCensusCountsUnfinishedRunsPerActivationAndWaitKind()
    {
        var access = new CensusAccess();
        var signalGraph = CompileDurableSleepAndSignalWorkflow(includeSignal: true);
        var retained = new WorkflowActivation(RetainedActivation(signalGraph), signalGraph.Coordinator,
            new FixtureBindings(signalGraph.Coordinator, customInvoke: InvokeSleepAndSignalBindings));
        await using var fixture = await Fixture.StartAsync(service: CompileDurableSleepAndSignalWorkflow(includeSignal: false),
            allocationLimits: new() { Pool = 4, PerTenant = 4 }, customBindings: InvokeSleepAndSignalBindings, retained: retained,
            configureProducer: services =>
            {
                services.AddSingleton<IWorkflowRunCensusAccess>(access);
                services.AddBifrostWorkflowRunCensus<CensusAccess>();
            });
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var finished = fixture.NewRun();
        var sleeping = fixture.NewRun();
        var foreign = fixture.NewRun("tenant-other");
        foreach (var run in new[] { finished, sleeping, foreign })
        {
            await fixture.Coordinator.StartAsync(run, Json(2), inputs);
        }

        var parked = (await fixture.ReadRunAsync(finished))!;
        var ticket = (await ReadSleepAsync(fixture, parked.CursorId!.Value))!;
        ticket = ticket with { WakeAt = ticket.OpenedAt - TimeSpan.FromMinutes(1) };
        await SetDeadlineAsync(fixture, ticket);
        var woken = await fixture.Coordinator.CompleteSleepAsync(new DurableSleepWake(parked.Run, parked.CursorId!.Value, ticket.WakeToken));
        await fixture.Coordinator.ResumeAsync(await CompleteDispatchAsync(fixture, woken.NextIntent!, succeeded: true, resultValue: 1));
        await Assert.That((await fixture.ReadRunAsync(finished))!.TerminalOutcome).IsNotNull();

        string orphan = Digest("orphan-activation");
        var copied = (await fixture.ReadRunAsync(sleeping))! with { Id = Guid.NewGuid() };
        await InsertCensusRunAsync(fixture, copied with { Run = copied.Run with { Scope = "orphan", ActivationId = orphan } });
        await InsertCensusRunAsync(fixture, copied with
        {
            Id = Guid.NewGuid(),
            NextNode = "await-capture",
            Run = copied.Run with { Scope = "retained", ActivationId = retained.Manifest.Identity, GraphDigest = signalGraph.Digest },
        });

        await using var scope = fixture.OpenEffectScope();
        var census = scope.ServiceProvider.GetRequiredService<IWorkflowRunCensus>();
        var operatorPrincipal = new RemoteJobPrincipal { TenantId = "tenant-test", ActorId = "operator" };
        var all = (await census.ReadAsync(operatorPrincipal, "durable-sleep-signal", null, null))!;
        var current = all.Entries.Single(entry => entry.Standing == WorkflowActivationStandingV1.Current);
        var notServed = all.Entries.Single(entry => entry.Standing == WorkflowActivationStandingV1.NotServed);
        var waiting = all.Entries.Single(entry => entry.Standing == WorkflowActivationStandingV1.Retained);

        await Assert.That(all.Entries.Length).IsEqualTo(3);
        await Assert.That(waiting.ActivationId).IsEqualTo(retained.Manifest.Identity);
        await Assert.That(waiting.GraphDigest).IsEqualTo(signalGraph.Digest);
        await Assert.That(waiting.AwaitingSignal).IsEqualTo(1L);
        await Assert.That(waiting.Sleeping).IsEqualTo(0L);
        await Assert.That(current.AwaitingSignal).IsEqualTo(0L);
        await Assert.That(current.Unfinished).IsEqualTo(2L);
        await Assert.That(current.Sleeping).IsEqualTo(2L);
        await Assert.That(current.Workflow).IsEqualTo("flow");
        await Assert.That(notServed.ActivationId).IsEqualTo(orphan);
        await Assert.That(notServed.Unfinished).IsEqualTo(1L);
        await Assert.That(notServed.Sleeping).IsEqualTo(0L);

        var tenant = (await census.ReadAsync(operatorPrincipal, "durable-sleep-signal", "tenant-test", current.ActivationId))!;
        await Assert.That(tenant.Entries.Single().Unfinished).IsEqualTo(1L);
        await Assert.That(tenant.TenantId).IsEqualTo("tenant-test");
        await Assert.That(await census.ReadAsync(new RemoteJobPrincipal { TenantId = "tenant-test", ActorId = "producer" }, "durable-sleep-signal", null, null)).IsNull();
        await Assert.That(await census.ReadAsync(operatorPrincipal, "other-service", null, null)).IsNull();
    }

    private sealed class CensusAccess : IWorkflowRunCensusAccess
    {
        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, string service, string? tenant, CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.ActorId == "operator");
    }
}
