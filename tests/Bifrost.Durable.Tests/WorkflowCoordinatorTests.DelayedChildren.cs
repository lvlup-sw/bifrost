using Microsoft.Extensions.DependencyInjection;
using Bifrost.Durable.Workflow;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    /// <remarks>The test delivers the stale and rearmed wakes itself after both hosts restart.</remarks>
    [Test]
    public async Task ChildWaitSurvivesRestart()
    {
        var schema = "p" + Guid.NewGuid().ToString("N");
        var compiled = CompileChildWorkflow(delay: TimeSpan.FromSeconds(3));
        var runner = new SupervisorRunner { LoseResponse = false };
        var limits = NewSupervisorLimits();
        var cutoff = DateTimeOffset.UtcNow.AddSeconds(45);
        var inputs = Inputs(cutoff.AddMinutes(5)) with { ExecutionDeadline = cutoff };
        WorkflowSleepDocument sleep;
        DurableSleepWake wake;
        await using (var first = await HostAsync())
        {
            var run = first.NewRun();
            await Assert.That(await first.Coordinator.StartAsync(run, Json(2), inputs)).IsNull();
            var runs = first.Services.GetRequiredService<DurableWorkflowRunReader>();
            var parent = (await runs.ReadAsync(run, FixtureFairnessJson.Default.Int32))!;
            sleep = await ReadTimerAsync(first, parent.Run, parent.CursorId!.Value);
            wake = new(parent.Run, sleep.Id, sleep.WakeToken);
            await Assert.That((await first.Coordinator.CompleteSleepAsync(wake)).Receipt).IsNull();
            await Assert.That(await runs.ReadChildrenAsync(parent.Run)).IsEmpty();
        }

        await using var owner = await HostAsync();
        await using var peer = await HostAsync();
        var wait = sleep.WakeAt - DateTimeOffset.UtcNow;
        if (wait > TimeSpan.Zero) await Task.Delay(wait + TimeSpan.FromMilliseconds(10));
        var rearmed = await ReadTimerAsync(owner, wake.Run, sleep.Id);
        await Assert.That(rearmed.WakeToken).IsNotEqualTo(wake.WakeToken);
        await Assert.That((await owner.Coordinator.CompleteSleepAsync(wake)).Receipt).IsNull();
        wake = wake with { WakeToken = rearmed.WakeToken };
        var race = await Task.WhenAll(owner.Coordinator.CompleteSleepAsync(wake), peer.Coordinator.CompleteSleepAsync(wake));
        var intent = race[0].NextIntent!;
        await Assert.That(race[1].NextIntent!.InvocationId).IsEqualTo(intent.InvocationId);
        await Assert.That(race[0].Receipt!.CompletedAt!.Value).IsGreaterThanOrEqualTo(sleep.WakeAt);
        var reader = owner.Services.GetRequiredService<DurableWorkflowRunReader>();
        var child = (await reader.ReadChildrenAsync(wake.Run)).Single();
        await Assert.That(child).IsEqualTo(intent.Run);
        var childRun = await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(
            owner.Database, child.Tenant, child.Workflow.Name, child.Workflow.Version, child.Scope, CancellationToken.None);
        await Assert.That(childRun!.Origin!.ToInputs().ExecutionDeadline).IsEqualTo(cutoff);
        await Assert.That(intent.AdmissionDeadline).IsEqualTo(cutoff);
        var receipt = (await owner.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!;
        var supervisor = owner.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var claim = (await supervisor.ClaimAsync(intent.Address, receipt.WorkId))!;
        var launch = (await supervisor.AdvanceAsync(claim)).LaunchId!.Value;
        await Assert.That(runner.RequestFor(launch).ExecutionDeadline).IsEqualTo(cutoff);
        await Assert.That(runner.StartCount).IsEqualTo(1);

        static async Task<WorkflowSleepDocument> ReadTimerAsync(Fixture fixture, WorkflowRunIdentity identity, Guid cursor)
        {
            await using var query = fixture.Database.CreateCommand(
                "SELECT node_key, opened_at, due_at, wake_token FROM bifrost_server.workflow_timer WHERE timer_id = $1");
            query.Parameters.AddWithValue(cursor);
            await using var row = await query.ExecuteReaderAsync();
            await Assert.That(await row.ReadAsync()).IsTrue();
            var opened = await row.GetFieldValueAsync<DateTimeOffset>(1);
            var due = await row.GetFieldValueAsync<DateTimeOffset>(2);
            return new(cursor, identity, row.GetString(0), opened, due - opened, due, row.GetGuid(3));
        }

        Task<Fixture> HostAsync() => Fixture.StartAsync(service: compiled, providerSchema: schema,
            supervisedRunner: runner, supervisedLimits: limits, productionFastPath: true, useWorkflowKernel: true,
            configureHost: options =>
            {
                options.DisableAllExternalListeners = true;
                options.Durability.ScheduledJobPollingTime = TimeSpan.FromHours(1);
            });
    }

    [Test]
    public async Task DelayedChildInheritsBudget()
    {
        await using var fixture = await Fixture.StartAsync(service: CompileChildWorkflow(delay: TimeSpan.FromSeconds(1)));
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var impossible = fixture.NewRun();
        await Assert.ThrowsAsync<ArgumentException>(() => fixture.Coordinator.StartAsync(impossible, Json(2),
            inputs with { ExecutionDeadline = DateTimeOffset.UtcNow.AddSeconds(1) }));
        await Assert.That(await fixture.ReadRunAsync(impossible)).IsNull();

        var run = fixture.NewRun();
        await fixture.Coordinator.StartAsync(run, Json(2), inputs with { ExecutionDeadline = DateTimeOffset.UtcNow.AddMinutes(1) });
        var parent = (await fixture.ReadRunAsync(run))!;
        var ticket = (await ReadSleepAsync(fixture, parent.CursorId!.Value))!;
        await fixture.Coordinator.CancelRunAsync(parent.Run, "owner", true, default);
        var late = fixture.NewRun();
        var cutoff = DateTimeOffset.UtcNow.AddSeconds(2);
        await fixture.Coordinator.StartAsync(late, Json(3), inputs with { ExecutionDeadline = cutoff });
        var delayed = (await fixture.ReadRunAsync(late))!;
        var overdue = (await ReadSleepAsync(fixture, delayed.CursorId!.Value))!;
        await Task.Delay(TimeSpan.FromSeconds(2.1));
        var cancelled = await fixture.Coordinator.CompleteSleepAsync(new(parent.Run, ticket.Id, ticket.WakeToken));
        await Assert.That(cancelled.Receipt).IsNull();
        await Assert.That((await fixture.ReadRunAsync(run))!.TerminalOutcome).IsEqualTo(EdgeKind.Cancelled);
        var expired = await fixture.Coordinator.CompleteSleepAsync(new(delayed.Run, overdue.Id, overdue.WakeToken));
        await Assert.That(expired.Receipt!.Outcome).IsEqualTo(DurableSleepOutcome.Expired);
        await Assert.That((await fixture.ReadRunAsync(late))!.TerminalOutcome).IsEqualTo(EdgeKind.Failure);
        await using var read = fixture.Documents.QuerySession();
        await Assert.That(await read.Query<WorkflowChildCallDocument>().CountAsync()).IsEqualTo(0);
    }
}
