using System.Collections.Immutable;
using System.Text.Json;
using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Recovery;
using Npgsql;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Microsoft.Extensions.DependencyInjection;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task FirstChildRecoversLostWakeAndChoosesByCommitAcrossRestart(bool failed)
    {
        var schema = "dag" + Guid.NewGuid().ToString("N");
        WorkflowRunDocument parent;
        WorkflowChildCallDocument a;
        WorkflowChildCallDocument b;
        await using (var before = await StartGraphAsync(schema))
        {
            var run = before.NewRun();
            var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
            var started = await before.Coordinator.StartAsync(run, Json(0), inputs);
            var replay = await before.Coordinator.StartAsync(run, Json(0), inputs);
            await Assert.That(replay?.InvocationId).IsEqualTo(started!.InvocationId);
            parent = (await before.ReadRunAsync(run))!;
            await Assert.That(parent.CurrentInvocation).IsNull();
            a = await MemberAsync(before, parent, "A");
            b = await MemberAsync(before, parent, "B");
            await FinishGraphTaskAsync(before, b, failed);
            await FinishGraphTaskAsync(before, a);
        }

        await using var fixture = await StartGraphAsync(schema);
        var wake = new DurableChildOutcomeMessage(parent.Run, a.Id);
        await Assert.That(await fixture.Coordinator.ResumeChildAsync(wake with { Parent = parent.Run with { Tenant = "other" } }))
            .IsEqualTo(ContinuationDisposition.Reconcile);
        fixture.Fault.Cut(ExecutionTransaction.Resume, "workflow-child-continuation");
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Coordinator.ResumeChildAsync(wake));
        using (var check = fixture.Documents.QuerySession())
        {
            await Assert.That(await check.Query<WorkflowChildCallDocument>().CountAsync()).IsEqualTo(2);
            await Assert.That(await check.Query<WorkflowChildConsumption>().CountAsync()).IsEqualTo(0);
        }

        await Assert.That(await fixture.Coordinator.ResumeChildAsync(wake)).IsEqualTo(ContinuationDisposition.Selected);
        var history = new WorkflowHistoryReader(fixture.Documents);
        var initial = (await history.ReadChildSelectionAsync(parent.Run, parent.CursorId))!;
        var current = (await history.ReadChildSelectionAsync(parent.Run))!;
        await Assert.That(initial.Winner).IsEqualTo(b.Id);
        await Assert.That(initial.Successor).IsEqualTo(current.Id);
        await Assert.That(current.Children.Single(child => child.Key == "C").Outcome).IsNull();
        await Assert.That(current.Children.Single(child => child.Key == "A").Sequence).IsEqualTo(2L);
        await Assert.That(await history.ReadChildSelectionAsync(parent.Run with { Tenant = "other" }, parent.CursorId)).IsNull();
        await Assert.That(await history.ReadChildSelectionAsync(parent.Run with { ActivationId = "other" }, current.Id)).IsNull();
        var bWake = new DurableChildOutcomeMessage(parent.Run, b.Id);
        await Assert.That(await fixture.Coordinator.ResumeChildAsync(bWake)).IsEqualTo(ContinuationDisposition.Ignored);
        var next = (await fixture.ReadRunAsync(parent.Run))!;
        await Assert.That(next.State.GetInt32()).IsEqualTo(failed ? -2 : 2);
        var c = await MemberAsync(fixture, next, "C");
        using (var docs = fixture.Documents.QuerySession())
        {
            var first = (await docs.LoadAsync<WorkflowChildWait>(parent.CursorId!.Value))!;
            await Assert.That(first.Winner).IsEqualTo(b.Id);
            await Assert.That(first.Successor).IsEqualTo(next.CursorId);
            await Assert.That(first.Sequence).IsEqualTo(1L);
            await Assert.That(first.Outcome).IsEqualTo(failed ? EdgeKind.Failure : EdgeKind.Success);
            await Assert.That(await docs.Query<WorkflowChildCallDocument>().CountAsync()).IsEqualTo(3);
        }

        var repeats = await Task.WhenAll(fixture.Coordinator.ResumeChildAsync(wake), fixture.Coordinator.ResumeChildAsync(wake));
        await Assert.That(repeats).IsEquivalentTo([ContinuationDisposition.Selected, ContinuationDisposition.Ignored]);
        await FinishGraphTaskAsync(fixture, c);
        await Assert.That(await fixture.Coordinator.ResumeChildAsync(new(parent.Run, c.Id))).IsEqualTo(ContinuationDisposition.Selected);
        var end = (await fixture.ReadRunAsync(parent.Run))!;
        await Assert.That(end.State.GetInt32()).IsEqualTo(213);
        await Assert.That(end.TerminalOutcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(end.Revision).IsEqualTo(4L);
    }

    [Test]
    public async Task FirstChildRefillsBeforeSlowSiblingAndDrainsOnCancellation()
    {
        await using var fixture = await StartGraphAsync();
        var run = fixture.NewRun();
        await fixture.Coordinator.StartAsync(run, Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));
        var parent = (await fixture.ReadRunAsync(run))!;
        var a = await MemberAsync(fixture, parent, "A");
        var b = await MemberAsync(fixture, parent, "B");
        await FinishGraphTaskAsync(fixture, b);
        await fixture.Coordinator.ResumeChildAsync(new(parent.Run, b.Id));
        var c = await MemberAsync(fixture, (await fixture.ReadRunAsync(run))!, "C");
        await Assert.That((await fixture.ReadRunAsync(a.Child))!.CurrentInvocation).IsNotNull();
        await Assert.That((await fixture.ReadRunAsync(c.Child))!.CurrentInvocation).IsNotNull();
        await fixture.Coordinator.CancelRunAsync(parent.Run, "owner", true, default);
        await FinishGraphTaskAsync(fixture, a);
        await fixture.Coordinator.ResumeChildAsync(new(parent.Run, a.Id));
        await Assert.That((await fixture.ReadRunAsync(run))!.TerminalOutcome).IsNull();
        await FinishGraphTaskAsync(fixture, c);
        await fixture.Coordinator.ResumeChildAsync(new(parent.Run, c.Id));
        await Assert.That((await fixture.ReadRunAsync(run))!.TerminalOutcome).IsEqualTo(EdgeKind.Cancelled);
    }

    [Test]
    public async Task FirstChildReconsidersEarlierUnselectedSynchronousTerminals()
    {
        await using var fixture = await StartGraphAsync(immediate: true, subset: true);
        var run = fixture.NewRun();
        await fixture.Coordinator.StartAsync(run, Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));
        var parent = (await fixture.ReadRunAsync(run))!;
        var a = await MemberAsync(fixture, parent, "A");
        var b = await MemberAsync(fixture, parent, "B");
        await fixture.Coordinator.ResumeChildAsync(new(parent.Run, b.Id));
        var second = (await fixture.ReadRunAsync(run))!;
        await Assert.That(second.State.GetInt32()).IsEqualTo(2);
        var c = await MemberAsync(fixture, second, "C");
        await fixture.Coordinator.ResumeChildAsync(new(parent.Run, c.Id));
        await Assert.That((await fixture.ReadRunAsync(run))!.State.GetInt32()).IsEqualTo(21);
        await Assert.That(await fixture.Coordinator.ResumeChildAsync(new(parent.Run, a.Id))).IsEqualTo(ContinuationDisposition.Ignored);
        await fixture.Coordinator.ResumeChildAsync(new(parent.Run, c.Id));
        await Assert.That((await fixture.ReadRunAsync(run))!.State.GetInt32()).IsEqualTo(213);
        using var docs = fixture.Documents.QuerySession();
        await Assert.That((await docs.LoadAsync<WorkflowChildSequence>(parent.Id))!.Last).IsEqualTo(3L);
    }

    [Test]
    public async Task FirstChildCancellationStopsRefillAndCensusRetainsAllOpenRuns()
    {
        await using var fixture = await StartGraphAsync();
        var run = fixture.NewRun();
        await fixture.Coordinator.StartAsync(run, Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));
        var parent = (await fixture.ReadRunAsync(run))!;
        var a = await MemberAsync(fixture, parent, "A");
        var b = await MemberAsync(fixture, parent, "B");
        await using var scope = fixture.OpenEffectScope();
        var census = scope.ServiceProvider.GetRequiredService<IWorkflowRunCensus>();
        var actor = new RemoteJobPrincipal { TenantId = run.Tenant, ActorId = "operator" };
        var before = (await census.ReadAsync(actor, "graph-proof", run.Tenant, parent.Run.ActivationId))!;
        await Assert.That(before.Entries.Sum(row => row.Unfinished)).IsEqualTo(3L);
        await FinishGraphTaskAsync(fixture, b);
        await fixture.Coordinator.CancelRunAsync(parent.Run, "owner", true, default);
        await fixture.Coordinator.ResumeChildAsync(new(parent.Run, b.Id));
        await FinishGraphTaskAsync(fixture, a);
        await fixture.Coordinator.ResumeChildAsync(new(parent.Run, a.Id));
        var after = (await census.ReadAsync(actor, "graph-proof", run.Tenant, parent.Run.ActivationId))!;
        await Assert.That(after.Entries.Sum(row => row.Unfinished)).IsEqualTo(0L);
        await Assert.That((await fixture.ReadRunAsync(run))!.TerminalOutcome).IsEqualTo(EdgeKind.Cancelled);
        using var docs = fixture.Documents.QuerySession();
        await Assert.That(await docs.Query<WorkflowChildCallDocument>().CountAsync()).IsEqualTo(2);
    }

    [Test]
    public async Task FirstChildConcurrentTerminalReceiptsAndWakesRespectCommitOrder()
    {
        await using var fixture = await StartGraphAsync();
        var run = fixture.NewRun();
        await fixture.Coordinator.StartAsync(run, Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));
        var parent = (await fixture.ReadRunAsync(run))!;
        var a = await MemberAsync(fixture, parent, "A");
        var b = await MemberAsync(fixture, parent, "B");
        var first = (await fixture.ReadRunAsync(a.Child))!;
        var intent = (await fixture.ReadVisitAsync(first.CurrentInvocation!.Value))!.Visit.Intent;
        await fixture.Dispatcher.AdmitAsync(new(intent.Address));
        await Task.WhenAll(FinishGraphTaskAsync(fixture, a), FinishGraphTaskAsync(fixture, b, preAdmitted: true));
        var history = new WorkflowHistoryReader(fixture.Documents);
        var observed = (await history.ReadChildSelectionAsync(parent.Run))!;
        var order = observed.Children.OrderBy(c => c.Sequence).ToArray();
        await Assert.That(order.Select(c => c.Sequence).ToArray()).IsEquivalentTo(new long?[] { 1, 2 });
        var lastWake = new DurableChildOutcomeMessage(parent.Run, order[1].CallId);
        await Task.WhenAll(fixture.Coordinator.ResumeChildAsync(lastWake), fixture.Coordinator.ResumeChildAsync(lastWake));
        var selected = (await history.ReadChildSelectionAsync(parent.Run, observed.Id))!;
        await Assert.That(selected.Winner).IsEqualTo(order[0].CallId);
        await Assert.That((await history.ReadChildSelectionAsync(parent.Run, selected.Successor))!.Winner).IsEqualTo(order[1].CallId);
        using var docs = fixture.Documents.QuerySession();
        await Assert.That(await docs.Query<WorkflowChildCallDocument>().CountAsync()).IsEqualTo(3);
    }

    [Test]
    public async Task FirstChildIgnoresOldGeneration()
    {
        await using var fixture = await StartGraphAsync();
        var run = fixture.NewRun();
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        await fixture.Coordinator.StartAsync(run, Json(0), inputs);
        var parent = (await fixture.ReadRunAsync(run))!;
        var b = await MemberAsync(fixture, parent, "B");
        await FinishGraphTaskAsync(fixture, b);
        await fixture.Coordinator.StartAsync(run with { Generation = 2 }, Json(0), inputs);
        await Assert.That(await fixture.Coordinator.ResumeChildAsync(new(parent.Run, b.Id))).IsEqualTo(ContinuationDisposition.Superseded);
        using var docs = fixture.Documents.QuerySession();
        await Assert.That(await docs.Query<WorkflowChildConsumption>().CountAsync()).IsEqualTo(0);
    }

    /// <summary>
    /// Runs on the document path. The kernel arm of this case asserted document rows, and the observer of the fixture kept
    /// the kernel off, so it never ran the kernel. The kernel first-child cases are in the composition suite.
    /// </summary>
    [Test]
    public async Task FirstChildInboxDrainsEarlierSynchronousWinners()
    {
        await using var fixture = await StartGraphAsync(immediate: true, subset: true, listen: true);
        var run = fixture.NewRun();
        await fixture.Coordinator.StartAsync(run, Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));
        await fixture.WaitForAsync("three first-child wakes", async () =>
            (await fixture.ReadRunAsync(run))?.TerminalOutcome == EdgeKind.Success ? WorkflowRunDocument.Key(run) : (Guid?)null);
        await Assert.That((await fixture.ReadRunAsync(run))!.State.GetInt32()).IsEqualTo(213);
        using var docs = fixture.Documents.QuerySession();
        await Assert.That(await docs.Query<WorkflowChildConsumption>().CountAsync()).IsEqualTo(3);
    }

    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    public async Task FirstChildFencesAnOldEpochAndResumesOnlyAClearedParent()
    {
        await using var workload = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        await using var control = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN")!);
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new EffectRevocationAuthority());
        var prior = await gate.InitializeAsync($"first-child-{Guid.NewGuid():N}");
        var schema = "dag" + Guid.NewGuid().ToString("N");
        await using var first = await StartGraphAsync(schema, immediate: true, recovery: new(gate, prior));
        var run = first.NewRun();
        await first.Coordinator.StartAsync(run, Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));
        var parent = (await first.ReadRunAsync(run))!;
        var b = await MemberAsync(first, parent, "B");
        var wake = new DurableChildOutcomeMessage(parent.Run, b.Id);
        await using var clock = control.CreateCommand("SELECT clock_timestamp()");
        var restore = new DateTimeOffset((DateTime)(await clock.ExecuteScalarAsync())!);
        await gate.PauseClaimsAsync(prior);
        var current = await gate.FenceAsync(new(prior, "effect-revoked", "dag-snapshot", restore));
        await Assert.ThrowsAsync<RecoveryGateException>(() => first.Coordinator.ResumeChildAsync(wake));
        await using var second = await StartGraphAsync(schema, immediate: true, recovery: new(gate, current));
        await Assert.ThrowsAsync<RecoveryGateException>(() => second.Coordinator.ResumeChildAsync(wake));
        var scope = new RecoveryScope(run.Tenant, run.Scope);
        var through = new DateTimeOffset((DateTime)(await clock.ExecuteScalarAsync())!);
        var proof = new EffectReconciliationAuthority(new(current, scope, "receipt-match", "dag-snapshot", restore, through, [],
            [new("ingress", restore, through, true), new("workload", restore, through, true)], [], []));
        await Assert.That((await gate.ReconcileScopeAsync(current, scope, proof)).Cleared).IsTrue();
        await Assert.That(await second.Coordinator.ResumeChildAsync(wake)).IsEqualTo(ContinuationDisposition.Selected);
        await Assert.That((await second.ReadRunAsync(run))!.State.GetInt32()).IsEqualTo(1);
    }

    private static async Task<WorkflowChildCallDocument> MemberAsync(Fixture fixture, WorkflowRunDocument parent, string key)
    {
        using var docs = fixture.Documents.QuerySession();
        var wait = (await docs.LoadAsync<WorkflowChildWait>(parent.CursorId!.Value))!;
        return (await docs.LoadAsync<WorkflowChildCallDocument>(wait.Members.Single(m => m.Key == key).CallId))!;
    }

    private static async Task FinishGraphTaskAsync(Fixture fixture, WorkflowChildCallDocument call, bool failed = false, bool preAdmitted = false)
    {
        if (!preAdmitted && call.ItemKey == "B")
        {
            var parent = (await fixture.ReadRunAsync(call.Parent))!;
            var first = await MemberAsync(fixture, parent, "A");
            var firstRun = (await fixture.ReadRunAsync(first.Child))!;
            var firstJob = (await fixture.ReadVisitAsync(firstRun.CurrentInvocation!.Value))!.Visit.Intent;
            await Assert.That((await fixture.Dispatcher.AdmitAsync(new(firstJob.Address))).Status).IsEqualTo(AdmissionStatus.Accepted);
        }

        var run = (await fixture.ReadRunAsync(call.Child))!;
        var intent = (await fixture.ReadVisitAsync(run.CurrentInvocation!.Value))!.Visit.Intent;
        var receipt = (await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!;
        var lease = (await fixture.ClaimAsync(call.Child.Tenant, receipt.WorkId))!;
        var outcome = await fixture.Writer.CompleteAsync(intent.Address, receipt.WorkId, lease.LeaseId,
            failed ? new(AllocationOutcomeKind.Failed, Reason: "task failed") : new(AllocationOutcomeKind.Succeeded),
            failed ? null : new(Schema, run.State));
        var notice = new OutcomeNotification(intent.Address, receipt.WorkId, outcome.Receipt!.Revision);
        await Assert.That((await fixture.Coordinator.ResumeAsync(notice)).Disposition).IsEqualTo(ContinuationDisposition.Selected);
    }

    private static Task<Fixture> StartGraphAsync(string? provider = null, bool immediate = false, bool subset = false,
        RecoveryRuntimeSession? recovery = null, bool listen = false, bool kernel = false)
    {
        var definition = Service.Create("graph-proof");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        var job = definition.Job("execute", 1, number, number).In(pool).Handler("durable.execute");
        var child = definition.Workflow("task", 1, number);
        if (immediate)
        {
            child.End("done");
        }
        else
        {
            child.Dispatch("execute", job, dispatch => dispatch.Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce));
        }

        definition.Workflow("flow", 1, number).AwaitFirstChild("ready", child, 2, "choose", GraphSelection, "fold", GraphFold);
        var compilation = ServiceCompiler.Compile(definition.Build());
        var service = compilation.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compilation.Diagnostics));
        return Fixture.StartAsync(service: service, providerSchema: provider, customBindings: Invoke,
            recovery: recovery, listen: listen, useWorkflowKernel: kernel, allocationLimits: new() { Pool = 2, PerTenant = 2 },
            configureProducer: services =>
            {
                services.AddSingleton<IWorkflowRunCensusAccess>(new CensusAccess());
                services.AddBifrostWorkflowRunCensus<CensusAccess>();
            });

        JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> args, WorkflowActivationContext context) => binding.Id switch
        {
            "choose" => JsonSerializer.SerializeToElement(subset && args[0].GetInt32() == 0
                ? GraphSelection(0) with { Eligible = ["B"] } : GraphSelection(args[0].GetInt32())),
            "fold" => Json(GraphFold(args[0].GetInt32(), args[1].Deserialize<ChildCompletion<int>>()!)),
            "durable.request" => args[0],
            "durable.reduce" => args[1],
            "durable.deadline" => context.Facts,
            _ => throw new InvalidOperationException(binding.Id),
        };
    }

    private static ChildSelection<int> GraphSelection(int history) => Math.Abs(history) switch
    {
        0 => new([new("A", 1), new("B", 2)], ["A", "B"]),
        1 => new([], ["B"]),
        2 => new([new("C", 3)], ["A", "C"]),
        12 => new([new("C", 3)], ["C"]),
        21 => new([], ["C"]),
        23 => new([], ["A"]),
        _ => new([], [], true),
    };

    private static int GraphFold(int value, ChildCompletion<int> completion) =>
        (completion.Outcome == EdgeKind.Failure ? -1 : 1) * ((Math.Abs(value) * 10) + completion.State);
}
