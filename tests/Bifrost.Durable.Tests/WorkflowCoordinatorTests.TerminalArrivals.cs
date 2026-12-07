using System.Text.Json;
using Marten;
using Microsoft.Extensions.DependencyInjection;
using Strategos.Builders;
using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow;
using Strategos.Execution.Continuation;
using Strategos.Services;
using Strategos.Services.Compilation;
using Wolverine;
using Wolverine.Postgresql;

namespace Strategos.Durable.Tests;

public sealed record ProbeReviewAssessed(Guid EmissionId, WorkflowRunIdentity Run, OutcomeNotification Outcome, int Result);

public sealed record ProbeArrival(Guid Id, string End, OutcomeNotification? Dispatch, Guid? ChildCall);

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task TerminalEmissionRequiresAnExplicitWorkflowEnd()
    {
        var service = Service.Create("terminal-arrivals");
        var number = new Schema<int>(Schema);
        var job = service.Job("execute", 1, number, number).In(service.Pool("logical")).Handler("durable.execute");
        var child = service.Workflow("child", 1, number).End("child-end");
        service.Workflow("parent", 1, number).Subworkflow("call", child, "durable.child.input", ChildInput,
            "durable.child.completion", ChildCompletion, "parent-end").End("parent-end");
        service.Workflow("joined", 1, number).Fork("split", "left", "right")
            .Step("left", "durable.fork.z", ForkZ, "join")
            .Dispatch("right", job, d => d.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "join"))
            .JoinAll("join", "joined-end", "durable.merge", Merge, "left", "right").End("joined-end");
        service.Workflow("review", 1, number).Dispatch("check", job,
            d => d.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "assessed")).End("assessed");
        var compiled = ServiceCompiler.Compile(service.Build());
        await using var fixture = await Fixture.StartAsync(service: compiled.Service ?? throw new InvalidOperationException(
            string.Join(Environment.NewLine, compiled.Diagnostics)), configureHost: options =>
            {
                RegisterTerminalWriter(options, _ => new TraceWriter());
                options.PublishMessage<ProbeReviewAssessed>().ToPostgresqlQueue("review_case").UseDurableOutbox();
            }, configureDocuments: store =>
            {
                store.Schema.For<ProbeArrival>();
                store.Schema.For<ProbeEmissionReceipt>();
            });
        var inputs = Inputs(DateTimeOffset.UtcNow.AddHours(1));
        var direct = fixture.NewRun() with { Workflow = new("child", 1) };
        await fixture.Coordinator.StartAsync(direct, Json(1), inputs);
        await fixture.Coordinator.StartAsync(direct, Json(1), inputs);
        await Assert.That((await TraceAsync(direct))!.End).IsEqualTo("child-end");

        var parent = fixture.NewRun() with { Workflow = new("parent", 1) };
        await fixture.Coordinator.StartAsync(parent, Json(1), inputs);
        var waiting = (await fixture.ReadRunAsync(parent))!;
        using var query = fixture.Documents.QuerySession();
        var call = (await query.LoadAsync<WorkflowChildCallDocument>(waiting.CursorId!.Value))!;
        await Assert.That((await TraceAsync(call.Child))!.ChildCall).IsEqualTo(call.Id);
        await Assert.That(await query.LoadAsync<WorkflowChildTerminalDocument>(call.Id)).IsNotNull();
        await Assert.That(await TraceAsync(parent)).IsNull();
        await fixture.Coordinator.ResumeChildAsync(new(waiting.Run, call.Id));
        await Assert.That((await TraceAsync(parent))!.End).IsEqualTo("parent-end");
        await Assert.That((await TraceAsync(parent))!.ChildCall).IsEqualTo(call.Id);

        foreach (var (name, kind, end) in new[]
        {
            ("joined", AllocationOutcomeKind.Succeeded, "joined-end"),
            ("review", AllocationOutcomeKind.Succeeded, "assessed"),
            ("review", AllocationOutcomeKind.ReviewRequired, null),
            ("review", AllocationOutcomeKind.Failed, null),
        })
        {
            var run = fixture.NewRun() with { Workflow = new(name, 1) };
            var dispatch = (await fixture.Coordinator.StartAsync(run, Json(2), inputs))!;
            await Assert.That(await TraceAsync(run)).IsNull();
            var admitted = (await fixture.Dispatcher.AdmitAsync(new(dispatch.Address))).Receipt!;
            var lease = (await fixture.ClaimAsync(run.Tenant, admitted.WorkId))!;
            var success = kind == AllocationOutcomeKind.Succeeded;
            var completed = await fixture.Writer.CompleteAsync(dispatch.Address, admitted.WorkId, lease.LeaseId,
                new(kind, Reason: success ? null : "test outcome"), success ? new(Schema, Json(3)) : null);
            var notice = new OutcomeNotification(dispatch.Address, admitted.WorkId, completed.Receipt!.Revision);
            await fixture.Coordinator.ResumeAsync(notice);
            await fixture.Coordinator.ResumeAsync(notice);
            var arrival = await TraceAsync(run);
            await Assert.That(arrival?.End).IsEqualTo(end);
            if (end is not null)
            {
                await Assert.That(arrival!.Dispatch).IsEqualTo(notice);
            }
        }

        var assessment = await query.Query<ProbeEmissionReceipt>().SingleAsync();
        var review = JsonSerializer.Deserialize<ProbeReviewAssessed>(assessment.Payload, JsonSerializerOptions.Web)!;
        await Assert.That(assessment.Id).IsEqualTo(review.EmissionId);
        await Assert.That(assessment.PayloadDigest).IsEqualTo(Digest(assessment.Payload));
        await Assert.That(review.Result).IsEqualTo(3);
        await Assert.That(review.Outcome).IsEqualTo((await TraceAsync(review.Run))!.Dispatch);

        async Task<ProbeArrival?> TraceAsync(WorkflowRunIdentity run)
        {
            using var session = fixture.Documents.QuerySession();
            return await session.LoadAsync<ProbeArrival>(WorkflowRunDocument.Key(run));
        }
    }

    [Test]
    public async Task TerminalEmissionFencesSupersessionAndLateDelivery()
    {
        string schema = "e" + Guid.NewGuid().ToString("N");
        var candidate = JsonSerializer.SerializeToElement(Digest("candidate"));
        var inputs = Inputs(DateTimeOffset.UtcNow);
        var decision = new WorkflowApprovalDecision(Guid.NewGuid(), "maintainer", true, PatchGrants);
        WorkflowRunDocument original;
        int expectedDeliveries;
        await using (var fixture = await StartEmissionFixtureAsync(schema))
        {
            var run = fixture.NewRun() with { Workflow = new("repair-finding", 7) };
            await fixture.Coordinator.StartAsync(run, candidate, inputs);
            original = (await fixture.ReadRunAsync(run))!;
            await fixture.Coordinator.DecideApprovalAsync(original.Run, original.CursorId!.Value, decision);
            await fixture.Coordinator.StartAsync(run with { Generation = 2 }, candidate, inputs);

            var race = fixture.NewRun() with { Workflow = run.Workflow };
            await fixture.Coordinator.StartAsync(race, candidate, inputs);
            var open = (await fixture.ReadRunAsync(race))!;
            var approve = fixture.Coordinator.DecideApprovalAsync(open.Run, open.CursorId!.Value, decision);
            await Task.WhenAll(approve, fixture.Coordinator.StartAsync(race with { Generation = 2 }, candidate, inputs));
            using var session = fixture.Documents.QuerySession();
            var id = TerminalEmissionProbe.EmissionId(open with { Revision = 2 }, TerminalEmissionProbe.PatchEnd);
            var receipt = await session.LoadAsync<ProbeEmissionReceipt>(id);
            await Assert.That(receipt is not null).IsEqualTo((await approve).Receipt?.Outcome == DurableApprovalOutcome.Approved);
            expectedDeliveries = await session.Query<ProbeEmissionReceipt>().CountAsync();
        }

        await using var consumer = await StartEmissionFixtureAsync(schema, consume: true);
        var type = new Envelope(new ProbePatchAuthorized(default, original.Run, 0, "", default, default, "", "", "")).MessageType!;
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        while ((long)(await consumer.ExecuteEffectFixtureSqlAsync(
            $"SELECT count(*) FROM {schema}msg.wolverine_incoming_envelopes WHERE status = 'Handled' AND message_type = $1", type))! < expectedDeliveries)
        {
            await Task.Delay(50, timeout.Token);
        }

        using var retained = consumer.Documents.QuerySession();
        await Assert.That(await retained.Query<ProbePublicationIntent>().CountAsync()).IsEqualTo(0);
        await Assert.That(await retained.Query<ProbePublisherDelivery>().CountAsync()).IsEqualTo(0);
    }

    [Test]
    public async Task TerminalEmissionTimeoutAndRejectionCloseWithoutPatchAuthority()
    {
        string schema = "e" + Guid.NewGuid().ToString("N");
        await using var fixture = await StartEmissionFixtureAsync(schema, deadline: TimeSpan.FromSeconds(5));
        var inputs = Inputs(DateTimeOffset.UtcNow);
        var candidate = JsonSerializer.SerializeToElement(Digest("candidate"));
        foreach (bool timeout in new[] { false, true })
        {
            var run = fixture.NewRun() with { Workflow = new("repair-finding", 7) };
            await fixture.Coordinator.StartAsync(run, candidate, inputs);
            var open = (await fixture.ReadRunAsync(run))!;
            var ticket = (await ReadApprovalAsync(fixture, open.CursorId!.Value))!;
            var decision = new WorkflowApprovalDecision(Guid.NewGuid(), "maintainer", timeout, PatchGrants);
            if (timeout)
            {
                await fixture.ExecuteEffectFixtureSqlAsync("SELECT pg_sleep(greatest(0, extract(epoch from ($1 - clock_timestamp()))) + 0.01)", ticket.Deadline!);
                await Task.WhenAll(fixture.Coordinator.DecideApprovalAsync(open.Run, ticket.Id, decision),
                    fixture.Coordinator.ExpireApprovalAsync(new(open.Run, ticket.Id, ticket.WakeToken!.Value)));
            }
            else
            {
                await fixture.Coordinator.DecideApprovalAsync(open.Run, ticket.Id, decision);
            }

            var winner = (await ReadApprovalAsync(fixture, ticket.Id))!;
            await Assert.That(winner.Outcome).IsEqualTo(timeout ? DurableApprovalOutcome.TimedOut : DurableApprovalOutcome.Rejected);
            var id = TerminalEmissionProbe.EmissionId(open with { Revision = 2 }, TerminalEmissionProbe.ClosedEnd);
            using var query = fixture.Documents.QuerySession();
            var receipt = (await query.LoadAsync<ProbeEmissionReceipt>(id))!;
            var closed = JsonSerializer.Deserialize<ProbeRepairClosed>(receipt.Payload, JsonSerializerOptions.Web)!;
            await Assert.That(closed.Decision).IsEqualTo(winner.DecisionId!.Value);
            await Assert.That(closed.End).IsEqualTo(TerminalEmissionProbe.ClosedEnd);
            await Assert.That(await query.LoadAsync<ProbePublicationIntent>(id)).IsNull();
        }
    }

    [Test]
    public async Task TerminalEmissionRequiresPatchAuthorityAfterSpendApproval()
    {
        await using var fixture = await StartEmissionFixtureAsync("e" + Guid.NewGuid().ToString("N"), spendFirst: true);
        var candidate = JsonSerializer.SerializeToElement(Digest("prepared patch"));
        foreach (bool spend in new[] { false, true })
        {
            var run = fixture.NewRun() with { Workflow = new("repair-finding", 7) };
            await fixture.Coordinator.StartAsync(run, candidate, Inputs(DateTimeOffset.UtcNow));
            var open = (await fixture.ReadRunAsync(run))!;
            var first = new WorkflowApprovalDecision(Guid.NewGuid(), "budget-owner", spend, new HashSet<string> { TerminalEmissionProbe.SpendGrant });
            await fixture.Coordinator.DecideApprovalAsync(open.Run, open.CursorId!.Value, first);
            var afterSpend = (await fixture.ReadRunAsync(run))!;
            using var documents = fixture.Documents.QuerySession();
            if (!spend)
            {
                var id = TerminalEmissionProbe.EmissionId(afterSpend, TerminalEmissionProbe.ClosedEnd);
                var receipt = (await documents.LoadAsync<ProbeEmissionReceipt>(id))!;
                var closed = JsonSerializer.Deserialize<ProbeRepairClosed>(receipt.Payload, JsonSerializerOptions.Web)!;
                await Assert.That(closed.Grant).IsEqualTo(TerminalEmissionProbe.SpendGrant);
                await Assert.That(closed.Decision).IsEqualTo(first.Id);
                continue;
            }

            await Assert.That(afterSpend.NextNode).IsEqualTo(TerminalEmissionProbe.PatchGate);
            await Assert.That(await documents.LoadAsync<ProbeEmissionReceipt>(TerminalEmissionProbe.EmissionId(afterSpend,
                TerminalEmissionProbe.PatchEnd))).IsNull();
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() => fixture.Coordinator.DecideApprovalAsync(open.Run,
                afterSpend.CursorId!.Value, first with { Id = Guid.NewGuid() }));
            var approvePatch = new WorkflowApprovalDecision(Guid.NewGuid(), "patch-owner", true, PatchGrants);
            await fixture.Coordinator.DecideApprovalAsync(open.Run, afterSpend.CursorId!.Value, approvePatch);
            using var scope = fixture.OpenEffectScope();
            var authorized = await TerminalEmissionProbe.RecoverPatchAsync(scope.ServiceProvider.GetRequiredService<WorkflowTransactions>(),
                open.Run, afterSpend.CursorId.Value, approvePatch.Id, default);
            await Assert.That(authorized.Actor).IsEqualTo("patch-owner");
            await Assert.That(authorized.Grant).IsEqualTo(TerminalEmissionProbe.Grant);
            await Assert.ThrowsAsync<InvalidDataException>(() => TerminalEmissionProbe.RecoverPatchAsync(
                scope.ServiceProvider.GetRequiredService<WorkflowTransactions>(), open.Run, open.CursorId.Value, first.Id, default));
        }
    }

    [Test]
    public async Task TerminalEmissionRefusesMissingBindingsAndInvalidPayloads()
    {
        await Assert.ThrowsAsync<InvalidOperationException>(() => StartEmissionFixtureAsync("e" + Guid.NewGuid().ToString("N"), projection: false));
        var missing = await Assert.ThrowsAsync<InvalidOperationException>(() => StartEmissionFixtureAsync("e" + Guid.NewGuid().ToString("N"), route: false));
        await Assert.That(missing!.Message).Contains("Missing durable PostgreSQL route");
        await using var fixture = await StartEmissionFixtureAsync("e" + Guid.NewGuid().ToString("N"));
        var run = fixture.NewRun() with { Workflow = new("repair-finding", 7) };
        await fixture.Coordinator.StartAsync(run, JsonSerializer.SerializeToElement("invalid artifact digest"), Inputs(DateTimeOffset.UtcNow));
        var open = (await fixture.ReadRunAsync(run))!;
        var decision = new WorkflowApprovalDecision(Guid.NewGuid(), "maintainer", true, PatchGrants);
        await Assert.ThrowsAsync<JsonException>(() => fixture.Coordinator.DecideApprovalAsync(open.Run, open.CursorId!.Value, decision));
        await Assert.That((await ReadApprovalAsync(fixture, open.CursorId!.Value))!.Outcome).IsNull();
        await Assert.That((await fixture.ReadRunAsync(run))!.Revision).IsEqualTo(1L);
        using var query = fixture.Documents.QuerySession();
        await Assert.That(await query.Query<ProbeEmissionReceipt>().CountAsync()).IsEqualTo(0);
    }

    private static void RegisterTerminalWriter(WolverineOptions options, Func<IServiceProvider, IWorkflowTerminalWriter> writer) =>
        options.Services.AddScoped(sp => new DurableCoordinator(sp.GetRequiredService<WorkflowTransactions>(),
            sp.GetRequiredService<PostgresAllocator>(), sp.GetRequiredService<WorkflowActivationCatalog>(),
            sp.GetRequiredService<DurableDispatchRoutes>()) { TerminalWriter = writer(sp) });

    private sealed class TraceWriter : IWorkflowTerminalWriter
    {
        public async Task StageAsync(WorkflowTransactionContext context, WorkflowTerminalArrival arrival, CancellationToken ct)
        {
            context.Documents.Insert(new ProbeArrival(arrival.Run.Id, arrival.End, arrival.Dispatch, arrival.ChildCall));
            if (arrival is { End: "assessed", Dispatch: { } outcome })
            {
                var id = TerminalEmissionProbe.EmissionId(arrival.Run, arrival.End);
                await TerminalEmissionProbe.EmitAsync(context, id, "assurance.review-assessed.v1",
                    new ProbeReviewAssessed(id, arrival.Run.Run, outcome, arrival.Run.State.GetInt32()), ct);
            }
        }
    }
}
