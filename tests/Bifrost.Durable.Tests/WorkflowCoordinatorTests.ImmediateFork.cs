using Marten;

using Strategos.Builders;
using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow;
using Strategos.Execution;
using Strategos.Execution.Continuation;
using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ImmediateAndMixedForkArmsMergeInOrderThroughTheNormalCoordinator(bool mixed)
    {
        await using var fixture = await Fixture.StartAsync(listen: true, service: CompileImmediateFork(mixed));
        var run = fixture.NewRun();
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        if (!mixed)
        {
            fixture.Fault.Cut(ExecutionTransaction.Request);
            await Assert.ThrowsAsync<FixtureFault>(() => fixture.Coordinator.StartAsync(run, Json(2), inputs));
            await Assert.That(await fixture.ReadRunAsync(run)).IsNull();
            await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(0L);
        }

        var first = await fixture.Coordinator.StartAsync(run, Json(2), inputs);
        var initial = (await fixture.ReadRunAsync(run))!;
        if (mixed)
        {
            using var documents = fixture.Documents.QuerySession();
            var frame = (await documents.LoadAsync<WorkflowForkDocument>(initial.CursorId!.Value))!;
            await Assert.That(frame.Joined).IsFalse();
            await Assert.That(frame.Arms.Select(arm => arm.Label).SequenceEqual(["z-arm", "a-arm"])).IsTrue();
            await Assert.That(frame.Arms[0].Terminal).IsEqualTo("succeeded");
            await Assert.That(frame.Arms[0].State.GetInt32()).IsEqualTo(12);
            await Assert.That(frame.Arms[0].Invocation).IsNull();
            await Assert.That(frame.Arms[1].Terminal).IsNull();
            await Assert.That(frame.Arms[1].State.GetInt32()).IsEqualTo(22);
            await Assert.That(frame.Arms[1].Invocation).IsEqualTo(first!.InvocationId);
            await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);
            await Assert.That(initial.State.GetInt32()).IsEqualTo(2);
            await Assert.That(initial.TerminalOutcome).IsNull();

            var workId = await fixture.WaitForAsync("only the suspended fork arm admission",
                async () => (await fixture.ReadVisitAsync(first.InvocationId))?.Visit.WorkId);
            var lease = (await fixture.ClaimAsync(run.Tenant, workId))!;
            var result = await fixture.Writer.CompleteAsync(first.Address, workId, lease.LeaseId, new(AllocationOutcomeKind.Succeeded),
                new(Schema, Json(3)));
            await Assert.That(result.Status).IsEqualTo(OutcomeStatus.Applied);
            await fixture.WaitForAsync("mixed fork merge from the normal outcome listener",
                async () => await fixture.ReadRunAsync(run) is { NextNode: null } closed ? closed.Id : null);
            using var committed = fixture.Documents.QuerySession();
            await Assert.That((await committed.LoadAsync<WorkflowForkDocument>(frame.Id))!.Joined).IsTrue();
            var replay = await fixture.Coordinator.ResumeAsync(new(first.Address, workId, result.Receipt!.Revision));
            await Assert.That(replay.Disposition).IsEqualTo(ContinuationDisposition.Ignored);
        }
        else
        {
            await Assert.That(first).IsNull();
            using var documents = fixture.Documents.QuerySession();
            await Assert.That(await documents.Query<WorkflowForkDocument>().CountAsync()).IsEqualTo(0);
            await Assert.That(await documents.Query<WorkflowVisitDocument>().CountAsync()).IsEqualTo(0);
        }

        var terminal = (await fixture.ReadRunAsync(run))!;
        await Assert.That(terminal.State.GetInt32()).IsEqualTo(mixed ? 1203 : 1222);
        await Assert.That(terminal.TerminalOutcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(terminal.NextNode).IsNull();
        await Assert.That(terminal.CursorId).IsNull();
        await Assert.That(terminal.CurrentInvocation).IsNull();
        await Assert.That(terminal.LastTerminalInvocation).IsNull();
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(mixed ? 1L : 0L);
        await Assert.That((await fixture.Coordinator.StartAsync(run, Json(2), inputs))?.InvocationId).IsEqualTo(first?.InvocationId);
        await Assert.That((await fixture.ReadRunAsync(run))!.Revision).IsEqualTo(mixed ? 2L : 1L);
    }

    private static CompiledService CompileImmediateFork(bool mixed)
    {
        var definition = Service.Create("immediate-fork");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        var job = definition.Job("execute", 1, number, number).In(pool).Handler("durable.execute");
        var flow = definition.Workflow("flow", 1, number).Fork("split", "z-arm", "a-arm")
            .Step("z-arm", "durable.fork.z", ForkZ, "join")
            .Step("a-arm", "durable.fork.a", ForkA, mixed ? "dispatch" : "join");
        if (mixed)
        {
            flow.Dispatch("dispatch", job, arm => arm.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "join"));
        }

        flow.JoinAll("join", null, "durable.merge", Merge, "z-arm", mixed ? "dispatch" : "a-arm");
        var compilation = ServiceCompiler.Compile(definition.Build());
        return compilation.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compilation.Diagnostics));
    }

    private static int ForkZ(int seed) => seed + 10;

    private static int ForkA(int seed) => seed + 20;
}
