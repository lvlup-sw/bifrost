using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using R = Bifrost.Services.Routes;

// These catalogs do not exercise review; BF113 asks production catalogs for an onReviewRequired reducer.
#pragma warning disable BF113

namespace Bifrost.Durable.Tests;

[Service("durable-proof")]
[R.IncludesWorkflow(typeof(RepairRoute))]
internal static partial class RestartRoutes
{
    internal static R.Pool Logical { get; } = new("logical");
    internal static R.Job<int, int> Execute { get; } = new("execute", 1)
    {
        InputSchema = "durable.value",
        ResultSchema = "durable.value",
        Pool = Logical,
        HandlerKey = "durable.execute",
    };
}

[Workflow("flow", 1, "durable.value")]
internal sealed class RepairRoute : R.WorkflowDefinition<int>
{
    public override void Define(R.WorkflowRoute<int> flow) =>
        flow.StartWith(Spend).IfRejectedOrTimedOut(Closed)
            .Then(Repair).Then(Apply).IfRejectedOrTimedOut(Closed).FinishWith(Authorized);

    [R.Node("spend")]
    public R.Approval Spend { get; } = new() { RequiredGrant = "repair.spend" };

    [R.Node("repair")]
    public R.Dispatch<int, int, int> Repair { get; } = new()
    {
        Job = RestartRoutes.Execute,
        Request = Request,
        AdmissionDeadline = AdmitBy,
        OnSuccess = Attach,
    };

    [R.Node("apply")]
    public R.Approval Apply { get; } = new() { RequiredGrant = "repair.apply" };

    [R.Node("authorized")]
    public R.End<int> Authorized { get; } = new();

    [R.Node("closed")]
    public R.End<int> Closed { get; } = new();

    [R.Binding("durable.request")]
    internal static int Request(int state) => state;

    [R.Binding("durable.deadline")]
    internal static DateTimeOffset AdmitBy(int state) => DateTimeOffset.UnixEpoch;

    [R.Binding("durable.reduce")]
    internal static int Attach(int state, int candidate) => candidate;
}

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments(true, true)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(false, false)]
    public async Task RepairApprovalSurvivesSwitchingAuthoringStyle(bool startFluent, bool approvePatch)
    {
        var builder = Service.Create("durable-proof");
        var state = new Schema<int>(Schema);
        var job = builder.Job("execute", 1, state, state).In(builder.Pool("logical")).Handler("durable.execute");
        builder.Workflow("flow", 1, state)
            .Approval("spend", "repair.spend", "repair", "closed")
            .Dispatch("repair", job, d => d.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "apply"))
            .Approval("apply", "repair.apply", "authorized", "closed").End("authorized").End("closed");

        var fluent = ServiceCompiler.Compile(builder.Build()).Service!;
        var routes = RestartRoutes.CompiledService;
        await Assert.That(routes.PortableJson).IsEqualTo(fluent.PortableJson);
        var schema = "routes" + Guid.NewGuid().ToString("N");
        WorkflowRunIdentity run;
        Guid spendCursor;
        await using (var first = await Fixture.StartAsync(service: startFluent ? fluent : routes, providerSchema: schema))
        {
            run = first.NewRun();
            await first.Coordinator.StartAsync(run, Json(3), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));
            var parked = (await first.ReadRunAsync(run))!;
            run = parked.Run;
            spendCursor = parked.CursorId!.Value;
        }

        await using var second = await Fixture.StartAsync(service: startFluent ? routes : fluent, providerSchema: schema);
        var spend = new WorkflowApprovalDecision(Guid.NewGuid(), "maintainer", true, new HashSet<string> { "repair.spend" });
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => second.Coordinator.DecideApprovalAsync(run, spendCursor,
            spend with { Id = Guid.NewGuid(), Grants = new HashSet<string> { "repair.apply" } }));
        await Assert.That(await second.CountIntentsAsync(run)).IsEqualTo(0L);
        var intent = (await second.Coordinator.DecideApprovalAsync(run, spendCursor, spend)).NextIntent!;
        await Assert.That(intent.Node).IsEqualTo("repair");
        var repeated = await second.Coordinator.DecideApprovalAsync(run, spendCursor, spend);
        await Assert.That(repeated.NextIntent!.InvocationId).IsEqualTo(intent.InvocationId);
        var receipt = (await second.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!;
        var lease = (await second.ClaimAsync(run.Tenant, receipt.WorkId))!;
        var committed = await second.Writer.CompleteAsync(intent.Address, receipt.WorkId, lease.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(31)));
        var notice = new OutcomeNotification(intent.Address, receipt.WorkId, committed.Receipt!.Revision);
        await second.Coordinator.ResumeAsync(notice);
        var patch = (await second.ReadRunAsync(run))!;
        await Assert.That(patch.NextNode).IsEqualTo("apply");
        await Assert.That(patch.State.GetInt32()).IsEqualTo(31);
        var apply = new WorkflowApprovalDecision(Guid.NewGuid(), "maintainer", approvePatch, new HashSet<string> { "repair.apply" });
        var terminal = await second.Coordinator.DecideApprovalAsync(run, patch.CursorId!.Value, apply);
        await Assert.That(terminal.Receipt!.Outcome).IsEqualTo(approvePatch ? DurableApprovalOutcome.Approved : DurableApprovalOutcome.Rejected);
        var replay = await second.Coordinator.DecideApprovalAsync(run, patch.CursorId.Value, apply);
        await Assert.That(replay.Receipt!.DecisionId).IsEqualTo(terminal.Receipt.DecisionId);
        await Assert.That((await second.ReadRunAsync(run))!.NextNode).IsNull();
        await Assert.That(await second.CountIntentsAsync(run)).IsEqualTo(1L);
    }
}
