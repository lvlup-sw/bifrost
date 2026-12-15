// =============================================================================
// <copyright file="WorkflowActionReferenceTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Builders;
using Bifrost.Services;
using Bifrost.Services.Routes;

namespace Bifrost.Tests.Definitions;

/// <summary>
/// Tests occurrence-scoped ontology action identity on canonical workflow items and node policies.
/// </summary>
[Property("Category", "Unit")]
public sealed class WorkflowActionReferenceTests
{
    private static readonly WorkflowActionReference ForwardAction = Action("charge");
    private static readonly WorkflowActionReference InverseAction = Action("refund");

    [Test]
    public async Task Reference_IsSealedAndReadOnly()
    {
        var type = typeof(WorkflowActionReference);
        await Assert.That(type.IsSealed).IsTrue();

        foreach (var property in type.GetProperties())
        {
            await Assert.That(property.SetMethod).IsNull();
        }
    }

    [Test]
    public async Task VisitPolicy_And_WorkflowItems_CarryActionAndInverseAction()
    {
        var flow = new SampleWorkflow().Flow;
        var item = (WorkflowDispatchItem<int, int, int>)flow[0];

        await Assert.That(item.Action).IsEqualTo(ForwardAction);
        await Assert.That(item.Retry!.MaxAttempts).IsEqualTo(2);
        await Assert.That(item.Compensation).IsNotNull();
        await Assert.That(item.Compensation!.InverseAction).IsEqualTo(InverseAction);
        await Assert.That(item.Compensation.JobKey).IsEqualTo("refund-job");
    }

    [Test]
    public async Task ServiceBuilder_NodePolicyBuilder_CarriesActionAndCompensateJob()
    {
        var forwardAction = Action("reserve");
        var inverseAction = Action("release");
        var svc = Service.Create("action-svc");
        var pool = svc.Pool("main");
        var schema = new Schema<int>("int.v1");
        var reserveJob = svc.Job("reserve", 1, schema, schema).In(pool).Handler("worker.reserve");
        var releaseJob = svc.Job("release", 1, schema, schema).In(pool).Handler("worker.release");

        svc.Workflow("order-flow", 1, schema)
            .Dispatch(
                "reserve-node",
                reserveJob,
                static d => d
                    .Request("coord.req", ProjectRequest)
                    .Deadline("coord.dl", SelectDeadline)
                    .OnSuccess("coord.ok", ApplySuccess),
                policy => policy
                    .Action(forwardAction)
                    .CompensateJob(
                        "release-comp",
                        releaseJob,
                        "coord.comp.req",
                        ProjectCompRequest,
                        onSuccessBinding: "coord.comp.ok",
                        onSuccess: ApplyCompSuccess,
                        inverseAction: inverseAction));

        var built = svc.Build();
        var node = built.Workflows[0].Nodes[0];
        await Assert.That(node.Action).IsEqualTo(forwardAction);
        await Assert.That(node.Compensation).IsNotNull();
        await Assert.That(node.Compensation!.InverseAction).IsEqualTo(inverseAction);
        await Assert.That(node.Compensation.Dispatch).IsNotNull();
        await Assert.That(node.Compensation.Dispatch!.Job).IsEqualTo(new VersionedKey("release", 1));
    }

    [Test]
    [Arguments(null)]
    [Arguments("")]
    [Arguments(" \t")]
    public async Task Constructor_InvalidIdentityComponent_ThrowsArgumentException(string? invalidName)
    {
        await Assert.That(() => new WorkflowActionReference(invalidName!, "Order", "submit"))
            .Throws<ArgumentException>();
        await Assert.That(() => new WorkflowActionReference("orders", invalidName!, "submit"))
            .Throws<ArgumentException>();
        await Assert.That(() => new WorkflowActionReference("orders", "Order", invalidName!))
            .Throws<ArgumentException>();
    }

    private static WorkflowActionReference Action(string actionName) =>
        new("orders", "Order", actionName);

    private static int ProjectRequest(int state) => state;

    private static DateTimeOffset SelectDeadline(int _) => DateTimeOffset.UnixEpoch;

    private static int ApplySuccess(int state, int result) => state + result;

    private static int ProjectCompRequest(int state, CompensationContext _) => state;

    private static int ApplyCompSuccess(int state, int result) => state - result;

    private sealed class SampleWorkflow : Workflow<int>
    {
        private static readonly Pool MainPool = new("pool-a");
        private static readonly Job<int, int> ChargeJob = new("charge-job", 1) { InputSchema = "req.v1", ResultSchema = "res.v1", Pool = MainPool, HandlerKey = "worker.charge", Recovery = JobRecovery.Idempotent };
        private static readonly Job<int, int> RefundJob = new("refund-job", 1) { InputSchema = "req.v1", ResultSchema = "res.v1", Pool = MainPool, HandlerKey = "worker.refund", Recovery = JobRecovery.Idempotent };

        public override WorkflowPlan<int> Flow =>
        [
            Dispatch(
                "charge-step",
                ChargeJob,
                static state => state,
                static _ => DateTimeOffset.UnixEpoch,
                static (state, result) => state + result,
                policy: new VisitPolicy<int>(
                    Retry: new RetryPolicy(2, TimeSpan.Zero),
                    Compensation: CompensateJob(
                        "refund-comp",
                        RefundJob,
                        static (state, _) => state,
                        static (state, result) => state - result,
                        retry: new RetryPolicy(3, TimeSpan.FromSeconds(1)),
                        inverseAction: InverseAction),
                    Action: ForwardAction)),
        ];
    }
}
