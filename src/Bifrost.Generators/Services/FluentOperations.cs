// =============================================================================
// <copyright file="FluentOperations.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using Strategos.Generators.ServiceModel;
using Strategos.Generators.ServiceModel.Compilation;

namespace Strategos.Generators.Services;

internal sealed partial class DeclarationInterpreter
{
    private object InvokeService(ServiceBuilder service, string name, Arguments args) => name switch
    {
        nameof(ServiceBuilder.NormalizeWith) => service.NormalizeWith(args.Int(0)),
        nameof(ServiceBuilder.Pool) => service.Pool(args.At<string>(0)),
        nameof(ServiceBuilder.Job) => service.Job(args.At<string>(0), args.Int(1), args.At<Schema<object>>(2), args.At<Schema<object>>(3)),
        nameof(ServiceBuilder.Workflow) => service.Workflow(args.At<string>(0), args.Int(1), args.At<Schema<object>>(2)),
        nameof(ServiceBuilder.Schedule) => service.Schedule(args.At<string>(0), args.Integer(1),
            args.At<JobBuilder<object, object>>(2), args.At<CadenceDefinition>(3)),
        nameof(ServiceBuilder.RequireCapability) => service.RequireCapability(args.At<string>(0)),
        nameof(ServiceBuilder.RequireRole) => service.RequireRole((ServiceRole)args.Int(0), args.Int(1), args.Strings(2)),
        nameof(ServiceBuilder.Import) => service.Import(args.At<string>(0), args.Int(1), args.At<string>(2)),
        _ => throw Unsupported(args.Operation, "The method is not part of the service declaration DSL."),
    };

    private object InvokePool(PoolBuilder pool, string name, Arguments args) => name switch
    {
        nameof(PoolBuilder.OrderBy) => pool.OrderBy((PoolOrdering)args.Int(0)),
        nameof(PoolBuilder.PerTenantConcurrency) => pool.PerTenantConcurrency(args.Int(0)),
        nameof(PoolBuilder.PendingCapacity) => pool.PendingCapacity(args.Int(0), args.Int(1), args.Int(2)),
        nameof(PoolBuilder.Tenant) => pool.Tenant(this.Named(args, 0, 2, ServiceRole.Dispatcher), args.At<Schema<object>>(1), UnusedString),
        nameof(PoolBuilder.FairnessKey) => pool.FairnessKey(this.Named(args, 0, 2, ServiceRole.Dispatcher), args.At<Schema<object>>(1), UnusedString),
        _ => throw Unsupported(args.Operation, "The method is not part of the pool declaration DSL."),
    };

    private static object InvokeJob(JobBuilder<object, object> job, string name, Arguments args) => name switch
    {
        nameof(JobBuilder<object, object>.In) => job.In(args.At<PoolBuilder>(0)),
        nameof(JobBuilder<object, object>.Recovery) => job.Recovery((JobRecovery)args.Int(0)),
        nameof(JobBuilder<object, object>.RetryDurableStandaloneAttempts) => job.RetryDurableStandaloneAttempts(args.Int(0), args.At<TimeSpan>(1)),
        nameof(JobBuilder<object, object>.RequiresDependency) => job.RequiresDependency(args.At<string>(0)),
        nameof(JobBuilder<object, object>.KeepReceiptsFor) => job.KeepReceiptsFor(args.At<TimeSpan>(0)),
        nameof(JobBuilder<object, object>.Handler) => job.Handler(args.At<string>(0)),
        _ => throw Unsupported(args.Operation, "The method is not part of the job declaration DSL."),
    };

    private object InvokeWorkflow(WorkflowBuilder<object> workflow, string name, Arguments args) => name switch
    {
        nameof(WorkflowBuilder<object>.Entry) => workflow.Entry(args.At<string>(0)),
        nameof(WorkflowBuilder<object>.Step) => workflow.Step(args.At<string>(0), this.Named(args, 1, 2), UnusedObject, args.Text(3), this.Configuration<NodePolicyBuilder<object>>(args, 4)),
        nameof(WorkflowBuilder<object>.Dispatch) => workflow.Dispatch(args.At<string>(0), args.At<JobBuilder<object, object>>(1),
            this.Configuration<DispatchBuilder<object, object, object>>(args, 2)!, this.Configuration<NodePolicyBuilder<object>>(args, 3)),
        nameof(WorkflowBuilder<object>.Branch) => workflow.Branch(args.At<string>(0), this.Configuration<BranchBuilder<object>>(args, 1)!),
        nameof(WorkflowBuilder<object>.Fork) => workflow.Fork(args.At<string>(0), args.Strings(1)),
        nameof(WorkflowBuilder<object>.ForkArms) => workflow.ForkArms(args.At<string>(0), args.At<object?[]>(1).Cast<ForkArm>().ToArray()),
        nameof(WorkflowBuilder<object>.WithPolicy) => workflow.WithPolicy(args.At<string>(0), this.Configuration<NodePolicyBuilder<object>>(args, 1)!),
        nameof(WorkflowBuilder<object>.WithEdgeLabel) => workflow.WithEdgeLabel(args.At<string>(0), (EdgeKind)args.Int(1), args.At<string>(2)),
        nameof(WorkflowBuilder<object>.Join) => workflow.Join(args.At<string>(0), args.Text(1), args.Strings(2)),
        nameof(WorkflowBuilder<object>.JoinAll) => workflow.JoinAll(args.At<string>(0), args.Text(1), this.Named(args, 2, 3),
            UnusedJoin, args.Strings(4)),
        nameof(WorkflowBuilder<object>.Loop) => workflow.Loop(args.At<string>(0), args.Int(1), this.Named(args, 2, 3), UnusedGuard, args.At<string>(4), args.At<string>(5)),
        nameof(WorkflowBuilder<object>.Approval) => workflow.Approval(args.At<string>(0), args.At<string>(1), args.Text(2), args.Text(3),
            this.Configuration<NodePolicyBuilder<object>>(args, 4)),
        nameof(WorkflowBuilder<object>.Subworkflow) => workflow.Subworkflow(
            args.At<string>(0), args.At<WorkflowBuilder<object>>(1), this.Named(args, 2, 3), UnusedObject,
            this.Named(args, 4, 5), UnusedReducer, args.Text(6), this.Configuration<NodePolicyBuilder<object>>(args, 7)),
        nameof(WorkflowBuilder<object>.End) when args.Count == 5 => workflow.End(args.At<string>(0), this.Named(args, 1, 4),
            args.At<Schema<object>>(2), args.Int(3), UnusedTerminal),
        nameof(WorkflowBuilder<object>.End) => workflow.End(args.At<string>(0)),
        _ => throw Unsupported(args.Operation, "The method is not part of the workflow declaration DSL."),
    };

    private object InvokeDispatch(DispatchBuilder<object, object, object> dispatch, string name, Arguments args) => name switch
    {
        nameof(DispatchBuilder<object, object, object>.Request) => dispatch.Request(this.Named(args, 0, 1), UnusedObject),
        nameof(DispatchBuilder<object, object, object>.Operation) => dispatch.Operation(this.Named(args, 0, 1), UnusedOperation),
        nameof(DispatchBuilder<object, object, object>.Deadline) => dispatch.Deadline(this.Named(args, 0, 1), UnusedDeadline),
        nameof(DispatchBuilder<object, object, object>.RouteOutcome) => dispatch.RouteOutcome((EdgeKind)args.Int(0), args.Text(1)),
        nameof(DispatchBuilder<object, object, object>.OnSuccess) => dispatch.OnSuccess(this.Named(args, 0, 1), UnusedReducer, args.Text(2)),
        nameof(DispatchBuilder<object, object, object>.OnFailure) => dispatch.OnFailure(this.Named(args, 0, 1), UnusedFailure, args.Text(2)),
        nameof(DispatchBuilder<object, object, object>.OnCancelled) => dispatch.OnCancelled(this.Named(args, 0, 1), UnusedCancellation, args.Text(2)),
        nameof(DispatchBuilder<object, object, object>.OnSuperseded) => dispatch.OnSuperseded(this.Named(args, 0, 1), UnusedSupersession, args.Text(2)),
        nameof(DispatchBuilder<object, object, object>.OnReviewRequired) => dispatch.OnReviewRequired(this.Named(args, 0, 1), UnusedReview, args.Text(2)),
        _ => throw Unsupported(args.Operation, "The method is not part of the dispatch declaration DSL."),
    };

    private object InvokeBranch(BranchBuilder<object> branch, string name, Arguments args) => name switch
    {
        nameof(BranchBuilder<object>.When) => branch.When(args.At<string>(0), this.Named(args, 1, 2), UnusedGuard, args.At<string>(3)),
        nameof(BranchBuilder<object>.Otherwise) => branch.Otherwise(args.At<string>(0)),
        _ => throw Unsupported(args.Operation, "The method is not part of the branch declaration DSL."),
    };

    private object InvokePolicy(NodePolicyBuilder<object> policy, string name, Arguments args) => name switch
    {
        nameof(NodePolicyBuilder<object>.Retry) => policy.Retry(args.Int(0), args.At<TimeSpan>(1)),
        nameof(NodePolicyBuilder<object>.Timeout) => policy.Timeout(args.At<TimeSpan>(0)),
        nameof(NodePolicyBuilder<object>.Compensate) => policy.Compensate(args.At<string>(0), this.Named(args, 1, 2), UnusedCompensation),
        nameof(NodePolicyBuilder<object>.Context) => policy.Context(args.At<string>(0)),
        nameof(NodePolicyBuilder<object>.Diagnostic) => policy.Diagnostic(args.At<string>(0)),
        _ => throw Unsupported(args.Operation, "The method is not part of the node policy DSL."),
    };

    private object InvokeSchedule(ScheduleBuilder<object> schedule, string name, Arguments args) => name switch
    {
        nameof(ScheduleBuilder<object>.InTimeZone) => schedule.InTimeZone(args.At<string>(0)),
        nameof(ScheduleBuilder<object>.OnMissed) => schedule.OnMissed((MissedOccurrencePolicy)args.Int(0), args.Optional(1) is null ? null : args.Int(1)),
        nameof(ScheduleBuilder<object>.Input) => schedule.Input(this.Named(args, 0, 1, ServiceRole.Dispatcher), UnusedOccurrence),
        _ => throw Unsupported(args.Operation, "The method is not part of the schedule declaration DSL."),
    };

    private static object UnusedObject(object _) => throw new InvalidOperationException();

    private static object UnusedJoin(object _, ImmutableArray<JoinedWorkflowArm<object>> __) => throw new InvalidOperationException();

    private static object UnusedTerminal(object _, CompletionReceipt __) => throw new InvalidOperationException();

    private static object UnusedReducer(object _, object __) => throw new InvalidOperationException();

    private static string UnusedString(object _) => throw new InvalidOperationException();

    private static bool UnusedGuard(object _) => throw new InvalidOperationException();

    private static OperationKey UnusedOperation(object _) => throw new InvalidOperationException();

    private static DateTimeOffset UnusedDeadline(object _) => throw new InvalidOperationException();

    private static object UnusedFailure(object _, DispatchFailure __) => throw new InvalidOperationException();

    private static object UnusedCancellation(object _, DispatchCancellation __) => throw new InvalidOperationException();

    private static object UnusedSupersession(object _, DispatchSupersession __) => throw new InvalidOperationException();

    private static object UnusedReview(object _, DispatchReviewRequired __) => throw new InvalidOperationException();

    private static object UnusedCompensation(object _, CompensationContext __) => throw new InvalidOperationException();

    private static object UnusedOccurrence(ScheduleOccurrence _) => throw new InvalidOperationException();
}
