// -----------------------------------------------------------------------
// <copyright file="ApprovalResumeBindingTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Reflection;

using Strategos.Models;

namespace Strategos.Generators.Tests;

/// <summary>
/// A resume command is delivered to the live saga by <c>WorkflowId</c> alone.
/// These tests require every generated resume handler, including the legacy
/// final and non-final handlers and the fork and branch dispatch handlers, to
/// leave the saga untouched unless its phase is that checkpoint and its pending
/// request id is the id on the command. A deferred decision must keep the
/// pending id. A later step's start command must not run while the saga is
/// still parked on an earlier phase.
/// </summary>
[Property("Category", "Unit")]
[NotInParallel]
public sealed class ApprovalResumeBindingTests
{
    private const string ManagerRequest = "approval-manager-request";
    private const string DirectorRequest = "approval-director-request";
    private const string StaleRequest = "approval-stale-request";

    /// <summary>
    /// After the manager request times out and the saga is waiting on the
    /// director, the manager's approval must not start publication.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task EscalatedManagerApproval_DoesNotPublish()
    {
        var running = await ParkTieredAsync();
        Escalate(running);
        running.Pending = DirectorRequest;

        var decision = ApprovalResumeBindingHarness.Resume(
            running,
            "Manager",
            ApprovalDecision.Approved,
            ManagerRequest);
        var result = ApprovalResumeBindingHarness.Invoke(running.Saga, decision);
        ApprovalResumeBindingHarness.DispatchStarts(running, result);

        await Assert.That(ApprovalResumeBindingHarness.StartNames(result)).IsEmpty();
        await Assert.That(ApprovalResumeBindingHarness.Executions(running.Assembly, "PublishRelease")).IsEqualTo(0);
        await Assert.That(running.Phase).IsEqualTo("AwaitApproval_Director");
        await Assert.That(running.Pending).IsEqualTo(DirectorRequest);
        await Assert.That(running.IsCompleted).IsFalse();
    }

    /// <summary>
    /// A rejection from the timed-out manager must not fail the workflow that
    /// is now waiting on the director.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task EscalatedManagerRejection_DoesNotFailTheWorkflow()
    {
        var running = await ParkTieredAsync();
        Escalate(running);
        var phase = running.Phase;
        running.Pending = DirectorRequest;

        var decision = ApprovalResumeBindingHarness.Resume(
            running,
            "Manager",
            ApprovalDecision.Rejected,
            ManagerRequest);
        var result = ApprovalResumeBindingHarness.Invoke(running.Saga, decision);
        ApprovalResumeBindingHarness.DispatchStarts(running, result);

        await Assert.That(ApprovalResumeBindingHarness.StartNames(result)).IsEmpty();
        await Assert.That(running.Phase).IsEqualTo(phase);
        await Assert.That(running.Pending).IsEqualTo(DirectorRequest);
        await Assert.That(running.IsCompleted).IsFalse();
    }

    /// <summary>
    /// An approval sent before the saga reaches the checkpoint must not skip
    /// the draft and publish.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ApprovalBeforeTheCheckpoint_DoesNotSkipToPublish()
    {
        var assembly = ApprovalResumeBindingHarness.Compile("tiered", TieredWorkflow);
        ApprovalResumeBindingHarness.Reset(assembly, "PublishRelease");
        ApprovalResumeBindingHarness.Reset(assembly, "DraftRelease");
        var running = ApprovalResumeBindingHarness.Start(assembly, "TieredRelease", "ReleaseState");

        var decision = ApprovalResumeBindingHarness.Resume(
            running,
            "Manager",
            ApprovalDecision.Approved,
            StaleRequest);
        var result = ApprovalResumeBindingHarness.Invoke(running.Saga, decision);
        ApprovalResumeBindingHarness.DispatchStarts(running, result);

        await Assert.That(ApprovalResumeBindingHarness.StartNames(result)).IsEmpty();
        await Assert.That(ApprovalResumeBindingHarness.Executions(assembly, "DraftRelease")).IsEqualTo(0);
        await Assert.That(ApprovalResumeBindingHarness.Executions(assembly, "PublishRelease")).IsEqualTo(0);
        await Assert.That(running.Phase).IsEqualTo("NotStarted");
        await Assert.That(running.IsCompleted).IsFalse();
    }

    /// <summary>
    /// A final approval sent before its checkpoint must not complete the saga.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task FinalApprovalBeforeTheCheckpoint_DoesNotComplete()
    {
        var assembly = ApprovalResumeBindingHarness.Compile("final", FinalWorkflow);
        var running = ApprovalResumeBindingHarness.Start(
            assembly,
            "FinalSignoff",
            "BranchState",
            state => state.GetType().GetProperty("Lane")!.SetValue(state, Enum.Parse(state.GetType().GetProperty("Lane")!.PropertyType, "Publish")));

        var decision = ApprovalResumeBindingHarness.Resume(
            running,
            "Manager",
            ApprovalDecision.Approved,
            StaleRequest);
        _ = ApprovalResumeBindingHarness.Invoke(running.Saga, decision);

        await Assert.That(running.Phase).IsEqualTo("NotStarted");
        await Assert.That(running.IsCompleted).IsFalse();
    }

    /// <summary>
    /// At the open checkpoint, a decision for a different request id must not
    /// publish. A phase-only guard does not satisfy this.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task DifferentRequestAtTheOpenCheckpoint_DoesNotPublish()
    {
        var running = await ParkTieredAsync();
        ApprovalResumeBindingHarness.SetPending(running, "Manager", ManagerRequest);

        var decision = ApprovalResumeBindingHarness.Resume(
            running,
            "Manager",
            ApprovalDecision.Approved,
            StaleRequest);
        var result = ApprovalResumeBindingHarness.Invoke(running.Saga, decision);
        ApprovalResumeBindingHarness.DispatchStarts(running, result);

        await Assert.That(ApprovalResumeBindingHarness.StartNames(result)).IsEmpty();
        await Assert.That(ApprovalResumeBindingHarness.Executions(running.Assembly, "PublishRelease")).IsEqualTo(0);
        await Assert.That(running.Phase).IsEqualTo("AwaitApproval_Manager");
        await Assert.That(running.Pending).IsEqualTo(ManagerRequest);
    }

    /// <summary>
    /// The decision that carries the pending request id, while the saga is at
    /// that checkpoint, still publishes.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task MatchingRequestAtTheOpenCheckpoint_Publishes()
    {
        var running = await ParkTieredAsync();
        ApprovalResumeBindingHarness.SetPending(running, "Manager", ManagerRequest);

        var decision = ApprovalResumeBindingHarness.Resume(
            running,
            "Manager",
            ApprovalDecision.Approved,
            ManagerRequest);
        var result = ApprovalResumeBindingHarness.Invoke(running.Saga, decision);
        ApprovalResumeBindingHarness.DispatchStarts(running, result);

        await Assert.That(ApprovalResumeBindingHarness.Executions(running.Assembly, "PublishRelease")).IsEqualTo(1);
        await Assert.That(running.Phase).IsEqualTo("PublishRelease");
    }

    /// <summary>
    /// A second delivery of an approval that already advanced the saga must
    /// not publish again.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task RedeliveredApproval_DoesNotPublishAgain()
    {
        var running = await ParkTieredAsync();
        ApprovalResumeBindingHarness.SetPending(running, "Manager", ManagerRequest);
        var decision = ApprovalResumeBindingHarness.Resume(
            running,
            "Manager",
            ApprovalDecision.Approved,
            ManagerRequest);

        ApprovalResumeBindingHarness.DispatchStarts(
            running,
            ApprovalResumeBindingHarness.Invoke(running.Saga, decision));
        var again = ApprovalResumeBindingHarness.Invoke(running.Saga, decision);
        ApprovalResumeBindingHarness.DispatchStarts(running, again);

        await Assert.That(ApprovalResumeBindingHarness.StartNames(again)).IsEmpty();
        await Assert.That(ApprovalResumeBindingHarness.Executions(running.Assembly, "PublishRelease")).IsEqualTo(1);
    }

    /// <summary>
    /// Deferring keeps the pending request, so the timeout still escalates.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task DeferredDecision_KeepsThePendingRequest()
    {
        var running = await ParkTieredAsync();
        ApprovalResumeBindingHarness.SetPending(running, "Manager", ManagerRequest);

        var decision = ApprovalResumeBindingHarness.Resume(
            running,
            "Manager",
            ApprovalDecision.Deferred,
            ManagerRequest);
        var deferred = ApprovalResumeBindingHarness.Invoke(running.Saga, decision);

        await Assert.That(ApprovalResumeBindingHarness.StartNames(deferred)).IsEmpty();
        await Assert.That(running.Pending).IsEqualTo(ManagerRequest);
        await Assert.That(running.Phase).IsEqualTo("AwaitApproval_Manager");

        var escalated = ApprovalResumeBindingHarness.Timeout(running, "Manager", ManagerRequest);

        await Assert.That(escalated.Select(static message => message.GetType().Name))
            .Contains("RequestDirectorApprovalEvent");
        await Assert.That(running.Phase).IsEqualTo("AwaitApproval_Director");
    }

    /// <summary>
    /// A resume for one workflow must not act on another workflow, even when
    /// the request id was issued for that other workflow.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ResumeForOneWorkflow_DoesNotActOnAnother()
    {
        var assembly = ApprovalResumeBindingHarness.Compile("tiered", TieredWorkflow);
        ApprovalResumeBindingHarness.Reset(assembly, "PublishRelease");
        var first = await ParkAsync(assembly);
        var second = await ParkAsync(assembly);
        Escalate(first);
        first.Pending = DirectorRequest;
        ApprovalResumeBindingHarness.SetPending(second, "Manager", ManagerRequest);

        var decision = ApprovalResumeBindingHarness.Resume(
            first,
            "Manager",
            ApprovalDecision.Approved,
            ManagerRequest);
        var result = ApprovalResumeBindingHarness.Invoke(first.Saga, decision);
        ApprovalResumeBindingHarness.DispatchStarts(first, result);

        await Assert.That(ApprovalResumeBindingHarness.StartNames(result)).IsEmpty();
        await Assert.That(ApprovalResumeBindingHarness.Executions(assembly, "PublishRelease")).IsEqualTo(0);
        await Assert.That(first.Phase).IsEqualTo("AwaitApproval_Director");
        await Assert.That(first.Pending).IsEqualTo(DirectorRequest);
        await Assert.That(second.Phase).IsEqualTo("AwaitApproval_Manager");
        await Assert.That(second.Pending).IsEqualTo(ManagerRequest);
    }

    /// <summary>
    /// An approval that precedes a fork must not dispatch the fork paths
    /// before the saga is at that checkpoint.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ForkResumeBeforeTheCheckpoint_DoesNotStartForkPaths()
    {
        var assembly = ApprovalResumeBindingHarness.Compile("fork", ForkWorkflow);
        ApprovalResumeBindingHarness.Reset(assembly, "ScorePath");
        ApprovalResumeBindingHarness.Reset(assembly, "VerifyPath");
        var running = ApprovalResumeBindingHarness.Start(assembly, "GatedFork", "ReleaseState");

        var decision = ApprovalResumeBindingHarness.Resume(
            running,
            "Manager",
            ApprovalDecision.Approved,
            StaleRequest);
        var result = ApprovalResumeBindingHarness.Invoke(running.Saga, decision);
        ApprovalResumeBindingHarness.DispatchStarts(running, result);

        await Assert.That(ApprovalResumeBindingHarness.StartNames(result)).IsEmpty();
        await Assert.That(ApprovalResumeBindingHarness.Executions(assembly, "ScorePath")).IsEqualTo(0);
        await Assert.That(ApprovalResumeBindingHarness.Executions(assembly, "VerifyPath")).IsEqualTo(0);
        await Assert.That(running.Phase).IsEqualTo("NotStarted");
    }

    /// <summary>
    /// An approval that precedes a branch must not take a branch path before
    /// the saga is at that checkpoint.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task BranchResumeBeforeTheCheckpoint_DoesNotStartTheBranch()
    {
        var assembly = ApprovalResumeBindingHarness.Compile("branch", BranchWorkflow);
        ApprovalResumeBindingHarness.Reset(assembly, "PublishLane");
        var running = ApprovalResumeBindingHarness.Start(
            assembly,
            "GatedBranch",
            "BranchState",
            state => state.GetType().GetProperty("Lane")!.SetValue(state, Enum.Parse(state.GetType().GetProperty("Lane")!.PropertyType, "Publish")));

        var decision = ApprovalResumeBindingHarness.Resume(
            running,
            "Manager",
            ApprovalDecision.Approved,
            StaleRequest);
        var result = ApprovalResumeBindingHarness.Invoke(running.Saga, decision);
        ApprovalResumeBindingHarness.DispatchStarts(running, result);

        await Assert.That(ApprovalResumeBindingHarness.StartNames(result)).IsEmpty();
        await Assert.That(ApprovalResumeBindingHarness.Executions(assembly, "PublishLane")).IsEqualTo(0);
        await Assert.That(running.Phase).IsEqualTo("NotStarted");
    }

    /// <summary>
    /// A start command for a later step must not run that step while the saga
    /// is still parked on the director checkpoint.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task StrayStartCommand_WhileApprovalIsPending_DoesNotPublish()
    {
        var running = await ParkTieredAsync();
        Escalate(running);
        running.Pending = DirectorRequest;
        var start = Activator.CreateInstance(
            running.Assembly.GetType("TestNamespace.StartPublishReleaseCommand", throwOnError: true)!,
            running.WorkflowId)!;

        var result = ApprovalResumeBindingHarness.Invoke(running.Saga, start);
        ApprovalResumeBindingHarness.DispatchStarts(running, result.Append(start).ToArray());

        await Assert.That(ApprovalResumeBindingHarness.Executions(running.Assembly, "PublishRelease")).IsEqualTo(0);
        await Assert.That(running.Phase).IsEqualTo("AwaitApproval_Director");
        await Assert.That(running.Pending).IsEqualTo(DirectorRequest);
    }

    /// <summary>
    /// The same unbound resume is refused for a typed-compensation workflow
    /// when the request id is not the pending one, including after escalation.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task TypedCompensation_DifferentRequest_DoesNotPublish()
    {
        var assembly = ApprovalResumeBindingHarness.Compile("typed", TypedWorkflow);
        ApprovalResumeBindingHarness.Reset(assembly, "PublishRelease");
        var running = await ParkAsync(assembly, "TypedTiered");
        ApprovalResumeBindingHarness.SetPending(running, "Manager", ManagerRequest);

        var mismatched = ApprovalResumeBindingHarness.Resume(
            running,
            "Manager",
            ApprovalDecision.Approved,
            StaleRequest);
        var refused = ApprovalResumeBindingHarness.Invoke(running.Saga, mismatched);
        ApprovalResumeBindingHarness.DispatchStarts(running, refused);

        await Assert.That(ApprovalResumeBindingHarness.StartNames(refused)).IsEmpty()
            .Because("a typed resume handler must bind the decision to the pending request, not only to the phase");
        await Assert.That(ApprovalResumeBindingHarness.Executions(assembly, "PublishRelease")).IsEqualTo(0);
        await Assert.That(running.Pending).IsEqualTo(ManagerRequest);

        var matched = ApprovalResumeBindingHarness.Resume(
            running,
            "Manager",
            ApprovalDecision.Approved,
            ManagerRequest);
        var accepted = ApprovalResumeBindingHarness.Invoke(running.Saga, matched);
        ApprovalResumeBindingHarness.DispatchStarts(running, accepted);

        await Assert.That(ApprovalResumeBindingHarness.Executions(assembly, "PublishRelease")).IsEqualTo(1);
    }

    private static async Task<RunningSaga> ParkTieredAsync()
    {
        var assembly = ApprovalResumeBindingHarness.Compile("tiered", TieredWorkflow);
        ApprovalResumeBindingHarness.Reset(assembly, "PublishRelease");
        ApprovalResumeBindingHarness.Reset(assembly, "DraftRelease");
        var running = await ParkAsync(assembly);
        await Assert.That(running.Phase).IsEqualTo("AwaitApproval_Manager");
        return running;
    }

    private static Task<RunningSaga> ParkAsync(Assembly assembly, string workflow = "TieredRelease")
    {
        var running = ApprovalResumeBindingHarness.ParkAtFirstApproval(assembly, workflow, "ReleaseState");
        return Task.FromResult(running);
    }

    private static void Escalate(RunningSaga running)
    {
        ApprovalResumeBindingHarness.SetPending(running, "Manager", ManagerRequest);
        var escalated = ApprovalResumeBindingHarness.Timeout(running, "Manager", ManagerRequest);
        if (escalated.All(message => message.GetType().Name != "RequestDirectorApprovalEvent")
            || running.Phase != "AwaitApproval_Director")
        {
            throw new InvalidOperationException(
                "The timeout handler did not escalate. Phase="
                + running.Phase
                + " messages="
                + string.Join(",", escalated.Select(message => message.GetType().Name)));
        }
    }

    private const string StepPrelude = """
        using System;
        using System.Threading;
        using System.Threading.Tasks;
        using Strategos.Abstractions;
        using Strategos.Attributes;
        using Strategos.Builders;
        using Strategos.Definitions;
        using Strategos.Ontology;
        using Strategos.Ontology.Builder;
        using Strategos.Steps;

        namespace TestNamespace;

        public static class StepBody
        {
            public static Task<StepResult<TState>> Run<TState>(TState state, ref int executions)
                where TState : class, IWorkflowState
            {
                System.Threading.Interlocked.Increment(ref executions);
                return Task.FromResult(StepResult<TState>.FromState(state));
            }
        }
        """;

    private const string TieredWorkflow = StepPrelude + """

        [WorkflowState]
        public sealed record ReleaseState : IWorkflowState
        {
            public Guid WorkflowId { get; init; }
        }

        public sealed class DraftRelease : IWorkflowStep<ReleaseState>
        {
            public static int Executions;
            public Task<StepResult<ReleaseState>> ExecuteAsync(ReleaseState state, StepContext context, CancellationToken cancellationToken)
                => StepBody.Run(state, ref Executions);
        }

        public sealed class PublishRelease : IWorkflowStep<ReleaseState>
        {
            public static int Executions;
            public Task<StepResult<ReleaseState>> ExecuteAsync(ReleaseState state, StepContext context, CancellationToken cancellationToken)
                => StepBody.Run(state, ref Executions);
        }

        public sealed class RecordRelease : IWorkflowStep<ReleaseState>
        {
            public static int Executions;
            public Task<StepResult<ReleaseState>> ExecuteAsync(ReleaseState state, StepContext context, CancellationToken cancellationToken)
                => StepBody.Run(state, ref Executions);
        }

        public sealed class ManagerApprover { }
        public sealed class DirectorApprover { }

        [Workflow("tiered-release")]
        public static partial class TieredReleaseWorkflowDefinition
        {
            public static WorkflowDefinition<ReleaseState> Definition => Workflow<ReleaseState>
                .Create("tiered-release")
                .StartWith<DraftRelease>()
                .AwaitApproval<ManagerApprover>(approval => approval
                    .WithContext("A manager must approve the draft.")
                    .OnTimeout(timeout => timeout
                        .EscalateTo<DirectorApprover>(nested => nested
                            .WithContext("Escalated because the manager did not answer."))))
                .Then<PublishRelease>()
                .Finally<RecordRelease>();
        }
        """;

    private const string FinalWorkflow = StepPrelude + """

        public enum ReleaseLane { Publish, Revise }

        [WorkflowState]
        public sealed record BranchState : IWorkflowState
        {
            public Guid WorkflowId { get; init; }
            public ReleaseLane Lane { get; init; }
        }

        public sealed class DraftRelease : IWorkflowStep<BranchState>
        {
            public static int Executions;
            public Task<StepResult<BranchState>> ExecuteAsync(BranchState state, StepContext context, CancellationToken cancellationToken)
                => StepBody.Run(state, ref Executions);
        }

        public sealed class ReviseLane : IWorkflowStep<BranchState>
        {
            public static int Executions;
            public Task<StepResult<BranchState>> ExecuteAsync(BranchState state, StepContext context, CancellationToken cancellationToken)
                => StepBody.Run(state, ref Executions);
        }

        public sealed class RecordRelease : IWorkflowStep<BranchState>
        {
            public static int Executions;
            public Task<StepResult<BranchState>> ExecuteAsync(BranchState state, StepContext context, CancellationToken cancellationToken)
                => StepBody.Run(state, ref Executions);
        }

        public sealed class ManagerApprover { }

        [Workflow("final-signoff")]
        public static partial class FinalSignoffWorkflowDefinition
        {
            public static WorkflowDefinition<BranchState> Definition => Workflow<BranchState>
                .Create("final-signoff")
                .StartWith<DraftRelease>()
                .Branch(
                    state => state.Lane,
                    BranchCase<BranchState, ReleaseLane>.When(
                        ReleaseLane.Publish,
                        path => path.AwaitApproval<ManagerApprover>(approval => approval
                            .WithContext("The branch approval completes the case."))),
                    BranchCase<BranchState, ReleaseLane>.Otherwise(
                        path => path.Then<ReviseLane>().Complete()))
                .Finally<RecordRelease>();
        }
        """;

    private const string ForkWorkflow = StepPrelude + """

        [WorkflowState]
        public sealed record ReleaseState : IWorkflowState
        {
            public Guid WorkflowId { get; init; }
        }

        public sealed class DraftRelease : IWorkflowStep<ReleaseState>
        {
            public static int Executions;
            public Task<StepResult<ReleaseState>> ExecuteAsync(ReleaseState state, StepContext context, CancellationToken cancellationToken)
                => StepBody.Run(state, ref Executions);
        }

        public sealed class ScorePath : IWorkflowStep<ReleaseState>
        {
            public static int Executions;
            public Task<StepResult<ReleaseState>> ExecuteAsync(ReleaseState state, StepContext context, CancellationToken cancellationToken)
                => StepBody.Run(state, ref Executions);
        }

        public sealed class VerifyPath : IWorkflowStep<ReleaseState>
        {
            public static int Executions;
            public Task<StepResult<ReleaseState>> ExecuteAsync(ReleaseState state, StepContext context, CancellationToken cancellationToken)
                => StepBody.Run(state, ref Executions);
        }

        public sealed class RecordRelease : IWorkflowStep<ReleaseState>
        {
            public static int Executions;
            public Task<StepResult<ReleaseState>> ExecuteAsync(ReleaseState state, StepContext context, CancellationToken cancellationToken)
                => StepBody.Run(state, ref Executions);
        }

        public sealed class MergeRelease : IWorkflowStep<ReleaseState>
        {
            public static int Executions;
            public Task<StepResult<ReleaseState>> ExecuteAsync(ReleaseState state, StepContext context, CancellationToken cancellationToken)
                => StepBody.Run(state, ref Executions);
        }

        public sealed class ManagerApprover { }

        [Workflow("gated-fork")]
        public static partial class GatedForkWorkflowDefinition
        {
            public static WorkflowDefinition<ReleaseState> Definition => Workflow<ReleaseState>
                .Create("gated-fork")
                .StartWith<DraftRelease>()
                .AwaitApproval<ManagerApprover>(approval => approval.WithContext("Approve before the fork."))
                .Fork(
                    path => path.Then<ScorePath>(),
                    path => path.Then<VerifyPath>())
                .Join<MergeRelease>()
                .Finally<RecordRelease>();
        }
        """;

    private const string BranchWorkflow = StepPrelude + """

        public enum ReleaseLane { Publish, Revise }

        [WorkflowState]
        public sealed record BranchState : IWorkflowState
        {
            public Guid WorkflowId { get; init; }
            public ReleaseLane Lane { get; init; }
        }

        public sealed class DraftRelease : IWorkflowStep<BranchState>
        {
            public static int Executions;
            public Task<StepResult<BranchState>> ExecuteAsync(BranchState state, StepContext context, CancellationToken cancellationToken)
                => StepBody.Run(state, ref Executions);
        }

        public sealed class PublishLane : IWorkflowStep<BranchState>
        {
            public static int Executions;
            public Task<StepResult<BranchState>> ExecuteAsync(BranchState state, StepContext context, CancellationToken cancellationToken)
                => StepBody.Run(state, ref Executions);
        }

        public sealed class ReviseLane : IWorkflowStep<BranchState>
        {
            public static int Executions;
            public Task<StepResult<BranchState>> ExecuteAsync(BranchState state, StepContext context, CancellationToken cancellationToken)
                => StepBody.Run(state, ref Executions);
        }

        public sealed class RecordRelease : IWorkflowStep<BranchState>
        {
            public static int Executions;
            public Task<StepResult<BranchState>> ExecuteAsync(BranchState state, StepContext context, CancellationToken cancellationToken)
                => StepBody.Run(state, ref Executions);
        }

        public sealed class ManagerApprover { }

        [Workflow("gated-branch")]
        public static partial class GatedBranchWorkflowDefinition
        {
            public static WorkflowDefinition<BranchState> Definition => Workflow<BranchState>
                .Create("gated-branch")
                .StartWith<DraftRelease>()
                .AwaitApproval<ManagerApprover>(approval => approval.WithContext("Approve before the branch."))
                .Branch(
                    state => state.Lane,
                    BranchCase<BranchState, ReleaseLane>.When(
                        ReleaseLane.Publish,
                        path => path.Then<PublishLane>()),
                    BranchCase<BranchState, ReleaseLane>.Otherwise(
                        path => path.Then<ReviseLane>().Complete()))
                .Finally<RecordRelease>();
        }
        """;

    private const string TypedWorkflow = StepPrelude + """

        [WorkflowState]
        public sealed record ReleaseState : IWorkflowState
        {
            public Guid WorkflowId { get; init; }
        }

        public sealed class DraftRelease : IWorkflowStep<ReleaseState>
        {
            public static int Executions;
            public Task<StepResult<ReleaseState>> ExecuteAsync(ReleaseState state, StepContext context, CancellationToken cancellationToken)
                => StepBody.Run(state, ref Executions);
        }

        public sealed class UndoDraft : IWorkflowStep<ReleaseState>
        {
            public static int Executions;
            public Task<StepResult<ReleaseState>> ExecuteAsync(ReleaseState state, StepContext context, CancellationToken cancellationToken)
                => StepBody.Run(state, ref Executions);
        }

        public sealed class UndoPublish : IWorkflowStep<ReleaseState>
        {
            public static int Executions;
            public Task<StepResult<ReleaseState>> ExecuteAsync(ReleaseState state, StepContext context, CancellationToken cancellationToken)
                => StepBody.Run(state, ref Executions);
        }

        public sealed class UndoRecord : IWorkflowStep<ReleaseState>
        {
            public static int Executions;
            public Task<StepResult<ReleaseState>> ExecuteAsync(ReleaseState state, StepContext context, CancellationToken cancellationToken)
                => StepBody.Run(state, ref Executions);
        }

        public sealed class PublishRelease : IWorkflowStep<ReleaseState>
        {
            public static int Executions;
            public Task<StepResult<ReleaseState>> ExecuteAsync(ReleaseState state, StepContext context, CancellationToken cancellationToken)
                => StepBody.Run(state, ref Executions);
        }

        public sealed class RecordRelease : IWorkflowStep<ReleaseState>
        {
            public static int Executions;
            public Task<StepResult<ReleaseState>> ExecuteAsync(ReleaseState state, StepContext context, CancellationToken cancellationToken)
                => StepBody.Run(state, ref Executions);
        }

        public sealed class ManagerApprover { }

        public sealed class Payment
        {
            public int Stage { get; set; }
        }

        public sealed class PaymentsOntology : DomainOntology
        {
            public override string DomainName => "payments";

            protected override void Define(IOntologyBuilder builder)
            {
                builder.Object<Payment>("Release", obj =>
                {
                    obj.Action("govern")
                        .Requires(payment => payment.Stage == 0)
                        .Ensures(payment => payment.Stage == 3)
                        .Modifies(payment => payment.Stage)
                        .BoundToWorkflow("typed-tiered");

                    obj.Action("draft")
                        .Requires(payment => payment.Stage == 0)
                        .Ensures(payment => payment.Stage == 1)
                        .Modifies(payment => payment.Stage);

                    obj.Action("undo-draft")
                        .Requires(payment => payment.Stage == 1)
                        .Ensures(payment => payment.Stage == 0)
                        .Modifies(payment => payment.Stage);

                    obj.Action("publish")
                        .Requires(payment => payment.Stage == 1)
                        .Ensures(payment => payment.Stage == 2)
                        .Modifies(payment => payment.Stage);

                    obj.Action("undo-publish")
                        .Requires(payment => payment.Stage == 2)
                        .Ensures(payment => payment.Stage == 1)
                        .Modifies(payment => payment.Stage);

                    obj.Action("record")
                        .Requires(payment => payment.Stage == 2)
                        .Ensures(payment => payment.Stage == 3)
                        .Modifies(payment => payment.Stage);

                    obj.Action("undo-record")
                        .Requires(payment => payment.Stage == 3)
                        .Ensures(payment => payment.Stage == 2)
                        .Modifies(payment => payment.Stage);
                });
            }
        }

        [Workflow("typed-tiered")]
        public static partial class TypedTieredWorkflowDefinition
        {
            public static WorkflowDefinition<ReleaseState> Definition => Workflow<ReleaseState>
                .Create("typed-tiered")
                .StartWith<DraftRelease>(step => step
                    .Performs(new WorkflowActionReference("payments", "Release", "draft"))
                    .Compensate<UndoDraft>(new WorkflowActionReference("payments", "Release", "undo-draft")))
                .AwaitApproval<ManagerApprover>(approval => approval.WithContext("Typed approval."))
                .Then<PublishRelease>(step => step
                    .Performs(new WorkflowActionReference("payments", "Release", "publish"))
                    .Compensate<UndoPublish>(new WorkflowActionReference("payments", "Release", "undo-publish")))
                .Finally<RecordRelease>(step => step
                    .Performs(new WorkflowActionReference("payments", "Release", "record"))
                    .Compensate<UndoRecord>(new WorkflowActionReference("payments", "Release", "undo-record")));
        }
        """;
}
