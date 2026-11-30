// -----------------------------------------------------------------------
// <copyright file="ReleaseGateWorkflow.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Abstractions;
using Strategos.Attributes;
using Strategos.Builders;
using Strategos.Definitions;
using Strategos.Steps;

namespace Strategos.Generators.Behavioral.Tests.Workflows;

/// <summary>
/// Coordinates the release-gate fixture so a test can hold the draft step in
/// flight and count the approval request and the later steps.
/// </summary>
public sealed class ReleaseGate
{
    private readonly CancellationTokenSource release = new();

    private int entered;

    private int approvalRequests;

    private int publishRuns;

    private int archiveRuns;

    /// <summary>Gets a value indicating whether the draft step should wait for <see cref="ReleaseDraft"/>.</summary>
    public bool BlockDraft { get; set; }

    /// <summary>Gets how many approval requests the recorder has observed.</summary>
    public int ApprovalRequests => Volatile.Read(ref this.approvalRequests);

    /// <summary>Gets how many times the publish step has run.</summary>
    public int PublishRuns => Volatile.Read(ref this.publishRuns);

    /// <summary>Gets how many times the archive step has run.</summary>
    public int ArchiveRuns => Volatile.Read(ref this.archiveRuns);

    /// <summary>Signals that the draft step has entered and is about to wait.</summary>
    public void Entered() => Interlocked.Exchange(ref this.entered, 1);

    /// <summary>Waits until the draft step has entered.</summary>
    /// <returns>A task that completes when the draft step enters.</returns>
    public async Task WaitEnteredAsync()
    {
        while (Volatile.Read(ref this.entered) == 0)
        {
            await Task.Delay(20);
        }
    }

    /// <summary>Lets a blocked draft step finish.</summary>
    public void ReleaseDraft() => this.release.Cancel();

    /// <summary>Records one approval request.</summary>
    public void RecordApproval() => Interlocked.Increment(ref this.approvalRequests);

    /// <summary>Records one publish-step execution.</summary>
    public void RecordPublish() => Interlocked.Increment(ref this.publishRuns);

    /// <summary>Records one archive-step execution.</summary>
    public void RecordArchive() => Interlocked.Increment(ref this.archiveRuns);

    /// <summary>Waits until the draft step is released.</summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task that completes when the draft is released.</returns>
    public async Task WaitReleaseAsync(CancellationToken cancellationToken)
    {
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, this.release.Token);
        try
        {
            await Task.Delay(Timeout.Infinite, linked.Token);
        }
        catch (OperationCanceledException) when (this.release.IsCancellationRequested)
        {
        }
    }
}

/// <summary>
/// State for the release-gate workflow. <see cref="Marker"/> is overwritten by the
/// generated reducer, so a forged completion can be seen in the folded state.
/// </summary>
[WorkflowState]
public sealed record ReleaseGateState : IWorkflowState
{
    /// <summary>Gets the workflow instance identity.</summary>
    public Guid WorkflowId { get; init; }

    /// <summary>Gets the number of steps folded into state.</summary>
    public int StepCount { get; init; }

    /// <summary>Gets the marker the most recent folded update carried.</summary>
    public string Marker { get; init; } = string.Empty;
}

/// <summary>Drafts a release. The approval checkpoint follows this step.</summary>
/// <param name="gate">The fixture gate.</param>
public sealed class DraftRelease(ReleaseGate gate) : IWorkflowStep<ReleaseGateState>
{
    private readonly ReleaseGate gate = gate;

    /// <inheritdoc />
    public async Task<StepResult<ReleaseGateState>> ExecuteAsync(
        ReleaseGateState state,
        StepContext context,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(state);

        if (this.gate.BlockDraft)
        {
            this.gate.Entered();
            await this.gate.WaitReleaseAsync(cancellationToken);
        }

        return StepResult<ReleaseGateState>.FromState(state with
        {
            StepCount = state.StepCount + 1,
            Marker = "drafted",
        });
    }
}

/// <summary>Publishes a release. It must not run while approval is still pending.</summary>
/// <param name="gate">The fixture gate.</param>
public sealed class PublishRelease(ReleaseGate gate) : IWorkflowStep<ReleaseGateState>
{
    private readonly ReleaseGate gate = gate;

    /// <inheritdoc />
    public Task<StepResult<ReleaseGateState>> ExecuteAsync(
        ReleaseGateState state,
        StepContext context,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(state);
        this.gate.RecordPublish();
        return Task.FromResult(StepResult<ReleaseGateState>.FromState(state with
        {
            StepCount = state.StepCount + 1,
            Marker = "published",
        }));
    }
}

/// <summary>Archives a release. Forging the previous step's completion starts this step.</summary>
/// <param name="gate">The fixture gate.</param>
public sealed class ArchiveRelease(ReleaseGate gate) : IWorkflowStep<ReleaseGateState>
{
    private readonly ReleaseGate gate = gate;

    /// <inheritdoc />
    public Task<StepResult<ReleaseGateState>> ExecuteAsync(
        ReleaseGateState state,
        StepContext context,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(state);
        this.gate.RecordArchive();
        return Task.FromResult(StepResult<ReleaseGateState>.FromState(state with
        {
            StepCount = state.StepCount + 1,
            Marker = "archived",
        }));
    }
}

/// <summary>The approver the release checkpoint names. No decision is produced by the recorder.</summary>
public sealed class ReleaseOfficerApprover
{
}

/// <summary>
/// Records the saga's approval request and does not answer it, so the saga stays parked.
/// </summary>
/// <param name="gate">The fixture gate.</param>
public sealed class ReleaseOfficerApprovalRecorder(ReleaseGate gate)
{
    private readonly ReleaseGate gate = gate;

    /// <summary>Records that the saga asked for a decision.</summary>
    /// <param name="requested">The generated approval-request event.</param>
    public void Handle(RequestReleaseOfficerApprovalEvent requested)
    {
        ArgumentNullException.ThrowIfNull(requested);
        this.gate.RecordApproval();
    }
}

/// <summary>
/// Draft, wait for an officer, publish, then archive. The checkpoint is the
/// authorization the completion handlers must not be able to skip.
/// </summary>
[Workflow("release-gate")]
public static partial class ReleaseGateWorkflowDefinition
{
    /// <summary>Gets the release-gate definition.</summary>
    public static WorkflowDefinition<ReleaseGateState> Definition => Workflow<ReleaseGateState>
        .Create("release-gate")
        .StartWith<DraftRelease>()
        .AwaitApproval<ReleaseOfficerApprover>(approval => approval
            .WithContext("Publishing a release requires an officer's decision.")
            .WithOption("approve", "Approve", "Publish the release.", isDefault: true)
            .WithOption("decline", "Decline", "Stop the release."))
        .Then<PublishRelease>()
        .Finally<ArchiveRelease>();
}
