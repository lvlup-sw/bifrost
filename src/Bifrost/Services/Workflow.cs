// =============================================================================
// <copyright file="Workflow.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#if !BIFROST_ANALYZER
using System.Collections;
using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using Bifrost.Collections;
using Bifrost.Definitions;

namespace Bifrost.Services;

/// <summary>Non-generic marker identifying a portable service workflow declaration.</summary>
public interface IWorkflow;

/// <summary>Identifies a typed portable service workflow declaration.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public interface IWorkflow<TState> : IWorkflow;

/// <summary>Includes a typed workflow declaration in a service catalog.</summary>
/// <typeparam name="TWorkflow">The workflow declaration type.</typeparam>
[AttributeUsage(AttributeTargets.Class, AllowMultiple = true)]
public sealed class IncludesWorkflowAttribute<TWorkflow> : Attribute
    where TWorkflow : IWorkflow
{
    /// <summary>Gets the workflow declaration type.</summary>
    public Type Workflow => typeof(TWorkflow);
}

/// <summary>Identifies a portable service workflow version and its state schema.</summary>
/// <param name="key">The stable workflow key.</param>
/// <param name="version">The workflow version.</param>
/// <param name="stateSchema">The portable state schema identifier.</param>
[AttributeUsage(AttributeTargets.Class)]
public sealed class WorkflowAttribute(string key, int version, string stateSchema) : Attribute
{
    /// <summary>Gets the stable workflow key.</summary>
    public string Key { get; } = key;

    /// <summary>Gets the workflow version.</summary>
    public int Version { get; } = version;

    /// <summary>Gets the portable state schema identifier.</summary>
    public string StateSchema { get; } = stateSchema;
}

/// <summary>Composable visit-level execution, compensation, context, and diagnostic policies for a service flow node.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
/// <param name="Retry">The optional visit retry policy.</param>
/// <param name="Timeout">The optional visit timeout.</param>
/// <param name="Compensation">The optional visit compensation reducer.</param>
/// <param name="Context">The optional named context policy.</param>
/// <param name="Diagnostic">The optional named diagnostic policy.</param>
/// <param name="Action">The optional ontology action reference bound to this visit occurrence.</param>
public sealed record VisitPolicy<TState>(
    RetryPolicy? Retry = null,
    TimeSpan? Timeout = null,
    Routes.Compensation<TState>? Compensation = null,
    string? Context = null,
    string? Diagnostic = null,
    WorkflowActionReference? Action = null);

/// <summary>Ordered collection-expression plan for a portable <see cref="Workflow{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
[CollectionBuilder(typeof(WorkflowPlanCollection), nameof(WorkflowPlanCollection.Create))]
public sealed class WorkflowPlan<TState> : IReadOnlyList<WorkflowFlowItem<TState>>
{
    /// <summary>Initializes a new instance of the <see cref="WorkflowPlan{TState}"/> class.</summary>
    /// <param name="items">The ordered flow items.</param>
    public WorkflowPlan(ImmutableArray<WorkflowFlowItem<TState>> items)
    {
        Items = items.IsDefault ? [] : items;
    }

    /// <summary>Gets the ordered items in this flow plan.</summary>
    public ImmutableArray<WorkflowFlowItem<TState>> Items { get; }

    /// <inheritdoc />
    public int Count => Items.Length;

    /// <inheritdoc />
    public WorkflowFlowItem<TState> this[int index] => Items[index];

    /// <summary>Returns an enumerator over the ordered flow items.</summary>
    /// <returns>An enumerator over <see cref="Items"/>.</returns>
    public ImmutableArray<WorkflowFlowItem<TState>>.Enumerator GetEnumerator() => Items.GetEnumerator();

    /// <inheritdoc />
    IEnumerator<WorkflowFlowItem<TState>> IEnumerable<WorkflowFlowItem<TState>>.GetEnumerator() =>
        ((IEnumerable<WorkflowFlowItem<TState>>)Items).GetEnumerator();

    /// <inheritdoc />
    IEnumerator IEnumerable.GetEnumerator() =>
        ((IEnumerable)Items).GetEnumerator();
}

/// <summary>Collection-expression factories for <see cref="WorkflowPlan{TState}"/>, <see cref="WorkflowFlowBranch{TState}"/>, and <see cref="WorkflowFlowArm{TState}"/>.</summary>
[System.Diagnostics.CodeAnalysis.SuppressMessage("Naming", "CA1711", Justification = "The [CollectionBuilder] factory for workflow plans; callers write collection expressions and never name it.")]
public static class WorkflowPlanCollection
{
    /// <summary>Creates a <see cref="WorkflowPlan{TState}"/> from a span of flow items.</summary>
    /// <typeparam name="TState">The portable workflow state type.</typeparam>
    /// <param name="items">The ordered flow items.</param>
    /// <returns>A constructed <see cref="WorkflowPlan{TState}"/>.</returns>
    public static WorkflowPlan<TState> Create<TState>(ReadOnlySpan<WorkflowFlowItem<TState>> items) =>
        new([.. items]);

    /// <summary>Creates a <see cref="WorkflowFlowBranch{TState}"/> from a span of flow items.</summary>
    /// <typeparam name="TState">The portable workflow state type.</typeparam>
    /// <param name="items">The ordered branch flow items.</param>
    /// <returns>A constructed <see cref="WorkflowFlowBranch{TState}"/>.</returns>
    public static WorkflowFlowBranch<TState> CreateBranch<TState>(ReadOnlySpan<WorkflowFlowItem<TState>> items) =>
        new([.. items]);

    /// <summary>Creates an unlabeled <see cref="WorkflowFlowArm{TState}"/> whose portable label defaults to its entry item key.</summary>
    /// <typeparam name="TState">The portable workflow state type.</typeparam>
    /// <param name="items">The ordered arm flow items.</param>
    /// <returns>A constructed <see cref="WorkflowFlowArm{TState}"/>.</returns>
    public static WorkflowFlowArm<TState> CreateArm<TState>(ReadOnlySpan<WorkflowFlowItem<TState>> items) =>
        new(null, new([.. items]));
}

/// <summary>One declared element in a <see cref="WorkflowPlan{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public abstract class WorkflowFlowItem<TState>
{
    private protected WorkflowFlowItem(string key, VisitPolicy<TState>? policy)
    {
        Key = PortableIdentity.RequireIdentifier(key);
        Policy = policy;
    }

    /// <summary>Gets the stable portable key of this item.</summary>
    public string Key { get; private set; }

    internal WorkflowFlowItem<TState> InScope(string scope)
    {
        if (this is not (WorkflowStepItem<TState> or WorkflowDelayItem<TState> or WorkflowCallItem<TState> or
            WorkflowDispatchItem<TState> { IfFailed: null, IfCancelled: null, IfSuperseded: null, IfReviewRequired: null }))
        {
            throw new InvalidOperationException("Scope requires linear Step, Delay, Call or Dispatch items without redirects.");
        }

        var copy = (WorkflowFlowItem<TState>)MemberwiseClone();
        copy.Key = PortableIdentity.RequireIdentifier(scope + ":" + Key);
        return copy;
    }

    /// <summary>Gets the optional visit policy applied to this item.</summary>
    public VisitPolicy<TState>? Policy { get; }

    /// <summary>Gets the optional visit retry policy.</summary>
    public RetryPolicy? Retry => Policy?.Retry;

    /// <summary>Gets the optional visit timeout.</summary>
    public TimeSpan? Timeout => Policy?.Timeout;

    /// <summary>Gets the optional visit compensation reducer.</summary>
    public Routes.Compensation<TState>? Compensation => Policy?.Compensation;

    /// <summary>Gets the optional named context policy.</summary>
    public string? Context => Policy?.Context;

    /// <summary>Gets the optional named diagnostic policy.</summary>
    public string? Diagnostic => Policy?.Diagnostic;

    /// <summary>Gets the optional ontology action reference bound to this item.</summary>
    public WorkflowActionReference? Action => Policy?.Action;
}

/// <summary>A named terminal target created by <see cref="Workflow{TState}.Finish"/> or <c>Emit</c>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public sealed class WorkflowTerminalTarget<TState> : WorkflowFlowItem<TState>
{
    internal WorkflowTerminalTarget(
        string key,
        string? messageSchema,
        int? messageVersion,
        Delegate? emit,
        VisitPolicy<TState>? policy)
        : base(key, policy)
    {
        MessageSchema = messageSchema;
        MessageVersion = messageVersion;
        Emit = emit;
    }

    /// <summary>Gets the optional outgoing message schema identifier.</summary>
    public string? MessageSchema { get; }

    /// <summary>Gets the optional outgoing message contract version.</summary>
    public int? MessageVersion { get; }

    /// <summary>Gets the optional terminal emission delegate.</summary>
    public Delegate? Emit { get; }
}

/// <summary>A pure state-reducer step item declared in a <see cref="Workflow{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public sealed class WorkflowStepItem<TState> : WorkflowFlowItem<TState>
{
    internal WorkflowStepItem(
        string key,
        Func<TState, TState> run,
        string? nextLabel,
        VisitPolicy<TState>? policy)
        : base(key, policy)
    {
        Run = run;
        NextLabel = nextLabel;
    }

    /// <summary>Gets the static state reducer.</summary>
    public Func<TState, TState> Run { get; }

    /// <summary>Gets the optional custom outgoing transition label.</summary>
    public string? NextLabel { get; }
}

/// <summary>Base descriptor for a typed catalog job dispatch item in a <see cref="Workflow{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public abstract class WorkflowDispatchItem<TState> : WorkflowFlowItem<TState>
{
    private protected WorkflowDispatchItem(
        string key,
        string jobKey,
        int jobVersion,
        string inputSchema,
        string resultSchema,
        WorkflowOutcomeTarget<TState>? ifFailed,
        WorkflowOutcomeTarget<TState>? ifCancelled,
        WorkflowOutcomeTarget<TState>? ifSuperseded,
        WorkflowOutcomeTarget<TState>? ifReviewRequired,
        string? successLabel,
        VisitPolicy<TState>? policy)
        : base(key, policy)
    {
        JobKey = jobKey;
        JobVersion = jobVersion;
        InputSchema = inputSchema;
        ResultSchema = resultSchema;
        IfFailed = ifFailed;
        IfCancelled = ifCancelled;
        IfSuperseded = ifSuperseded;
        IfReviewRequired = ifReviewRequired;
        SuccessLabel = successLabel;
    }

    /// <summary>Gets the target catalog job key.</summary>
    public string JobKey { get; }

    /// <summary>Gets the target catalog job version.</summary>
    public int JobVersion { get; }

    /// <summary>Gets the portable input schema identifier.</summary>
    public string InputSchema { get; }

    /// <summary>Gets the portable result schema identifier.</summary>
    public string ResultSchema { get; }

    /// <summary>Gets the optional failed-outcome redirect target.</summary>
    public WorkflowOutcomeTarget<TState>? IfFailed { get; }

    /// <summary>Gets the optional cancelled-outcome redirect target.</summary>
    public WorkflowOutcomeTarget<TState>? IfCancelled { get; }

    /// <summary>Gets the optional superseded-outcome redirect target.</summary>
    public WorkflowOutcomeTarget<TState>? IfSuperseded { get; }

    /// <summary>Gets the optional review-required redirect target.</summary>
    public WorkflowOutcomeTarget<TState>? IfReviewRequired { get; }

    /// <summary>Gets the optional custom success transition label.</summary>
    public string? SuccessLabel { get; }
}

/// <summary>A typed catalog job dispatch item declared in a <see cref="Workflow{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
/// <typeparam name="TRequest">The job request type.</typeparam>
/// <typeparam name="TResult">The job result type.</typeparam>
public sealed class WorkflowDispatchItem<TState, TRequest, TResult> : WorkflowDispatchItem<TState>
{
    internal WorkflowDispatchItem(
        string key,
        Routes.Job<TRequest, TResult> job,
        Func<TState, TRequest> request,
        Func<TState, OperationKey>? operationKey,
        Func<TState, string>? stringOperationKey,
        Func<TState, DateTimeOffset>? admissionDeadline,
        Func<TState, TResult, TState>? onSuccess,
        Func<TState, DispatchFailure, TState>? onFailure,
        Func<TState, DispatchCancellation, TState>? onCancelled,
        Func<TState, DispatchSupersession, TState>? onSuperseded,
        Func<TState, DispatchReviewRequired, TState>? onReviewRequired,
        WorkflowOutcomeTarget<TState>? ifFailed,
        WorkflowOutcomeTarget<TState>? ifCancelled,
        WorkflowOutcomeTarget<TState>? ifSuperseded,
        WorkflowOutcomeTarget<TState>? ifReviewRequired,
        string? successLabel,
        VisitPolicy<TState>? policy)
        : base(
            key,
            job.Key,
            job.Version,
            job.InputSchema,
            job.ResultSchema,
            ifFailed,
            ifCancelled,
            ifSuperseded,
            ifReviewRequired,
            successLabel,
            policy)
    {
        Services.Retry.Validate(policy?.Retry, job.Recovery);
        Job = job;
        Request = request;
        OperationKey = operationKey;
        StringOperationKey = stringOperationKey;
        AdmissionDeadline = admissionDeadline;
        OnSuccess = onSuccess;
        OnFailure = onFailure;
        OnCancelled = onCancelled;
        OnSuperseded = onSuperseded;
        OnReviewRequired = onReviewRequired;
    }

    /// <summary>Gets the catalog job reference.</summary>
    public Routes.Job<TRequest, TResult> Job { get; }

    /// <summary>Gets the request projection.</summary>
    public Func<TState, TRequest> Request { get; }

    /// <summary>Gets the optional typed operation key projection.</summary>
    public Func<TState, OperationKey>? OperationKey { get; }

    /// <summary>Gets the optional string operation key projection.</summary>
    public Func<TState, string>? StringOperationKey { get; }

    /// <summary>Gets the optional admission deadline projection.</summary>
    public Func<TState, DateTimeOffset>? AdmissionDeadline { get; }

    /// <summary>Gets the optional success state reducer.</summary>
    public Func<TState, TResult, TState>? OnSuccess { get; }

    /// <summary>Gets the optional failure state reducer.</summary>
    public Func<TState, DispatchFailure, TState>? OnFailure { get; }

    /// <summary>Gets the optional cancellation state reducer.</summary>
    public Func<TState, DispatchCancellation, TState>? OnCancelled { get; }

    /// <summary>Gets the optional supersession state reducer.</summary>
    public Func<TState, DispatchSupersession, TState>? OnSuperseded { get; }

    /// <summary>Gets the optional review-required state reducer.</summary>
    public Func<TState, DispatchReviewRequired, TState>? OnReviewRequired { get; }
}

/// <summary>An authorization-gated approval item declared in a <see cref="Workflow{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public sealed class WorkflowApprovalItem<TState> : WorkflowFlowItem<TState>
{
    internal WorkflowApprovalItem(
        string key,
        string grant,
        WorkflowFlowBranch<TState>? onRejectedOrTimedOut,
        Routes.ApprovalReview? review,
        string? approvedLabel,
        string? rejectedLabel,
        VisitPolicy<TState>? policy)
        : base(key, policy)
    {
        Grant = PortableIdentity.RequireIdentifier(grant);
        OnRejectedOrTimedOut = onRejectedOrTimedOut;
        Review = review;
        ApprovedLabel = approvedLabel;
        RejectedLabel = rejectedLabel;
    }

    /// <summary>Gets the required authorization grant.</summary>
    public string Grant { get; }

    /// <summary>Gets the optional non-approved continuation branch or terminal target.</summary>
    public WorkflowFlowBranch<TState>? OnRejectedOrTimedOut { get; }

    /// <summary>Gets the optional application-facing approval review metadata.</summary>
    public Routes.ApprovalReview? Review { get; }

    /// <summary>Gets the optional custom approved transition label.</summary>
    public string? ApprovedLabel { get; }

    /// <summary>Gets the optional custom non-approved transition label.</summary>
    public string? RejectedLabel { get; }
}

/// <summary>A durable fixed or state-projected delay item declared in a <see cref="Workflow{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public sealed class WorkflowDelayItem<TState> : WorkflowFlowItem<TState>
{
    internal WorkflowDelayItem(
        string key,
        TimeSpan? duration,
        Func<TState, TimeSpan>? selectDuration,
        string? nextLabel,
        VisitPolicy<TState>? policy)
        : base(key, policy)
    {
        Duration = duration;
        SelectDuration = selectDuration;
        NextLabel = nextLabel;
    }

    /// <summary>Gets the fixed delay duration when a constant sleep is configured.</summary>
    public TimeSpan? Duration { get; }

    /// <summary>Gets the state-projected duration selector when a dynamic sleep is configured.</summary>
    public Func<TState, TimeSpan>? SelectDuration { get; }

    /// <summary>Gets the optional custom outgoing transition label.</summary>
    public string? NextLabel { get; }
}

/// <summary>Base descriptor for a typed external signal wait item in a <see cref="Workflow{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public abstract class WorkflowSignalItem<TState> : WorkflowFlowItem<TState>
{
    private protected WorkflowSignalItem(
        string key,
        string signalName,
        string payloadSchema,
        Func<TState, TState>? onTimedOut,
        WorkflowFlowBranch<TState>? ifTimedOut,
        string? signaledLabel,
        string? timedOutLabel,
        VisitPolicy<TState>? policy)
        : base(key, policy)
    {
        SignalName = PortableIdentity.RequireIdentifier(signalName);
        PayloadSchema = PortableIdentity.RequireIdentifier(payloadSchema);
        OnTimedOut = onTimedOut;
        IfTimedOut = ifTimedOut;
        SignaledLabel = signaledLabel;
        TimedOutLabel = timedOutLabel;
    }

    /// <summary>Gets the portable external signal name.</summary>
    public string SignalName { get; }

    /// <summary>Gets the portable payload schema identifier.</summary>
    public string PayloadSchema { get; }

    /// <summary>Gets the optional timeout state reducer.</summary>
    public Func<TState, TState>? OnTimedOut { get; }

    /// <summary>Gets the optional timeout continuation branch or terminal target.</summary>
    public WorkflowFlowBranch<TState>? IfTimedOut { get; }

    /// <summary>Gets the optional custom signaled transition label.</summary>
    public string? SignaledLabel { get; }

    /// <summary>Gets the optional custom timed-out transition label.</summary>
    public string? TimedOutLabel { get; }
}

/// <summary>A typed external signal wait item declared in a <see cref="Workflow{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
/// <typeparam name="TPayload">The external signal payload type.</typeparam>
public sealed class WorkflowSignalItem<TState, TPayload> : WorkflowSignalItem<TState>
{
    internal WorkflowSignalItem(
        string key,
        string signalName,
        string payloadSchema,
        Func<TState, TPayload, TState> onSignaled,
        Func<TState, TState>? onTimedOut,
        WorkflowFlowBranch<TState>? ifTimedOut,
        string? signaledLabel,
        string? timedOutLabel,
        VisitPolicy<TState>? policy)
        : base(key, signalName, payloadSchema, onTimedOut, ifTimedOut, signaledLabel, timedOutLabel, policy)
    {
        OnSignaled = onSignaled;
    }

    /// <summary>Gets the state reducer applied when the signal payload arrives.</summary>
    public Func<TState, TPayload, TState> OnSignaled { get; }
}

/// <summary>A structured fork/join item declared in a <see cref="Workflow{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public sealed class WorkflowParallelItem<TState> : WorkflowFlowItem<TState>
{
    internal WorkflowParallelItem(
        string key,
        string joinKey,
        ImmutableArray<WorkflowFlowArm<TState>> arms,
        Func<TState, ImmutableArray<JoinedWorkflowArm<TState>>, TState>? merge,
        string? joinNextLabel,
        VisitPolicy<TState>? policy,
        VisitPolicy<TState>? joinPolicy)
        : base(key, policy)
    {
        JoinKey = PortableIdentity.RequireIdentifier(joinKey);
        Arms = arms.IsDefault ? [] : arms;
        Merge = merge;
        JoinNextLabel = joinNextLabel;
        JoinPolicy = joinPolicy;
    }

    /// <summary>Gets the stable portable join node key.</summary>
    public string JoinKey { get; }

    /// <summary>Gets the ordered parallel arms.</summary>
    public ImmutableArray<WorkflowFlowArm<TState>> Arms { get; }

    /// <summary>Gets the optional all-terminal merge reducer executed at the join.</summary>
    public Func<TState, ImmutableArray<JoinedWorkflowArm<TState>>, TState>? Merge { get; }

    /// <summary>Gets the optional custom outgoing transition label from the join.</summary>
    public string? JoinNextLabel { get; }

    /// <summary>Gets the optional visit policy applied to the join node.</summary>
    public VisitPolicy<TState>? JoinPolicy { get; }
}

/// <summary>A bounded while-loop item declared in a <see cref="Workflow{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public sealed class WorkflowRepeatItem<TState> : WorkflowFlowItem<TState>
{
    internal WorkflowRepeatItem(
        string key,
        int maxIterations,
        Func<TState, bool> condition,
        WorkflowPlan<TState> body,
        string? iterateLabel,
        string? exitLabel,
        VisitPolicy<TState>? policy)
        : base(key, policy)
    {
        MaxIterations = maxIterations;
        Condition = condition;
        Body = body;
        IterateLabel = iterateLabel;
        ExitLabel = exitLabel;
    }

    /// <summary>Gets the maximum number of loop iterations.</summary>
    public int MaxIterations { get; }

    /// <summary>Gets the continuation predicate evaluated before each iteration.</summary>
    public Func<TState, bool> Condition { get; }

    /// <summary>Gets the ordered loop body.</summary>
    public WorkflowPlan<TState> Body { get; }

    /// <summary>Gets the optional custom iterate transition label.</summary>
    public string? IterateLabel { get; }

    /// <summary>Gets the optional custom exit transition label.</summary>
    public string? ExitLabel { get; }
}

/// <summary>An ordered predicate switch item declared in a <see cref="Workflow{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public sealed class WorkflowSwitchItem<TState> : WorkflowFlowItem<TState>
{
    internal WorkflowSwitchItem(
        string key,
        ImmutableArray<WorkflowSwitchCase<TState>> cases,
        WorkflowPlan<TState>? otherwise,
        string? otherwiseLabel,
        VisitPolicy<TState>? policy)
        : base(key, policy)
    {
        Cases = cases.IsDefault ? [] : cases;
        Otherwise = otherwise;
        OtherwiseLabel = otherwiseLabel;
    }

    /// <summary>Gets the ordered conditional cases.</summary>
    public ImmutableArray<WorkflowSwitchCase<TState>> Cases { get; }

    /// <summary>Gets the optional fallback flow plan.</summary>
    public WorkflowPlan<TState>? Otherwise { get; }

    /// <summary>Gets the optional custom fallback transition label.</summary>
    public string? OtherwiseLabel { get; }
}

/// <summary>Base descriptor for a typed child-workflow invocation item in a <see cref="Workflow{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public abstract class WorkflowCallItem<TState> : WorkflowFlowItem<TState>
{
    private protected WorkflowCallItem(
        string key,
        Type workflowType,
        string? nextLabel,
        VisitPolicy<TState>? policy)
        : base(key, policy)
    {
        WorkflowType = workflowType;
        NextLabel = nextLabel;
    }

    /// <summary>Gets the child workflow declaration type.</summary>
    public Type WorkflowType { get; }

    /// <summary>Gets the optional custom outgoing transition label.</summary>
    public string? NextLabel { get; }
}

/// <summary>A typed child-workflow invocation item declared in a <see cref="Workflow{TState}"/>.</summary>
/// <typeparam name="TState">The parent portable workflow state type.</typeparam>
/// <typeparam name="TChild">The child portable workflow state type.</typeparam>
/// <typeparam name="TWorkflow">The child workflow declaration type.</typeparam>
public sealed class WorkflowCallItem<TState, TChild, TWorkflow> : WorkflowCallItem<TState>
    where TWorkflow : IWorkflow<TChild>
{
    internal WorkflowCallItem(
        string key,
        Func<TState, TChild> input,
        Func<TState, TChild, TState> onCompleted,
        string? nextLabel,
        VisitPolicy<TState>? policy)
        : base(key, typeof(TWorkflow), nextLabel, policy)
    {
        Input = input;
        OnCompleted = onCompleted;
    }

    /// <summary>Gets the child input projection.</summary>
    public Func<TState, TChild> Input { get; }

    /// <summary>Gets the parent state reducer invoked when the child workflow completes.</summary>
    public Func<TState, TChild, TState> OnCompleted { get; }
}

/// <summary>A non-approved continuation branch for an approval gate.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
[CollectionBuilder(typeof(WorkflowPlanCollection), nameof(WorkflowPlanCollection.CreateBranch))]
public sealed class WorkflowFlowBranch<TState> : IReadOnlyList<WorkflowFlowItem<TState>>
{
    /// <summary>Initializes a new instance of the <see cref="WorkflowFlowBranch{TState}"/> class.</summary>
    /// <param name="items">The ordered branch items.</param>
    public WorkflowFlowBranch(ImmutableArray<WorkflowFlowItem<TState>> items)
    {
        Items = items.IsDefault ? [] : items;
    }

    /// <summary>Gets the ordered items in this branch.</summary>
    public ImmutableArray<WorkflowFlowItem<TState>> Items { get; }

    /// <inheritdoc />
    public int Count => Items.Length;

    /// <inheritdoc />
    public WorkflowFlowItem<TState> this[int index] => Items[index];

    /// <summary>Converts a <see cref="WorkflowTerminalTarget{TState}"/> into a single-target branch.</summary>
    /// <param name="terminal">The terminal target.</param>
    public static implicit operator WorkflowFlowBranch<TState>(WorkflowTerminalTarget<TState> terminal) =>
        new(terminal is null ? [] : [terminal]);

    /// <summary>Returns an enumerator over the branch items.</summary>
    /// <returns>An enumerator over <see cref="Items"/>.</returns>
    public ImmutableArray<WorkflowFlowItem<TState>>.Enumerator GetEnumerator() => Items.GetEnumerator();

    /// <inheritdoc />
    IEnumerator<WorkflowFlowItem<TState>> IEnumerable<WorkflowFlowItem<TState>>.GetEnumerator() =>
        ((IEnumerable<WorkflowFlowItem<TState>>)Items).GetEnumerator();

    /// <inheritdoc />
    IEnumerator IEnumerable.GetEnumerator() =>
        ((IEnumerable)Items).GetEnumerator();
}

/// <summary>A parallel execution arm in a <see cref="Workflow{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
[CollectionBuilder(typeof(WorkflowPlanCollection), nameof(WorkflowPlanCollection.CreateArm))]
public sealed class WorkflowFlowArm<TState> : IReadOnlyList<WorkflowFlowItem<TState>>
{
    internal WorkflowFlowArm(string? label, WorkflowPlan<TState> flow)
    {
        Label = label is null ? null : PortableIdentity.RequireIdentifier(label);
        Flow = flow ?? throw new ArgumentNullException(nameof(flow));
    }

    /// <summary>Gets the optional explicit portable label for this arm.</summary>
    public string? Label { get; }

    /// <summary>Gets the ordered plan executed by this arm.</summary>
    public WorkflowPlan<TState> Flow { get; }

    /// <inheritdoc />
    public int Count => Flow.Count;

    /// <inheritdoc />
    public WorkflowFlowItem<TState> this[int index] => Flow[index];

    /// <summary>Returns an enumerator over the arm's ordered flow items.</summary>
    /// <returns>An enumerator over <see cref="Flow"/>.</returns>
    public ImmutableArray<WorkflowFlowItem<TState>>.Enumerator GetEnumerator() => Flow.GetEnumerator();

    /// <inheritdoc />
    IEnumerator<WorkflowFlowItem<TState>> IEnumerable<WorkflowFlowItem<TState>>.GetEnumerator() =>
        ((IEnumerable<WorkflowFlowItem<TState>>)Flow.Items).GetEnumerator();

    /// <inheritdoc />
    IEnumerator IEnumerable.GetEnumerator() =>
        ((IEnumerable)Flow.Items).GetEnumerator();
}

/// <summary>A labeled conditional case in a <see cref="Workflow{TState}"/> switch.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public sealed class WorkflowSwitchCase<TState>
{
    internal WorkflowSwitchCase(string label, Func<TState, bool> guard, WorkflowPlan<TState> flow)
    {
        Label = PortableIdentity.RequireIdentifier(label);
        Guard = guard ?? throw new ArgumentNullException(nameof(guard));
        Flow = flow ?? throw new ArgumentNullException(nameof(flow));
    }

    /// <summary>Gets the portable case label.</summary>
    public string Label { get; }

    /// <summary>Gets the boolean guard predicate.</summary>
    public Func<TState, bool> Guard { get; }

    /// <summary>Gets the flow executed when <see cref="Guard"/> holds.</summary>
    public WorkflowPlan<TState> Flow { get; }
}

/// <summary>A typed branch destination with a stable portable label.</summary>
/// <typeparam name="TState">The workflow state type.</typeparam>
/// <typeparam name="TRoute">The enum returned by the branch selector.</typeparam>
public sealed class WorkflowBranchCase<TState, TRoute>
    where TRoute : struct, Enum
{
    internal WorkflowBranchCase(TRoute route, string label, WorkflowPlan<TState> flow)
    {
        ArgumentNullException.ThrowIfNull(flow);
        if (flow.Count == 0)
        {
            throw new ArgumentException("Supply at least one item in each branch.", nameof(flow));
        }

        Route = route;
        Label = PortableIdentity.RequireIdentifier(label);
        Flow = flow;
    }

    /// <summary>Gets the selected business decision.</summary>
    public TRoute Route { get; }

    /// <summary>Gets the portable case label.</summary>
    public string Label { get; }

    /// <summary>Gets the flow for this decision.</summary>
    public WorkflowPlan<TState> Flow { get; }
}

/// <summary>Selects a destination and optional custom label for a non-success dispatch outcome.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public sealed class WorkflowOutcomeTarget<TState>
{
    private WorkflowOutcomeTarget(string? targetKey, WorkflowTerminalTarget<TState>? terminal, string? label)
    {
        TargetKey = targetKey is null ? null : PortableIdentity.RequireIdentifier(targetKey);
        Terminal = terminal;
        Label = label is null ? null : PortableIdentity.RequireIdentifier(label);
    }

    /// <summary>Gets the optional destination key.</summary>
    public string? TargetKey { get; }

    /// <summary>Gets the optional terminal target.</summary>
    public WorkflowTerminalTarget<TState>? Terminal { get; }

    /// <summary>Gets the optional custom transition label.</summary>
    public string? Label { get; }

    /// <summary>Creates a dispatch outcome destination targeting a named item or completing when <paramref name="targetKey"/> is <see langword="null"/>.</summary>
    /// <param name="targetKey">The target key, or <see langword="null"/> to complete directly.</param>
    /// <param name="label">The optional custom transition label.</param>
    /// <returns>The configured outcome target.</returns>
    public static WorkflowOutcomeTarget<TState> To(string? targetKey, string? label = null) =>
        new(targetKey, null, label);

    /// <summary>Creates a dispatch outcome destination targeting a declared terminal.</summary>
    /// <param name="terminal">The terminal target, or <see langword="null"/> to complete directly.</param>
    /// <param name="label">The optional custom transition label.</param>
    /// <returns>The configured outcome target.</returns>
    public static WorkflowOutcomeTarget<TState> To(WorkflowTerminalTarget<TState>? terminal, string? label = null) =>
        new(terminal?.Key, terminal, label);

    /// <summary>Implicitly wraps a terminal target as a dispatch outcome destination.</summary>
    /// <param name="terminal">The terminal target.</param>
    public static implicit operator WorkflowOutcomeTarget<TState>(WorkflowTerminalTarget<TState> terminal) =>
        To(terminal);

    /// <summary>Implicitly wraps a target key as a dispatch outcome destination.</summary>
    /// <param name="targetKey">The target key.</param>
    public static implicit operator WorkflowOutcomeTarget<TState>(string targetKey) =>
        To(targetKey);
}

/// <summary>Base class for ergonomic C# collection-expression portable service workflows.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public abstract class Workflow<TState> : IWorkflow<TState>
{
    /// <summary>Gets the ordered flow plan inspected by the service compiler.</summary>
    public abstract WorkflowPlan<TState> Flow { get; }

    /// <summary>Dispatches a typed catalog job using an <see cref="OperationKey"/> selector.</summary>
    /// <typeparam name="TRequest">The job request type.</typeparam>
    /// <typeparam name="TResult">The job result type.</typeparam>
    /// <param name="key">The stable portable dispatch key.</param>
    /// <param name="job">The catalog job reference.</param>
    /// <param name="request">The static request projection.</param>
    /// <param name="operationKey">The optional static operation key projection.</param>
    /// <param name="admissionDeadline">The static admission deadline projection.</param>
    /// <param name="onSuccess">The static success state reducer.</param>
    /// <param name="onFailure">The optional static failure state reducer.</param>
    /// <param name="onCancelled">The optional static cancellation state reducer.</param>
    /// <param name="onSuperseded">The optional static supersession state reducer.</param>
    /// <param name="onReviewRequired">The optional static reconciliation state reducer.</param>
    /// <param name="ifFailed">The optional destination for a failed dispatch.</param>
    /// <param name="ifCancelled">The optional destination for a cancelled dispatch.</param>
    /// <param name="ifSuperseded">The optional destination for a superseded dispatch.</param>
    /// <param name="ifReviewRequired">The optional approval destination when reconciliation is required.</param>
    /// <param name="successLabel">The optional custom label for the success transition.</param>
    /// <param name="policy">The optional visit execution, compensation, context, and diagnostic policy.</param>
    /// <returns>The declared dispatch flow item.</returns>
    protected static WorkflowDispatchItem<TState, TRequest, TResult> Dispatch<TRequest, TResult>(
        string key,
        Routes.Job<TRequest, TResult> job,
        Func<TState, TRequest> request,
        Func<TState, OperationKey>? operationKey,
        Func<TState, DateTimeOffset> admissionDeadline,
        Func<TState, TResult, TState> onSuccess,
        Func<TState, DispatchFailure, TState>? onFailure = null,
        Func<TState, DispatchCancellation, TState>? onCancelled = null,
        Func<TState, DispatchSupersession, TState>? onSuperseded = null,
        Func<TState, DispatchReviewRequired, TState>? onReviewRequired = null,
        WorkflowOutcomeTarget<TState>? ifFailed = null,
        WorkflowOutcomeTarget<TState>? ifCancelled = null,
        WorkflowOutcomeTarget<TState>? ifSuperseded = null,
        WorkflowOutcomeTarget<TState>? ifReviewRequired = null,
        string? successLabel = null,
        VisitPolicy<TState>? policy = null)
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(admissionDeadline);
        ArgumentNullException.ThrowIfNull(onSuccess);
        return new(
            key,
            job,
            request,
            operationKey,
            stringOperationKey: null,
            admissionDeadline,
            onSuccess,
            onFailure,
            onCancelled,
            onSuperseded,
            onReviewRequired,
            ifFailed,
            ifCancelled,
            ifSuperseded,
            ifReviewRequired,
            successLabel,
            policy);
    }

    /// <summary>Dispatches a typed catalog job using its job key as the occurrence key. Give every repeated job an explicit key.</summary>
    /// <typeparam name="TRequest">The job request type.</typeparam>
    /// <typeparam name="TResult">The job result type.</typeparam>
    /// <param name="job">The catalog job reference.</param>
    /// <param name="request">The static request projection.</param>
    /// <param name="deadline">The static admission deadline projection.</param>
    /// <param name="onSuccess">The static success state reducer.</param>
    /// <param name="onFailure">The optional static failure state reducer.</param>
    /// <param name="onCancelled">The optional static cancellation state reducer.</param>
    /// <param name="onSuperseded">The optional static supersession state reducer.</param>
    /// <param name="onReviewRequired">The optional static reconciliation state reducer.</param>
    /// <param name="ifFailed">The optional destination for a failed dispatch.</param>
    /// <param name="ifCancelled">The optional destination for a cancelled dispatch.</param>
    /// <param name="ifSuperseded">The optional destination for a superseded dispatch.</param>
    /// <param name="ifReviewRequired">The optional approval destination when reconciliation is required.</param>
    /// <param name="successLabel">The optional custom label for the success transition.</param>
    /// <param name="policy">The optional visit execution, compensation, context, and diagnostic policy.</param>
    /// <param name="retry">A bounded retry budget, including the first attempt.</param>
    /// <returns>The declared dispatch flow item.</returns>
    protected static WorkflowDispatchItem<TState, TRequest, TResult> Dispatch<TRequest, TResult>(
        Routes.Job<TRequest, TResult> job,
        Func<TState, TRequest> request,
        Func<TState, DateTimeOffset> deadline,
        Func<TState, TResult, TState> onSuccess,
        Func<TState, DispatchFailure, TState>? onFailure = null,
        Func<TState, DispatchCancellation, TState>? onCancelled = null,
        Func<TState, DispatchSupersession, TState>? onSuperseded = null,
        Func<TState, DispatchReviewRequired, TState>? onReviewRequired = null,
        WorkflowOutcomeTarget<TState>? ifFailed = null,
        WorkflowOutcomeTarget<TState>? ifCancelled = null,
        WorkflowOutcomeTarget<TState>? ifSuperseded = null,
        WorkflowOutcomeTarget<TState>? ifReviewRequired = null,
        string? successLabel = null,
        VisitPolicy<TState>? policy = null,
        RetryPolicy? retry = null) =>
        Dispatch(
            (job ?? throw new ArgumentNullException(nameof(job))).Key, job, request, operationKey: (Func<TState, OperationKey>?)null, deadline, onSuccess,
            onFailure, onCancelled, onSuperseded, onReviewRequired, ifFailed, ifCancelled, ifSuperseded,
            ifReviewRequired, successLabel, Retry.Apply(policy, retry));

    /// <summary>Reduces all dispatch outcomes with one named static switch expression.</summary>
    /// <typeparam name="TRequest">The job request type.</typeparam>
    /// <typeparam name="TResult">The job result type.</typeparam>
    /// <param name="job">The typed job.</param>
    /// <param name="reduce">A static method handling all five cases.</param>
    /// <param name="request">The request projection.</param>
    /// <param name="deadline">The recorded admission deadline.</param>
    /// <param name="key">The explicit occurrence key for a repeated job.</param>
    /// <param name="retry">The retry budget, including the first attempt.</param>
    /// <param name="ifFailed">The failure route.</param>
    /// <param name="ifCancelled">The cancellation route.</param>
    /// <param name="ifSuperseded">The supersession route.</param>
    /// <param name="ifReviewRequired">The review route. Omit to suspend.</param>
    /// <param name="successLabel">The successful transition label.</param>
    /// <param name="policy">Additional visit and compensation policy.</param>
    /// <returns>The dispatch with a typed callback for each existing transition.</returns>
    protected static WorkflowDispatchItem<TState, TRequest, TResult> Dispatch<TRequest, TResult>(
        Routes.Job<TRequest, TResult> job,
        Func<TState, DispatchOutcome<TResult>, TState> reduce,
        Func<TState, TRequest> request,
        Func<TState, DateTimeOffset> deadline,
        string? key = null,
        RetryPolicy? retry = null,
        WorkflowOutcomeTarget<TState>? ifFailed = null,
        WorkflowOutcomeTarget<TState>? ifCancelled = null,
        WorkflowOutcomeTarget<TState>? ifSuperseded = null,
        WorkflowOutcomeTarget<TState>? ifReviewRequired = null,
        string? successLabel = null,
        VisitPolicy<TState>? policy = null)
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(reduce);
        var actions = new OutcomeReducer<TResult>(reduce);
        return Dispatch(key ?? job.Key, job, request, deadline,
            actions.Succeeded, actions.Failed, actions.Cancelled, actions.Superseded, actions.ReviewRequired,
            ifFailed, ifCancelled, ifSuperseded, ifReviewRequired, successLabel, Retry.Apply(policy, retry));
    }

    private sealed class OutcomeReducer<TResult>(Func<TState, DispatchOutcome<TResult>, TState> reduce)
    {
        internal TState Succeeded(TState state, TResult result) =>
            reduce(state, new DispatchOutcome<TResult>.Succeeded(result));

        internal TState Failed(TState state, DispatchFailure failure) =>
            reduce(state, new DispatchOutcome<TResult>.Failed(failure));

        internal TState Cancelled(TState state, DispatchCancellation cancellation) =>
            reduce(state, new DispatchOutcome<TResult>.Cancelled(cancellation));

        internal TState Superseded(TState state, DispatchSupersession supersession) =>
            reduce(state, new DispatchOutcome<TResult>.Superseded(supersession));

        internal TState ReviewRequired(TState state, DispatchReviewRequired review) =>
            reduce(state, new DispatchOutcome<TResult>.ReviewRequired(review));
    }

    /// <summary>Dispatches a typed catalog job without an operation key selector.</summary>
    /// <typeparam name="TRequest">The job request type.</typeparam>
    /// <typeparam name="TResult">The job result type.</typeparam>
    /// <param name="key">The stable portable dispatch key.</param>
    /// <param name="job">The catalog job reference.</param>
    /// <param name="request">The static request projection.</param>
    /// <param name="admissionDeadline">The static admission deadline projection.</param>
    /// <param name="onSuccess">The static success state reducer.</param>
    /// <param name="onFailure">The optional static failure state reducer.</param>
    /// <param name="onCancelled">The optional static cancellation state reducer.</param>
    /// <param name="onSuperseded">The optional static supersession state reducer.</param>
    /// <param name="onReviewRequired">The optional static reconciliation state reducer.</param>
    /// <param name="ifFailed">The optional destination for a failed dispatch.</param>
    /// <param name="ifCancelled">The optional destination for a cancelled dispatch.</param>
    /// <param name="ifSuperseded">The optional destination for a superseded dispatch.</param>
    /// <param name="ifReviewRequired">The optional approval destination when reconciliation is required.</param>
    /// <param name="successLabel">The optional custom label for the success transition.</param>
    /// <param name="policy">The optional visit execution, compensation, context, and diagnostic policy.</param>
    /// <returns>The declared dispatch flow item.</returns>
    protected static WorkflowDispatchItem<TState, TRequest, TResult> Dispatch<TRequest, TResult>(
        string key,
        Routes.Job<TRequest, TResult> job,
        Func<TState, TRequest> request,
        Func<TState, DateTimeOffset> admissionDeadline,
        Func<TState, TResult, TState> onSuccess,
        Func<TState, DispatchFailure, TState>? onFailure = null,
        Func<TState, DispatchCancellation, TState>? onCancelled = null,
        Func<TState, DispatchSupersession, TState>? onSuperseded = null,
        Func<TState, DispatchReviewRequired, TState>? onReviewRequired = null,
        WorkflowOutcomeTarget<TState>? ifFailed = null,
        WorkflowOutcomeTarget<TState>? ifCancelled = null,
        WorkflowOutcomeTarget<TState>? ifSuperseded = null,
        WorkflowOutcomeTarget<TState>? ifReviewRequired = null,
        string? successLabel = null,
        VisitPolicy<TState>? policy = null) =>
        Dispatch(
            key, job, request, operationKey: (Func<TState, OperationKey>?)null, admissionDeadline, onSuccess,
            onFailure, onCancelled, onSuperseded, onReviewRequired, ifFailed, ifCancelled, ifSuperseded,
            ifReviewRequired, successLabel, policy);

    /// <summary>Dispatches a typed catalog job using a string operation key selector.</summary>
    /// <typeparam name="TRequest">The job request type.</typeparam>
    /// <typeparam name="TResult">The job result type.</typeparam>
    /// <param name="key">The stable portable dispatch key.</param>
    /// <param name="job">The catalog job reference.</param>
    /// <param name="request">The static request projection.</param>
    /// <param name="operationKey">The static string operation key projection.</param>
    /// <param name="admissionDeadline">The static admission deadline projection.</param>
    /// <param name="onSuccess">The static success state reducer.</param>
    /// <param name="onFailure">The optional static failure state reducer.</param>
    /// <param name="onCancelled">The optional static cancellation state reducer.</param>
    /// <param name="onSuperseded">The optional static supersession state reducer.</param>
    /// <param name="onReviewRequired">The optional static reconciliation state reducer.</param>
    /// <param name="ifFailed">The optional destination for a failed dispatch.</param>
    /// <param name="ifCancelled">The optional destination for a cancelled dispatch.</param>
    /// <param name="ifSuperseded">The optional destination for a superseded dispatch.</param>
    /// <param name="ifReviewRequired">The optional approval destination when reconciliation is required.</param>
    /// <param name="successLabel">The optional custom label for the success transition.</param>
    /// <param name="policy">The optional visit execution, compensation, context, and diagnostic policy.</param>
    /// <returns>The declared dispatch flow item.</returns>
    protected static WorkflowDispatchItem<TState, TRequest, TResult> Dispatch<TRequest, TResult>(
        string key,
        Routes.Job<TRequest, TResult> job,
        Func<TState, TRequest> request,
        Func<TState, string> operationKey,
        Func<TState, DateTimeOffset> admissionDeadline,
        Func<TState, TResult, TState> onSuccess,
        Func<TState, DispatchFailure, TState>? onFailure = null,
        Func<TState, DispatchCancellation, TState>? onCancelled = null,
        Func<TState, DispatchSupersession, TState>? onSuperseded = null,
        Func<TState, DispatchReviewRequired, TState>? onReviewRequired = null,
        WorkflowOutcomeTarget<TState>? ifFailed = null,
        WorkflowOutcomeTarget<TState>? ifCancelled = null,
        WorkflowOutcomeTarget<TState>? ifSuperseded = null,
        WorkflowOutcomeTarget<TState>? ifReviewRequired = null,
        string? successLabel = null,
        VisitPolicy<TState>? policy = null)
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(admissionDeadline);
        ArgumentNullException.ThrowIfNull(onSuccess);
        ArgumentNullException.ThrowIfNull(operationKey);
        return new(
            key,
            job,
            request,
            operationKey: null,
            stringOperationKey: operationKey,
            admissionDeadline,
            onSuccess,
            onFailure,
            onCancelled,
            onSuperseded,
            onReviewRequired,
            ifFailed,
            ifCancelled,
            ifSuperseded,
            ifReviewRequired,
            successLabel,
            policy);
    }

    /// <summary>Applies a named static reducer to the workflow state.</summary>
    /// <param name="key">The stable portable step key.</param>
    /// <param name="run">The static state reducer.</param>
    /// <param name="nextLabel">The optional custom label for the outgoing transition.</param>
    /// <param name="policy">The optional visit execution, compensation, context, and diagnostic policy.</param>
    /// <returns>The declared step flow item.</returns>
    protected static WorkflowStepItem<TState> Step(
        string key,
        Func<TState, TState> run,
        string? nextLabel = null,
        VisitPolicy<TState>? policy = null)
    {
        ArgumentNullException.ThrowIfNull(run);
        return new(key, run, nextLabel, policy);
    }

    /// <summary>Suspends until an authorized principal with <paramref name="grant"/> decides or the gate expires.</summary>
    /// <param name="key">The stable portable approval key.</param>
    /// <param name="grant">The required authorization grant.</param>
    /// <param name="timeout">The optional approval timeout, overriding <see cref="VisitPolicy{TState}.Timeout"/> when set.</param>
    /// <param name="onRejectedOrTimedOut">The optional branch or terminal destination taken when rejected or timed out.</param>
    /// <param name="review">The optional application-facing approval review description.</param>
    /// <param name="approvedLabel">The optional custom label for the approved transition.</param>
    /// <param name="rejectedLabel">The optional custom label for the rejected transition.</param>
    /// <param name="policy">The optional visit execution, compensation, context, and diagnostic policy.</param>
    /// <returns>The declared approval flow item.</returns>
    protected static WorkflowApprovalItem<TState> Approve(
        string key,
        string grant,
        TimeSpan? timeout = null,
        WorkflowFlowBranch<TState>? onRejectedOrTimedOut = null,
        Routes.ApprovalReview? review = null,
        string? approvedLabel = null,
        string? rejectedLabel = null,
        VisitPolicy<TState>? policy = null)
    {
        var effectivePolicy = timeout is null
            ? policy
            : (policy ?? new VisitPolicy<TState>()) with { Timeout = timeout };
        return new(key, grant, onRejectedOrTimedOut, review, approvedLabel, rejectedLabel, effectivePolicy);
    }

    /// <summary>Suspends execution for a fixed positive <paramref name="duration"/>.</summary>
    /// <param name="key">The stable portable delay key.</param>
    /// <param name="duration">The fixed sleep duration.</param>
    /// <param name="nextLabel">The optional custom label for the outgoing transition.</param>
    /// <param name="policy">The optional visit execution, compensation, context, and diagnostic policy.</param>
    /// <returns>The declared delay flow item.</returns>
    protected static WorkflowDelayItem<TState> Delay(
        string key,
        TimeSpan duration,
        string? nextLabel = null,
        VisitPolicy<TState>? policy = null)
    {
        var effectivePolicy = (policy ?? new VisitPolicy<TState>()) with { Timeout = duration };
        return new(key, duration, selectDuration: null, nextLabel, effectivePolicy);
    }

    /// <summary>Suspends execution for a state-projected duration computed by <paramref name="duration"/>.</summary>
    /// <param name="key">The stable portable delay key.</param>
    /// <param name="duration">The static state-to-duration selector.</param>
    /// <param name="nextLabel">The optional custom label for the outgoing transition.</param>
    /// <param name="policy">The optional visit execution, compensation, context, and diagnostic policy.</param>
    /// <returns>The declared delay flow item.</returns>
    protected static WorkflowDelayItem<TState> Delay(
        string key,
        Func<TState, TimeSpan> duration,
        string? nextLabel = null,
        VisitPolicy<TState>? policy = null)
    {
        ArgumentNullException.ThrowIfNull(duration);
        return new(key, duration: null, selectDuration: duration, nextLabel, policy);
    }

    /// <summary>Suspends until an external signal named <paramref name="signalName"/> arrives or an optional <paramref name="timeout"/> elapses.</summary>
    /// <typeparam name="TPayload">The external signal payload type.</typeparam>
    /// <param name="key">The stable portable signal wait key.</param>
    /// <param name="signalName">The portable external signal name.</param>
    /// <param name="payloadSchema">The portable payload schema identifier.</param>
    /// <param name="onSignaled">The static state reducer invoked when the signal arrives.</param>
    /// <param name="timeout">The optional signal wait timeout, overriding <see cref="VisitPolicy{TState}.Timeout"/> when set.</param>
    /// <param name="onTimedOut">The optional static state reducer invoked when the signal wait expires.</param>
    /// <param name="ifTimedOut">The optional branch or terminal destination taken when the signal wait expires.</param>
    /// <param name="signaledLabel">The optional custom label for the signaled transition.</param>
    /// <param name="timedOutLabel">The optional custom label for the timed-out transition.</param>
    /// <param name="policy">The optional visit execution, compensation, context, and diagnostic policy.</param>
    /// <returns>The declared signal wait flow item.</returns>
    protected static WorkflowSignalItem<TState, TPayload> AwaitSignal<TPayload>(
        string key,
        string signalName,
        string payloadSchema,
        Func<TState, TPayload, TState> onSignaled,
        TimeSpan? timeout = null,
        Func<TState, TState>? onTimedOut = null,
        WorkflowFlowBranch<TState>? ifTimedOut = null,
        string? signaledLabel = null,
        string? timedOutLabel = null,
        VisitPolicy<TState>? policy = null)
    {
        ArgumentNullException.ThrowIfNull(onSignaled);
        var effectivePolicy = timeout is null
            ? policy
            : (policy ?? new VisitPolicy<TState>()) with { Timeout = timeout };
        return new(key, signalName, payloadSchema, onSignaled, onTimedOut, ifTimedOut, signaledLabel, timedOutLabel, effectivePolicy);
    }

    /// <summary>Suspends until an external signal named <paramref name="signalName"/> arrives using a shared <see cref="Routes.MessageContract{TMessage}"/>.</summary>
    /// <typeparam name="TPayload">The external signal payload type.</typeparam>
    /// <param name="key">The stable portable signal wait key.</param>
    /// <param name="signalName">The portable external signal name.</param>
    /// <param name="contract">The shared payload contract.</param>
    /// <param name="onSignaled">The static state reducer invoked when the signal arrives.</param>
    /// <param name="timeout">The optional signal wait timeout, overriding <see cref="VisitPolicy{TState}.Timeout"/> when set.</param>
    /// <param name="onTimedOut">The optional static state reducer invoked when the signal wait expires.</param>
    /// <param name="ifTimedOut">The optional branch or terminal destination taken when the signal wait expires.</param>
    /// <param name="signaledLabel">The optional custom label for the signaled transition.</param>
    /// <param name="timedOutLabel">The optional custom label for the timed-out transition.</param>
    /// <param name="policy">The optional visit execution, compensation, context, and diagnostic policy.</param>
    /// <returns>The declared signal wait flow item.</returns>
    protected static WorkflowSignalItem<TState, TPayload> AwaitSignal<TPayload>(
        string key,
        string signalName,
        Routes.MessageContract<TPayload> contract,
        Func<TState, TPayload, TState> onSignaled,
        TimeSpan? timeout = null,
        Func<TState, TState>? onTimedOut = null,
        WorkflowFlowBranch<TState>? ifTimedOut = null,
        string? signaledLabel = null,
        string? timedOutLabel = null,
        VisitPolicy<TState>? policy = null)
    {
        ArgumentNullException.ThrowIfNull(contract);
        return AwaitSignal(key, signalName, contract.Schema, onSignaled, timeout, onTimedOut, ifTimedOut, signaledLabel, timedOutLabel, policy);
    }

    /// <summary>Suspends until the shared typed signal arrives or the optional timeout elapses.</summary>
    protected static WorkflowSignalItem<TState, TPayload> AwaitSignal<TPayload>(
        string key,
        Execution.WorkflowSignal<TPayload> signal,
        Func<TState, TPayload, TState> onSignaled,
        TimeSpan? timeout = null,
        Func<TState, TState>? onTimedOut = null,
        WorkflowFlowBranch<TState>? ifTimedOut = null,
        string? signaledLabel = null,
        string? timedOutLabel = null,
        VisitPolicy<TState>? policy = null)
    {
        ArgumentNullException.ThrowIfNull(signal);
        return AwaitSignal(key, signal.Name, signal.Contract, onSignaled, timeout, onTimedOut, ifTimedOut, signaledLabel, timedOutLabel, policy);
    }

    /// <summary>Executes ordered arms in parallel and synchronizes them at a named join.</summary>
    /// <param name="key">The stable portable fork key.</param>
    /// <param name="joinKey">The stable portable join key.</param>
    /// <param name="arms">The ordered parallel arms.</param>
    /// <param name="merge">The all-terminal merge reducer executed at the join.</param>
    /// <param name="joinNextLabel">The optional custom label for the join's outgoing transition.</param>
    /// <param name="policy">The optional visit policy applied to the fork node.</param>
    /// <param name="joinPolicy">The optional visit policy applied to the join node.</param>
    /// <returns>The declared parallel flow item.</returns>
    protected static WorkflowParallelItem<TState> Parallel(
        string key,
        string joinKey,
        ImmutableArray<WorkflowFlowArm<TState>> arms,
        Func<TState, ImmutableArray<JoinedWorkflowArm<TState>>, TState> merge,
        string? joinNextLabel = null,
        VisitPolicy<TState>? policy = null,
        VisitPolicy<TState>? joinPolicy = null) =>
        new(key, joinKey, arms, merge ?? throw new ArgumentNullException(nameof(merge)), joinNextLabel, policy, joinPolicy);

    /// <summary>Declares an explicitly labeled parallel arm.</summary>
    /// <param name="label">The portable arm label.</param>
    /// <param name="flow">The ordered plan executed by the arm.</param>
    /// <returns>The declared parallel arm.</returns>
    protected static WorkflowFlowArm<TState> Arm(string label, WorkflowPlan<TState> flow) =>
        new(label, flow);

    /// <summary>Repeats <paramref name="body"/> while <paramref name="condition"/> returns <see langword="true"/>, up to <paramref name="maxIterations"/>.</summary>
    /// <param name="key">The stable portable loop key.</param>
    /// <param name="maxIterations">The maximum number of iterations.</param>
    /// <param name="condition">The static continuation predicate evaluated before each iteration.</param>
    /// <param name="body">The ordered loop body.</param>
    /// <param name="iterateLabel">The optional custom label for the iterate transition.</param>
    /// <param name="exitLabel">The optional custom label for the exit transition.</param>
    /// <param name="policy">The optional visit execution, compensation, context, and diagnostic policy.</param>
    /// <returns>The declared loop flow item.</returns>
    protected static WorkflowRepeatItem<TState> RepeatWhile(
        string key,
        int maxIterations,
        Func<TState, bool> condition,
        WorkflowPlan<TState> body,
        string? iterateLabel = null,
        string? exitLabel = null,
        VisitPolicy<TState>? policy = null)
    {
        ArgumentNullException.ThrowIfNull(condition);
        ArgumentNullException.ThrowIfNull(body);
        return new(key, maxIterations, condition, body, iterateLabel, exitLabel, policy);
    }

    /// <summary>Selects one labeled flow for each distinct value of a decision enum.</summary>
    /// <typeparam name="TRoute">The business decision returned by the selector.</typeparam>
    /// <param name="key">The stable branch key.</param>
    /// <param name="selector">A deterministic expression over the recorded state.</param>
    /// <param name="cases">One nonempty flow per decision, in declaration order.</param>
    /// <param name="policy">Optional policy for the branch visit.</param>
    /// <returns>The equivalent ordered switch. The last case supplies its fallback.</returns>
    protected static WorkflowSwitchItem<TState> Branch<TRoute>(
        string key,
        Func<TState, TRoute> selector,
        ImmutableArray<WorkflowBranchCase<TState, TRoute>> cases,
        VisitPolicy<TState>? policy = null)
        where TRoute : struct, Enum
    {
        ArgumentNullException.ThrowIfNull(selector);
        if (cases.IsDefaultOrEmpty || cases.Length < 2)
        {
            throw new ArgumentException("Supply at least two distinct branch cases.", nameof(cases));
        }

        var remaining = new HashSet<TRoute>(Enum.GetValues<TRoute>());
        var labels = new HashSet<string>(StringComparer.Ordinal);
        var destinations = new HashSet<string>(StringComparer.Ordinal);
        var guards = ImmutableArray.CreateBuilder<WorkflowSwitchCase<TState>>(cases.Length - 1);
        foreach (var item in cases)
        {
            if (item is null || !remaining.Remove(item.Route) || !labels.Add(item.Label) || !destinations.Add(item.Flow[0].Key))
            {
                throw new ArgumentException("Use unique declared routes, labels and destinations.", nameof(cases));
            }

            if (guards.Count < cases.Length - 1)
            {
                guards.Add(new(item.Label, new RouteGuard<TRoute>(selector, item.Route).Matches, item.Flow));
            }
        }

        if (remaining.Count != 0)
        {
            throw new ArgumentException("Supply a case for every declared route.", nameof(cases));
        }

        return new(key, guards.MoveToImmutable(), cases[^1].Flow, cases[^1].Label, policy);
    }

    private sealed class RouteGuard<TRoute>(Func<TState, TRoute> selector, TRoute expectedRoute)
        where TRoute : struct, Enum
    {
        internal bool Matches(TState state)
        {
            var selected = selector(state);
            return Enum.IsDefined(selected)
                ? EqualityComparer<TRoute>.Default.Equals(selected, expectedRoute)
                : throw new InvalidOperationException("The branch selector returned an undeclared route.");
        }
    }

    /// <summary>Associates a typed decision with a stable label and its flow.</summary>
    /// <typeparam name="TRoute">The decision enum.</typeparam>
    /// <param name="route">A declared enum value.</param>
    /// <param name="label">The portable label, independent of the enum member name.</param>
    /// <param name="flow">The flow selected for this decision.</param>
    /// <returns>A typed case for a branch.</returns>
    protected static WorkflowBranchCase<TState, TRoute> When<TRoute>(
        TRoute route,
        string label,
        WorkflowPlan<TState> flow)
        where TRoute : struct, Enum =>
        new(route, label, flow);

    /// <summary>Evaluates ordered conditional cases and an optional fallback plan.</summary>
    /// <param name="key">The stable portable switch key.</param>
    /// <param name="cases">The ordered conditional cases.</param>
    /// <param name="otherwise">The optional fallback plan; omitting it falls through to the item following the switch.</param>
    /// <param name="otherwiseLabel">The optional custom label for the fallback transition.</param>
    /// <param name="policy">The optional visit execution, compensation, context, and diagnostic policy.</param>
    /// <returns>The declared switch flow item.</returns>
    protected static WorkflowSwitchItem<TState> Switch(
        string key,
        ImmutableArray<WorkflowSwitchCase<TState>> cases,
        WorkflowPlan<TState>? otherwise = null,
        string? otherwiseLabel = null,
        VisitPolicy<TState>? policy = null) =>
        new(key, cases, otherwise, otherwiseLabel, policy);

    /// <summary>Declares one labeled conditional case for <see cref="Switch"/>.</summary>
    /// <param name="label">The portable case label.</param>
    /// <param name="guard">The static guard predicate.</param>
    /// <param name="flow">The flow executed when <paramref name="guard"/> returns <see langword="true"/>.</param>
    /// <returns>The declared switch case.</returns>
    protected static WorkflowSwitchCase<TState> When(
        string label,
        Func<TState, bool> guard,
        WorkflowPlan<TState> flow) =>
        new(label, guard, flow);

    /// <summary>Calls an included child workflow and folds its completed state into <typeparamref name="TState"/>.</summary>
    /// <typeparam name="TChild">The child workflow state type.</typeparam>
    /// <typeparam name="TWorkflow">The child workflow declaration type.</typeparam>
    /// <param name="key">The stable portable call key.</param>
    /// <param name="input">The static child input projection.</param>
    /// <param name="onCompleted">The static parent state reducer on child completion.</param>
    /// <param name="nextLabel">The optional custom label for the outgoing transition.</param>
    /// <param name="policy">The optional visit execution, compensation, context, and diagnostic policy.</param>
    /// <returns>The declared child workflow call item.</returns>
    protected static WorkflowCallItem<TState, TChild, TWorkflow> Call<TChild, TWorkflow>(
        string key,
        Func<TState, TChild> input,
        Func<TState, TChild, TState> onCompleted,
        string? nextLabel = null,
        VisitPolicy<TState>? policy = null)
        where TWorkflow : IWorkflow<TChild>
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(onCompleted);
        return new(key, input, onCompleted, nextLabel, policy);
    }

    /// <summary>Declares a named terminal that completes the workflow without emitting an application message.</summary>
    /// <param name="key">The stable portable terminal key.</param>
    /// <param name="policy">The optional visit execution, compensation, context, and diagnostic policy.</param>
    /// <returns>A <see cref="WorkflowTerminalTarget{TState}"/> usable inline or as a shared property.</returns>
    protected static WorkflowTerminalTarget<TState> Finish(
        string key,
        VisitPolicy<TState>? policy = null) =>
        new(key, null, null, null, policy);

    /// <summary>Declares a named terminal that emits a typed application message using a shared contract.</summary>
    /// <typeparam name="TMessage">The outgoing application message type.</typeparam>
    /// <param name="key">The stable portable terminal key.</param>
    /// <param name="contract">The shared message contract.</param>
    /// <param name="emit">The static terminal projection.</param>
    /// <param name="policy">The optional visit execution, compensation, context, and diagnostic policy.</param>
    /// <returns>A <see cref="WorkflowTerminalTarget{TState}"/> usable inline or as a shared property.</returns>
    protected static WorkflowTerminalTarget<TState> Emit<TMessage>(
        string key,
        Routes.MessageContract<TMessage> contract,
        Func<TState, CompletionReceipt, TMessage> emit,
        VisitPolicy<TState>? policy = null)
    {
        ArgumentNullException.ThrowIfNull(contract);
        ArgumentNullException.ThrowIfNull(emit);
        return new(key, contract.Schema, contract.Version, emit, policy);
    }

    /// <summary>Declares a pure state-reducer compensation policy for one completed visit.</summary>
    /// <param name="key">The stable portable compensation key.</param>
    /// <param name="run">The static state reducer.</param>
    /// <param name="inverseAction">The optional ontology inverse action reference.</param>
    /// <returns>A configured <see cref="Routes.Compensation{TState}"/>.</returns>
    protected static Routes.Compensation<TState> Compensate(
        string key,
        Func<TState, CompensationContext, TState> run,
        WorkflowActionReference? inverseAction = null) =>
        new(key, run, inverseAction);

    /// <summary>Declares an asynchronous job-backed compensation policy for one completed visit.</summary>
    /// <typeparam name="TRequest">The compensating job request type.</typeparam>
    /// <typeparam name="TResult">The compensating job result type.</typeparam>
    /// <param name="key">The stable portable compensation key.</param>
    /// <param name="job">The compensating catalog job reference.</param>
    /// <param name="request">The static compensating request projection.</param>
    /// <param name="onSuccess">The optional static compensating result reducer.</param>
    /// <param name="operationKey">The optional static compensating operation-key projection.</param>
    /// <param name="admissionDeadline">The optional static compensating admission-deadline projection.</param>
    /// <param name="retry">The optional compensating job retry policy.</param>
    /// <param name="inverseAction">The optional ontology inverse action reference.</param>
    /// <returns>A configured <see cref="Routes.Compensation{TState}"/>.</returns>
    protected static Routes.Compensation<TState> CompensateJob<TRequest, TResult>(
        string key,
        Routes.Job<TRequest, TResult> job,
        Func<TState, CompensationContext, TRequest> request,
        Func<TState, TResult, TState>? onSuccess = null,
        Func<TState, CompensationContext, OperationKey>? operationKey = null,
        Func<TState, CompensationContext, DateTimeOffset>? admissionDeadline = null,
        RetryPolicy? retry = null,
        WorkflowActionReference? inverseAction = null)
    {
        ArgumentNullException.ThrowIfNull(job);
        Retry.Validate(retry, job.Recovery);
        return Routes.Compensation<TState>.FromJob(
            key,
            job,
            request,
            onSuccess,
            operationKey,
            admissionDeadline,
            retry,
            inverseAction);
    }

    /// <summary>Prefixes the occurrence keys of a reusable linear fragment without changing the original plan.</summary>
    /// <param name="scope">A stable name for this use of the fragment.</param>
    /// <param name="fragment">A plan of steps, delays, child calls or dispatches without redirects.</param>
    /// <returns>A plan whose keys are the scope followed by a colon and the original key.</returns>
    protected static WorkflowPlan<TState> Scope(string scope, WorkflowPlan<TState> fragment)
    {
        PortableIdentity.RequireIdentifier(scope);
        ArgumentNullException.ThrowIfNull(fragment);
        return new(fragment.Items.Select(scope, static (scope, item) => item.InScope(scope)).ToImmutableArray());
    }
}
#endif
