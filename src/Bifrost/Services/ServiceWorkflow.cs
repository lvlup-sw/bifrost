// =============================================================================
// <copyright file="ServiceWorkflow.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#if !BIFROST_ANALYZER
using System.Collections;
using System.Collections.Immutable;
using System.Runtime.CompilerServices;

namespace Bifrost.Services;

/// <summary>Non-generic marker identifying a portable service workflow declaration.</summary>
public interface IServiceWorkflow;

/// <summary>Identifies a typed portable service workflow declaration.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public interface IServiceWorkflow<TState> : IServiceWorkflow;

/// <summary>Includes a typed workflow declaration in a service catalog.</summary>
/// <typeparam name="TWorkflow">The workflow declaration type.</typeparam>
[AttributeUsage(AttributeTargets.Class, AllowMultiple = true)]
public sealed class IncludesWorkflowAttribute<TWorkflow> : Attribute
    where TWorkflow : IServiceWorkflow
{
    /// <summary>Gets the workflow declaration type.</summary>
    public Type Workflow => typeof(TWorkflow);
}

/// <summary>Identifies a portable service workflow version and its state schema.</summary>
/// <param name="key">The stable workflow key.</param>
/// <param name="version">The workflow version.</param>
/// <param name="stateSchema">The portable state schema identifier.</param>
[AttributeUsage(AttributeTargets.Class)]
public sealed class ServiceWorkflowAttribute(string key, int version, string stateSchema) : Attribute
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
public sealed record VisitPolicy<TState>(
    RetryPolicy? Retry = null,
    TimeSpan? Timeout = null,
    Routes.Compensation<TState>? Compensation = null,
    string? Context = null,
    string? Diagnostic = null);

/// <summary>Ordered collection-expression plan for a portable <see cref="ServiceWorkflow{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
[CollectionBuilder(typeof(ServicePlanCollection), nameof(ServicePlanCollection.Create))]
public sealed class ServicePlan<TState> : IReadOnlyList<ServiceFlowItem<TState>>
{
    /// <summary>Initializes a new instance of the <see cref="ServicePlan{TState}"/> class.</summary>
    /// <param name="items">The ordered flow items.</param>
    public ServicePlan(ImmutableArray<ServiceFlowItem<TState>> items)
    {
        Items = items.IsDefault ? [] : items;
    }

    /// <summary>Gets the ordered items in this flow plan.</summary>
    public ImmutableArray<ServiceFlowItem<TState>> Items { get; }

    /// <inheritdoc />
    public int Count => Items.Length;

    /// <inheritdoc />
    public ServiceFlowItem<TState> this[int index] => Items[index];

    /// <summary>Returns an enumerator over the ordered flow items.</summary>
    /// <returns>An enumerator over <see cref="Items"/>.</returns>
    public ImmutableArray<ServiceFlowItem<TState>>.Enumerator GetEnumerator() => Items.GetEnumerator();

    /// <inheritdoc />
    IEnumerator<ServiceFlowItem<TState>> IEnumerable<ServiceFlowItem<TState>>.GetEnumerator() =>
        ((IEnumerable<ServiceFlowItem<TState>>)Items).GetEnumerator();

    /// <inheritdoc />
    IEnumerator IEnumerable.GetEnumerator() =>
        ((IEnumerable)Items).GetEnumerator();
}

/// <summary>Collection-expression factories for <see cref="ServicePlan{TState}"/>, <see cref="ServiceFlowBranch{TState}"/>, and <see cref="ServiceFlowArm{TState}"/>.</summary>
public static class ServicePlanCollection
{
    /// <summary>Creates a <see cref="ServicePlan{TState}"/> from a span of flow items.</summary>
    /// <typeparam name="TState">The portable workflow state type.</typeparam>
    /// <param name="items">The ordered flow items.</param>
    /// <returns>A constructed <see cref="ServicePlan{TState}"/>.</returns>
    public static ServicePlan<TState> Create<TState>(ReadOnlySpan<ServiceFlowItem<TState>> items) =>
        new([.. items]);

    /// <summary>Creates a <see cref="ServiceFlowBranch{TState}"/> from a span of flow items.</summary>
    /// <typeparam name="TState">The portable workflow state type.</typeparam>
    /// <param name="items">The ordered branch flow items.</param>
    /// <returns>A constructed <see cref="ServiceFlowBranch{TState}"/>.</returns>
    public static ServiceFlowBranch<TState> CreateBranch<TState>(ReadOnlySpan<ServiceFlowItem<TState>> items) =>
        new([.. items]);

    /// <summary>Creates an unlabeled <see cref="ServiceFlowArm{TState}"/> whose portable label defaults to its entry item key.</summary>
    /// <typeparam name="TState">The portable workflow state type.</typeparam>
    /// <param name="items">The ordered arm flow items.</param>
    /// <returns>A constructed <see cref="ServiceFlowArm{TState}"/>.</returns>
    public static ServiceFlowArm<TState> CreateArm<TState>(ReadOnlySpan<ServiceFlowItem<TState>> items) =>
        new(null, new([.. items]));
}

/// <summary>One declared element in a <see cref="ServicePlan{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public abstract class ServiceFlowItem<TState>
{
    private protected ServiceFlowItem(string key, VisitPolicy<TState>? policy)
    {
        Key = PortableIdentity.RequireIdentifier(key);
        Policy = policy;
    }

    /// <summary>Gets the stable portable key of this item.</summary>
    public string Key { get; }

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
}

/// <summary>A named terminal target created by <see cref="ServiceWorkflow{TState}.Finish"/> or <c>Emit</c>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public sealed class ServiceTerminalTarget<TState> : ServiceFlowItem<TState>
{
    internal ServiceTerminalTarget(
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

/// <summary>A pure state-reducer step item declared in a <see cref="ServiceWorkflow{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public sealed class ServiceStepItem<TState> : ServiceFlowItem<TState>
{
    internal ServiceStepItem(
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

/// <summary>Base descriptor for a typed catalog job dispatch item in a <see cref="ServiceWorkflow{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public abstract class ServiceDispatchItem<TState> : ServiceFlowItem<TState>
{
    private protected ServiceDispatchItem(
        string key,
        string jobKey,
        int jobVersion,
        string inputSchema,
        string resultSchema,
        ServiceOutcomeTarget<TState>? ifFailed,
        ServiceOutcomeTarget<TState>? ifCancelled,
        ServiceOutcomeTarget<TState>? ifSuperseded,
        ServiceOutcomeTarget<TState>? ifReviewRequired,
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
    public ServiceOutcomeTarget<TState>? IfFailed { get; }

    /// <summary>Gets the optional cancelled-outcome redirect target.</summary>
    public ServiceOutcomeTarget<TState>? IfCancelled { get; }

    /// <summary>Gets the optional superseded-outcome redirect target.</summary>
    public ServiceOutcomeTarget<TState>? IfSuperseded { get; }

    /// <summary>Gets the optional review-required redirect target.</summary>
    public ServiceOutcomeTarget<TState>? IfReviewRequired { get; }

    /// <summary>Gets the optional custom success transition label.</summary>
    public string? SuccessLabel { get; }
}

/// <summary>A typed catalog job dispatch item declared in a <see cref="ServiceWorkflow{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
/// <typeparam name="TRequest">The job request type.</typeparam>
/// <typeparam name="TResult">The job result type.</typeparam>
public sealed class ServiceDispatchItem<TState, TRequest, TResult> : ServiceDispatchItem<TState>
{
    internal ServiceDispatchItem(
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
        ServiceOutcomeTarget<TState>? ifFailed,
        ServiceOutcomeTarget<TState>? ifCancelled,
        ServiceOutcomeTarget<TState>? ifSuperseded,
        ServiceOutcomeTarget<TState>? ifReviewRequired,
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

/// <summary>An authorization-gated approval item declared in a <see cref="ServiceWorkflow{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public sealed class ServiceApprovalItem<TState> : ServiceFlowItem<TState>
{
    internal ServiceApprovalItem(
        string key,
        string grant,
        ServiceFlowBranch<TState>? onRejectedOrTimedOut,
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
    public ServiceFlowBranch<TState>? OnRejectedOrTimedOut { get; }

    /// <summary>Gets the optional application-facing approval review metadata.</summary>
    public Routes.ApprovalReview? Review { get; }

    /// <summary>Gets the optional custom approved transition label.</summary>
    public string? ApprovedLabel { get; }

    /// <summary>Gets the optional custom non-approved transition label.</summary>
    public string? RejectedLabel { get; }
}

/// <summary>A structured fork/join item declared in a <see cref="ServiceWorkflow{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public sealed class ServiceParallelItem<TState> : ServiceFlowItem<TState>
{
    internal ServiceParallelItem(
        string key,
        string joinKey,
        ImmutableArray<ServiceFlowArm<TState>> arms,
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
    public ImmutableArray<ServiceFlowArm<TState>> Arms { get; }

    /// <summary>Gets the optional all-terminal merge reducer executed at the join.</summary>
    public Func<TState, ImmutableArray<JoinedWorkflowArm<TState>>, TState>? Merge { get; }

    /// <summary>Gets the optional custom outgoing transition label from the join.</summary>
    public string? JoinNextLabel { get; }

    /// <summary>Gets the optional visit policy applied to the join node.</summary>
    public VisitPolicy<TState>? JoinPolicy { get; }
}

/// <summary>A bounded while-loop item declared in a <see cref="ServiceWorkflow{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public sealed class ServiceRepeatItem<TState> : ServiceFlowItem<TState>
{
    internal ServiceRepeatItem(
        string key,
        int maxIterations,
        Func<TState, bool> condition,
        ServicePlan<TState> body,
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
    public ServicePlan<TState> Body { get; }

    /// <summary>Gets the optional custom iterate transition label.</summary>
    public string? IterateLabel { get; }

    /// <summary>Gets the optional custom exit transition label.</summary>
    public string? ExitLabel { get; }
}

/// <summary>An ordered predicate switch item declared in a <see cref="ServiceWorkflow{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public sealed class ServiceSwitchItem<TState> : ServiceFlowItem<TState>
{
    internal ServiceSwitchItem(
        string key,
        ImmutableArray<ServiceSwitchCase<TState>> cases,
        ServicePlan<TState>? otherwise,
        string? otherwiseLabel,
        VisitPolicy<TState>? policy)
        : base(key, policy)
    {
        Cases = cases.IsDefault ? [] : cases;
        Otherwise = otherwise;
        OtherwiseLabel = otherwiseLabel;
    }

    /// <summary>Gets the ordered conditional cases.</summary>
    public ImmutableArray<ServiceSwitchCase<TState>> Cases { get; }

    /// <summary>Gets the optional fallback flow plan.</summary>
    public ServicePlan<TState>? Otherwise { get; }

    /// <summary>Gets the optional custom fallback transition label.</summary>
    public string? OtherwiseLabel { get; }
}

/// <summary>Base descriptor for a typed child-workflow invocation item in a <see cref="ServiceWorkflow{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public abstract class ServiceCallItem<TState> : ServiceFlowItem<TState>
{
    private protected ServiceCallItem(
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

/// <summary>A typed child-workflow invocation item declared in a <see cref="ServiceWorkflow{TState}"/>.</summary>
/// <typeparam name="TState">The parent portable workflow state type.</typeparam>
/// <typeparam name="TChild">The child portable workflow state type.</typeparam>
/// <typeparam name="TWorkflow">The child workflow declaration type.</typeparam>
public sealed class ServiceCallItem<TState, TChild, TWorkflow> : ServiceCallItem<TState>
    where TWorkflow : IServiceWorkflow<TChild>
{
    internal ServiceCallItem(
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
[CollectionBuilder(typeof(ServicePlanCollection), nameof(ServicePlanCollection.CreateBranch))]
public sealed class ServiceFlowBranch<TState> : IReadOnlyList<ServiceFlowItem<TState>>
{
    /// <summary>Initializes a new instance of the <see cref="ServiceFlowBranch{TState}"/> class.</summary>
    /// <param name="items">The ordered branch items.</param>
    public ServiceFlowBranch(ImmutableArray<ServiceFlowItem<TState>> items)
    {
        Items = items.IsDefault ? [] : items;
    }

    /// <summary>Gets the ordered items in this branch.</summary>
    public ImmutableArray<ServiceFlowItem<TState>> Items { get; }

    /// <inheritdoc />
    public int Count => Items.Length;

    /// <inheritdoc />
    public ServiceFlowItem<TState> this[int index] => Items[index];

    /// <summary>Converts a <see cref="ServiceTerminalTarget{TState}"/> into a single-target branch.</summary>
    /// <param name="terminal">The terminal target.</param>
    public static implicit operator ServiceFlowBranch<TState>(ServiceTerminalTarget<TState> terminal) =>
        new(terminal is null ? [] : [terminal]);

    /// <summary>Returns an enumerator over the branch items.</summary>
    /// <returns>An enumerator over <see cref="Items"/>.</returns>
    public ImmutableArray<ServiceFlowItem<TState>>.Enumerator GetEnumerator() => Items.GetEnumerator();

    /// <inheritdoc />
    IEnumerator<ServiceFlowItem<TState>> IEnumerable<ServiceFlowItem<TState>>.GetEnumerator() =>
        ((IEnumerable<ServiceFlowItem<TState>>)Items).GetEnumerator();

    /// <inheritdoc />
    IEnumerator IEnumerable.GetEnumerator() =>
        ((IEnumerable)Items).GetEnumerator();
}

/// <summary>A parallel execution arm in a <see cref="ServiceWorkflow{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
[CollectionBuilder(typeof(ServicePlanCollection), nameof(ServicePlanCollection.CreateArm))]
public sealed class ServiceFlowArm<TState> : IReadOnlyList<ServiceFlowItem<TState>>
{
    internal ServiceFlowArm(string? label, ServicePlan<TState> flow)
    {
        Label = label is null ? null : PortableIdentity.RequireIdentifier(label);
        Flow = flow ?? throw new ArgumentNullException(nameof(flow));
    }

    /// <summary>Gets the optional explicit portable label for this arm.</summary>
    public string? Label { get; }

    /// <summary>Gets the ordered plan executed by this arm.</summary>
    public ServicePlan<TState> Flow { get; }

    /// <inheritdoc />
    public int Count => Flow.Count;

    /// <inheritdoc />
    public ServiceFlowItem<TState> this[int index] => Flow[index];

    /// <summary>Returns an enumerator over the arm's ordered flow items.</summary>
    /// <returns>An enumerator over <see cref="Flow"/>.</returns>
    public ImmutableArray<ServiceFlowItem<TState>>.Enumerator GetEnumerator() => Flow.GetEnumerator();

    /// <inheritdoc />
    IEnumerator<ServiceFlowItem<TState>> IEnumerable<ServiceFlowItem<TState>>.GetEnumerator() =>
        ((IEnumerable<ServiceFlowItem<TState>>)Flow.Items).GetEnumerator();

    /// <inheritdoc />
    IEnumerator IEnumerable.GetEnumerator() =>
        ((IEnumerable)Flow.Items).GetEnumerator();
}

/// <summary>A labeled conditional case in a <see cref="ServiceWorkflow{TState}"/> switch.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public sealed class ServiceSwitchCase<TState>
{
    internal ServiceSwitchCase(string label, Func<TState, bool> guard, ServicePlan<TState> flow)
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
    public ServicePlan<TState> Flow { get; }
}

/// <summary>Selects a destination and optional custom label for a non-success dispatch outcome.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public sealed class ServiceOutcomeTarget<TState>
{
    private ServiceOutcomeTarget(string? targetKey, ServiceTerminalTarget<TState>? terminal, string? label)
    {
        TargetKey = targetKey is null ? null : PortableIdentity.RequireIdentifier(targetKey);
        Terminal = terminal;
        Label = label is null ? null : PortableIdentity.RequireIdentifier(label);
    }

    /// <summary>Gets the optional destination key.</summary>
    public string? TargetKey { get; }

    /// <summary>Gets the optional terminal target.</summary>
    public ServiceTerminalTarget<TState>? Terminal { get; }

    /// <summary>Gets the optional custom transition label.</summary>
    public string? Label { get; }

    /// <summary>Creates a dispatch outcome destination targeting a named item or completing when <paramref name="targetKey"/> is <see langword="null"/>.</summary>
    /// <param name="targetKey">The target key, or <see langword="null"/> to complete directly.</param>
    /// <param name="label">The optional custom transition label.</param>
    /// <returns>The configured outcome target.</returns>
    public static ServiceOutcomeTarget<TState> To(string? targetKey, string? label = null) =>
        new(targetKey, null, label);

    /// <summary>Creates a dispatch outcome destination targeting a declared terminal.</summary>
    /// <param name="terminal">The terminal target, or <see langword="null"/> to complete directly.</param>
    /// <param name="label">The optional custom transition label.</param>
    /// <returns>The configured outcome target.</returns>
    public static ServiceOutcomeTarget<TState> To(ServiceTerminalTarget<TState>? terminal, string? label = null) =>
        new(terminal?.Key, terminal, label);

    /// <summary>Implicitly wraps a terminal target as a dispatch outcome destination.</summary>
    /// <param name="terminal">The terminal target.</param>
    public static implicit operator ServiceOutcomeTarget<TState>(ServiceTerminalTarget<TState> terminal) =>
        To(terminal);

    /// <summary>Implicitly wraps a target key as a dispatch outcome destination.</summary>
    /// <param name="targetKey">The target key.</param>
    public static implicit operator ServiceOutcomeTarget<TState>(string targetKey) =>
        To(targetKey);
}

/// <summary>Base class for ergonomic C# collection-expression portable service workflows.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public abstract class ServiceWorkflow<TState> : IServiceWorkflow<TState>
{
    /// <summary>Gets the ordered flow plan inspected by the service compiler.</summary>
    public abstract ServicePlan<TState> Flow { get; }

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
    protected static ServiceDispatchItem<TState, TRequest, TResult> Dispatch<TRequest, TResult>(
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
        ServiceOutcomeTarget<TState>? ifFailed = null,
        ServiceOutcomeTarget<TState>? ifCancelled = null,
        ServiceOutcomeTarget<TState>? ifSuperseded = null,
        ServiceOutcomeTarget<TState>? ifReviewRequired = null,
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
    protected static ServiceDispatchItem<TState, TRequest, TResult> Dispatch<TRequest, TResult>(
        string key,
        Routes.Job<TRequest, TResult> job,
        Func<TState, TRequest> request,
        Func<TState, DateTimeOffset> admissionDeadline,
        Func<TState, TResult, TState> onSuccess,
        Func<TState, DispatchFailure, TState>? onFailure = null,
        Func<TState, DispatchCancellation, TState>? onCancelled = null,
        Func<TState, DispatchSupersession, TState>? onSuperseded = null,
        Func<TState, DispatchReviewRequired, TState>? onReviewRequired = null,
        ServiceOutcomeTarget<TState>? ifFailed = null,
        ServiceOutcomeTarget<TState>? ifCancelled = null,
        ServiceOutcomeTarget<TState>? ifSuperseded = null,
        ServiceOutcomeTarget<TState>? ifReviewRequired = null,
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
    protected static ServiceDispatchItem<TState, TRequest, TResult> Dispatch<TRequest, TResult>(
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
        ServiceOutcomeTarget<TState>? ifFailed = null,
        ServiceOutcomeTarget<TState>? ifCancelled = null,
        ServiceOutcomeTarget<TState>? ifSuperseded = null,
        ServiceOutcomeTarget<TState>? ifReviewRequired = null,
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
    protected static ServiceStepItem<TState> Step(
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
    protected static ServiceApprovalItem<TState> Approve(
        string key,
        string grant,
        TimeSpan? timeout = null,
        ServiceFlowBranch<TState>? onRejectedOrTimedOut = null,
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

    /// <summary>Executes ordered arms in parallel and synchronizes them at a named join.</summary>
    /// <param name="key">The stable portable fork key.</param>
    /// <param name="joinKey">The stable portable join key.</param>
    /// <param name="arms">The ordered parallel arms.</param>
    /// <param name="merge">The all-terminal merge reducer executed at the join.</param>
    /// <param name="joinNextLabel">The optional custom label for the join's outgoing transition.</param>
    /// <param name="policy">The optional visit policy applied to the fork node.</param>
    /// <param name="joinPolicy">The optional visit policy applied to the join node.</param>
    /// <returns>The declared parallel flow item.</returns>
    protected static ServiceParallelItem<TState> Parallel(
        string key,
        string joinKey,
        ImmutableArray<ServiceFlowArm<TState>> arms,
        Func<TState, ImmutableArray<JoinedWorkflowArm<TState>>, TState> merge,
        string? joinNextLabel = null,
        VisitPolicy<TState>? policy = null,
        VisitPolicy<TState>? joinPolicy = null) =>
        new(key, joinKey, arms, merge ?? throw new ArgumentNullException(nameof(merge)), joinNextLabel, policy, joinPolicy);

    /// <summary>Declares an explicitly labeled parallel arm.</summary>
    /// <param name="label">The portable arm label.</param>
    /// <param name="flow">The ordered plan executed by the arm.</param>
    /// <returns>The declared parallel arm.</returns>
    protected static ServiceFlowArm<TState> Arm(string label, ServicePlan<TState> flow) =>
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
    protected static ServiceRepeatItem<TState> RepeatWhile(
        string key,
        int maxIterations,
        Func<TState, bool> condition,
        ServicePlan<TState> body,
        string? iterateLabel = null,
        string? exitLabel = null,
        VisitPolicy<TState>? policy = null)
    {
        ArgumentNullException.ThrowIfNull(condition);
        ArgumentNullException.ThrowIfNull(body);
        return new(key, maxIterations, condition, body, iterateLabel, exitLabel, policy);
    }

    /// <summary>Evaluates ordered conditional cases and an optional fallback plan.</summary>
    /// <param name="key">The stable portable switch key.</param>
    /// <param name="cases">The ordered conditional cases.</param>
    /// <param name="otherwise">The optional fallback plan; omitting it falls through to the item following the switch.</param>
    /// <param name="otherwiseLabel">The optional custom label for the fallback transition.</param>
    /// <param name="policy">The optional visit execution, compensation, context, and diagnostic policy.</param>
    /// <returns>The declared switch flow item.</returns>
    protected static ServiceSwitchItem<TState> Switch(
        string key,
        ImmutableArray<ServiceSwitchCase<TState>> cases,
        ServicePlan<TState>? otherwise = null,
        string? otherwiseLabel = null,
        VisitPolicy<TState>? policy = null) =>
        new(key, cases, otherwise, otherwiseLabel, policy);

    /// <summary>Declares one labeled conditional case for <see cref="Switch"/>.</summary>
    /// <param name="label">The portable case label.</param>
    /// <param name="guard">The static guard predicate.</param>
    /// <param name="flow">The flow executed when <paramref name="guard"/> returns <see langword="true"/>.</param>
    /// <returns>The declared switch case.</returns>
    protected static ServiceSwitchCase<TState> When(
        string label,
        Func<TState, bool> guard,
        ServicePlan<TState> flow) =>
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
    protected static ServiceCallItem<TState, TChild, TWorkflow> Call<TChild, TWorkflow>(
        string key,
        Func<TState, TChild> input,
        Func<TState, TChild, TState> onCompleted,
        string? nextLabel = null,
        VisitPolicy<TState>? policy = null)
        where TWorkflow : IServiceWorkflow<TChild>
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(onCompleted);
        return new(key, input, onCompleted, nextLabel, policy);
    }

    /// <summary>Declares a named terminal that completes the workflow without emitting an application message.</summary>
    /// <param name="key">The stable portable terminal key.</param>
    /// <param name="policy">The optional visit execution, compensation, context, and diagnostic policy.</param>
    /// <returns>A <see cref="ServiceTerminalTarget{TState}"/> usable inline or as a shared property.</returns>
    protected static ServiceTerminalTarget<TState> Finish(
        string key,
        VisitPolicy<TState>? policy = null) =>
        new(key, null, null, null, policy);

    /// <summary>Declares a named terminal that emits a typed application message using a shared contract.</summary>
    /// <typeparam name="TMessage">The outgoing application message type.</typeparam>
    /// <param name="key">The stable portable terminal key.</param>
    /// <param name="contract">The shared message contract.</param>
    /// <param name="emit">The static terminal projection.</param>
    /// <param name="policy">The optional visit execution, compensation, context, and diagnostic policy.</param>
    /// <returns>A <see cref="ServiceTerminalTarget{TState}"/> usable inline or as a shared property.</returns>
    protected static ServiceTerminalTarget<TState> Emit<TMessage>(
        string key,
        Routes.MessageContract<TMessage> contract,
        Func<TState, CompletionReceipt, TMessage> emit,
        VisitPolicy<TState>? policy = null)
    {
        ArgumentNullException.ThrowIfNull(contract);
        ArgumentNullException.ThrowIfNull(emit);
        return new(key, contract.Schema, contract.Version, emit, policy);
    }
}
#endif
