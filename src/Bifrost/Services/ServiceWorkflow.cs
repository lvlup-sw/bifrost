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

/// <summary>Identifies a typed portable service workflow declaration.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public interface IServiceWorkflow<TState>;

/// <summary>Includes a typed workflow declaration in a service catalog.</summary>
/// <typeparam name="TWorkflow">The workflow declaration type.</typeparam>
[AttributeUsage(AttributeTargets.Class, AllowMultiple = true)]
public sealed class IncludesWorkflowAttribute<TWorkflow> : Attribute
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

/// <summary>Ordered collection-expression plan for a portable <see cref="ServiceWorkflow{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
[CollectionBuilder(typeof(ServicePlanCollection), nameof(ServicePlanCollection.Create))]
public sealed class ServicePlan<TState> : IReadOnlyList<ServiceFlowItem<TState>>
{
    /// <summary>Initializes a new instance of the <see cref="ServicePlan{TState}"/> class.</summary>
    /// <param name="items">The ordered flow items.</param>
    public ServicePlan(ImmutableArray<ServiceFlowItem<TState>> items)
    {
        this.Items = items.IsDefault ? [] : items;
    }

    /// <summary>Gets the ordered items in this flow plan.</summary>
    public ImmutableArray<ServiceFlowItem<TState>> Items { get; }

    /// <inheritdoc />
    public int Count => this.Items.Length;

    /// <inheritdoc />
    public ServiceFlowItem<TState> this[int index] => this.Items[index];

    /// <summary>Returns an enumerator over the ordered flow items.</summary>
    /// <returns>An enumerator over <see cref="Items"/>.</returns>
    public ImmutableArray<ServiceFlowItem<TState>>.Enumerator GetEnumerator() => this.Items.GetEnumerator();

    /// <inheritdoc />
    IEnumerator<ServiceFlowItem<TState>> IEnumerable<ServiceFlowItem<TState>>.GetEnumerator() =>
        ((IEnumerable<ServiceFlowItem<TState>>)this.Items).GetEnumerator();

    /// <inheritdoc />
    IEnumerator IEnumerable.GetEnumerator() =>
        ((IEnumerable)this.Items).GetEnumerator();
}

/// <summary>Collection-expression factories for <see cref="ServicePlan{TState}"/> and <see cref="ServiceFlowBranch{TState}"/>.</summary>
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
}

/// <summary>One declared element in a <see cref="ServicePlan{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public abstract class ServiceFlowItem<TState>
{
    private protected ServiceFlowItem(
        string key,
        RetryPolicy? retry,
        TimeSpan? timeout,
        Routes.Compensation<TState>? compensation,
        string? context,
        string? diagnostic)
    {
        this.Key = PortableIdentity.RequireIdentifier(key);
        this.Retry = retry;
        this.Timeout = timeout;
        this.Compensation = compensation;
        this.Context = context;
        this.Diagnostic = diagnostic;
    }

    /// <summary>Gets the stable portable key of this item.</summary>
    public string Key { get; }

    /// <summary>Gets the optional visit retry policy.</summary>
    public RetryPolicy? Retry { get; }

    /// <summary>Gets the optional visit timeout.</summary>
    public TimeSpan? Timeout { get; }

    /// <summary>Gets the optional visit compensation reducer.</summary>
    public Routes.Compensation<TState>? Compensation { get; }

    /// <summary>Gets the optional named context policy.</summary>
    public string? Context { get; }

    /// <summary>Gets the optional named diagnostic policy.</summary>
    public string? Diagnostic { get; }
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
        RetryPolicy? retry,
        TimeSpan? timeout,
        Routes.Compensation<TState>? compensation,
        string? context,
        string? diagnostic)
        : base(key, retry, timeout, compensation, context, diagnostic)
    {
        this.MessageSchema = messageSchema;
        this.MessageVersion = messageVersion;
        this.Emit = emit;
    }

    /// <summary>Gets the optional outgoing message schema identifier.</summary>
    public string? MessageSchema { get; }

    /// <summary>Gets the optional outgoing message contract version.</summary>
    public int? MessageVersion { get; }

    /// <summary>Gets the optional terminal emission delegate.</summary>
    public Delegate? Emit { get; }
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
        this.Items = items.IsDefault ? [] : items;
    }

    /// <summary>Gets the ordered items in this branch.</summary>
    public ImmutableArray<ServiceFlowItem<TState>> Items { get; }

    /// <inheritdoc />
    public int Count => this.Items.Length;

    /// <inheritdoc />
    public ServiceFlowItem<TState> this[int index] => this.Items[index];

    /// <summary>Converts a <see cref="ServiceTerminalTarget{TState}"/> into a single-target branch.</summary>
    /// <param name="terminal">The terminal target.</param>
    public static implicit operator ServiceFlowBranch<TState>(ServiceTerminalTarget<TState> terminal) =>
        new(terminal is null ? [] : [terminal]);

    /// <summary>Returns an enumerator over the branch items.</summary>
    /// <returns>An enumerator over <see cref="Items"/>.</returns>
    public ImmutableArray<ServiceFlowItem<TState>>.Enumerator GetEnumerator() => this.Items.GetEnumerator();

    /// <inheritdoc />
    IEnumerator<ServiceFlowItem<TState>> IEnumerable<ServiceFlowItem<TState>>.GetEnumerator() =>
        ((IEnumerable<ServiceFlowItem<TState>>)this.Items).GetEnumerator();

    /// <inheritdoc />
    IEnumerator IEnumerable.GetEnumerator() =>
        ((IEnumerable)this.Items).GetEnumerator();
}

/// <summary>A labeled parallel execution arm in a <see cref="ServiceWorkflow{TState}"/>.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public sealed class ServiceFlowArm<TState>
{
    internal ServiceFlowArm(string? label, ServicePlan<TState> flow)
    {
        this.Label = label is null ? null : PortableIdentity.RequireIdentifier(label);
        this.Flow = flow ?? throw new ArgumentNullException(nameof(flow));
    }

    /// <summary>Gets the optional explicit portable label for this arm.</summary>
    public string? Label { get; }

    /// <summary>Gets the ordered plan executed by this arm.</summary>
    public ServicePlan<TState> Flow { get; }
}

/// <summary>A labeled conditional case in a <see cref="ServiceWorkflow{TState}"/> switch.</summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
public sealed class ServiceSwitchCase<TState>
{
    internal ServiceSwitchCase(string label, Func<TState, bool> guard, ServicePlan<TState> flow)
    {
        this.Label = PortableIdentity.RequireIdentifier(label);
        this.Guard = guard ?? throw new ArgumentNullException(nameof(guard));
        this.Flow = flow ?? throw new ArgumentNullException(nameof(flow));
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
        this.TargetKey = targetKey is null ? null : PortableIdentity.RequireIdentifier(targetKey);
        this.Terminal = terminal;
        this.Label = label is null ? null : PortableIdentity.RequireIdentifier(label);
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

internal sealed class ServiceConfiguredFlowItem<TState> : ServiceFlowItem<TState>
{
    internal ServiceConfiguredFlowItem(
        string key,
        Routes.ApprovalReview? review,
        RetryPolicy? retry,
        TimeSpan? timeout,
        Routes.Compensation<TState>? compensation,
        string? context,
        string? diagnostic)
        : base(key, retry, timeout, compensation, context, diagnostic)
    {
        this.Review = review;
    }

    internal Routes.ApprovalReview? Review { get; }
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
    /// <param name="admissionDeadline">The optional static admission deadline projection.</param>
    /// <param name="onSuccess">The optional static success state reducer.</param>
    /// <param name="onFailure">The optional static failure state reducer.</param>
    /// <param name="onCancelled">The optional static cancellation state reducer.</param>
    /// <param name="onSuperseded">The optional static supersession state reducer.</param>
    /// <param name="onReviewRequired">The optional static reconciliation state reducer.</param>
    /// <param name="ifFailed">The optional destination for a failed dispatch.</param>
    /// <param name="ifCancelled">The optional destination for a cancelled dispatch.</param>
    /// <param name="ifSuperseded">The optional destination for a superseded dispatch.</param>
    /// <param name="ifReviewRequired">The optional approval destination when reconciliation is required.</param>
    /// <param name="successLabel">The optional custom label for the success transition.</param>
    /// <param name="retry">The optional visit retry policy.</param>
    /// <param name="timeout">The optional visit timeout.</param>
    /// <param name="compensation">The optional visit compensation reducer.</param>
    /// <param name="context">The optional named context policy.</param>
    /// <param name="diagnostic">The optional named diagnostic policy.</param>
    /// <returns>The declared dispatch flow item.</returns>
    protected static ServiceFlowItem<TState> Dispatch<TRequest, TResult>(
        string key,
        Routes.Job<TRequest, TResult> job,
        Func<TState, TRequest> request,
        Func<TState, OperationKey>? operationKey = null,
        Func<TState, DateTimeOffset>? admissionDeadline = null,
        Func<TState, TResult, TState>? onSuccess = null,
        Func<TState, DispatchFailure, TState>? onFailure = null,
        Func<TState, DispatchCancellation, TState>? onCancelled = null,
        Func<TState, DispatchSupersession, TState>? onSuperseded = null,
        Func<TState, DispatchReviewRequired, TState>? onReviewRequired = null,
        ServiceOutcomeTarget<TState>? ifFailed = null,
        ServiceOutcomeTarget<TState>? ifCancelled = null,
        ServiceOutcomeTarget<TState>? ifSuperseded = null,
        ServiceOutcomeTarget<TState>? ifReviewRequired = null,
        string? successLabel = null,
        RetryPolicy? retry = null,
        TimeSpan? timeout = null,
        Routes.Compensation<TState>? compensation = null,
        string? context = null,
        string? diagnostic = null)
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(request);
        _ = operationKey;
        _ = admissionDeadline;
        _ = onSuccess;
        _ = onFailure;
        _ = onCancelled;
        _ = onSuperseded;
        _ = onReviewRequired;
        _ = ifFailed;
        _ = ifCancelled;
        _ = ifSuperseded;
        _ = ifReviewRequired;
        _ = successLabel;
        return new ServiceConfiguredFlowItem<TState>(key, null, retry, timeout, compensation, context, diagnostic);
    }

    /// <summary>Dispatches a typed catalog job using a string operation key selector.</summary>
    /// <typeparam name="TRequest">The job request type.</typeparam>
    /// <typeparam name="TResult">The job result type.</typeparam>
    /// <param name="key">The stable portable dispatch key.</param>
    /// <param name="job">The catalog job reference.</param>
    /// <param name="request">The static request projection.</param>
    /// <param name="operationKey">The static string operation key projection.</param>
    /// <param name="admissionDeadline">The optional static admission deadline projection.</param>
    /// <param name="onSuccess">The optional static success state reducer.</param>
    /// <param name="onFailure">The optional static failure state reducer.</param>
    /// <param name="onCancelled">The optional static cancellation state reducer.</param>
    /// <param name="onSuperseded">The optional static supersession state reducer.</param>
    /// <param name="onReviewRequired">The optional static reconciliation state reducer.</param>
    /// <param name="ifFailed">The optional destination for a failed dispatch.</param>
    /// <param name="ifCancelled">The optional destination for a cancelled dispatch.</param>
    /// <param name="ifSuperseded">The optional destination for a superseded dispatch.</param>
    /// <param name="ifReviewRequired">The optional approval destination when reconciliation is required.</param>
    /// <param name="successLabel">The optional custom label for the success transition.</param>
    /// <param name="retry">The optional visit retry policy.</param>
    /// <param name="timeout">The optional visit timeout.</param>
    /// <param name="compensation">The optional visit compensation reducer.</param>
    /// <param name="context">The optional named context policy.</param>
    /// <param name="diagnostic">The optional named diagnostic policy.</param>
    /// <returns>The declared dispatch flow item.</returns>
    protected static ServiceFlowItem<TState> Dispatch<TRequest, TResult>(
        string key,
        Routes.Job<TRequest, TResult> job,
        Func<TState, TRequest> request,
        Func<TState, string> operationKey,
        Func<TState, DateTimeOffset>? admissionDeadline = null,
        Func<TState, TResult, TState>? onSuccess = null,
        Func<TState, DispatchFailure, TState>? onFailure = null,
        Func<TState, DispatchCancellation, TState>? onCancelled = null,
        Func<TState, DispatchSupersession, TState>? onSuperseded = null,
        Func<TState, DispatchReviewRequired, TState>? onReviewRequired = null,
        ServiceOutcomeTarget<TState>? ifFailed = null,
        ServiceOutcomeTarget<TState>? ifCancelled = null,
        ServiceOutcomeTarget<TState>? ifSuperseded = null,
        ServiceOutcomeTarget<TState>? ifReviewRequired = null,
        string? successLabel = null,
        RetryPolicy? retry = null,
        TimeSpan? timeout = null,
        Routes.Compensation<TState>? compensation = null,
        string? context = null,
        string? diagnostic = null)
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(operationKey);
        _ = admissionDeadline;
        _ = onSuccess;
        _ = onFailure;
        _ = onCancelled;
        _ = onSuperseded;
        _ = onReviewRequired;
        _ = ifFailed;
        _ = ifCancelled;
        _ = ifSuperseded;
        _ = ifReviewRequired;
        _ = successLabel;
        return new ServiceConfiguredFlowItem<TState>(key, null, retry, timeout, compensation, context, diagnostic);
    }

    /// <summary>Applies a named static reducer to the workflow state.</summary>
    /// <param name="key">The stable portable step key.</param>
    /// <param name="run">The static state reducer.</param>
    /// <param name="nextLabel">The optional custom label for the outgoing transition.</param>
    /// <param name="retry">The optional visit retry policy.</param>
    /// <param name="timeout">The optional visit timeout.</param>
    /// <param name="compensation">The optional visit compensation reducer.</param>
    /// <param name="context">The optional named context policy.</param>
    /// <param name="diagnostic">The optional named diagnostic policy.</param>
    /// <returns>The declared step flow item.</returns>
    protected static ServiceFlowItem<TState> Step(
        string key,
        Func<TState, TState> run,
        string? nextLabel = null,
        RetryPolicy? retry = null,
        TimeSpan? timeout = null,
        Routes.Compensation<TState>? compensation = null,
        string? context = null,
        string? diagnostic = null)
    {
        ArgumentNullException.ThrowIfNull(run);
        _ = nextLabel;
        return new ServiceConfiguredFlowItem<TState>(key, null, retry, timeout, compensation, context, diagnostic);
    }

    /// <summary>Suspends until an authorized principal with <paramref name="grant"/> decides or the gate expires.</summary>
    /// <param name="key">The stable portable approval key.</param>
    /// <param name="grant">The required authorization grant.</param>
    /// <param name="timeout">The optional approval timeout.</param>
    /// <param name="onRejectedOrTimedOut">The optional shared terminal destination when rejected or timed out.</param>
    /// <param name="onRejected">The optional branch taken when rejected.</param>
    /// <param name="onTimedOut">The optional branch taken when timed out.</param>
    /// <param name="review">The optional application-facing approval review description.</param>
    /// <param name="approvedLabel">The optional custom label for the approved transition.</param>
    /// <param name="rejectedLabel">The optional custom label for the rejected transition.</param>
    /// <param name="retry">The optional visit retry policy.</param>
    /// <param name="compensation">The optional visit compensation reducer.</param>
    /// <param name="context">The optional named context policy.</param>
    /// <param name="diagnostic">The optional named diagnostic policy.</param>
    /// <returns>The declared approval flow item.</returns>
    protected static ServiceFlowItem<TState> Approve(
        string key,
        string grant,
        TimeSpan? timeout = null,
        ServiceTerminalTarget<TState>? onRejectedOrTimedOut = null,
        ServiceFlowBranch<TState>? onRejected = null,
        ServiceFlowBranch<TState>? onTimedOut = null,
        Routes.ApprovalReview? review = null,
        string? approvedLabel = null,
        string? rejectedLabel = null,
        RetryPolicy? retry = null,
        Routes.Compensation<TState>? compensation = null,
        string? context = null,
        string? diagnostic = null)
    {
        PortableIdentity.RequireIdentifier(grant);
        _ = onRejectedOrTimedOut;
        _ = onRejected;
        _ = onTimedOut;
        _ = approvedLabel;
        _ = rejectedLabel;
        return new ServiceConfiguredFlowItem<TState>(key, review, retry, timeout, compensation, context, diagnostic);
    }

    /// <summary>Executes ordered arms in parallel and synchronizes them at a named join.</summary>
    /// <param name="key">The stable portable fork key.</param>
    /// <param name="joinKey">The stable portable join key.</param>
    /// <param name="arms">The ordered parallel arms.</param>
    /// <param name="merge">The optional all-terminal merge reducer executed at the join.</param>
    /// <param name="joinNextLabel">The optional custom label for the join's outgoing transition.</param>
    /// <param name="retry">The optional fork visit retry policy.</param>
    /// <param name="timeout">The optional fork visit timeout.</param>
    /// <param name="compensation">The optional fork visit compensation reducer.</param>
    /// <param name="context">The optional fork context policy.</param>
    /// <param name="diagnostic">The optional fork diagnostic policy.</param>
    /// <param name="joinRetry">The optional join visit retry policy.</param>
    /// <param name="joinTimeout">The optional join visit timeout.</param>
    /// <param name="joinCompensation">The optional join visit compensation reducer.</param>
    /// <param name="joinContext">The optional join context policy.</param>
    /// <param name="joinDiagnostic">The optional join diagnostic policy.</param>
    /// <returns>The declared parallel flow item.</returns>
    protected static ServiceFlowItem<TState> Parallel(
        string key,
        string joinKey,
        ImmutableArray<ServiceFlowArm<TState>> arms,
        Func<TState, ImmutableArray<JoinedWorkflowArm<TState>>, TState>? merge = null,
        string? joinNextLabel = null,
        RetryPolicy? retry = null,
        TimeSpan? timeout = null,
        Routes.Compensation<TState>? compensation = null,
        string? context = null,
        string? diagnostic = null,
        RetryPolicy? joinRetry = null,
        TimeSpan? joinTimeout = null,
        Routes.Compensation<TState>? joinCompensation = null,
        string? joinContext = null,
        string? joinDiagnostic = null)
    {
        PortableIdentity.RequireIdentifier(joinKey);
        _ = arms;
        _ = merge;
        _ = joinNextLabel;
        _ = joinRetry;
        _ = joinTimeout;
        _ = joinCompensation;
        _ = joinContext;
        _ = joinDiagnostic;
        return new ServiceConfiguredFlowItem<TState>(key, null, retry, timeout, compensation, context, diagnostic);
    }

    /// <summary>Declares a labeled parallel arm.</summary>
    /// <param name="label">The portable arm label.</param>
    /// <param name="flow">The ordered plan executed by the arm.</param>
    /// <returns>The declared parallel arm.</returns>
    protected static ServiceFlowArm<TState> Arm(string label, ServicePlan<TState> flow) =>
        new(label, flow);

    /// <summary>Declares a parallel arm whose portable label defaults to its entry item's key.</summary>
    /// <param name="flow">The ordered plan executed by the arm.</param>
    /// <returns>The declared parallel arm.</returns>
    protected static ServiceFlowArm<TState> Arm(ServicePlan<TState> flow) =>
        new(null, flow);

    /// <summary>Repeats <paramref name="body"/> while <paramref name="while"/> holds, up to <paramref name="maxIterations"/>.</summary>
    /// <param name="key">The stable portable loop key.</param>
    /// <param name="maxIterations">The maximum number of iterations.</param>
    /// <param name="while">The static loop guard predicate.</param>
    /// <param name="body">The ordered loop body.</param>
    /// <param name="iterateLabel">The optional custom label for the iterate transition.</param>
    /// <param name="exitLabel">The optional custom label for the exit transition.</param>
    /// <param name="retry">The optional visit retry policy.</param>
    /// <param name="timeout">The optional visit timeout.</param>
    /// <param name="compensation">The optional visit compensation reducer.</param>
    /// <param name="context">The optional named context policy.</param>
    /// <param name="diagnostic">The optional named diagnostic policy.</param>
    /// <returns>The declared loop flow item.</returns>
    protected static ServiceFlowItem<TState> Repeat(
        string key,
        int maxIterations,
        Func<TState, bool> @while,
        ServicePlan<TState> body,
        string? iterateLabel = null,
        string? exitLabel = null,
        RetryPolicy? retry = null,
        TimeSpan? timeout = null,
        Routes.Compensation<TState>? compensation = null,
        string? context = null,
        string? diagnostic = null)
    {
        ArgumentNullException.ThrowIfNull(@while);
        ArgumentNullException.ThrowIfNull(body);
        _ = maxIterations;
        _ = iterateLabel;
        _ = exitLabel;
        return new ServiceConfiguredFlowItem<TState>(key, null, retry, timeout, compensation, context, diagnostic);
    }

    /// <summary>Evaluates ordered conditional cases and an optional fallback plan.</summary>
    /// <param name="key">The stable portable switch key.</param>
    /// <param name="cases">The ordered conditional cases.</param>
    /// <param name="otherwise">The optional fallback plan; omitting it falls through to the item following the switch.</param>
    /// <param name="otherwiseLabel">The optional custom label for the fallback transition.</param>
    /// <param name="retry">The optional visit retry policy.</param>
    /// <param name="timeout">The optional visit timeout.</param>
    /// <param name="compensation">The optional visit compensation reducer.</param>
    /// <param name="context">The optional named context policy.</param>
    /// <param name="diagnostic">The optional named diagnostic policy.</param>
    /// <returns>The declared switch flow item.</returns>
    protected static ServiceFlowItem<TState> Switch(
        string key,
        ImmutableArray<ServiceSwitchCase<TState>> cases,
        ServicePlan<TState>? otherwise = null,
        string? otherwiseLabel = null,
        RetryPolicy? retry = null,
        TimeSpan? timeout = null,
        Routes.Compensation<TState>? compensation = null,
        string? context = null,
        string? diagnostic = null)
    {
        _ = cases;
        _ = otherwise;
        _ = otherwiseLabel;
        return new ServiceConfiguredFlowItem<TState>(key, null, retry, timeout, compensation, context, diagnostic);
    }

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
    /// <param name="retry">The optional visit retry policy.</param>
    /// <param name="timeout">The optional visit timeout.</param>
    /// <param name="compensation">The optional visit compensation reducer.</param>
    /// <param name="context">The optional named context policy.</param>
    /// <param name="diagnostic">The optional named diagnostic policy.</param>
    /// <returns>The declared child workflow call item.</returns>
    protected static ServiceFlowItem<TState> Call<TChild, TWorkflow>(
        string key,
        Func<TState, TChild> input,
        Func<TState, TChild, TState> onCompleted,
        string? nextLabel = null,
        RetryPolicy? retry = null,
        TimeSpan? timeout = null,
        Routes.Compensation<TState>? compensation = null,
        string? context = null,
        string? diagnostic = null)
        where TWorkflow : IServiceWorkflow<TChild>
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(onCompleted);
        _ = nextLabel;
        return new ServiceConfiguredFlowItem<TState>(key, null, retry, timeout, compensation, context, diagnostic);
    }

    /// <summary>Declares a named terminal that completes the workflow without emitting an application message.</summary>
    /// <param name="key">The stable portable terminal key.</param>
    /// <param name="retry">The optional visit retry policy.</param>
    /// <param name="timeout">The optional visit timeout.</param>
    /// <param name="compensation">The optional visit compensation reducer.</param>
    /// <param name="context">The optional named context policy.</param>
    /// <param name="diagnostic">The optional named diagnostic policy.</param>
    /// <returns>A <see cref="ServiceTerminalTarget{TState}"/> usable inline or as a shared property.</returns>
    protected static ServiceTerminalTarget<TState> Finish(
        string key,
        RetryPolicy? retry = null,
        TimeSpan? timeout = null,
        Routes.Compensation<TState>? compensation = null,
        string? context = null,
        string? diagnostic = null) =>
        new(key, null, null, null, retry, timeout, compensation, context, diagnostic);

    /// <summary>Declares a named terminal that emits a typed application message using a shared contract.</summary>
    /// <typeparam name="TMessage">The outgoing application message type.</typeparam>
    /// <param name="key">The stable portable terminal key.</param>
    /// <param name="contract">The shared message contract.</param>
    /// <param name="emit">The static terminal projection.</param>
    /// <param name="retry">The optional visit retry policy.</param>
    /// <param name="timeout">The optional visit timeout.</param>
    /// <param name="compensation">The optional visit compensation reducer.</param>
    /// <param name="context">The optional named context policy.</param>
    /// <param name="diagnostic">The optional named diagnostic policy.</param>
    /// <returns>A <see cref="ServiceTerminalTarget{TState}"/> usable inline or as a shared property.</returns>
    protected static ServiceTerminalTarget<TState> Emit<TMessage>(
        string key,
        Routes.MessageContract<TMessage> contract,
        Func<TState, CompletionReceipt, TMessage> emit,
        RetryPolicy? retry = null,
        TimeSpan? timeout = null,
        Routes.Compensation<TState>? compensation = null,
        string? context = null,
        string? diagnostic = null)
    {
        ArgumentNullException.ThrowIfNull(contract);
        ArgumentNullException.ThrowIfNull(emit);
        return new(key, contract.Schema, contract.Version, emit, retry, timeout, compensation, context, diagnostic);
    }

    /// <summary>Declares a named terminal that emits a typed application message using an explicit wire schema and version.</summary>
    /// <typeparam name="TMessage">The outgoing application message type.</typeparam>
    /// <param name="key">The stable portable terminal key.</param>
    /// <param name="schema">The portable message schema identifier.</param>
    /// <param name="messageVersion">The outgoing message contract version.</param>
    /// <param name="emit">The static terminal projection.</param>
    /// <param name="retry">The optional visit retry policy.</param>
    /// <param name="timeout">The optional visit timeout.</param>
    /// <param name="compensation">The optional visit compensation reducer.</param>
    /// <param name="context">The optional named context policy.</param>
    /// <param name="diagnostic">The optional named diagnostic policy.</param>
    /// <returns>A <see cref="ServiceTerminalTarget{TState}"/> usable inline or as a shared property.</returns>
    protected static ServiceTerminalTarget<TState> Emit<TMessage>(
        string key,
        string schema,
        int messageVersion,
        Func<TState, CompletionReceipt, TMessage> emit,
        RetryPolicy? retry = null,
        TimeSpan? timeout = null,
        Routes.Compensation<TState>? compensation = null,
        string? context = null,
        string? diagnostic = null)
    {
        ArgumentNullException.ThrowIfNull(emit);
        return new(key, schema, messageVersion, emit, retry, timeout, compensation, context, diagnostic);
    }
}
#endif
