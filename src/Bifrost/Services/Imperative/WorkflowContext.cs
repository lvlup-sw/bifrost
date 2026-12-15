// =============================================================================
// <copyright file="WorkflowContext.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using Bifrost.Execution;
using Bifrost.Services.CompilerServices;
using Bifrost.Services.Routes;

namespace Bifrost.Services;

/// <summary>
/// Compile-time intrinsic operations available inside a <see cref="DurableBodyAttribute"/> workflow method.
/// None of these methods schedules CLR work; the Bifrost generator lowers calls into portable workflow transitions.
/// </summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
[SuppressMessage("Performance", "CA1822:Mark members as static", Justification = "WorkflowContext<TState> is the receiver of compile-time workflow intrinsics.")]
public sealed class WorkflowContext<TState>
{
    internal WorkflowContext()
    {
    }

    /// <summary>Declares a durable delay for a fixed duration or state-computed duration.</summary>
    /// <param name="key">The stable portable operation key.</param>
    /// <param name="delay">The positive delay duration.</param>
    /// <param name="nextLabel">Optional custom outgoing transition label.</param>
    /// <param name="policy">Optional visit-level policy.</param>
    /// <returns>Never returns; lowered at compile time.</returns>
    public ValueTask DelayAsync(string key, TimeSpan delay, string? nextLabel = null, VisitPolicy<TState>? policy = null) =>
        throw WorkflowTaskMethodBuilder<TState>.Forbidden();

    /// <summary>Declares a durable delay until a computed timestamp.</summary>
    /// <param name="key">The stable portable operation key.</param>
    /// <param name="until">The deadline timestamp computed from workflow state.</param>
    /// <param name="nextLabel">Optional custom outgoing transition label.</param>
    /// <param name="policy">Optional visit-level policy.</param>
    /// <returns>Never returns; lowered at compile time.</returns>
    public ValueTask DelayUntilAsync(string key, DateTimeOffset until, string? nextLabel = null, VisitPolicy<TState>? policy = null) =>
        throw WorkflowTaskMethodBuilder<TState>.Forbidden();

    /// <summary>Declares a typed catalog job dispatch with an explicit stable operation key.</summary>
    /// <typeparam name="TRequest">The job request payload type.</typeparam>
    /// <typeparam name="TResult">The job result payload type.</typeparam>
    /// <param name="key">The stable portable operation key.</param>
    /// <param name="job">The catalog job descriptor.</param>
    /// <param name="input">The job input projected from workflow state.</param>
    /// <param name="deadline">The admission deadline projected from workflow state.</param>
    /// <param name="onSuccess">Optional reducer updating state when the dispatch succeeds.</param>
    /// <param name="onFailure">Optional reducer invoked when the dispatch fails.</param>
    /// <param name="onCancelled">Optional reducer invoked when the dispatch is cancelled.</param>
    /// <param name="onSuperseded">Optional reducer invoked when the dispatch is superseded.</param>
    /// <param name="onReviewRequired">Optional reducer invoked when the dispatch requires operator review.</param>
    /// <param name="outcomes">Optional grouped non-success reducers.</param>
    /// <param name="operationKey">Optional deterministic operation key projected from workflow state.</param>
    /// <param name="policy">Optional visit-level retry, timeout, or compensation policy.</param>
    /// <returns>Never returns; lowered at compile time.</returns>
    public ValueTask<TResult> DispatchAsync<TRequest, TResult>(
        string key,
        Job<TRequest, TResult> job,
        TRequest input,
        DateTimeOffset deadline,
        Func<TState, TResult, TState>? onSuccess = null,
        Func<TState, DispatchFailure, TState>? onFailure = null,
        Func<TState, DispatchCancellation, TState>? onCancelled = null,
        Func<TState, DispatchSupersession, TState>? onSuperseded = null,
        Func<TState, DispatchReviewRequired, TState>? onReviewRequired = null,
        DispatchOutcomeHandlers<TState>? outcomes = null,
        OperationKey? operationKey = null,
        string? successLabel = null,
        VisitPolicy<TState>? policy = null) =>
        throw WorkflowTaskMethodBuilder<TState>.Forbidden();

    /// <summary>Declares a single-occurrence typed catalog job dispatch whose operation key defaults to the job key.</summary>
    /// <typeparam name="TRequest">The job request payload type.</typeparam>
    /// <typeparam name="TResult">The job result payload type.</typeparam>
    /// <param name="job">The catalog job descriptor.</param>
    /// <param name="input">The job input projected from workflow state.</param>
    /// <param name="deadline">The admission deadline projected from workflow state.</param>
    /// <param name="onSuccess">Optional reducer updating state when the dispatch succeeds.</param>
    /// <param name="onFailure">Optional reducer invoked when the dispatch fails.</param>
    /// <param name="onCancelled">Optional reducer invoked when the dispatch is cancelled.</param>
    /// <param name="onSuperseded">Optional reducer invoked when the dispatch is superseded.</param>
    /// <param name="onReviewRequired">Optional reducer invoked when the dispatch requires operator review.</param>
    /// <param name="outcomes">Optional grouped non-success reducers.</param>
    /// <param name="operationKey">Optional deterministic operation key projected from workflow state.</param>
    /// <param name="successLabel">Optional custom success transition label.</param>
    /// <param name="policy">Optional visit-level retry, timeout, or compensation policy.</param>
    /// <returns>Never returns; lowered at compile time.</returns>
    public ValueTask<TResult> DispatchAsync<TRequest, TResult>(
        Job<TRequest, TResult> job,
        TRequest input,
        DateTimeOffset deadline,
        Func<TState, TResult, TState>? onSuccess = null,
        Func<TState, DispatchFailure, TState>? onFailure = null,
        Func<TState, DispatchCancellation, TState>? onCancelled = null,
        Func<TState, DispatchSupersession, TState>? onSuperseded = null,
        Func<TState, DispatchReviewRequired, TState>? onReviewRequired = null,
        DispatchOutcomeHandlers<TState>? outcomes = null,
        OperationKey? operationKey = null,
        string? successLabel = null,
        VisitPolicy<TState>? policy = null) =>
        throw WorkflowTaskMethodBuilder<TState>.Forbidden();

    /// <summary>Declares a typed catalog job dispatch whose full <see cref="DispatchOutcome{TResult}"/> can be switched on to redirect non-success outcomes.</summary>
    /// <typeparam name="TRequest">The job request payload type.</typeparam>
    /// <typeparam name="TResult">The job result payload type.</typeparam>
    /// <param name="key">The stable portable operation key.</param>
    /// <param name="job">The catalog job descriptor.</param>
    /// <param name="input">The job input projected from workflow state.</param>
    /// <param name="deadline">The admission deadline projected from workflow state.</param>
    /// <param name="operationKey">Optional deterministic operation key projected from workflow state.</param>
    /// <param name="policy">Optional visit-level retry, timeout, or compensation policy.</param>
    /// <returns>Never returns; lowered at compile time.</returns>
    public ValueTask<DispatchOutcome<TResult>> DispatchOutcomeAsync<TRequest, TResult>(
        string key,
        Job<TRequest, TResult> job,
        TRequest input,
        DateTimeOffset deadline,
        OperationKey? operationKey = null,
        VisitPolicy<TState>? policy = null) =>
        throw WorkflowTaskMethodBuilder<TState>.Forbidden();

    /// <summary>Declares a single-occurrence typed catalog job dispatch whose full <see cref="DispatchOutcome{TResult}"/> can be switched on to redirect non-success outcomes.</summary>
    /// <typeparam name="TRequest">The job request payload type.</typeparam>
    /// <typeparam name="TResult">The job result payload type.</typeparam>
    /// <param name="job">The catalog job descriptor.</param>
    /// <param name="input">The job input projected from workflow state.</param>
    /// <param name="deadline">The admission deadline projected from workflow state.</param>
    /// <param name="operationKey">Optional deterministic operation key projected from workflow state.</param>
    /// <param name="policy">Optional visit-level retry, timeout, or compensation policy.</param>
    /// <returns>Never returns; lowered at compile time.</returns>
    public ValueTask<DispatchOutcome<TResult>> DispatchOutcomeAsync<TRequest, TResult>(
        Job<TRequest, TResult> job,
        TRequest input,
        DateTimeOffset deadline,
        OperationKey? operationKey = null,
        VisitPolicy<TState>? policy = null) =>
        throw WorkflowTaskMethodBuilder<TState>.Forbidden();

    /// <summary>Declares a durable wait for a typed workflow signal with an optional timeout.</summary>
    /// <typeparam name="TPayload">The signal payload type.</typeparam>
    /// <param name="key">The stable portable operation key.</param>
    /// <param name="signal">The catalog signal descriptor.</param>
    /// <param name="timeout">Optional wait timeout duration.</param>
    /// <param name="signaledLabel">Optional custom signaled edge label.</param>
    /// <param name="timedOutLabel">Optional custom timed-out edge label.</param>
    /// <param name="policy">Optional visit-level policy.</param>
    /// <returns>Never returns; lowered at compile time.</returns>
    public ValueTask<SignalWaitOutcome<TPayload>> WaitForSignalAsync<TPayload>(
        string key,
        WorkflowSignal<TPayload> signal,
        TimeSpan? timeout = null,
        string? signaledLabel = null,
        string? timedOutLabel = null,
        VisitPolicy<TState>? policy = null) =>
        throw WorkflowTaskMethodBuilder<TState>.Forbidden();

    /// <summary>Declares a durable human approval gate that resolves to approved (<see langword="true"/>) or rejected/timed-out (<see langword="false"/>).</summary>
    /// <param name="key">The stable portable operation key.</param>
    /// <param name="permission">The required approval permission identifier.</param>
    /// <param name="timeout">Optional approval timeout duration.</param>
    /// <param name="review">Optional structured approval review metadata contract.</param>
    /// <param name="approvedLabel">Optional custom approved edge label.</param>
    /// <param name="rejectedLabel">Optional custom rejected edge label.</param>
    /// <param name="policy">Optional visit-level policy.</param>
    /// <returns>Never returns; lowered at compile time.</returns>
    public ValueTask<bool> ApproveAsync(
        string key,
        string permission,
        TimeSpan? timeout = null,
        ApprovalReview? review = null,
        string? approvedLabel = null,
        string? rejectedLabel = null,
        VisitPolicy<TState>? policy = null) =>
        throw WorkflowTaskMethodBuilder<TState>.Forbidden();

    /// <summary>Records a pure durable state transition step.</summary>
    /// <param name="key">The stable portable operation key.</param>
    /// <param name="nextState">The next immutable workflow state.</param>
    /// <param name="nextLabel">Optional custom outgoing transition label.</param>
    /// <param name="policy">Optional visit-level policy.</param>
    /// <returns>Never returns; lowered at compile time.</returns>
    public TState Step(string key, TState nextState, string? nextLabel = null, VisitPolicy<TState>? policy = null) =>
        throw WorkflowTaskMethodBuilder<TState>.Forbidden();

    /// <summary>Assigns a stable operation key to a closed enum switch choice.</summary>
    /// <typeparam name="TRoute">The closed enum route type.</typeparam>
    /// <param name="key">The stable portable branch key.</param>
    /// <param name="choice">The enum route computed from workflow state.</param>
    /// <returns>Never returns; lowered at compile time.</returns>
    public TRoute Route<TRoute>(string key, TRoute choice)
        where TRoute : struct, Enum =>
        throw WorkflowTaskMethodBuilder<TState>.Forbidden();

    /// <summary>Assigns a stable edge label to the enclosing switch arm.</summary>
    /// <param name="label">The stable branch edge label.</param>
    public void Label(string label) =>
        throw WorkflowTaskMethodBuilder<TState>.Forbidden();

    /// <summary>Assigns a stable operation key to a boolean branch condition or the first arm of an N-way predicate switch.</summary>
    /// <param name="key">The stable portable branch key.</param>
    /// <param name="condition">The boolean condition computed from workflow state.</param>
    /// <param name="label">Optional custom edge label for the true arm.</param>
    /// <param name="otherwiseLabel">Optional custom edge label for the final else arm.</param>
    /// <returns>Never returns; lowered at compile time.</returns>
    public bool Decide(string key, bool condition, string? label = null, string? otherwiseLabel = null) =>
        throw WorkflowTaskMethodBuilder<TState>.Forbidden();

    /// <summary>Declares an additional <c>else if</c> predicate arm on an enclosing <see cref="Decide"/> branch node.</summary>
    /// <param name="condition">The boolean condition computed from workflow state.</param>
    /// <param name="label">Optional custom edge label for this arm.</param>
    /// <returns>Never returns; lowered at compile time.</returns>
    public bool When(bool condition, string? label = null) =>
        throw WorkflowTaskMethodBuilder<TState>.Forbidden();

    /// <summary>Inlines a reusable sub-flow fragment with every emitted node key prefixed by <paramref name="scope"/>.</summary>
    /// <param name="scope">The stable portable scope prefix.</param>
    /// <param name="fragment">The reusable sub-flow helper method or async block lambda.</param>
    /// <returns>Never returns; lowered at compile time.</returns>
    public ValueTask<TState> ScopeAsync(
        string scope,
        Func<WorkflowContext<TState>, TState, WorkflowTask<TState>> fragment) =>
        throw WorkflowTaskMethodBuilder<TState>.Forbidden();

    /// <summary>Declares a bounded durable loop whose body repeats while <paramref name="condition"/> holds, up to <paramref name="maxIterations"/> iterations.</summary>
    /// <param name="key">The stable portable loop node key.</param>
    /// <param name="maxIterations">The positive upper bound on loop iterations.</param>
    /// <param name="condition">The loop continuation predicate evaluated over workflow state.</param>
    /// <param name="iterateLabel">Optional custom iterate edge label.</param>
    /// <param name="exitLabel">Optional custom exit edge label.</param>
    /// <param name="policy">Optional visit-level policy.</param>
    /// <returns>Never returns; lowered at compile time.</returns>
    public bool ContinueLoop(
        string key,
        int maxIterations,
        bool condition,
        string? iterateLabel = null,
        string? exitLabel = null,
        VisitPolicy<TState>? policy = null) =>
        throw WorkflowTaskMethodBuilder<TState>.Forbidden();

    /// <summary>Declares a durable child workflow invocation.</summary>
    /// <typeparam name="TChild">The child workflow state type.</typeparam>
    /// <typeparam name="TWorkflow">The child workflow declaration type included in the same service.</typeparam>
    /// <param name="key">The stable portable call node key.</param>
    /// <param name="input">The child initial state projected from parent workflow state.</param>
    /// <param name="onCompleted">The reducer merging the child's final state into the parent state.</param>
    /// <param name="nextLabel">Optional custom outgoing transition label.</param>
    /// <param name="policy">Optional visit-level policy.</param>
    /// <returns>Never returns; lowered at compile time.</returns>
    public ValueTask<TChild> CallAsync<TChild, TWorkflow>(
        string key,
        TChild input,
        Func<TState, TChild, TState> onCompleted,
        string? nextLabel = null,
        VisitPolicy<TState>? policy = null)
        where TWorkflow : IWorkflow<TChild> =>
        throw WorkflowTaskMethodBuilder<TState>.Forbidden();

    /// <summary>Creates a labeled arm for <see cref="ParallelAsync(string, string, Func{TState, ImmutableArray{JoinedWorkflowArm{TState}}, TState}, VisitPolicy{TState}?, VisitPolicy{TState}?, string?, ParallelArm{TState}[])"/>.</summary>
    /// <param name="label">The stable fork edge label.</param>
    /// <param name="body">The arm body.</param>
    /// <returns>A labeled <see cref="ParallelArm{TState}"/>.</returns>
    public ParallelArm<TState> Arm(
        string label,
        Func<WorkflowContext<TState>, TState, WorkflowTask<TState>> body) =>
        new(label, body);

    /// <summary>Declares a parallel fork/join over fixed-arity durable arms.</summary>
    /// <param name="forkKey">The stable portable fork node key.</param>
    /// <param name="joinKey">The stable portable join node key.</param>
    /// <param name="merge">The reducer merging all completed arm states.</param>
    /// <param name="arms">The parallel arm bodies.</param>
    /// <returns>Never returns; lowered at compile time.</returns>
    public ValueTask ParallelAsync(
        string forkKey,
        string joinKey,
        Func<TState, ImmutableArray<JoinedWorkflowArm<TState>>, TState> merge,
        params Func<WorkflowContext<TState>, TState, WorkflowTask<TState>>[] arms) =>
        throw WorkflowTaskMethodBuilder<TState>.Forbidden();

    /// <summary>Declares a parallel fork/join over explicitly labeled durable arms with optional fork and join policies.</summary>
    /// <param name="forkKey">The stable portable fork node key.</param>
    /// <param name="joinKey">The stable portable join node key.</param>
    /// <param name="merge">The reducer merging all completed arm states.</param>
    /// <param name="policy">Optional visit-level policy applied to the fork node.</param>
    /// <param name="joinPolicy">Optional visit-level policy applied to the join node.</param>
    /// <param name="joinNextLabel">Optional custom outgoing transition label from the join node.</param>
    /// <param name="arms">The labeled parallel arms.</param>
    /// <returns>Never returns; lowered at compile time.</returns>
    public ValueTask ParallelAsync(
        string forkKey,
        string joinKey,
        Func<TState, ImmutableArray<JoinedWorkflowArm<TState>>, TState> merge,
        VisitPolicy<TState>? policy = null,
        VisitPolicy<TState>? joinPolicy = null,
        string? joinNextLabel = null,
        params ParallelArm<TState>[] arms) =>
        throw WorkflowTaskMethodBuilder<TState>.Forbidden();

    /// <summary>Marks the unreachable default arm of an exhaustive closed enum switch.</summary>
    /// <returns>Never returns; lowered at compile time.</returns>
    public TState Unreachable() =>
        throw WorkflowTaskMethodBuilder<TState>.Forbidden();

    /// <summary>Declares a named terminal completion state.</summary>
    /// <param name="key">The stable terminal node key.</param>
    /// <param name="state">The final immutable workflow state.</param>
    /// <param name="policy">Optional visit-level policy.</param>
    /// <returns>Never returns; lowered at compile time.</returns>
    public TState Finish(string key, TState state, VisitPolicy<TState>? policy = null) =>
        throw WorkflowTaskMethodBuilder<TState>.Forbidden();

    /// <summary>Declares a named terminal completion state that emits a portable outgoing message.</summary>
    /// <typeparam name="TMessage">The outgoing message type.</typeparam>
    /// <param name="key">The stable terminal node key.</param>
    /// <param name="messageSchema">The portable message schema identifier.</param>
    /// <param name="messageVersion">The positive message schema version.</param>
    /// <param name="message">The outgoing message projected from workflow state.</param>
    /// <param name="state">The final immutable workflow state.</param>
    /// <param name="policy">Optional visit-level policy.</param>
    /// <returns>Never returns; lowered at compile time.</returns>
    public TState Emit<TMessage>(
        string key,
        string messageSchema,
        int messageVersion,
        TMessage message,
        TState state,
        VisitPolicy<TState>? policy = null) =>
        throw WorkflowTaskMethodBuilder<TState>.Forbidden();

    /// <summary>Declares a named terminal completion state that emits a portable outgoing message from state and completion receipt.</summary>
    /// <typeparam name="TMessage">The outgoing message type.</typeparam>
    /// <param name="key">The stable terminal node key.</param>
    /// <param name="contract">The portable outgoing message contract.</param>
    /// <param name="emit">The projection building the outgoing message from workflow state and completion receipt.</param>
    /// <param name="state">The final immutable workflow state.</param>
    /// <param name="policy">Optional visit-level policy.</param>
    /// <returns>Never returns; lowered at compile time.</returns>
    public TState Emit<TMessage>(
        string key,
        MessageContract<TMessage> contract,
        Func<TState, CompletionReceipt, TMessage> emit,
        TState state,
        VisitPolicy<TState>? policy = null) =>
        throw WorkflowTaskMethodBuilder<TState>.Forbidden();
}
