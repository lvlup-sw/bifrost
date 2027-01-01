// -----------------------------------------------------------------------
// <copyright file="WorkflowCodeGateway.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Immutable;
using System.Text.Json;
using Bifrost.Execution.Portable;
using Bifrost.Services;

namespace Bifrost.Execution.Continuation;

/// <summary>
/// Captures a non-cancellation exception raised while executing workflow code through <see cref="WorkflowCodeGateway"/>
/// so durable hosts can commit the run to <c>ReviewRequired</c> with evidence instead of letting the fault escape (DR-5, U-12).
/// </summary>
/// <param name="Exception">The exception raised by workflow code.</param>
/// <param name="Operation">The workflow evaluation operation that failed (for example, <c>reducer</c> or <c>dispatch-request</c>).</param>
/// <param name="BindingName">The optional binding name associated with the call.</param>
internal sealed record WorkflowCodeFailure(Exception Exception, string Operation, string? BindingName = null)
{
    /// <summary>Gets the sanitized reason string for diagnostics and review evidence.</summary>
    internal string Reason => "DecisionFailed: " + this.Exception.GetType().Name + ": " + this.Exception.Message;

    /// <summary>Rethrows the captured exception preserving its original stack trace.</summary>
    [System.Diagnostics.CodeAnalysis.DoesNotReturn]
    internal void Throw() => System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(this.Exception).Throw();
}

/// <summary>
/// Closed outcome of invoking workflow code through <see cref="WorkflowCodeGateway"/> (U-19).
/// Every caller must handle both the value and the program failure via <see cref="Match{TResult}"/> or
/// <see cref="Match{TState, TResult}"/>.
/// </summary>
/// <typeparam name="T">The value type returned when workflow code succeeds.</typeparam>
[Bifrost.Conventions.ClosedOutcome]
internal readonly struct WorkflowCodeOutcome<T>
{
    private readonly T value;
    private readonly WorkflowCodeFailure? failure;

    private WorkflowCodeOutcome(T value, WorkflowCodeFailure? failure)
    {
        this.value = value;
        this.failure = failure;
    }

    /// <summary>Creates a successful workflow-code outcome.</summary>
    /// <param name="value">The value produced by workflow code.</param>
    /// <returns>The closed outcome.</returns>
    internal static WorkflowCodeOutcome<T> Succeeded(T value) => new(value, null);

    /// <summary>
    /// Creates a failed workflow-code outcome carrying its failure evidence. The default value slot is never read
    /// because <see cref="Match{TResult}"/> and <see cref="Match{TState, TResult}"/> dispatch on a non-null failure.
    /// </summary>
    /// <param name="failure">The captured program failure.</param>
    /// <returns>The closed outcome.</returns>
    internal static WorkflowCodeOutcome<T> Failed(WorkflowCodeFailure failure)
    {
        ArgumentNullException.ThrowIfNull(failure);
        return new(default!, failure);
    }

    /// <summary>Handles both cases of the closed outcome.</summary>
    /// <typeparam name="TResult">The result type.</typeparam>
    /// <param name="onValue">Invoked when workflow code succeeded.</param>
    /// <param name="onFailure">Invoked when workflow code failed.</param>
    /// <returns>The matched result.</returns>
    internal TResult Match<TResult>(Func<T, TResult> onValue, Func<WorkflowCodeFailure, TResult> onFailure)
    {
        ArgumentNullException.ThrowIfNull(onValue);
        ArgumentNullException.ThrowIfNull(onFailure);
        return this.failure is null ? onValue(this.value) : onFailure(this.failure);
    }

    /// <summary>Handles both cases of the closed outcome while passing explicit state without capturing closures (U-21).</summary>
    /// <typeparam name="TState">The caller state passed into both handlers.</typeparam>
    /// <typeparam name="TResult">The result type.</typeparam>
    /// <param name="state">The caller state.</param>
    /// <param name="onValue">Invoked when workflow code succeeded.</param>
    /// <param name="onFailure">Invoked when workflow code failed.</param>
    /// <returns>The matched result.</returns>
    internal TResult Match<TState, TResult>(
        TState state,
        Func<TState, T, TResult> onValue,
        Func<TState, WorkflowCodeFailure, TResult> onFailure)
    {
        ArgumentNullException.ThrowIfNull(onValue);
        ArgumentNullException.ThrowIfNull(onFailure);
        return this.failure is null ? onValue(state, this.value) : onFailure(state, this.failure);
    }
}

/// <summary>
/// Canonical gateway for executing workflow bindings and portable workflow expressions (U-12, BFI027).
/// Every non-cancellation exception is returned as a closed <see cref="WorkflowCodeOutcome{T}"/> instead of escaping;
/// <see cref="OperationCanceledException"/> always propagates.
/// </summary>
internal static class WorkflowCodeGateway
{
    /// <summary>Invokes a workflow binding through the canonical gateway.</summary>
    /// <param name="bindings">The continuation bindings.</param>
    /// <param name="binding">The binding reference.</param>
    /// <param name="arguments">The arguments passed to the binding.</param>
    /// <param name="operation">The logical workflow operation name.</param>
    /// <returns>The closed outcome of the invocation.</returns>
    internal static WorkflowCodeOutcome<JsonElement> Invoke(
        IContinuationBindings bindings,
        BindingReference binding,
        ReadOnlySpan<JsonElement> arguments,
        string operation)
    {
        ArgumentNullException.ThrowIfNull(bindings);
        ArgumentNullException.ThrowIfNull(binding);
        try
        {
            return WorkflowCodeOutcome<JsonElement>.Succeeded(bindings.Invoke(binding, arguments));
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return WorkflowCodeOutcome<JsonElement>.Failed(new WorkflowCodeFailure(error, operation, binding.Id));
        }
    }

    /// <summary>Invokes a workflow binding and clones the returned <see cref="JsonElement"/> away from its document.</summary>
    /// <param name="bindings">The continuation bindings.</param>
    /// <param name="binding">The binding reference.</param>
    /// <param name="arguments">The arguments passed to the binding.</param>
    /// <param name="operation">The logical workflow operation name.</param>
    /// <returns>The closed outcome holding the cloned element.</returns>
    internal static WorkflowCodeOutcome<JsonElement> InvokeCloned(
        IContinuationBindings bindings,
        BindingReference binding,
        ReadOnlySpan<JsonElement> arguments,
        string operation)
    {
        ArgumentNullException.ThrowIfNull(bindings);
        ArgumentNullException.ThrowIfNull(binding);
        try
        {
            return WorkflowCodeOutcome<JsonElement>.Succeeded(bindings.Invoke(binding, arguments).Clone());
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return WorkflowCodeOutcome<JsonElement>.Failed(new WorkflowCodeFailure(error, operation, binding.Id));
        }
    }

    /// <summary>Invokes a pure state step binding through the canonical gateway, preserving live typed state.</summary>
    internal static WorkflowCodeOutcome<WorkflowStateValue> InvokeStateStep(
        IContinuationBindings bindings,
        BindingReference binding,
        in WorkflowStateValue state,
        string operation)
    {
        ArgumentNullException.ThrowIfNull(bindings);
        ArgumentNullException.ThrowIfNull(binding);
        try
        {
            return WorkflowCodeOutcome<WorkflowStateValue>.Succeeded(bindings.InvokeStateStep(binding, in state));
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return WorkflowCodeOutcome<WorkflowStateValue>.Failed(new WorkflowCodeFailure(error, operation, binding.Id));
        }
    }

    /// <summary>Evaluates a branch or loop guard binding directly as a <see cref="bool"/> through the canonical gateway.</summary>
    internal static WorkflowCodeOutcome<bool> InvokeGuard(
        IContinuationBindings bindings,
        BindingReference binding,
        in WorkflowStateValue state,
        string operation)
    {
        ArgumentNullException.ThrowIfNull(bindings);
        ArgumentNullException.ThrowIfNull(binding);
        try
        {
            return WorkflowCodeOutcome<bool>.Succeeded(bindings.InvokeGuard(binding, in state));
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return WorkflowCodeOutcome<bool>.Failed(new WorkflowCodeFailure(error, operation, binding.Id));
        }
    }

    /// <summary>Evaluates an instant binding directly as a UTC <see cref="DateTimeOffset"/> through the canonical gateway.</summary>
    internal static WorkflowCodeOutcome<DateTimeOffset> InvokeInstant(
        IContinuationBindings bindings,
        BindingReference binding,
        in WorkflowStateValue state,
        string operation)
    {
        ArgumentNullException.ThrowIfNull(bindings);
        ArgumentNullException.ThrowIfNull(binding);
        try
        {
            return WorkflowCodeOutcome<DateTimeOffset>.Succeeded(bindings.InvokeInstant(binding, in state).ToUniversalTime());
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return WorkflowCodeOutcome<DateTimeOffset>.Failed(new WorkflowCodeFailure(error, operation, binding.Id));
        }
    }

    /// <summary>Evaluates an operation-key binding directly as a validated <see cref="OperationKey"/> through the canonical gateway.</summary>
    internal static WorkflowCodeOutcome<OperationKey> InvokeOperationKey(
        IContinuationBindings bindings,
        BindingReference binding,
        in WorkflowStateValue state,
        string operation)
    {
        ArgumentNullException.ThrowIfNull(bindings);
        ArgumentNullException.ThrowIfNull(binding);
        try
        {
            return WorkflowCodeOutcome<OperationKey>.Succeeded(bindings.InvokeOperationKey(binding, in state));
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return WorkflowCodeOutcome<OperationKey>.Failed(new WorkflowCodeFailure(error, operation, binding.Id));
        }
    }

    /// <summary>Evaluates a join merge binding directly over completed arm outcomes through the canonical gateway.</summary>
    internal static WorkflowCodeOutcome<JsonElement> TryInvokeJoin(
        IContinuationBindings bindings,
        BindingReference binding,
        in WorkflowStateValue seed,
        ReadOnlySpan<JoinArmOutcome> arms,
        string operation)
    {
        ArgumentNullException.ThrowIfNull(bindings);
        ArgumentNullException.ThrowIfNull(binding);
        try
        {
            var merged = bindings.InvokeJoin(binding, in seed, arms);
            var materialized = merged.HasJson ? merged.Json : bindings.MaterializeState(in merged);
            return WorkflowCodeOutcome<JsonElement>.Succeeded(materialized);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return WorkflowCodeOutcome<JsonElement>.Failed(new WorkflowCodeFailure(error, operation, binding.Id));
        }
    }

    /// <summary>Materializes a live typed <see cref="WorkflowStateValue"/> to detached JSON through the canonical gateway.</summary>
    internal static WorkflowCodeOutcome<JsonElement> MaterializeState(
        IContinuationBindings bindings,
        in WorkflowStateValue state,
        string operation)
    {
        ArgumentNullException.ThrowIfNull(bindings);
        if (state.HasJson)
        {
            return WorkflowCodeOutcome<JsonElement>.Succeeded(state.Json);
        }

        try
        {
            return WorkflowCodeOutcome<JsonElement>.Succeeded(bindings.MaterializeState(in state));
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return WorkflowCodeOutcome<JsonElement>.Failed(new WorkflowCodeFailure(error, operation));
        }
    }

    /// <summary>Evaluates a format-4 portable guard expression in a frame through the canonical gateway.</summary>
    /// <param name="frame">The active portable frame.</param>
    /// <param name="program">The compiled guard program.</param>
    /// <param name="bindingName">The optional binding name.</param>
    /// <returns>The closed boolean outcome.</returns>
    internal static WorkflowCodeOutcome<bool> TestPortableGuard(
        PortableFrame frame,
        PortableProgram program,
        string? bindingName)
    {
        ArgumentNullException.ThrowIfNull(frame);
        ArgumentNullException.ThrowIfNull(program);
        try
        {
            return WorkflowCodeOutcome<bool>.Succeeded(frame.Test(program));
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return WorkflowCodeOutcome<bool>.Failed(new WorkflowCodeFailure(error, "guard", bindingName));
        }
    }

    /// <summary>Applies a format-4 portable step program in a frame through the canonical gateway.</summary>
    /// <param name="frame">The active portable frame.</param>
    /// <param name="program">The compiled step program.</param>
    /// <param name="bindingName">The optional binding name.</param>
    /// <returns>The closed outcome.</returns>
    internal static WorkflowCodeOutcome<bool> ApplyPortableStep(
        PortableFrame frame,
        PortableProgram program,
        string? bindingName)
    {
        ArgumentNullException.ThrowIfNull(frame);
        ArgumentNullException.ThrowIfNull(program);
        try
        {
            frame.Apply(program);
            return WorkflowCodeOutcome<bool>.Succeeded(true);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return WorkflowCodeOutcome<bool>.Failed(new WorkflowCodeFailure(error, "step", bindingName));
        }
    }

    /// <summary>Evaluates a format-4 portable sleep duration expression through the canonical gateway.</summary>
    /// <param name="functions">The portable functions instance.</param>
    /// <param name="expression">The duration binding reference.</param>
    /// <param name="state">The workflow state.</param>
    /// <returns>The closed duration outcome.</returns>
    internal static WorkflowCodeOutcome<TimeSpan> EvaluatePortableDuration(
        PortableFunctions functions,
        BindingReference expression,
        JsonElement state)
    {
        ArgumentNullException.ThrowIfNull(functions);
        ArgumentNullException.ThrowIfNull(expression);
        try
        {
            return WorkflowCodeOutcome<TimeSpan>.Succeeded(functions.Duration(expression, state));
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return WorkflowCodeOutcome<TimeSpan>.Failed(new WorkflowCodeFailure(error, "sleep-duration", expression.Id));
        }
    }

    internal static WorkflowCodeOutcome<DateTimeOffset> EvaluatePortableInstant(
        PortableFunctions functions,
        BindingReference expression,
        JsonElement state,
        DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(functions);
        ArgumentNullException.ThrowIfNull(expression);
        try
        {
            return WorkflowCodeOutcome<DateTimeOffset>.Succeeded(functions.Instant(expression, state, now));
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return WorkflowCodeOutcome<DateTimeOffset>.Failed(new WorkflowCodeFailure(error, "sleep-until", expression.Id));
        }
    }

    /// <summary>Runs a workflow-code evaluation delegate through the canonical gateway, propagating cancellation.</summary>
    /// <typeparam name="TState">The explicit state passed to the delegate.</typeparam>
    /// <typeparam name="TResult">The result type.</typeparam>
    /// <param name="state">The explicit state.</param>
    /// <param name="action">The evaluation delegate.</param>
    /// <param name="operation">The logical workflow operation name.</param>
    /// <param name="bindingName">The optional binding name.</param>
    /// <returns>The closed outcome.</returns>
    internal static WorkflowCodeOutcome<TResult> Run<TState, TResult>(
        TState state,
        Func<TState, TResult> action,
        string operation,
        string? bindingName = null)
    {
        ArgumentNullException.ThrowIfNull(action);
        try
        {
            return WorkflowCodeOutcome<TResult>.Succeeded(action(state));
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return WorkflowCodeOutcome<TResult>.Failed(new WorkflowCodeFailure(error, operation, bindingName));
        }
    }
}
