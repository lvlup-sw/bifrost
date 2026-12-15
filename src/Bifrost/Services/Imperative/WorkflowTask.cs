// =============================================================================
// <copyright file="WorkflowTask.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;

namespace Bifrost.Services;

/// <summary>
/// Marks an async durable workflow declaration method.
/// This type has no awaiter or runtime scheduling behavior; calling a method that returns it
/// throws before entering the method body.
/// </summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
[AsyncMethodBuilder(typeof(WorkflowTaskMethodBuilder<>))]
[SuppressMessage("Performance", "CA1815:Override equals and operator equals on value types", Justification = "Marker task-like type for compile-time workflow declarations; instances are never constructed.")]
public readonly struct WorkflowTask<TState>;

/// <summary>
/// Compiler-required async method builder for <see cref="WorkflowTask{TState}"/> that prevents
/// accidental direct execution of a durable workflow declaration before its state machine starts.
/// </summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
[SuppressMessage("Performance", "CA1815:Override equals and operator equals on value types", Justification = "Async method builder struct used only by C# compiler lowering.")]
[SuppressMessage("Performance", "CA1822:Mark members as static", Justification = "C# async method builder pattern requires instance members.")]
public readonly struct WorkflowTaskMethodBuilder<TState>
{
    /// <summary>Gets no task because a durable workflow declaration cannot execute directly.</summary>
    public WorkflowTask<TState> Task => throw Forbidden();

    /// <summary>Provides the C# compiler entry point for building the declaration state machine.</summary>
    /// <returns>A default builder instance.</returns>
    [SuppressMessage("Design", "CA1000:Do not declare static members on generic types", Justification = "C# async method builder pattern requires a static Create() factory.")]
    public static WorkflowTaskMethodBuilder<TState> Create() => default;

    /// <summary>Refuses entry before the generated state machine executes any statement in the body.</summary>
    /// <typeparam name="TStateMachine">The compiler-generated state machine type.</typeparam>
    /// <param name="stateMachine">The state machine instance.</param>
    public void Start<TStateMachine>(ref TStateMachine stateMachine)
        where TStateMachine : IAsyncStateMachine => throw Forbidden();

    /// <summary>Rejects state machine boxing.</summary>
    /// <param name="stateMachine">The state machine instance.</param>
    public void SetStateMachine(IAsyncStateMachine stateMachine) => throw Forbidden();

    /// <summary>Rejects state machine faults.</summary>
    /// <param name="exception">The fault exception.</param>
    public void SetException(Exception exception) => throw Forbidden();

    /// <summary>Rejects state machine completion.</summary>
    /// <param name="result">The workflow result.</param>
    public void SetResult(TState result) => throw Forbidden();

    /// <summary>Rejects continuation registration.</summary>
    /// <typeparam name="TAwaiter">The awaiter type.</typeparam>
    /// <typeparam name="TStateMachine">The state machine type.</typeparam>
    /// <param name="awaiter">The awaiter instance.</param>
    /// <param name="stateMachine">The state machine instance.</param>
    public void AwaitOnCompleted<TAwaiter, TStateMachine>(ref TAwaiter awaiter, ref TStateMachine stateMachine)
        where TAwaiter : INotifyCompletion
        where TStateMachine : IAsyncStateMachine => throw Forbidden();

    /// <summary>Rejects unsafe continuation registration.</summary>
    /// <typeparam name="TAwaiter">The awaiter type.</typeparam>
    /// <typeparam name="TStateMachine">The state machine type.</typeparam>
    /// <param name="awaiter">The awaiter instance.</param>
    /// <param name="stateMachine">The state machine instance.</param>
    public void AwaitUnsafeOnCompleted<TAwaiter, TStateMachine>(ref TAwaiter awaiter, ref TStateMachine stateMachine)
        where TAwaiter : ICriticalNotifyCompletion
        where TStateMachine : IAsyncStateMachine => throw Forbidden();

    internal static InvalidOperationException Forbidden() =>
        new("Invoke the compiled workflow through a Bifrost client rather than calling its declaration method directly.");
}
