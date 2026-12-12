using System.Runtime.CompilerServices;

namespace Bifrost.Experimental;

/// <summary>Marks an async declaration. It has no awaiter or scheduling behavior.</summary>
[AsyncMethodBuilder(typeof(DeclarationBuilder<>))]
public readonly struct WorkflowTask<TState>;

/// <summary>Stops a direct method call before the generated state machine starts.</summary>
public readonly struct DeclarationBuilder<TState>
{
    /// <summary>Gets no task because a declaration cannot run.</summary>
    public WorkflowTask<TState> Task => throw Forbidden();

    /// <summary>Provides the compiler's entry point.</summary>
    public static DeclarationBuilder<TState> Create() => default;

    /// <summary>Refuses entry even for synchronous statements before the first await.</summary>
    public void Start<TMachine>(ref TMachine machine)
        where TMachine : IAsyncStateMachine => throw Forbidden();

    /// <summary>Rejects generated state machines.</summary>
    public void SetStateMachine(IAsyncStateMachine machine) => throw Forbidden();

    /// <summary>Rejects state machine faults.</summary>
    public void SetException(Exception exception) => throw Forbidden();

    /// <summary>Rejects state machine completion.</summary>
    public void SetResult(TState result) => throw Forbidden();

    /// <summary>Rejects continuation registration.</summary>
    public void AwaitOnCompleted<TAwaiter, TMachine>(ref TAwaiter awaiter, ref TMachine machine)
        where TAwaiter : INotifyCompletion
        where TMachine : IAsyncStateMachine => throw Forbidden();

    /// <summary>Rejects continuation registration.</summary>
    public void AwaitUnsafeOnCompleted<TAwaiter, TMachine>(ref TAwaiter awaiter, ref TMachine machine)
        where TAwaiter : ICriticalNotifyCompletion
        where TMachine : IAsyncStateMachine => throw Forbidden();

    internal static InvalidOperationException Forbidden() => new("Invoke the compiled workflow through a Bifrost client.");
}
