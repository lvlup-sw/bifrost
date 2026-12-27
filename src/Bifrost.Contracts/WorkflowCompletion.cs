namespace Bifrost.Contracts;

/// <summary>The recorded terminal result of one workflow generation.</summary>
/// <typeparam name="TState">The workflow's immutable state.</typeparam>
/// <remarks>Pending review, a cancellation request and an interrupted observation leave the result undecided.</remarks>
#if NET11_0_OR_GREATER
public closed record WorkflowCompletion<TState>
#else
public abstract record WorkflowCompletion<TState>
#endif
{
    private WorkflowCompletion(TState state) => this.State = state;

    /// <summary>Gets the last committed state of this generation.</summary>
    public TState State { get; init; }

    /// <summary>The workflow finished successfully, including a handled business decline.</summary>
    public sealed record Succeeded(TState State) : WorkflowCompletion<TState>(State);

    /// <summary>The workflow failed. The optional code identifies a recorded cause such as an unhandled timeout.</summary>
    public sealed record Failed(TState State, string? Code = null) : WorkflowCompletion<TState>(State);

    /// <summary>The workflow recorded cancellation after any required rollback.</summary>
    public sealed record Cancelled(TState State) : WorkflowCompletion<TState>(State);

    /// <summary>A newer generation replaced this generation.</summary>
    public sealed record Superseded(TState State) : WorkflowCompletion<TState>(State);
}
