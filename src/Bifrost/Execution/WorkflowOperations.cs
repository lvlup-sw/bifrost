using Bifrost.Contracts;

namespace Bifrost.Execution;

/// <summary>Starts and reconnects to workflows as the current authenticated caller.</summary>
/// <remarks>Implementations must authorize every operation, including replay and reconnect.
/// Infrastructure failures propagate as exceptions. An ID alone never grants access.</remarks>
public interface IWorkflowRunClient
{
    /// <summary>Admits a delivery or returns the original authorized decision for the same key.</summary>
    ValueTask<WorkflowStartResult<TState>> StartAsync<TState>(WorkflowHandle<TState> workflow, TState initialState,
        string deliveryKey, CancellationToken cancellationToken = default);

    /// <summary>Reopens the exact admitted generation. Returns null for inaccessible, unknown or mismatched runs.</summary>
    ValueTask<WorkflowRun<TState>?> GetRunAsync<TState>(WorkflowHandle<TState> workflow, WorkflowRunId id,
        CancellationToken cancellationToken = default);
}

/// <summary>A workflow admission decision. Acceptance does not imply completion.</summary>
#if NET11_0_OR_GREATER
public closed record WorkflowStartResult<TState>
#else
public abstract record WorkflowStartResult<TState>
#endif
{
    private WorkflowStartResult() { }

    /// <summary>The live handle and unchanged receipt of the original admission, even on replay.</summary>
    public sealed record Accepted(
        [property: System.Text.Json.Serialization.JsonIgnore] WorkflowRun<TState> Run,
        WorkflowStartReceipt Receipt,
        bool Replayed) : WorkflowStartResult<TState>;

    /// <summary>The admission was declined. No run is exposed.</summary>
    public sealed record Rejected(JobStartFailure Reason) : WorkflowStartResult<TState>;
}

/// <summary>The recorded decision on a request to cancel one generation.</summary>
#if NET11_0_OR_GREATER
public closed record WorkflowCancellationResult<TState>
#else
public abstract record WorkflowCancellationResult<TState>
#endif
{
    private WorkflowCancellationResult() { }

    /// <summary>The request was accepted but the workflow has yet to record a terminal outcome.</summary>
    public sealed record Pending : WorkflowCancellationResult<TState>;

    /// <summary>The runtime declined the request and made no change to the run.</summary>
    public sealed record Refused : WorkflowCancellationResult<TState>;

    /// <summary>The workflow has a terminal outcome, possibly because completion won the race.</summary>
    public sealed record Completed(WorkflowCompletion<TState> Completion) : WorkflowCancellationResult<TState>;
}
