using Bifrost.Contracts;

namespace Bifrost.Execution;

/// <summary>An opaque locator for one workflow generation. Persist the ID without credentials for reconnect.</summary>
public sealed record WorkflowRunId(string Value);

/// <summary>A live connection to one authorized workflow generation.</summary>
/// <remarks>
/// Persist only <see cref="Id"/> and reconnect through <see cref="IWorkflowRunClient"/>.
/// Every operation must recheck access. Unsupported operations throw <see cref="NotSupportedException"/>.
/// Cancellation tokens interrupt the caller's operation without requesting cancellation of the workflow.
/// </remarks>
public abstract class WorkflowRun<TState>
{
    /// <summary>Creates a connection pinned to the specified run.</summary>
    protected WorkflowRun(WorkflowRunId id)
    {
        ArgumentNullException.ThrowIfNull(id);
        ArgumentException.ThrowIfNullOrWhiteSpace(id.Value, nameof(id));
        this.Id = id;
    }

    /// <summary>Gets the locator needed to reconnect after a restart.</summary>
    [System.Text.Json.Serialization.JsonIgnore]
    public WorkflowRunId Id { get; }

    /// <summary>Delivers a typed payload with an explicit idempotency key for this generation.</summary>
    public virtual ValueTask<WorkflowSignalDisposition> SignalAsync<TPayload>(WorkflowSignal<TPayload> signal, TPayload payload,
        string deliveryKey, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("This runtime does not support typed signal delivery.");

    /// <summary>Reads state and any terminal outcome from one committed snapshot.</summary>
    public virtual ValueTask<WorkflowSnapshot<TState>> GetSnapshotAsync(CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("This runtime does not provide snapshots.");

    /// <summary>Waits for a recorded terminal outcome. Cancelling this wait stops only this observer.</summary>
    public virtual ValueTask<WorkflowCompletion<TState>> WaitForCompletionAsync(CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("This runtime does not support waiting for completion.");

    /// <summary>Requests cancellation of the workflow itself and reports the recorded decision.</summary>
    public virtual ValueTask<WorkflowCancellationResult<TState>> RequestCancellationAsync(CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("This runtime does not support whole-run cancellation.");

    /// <summary>Reads at most <paramref name="limit"/> committed updates (1–256) in sequence order after an exclusive cursor.</summary>
    /// <remarks>Omit the cursor to start at the beginning. A cursor for another run is invalid.</remarks>
    /// <exception cref="WorkflowHistoryGapException">The requested history is no longer contiguous.</exception>
    public virtual IAsyncEnumerable<WorkflowUpdate> ReadHistoryAsync(WorkflowCursor? after = null, int limit = 100,
        CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("This runtime does not provide workflow history.");

    /// <summary>Reads committed updates after an exclusive cursor and follows new commits through completion.</summary>
    /// <remarks>Each page holds at most <paramref name="pageSize"/> updates (1–256). Advance the saved cursor only
    /// after processing an update. Resuming from an earlier cursor can replay previously delivered updates.
    /// Disposing the enumerator or cancelling the token stops this observer.</remarks>
    /// <exception cref="WorkflowHistoryGapException">The requested history is no longer contiguous.</exception>
    public virtual IAsyncEnumerable<WorkflowUpdate> WatchAsync(WorkflowCursor? after = null, int pageSize = 100,
        CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("This runtime does not support live workflow observation.");
}
