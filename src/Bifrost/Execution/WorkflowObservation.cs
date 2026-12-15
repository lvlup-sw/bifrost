using Bifrost.Contracts;

namespace Bifrost.Execution;

/// <summary>Immutable state and outcome from the same committed generation. Completion stays null during review.</summary>
public sealed record WorkflowSnapshot<TState>(TState State, WorkflowCompletion<TState>? Completion);

/// <summary>The last processed sequence in a single run. Resume strictly after this position.</summary>
public sealed record WorkflowCursor(WorkflowRunId RunId, long Sequence);

/// <summary>An authorized progress projection, without stored payloads or diagnostic details.</summary>
public sealed record WorkflowUpdate(WorkflowCursor Cursor, string Kind, string Node, DateTimeOffset OccurredAt);

/// <summary>Observation cannot continue without skipping committed history.</summary>
public sealed class WorkflowHistoryGapException : InvalidOperationException
{
    /// <summary>Reports a gap in committed history.</summary>
    public WorkflowHistoryGapException() : base("The requested workflow history is no longer contiguous.") { }

    /// <summary>Reports the reason history cannot be resumed.</summary>
    public WorkflowHistoryGapException(string? message) : base(message) { }

    /// <summary>Reports a gap and its underlying cause.</summary>
    public WorkflowHistoryGapException(string? message, Exception? innerException) : base(message, innerException) { }
}
