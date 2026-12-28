using System.Runtime.CompilerServices;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow;

/// <summary>One demand-driven cursor spans both catch-up and live delivery.</summary>
/// <remarks>
/// Checkpoint only after processing. Reconnecting at an older position provides at-least-once
/// delivery, so consumers deduplicate by run ID and sequence. Each page is detached before the
/// first yield. No connection, timer or producer task is kept alive while the caller processes it.
/// </remarks>
internal sealed class WorkflowRunObservation(WorkflowHistoryReader reader) : IRunObservation
{
    internal Func<TimeSpan, CancellationToken, Task> DelayAsync { get; init; } = Task.Delay;

    public async IAsyncEnumerable<WorkflowUpdate> ReadAsync(WorkflowRunAccess access, WorkflowRunIdentity run,
        WorkflowRunId id, WorkflowCursor? after, int limit, bool watch,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(limit, 256);
        if (after is not null && after.RunId != id)
        {
            throw new ArgumentException("Use a cursor from this workflow run.", nameof(after));
        }

        var sequence = after?.Sequence ?? 0;
        ArgumentOutOfRangeException.ThrowIfNegative(sequence, nameof(after));
        const int initialDelay = 25;
        int delay = initialDelay;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await access.DemandAsync(run, RunOperation.Observe, cancellationToken);
            var page = await reader.ReadUpdatesAsync(run, id, sequence, limit, cancellationToken);
            foreach (var update in page.Updates)
            {
                cancellationToken.ThrowIfCancellationRequested();
                sequence = update.Cursor.Sequence;
                yield return update;
            }

            if (!watch || (page.Terminal && !page.HasMore))
            {
                yield break;
            }

            if (page.Updates.Count == 0)
            {
                await this.DelayAsync(TimeSpan.FromMilliseconds(delay), cancellationToken);
                delay = Math.Min(delay * 2, 1000);
            }
            else
            {
                delay = initialDelay;
            }
        }
    }
}
