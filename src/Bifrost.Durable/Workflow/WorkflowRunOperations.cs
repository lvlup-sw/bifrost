using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow;

internal sealed class WorkflowRunOperations<TState>(WorkflowRunId id, WorkflowRunIdentity run, WorkflowRunAccess access,
    DurableCoordinator coordinator, JsonSerializerOptions serializers, IRunObservation? observation, IRunSignals? signals)
    : WorkflowRun<TState>(id)
{
    public override async ValueTask<WorkflowSnapshot<TState>> GetSnapshotAsync(CancellationToken cancellationToken = default) =>
        (await access.ReadAsync(run, cancellationToken)).Snapshot<TState>(serializers);

    public override async ValueTask<WorkflowCompletion<TState>> WaitForCompletionAsync(CancellationToken cancellationToken = default)
    {
        int delay = 25;
        while (true)
        {
            if ((await this.GetSnapshotAsync(cancellationToken)).Completion is { } completion)
            {
                return completion;
            }

            await Task.Delay(delay, cancellationToken);
            delay = Math.Min(1000, delay * 2);
        }
    }

    public override async ValueTask<WorkflowCancellationResult<TState>> RequestCancellationAsync(CancellationToken cancellationToken = default)
    {
        await access.DemandAsync(run, RunOperation.Read, cancellationToken);
        await access.DemandAsync(run, RunOperation.Cancel, cancellationToken);
        var compensate = await access.AllowsAsync(run, RunOperation.Compensate, cancellationToken);
        var position = await coordinator.CancelRunAsync(run, access.Principal.ActorId, compensate, cancellationToken);
        if (position.Snapshot<TState>(serializers).Completion is { } terminal)
        {
            return new WorkflowCancellationResult<TState>.Completed(terminal);
        }

        return position.Status is WorkflowRunStatus.RollingBack && position.Document.Rollback?.FinalOutcome == Services.EdgeKind.Cancelled
            ? new WorkflowCancellationResult<TState>.Pending()
            : new WorkflowCancellationResult<TState>.Refused();
    }

    public override async ValueTask<WorkflowSignalDisposition> SignalAsync<TPayload>(WorkflowSignal<TPayload> signal, TPayload payload,
        string deliveryKey, CancellationToken cancellationToken = default)
    {
        await access.DemandAsync(run, RunOperation.Signal, cancellationToken);
        return await (signals ?? throw new NotSupportedException("Register durable signal delivery."))
            .SendAsync(run, signal, payload, deliveryKey, cancellationToken);
    }

    public override IAsyncEnumerable<WorkflowUpdate> ReadHistoryAsync(WorkflowCursor? after = null, int limit = 100,
        CancellationToken cancellationToken = default) =>
        observation?.ReadAsync(access, run, Id, after, limit, false, cancellationToken) ?? base.ReadHistoryAsync(after, limit, cancellationToken);

    public override IAsyncEnumerable<WorkflowUpdate> WatchAsync(WorkflowCursor? after = null, int pageSize = 100,
        CancellationToken cancellationToken = default) =>
        observation?.ReadAsync(access, run, Id, after, pageSize, true, cancellationToken) ?? base.WatchAsync(after, pageSize, cancellationToken);
}
