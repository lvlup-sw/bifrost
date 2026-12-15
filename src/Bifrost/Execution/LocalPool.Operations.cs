namespace Bifrost.Execution;

internal sealed partial class LocalPool
{
    private LinkedList<ParkedOperation>? parkedOperations;

    // Handler code and all sibling operations have exited. Keep the original ticket, deadline,
    // caller cancellation and launch dependency, but return execution capacity to the scheduler.
    internal async ValueTask ParkOperationAsync(string tenantName, string fairnessKey, LocalDependency resource, CancellationToken token)
    {
        var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        LinkedListNode<ParkedOperation> node;
        using (this.EnterPool())
        {
            token.ThrowIfCancellationRequested();
            var tenant = this.tenants[tenantName];
            var key = tenant.Keys[fairnessKey];
            var wait = new ParkedOperation(tenant, key, resource, ready);
            node = (this.parkedOperations ??= []).AddLast(wait);
            --this.active;
            --tenant.Active;
            --key.Active;
            ++this.pending;
            ++tenant.Pending;
            ++key.Parked;
            ExecutionTelemetry.ChangeActive(-1);
            ExecutionTelemetry.ChangePending(1);
            this.UpdateTurn(tenant, key);
            this.SelectWork();
        }

        using var registration = token.UnsafeRegister(_ => this.CancelOperation(node, token), null);
        await ready.Task;
    }

    // Restore ownership solely to unwind through the usual terminal release path.
    // No user handler can run and no supplier permit has been reserved.
    private void CancelOperation(LinkedListNode<ParkedOperation> node, CancellationToken token)
    {
        using (this.EnterPool())
        {
            if (node.List is null) return;
            this.RestoreOperation(node);
            node.Value.Ready.TrySetCanceled(token);
        }
    }

    // Every participating pool and supplier shares the same gate. Reserve both or neither.
    internal void ResumeOperations()
    {
        if (this.aborting || this.guarantees is not null || this.parkedOperations is null) return;
        var available = this.stopped ? Math.Max(1, this.concurrencyTarget) : this.concurrencyTarget;
        for (var node = this.parkedOperations.First; node is not null && this.active < available;)
        {
            var next = node.Next;
            var wait = node.Value;
            if (wait.Tenant.Active < perTenantConcurrency && wait.Key.Active < (limits.FairnessKey?.Concurrency ?? perTenantConcurrency)
                && wait.Resource.TryReserveOperation())
            {
                this.RestoreOperation(node);
                wait.Ready.TrySetResult();
            }

            node = next;
        }
    }

    private void RestoreOperation(LinkedListNode<ParkedOperation> node)
    {
        var wait = node.Value;
        this.parkedOperations!.Remove(node);
        ++this.active;
        ++wait.Tenant.Active;
        ++wait.Key.Active;
        --this.pending;
        --wait.Tenant.Pending;
        --wait.Key.Parked;
        ExecutionTelemetry.ChangeActive(1);
        ExecutionTelemetry.ChangePending(-1);
        this.SignalCapacity();
        this.UpdateTurn(wait.Tenant, wait.Key);
    }

    private sealed record ParkedOperation(TenantQueue Tenant, KeyQueue Key, LocalDependency Resource, TaskCompletionSource Ready);
}
