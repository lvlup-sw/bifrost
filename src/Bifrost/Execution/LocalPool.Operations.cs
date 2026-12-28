namespace Bifrost.Execution;

internal sealed partial class LocalPool
{
    private Dictionary<LocalDependency, LinkedList<ParkedOperation>>? parkedOperations;

    // A full queue cannot take back its running work. Reserve at most one extra parking
    // place per execution slot, charged against future admissions until re-entry.
    private int parkingReserve;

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
            var poolFull = this.pending >= limits.Pending;
            var tenantFull = tenant.Pending >= limits.PendingPerTenant;
            if ((poolFull && this.parkingReserve >= limits.Concurrency) ||
                (tenantFull && tenant.ParkingReserve >= perTenantConcurrency))
                throw new InvalidOperationException("The operation parking reserve is exhausted.");
            var wait = new ParkedOperation(this, tenant, key, resource, ready, poolFull, tenantFull);
            this.parkedOperations ??= [];
            if (!this.parkedOperations.TryGetValue(resource, out var queue))
                this.parkedOperations.Add(resource, queue = []);
            node = queue.AddLast(wait);
            --this.active;
            --tenant.Active;
            --key.Active;
            if (poolFull) ++this.parkingReserve;
            else ++this.pending;
            if (tenantFull) ++tenant.ParkingReserve;
            else ++tenant.Pending;
            ++key.Parked;
            ExecutionTelemetry.ChangeActive(-1);
            if (!poolFull) ExecutionTelemetry.ChangePending(1);
            this.UpdateTurn(tenant, key);
            this.SelectWork();
        }

        using var registration = token.UnsafeRegister(static (state, caller) =>
        {
            var parked = (LinkedListNode<ParkedOperation>)state!;
            parked.Value.Owner.CancelOperation(parked, caller);
        }, node);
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
    internal void ResumeOperations(LocalDependency? only = null)
    {
        if (this.aborting || this.parkedOperations is null) return;
        if (this.guarantees is not null)
        {
            if (only is not null && this.parkedOperations.ContainsKey(only)) this.SelectWork();
            return;
        }

        var available = this.stopped ? Math.Max(1, this.concurrencyTarget) : this.concurrencyTarget;
        if (only is not null)
        {
            if (this.parkedOperations.TryGetValue(only, out var queue)) this.Resume(only, queue, available);
            return;
        }

        foreach (var pair in this.parkedOperations)
        {
            if (this.active >= available) break;
            this.Resume(pair.Key, pair.Value, available);
        }
    }

    private void Resume(LocalDependency resource, LinkedList<ParkedOperation> waiters, int available)
    {
        for (var node = waiters.First; node is not null && this.active < available;)
        {
            if (!resource.CanResume) break;
            var next = node.Next;
            var wait = node.Value;
            if (wait.Tenant.Active < perTenantConcurrency &&
                wait.Key.Active < (limits.FairnessKey?.Concurrency ?? perTenantConcurrency) &&
                resource.TryReserveOperation())
            {
                this.RestoreOperation(node);
                wait.Ready.TrySetResult();
            }

            node = next;
        }
    }

    private void RestoreOperation(LinkedListNode<ParkedOperation> node)
    {
        if (this.parkedOperations is not { } parked)
        {
            return;
        }

        var wait = node.Value;
        var queue = parked[wait.Resource];
        queue.Remove(node);
        if (queue.Count == 0) parked.Remove(wait.Resource);
        ++this.active;
        ++wait.Tenant.Active;
        ++wait.Key.Active;
        if (wait.PoolReserve) --this.parkingReserve;
        else --this.pending;
        if (wait.TenantReserve) --wait.Tenant.ParkingReserve;
        else --wait.Tenant.Pending;
        --wait.Key.Parked;
        ExecutionTelemetry.ChangeActive(1);
        if (!wait.PoolReserve) ExecutionTelemetry.ChangePending(-1);
        this.SignalCapacity();
        this.UpdateTurn(wait.Tenant, wait.Key);
    }

    private sealed record ParkedOperation(LocalPool Owner, TenantQueue Tenant, KeyQueue Key, LocalDependency Resource, TaskCompletionSource Ready,
        bool PoolReserve, bool TenantReserve);
}
