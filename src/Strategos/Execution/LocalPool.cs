namespace Strategos.Execution;

internal sealed class LocalPool(int perTenantConcurrency, LocalPoolLimits limits, TimeProvider clock)
{
    private readonly Lock gate = new();
    private readonly Dictionary<string, TenantQueue> tenants = new(StringComparer.Ordinal);
    private readonly LinkedList<TenantQueue> turns = new();
    private readonly TaskCompletionSource drained = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly long clockOrigin = clock.GetTimestamp();

    private long admissionSequence;
    private int pending;
    private int active;
    private bool stopped;

    internal LocalAdmission<TResult> Admit<TRequest, TResult>(LocalDispatchRequest<TRequest> request,
        Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler, CancellationToken cancellationToken)
    {
        lock (this.gate)
        {
            if (this.stopped)
            {
                return new(LocalAdmissionOutcome.Stopped);
            }

            if (cancellationToken.IsCancellationRequested)
            {
                return new(LocalAdmissionOutcome.Cancelled);
            }

            if (clock.GetUtcNow() >= request.Deadline)
            {
                return new(LocalAdmissionOutcome.DeadlineElapsed);
            }

            if (this.pending >= limits.Pending)
            {
                return new(LocalAdmissionOutcome.PoolFull);
            }

            if (!this.tenants.TryGetValue(request.Tenant, out var tenant))
            {
                tenant = new(request.Tenant);
                this.tenants.Add(request.Tenant, tenant);
            }
            else if (tenant.Pending.Count >= limits.PendingPerTenant)
            {
                return new(LocalAdmissionOutcome.TenantFull);
            }

            var elapsed = ((Int128)clock.GetTimestamp() - this.clockOrigin) * 1_000_000 / clock.TimestampFrequency;
            long admittedAt = (long)Int128.Clamp(elapsed, long.MinValue, long.MaxValue);
            var rank = DispatchRank.Create(admittedAt, checked(++this.admissionSequence), request.Class, limits.InteractiveBoost);
            var attempt = new TypedAttempt<TRequest, TResult>(rank, request, handler, cancellationToken);
            tenant.Pending.Add(attempt);
            ++this.pending;
            this.UpdateTurn(tenant);
            attempt.Watch(() => this.CancelQueued(tenant, attempt), cancellationToken);
            this.SelectWork();
            return new(LocalAdmissionOutcome.Accepted, attempt.Ticket);
        }
    }

    internal ValueTask Stop()
    {
        lock (this.gate)
        {
            this.stopped = true;
            this.SignalDrained();
            return new(this.drained.Task);
        }
    }

    private void CancelQueued(TenantQueue tenant, QueuedAttempt attempt)
    {
        lock (this.gate)
        {
            if (!tenant.Pending.Remove(attempt))
            {
                return;
            }

            --this.pending;
            attempt.LeaveQueue();
            this.UpdateTurn(tenant);
            attempt.Cancel();
            this.SignalDrained();
        }
    }

    private void SelectWork()
    {
        while (this.active < limits.Concurrency && this.turns.First is { Value: var tenant })
        {
            this.turns.RemoveFirst();
            tenant.Turn = null;
            var attempt = tenant.Pending.Min!;
            tenant.Pending.Remove(attempt);
            --this.pending;
            ++this.active;
            ++tenant.Active;
            attempt.LeaveQueue();
            this.UpdateTurn(tenant);

            // The typed handler can execute arbitrary service code. Run it outside the admission lock.
            _ = Task.Run(() => this.RunAsync(tenant, attempt));
        }
    }

    private async Task RunAsync(TenantQueue tenant, QueuedAttempt attempt)
    {
        try
        {
            await attempt.RunAsync().ConfigureAwait(false);
        }
        finally
        {
            lock (this.gate)
            {
                --tenant.Active;
                --this.active;
                this.UpdateTurn(tenant);
                this.SelectWork();
                this.SignalDrained();
            }
        }
    }

    private void UpdateTurn(TenantQueue tenant)
    {
        bool eligible = tenant.Pending.Count > 0 && tenant.Active < perTenantConcurrency;
        if (!eligible && tenant.Turn is { } current)
        {
            this.turns.Remove(current);
            tenant.Turn = null;
        }
        else if (eligible && tenant.Turn is null)
        {
            tenant.Turn = this.turns.AddLast(tenant);
        }

        if (tenant.Active == 0 && tenant.Pending.Count == 0)
        {
            this.tenants.Remove(tenant.Name);
        }
    }

    private void SignalDrained()
    {
        if (this.stopped && this.active == 0 && this.pending == 0)
        {
            this.drained.TrySetResult();
        }
    }

    private sealed class TenantQueue(string name)
    {
        internal string Name { get; } = name;

        internal int Active { get; set; }

        internal LinkedListNode<TenantQueue>? Turn { get; set; }

        internal SortedSet<QueuedAttempt> Pending { get; } =
            new(Comparer<QueuedAttempt>.Create((left, right) => left.Rank.CompareTo(right.Rank)));
    }

    private abstract class QueuedAttempt(DispatchRank rank)
    {
        private CancellationTokenRegistration cancellation;
        private bool queued = true;

        internal DispatchRank Rank { get; } = rank;

        internal void Watch(Action cancel, CancellationToken cancellationToken)
        {
            if (cancellationToken.CanBeCanceled)
            {
                this.cancellation = cancellationToken.UnsafeRegister(static state => ((Action)state!)(), cancel);
                if (!this.queued)
                {
                    this.cancellation.Unregister();
                }
            }
        }

        internal void LeaveQueue()
        {
            this.queued = false;
            this.cancellation.Unregister();
        }

        internal abstract void Cancel();

        internal abstract ValueTask RunAsync();
    }

    private sealed class TypedAttempt<TRequest, TResult>(DispatchRank rank, LocalDispatchRequest<TRequest> request,
        Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler, CancellationToken cancellationToken)
        : QueuedAttempt(rank)
    {
        private readonly TaskCompletionSource<TResult> completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly Guid workId = Guid.NewGuid();

        internal LocalDispatchTicket<TResult> Ticket => new(this.workId, this.completion.Task);

        internal override void Cancel() => this.completion.TrySetCanceled(cancellationToken);

        internal override async ValueTask RunAsync()
        {
            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                var context = new JobAttemptContext(
                    request.Tenant, request.InvocationId, Guid.NewGuid(), request.EffectId ?? request.InvocationId, request.Operation)
                {
                    WorkId = this.workId,
                    ActivationId = request.ActivationId,
                    Executable = request.Executable,
                };
                var result = await handler(context, request.Input, cancellationToken).ConfigureAwait(false);
                cancellationToken.ThrowIfCancellationRequested();
                this.completion.TrySetResult(result);
            }
            catch (Exception) when (cancellationToken.IsCancellationRequested)
            {
                this.Cancel();
            }
            catch (Exception failure)
            {
                this.completion.TrySetException(failure);
            }
        }
    }
}
