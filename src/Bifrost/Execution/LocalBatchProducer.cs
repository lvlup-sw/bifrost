using System.Collections.Immutable;
using System.Text.Json;

using Bifrost.Execution.Scheduling;
using Bifrost.Concurrency;
using Bifrost.Collections;
using Bifrost.Services;

namespace Bifrost.Execution;

/// <summary>The current status of one independent submission. The same delivery retains the same completion task.</summary>
public sealed record LocalBatchReceipt<T>(Guid Id, Guid? BatchId, BatchFlushReason? FlushReason, int Attempts,
    bool CancellationRequested, Task<BatchOutcome<T>> Completion);

internal abstract class LocalBatchWork<T>
{
    internal abstract BatchRequest<T> Begin();

    internal static TypedJob<LocalBatchWork<T>, ImmutableArray<BatchOutcome<TResult>>> Job<TResult>(TypedJob<T, TResult> job) =>
        new(job.Key, new(job.Input.Id), new(job.Result.Id));
}

public sealed partial class LocalDispatcher
{
    private readonly TimeProvider batchClock;
    private readonly Dictionary<VersionedKey, IAsyncDisposable> batchQueues = [];
    private volatile bool batchesClosed;
    private KeyedAsyncMutex<LocalScheduleDelivery>? passes;
    private TrackedLoopOwner? scheduleRuns;

    internal ValueTask<KeyedAsyncMutex<LocalScheduleDelivery>.Lease> EnterDeliveryAsync(
        LocalScheduleDelivery delivery, CancellationToken cancellationToken)
    {
        lock (this.batchQueues)
        {
            ObjectDisposedException.ThrowIf(this.batchesClosed, this);
            this.passes ??= new();
            return this.passes.AcquireAsync(delivery, cancellationToken);
        }
    }

    internal Task StartScheduledWorkflow(
        LocalWorkflowRunner workflows, VersionedKey workflow, LocalWorkflowScope scope, JsonElement initial)
    {
        lock (this.batchQueues)
        {
            ObjectDisposedException.ThrowIf(this.batchesClosed, this);
            this.scheduleRuns ??= new();
            return this.scheduleRuns.StartLoop((workflows, workflow, scope, initial), RunScheduledAsync);
        }
    }

    /// <summary>Closing the dispatcher interrupts pending schedule waits. Unrelated cancellations and faults reach the drain.</summary>
    private static async Task RunScheduledAsync(
        (LocalWorkflowRunner Runner, VersionedKey Workflow, LocalWorkflowScope Scope, JsonElement Initial) run,
        CancellationToken shutdown)
    {
        try
        {
            await run.Runner.RunJsonAsync(run.Workflow, run.Scope, run.Initial, PoolWorkClass.Batch, shutdown);
        }
        catch (OperationCanceledException error) when (shutdown.IsCancellationRequested && error.CancellationToken == shutdown)
        {
            return;
        }
    }

    internal Task WhenScheduledRunsCompleteAsync()
    {
        lock (this.batchQueues)
        {
            return this.scheduleRuns?.WhenAllAsync() ?? Task.CompletedTask;
        }
    }

    /// <summary>Opens the sole producer queue for a batch job. Retention counts terminal receipts, separately from pending members.</summary>
    public LocalBatchProducer<T, TResult> AddBatchProducer<T, TResult>(TypedJob<T, TResult> job, BatchBinding<T> binding, int retainedReceipts)
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(binding);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(retainedReceipts);
        if (!this.jobs.TryGetValue(job.Key, out var route) || route.Batch is not { } policy || route.ReceiptRetention is not null)
            throw new InvalidOperationException("Local batch jobs require a batch declaration and count-based receipt retention.");
        binding.Validate(policy);
        this.worker.RequireActivation(job, null, null);
        _ = this.worker.Resolve(LocalBatchWork<T>.Job(job));
        lock (this.batchQueues)
        {
            ObjectDisposedException.ThrowIf(this.batchesClosed, this);
            if (this.batchQueues.ContainsKey(job.Key)) throw new InvalidOperationException("This job already has a producer queue.");
            this.batchQueues.Add(job.Key, new LocalBatchProducer<T, TResult>(
                this, job, policy, binding, this.batchClock, retainedReceipts));
            return (LocalBatchProducer<T, TResult>)this.batchQueues[job.Key];
        }
    }

    private Task DisposeBatchQueuesAsync()
    {
        lock (this.batchQueues)
        {
            this.batchesClosed = true;
            foreach (var job in this.batchQueues.Keys)
                this.pools[this.jobs[job].Pool].PrepareBatchDrain();
            this.passes?.Dispose();
            var queues = TrackedLoopOwner.DisposeAllAsync(this.batchQueues.Values);
            return this.scheduleRuns is null ? queues : Task.WhenAll(queues, this.scheduleRuns.DisposeAsync().AsTask());
        }
    }
}

/// <summary>Buffers independent submissions in memory and dispatches one job per sealed group.</summary>
/// <remarks>The dispatcher owns this queue. Its clock controls eligibility. Disposal drains all accepted groups.</remarks>
public sealed class LocalBatchProducer<T, TResult> : IAsyncDisposable
{
    private readonly Lock gate = new();
    private readonly LocalDispatcher dispatcher;
    private readonly TypedJob<LocalBatchWork<T>, ImmutableArray<BatchOutcome<TResult>>> job;
    private readonly BatchPolicy policy;
    private readonly BatchBinding<T> binding;
    private readonly TimeProvider clock;
    private readonly int retained;
    private readonly ITimer timer;
    private readonly Dictionary<Delivery, Entry> items = [];
    private readonly Dictionary<Partition, Group> open = [];
    private readonly Dictionary<Partition, int> counts = [];
    private readonly Queue<Delivery> completed = new();
    private readonly TrackedLoopOwner executions = new();
    private bool closed;
    private int pending;

    internal LocalBatchProducer(LocalDispatcher dispatcher, TypedJob<T, TResult> job, BatchPolicy policy, BatchBinding<T> binding,
        TimeProvider clock, int retained)
    {
        this.dispatcher = dispatcher;
        this.job = LocalBatchWork<T>.Job(job);
        this.policy = policy;
        this.binding = binding;
        this.clock = clock;
        this.retained = retained;
        this.timer = clock.CreateTimer(static state => ((LocalBatchProducer<T, TResult>)state!).Tick(), this,
            Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
    }

    /// <summary>Submits or recovers an identical delivery. Returns null when a pending bound is full.</summary>
    /// <remarks>Use the authenticated tenant and authorization scope. Changing a delivery's content, class or deadline is a conflict.</remarks>
    public LocalBatchReceipt<TResult>? TrySubmit(string tenant, string scope, string deliveryKey, T input,
        DateTimeOffset deadline, PoolWorkClass workClass = PoolWorkClass.Batch)
    {
        ArgumentNullException.ThrowIfNull(input);
        var delivery = new Delivery(tenant, scope, deliveryKey);
        if (!BatchRules.IsKey(tenant) || !BatchRules.IsKey(scope) || !BatchRules.IsKey(deliveryKey) ||
            workClass is not (PoolWorkClass.Batch or PoolWorkClass.Interactive or PoolWorkClass.Default))
            throw new ArgumentException("Specify a tenant, authorization scope, stable delivery key and supported work class.");
        var payload = JsonSerializer.SerializeToUtf8Bytes(input, this.binding.Input);
        if (payload.Length > this.policy.MaxBytes) throw new ArgumentException("Item exceeds the batch payload ceiling.", nameof(input));
        lock (this.gate)
        {
            if (this.items.TryGetValue(delivery, out var prior)) return Replay(prior, deadline, workClass, payload);
        }

        var key = this.binding.Select(JsonSerializer.Deserialize(payload, this.binding.Input)!);
        if (!BatchRules.IsKey(key)) throw new ArgumentException("The selected key is invalid.", nameof(input));
        var partition = new Partition(tenant, scope, key, workClass);
        lock (this.gate)
        {
            if (this.items.TryGetValue(delivery, out var prior)) return Replay(prior, deadline, workClass, payload);
            ObjectDisposedException.ThrowIf(this.closed, this);
            return this.AdmitLocked(delivery, partition, payload, deadline);
        }

        static LocalBatchReceipt<TResult> Replay(Entry prior, DateTimeOffset deadline, PoolWorkClass workClass, byte[] payload) =>
            prior.Deadline == deadline && prior.Partition.Class == workClass && prior.Payload.AsSpan().SequenceEqual(payload)
                ? prior.Receipt : throw new InvalidOperationException("This delivery key already identifies another submission.");
    }

    /// <summary>Recovers one scoped receipt without resubmitting or revealing other members.</summary>
    public LocalBatchReceipt<TResult>? Find(string tenant, string scope, string deliveryKey)
    {
        lock (this.gate)
            return this.items.GetValueOrDefault(new(tenant, scope, deliveryKey))?.Receipt;
    }

    /// <summary>Suppresses unsent work. A running member retains its provider outcome until confirmed.</summary>
    public LocalBatchReceipt<TResult>? Cancel(string tenant, string scope, string deliveryKey)
    {
        lock (this.gate)
        {
            if (!this.items.TryGetValue(new(tenant, scope, deliveryKey), out var item)) return null;
            this.CancelEntryLocked(item);
            return item.Receipt;
        }
    }

    /// <summary>Stops new submissions, seals open groups and waits for their results.</summary>
    public async ValueTask DisposeAsync()
    {
        lock (this.gate)
        {
            this.CloseAndDrainLocked();
        }

        await using var accepted = this.executions;
        await this.timer.DisposeAsync();
        await accepted.DrainAsync();
    }

    private LocalBatchReceipt<TResult>? AdmitLocked(
        Delivery delivery,
        Partition partition,
        byte[] payload,
        DateTimeOffset deadline)
    {
        var now = this.clock.GetUtcNow();
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(deadline, now);
        int count = this.counts.GetValueOrDefault(partition);
        if (this.pending >= this.binding.Pending || count >= this.binding.PendingPerKey) return null;
        if (this.open.TryGetValue(partition, out var group) &&
            BatchRules.Before(this.policy, group.Due, now, group.Bytes, payload.Length) is { } reason)
        {
            this.Seal(group, reason == BatchFlushReason.Age ? group.TimerReason : reason);
            group = null;
        }

        if (group is null) this.open.Add(partition, group = new(partition, now.Add(this.policy.MaxAge)));
        var member = new Entry(delivery, partition, payload, deadline);
        this.items.Add(delivery, member);
        this.pending++;
        this.counts[partition] = count + 1;
        group.Items.Add(member);
        group.Bytes += payload.Length;
        if (BatchRules.After(this.policy, group.Items.Count, group.Bytes) is { } full)
        {
            this.Seal(group, full);
        }
        else
        {
            group.Due = BatchRules.FlushAt(this.policy, group.Due, deadline, now);
            if (group.Due <= now) this.Seal(group, group.TimerReason);
        }

        this.Arm(now);
        return member.Receipt;
    }

    private void CancelEntryLocked(Entry item)
    {
        if (item.Done)
        {
            return;
        }

        item.Cancelled = true;
        if (item.Sending)
        {
            return;
        }

        if (item.Batch is null)
        {
            var group = this.open[item.Partition];
            group.Items.Remove(item);
            group.Bytes -= item.Payload.Length;
            if (group.Items.Count == 0) this.open.Remove(item.Partition);
        }

        this.Finish(item, new(item.Id, BatchDisposition.Cancelled));
        this.Arm(this.clock.GetUtcNow());
    }

    private void CloseAndDrainLocked()
    {
        if (this.closed)
        {
            return;
        }

        this.closed = true;
        foreach (var group in this.open.Values.ToArray()) this.Seal(group, BatchFlushReason.Drain);
    }

    private void Arm(DateTimeOffset now)
    {
        if (this.closed) return;
        this.timer.Change(this.ComputeTimerDelayLocked(now), Timeout.InfiniteTimeSpan);
    }

    private TimeSpan ComputeTimerDelayLocked(DateTimeOffset now)
    {
        if (this.open.Count == 0)
        {
            return Timeout.InfiniteTimeSpan;
        }

        var next = this.open.Values.Select(group => group.Due).DefaultIfEmpty(DateTimeOffset.MaxValue).Min();
        var delay = next - now;
        if (delay > TimeSpan.FromDays(30))
        {
            return TimeSpan.FromDays(30);
        }

        if (delay <= TimeSpan.Zero)
        {
            return TimeSpan.Zero;
        }

        return TimeSpan.FromMilliseconds(Math.Ceiling(delay.TotalMilliseconds));
    }

    private void Tick()
    {
        lock (this.gate)
        {
            if (this.closed) return;
            var now = this.clock.GetUtcNow();
            foreach (var due in this.open.Values.Where(now, static (now, group) => group.Due <= now).ToArray()) this.Seal(due, due.TimerReason);
            this.Arm(now);
        }
    }

    private void Seal(Group group, BatchFlushReason reason)
    {
        if (reason != BatchFlushReason.Retry) this.open.Remove(group.Partition);
        foreach (var item in group.Items)
        {
            item.Batch = group.Id;
            item.Reason = reason;
        }

        _ = this.executions.StartLoop((owner: this, group), static (run, _) => run.owner.ExecuteAsync(run.group));
    }

    private async Task ExecuteAsync(Group group)
    {
        ImmutableArray<BatchOutcome<TResult>> results = default;
        string error = "Missing, unknown or duplicate member result.";
        try
        {
            var request = new LocalDispatchRequest<LocalBatchWork<T>>(group.Partition.Tenant, group.Id, new("batch"),
                group.Items.Max(item => item.Deadline), new SealedBatch(this, group), group.Partition.Class);
            var admission = await this.dispatcher.DispatchAcceptedAsync(this.job, request, default);
            if (admission.Ticket is { } ticket)
                results = await ticket.Completion.WaitAsync(CancellationToken.None);
            else
                error = $"Dispatch stopped before sending. {admission.Outcome}";
        }
        catch (Exception failure)
        {
            error = $"Batch execution failed. {failure.GetType().Name}";
        }

        lock (this.gate)
        {
            this.CompleteExecutedBatchLocked(group, results, error);
        }
    }

    private void CompleteExecutedBatchLocked(Group group, ImmutableArray<BatchOutcome<TResult>> results, string error)
    {
        var outstanding = group.Items.Where(item => !item.Done).ToArray();
        var valid = BatchRules.Valid(outstanding.Select(item => item.Id), results);
        var outcomes = valid ? results.ToDictionary(result => result.Id) : null;
        var retry = new Group(group.Partition, this.clock.GetUtcNow());
        foreach (var item in outstanding)
        {
            this.ProcessCompletedItemLocked(item, outcomes, retry, error);
        }

        if (retry.Items.Count != 0) this.Seal(retry, BatchFlushReason.Retry);
    }

    private void ProcessCompletedItemLocked(
        Entry item,
        Dictionary<Guid, BatchOutcome<TResult>>? outcomes,
        Group retry,
        string error)
    {
        var outcome = ResolveInitialOutcome(item, outcomes, retry.Due, error);
        item.Sending = false;
        if (outcome.Disposition == BatchDisposition.Retry)
        {
            if (this.TryEnqueueRetryOrReplaceOutcome(item, retry, out var terminalOutcome))
            {
                return;
            }

            outcome = terminalOutcome;
        }

        this.Finish(item, outcome);
    }

    private static BatchOutcome<TResult> ResolveInitialOutcome(
        Entry item,
        Dictionary<Guid, BatchOutcome<TResult>>? outcomes,
        DateTimeOffset retryDue,
        string error)
    {
        if (outcomes is not null)
        {
            return outcomes[item.Id];
        }

        if (item.Sending)
        {
            return new BatchOutcome<TResult>(item.Id, BatchDisposition.ReviewRequired, Reason: error);
        }

        var disposition = item.Deadline <= retryDue ? BatchDisposition.Expired : BatchDisposition.Failed;
        return new BatchOutcome<TResult>(item.Id, disposition, Reason: error);
    }

    private bool TryEnqueueRetryOrReplaceOutcome(Entry item, Group retry, out BatchOutcome<TResult> terminalOutcome)
    {
        if (item.Cancelled)
        {
            terminalOutcome = new(item.Id, BatchDisposition.Cancelled);
            return false;
        }

        if (item.Deadline <= retry.Due)
        {
            terminalOutcome = new(item.Id, BatchDisposition.Expired);
            return false;
        }

        if (item.Attempts >= this.policy.MaxAttempts)
        {
            terminalOutcome = new(item.Id, BatchDisposition.Failed, Reason: "Retry limit reached.");
            return false;
        }

        retry.Items.Add(item);
        terminalOutcome = default!;
        return true;
    }

    private BatchRequest<T> Begin(Group group)
    {
        Entry[] eligible;
        lock (this.gate)
        {
            eligible = group.Started ??= this.StartGroupItemsLocked(group);
        }

        return new(group.Id, group.Partition.Key,
            [.. eligible.Select(item => new BatchMember<T>(item.Id, JsonSerializer.Deserialize(item.Payload, this.binding.Input)!))]);
    }

    private Entry[] StartGroupItemsLocked(Group group)
    {
        var now = this.clock.GetUtcNow();
        var started = new List<Entry>(group.Items.Count);
        foreach (var item in group.Items)
        {
            if (item.Done)
            {
                continue;
            }

            if (item.Deadline <= now)
            {
                this.Finish(item, new(item.Id, BatchDisposition.Expired));
                continue;
            }

            item.Sending = true;
            item.Attempts++;
            started.Add(item);
        }

        return started.ToArray();
    }

    private void Finish(Entry entry, BatchOutcome<TResult> outcome)
    {
        entry.Done = true;
        this.pending--;
        if (--this.counts[entry.Partition] == 0) this.counts.Remove(entry.Partition);
        this.completed.Enqueue(entry.Delivery);
        if (this.completed.Count > this.retained) this.items.Remove(this.completed.Dequeue());
        entry.Completion.TrySetResult(outcome);
    }

    private sealed record Delivery(string Tenant, string Scope, string Key);

    private sealed record Partition(string Tenant, string Scope, string Key, PoolWorkClass Class);

    private sealed class SealedBatch(LocalBatchProducer<T, TResult> owner, Group group) : LocalBatchWork<T>
    {
        internal override BatchRequest<T> Begin() => owner.Begin(group);
    }

    private sealed class Group(Partition partition, DateTimeOffset due)
    {
        internal Guid Id { get; } = Guid.NewGuid();
        internal Partition Partition => partition;
        private readonly DateTimeOffset age = due;
        internal DateTimeOffset Due { get; set; } = due;
        internal BatchFlushReason TimerReason => this.Due < this.age ? BatchFlushReason.Deadline : BatchFlushReason.Age;
        internal int Bytes { get; set; }
        internal List<Entry> Items { get; } = [];
        internal Entry[]? Started { get; set; }
    }

    private sealed class Entry(Delivery delivery, Partition partition, byte[] payload, DateTimeOffset deadline)
    {
        internal Guid Id { get; } = Guid.NewGuid();
        internal Delivery Delivery => delivery;
        internal Partition Partition => partition;
        internal byte[] Payload => payload;
        internal DateTimeOffset Deadline => deadline;
        internal Guid? Batch { get; set; }
        internal BatchFlushReason? Reason { get; set; }
        internal int Attempts { get; set; }
        internal bool Sending { get; set; }
        internal bool Cancelled { get; set; }
        internal bool Done { get; set; }
        internal TaskCompletionSource<BatchOutcome<TResult>> Completion { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal LocalBatchReceipt<TResult> Receipt => new(Id, Batch, Reason, Attempts, Cancelled, Completion.Task);
    }
}
