using System.Numerics;
using System.Text;

using Strategos.Services;

namespace Strategos.Execution;

internal sealed partial class LocalPool(int perTenantConcurrency, LocalPoolLimits limits, TimeProvider clock, RelaxedDispatchTopology? topology, PoolOrdering ordering,
    Lock sharedGate, IReadOnlyDictionary<VersionedKey, LocalDependency> dependencies)
{
    private readonly LocalWorkHistory? history = limits.TerminalHistoryCapacity > 0 ? new(limits.TerminalHistoryCapacity) : null;
    private readonly Dictionary<Guid, Action>? queuedStops = limits.TerminalHistoryCapacity > 0 ? [] : null;
    private readonly Lock gate = sharedGate;
    private readonly Dictionary<string, TenantQueue> tenants = new(StringComparer.Ordinal);
    private readonly LinkedList<TenantQueue> turns = new();
    private readonly TaskCompletionSource drained = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly long clockOrigin = clock.GetTimestamp();

    private TaskCompletionSource? idle;
    private TaskCompletionSource? capacityChanged;
    private int waitingProducers;
    private long admissionSequence;
    private readonly int batchCeiling = (int)((limits.PriorityAdmission?.Batch ?? 1) * limits.Pending);
    private readonly int defaultCeiling = (int)((limits.PriorityAdmission?.Default ?? 1) * limits.Pending);
    private readonly int interactiveCeiling = (int)((limits.PriorityAdmission?.Interactive ?? 1) * limits.Pending);
    private int pending;
    private int blocked;
    private int active;
    private int concurrencyTarget = limits.Autoscaling?.MinimumConcurrency ?? limits.Concurrency;
    private long? lastTargetChange;
    private readonly CancellationTokenSource abortSignal = new();
    private Task? abortCompletion;
    private bool aborting;
    private bool stopped;

    internal LocalPoolObserver? Observer { get; } = limits.Observation is { } options ? new(options, limits.Autoscaling?.MinimumConcurrency ?? limits.Concurrency) : null;

    internal bool HasHistory => this.history is not null;

    internal RelaxedDispatchTopology? Topology => topology;

    // Long deadlines may exceed a single platform timer's range.
    // The host clock can advance between reading the deadline and arming the timer.
    // Admission uses this pool's clock to resolve the exclusive deadline.
    // Re-enter admission to record the terminal disposition once.
    internal async ValueTask<LocalAdmission<TResult>> AdmitAsync<TRequest, TResult>(VersionedKey job, LocalDispatchRequest<TRequest> request,
        string fairnessKey, Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler, CancellationToken cancellationToken,
        LocalObservedPayload payload)
    {
        bool waiting = false;
        try
        {
            while (true)
            {
                Task capacity;
                TimeSpan remaining;
                using (this.EnterPool())
                {
                    bool canWait = limits.PriorityAdmission is null && (waiting || this.waitingProducers < limits.Pending);
                    var admission = this.Admit(job, request, fairnessKey, handler, cancellationToken, null, null, payload, canWait);
                    if (!canWait || !IsFull(admission.Outcome))
                    {
                        return admission;
                    }

                    if (!waiting)
                    {
                        ++this.waitingProducers;
                        waiting = true;
                    }

                    this.capacityChanged ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
                    capacity = this.capacityChanged.Task;
                    remaining = request.Deadline - clock.GetUtcNow();
                }

                if (remaining > TimeSpan.Zero)
                {
                    var maximum = TimeSpan.FromMilliseconds(uint.MaxValue - 1);
                    var delay = TimeSpan.FromMilliseconds(Math.Clamp(Math.Ceiling(remaining.TotalMilliseconds), 1, maximum.TotalMilliseconds));
                    using var wake = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                    var signal = capacity.WaitAsync(delay, clock, wake.Token);
                    if (clock.GetUtcNow() >= request.Deadline)
                    {
                        await wake.CancelAsync().ConfigureAwait(false);
                    }

                    try
                    {
                        await signal.ConfigureAwait(false);
                    }
                    catch (TimeoutException)
                    {
                    }
                    catch (OperationCanceledException) when (wake.IsCancellationRequested)
                    {
                    }
                }
            }
        }
        finally
        {
            if (waiting)
            {
                using (this.EnterPool())
                {
                    --this.waitingProducers;
                }
            }
        }
    }

    private static bool IsFull(LocalAdmissionOutcome outcome) =>
        outcome is LocalAdmissionOutcome.PoolFull or LocalAdmissionOutcome.TenantFull or LocalAdmissionOutcome.FairnessKeyFull or LocalAdmissionOutcome.WatermarkExceeded;

    internal LocalAdmission<TResult> Admit<TRequest, TResult>(VersionedKey job, LocalDispatchRequest<TRequest> request, string fairnessKey,
        Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler, CancellationToken cancellationToken,
        Func<LocalDispatchRequest<TRequest>>? restore, LocalWorkLineage? lineage, LocalObservedPayload payload, bool waitOnFull = false)
    {
        if (restore is not null)
        {
            this.RequireHistory();
        }

        using (this.EnterPool())
        {
            if (this.stopped)
            {
                return Reject(LocalAdmissionOutcome.Stopped);
            }

            if (cancellationToken.IsCancellationRequested)
            {
                return Reject(LocalAdmissionOutcome.Cancelled);
            }

            var now = clock.GetUtcNow();
            if (now >= request.Deadline)
            {
                return Reject(LocalAdmissionOutcome.DeadlineElapsed);
            }

            if (this.pending >= limits.Pending)
            {
                return Reject(LocalAdmissionOutcome.PoolFull);
            }

            if (limits.PriorityAdmission is not null && this.pending >= request.Class switch
                {
                    PoolWorkClass.Batch => this.batchCeiling,
                    PoolWorkClass.Interactive => this.interactiveCeiling,
                    _ => this.defaultCeiling,
                })
            {
                return Reject(LocalAdmissionOutcome.WatermarkExceeded);
            }

            int ceiling = request.Class == PoolWorkClass.Batch ? limits.BatchPendingPerTenant ?? limits.PendingPerTenant : limits.PendingPerTenant;
            if (!this.tenants.TryGetValue(request.Tenant, out var tenant))
            {
                tenant = new(request.Tenant);
                this.tenants.Add(request.Tenant, tenant);
            }
            else if (tenant.Pending >= ceiling)
            {
                return Reject(LocalAdmissionOutcome.TenantFull);
            }

            if (!tenant.Keys.TryGetValue(fairnessKey, out var key))
            {
                key = new(fairnessKey, topology, limits.FairnessKey is not null);
                tenant.Keys.Add(fairnessKey, key);
            }
            else if (limits.FairnessKey is { } keyLimit && key.Count >= keyLimit.Pending)
            {
                return Reject(LocalAdmissionOutcome.FairnessKeyFull);
            }

            var timestamp = clock.GetTimestamp();
            var elapsed = ((Int128)timestamp - this.clockOrigin) * 1_000_000 / clock.TimestampFrequency;
            long admittedAt = (long)Int128.Clamp(elapsed, long.MinValue, long.MaxValue);
            long sequence = checked(++this.admissionSequence);
            var rank = ordering == PoolOrdering.FirstInFirstOut ? new DispatchRank(0, sequence) : DispatchRank.Create(admittedAt, sequence, request.Class, limits.InteractiveBoost, limits.BatchPenalty);
            var attempt = new TypedAttempt<TRequest, TResult>(this, tenant, key, rank, request, handler, clock, timestamp, cancellationToken)
            {
                Dependency = dependencies.GetValueOrDefault(job),
            };
            if (restore is not null)
            {
                this.KeepRerunCommand(attempt.WorkId, job, request, fairnessKey, handler, restore, payload);
            }

            if (this.Observer is { } observer)
            {
                attempt.Notice = new(now, request.Tenant, job, request.InvocationId, attempt.WorkId,
                    LocalAdmissionOutcome.Accepted, LocalWorkState.Pending, payload.Value)
                {
                    PayloadCaptureFailed = payload.Failed,
                };
                observer.Record(attempt.Notice);
            }

            this.history?.Admit(attempt.WorkId, job, request, rank.AdmissionSequence, now, lineage);
            key.Add(attempt);
            ++tenant.Pending;
            ++this.pending;
            ExecutionTelemetry.ChangePending(1);
            this.UpdateTurn(tenant, key);
            this.queuedStops?.Add(attempt.WorkId, attempt.CancelIfQueued);
            attempt.CallerRelay = this.RentCallerRelay(cancellationToken, sequence);
            attempt.Watch(cancellationToken);
            this.SelectWork();
            return new(LocalAdmissionOutcome.Accepted, attempt.Ticket);
        }

        LocalAdmission<TResult> Reject(LocalAdmissionOutcome outcome)
        {
            if ((!waitOnFull || !IsFull(outcome)) && this.Observer is { } observer)
            {
                observer.Record(new LocalWorkNotification(clock.GetUtcNow(), request.Tenant, job, request.InvocationId,
                    null, outcome, null, payload.Value)
                {
                    PayloadCaptureFailed = payload.Failed,
                });
            }

            return new(outcome);
        }
    }

    private void KeepRerunCommand<TRequest, TResult>(Guid workId, VersionedKey job, LocalDispatchRequest<TRequest> request,
        string fairnessKey, Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler,
        Func<LocalDispatchRequest<TRequest>> restore, LocalObservedPayload payload)
    {
        this.RequireHistory().KeepCommand(workId, () =>
        {
            var replacement = restore() with { HandlerRetry = request.HandlerRetry, AttemptTimeout = request.AttemptTimeout };
            return ancestry =>
            {
                var admitted = this.Admit(job, replacement, fairnessKey, handler, CancellationToken.None, restore, ancestry, payload);
                return (admitted.Outcome, admitted.Ticket?.WorkId);
            };
        });
    }

    internal LocalWorkSnapshot? FindWork(string tenant, Guid id)
    {
        using (this.EnterPool())
        {
            return this.RequireHistory().Find(tenant, id);
        }
    }

    internal LocalWorkSnapshot? StopQueuedWork(string tenant, Guid workId, LocalWorkDecision decision)
    {
        ValidateDecision(decision);
        using (this.EnterPool())
        {
            var journal = this.RequireHistory();
            var item = journal.Find(tenant, workId);
            if (item is null || item.Decision == decision)
            {
                return item;
            }

            if (item.Current.Revision != decision.ExpectedRevision || this.queuedStops is null || !this.queuedStops.TryGetValue(workId, out var stop))
            {
                return null;
            }

            journal.RecordDecision(workId, decision);
            stop();
            return journal.Find(tenant, workId);
        }
    }

    internal LocalWorkRerunResult RerunStoppedWork(string tenant, Guid id, LocalWorkDecision decision)
    {
        ValidateDecision(decision);
        var journal = this.RequireHistory();
        Func<Func<LocalWorkLineage, (LocalAdmissionOutcome Outcome, Guid? WorkId)>> prepare;
        using (this.EnterPool())
        {
            var item = journal.Find(tenant, id);
            if (item is null || item.Replacement is not null)
            {
                return Existing(item);
            }

            if (item.Current.Revision != decision.ExpectedRevision || item.Decision?.ActionId == decision.ActionId)
            {
                return new(LocalWorkRerunStatus.Conflict);
            }

            if (item.Current.State != LocalWorkState.Cancelled || item.History.Any(change => change.State == LocalWorkState.Running) ||
                journal.Command(id) is not { } command)
            {
                return new(LocalWorkRerunStatus.Ineligible);
            }

            prepare = command;
        }

        var issue = prepare();
        using (this.EnterPool())
        {
            var item = journal.Find(tenant, id);
            if (item is null || item.Replacement is not null)
            {
                return Existing(item);
            }

            var admission = issue(new(id, item.Lineage?.Root ?? id));
            if (admission.WorkId is not { } child)
            {
                return new(admission.Outcome switch
                {
                    LocalAdmissionOutcome.PoolFull or LocalAdmissionOutcome.TenantFull or LocalAdmissionOutcome.FairnessKeyFull or LocalAdmissionOutcome.WatermarkExceeded => LocalWorkRerunStatus.Full,
                    LocalAdmissionOutcome.DeadlineElapsed => LocalWorkRerunStatus.DeadlineElapsed,
                    _ => LocalWorkRerunStatus.Ineligible,
                });
            }

            journal.RecordReplacement(item, decision, child, clock.GetUtcNow());
            return new(LocalWorkRerunStatus.Issued, new(decision, child));
        }

        LocalWorkRerunResult Existing(LocalWorkSnapshot? item) =>
            item is null ? new(LocalWorkRerunStatus.NotFound) :
            item.Replacement?.Decision == decision ? new(LocalWorkRerunStatus.Issued, item.Replacement) : new(LocalWorkRerunStatus.Conflict);
    }

    private static void ValidateDecision(LocalWorkDecision decision)
    {
        ArgumentNullException.ThrowIfNull(decision);
        ArgumentException.ThrowIfNullOrWhiteSpace(decision.Actor);
        ArgumentException.ThrowIfNullOrWhiteSpace(decision.Reason);
        if (decision.ActionId == Guid.Empty || decision.ExpectedRevision < 1 || decision.Actor.Contains('\0') || decision.Reason.Contains('\0') ||
            Encoding.UTF8.GetByteCount(decision.Actor) > 512 || Encoding.UTF8.GetByteCount(decision.Reason) > 1024)
        {
            throw new ArgumentException("A work decision needs an action ID, a positive revision and a bounded actor and reason.", nameof(decision));
        }
    }

    internal LocalWorkPage SearchWork(string tenant, LocalWorkQuery query, int limit, LocalWorkCursor? cursor)
    {
        using (this.EnterPool())
        {
            return this.RequireHistory().Search(tenant, query, limit, cursor);
        }
    }

    internal LocalWorkCounts TenantCounts(string tenant)
    {
        using (this.EnterPool())
        {
            return this.RequireHistory().Count(tenant);
        }
    }

    internal IReadOnlyList<LocalWorkSnapshot>? SearchAdmissions(string tenant, LocalWorkQuery query, string? scope, long generation,
        Guid? after, int limit, bool descending)
    {
        using (this.EnterPool())
        {
            return this.RequireHistory().SearchAdmissions(tenant, query, scope, generation, after, limit, descending);
        }
    }

    private LocalWorkHistory RequireHistory() => this.history ?? throw new InvalidOperationException("Enable terminal history on this pool.");

    internal LocalWorkerSnapshot? ReadWorkers()
    {
        using (this.EnterPool())
        {
            return this.Observer?.Snapshot(clock.GetUtcNow(), this.concurrencyTarget, !this.stopped);
        }
    }

    internal LocalPoolConcurrency ReadConcurrency()
    {
        using (this.EnterPool())
        {
            return new(this.concurrencyTarget, this.active, limits.Concurrency);
        }
    }

    internal int ReadTenantPending(string tenant)
    {
        using (this.EnterPool())
        {
            return this.tenants.TryGetValue(tenant, out var queue) ? queue.Pending : 0;
        }
    }

    internal LocalPoolHealthSnapshot ReadHealth()
    {
        using (this.EnterPool())
        {
            return new(!this.stopped, this.pending, limits.Pending, new(this.concurrencyTarget, this.active, limits.Concurrency))
            {
                AutoscalingMinimum = limits.Autoscaling?.MinimumConcurrency,
            };
        }
    }

    internal void SetConcurrencyTarget(int target)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(target);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(target, limits.Concurrency);
        using (this.EnterPool())
        {
            if (this.stopped)
            {
                throw new InvalidOperationException("The local pool has stopped accepting concurrency changes.");
            }

            this.ChangeTarget(target, clock.GetTimestamp(), automatic: false);
        }
    }

    internal bool TryRetireWorker(Guid workerId)
    {
        using (this.EnterPool())
        {
            if (this.stopped || this.concurrencyTarget == 0 || this.Observer?.TryRetireWorker(workerId) != true)
            {
                return false;
            }

            this.ChangeTarget(this.concurrencyTarget - 1, clock.GetTimestamp(), automatic: false);
            return true;
        }
    }

    internal void EvaluateAutoscaling()
    {
        using (this.EnterPool())
        {
            if (this.stopped || this.concurrencyTarget == 0 || limits.Autoscaling is not { } policy)
            {
                return;
            }

            long now = clock.GetTimestamp();
            if (this.lastTargetChange is { } last && clock.GetElapsedTime(last, now) < policy.Cooldown)
            {
                return;
            }

            int target = this.concurrencyTarget;
            double total = (double)this.pending / limits.Pending;
            double eligible = (double)(this.pending - this.blocked) / limits.Pending;
            if (eligible > policy.HighWatermark)
            {
                target += Math.Min(policy.ScaleUpStep, limits.Concurrency - target);
            }
            else if (total < policy.LowWatermark && target > policy.MinimumConcurrency)
            {
                target -= Math.Min(policy.ScaleDownStep, target - policy.MinimumConcurrency);
            }

            this.ChangeTarget(target, now, automatic: true);
        }
    }

    private void ChangeTarget(int target, long now, bool automatic)
    {
        if (target != this.concurrencyTarget)
        {
            this.Observer?.Record(new LocalScalingNotification(clock.GetUtcNow(), this.concurrencyTarget, target, this.active, automatic));
            this.concurrencyTarget = target;
            this.lastTargetChange = now;
            this.SelectWork();
        }
    }

    internal Task WaitForIdleAsync(CancellationToken cancellationToken)
    {
        using (this.EnterPool())
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (this.pending == 0 && this.active == 0)
            {
                return Task.CompletedTask;
            }

            this.idle ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
            return this.idle.Task.WaitAsync(cancellationToken);
        }
    }

    internal ValueTask Stop()
    {
        using (this.EnterPool())
        {
            if (this.abortCompletion is not null)
            {
                return new(this.abortCompletion);
            }

            this.stopped = true;
            this.SignalCapacity();
            this.SelectWork();
            this.SignalDrained();
            return new(this.drained.Task);
        }
    }

    // CancelAsync dispatches handler callbacks asynchronously, outside the pool lock.
    internal Task AbortAsync()
    {
        using (this.EnterPool())
        {
            if (this.abortCompletion is not null) return this.abortCompletion;
            if (this.drained.Task.IsCompleted) return Task.CompletedTask;
            this.aborting = true;
            this.stopped = true;
            this.SignalCapacity();
            this.abortCompletion = this.FinishAbortAsync();
            foreach (var tenant in this.tenants.Values.ToArray())
            {
                foreach (var key in tenant.Keys.Values.ToArray())
                {
                    while (key.Count != 0)
                    {
                        this.CancelQueued(tenant, key, key.Any());
                    }
                }
            }

            this.SignalDrained();
            return this.abortCompletion;
        }
    }

    // SignalDrained completes this asynchronous TCS after the last handler exits; it never needs a caller context.
    private async Task FinishAbortAsync()
    {
        try
        {
#pragma warning disable VSTHRD003
            await Task.WhenAll(this.abortSignal.CancelAsync(), this.drained.Task).ConfigureAwait(false);
#pragma warning restore VSTHRD003
        }
        finally
        {
            this.abortSignal.Dispose();
        }
    }

    private void CancelQueued(TenantQueue tenant, KeyQueue key, QueuedAttempt attempt)
    {
        using (this.EnterPool())
        {
            if (!key.Remove(attempt))
            {
                return;
            }

            --this.pending;
            this.SignalCapacity();
            --tenant.Pending;
            ExecutionTelemetry.ChangePending(-1);
            this.queuedStops?.Remove(attempt.WorkId);
            attempt.LeaveQueue();
            this.UpdateTurn(tenant, key);
            ExecutionTelemetry.Finish(this.aborting ? ExecutionTelemetry.Terminal.Abandoned : ExecutionTelemetry.Terminal.Canceled);
            this.Transition(attempt, this.aborting ? LocalWorkState.Abandoned : LocalWorkState.Cancelled);
            attempt.Cancel();
            attempt.CallerRelay?.Release();
            this.SignalDrained();
        }
    }

    // Give other thread-pool work a chance to run after a burst of immediate handlers.
    private const int MaximumOrderedHandoffs = 64;

    private enum Handoff
    {
        None,
        Ordered,
        Concurrent,
    }

    private readonly record struct OrderedTurn(TenantQueue Tenant, KeyQueue Key, QueuedAttempt Attempt);

    // Only ready keys of tenants below their concurrency cap may compete. Run handlers outside the gate.
    internal void SelectWork() => this.SelectWork(Handoff.None, out _);

    private DequeueTurn? SelectWork(Handoff handoff, out OrderedTurn? ordered)
    {
        ordered = null;
        if (this.aborting) return null;
        DequeueTurn? next = null;
        int available = this.stopped ? Math.Max(1, this.concurrencyTarget) : this.concurrencyTarget;
        while (this.active < available && this.turns.First is { } first)
        {
            var tenant = first.Value;
            var key = tenant.ReadyKeys.First!.Value;
            if (ordering is PoolOrdering.FirstInFirstOut or PoolOrdering.PoolWidePriority)
            {
                var earliest = this.SelectReady(key).Rank;
                foreach (var candidateTenant in this.turns)
                {
                    foreach (var candidateKey in candidateTenant.ReadyKeys)
                    {
                        var rank = this.SelectReady(candidateKey).Rank;
                        if (rank < earliest)
                        {
                            tenant = candidateTenant;
                            key = candidateKey;
                            earliest = rank;
                        }
                    }
                }
            }

            this.turns.Remove(tenant.Turn);
            tenant.ReadyKeys.Remove(key.Turn);
            ++this.active;
            ++tenant.Active;
            ++key.Active;
            ExecutionTelemetry.ChangeActive(1);

            if (key.Concurrent is { } concurrent)
            {
                var lane = concurrent.Reserve();
                var queue = lane.Queue;
                this.UpdateTurn(tenant, key);
                lane.Dependency?.Acquire();
                if (handoff == Handoff.Concurrent && next is null)
                {
                    next = new(tenant, key, lane, queue);
                }
                else
                {
                    _ = Task.Run(() => this.DequeueAndRunAsync(tenant, key, lane, queue));
                }

                continue;
            }

            var attempt = this.SelectReady(key);
            key.Remove(attempt);
            this.CommitStart(tenant, key, attempt);
            attempt.Dependency?.Acquire();
            this.Transition(attempt, LocalWorkState.Running);
            if (handoff == Handoff.Ordered && ordered is null)
                ordered = new(tenant, key, attempt);
            else
                _ = Task.Run(() => this.RunAsync(tenant, key, attempt));
        }

        return next;
    }

    private void CommitStart(TenantQueue tenant, KeyQueue key, QueuedAttempt attempt)
    {
        --tenant.Pending;
        --this.pending;
        this.SignalCapacity();
        ExecutionTelemetry.ChangePending(-1);
        this.queuedStops?.Remove(attempt.WorkId);
        attempt.LeaveQueue();
        this.UpdateTurn(tenant, key);
    }

    private async Task RunAsync(TenantQueue tenant, KeyQueue key, QueuedAttempt attempt)
    {
        int handoffs = 0;
        while (true)
        {
            OrderedTurn? next;
            bool completed = false;
            try
            {
                await attempt.RunAsync(this.abortSignal.Token, this.history is null && this.Observer is null ? null : state =>
                {
                    using (this.EnterPool())
                    {
                        this.Transition(attempt, state);
                    }
                }).ConfigureAwait(false);
                completed = true;
            }
            finally
            {
                using (this.EnterPool())
                {
                    bool canHandoff = completed && handoffs < MaximumOrderedHandoffs &&
                        ordering == PoolOrdering.TenantRotation && limits.FairnessKey is not null;
                    this.ReleaseSlot(tenant, key, attempt.Dependency, canHandoff ? Handoff.Ordered : Handoff.None, out next);
                }
            }

            if (next is not { } turn) return;
            (tenant, key, attempt) = turn;
            ++handoffs;
        }
    }

    private DequeueTurn? ReleaseSlot(TenantQueue tenant, KeyQueue key, LocalDependency? dependency, bool handoff = false) =>
        this.ReleaseSlot(tenant, key, dependency, handoff ? Handoff.Concurrent : Handoff.None, out _);

    private DequeueTurn? ReleaseSlot(TenantQueue tenant, KeyQueue key, LocalDependency? dependency, Handoff handoff,
        out OrderedTurn? ordered)
    {
        --tenant.Active;
        --key.Active;
        --this.active;
        ExecutionTelemetry.ChangeActive(-1);
        this.UpdateTurn(tenant, key);
        dependency?.Release(this);
        var next = this.SelectWork(handoff, out ordered);
        this.SignalDrained();
        return next;
    }

    private QueuedAttempt SelectReady(KeyQueue key) => dependencies.Count == 0 ? key.Ordered!.Select() : key.Ordered!.SelectEligible();

    internal void RefreshDependencyEligibility()
    {
        foreach (var tenant in this.tenants.Values)
        {
            foreach (var key in tenant.Keys.Values)
            {
                this.UpdateTurn(tenant, key);
            }
        }
    }

    // Keep the scrape independent of queue topology, without scanning the other keys on each turn.
    private void UpdateTurn(TenantQueue tenant, KeyQueue key)
    {
        int available = key.Concurrent?.Available ?? (dependencies.Count == 0 ? key.Count : key.Ordered!.CountEligible());
        bool keyEligible = available > 0 && key.Active < (limits.FairnessKey?.Concurrency ?? perTenantConcurrency);
        UpdateQueue(tenant.ReadyKeys, key.Turn, keyEligible);
        bool tenantHasSlot = tenant.Active < perTenantConcurrency;
        UpdateQueue(this.turns, tenant.Turn, tenant.ReadyKeys.Count != 0 && tenantHasSlot);

        var keyReady = keyEligible ? available : 0;
        tenant.ReadyPending += keyReady - key.ReadyPending;
        key.ReadyPending = keyReady;
        var blocked = tenantHasSlot ? tenant.Pending - tenant.ReadyPending : tenant.Pending;
        if (blocked != tenant.Blocked)
        {
            int difference = blocked - tenant.Blocked;
            this.blocked += difference;
            ExecutionTelemetry.ChangeBlocked(difference);
            tenant.Blocked = blocked;
        }

        if (key.Active == 0 && key.Count == 0)
        {
            tenant.Keys.Remove(key.Name);
        }

        if (tenant.Active == 0 && tenant.Pending == 0)
        {
            this.tenants.Remove(tenant.Name);
        }
    }

    private static void UpdateQueue<T>(LinkedList<T> turns, LinkedListNode<T> turn, bool eligible)
    {
        if (eligible && turn.List is null) turns.AddLast(turn);
        else if (!eligible && turn.List is not null) turns.Remove(turn);
    }

    private void Transition(QueuedAttempt attempt, LocalWorkState state)
    {
        if (this.history is null && attempt.Notice is null)
        {
            return;
        }

        var now = clock.GetUtcNow();
        this.history?.Transition(attempt.WorkId, state, now);
        if (attempt.Notice is { } notice)
        {
            this.Observer!.Record(notice with { At = now, State = state, AttemptCount = attempt.AttemptCount,
                Duration = attempt.Duration, FailureType = attempt.FailureType });
        }
    }

    private void SignalCapacity()
    {
        this.capacityChanged?.TrySetResult();
        this.capacityChanged = null;
    }

    private void SignalDrained()
    {
        if (this.active == 0 && this.pending == 0)
        {
            this.ClearCallerRelays();
            this.idle?.TrySetResult();
            this.idle = null;
            if (this.stopped)
            {
                this.Observer?.Complete();
                if (!this.aborting && !this.drained.Task.IsCompleted) this.abortSignal.Dispose();
                this.drained.TrySetResult();
            }
        }
    }

    private sealed class TenantQueue(string name)
    {
        internal string Name { get; } = name;

        internal int Active { get; set; }

        internal int Pending { get; set; }

        internal int ReadyPending { get; set; }

        internal int Blocked { get; set; }

        private LinkedListNode<TenantQueue>? turn;

        internal LinkedListNode<TenantQueue> Turn => this.turn ??= new(this);

        internal Dictionary<string, KeyQueue> Keys { get; } = new(StringComparer.Ordinal);

        internal LinkedList<KeyQueue> ReadyKeys { get; } = new();
    }

    private sealed class KeyQueue
    {
        // Above one ticket per logical stripe, each admission mirrors one more source stripe.
        // The compact queue selects every turn until all stripes are mirrored. Admission and
        // removal also update already copied stripes while holding the pool gate.
        private readonly RelaxedDispatchTopology? shallowTopology;
        private ConcurrentKeyQueue? growing;
        private int copiedStripes;

        internal KeyQueue(string name, RelaxedDispatchTopology? topology, bool projected)
        {
            this.Name = name;
            if (topology is null)
            {
                this.Ordered = new(null);
            }
            else if (projected && topology.StripeCount > 1)
            {
                this.shallowTopology = topology;
                this.Ordered = new(topology);
            }
            else
            {
                this.Concurrent = new(topology.StripeCount);
            }
        }

        internal string Name { get; }

        internal int Active { get; set; }

        internal int ReadyPending { get; set; }

        private LinkedListNode<KeyQueue>? turn;

        internal LinkedListNode<KeyQueue> Turn => this.turn ??= new(this);

        internal PendingAttempts? Ordered { get; private set; }

        internal ConcurrentKeyQueue? Concurrent { get; private set; }

        internal int Count => this.Concurrent?.Count ?? this.Ordered!.Count;

        internal void Add(QueuedAttempt attempt)
        {
            if (this.Concurrent is { } queue)
            {
                queue.Add(attempt);
                return;
            }

            var ordered = this.Ordered!;
            if (this.shallowTopology is null || (this.growing is null && ordered.Count < this.shallowTopology.StripeCount))
            {
                ordered.Add(attempt);
                return;
            }

            this.growing ??= new(this.shallowTopology.StripeCount);
            ordered.Add(attempt);
            if (this.shallowTopology.GetStripe(attempt.Rank.AdmissionSequence) < this.copiedStripes)
            {
                this.growing.Add(attempt);
            }

            ordered.CopyStripeTo(this.copiedStripes++, this.growing);
            if (this.copiedStripes == this.shallowTopology.StripeCount)
            {
                this.Concurrent = this.growing;
                this.Ordered = null;
                this.growing = null;
            }
        }

        internal bool Remove(QueuedAttempt attempt)
        {
            if (this.Concurrent is { } concurrent) return concurrent.Cancel(attempt);
            if (!this.Ordered!.Remove(attempt)) return false;
            if (this.growing is { } growing)
            {
                if (this.shallowTopology!.GetStripe(attempt.Rank.AdmissionSequence) < this.copiedStripes)
                    growing.Cancel(attempt);
                if (this.Ordered.Count == 0)
                {
                    this.growing = null;
                    this.copiedStripes = 0;
                }
            }

            return true;
        }

        internal QueuedAttempt Any() => this.Concurrent?.Any() ?? this.Ordered!.Select();
    }

    private sealed class PendingAttempts
    {
        private static readonly IComparer<QueuedAttempt> Order =
            Comparer<QueuedAttempt>.Create(static (left, right) => left.Rank.CompareTo(right.Rank));

        private readonly SortedSet<QueuedAttempt>? exact;
        private readonly RelaxedDispatchTopology? topology;
        private readonly Dictionary<int, SortedSet<QueuedAttempt>>? stripes;
        private readonly ulong[]? occupied;
        private readonly Func<int, QueuedAttempt?>? head;
        private readonly Func<int, QueuedAttempt?>? firstFrom;

        internal PendingAttempts(RelaxedDispatchTopology? topology)
        {
            this.topology = topology;
            if (topology is null)
            {
                this.exact = new(Order);
                return;
            }

            this.stripes = [];
            this.occupied = new ulong[(topology.StripeCount + 63) / 64];
            this.head = this.Head;
            this.firstFrom = this.FirstOccupiedFrom;
        }

        internal int Count { get; private set; }

        internal void CopyStripeTo(int index, ConcurrentKeyQueue target)
        {
            if (!this.stripes!.TryGetValue(index, out var bucket)) return;
            if (bucket.Count == 1)
                target.Add(bucket.Min!);
            else
                foreach (var item in bucket) target.Add(item);
        }

        internal void Add(QueuedAttempt attempt)
        {
            if (this.exact is { } queue)
            {
                queue.Add(attempt);
            }
            else
            {
                int stripe = topology!.GetStripe(attempt.Rank.AdmissionSequence);
                if (!this.stripes!.TryGetValue(stripe, out var bucket))
                {
                    bucket = new(Order);
                    this.stripes.Add(stripe, bucket);
                    this.occupied![stripe >> 6] |= 1UL << (stripe & 63);
                }

                bucket.Add(attempt);
            }

            ++this.Count;
        }

        internal bool Remove(QueuedAttempt attempt)
        {
            if (this.exact is { } queue)
            {
                if (!queue.Remove(attempt))
                {
                    return false;
                }
            }
            else
            {
                int stripe = topology!.GetStripe(attempt.Rank.AdmissionSequence);
                if (!this.stripes!.TryGetValue(stripe, out var bucket) || !bucket.Remove(attempt))
                {
                    return false;
                }

                if (bucket.Count == 0)
                {
                    this.stripes.Remove(stripe);
                    this.occupied![stripe >> 6] &= ~(1UL << (stripe & 63));
                }
            }

            --this.Count;
            return true;
        }

        // Pool and tenant authority have already selected an eligible queue.
        internal QueuedAttempt Select() =>
            (this.exact is { } queue ? queue.Min : topology!.SelectEligible(this.head!, static attempt => attempt.Rank, Random.Shared, this.firstFrom))
            ?? throw new InvalidOperationException("An eligible local queue was empty.");

        internal int CountEligible() => this.exact is { } queue
            ? queue.Count(static item => item.Eligible)
            : this.stripes!.Values.Sum(static stripe => stripe.Count(static item => item.Eligible));

        internal QueuedAttempt SelectEligible() =>
            (this.exact is { } queue ? queue.FirstOrDefault(static item => item.Eligible)
                : topology!.SelectEligible(stripe => this.stripes!.GetValueOrDefault(stripe)?.FirstOrDefault(static item => item.Eligible),
                    static item => item.Rank, Random.Shared))
            ?? throw new InvalidOperationException("A ready key had no eligible attempt.");

        // Selection and removal share the pool gate. Occupancy is authoritative for the
        // dependency-free path, so a miss can jump to exactly the same cyclic successor.
        private QueuedAttempt? FirstOccupiedFrom(int origin)
        {
            var words = this.occupied!;
            int start = origin >> 6;
            ulong suffix = words[start] & (ulong.MaxValue << (origin & 63));
            if (suffix != 0)
            {
                return this.Head((start << 6) + BitOperations.TrailingZeroCount(suffix));
            }

            for (int offset = 1; offset <= words.Length; offset++)
            {
                int index = (start + offset) & (words.Length - 1);
                if (words[index] != 0)
                {
                    return this.Head((index << 6) + BitOperations.TrailingZeroCount(words[index]));
                }
            }

            return null;
        }

        private QueuedAttempt? Head(int stripe) => this.stripes!.GetValueOrDefault(stripe)?.Min;
    }

    private abstract class QueuedAttempt(LocalPool pool, TenantQueue tenant, KeyQueue key, DispatchRank rank)
    {
        private CancellationTokenRegistration cancellation;
        private bool queued = true;

        internal QueuedAttempt? PreviousCallerTicket { get; set; }

        internal QueuedAttempt? NextCallerTicket { get; set; }

        internal void CancelIfQueued() => pool.CancelQueued(tenant, key, this);

        internal int LaneSlot { get; set; }

        internal CallerRelay? CallerRelay { get; set; }

        internal LocalWorkNotification? Notice { get; set; }

        internal LocalDependency? Dependency { get; init; }

        internal bool Eligible => this.Dependency?.IsAvailable != false;

        internal Guid WorkId { get; } = Guid.NewGuid();

        internal DispatchRank Rank { get; } = rank;

        internal void Watch(CancellationToken cancellationToken)
        {
            if (this.CallerRelay is { } relay)
            {
                relay.Watch(this);
            }
            else if (cancellationToken.CanBeCanceled)
            {
                this.cancellation = cancellationToken.UnsafeRegister(static state => ((QueuedAttempt)state!).CancelIfQueued(), this);
                if (!this.queued)
                {
                    this.cancellation.Unregister();
                }
            }
        }

        internal void LeaveQueue()
        {
            this.queued = false;
            if (this.CallerRelay is { } relay) relay.Unwatch(this);
            else this.cancellation.Unregister();
        }

        internal TimeSpan? Duration { get; private protected set; }

        internal string? FailureType { get; private protected set; }

        internal int AttemptCount { get; private protected set; }

        internal abstract void Cancel();

        internal abstract ValueTask RunAsync(CancellationToken abort, Action<LocalWorkState>? finish, CancellationToken workerShutdown = default);
    }

    private sealed class TypedAttempt<TRequest, TResult>(LocalPool pool, TenantQueue tenant, KeyQueue key, DispatchRank rank, LocalDispatchRequest<TRequest> request,
        Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler, TimeProvider clock, long queuedAt,
        CancellationToken cancellationToken)
        : QueuedAttempt(pool, tenant, key, rank)
    {
        private readonly TaskCompletionSource<TResult> completion = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal LocalDispatchTicket<TResult> Ticket => new(this.WorkId, this.completion.Task);

        internal override void Cancel() => this.completion.TrySetCanceled(cancellationToken);

        internal override async ValueTask RunAsync(CancellationToken abort, Action<LocalWorkState>? finish, CancellationToken workerShutdown = default)
        {
            long? started = null;
            CancellationTokenSource? timeout = null;
            try
            {
                abort.ThrowIfCancellationRequested();
                cancellationToken.ThrowIfCancellationRequested();
                var context = new JobAttemptContext(
                    request.Tenant, request.InvocationId, Guid.NewGuid(), request.EffectId ?? request.InvocationId, request.Operation)
                {
                    WorkId = this.WorkId,
                    ActivationId = request.ActivationId,
                    Executable = request.Executable,
                    ResultSnapshot = request.ResultSnapshot,
                };
                started = clock.GetTimestamp();
                ExecutionTelemetry.StartHandler(request.Class, clock.GetElapsedTime(queuedAt, started.Value));
                timeout = request.AttemptTimeout is { } duration ? new CancellationTokenSource(duration, clock) : null;
                var callerSignal = this.CallerRelay?.Token ?? cancellationToken;
                var shutdownSignal = workerShutdown.CanBeCanceled ? workerShutdown : abort;
                using var signal = timeout is not null
                    ? CancellationTokenSource.CreateLinkedTokenSource(callerSignal, shutdownSignal, timeout.Token)
                    : cancellationToken.CanBeCanceled ? CancellationTokenSource.CreateLinkedTokenSource(callerSignal, shutdownSignal) : null;
                var result = await this.ExecuteAsync(context, signal?.Token ?? abort, abort, timeout?.Token ?? default).ConfigureAwait(false);
                abort.ThrowIfCancellationRequested();
                cancellationToken.ThrowIfCancellationRequested();
                timeout?.Token.ThrowIfCancellationRequested();
                this.Duration = clock.GetElapsedTime(started.Value);
                ExecutionTelemetry.Finish(ExecutionTelemetry.Terminal.Succeeded, this.Duration);
                finish?.Invoke(LocalWorkState.Succeeded);
                this.completion.TrySetResult(result);
            }
            catch (Exception) when (cancellationToken.IsCancellationRequested || abort.IsCancellationRequested)
            {
                bool abandoned = abort.IsCancellationRequested && !started.HasValue;
                this.Duration = started.HasValue ? clock.GetElapsedTime(started.Value) : null;
                ExecutionTelemetry.Finish(abandoned ? ExecutionTelemetry.Terminal.Abandoned : ExecutionTelemetry.Terminal.Canceled, this.Duration);
                finish?.Invoke(abandoned ? LocalWorkState.Abandoned : LocalWorkState.Cancelled);
                this.Cancel();
            }
            catch (Exception failure)
            {
                this.Duration = started.HasValue ? clock.GetElapsedTime(started.Value) : null;
                this.FailureType = timeout?.IsCancellationRequested == true ? typeof(TimeoutException).FullName : failure.GetType().FullName;
                ExecutionTelemetry.Finish(ExecutionTelemetry.Terminal.Failed, this.Duration);
                finish?.Invoke(LocalWorkState.Failed);
                this.completion.TrySetException(timeout?.IsCancellationRequested == true
                    ? new TimeoutException("The local handler reached its attempt timeout.", failure) : failure);
            }
            finally
            {
                timeout?.Dispose();
                this.CallerRelay?.Release();
            }
        }

        // Linked-token callbacks may still be queued when an already-canceled source races a retry.
        private async ValueTask<TResult> ExecuteAsync(JobAttemptContext context, CancellationToken signal,
            CancellationToken abort, CancellationToken budget)
        {
            var retry = request.HandlerRetry;
            var delay = retry?.Delay ?? TimeSpan.Zero;
            while (true)
            {
                abort.ThrowIfCancellationRequested();
                cancellationToken.ThrowIfCancellationRequested();
                budget.ThrowIfCancellationRequested();
                ++this.AttemptCount;
                if (this.AttemptCount > 1)
                {
                    ExecutionTelemetry.RetryHandler();
                    context = context with { AttemptId = Guid.NewGuid() };
                }

                try
                {
                    if (retry?.PerAttemptTimeout is not { } duration)
                    {
                        return await handler(context, request.Input, signal).ConfigureAwait(false);
                    }

                    using var timeout = new CancellationTokenSource(duration, clock);
                    using var attempt = CancellationTokenSource.CreateLinkedTokenSource(signal, timeout.Token);
                    try
                    {
                        var result = await handler(context, request.Input, attempt.Token).ConfigureAwait(false);
                        attempt.Token.ThrowIfCancellationRequested();
                        return result;
                    }
                    catch (Exception error) when (timeout.IsCancellationRequested && !signal.IsCancellationRequested)
                    {
                        throw new TimeoutException("The local handler reached its per-attempt timeout.", error);
                    }
                }
                catch (Exception error) when (retry is not null && this.AttemptCount < retry.MaximumAttempts &&
                    !abort.IsCancellationRequested && !cancellationToken.IsCancellationRequested && !budget.IsCancellationRequested &&
                    error is not OperationCanceledException && retry.ShouldRetry(error))
                {
                    if (delay > TimeSpan.Zero)
                    {
                        await Task.Delay(delay, clock, signal).ConfigureAwait(false);
                        if (retry.ExponentialBackoff)
                        {
                            delay = TimeSpan.FromTicks(Math.Min(retry.Budget.Ticks, delay.Ticks * 2));
                        }
                    }
                }
            }
        }
    }
}
