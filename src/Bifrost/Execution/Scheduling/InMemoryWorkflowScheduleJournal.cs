using Strategos.Services;
using Strategos.Services.Scheduling;

namespace Strategos.Execution.Scheduling;

/// <summary>A process-local journal that uses the same cursor and delivery rules as a durable scheduler.</summary>
public sealed partial class InMemoryWorkflowScheduleJournal : IWorkflowScheduleJournal, IWorkflowScheduleAdministration, IWorkflowScheduleHistory, IWorkflowScheduleArchive
{
    private readonly Lock gate = new();
    private readonly WorkflowScheduleLimits limits;
    private readonly WorkflowScheduleCadences? cadences;
    private readonly TimeProvider archiveClock;
    private readonly LocalScheduleEventLog? events;
    private readonly Dictionary<ScheduleScope, (WorkflowScheduleState State, string Fingerprint)> schedules = [];
    private readonly Dictionary<string, Delivery> deliveries = new(StringComparer.Ordinal);
    private readonly Dictionary<string, WorkflowOccurrenceReceipt> archive = new(StringComparer.Ordinal);

    /// <summary>Creates a local journal using the default schedule capacity.</summary>
    public InMemoryWorkflowScheduleJournal()
        : this(new WorkflowScheduleLimits())
    {
    }

    /// <summary>Creates a local journal with the deployment's schedule capacity.</summary>
    public InMemoryWorkflowScheduleJournal(WorkflowScheduleLimits limits)
        : this(limits, null)
    {
    }

    /// <summary>Creates a local journal with the deployment's limits and calendar bindings.</summary>
    public InMemoryWorkflowScheduleJournal(WorkflowScheduleLimits limits, WorkflowScheduleCadences? cadences)
        : this(limits, cadences, TimeProvider.System)
    {
    }

    /// <summary>Creates a local journal with the deployment's limits, calendar bindings and archive clock.</summary>
    public InMemoryWorkflowScheduleJournal(WorkflowScheduleLimits limits, WorkflowScheduleCadences? cadences, TimeProvider archiveClock)
        : this(limits, cadences, archiveClock, null)
    {
    }

    /// <summary>Creates a local journal with an optional bounded event log owned by the host.</summary>
    public InMemoryWorkflowScheduleJournal(WorkflowScheduleLimits limits, WorkflowScheduleCadences? cadences, TimeProvider archiveClock,
        LocalScheduleEventLog? events)
    {
        this.events = events;
        ArgumentNullException.ThrowIfNull(limits);
        limits.Validate();
        this.limits = limits;
        this.cadences = cadences;
        this.archiveClock = archiveClock ?? throw new ArgumentNullException(nameof(archiveClock));
    }

    /// <inheritdoc />
    public ValueTask<ScheduleRegistrationOutcome> RegisterAsync(WorkflowSchedule schedule, CancellationToken cancellationToken = default) =>
        this.RegisterCoreAsync(schedule, null, cancellationToken);

    /// <inheritdoc />
    public ValueTask<ScheduleRegistrationOutcome> ReplaceAsync(ScheduleVersion expected, WorkflowSchedule replacement,
        CancellationToken cancellationToken = default)
    {
        ScheduleOccurrenceCalculator.ValidateReplacement(replacement, expected);
        return this.RegisterCoreAsync(replacement, expected, cancellationToken);
    }

    /// <inheritdoc />
    public ValueTask<ScheduleRegistrationOutcome> CreateAsync(WorkflowSchedule schedule, CancellationToken cancellationToken = default) =>
        this.RegisterCoreAsync(schedule, null, cancellationToken, createOnly: true);

    /// <inheritdoc />
    public ValueTask<ScheduleChangePage> ReadChangesAsync(ScheduleScope scope, long after, int limit, Guid? historyId = null, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return ValueTask.FromResult((this.events ?? throw new InvalidOperationException("Enable local schedule history before constructing the journal."))
            .ReadChanges(scope, after, limit, historyId));
    }

    private ValueTask<ScheduleRegistrationOutcome> RegisterCoreAsync(WorkflowSchedule schedule, ScheduleVersion? expected,
        CancellationToken cancellationToken, bool createOnly = false)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var proposed = this.cadences?.Initialize(schedule) ?? ScheduleOccurrenceCalculator.Initialize(schedule);
        this.limits.ValidateInterval(proposed.Schedule.Definition.Cadence);
        var fingerprint = ScheduleOccurrenceCalculator.RegistrationFingerprint(proposed.Schedule);
        lock (this.gate)
        {
            var exists = this.schedules.TryGetValue(schedule.Scope, out var current);
            if (createOnly && exists && (current.State.Lifecycle == ScheduleLifecycle.Removed
                ? current.State.Schedule.Definition.Generation >= schedule.Definition.Generation
                : current.State.Schedule.Definition.Generation != schedule.Definition.Generation))
            {
                return ValueTask.FromResult(ScheduleRegistrationOutcome.Conflict);
            }

            if (expected is { } version)
            {
                if (ScheduleOccurrenceCalculator.CheckReplacement(exists ? current.State : null, version) is { } rejection)
                {
                    return ValueTask.FromResult(rejection);
                }

                var scope = schedule.Scope;
                var prior = this.DiscoverLocked(scope.Service, scope.Tenant, scope.Key, null, 1).Single();
                proposed = proposed with { Lifecycle = current.State.Lifecycle, PreviousGenerationCheckpoint = prior.LastFiredAt };
            }

            if (exists)
            {
                var generation = current.State.Schedule.Definition.Generation;
                if (generation >= schedule.Definition.Generation)
                {
                    return ValueTask.FromResult(generation > schedule.Definition.Generation
                        ? ScheduleRegistrationOutcome.Superseded
                        : current.Fingerprint == fingerprint ? ScheduleRegistrationOutcome.Duplicate : ScheduleRegistrationOutcome.Conflict);
                }
            }

            if (!exists || current.State!.Lifecycle == ScheduleLifecycle.Removed)
            {
                var installed = this.schedules.Values.Where(entry => entry.State.Schedule.Scope.Service == schedule.Scope.Service &&
                    entry.State.Lifecycle != ScheduleLifecycle.Removed).Select(entry => entry.State.Schedule.Scope).ToArray();
                if (installed.Length >= this.limits.SchedulesPerService ||
                    installed.Count(scope => scope.Tenant == schedule.Scope.Tenant) >= this.limits.SchedulesPerTenant)
                {
                    return ValueTask.FromResult(ScheduleRegistrationOutcome.Capacity);
                }
            }

            foreach (var retired in this.deliveries.Values.Where(delivery => delivery.Pending && delivery.Occurrence.Scope == schedule.Scope))
            {
                retired.Status = WorkflowOccurrenceStatus.Superseded;
                this.NotifyDelivery(retired, this.archiveClock.GetUtcNow());
            }

            this.schedules[schedule.Scope] = (proposed, fingerprint);
            this.events?.Record(new(exists ? LocalScheduleChange.Replaced : LocalScheduleChange.Registered,
                this.archiveClock.GetUtcNow(), schedule.Scope.Service, schedule.Scope, schedule.Definition.Generation, proposed.Revision));
            return ValueTask.FromResult(ScheduleRegistrationOutcome.Registered);
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<ScheduleWake>> ReadDueAsync(
        string service, DateTimeOffset now, int limit, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        now = ScheduleOccurrenceCalculator.CanonicalUtc(now);
        lock (this.gate)
        {
            IReadOnlyList<ScheduleWake> wakes = this.schedules.Values.Select(entry => entry.State.Wake)
                .OfType<ScheduleWake>().Where(wake => wake.Scope.Service == service && wake.DueAt <= now)
                .OrderBy(wake => wake.DueAt).ThenBy(wake => wake.Scope.Tenant, StringComparer.Ordinal)
                .ThenBy(wake => wake.Scope.Key, StringComparer.Ordinal).Take(limit).ToArray();
            return ValueTask.FromResult(wakes);
        }
    }

    /// <inheritdoc />
    public ValueTask<int> ReconcileAsync(ScheduleWake wake, DateTimeOffset now, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(wake);
        cancellationToken.ThrowIfCancellationRequested();
        lock (this.gate)
        {
            if (!schedules.TryGetValue(wake.Scope, out var current) || current.State.Wake != wake || wake.DueAt > now)
            {
                return ValueTask.FromResult(0);
            }

            var plan = this.cadences?.Reconcile(current.State, now) ?? ScheduleOccurrenceCalculator.Reconcile(current.State, now);
            var capacity = this.AvailableDeliveries(wake.Scope, out _);
            var recorded = 0;
            foreach (var occurrence in plan.Occurrences)
            {
                var delivery = new Delivery(occurrence, ScheduleOccurrenceCalculator.CanonicalUtc(now))
                {
                    Status = capacity > 0 ? WorkflowOccurrenceStatus.Pending : WorkflowOccurrenceStatus.Throttled,
                };
                if (!this.archive.ContainsKey(occurrence.Id) && this.deliveries.TryAdd(occurrence.Id, delivery))
                {
                    this.NotifyDelivery(delivery, now);
                    --capacity;
                    ++recorded;
                }
            }

            this.schedules[wake.Scope] = (plan.State, current.Fingerprint);
            if (plan.NewlyMissed > 0)
            {
                this.events?.Record(new(LocalScheduleChange.Missed, now, wake.Scope.Service, wake.Scope, wake.Generation, wake.Revision)
                { MissedCount = plan.NewlyMissed, MissedPolicy = current.State.Schedule.Definition.Missed });
            }

            return ValueTask.FromResult(recorded);
        }
    }

    /// <inheritdoc />
    public ValueTask<ScheduleDeliveryClaim?> ClaimAsync(
        string service, DateTimeOffset now, TimeSpan lease, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ScheduleDeliveryRules.ValidateLease(lease);
        now = ScheduleOccurrenceCalculator.CanonicalUtc(now);
        var expiresAt = ScheduleDeliveryRules.ExpireAt(now, lease);
        int expiredCount = 0;
        ScheduleDeliveryClaim? claim = null;
        lock (this.gate)
        {
            foreach (var expired in this.deliveries.Values.Where(delivery => delivery.Pending &&
                         delivery.Occurrence.Scope.Service == service && delivery.Occurrence.AdmissionDeadline <= now))
            {
                expired.Reason = "DeadlineElapsed";
                expired.Status = WorkflowOccurrenceStatus.NeedsReview;
                this.NotifyDelivery(expired, now);
                expiredCount++;
            }

            var next = this.deliveries.Values.Where(delivery => delivery.Pending && delivery.AvailableAt <= now &&
                        delivery.LeaseExpiresAt <= now && delivery.Occurrence.Scope.Service == service
                        && this.IsCurrent(delivery.Occurrence))
                .OrderBy(delivery => delivery.Occurrence.NominalAt)
                .ThenBy(delivery => delivery.Occurrence.Scope.Tenant, StringComparer.Ordinal)
                .ThenBy(delivery => delivery.Occurrence.Scope.Key, StringComparer.Ordinal)
                .FirstOrDefault();
            if (next is not null)
            {
                next.Lease = Guid.NewGuid();
                next.LeaseExpiresAt = expiresAt;
                claim = new(next.Occurrence, next.Lease, expiresAt);
            }
        }

        WorkflowScheduleRunner.RecordSettlement(WorkflowOccurrenceStatus.NeedsReview, expiredCount);
        return ValueTask.FromResult(claim);
    }

    /// <inheritdoc />
    public ValueTask<bool> SettleAsync(ScheduleDeliveryClaim claim, ScheduleSettlement settlement,
        DateTimeOffset now, DateTimeOffset? retryAt = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(claim);
        cancellationToken.ThrowIfCancellationRequested();
        now = ScheduleOccurrenceCalculator.CanonicalUtc(now);
        var retry = ScheduleDeliveryRules.RetryAt(settlement, now, retryAt);
        WorkflowOccurrenceStatus status;
        lock (this.gate)
        {
            var delivery = this.FindLiveDelivery(claim, now);
            if (delivery is null)
            {
                return ValueTask.FromResult(false);
            }

            Settle(delivery, settlement, retry);
            status = delivery.Status;
            this.NotifyDelivery(delivery, now);
        }

        WorkflowScheduleRunner.RecordSettlement(status, 1, now - claim.Occurrence.NominalAt);
        return ValueTask.FromResult(true);
    }

    /// <summary>Offers a live occurrence to a non-waiting local queue before a generation can be replaced.</summary>
    /// <remarks>The queue offer must be synchronous, with request projections computed outside the journal lock.</remarks>
    public bool OfferLocal(
        ScheduleDeliveryClaim claim, DateTimeOffset now, TimeSpan retryDelay,
        Func<WorkflowOccurrence, ScheduleSettlement> offer, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(offer);
        return this.OfferLocal(claim, now, retryDelay, occurrence => (offer(occurrence), null, null), cancellationToken) is not null;
    }

    internal ScheduleSettlement? OfferLocal(ScheduleDeliveryClaim claim, DateTimeOffset now, TimeSpan retryDelay,
        Func<WorkflowOccurrence, (ScheduleSettlement Settlement, Guid? WorkId, string? Reason)> offer, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(claim);
        ArgumentNullException.ThrowIfNull(offer);
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentOutOfRangeException.ThrowIfLessThan(retryDelay.Ticks, TimeSpan.TicksPerMicrosecond, nameof(retryDelay));
        now = ScheduleOccurrenceCalculator.CanonicalUtc(now);
        WorkflowOccurrenceStatus status;
        ScheduleSettlement? result = null;
        lock (this.gate)
        {
            var delivery = this.FindLiveDelivery(claim, now);
            if (delivery is null)
            {
                return null;
            }

            if (delivery.Occurrence.AdmissionDeadline > now)
            {
                var (settlement, workId, reason) = offer(delivery.Occurrence);
                result = settlement;
                DateTimeOffset? retry = settlement == ScheduleSettlement.Deferred ? now + retryDelay : null;
                Settle(delivery, settlement, ScheduleDeliveryRules.RetryAt(settlement, now, retry), reason);
                delivery.WorkId = workId;
                if (settlement == ScheduleSettlement.Delivered && workId is not null)
                {
                    delivery.DeliveredAt = now;
                }
            }
            else
            {
                delivery.Reason = "DeadlineElapsed";
                delivery.Status = WorkflowOccurrenceStatus.NeedsReview;
            }

            status = delivery.Status;
            this.NotifyDelivery(delivery, now);
        }

        WorkflowScheduleRunner.RecordSettlement(status, 1, now - claim.Occurrence.NominalAt);
        return result;
    }

    /// <inheritdoc />
    public ValueTask<WorkflowScheduleState?> ReadScheduleAsync(ScheduleScope scope, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(scope);
        cancellationToken.ThrowIfCancellationRequested();
        lock (this.gate)
        {
            return ValueTask.FromResult(this.schedules.TryGetValue(scope, out var current) &&
                current.State.Lifecycle != ScheduleLifecycle.Removed ? current.State : null);
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<WorkflowScheduleState>> ReadSchedulesAsync(string service, string tenant,
        string? afterKey = null, int limit = 100, CancellationToken cancellationToken = default)
    {
        ScheduleDeliveryRules.ValidateSchedulePage(service, tenant, afterKey, limit);
        cancellationToken.ThrowIfCancellationRequested();
        lock (this.gate)
        {
            return ValueTask.FromResult<IReadOnlyList<WorkflowScheduleState>>(this.schedules.Values.Select(entry => entry.State)
                .Where(state => state.Schedule.Scope.Service == service && state.Schedule.Scope.Tenant == tenant &&
                    state.Lifecycle != ScheduleLifecycle.Removed && string.CompareOrdinal(state.Schedule.Scope.Key, afterKey) > 0)
                .OrderBy(state => state.Schedule.Scope.Key, StringComparer.Ordinal).Take(limit).ToArray());
        }
    }

    /// <inheritdoc />
    public ValueTask<ScheduleControlResult> ChangeLifecycleAsync(ScheduleScope scope, ScheduleVersion expected,
        ScheduleControl control, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(scope);
        cancellationToken.ThrowIfCancellationRequested();
        lock (this.gate)
        {
            var found = this.schedules.TryGetValue(scope, out var current);
            var result = ScheduleOccurrenceCalculator.ChangeLifecycle(found ? current.State : null, expected, control);
            if (result.Outcome == ScheduleControlOutcome.Updated)
            {
                this.schedules[scope] = (result.State!, current.Fingerprint);
                _ = this.cadences?.IsFaulted(result.State!);
                var change = control switch
                {
                    ScheduleControl.Pause => LocalScheduleChange.Paused,
                    ScheduleControl.Resume => LocalScheduleChange.Resumed,
                    _ => LocalScheduleChange.Removed,
                };
                this.events?.Record(new(change, this.archiveClock.GetUtcNow(), scope.Service, scope, expected.Generation, result.State!.Revision));
            }

            return ValueTask.FromResult(result);
        }
    }

    /// <inheritdoc />
    public ValueTask<ManualScheduleResult> TriggerAsync(ScheduleScope scope, ScheduleVersion expected, string requestId,
        DateTimeOffset now, CancellationToken cancellationToken = default)
    {
        ScheduleOccurrenceCalculator.ValidateVersion(expected);
        cancellationToken.ThrowIfCancellationRequested();
        var id = ScheduleOccurrenceCalculator.ManualOccurrenceId(scope, requestId);
        lock (this.gate)
        {
            if (this.ReadReceipt(scope, id) is { } prior)
            {
                return ValueTask.FromResult(prior.Occurrence.Generation == expected.Generation &&
                    prior.Occurrence.ScheduleRevision == expected.Revision
                    ? new ManualScheduleResult(ManualScheduleOutcome.Duplicate, id)
                    : new ManualScheduleResult(ManualScheduleOutcome.Conflict));
            }

            if (!this.schedules.TryGetValue(scope, out var current) || current.State.Lifecycle == ScheduleLifecycle.Removed)
            {
                return ValueTask.FromResult(new ManualScheduleResult(ManualScheduleOutcome.Missing));
            }

            if (current.State.Schedule.Definition.Generation != expected.Generation || current.State.Revision != expected.Revision)
            {
                return ValueTask.FromResult(new ManualScheduleResult(ManualScheduleOutcome.Conflict));
            }

            if (this.AvailableDeliveries(scope, out var manual) == 0 || manual >= this.limits.ManualSlotsPerService)
            {
                return ValueTask.FromResult(new ManualScheduleResult(ManualScheduleOutcome.Capacity));
            }

            var occurrence = ScheduleOccurrenceCalculator.ManualOccurrence(current.State, requestId, now);
            this.deliveries.Add(id, new Delivery(occurrence, occurrence.NominalAt) { IsManual = true });
            this.events?.Record(new(LocalScheduleChange.Triggered, now, scope.Service, scope, expected.Generation, expected.Revision)
            { OccurrenceId = id });
            return ValueTask.FromResult(new ManualScheduleResult(ManualScheduleOutcome.Accepted, id));
        }
    }

    /// <inheritdoc />
    public ValueTask<WorkflowOccurrenceReceipt?> ReadOccurrenceAsync(ScheduleScope scope, string occurrenceId,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentException.ThrowIfNullOrWhiteSpace(occurrenceId);
        cancellationToken.ThrowIfCancellationRequested();
        lock (this.gate)
        {
            return ValueTask.FromResult(this.ReadReceipt(scope, occurrenceId));
        }
    }

    /// <inheritdoc />
    public ValueTask<WorkflowOccurrenceHistoryPage> ReadHistoryAsync(ScheduleScope scope, WorkflowOccurrenceStatus? status = null,
        WorkflowOccurrenceHistoryCursor? after = null, int limit = 100, CancellationToken cancellationToken = default)
    {
        ScheduleDeliveryRules.ValidateHistoryPage(scope, status, after, limit);
        cancellationToken.ThrowIfCancellationRequested();
        lock (this.gate)
        {
            var matches = this.deliveries.Values.Where(delivery => Matches(delivery.Occurrence, delivery.Status)).Select(Receipt)
                .Concat(this.archive.Values.Where(receipt => Matches(receipt.Occurrence, receipt.Status)))
                .OrderBy(receipt => receipt.Occurrence.NominalAt)
                .ThenBy(receipt => receipt.Occurrence.Id, StringComparer.Ordinal)
                .Take(limit + 1).ToList();
            return ValueTask.FromResult(ScheduleDeliveryRules.HistoryPage(scope, status, matches, limit));
        }

        bool Matches(WorkflowOccurrence occurrence, WorkflowOccurrenceStatus actual) =>
            occurrence.Scope == scope && (!status.HasValue || actual == status) &&
            (after is null || occurrence.NominalAt > after.NominalAt ||
                (occurrence.NominalAt == after.NominalAt && string.CompareOrdinal(occurrence.Id, after.OccurrenceId) > 0));
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<string>> ArchiveDeliveredAsync(ScheduleScope scope, IReadOnlyCollection<string> occurrenceIds,
        DateTimeOffset admissionCutoff, bool dryRun = true, CancellationToken cancellationToken = default)
    {
        var ids = ScheduleDeliveryRules.ArchiveIds(scope, occurrenceIds);
        cancellationToken.ThrowIfCancellationRequested();
        var now = this.archiveClock.GetUtcNow();
        var cutoff = ScheduleOccurrenceCalculator.CanonicalUtc(admissionCutoff <= now ? admissionCutoff : now);
        var archived = new List<string>(ids.Length);
        lock (this.gate)
        {
            foreach (string id in ids)
            {
                if (this.deliveries.GetValueOrDefault(id) is not { Status: WorkflowOccurrenceStatus.Delivered, WorkId: not null } delivery ||
                    delivery.Occurrence.Scope != scope || delivery.Occurrence.AdmissionDeadline > cutoff)
                {
                    continue;
                }

                if (!dryRun)
                {
                    this.Archive(delivery);
                }

                archived.Add(id);
            }
        }

        if (!dryRun)
        {
            WorkflowScheduleRunner.RecordArchive(archived.Count);
        }

        return ValueTask.FromResult<IReadOnlyList<string>>(archived.AsReadOnly());
    }

    internal void SweepRetention(LocalScheduleRetentionPolicy policy, int batchSize, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(this.archiveClock.GetUtcNow());
        int archived = 0;
        lock (this.gate)
        {
            var confirmed = this.deliveries.Values.Where(delivery => delivery.Occurrence.Scope == policy.Scope &&
                    delivery.Status == WorkflowOccurrenceStatus.Delivered && delivery.WorkId.HasValue && delivery.DeliveredAt.HasValue)
                .OrderBy(delivery => delivery.DeliveredAt).ThenBy(delivery => delivery.Occurrence.Id, StringComparer.Ordinal).ToArray();
            int excess = confirmed.Count(delivery => !delivery.IsManual) - policy.AutomaticHistoryLimit;
            foreach (var delivery in confirmed)
            {
                bool eligible = delivery.IsManual
                    ? now - delivery.DeliveredAt!.Value >= policy.ManualReceiptRetention
                    : excess-- > 0;
                if (eligible && delivery.Occurrence.AdmissionDeadline <= now)
                {
                    this.Archive(delivery);
                    if (++archived == batchSize)
                    {
                        break;
                    }
                }
            }
        }

        WorkflowScheduleRunner.RecordArchive(archived);
    }

    private void Archive(Delivery delivery)
    {
        this.archive.Add(delivery.Occurrence.Id, Receipt(delivery));
        this.deliveries.Remove(delivery.Occurrence.Id);
    }

    private WorkflowOccurrenceReceipt? ReadReceipt(ScheduleScope scope, string occurrenceId)
    {
        var receipt = this.deliveries.TryGetValue(occurrenceId, out var delivery)
            ? Receipt(delivery) : this.archive.GetValueOrDefault(occurrenceId);
        return receipt?.Occurrence.Scope == scope ? receipt : null;
    }

    private static WorkflowOccurrenceReceipt Receipt(Delivery delivery) =>
        new(delivery.Occurrence, delivery.Status, delivery.WorkId) { Reason = delivery.Reason };

    internal void NotifyHostFault(string service, string errorType, DateTimeOffset now) =>
        this.events?.Record(new(LocalScheduleChange.Fault, now, service) { ErrorType = errorType });

    private void NotifyDelivery(Delivery delivery, DateTimeOffset now)
    {
        var occurrence = delivery.Occurrence;
        this.events?.Record(new(LocalScheduleChange.Occurrence, now, occurrence.Scope.Service, occurrence.Scope,
            occurrence.Generation, occurrence.ScheduleRevision)
        { OccurrenceId = occurrence.Id, WorkId = delivery.WorkId, Status = delivery.Status });
    }

    private int AvailableDeliveries(ScheduleScope scope, out int manual)
    {
        var pending = this.deliveries.Values.Where(delivery => delivery.Pending &&
            delivery.Occurrence.Scope.Service == scope.Service).ToArray();
        manual = pending.Count(delivery => delivery.IsManual);
        return ScheduleDeliveryRules.AvailableDeliveries(this.limits, pending.Length,
            pending.Count(delivery => delivery.Occurrence.Scope.Tenant == scope.Tenant));
    }

    private Delivery? FindLiveDelivery(ScheduleDeliveryClaim claim, DateTimeOffset now)
    {
        var occurrence = claim.Occurrence;
        return this.deliveries.TryGetValue(occurrence.Id, out var delivery) && delivery.Pending &&
            delivery.Lease == claim.Token && delivery.Occurrence == occurrence && delivery.LeaseExpiresAt > now && this.IsCurrent(delivery.Occurrence)
            ? delivery : null;
    }

    private static void Settle(Delivery delivery, ScheduleSettlement settlement, DateTimeOffset? retry, string? reason = null)
    {
        if (retry is { } next && next < delivery.Occurrence.AdmissionDeadline)
        {
            delivery.AvailableAt = next;
            delivery.LeaseExpiresAt = DateTimeOffset.MinValue;
            delivery.Lease = Guid.Empty;
        }
        else
        {
            delivery.Reason = retry.HasValue ? "DeadlineElapsed" : reason;
            delivery.Status = settlement switch
            {
                ScheduleSettlement.Delivered => WorkflowOccurrenceStatus.Delivered,
                ScheduleSettlement.Rejected => WorkflowOccurrenceStatus.Rejected,
                _ => WorkflowOccurrenceStatus.NeedsReview,
            };
        }
    }

    private bool IsCurrent(WorkflowOccurrence occurrence) =>
        this.schedules.TryGetValue(occurrence.Scope, out var schedule) && schedule.State.Schedule.Definition.Generation == occurrence.Generation;

    private sealed class Delivery(WorkflowOccurrence occurrence, DateTimeOffset availableAt)
    {
        internal WorkflowOccurrence Occurrence { get; } = occurrence;

        internal DateTimeOffset AvailableAt { get; set; } = availableAt;

        internal Guid Lease { get; set; }

        internal DateTimeOffset LeaseExpiresAt { get; set; } = DateTimeOffset.MinValue;

        internal WorkflowOccurrenceStatus Status { get; set; }

        internal Guid? WorkId { get; set; }

        internal string? Reason { get; set; }

        internal DateTimeOffset? DeliveredAt { get; set; }

        internal bool IsManual { get; init; }

        internal bool Pending => this.Status == WorkflowOccurrenceStatus.Pending;
    }
}

/// <summary>Shared validation and canonical timestamps for lease and retry enforcement.</summary>
public static class ScheduleDeliveryRules
{
    /// <summary>Returns the remaining delivery slots satisfying both journal dimensions.</summary>
    public static int AvailableDeliveries(WorkflowScheduleLimits limits, long servicePending, long tenantPending) =>
        (int)Math.Max(0, Math.Min(limits.PendingPerService - servicePending, limits.PendingPerTenant - tenantPending));

    /// <summary>Validates tenant-specific registry page bounds and the exclusive schedule key.</summary>
    public static void ValidateSchedulePage(string service, string tenant, string? afterKey, int limit)
    {
        _ = new OperationKey(service);
        _ = new OperationKey(tenant);
        if (afterKey is not null)
        {
            _ = new OperationKey(afterKey);
        }

        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(limit, 100);
    }

    /// <summary>Validates a bounded history seek within the trusted scope and requested status.</summary>
    public static void ValidateHistoryPage(ScheduleScope scope, WorkflowOccurrenceStatus? status,
        WorkflowOccurrenceHistoryCursor? after, int limit)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ValidateSchedulePage(scope.Service, scope.Tenant, scope.Key, limit);
        if (status.HasValue && !Enum.IsDefined(status.Value))
        {
            throw new ArgumentOutOfRangeException(nameof(status));
        }

        if (after is not null && (after.Scope != scope || after.Status != status ||
            after.NominalAt.Offset != TimeSpan.Zero || after.NominalAt != ScheduleOccurrenceCalculator.CanonicalUtc(after.NominalAt) ||
            after.OccurrenceId is not { Length: 64 } || !after.OccurrenceId.All(char.IsAsciiHexDigitLower)))
        {
            throw new ArgumentException("Use a history cursor for the same schedule scope and status filter.", nameof(after));
        }
    }

    /// <summary>Returns the selected receipts and an exclusive cursor when another receipt exists.</summary>
    /// <remarks>The journal supplies the ordered matches with at most one lookahead row.</remarks>
    public static WorkflowOccurrenceHistoryPage HistoryPage(ScheduleScope scope, WorkflowOccurrenceStatus? status,
        List<WorkflowOccurrenceReceipt> matches, int limit)
    {
        WorkflowOccurrenceHistoryCursor? next = null;
        if (matches.Count > limit)
        {
            var last = matches[limit - 1].Occurrence;
            next = new(scope, status, last.NominalAt, last.Id);
            matches.RemoveAt(limit);
        }

        return new(matches.AsReadOnly(), next);
    }

    /// <summary>Validates and copies one bounded selection of exact occurrence IDs.</summary>
    public static string[] ArchiveIds(ScheduleScope scope, IReadOnlyCollection<string> occurrenceIds)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentNullException.ThrowIfNull(occurrenceIds);
        var ids = occurrenceIds.Take(101).ToArray();
        ValidateSchedulePage(scope.Service, scope.Tenant, scope.Key, ids.Length);

        if (ids.Any(id => id is not { Length: 64 } || !id.All(char.IsAsciiHexDigitLower)) ||
            ids.Distinct(StringComparer.Ordinal).Count() != ids.Length)
        {
            throw new ArgumentException("Select distinct canonical occurrence IDs.", nameof(occurrenceIds));
        }

        Array.Sort(ids, StringComparer.Ordinal);
        return ids;
    }

    /// <summary>Requires a positive lease representable in both journals.</summary>
    public static void ValidateLease(TimeSpan lease) =>
        ArgumentOutOfRangeException.ThrowIfLessThan(lease.Ticks, TimeSpan.TicksPerMicrosecond, nameof(lease));

    /// <summary>Finds the canonical expiry of a delivery lease.</summary>
    public static DateTimeOffset ExpireAt(DateTimeOffset now, TimeSpan lease) =>
        ScheduleOccurrenceCalculator.CanonicalUtc(now + lease);

    /// <summary>Checks and normalizes the next attempt time for a validated settlement.</summary>
    public static DateTimeOffset? RetryAt(ScheduleSettlement settlement, DateTimeOffset now, DateTimeOffset? retryAt)
    {
        if (!Enum.IsDefined(settlement) || (settlement == ScheduleSettlement.Deferred) != retryAt.HasValue)
        {
            throw new ArgumentException("Only a deferred delivery requires a retry time.", nameof(settlement));
        }

        if (retryAt is { } value)
        {
            var normalized = ScheduleOccurrenceCalculator.CanonicalUtc(value);
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(normalized, now, nameof(retryAt));
            return normalized;
        }

        return null;
    }
}
