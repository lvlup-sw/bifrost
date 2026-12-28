// =============================================================================
// <copyright file="InMemoryWorkflowScheduleJournal.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Services;
using Bifrost.Services.Scheduling;

namespace Bifrost.Execution.Scheduling;

/// <summary>A process-local journal that uses the same cursor and delivery rules as a durable scheduler.</summary>
public sealed partial class InMemoryWorkflowScheduleJournal : IWorkflowScheduleJournal, IWorkflowScheduleAdministration, IWorkflowScheduleHistory, IWorkflowScheduleArchive
{
    private static readonly Comparison<ScheduleWake> WakeComparison = CompareWakes;
    private static readonly Comparison<WorkflowScheduleState> ScheduleKeyComparison =
        static (a, b) => string.CompareOrdinal(a.Schedule.Scope.Key, b.Schedule.Scope.Key);
    private static readonly Comparison<WorkflowOccurrenceReceipt> ReceiptComparison = CompareReceipts;
    private static readonly Comparison<WorkflowOccurrenceReceipt> ReverseReceiptComparison = static (left, right) => CompareReceipts(right, left);
    private static readonly Comparison<Delivery> ConfirmedDeliveryComparison = CompareConfirmedDeliveries;

    private readonly Lock gate = new();
    private WorkflowScheduleLimits limits;
    private readonly WorkflowScheduleCadences? cadences;
    private readonly TimeProvider archiveClock;
    private readonly LocalScheduleEventLog? events;
    private readonly Dictionary<ScheduleScope, ScheduleEntry> schedules = [];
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
    public ValueTask<ScheduleRegistrationOutcome> RegisterAsync(WorkflowSchedule schedule, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(schedule);
        return this.RegisterCoreAsync(schedule, null, cancellationToken);
    }

    /// <inheritdoc />
    public ValueTask<ScheduleRegistrationOutcome> ReplaceAsync(ScheduleVersion expected, WorkflowSchedule replacement,
        CancellationToken cancellationToken = default)
    {
        ScheduleOccurrenceCalculator.ValidateReplacement(replacement, expected);
        return this.RegisterCoreAsync(replacement, expected, cancellationToken);
    }

    /// <inheritdoc />
    public ValueTask<ScheduleRegistrationOutcome> CreateAsync(WorkflowSchedule schedule, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(schedule);
        return this.RegisterCoreAsync(schedule, null, cancellationToken, createOnly: true);
    }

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
        if (this.cadences is null && expected is null && !createOnly && schedule?.Scope is { } fastScope)
        {
            lock (this.gate)
            {
                if (this.schedules.TryGetValue(fastScope, out var fastCurrent)
                    && ReferenceEquals(fastCurrent.InstalledInput, schedule))
                {
                    return ValueTask.FromResult(ScheduleRegistrationOutcome.Duplicate);
                }
            }
        }

        if (schedule?.ExecutionTimeout is not null || schedule?.AttemptRetry is not null)
        {
            throw new NotSupportedException("Calendar attempt policies require supervised durable jobs.");
        }

        var proposed = this.cadences?.Initialize(schedule!) ?? ScheduleOccurrenceCalculator.Initialize(schedule!);
        this.limits.ValidateInterval(proposed.Schedule.Definition.Cadence);

        lock (this.gate)
        {
            return ValueTask.FromResult(this.RegisterLocked(schedule!, proposed, expected, createOnly));
        }
    }

    private ScheduleRegistrationOutcome RegisterLocked(
        WorkflowSchedule schedule,
        WorkflowScheduleState proposed,
        ScheduleVersion? expected,
        bool createOnly)
    {
        string? computedFingerprint = null;
        var exists = this.schedules.TryGetValue(schedule.Scope, out var current);
        if (createOnly && exists && (current.State.Lifecycle == ScheduleLifecycle.Removed
            ? current.State.Schedule.Definition.Generation >= schedule.Definition.Generation
            : current.State.Schedule.Definition.Generation != schedule.Definition.Generation))
        {
            return ScheduleRegistrationOutcome.Conflict;
        }

        if (expected is { } version)
        {
            if (ScheduleOccurrenceCalculator.CheckReplacement(exists ? current.State : null, version) is { } rejection)
            {
                return rejection;
            }

            var scope = schedule.Scope;
            var prior = this.DiscoverSingleLocked(scope.Service, scope.Tenant, scope.Key)!;
            proposed = proposed with { Lifecycle = current.State.Lifecycle, PreviousGenerationCheckpoint = prior.LastFiredAt };
        }

        if (exists && this.TryResolveExistingGenerationLocked(current, schedule, proposed, expected, ref computedFingerprint) is { } existingOutcome)
        {
            return existingOutcome;
        }

        if ((!exists || current.State.Lifecycle == ScheduleLifecycle.Removed) && !this.HasScheduleCapacityLocked(schedule.Scope))
        {
            return ScheduleRegistrationOutcome.Capacity;
        }

        computedFingerprint ??= ScheduleOccurrenceCalculator.RegistrationFingerprint(proposed.Schedule);
        var retiredAt = this.SupersedePendingDeliveriesLocked(schedule.Scope);
        this.schedules[schedule.Scope] = new ScheduleEntry(proposed, computedFingerprint, schedule, proposed.Wake);
        this.events?.Record(new(exists ? LocalScheduleChange.Replaced : LocalScheduleChange.Registered,
            retiredAt ?? this.archiveClock.GetUtcNow(), schedule.Scope.Service, schedule.Scope, schedule.Definition.Generation, proposed.Revision));
        return ScheduleRegistrationOutcome.Registered;
    }

    private ScheduleRegistrationOutcome? TryResolveExistingGenerationLocked(
        ScheduleEntry current,
        WorkflowSchedule schedule,
        WorkflowScheduleState proposed,
        ScheduleVersion? expected,
        ref string? computedFingerprint)
    {
        var generation = current.State.Schedule.Definition.Generation;
        if (generation > schedule.Definition.Generation)
        {
            return ScheduleRegistrationOutcome.Superseded;
        }

        if (generation != schedule.Definition.Generation)
        {
            return null;
        }

        if (ReferenceEquals(current.InstalledInput, schedule) || ReferenceEquals(current.State.Schedule, proposed.Schedule))
        {
            return ScheduleRegistrationOutcome.Duplicate;
        }

        computedFingerprint = ScheduleOccurrenceCalculator.RegistrationFingerprint(proposed.Schedule);
        if (string.Equals(current.Fingerprint, computedFingerprint, StringComparison.Ordinal))
        {
            return ScheduleRegistrationOutcome.Duplicate;
        }

        return expected is null && ScheduleOccurrenceCalculator.DiffersOnlyInGraphDigest(
                current.Fingerprint, current.State.Schedule.GraphDigest, proposed.Schedule)
            ? this.RebindLocked(current, schedule, computedFingerprint)
            : ScheduleRegistrationOutcome.Conflict;
    }

    private bool HasScheduleCapacityLocked(ScheduleScope scope)
    {
        int serviceInstalled = 0;
        int tenantInstalled = 0;
        foreach (var entry in this.schedules.Values)
        {
            var entryState = entry.State;
            if (entryState.Lifecycle == ScheduleLifecycle.Removed
                || !string.Equals(entryState.Schedule.Scope.Service, scope.Service, StringComparison.Ordinal))
            {
                continue;
            }

            serviceInstalled++;
            if (string.Equals(entryState.Schedule.Scope.Tenant, scope.Tenant, StringComparison.Ordinal))
            {
                tenantInstalled++;
            }
        }

        return serviceInstalled < this.limits.SchedulesPerService && tenantInstalled < this.limits.SchedulesPerTenant;
    }

    private DateTimeOffset? SupersedePendingDeliveriesLocked(ScheduleScope scope)
    {
        DateTimeOffset? retiredAt = null;
        foreach (var candidate in this.deliveries.Values)
        {
            if (!candidate.Pending || candidate.Occurrence.Scope != scope)
            {
                continue;
            }

            candidate.Status = WorkflowOccurrenceStatus.Superseded;
            retiredAt ??= this.archiveClock.GetUtcNow();
            this.NotifyDelivery(candidate, retiredAt.Value);
        }

        return retiredAt;
    }

    /// <summary>Reads the schedule capacity this journal enforces.</summary>
    /// <param name="service">The schedule service.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The limits in force.</returns>
    public ValueTask<WorkflowScheduleLimits?> ReadScheduleLimitsAsync(string service, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(service);
        cancellationToken.ThrowIfCancellationRequested();
        lock (this.gate)
        {
            return ValueTask.FromResult<WorkflowScheduleLimits?>(this.limits);
        }
    }

    /// <summary>Replaces the schedule capacity this journal enforces and returns the limits it replaced.</summary>
    /// <param name="service">The schedule service.</param>
    /// <param name="replacement">The new capacity.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The limits that were in force before.</returns>
    public ValueTask<WorkflowScheduleLimits?> ChangeScheduleLimitsAsync(string service, WorkflowScheduleLimits replacement,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(service);
        ArgumentNullException.ThrowIfNull(replacement);
        cancellationToken.ThrowIfCancellationRequested();
        replacement.Validate();
        lock (this.gate)
        {
            var previous = this.limits;
            this.limits = replacement;
            return ValueTask.FromResult<WorkflowScheduleLimits?>(previous);
        }
    }

    // Moves the stored schedule and its undelivered occurrences to the new digest; cadence, wake and revision stay as they were.
    // A live claim names the old occurrence and can no longer settle, so its lease is released with the change; otherwise the
    // occurrence would wait out that lease and could pass its deadline undelivered.
    private ScheduleRegistrationOutcome RebindLocked(ScheduleEntry current, WorkflowSchedule schedule, string fingerprint)
    {
        var digest = schedule.GraphDigest;
        var state = current.State with { Schedule = current.State.Schedule with { GraphDigest = digest } };
        this.schedules[schedule.Scope] = new ScheduleEntry(state, fingerprint, schedule, current.Wake);
        foreach (var delivery in this.deliveries.Values)
        {
            if (!delivery.Pending
                || delivery.Occurrence.Scope != schedule.Scope
                || delivery.Occurrence.Generation != schedule.Definition.Generation)
            {
                continue;
            }

            delivery.Occurrence = delivery.Occurrence with { GraphDigest = digest };
            delivery.Lease = Guid.Empty;
            delivery.LeaseExpiresAt = DateTimeOffset.MinValue;
        }

        return ScheduleRegistrationOutcome.Rebound;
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
            return ValueTask.FromResult(this.ReadDueLocked(service, now, limit));
        }
    }

    private IReadOnlyList<ScheduleWake> ReadDueLocked(string service, DateTimeOffset now, int limit)
    {
        if (limit == 1)
        {
            var best = this.FindEarliestDueWakeLocked(service, now);
            return best is null ? Array.Empty<ScheduleWake>() : [best];
        }

        List<ScheduleWake>? matching = null;
        foreach (var entry in this.schedules.Values)
        {
            if (entry.Wake is not { } wake
                || wake.DueAt > now
                || !string.Equals(wake.Scope.Service, service, StringComparison.Ordinal))
            {
                continue;
            }

            matching ??= new List<ScheduleWake>(Math.Min(limit, 8));
            matching.Add(wake);
        }

        if (matching is null)
        {
            return Array.Empty<ScheduleWake>();
        }

        matching.Sort(WakeComparison);
        if (matching.Count > limit)
        {
            matching.RemoveRange(limit, matching.Count - limit);
        }

        return matching;
    }

    private ScheduleWake? FindEarliestDueWakeLocked(string service, DateTimeOffset now)
    {
        ScheduleWake? best = null;
        foreach (var entry in this.schedules.Values)
        {
            if (entry.Wake is not { } wake
                || wake.DueAt > now
                || !string.Equals(wake.Scope.Service, service, StringComparison.Ordinal))
            {
                continue;
            }

            if (best is null || CompareWakes(wake, best) < 0)
            {
                best = wake;
            }
        }

        return best;
    }

    /// <inheritdoc />
    public ValueTask<int> ReconcileAsync(ScheduleWake wake, DateTimeOffset now, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(wake);
        cancellationToken.ThrowIfCancellationRequested();
        lock (this.gate)
        {
            return ValueTask.FromResult(this.ReconcileLocked(wake, now));
        }
    }

    private int ReconcileLocked(ScheduleWake wake, DateTimeOffset now)
    {
        if (!this.schedules.TryGetValue(wake.Scope, out var current) || current.Wake != wake || wake.DueAt > now)
        {
            return 0;
        }

        var plan = this.cadences?.Reconcile(current.State, now) ?? ScheduleOccurrenceCalculator.Reconcile(current.State, now);
        var capacity = this.AvailableDeliveries(wake.Scope, out _);
        var recorded = 0;
        var canonicalNow = ScheduleOccurrenceCalculator.CanonicalUtc(now);
        foreach (var occurrence in plan.Occurrences)
        {
            var delivery = new Delivery(occurrence, canonicalNow)
            {
                Status = capacity > 0 ? WorkflowOccurrenceStatus.Pending : WorkflowOccurrenceStatus.Throttled,
            };
            if (this.archive.ContainsKey(occurrence.Id) || !this.deliveries.TryAdd(occurrence.Id, delivery))
            {
                continue;
            }

            this.ReserveOccurrence(current.State, delivery, canonicalNow);
            this.NotifyDelivery(delivery, now);
            if (delivery.Pending)
            {
                --capacity;
            }

            ++recorded;
        }

        this.schedules[wake.Scope] = new ScheduleEntry(plan.State, current.Fingerprint, current.InstalledInput, plan.State.Wake);
        if (plan.NewlyMissed > 0)
        {
            this.events?.Record(new(LocalScheduleChange.Missed, now, wake.Scope.Service, wake.Scope, wake.Generation, wake.Revision)
            { MissedCount = plan.NewlyMissed, MissedPolicy = current.State.Schedule.Definition.Missed });
        }

        return recorded;
    }

    /// <inheritdoc />
    public ValueTask<ScheduleDeliveryClaim?> ClaimAsync(
        string service, DateTimeOffset now, TimeSpan lease, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ScheduleDeliveryRules.ValidateLease(lease);
        now = ScheduleOccurrenceCalculator.CanonicalUtc(now);
        var expiresAt = ScheduleDeliveryRules.ExpireAt(now, lease);
        int expiredCount;
        ScheduleDeliveryClaim? claim;
        lock (this.gate)
        {
            claim = this.ClaimLocked(service, now, expiresAt, out expiredCount);
        }

        WorkflowScheduleRunner.RecordSettlement(WorkflowOccurrenceStatus.NeedsReview, expiredCount);
        return ValueTask.FromResult(claim);
    }

    private ScheduleDeliveryClaim? ClaimLocked(
        string service,
        DateTimeOffset now,
        DateTimeOffset expiresAt,
        out int expiredCount)
    {
        expiredCount = 0;
        if (this.owners.Count > 0)
        {
            this.RefreshServiceOwnersLocked(service, now);
        }

        Delivery? best = null;
        foreach (var delivery in this.deliveries.Values)
        {
            if (!delivery.Pending || delivery.Reason == "OverlapPending"
                || !string.Equals(delivery.Occurrence.Scope.Service, service, StringComparison.Ordinal))
            {
                continue;
            }

            if (delivery.Occurrence.AdmissionDeadline <= now)
            {
                delivery.Reason = "DeadlineElapsed";
                delivery.Status = WorkflowOccurrenceStatus.NeedsReview;
                this.NotifyDelivery(delivery, now);
                expiredCount++;
                continue;
            }

            if (delivery.AvailableAt <= now
                && delivery.LeaseExpiresAt <= now
                && this.IsCurrent(delivery.Occurrence)
                && (best is null || CompareDeliveries(delivery, best) < 0))
            {
                best = delivery;
            }
        }

        if (best is null)
        {
            return null;
        }

        best.Lease = Guid.NewGuid();
        best.LeaseExpiresAt = expiresAt;
        return new(best.Occurrence, best.Lease, expiresAt);
    }

    private void RefreshServiceOwnersLocked(string service, DateTimeOffset now)
    {
        List<ScheduleScope>? refreshScopes = null;
        foreach (var key in this.owners.Keys)
        {
            if (string.Equals(key.Service, service, StringComparison.Ordinal))
            {
                (refreshScopes ??= []).Add(key);
            }
        }

        if (refreshScopes is null)
        {
            return;
        }

        for (int i = 0; i < refreshScopes.Count; i++)
        {
            this.RefreshOwner(this.schedules[refreshScopes[i]].State, now);
        }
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
        return this.OfferLocal(claim, now, retryDelay, offer,
            static (submit, occurrence) => (submit(occurrence), null, null), cancellationToken) is not null;
    }

    internal ScheduleSettlement? OfferLocal<TState>(ScheduleDeliveryClaim claim, DateTimeOffset now, TimeSpan retryDelay,
        TState state, Func<TState, WorkflowOccurrence, (ScheduleSettlement Settlement, Guid? WorkId, string? Reason)> offer, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(claim);
        ArgumentNullException.ThrowIfNull(offer);
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentOutOfRangeException.ThrowIfLessThan(retryDelay.Ticks, TimeSpan.TicksPerMicrosecond, nameof(retryDelay));
        now = ScheduleOccurrenceCalculator.CanonicalUtc(now);
        WorkflowOccurrenceStatus status;
        ScheduleSettlement? result;
        lock (this.gate)
        {
            if (!this.TryOfferLocalLocked(claim, now, retryDelay, state, offer, out result, out status))
            {
                return null;
            }
        }

        WorkflowScheduleRunner.RecordSettlement(status, 1, now - claim.Occurrence.NominalAt);
        return result;
    }

    private bool TryOfferLocalLocked<TState>(
        ScheduleDeliveryClaim claim,
        DateTimeOffset now,
        TimeSpan retryDelay,
        TState state, Func<TState, WorkflowOccurrence, (ScheduleSettlement Settlement, Guid? WorkId, string? Reason)> offer,
        out ScheduleSettlement? result,
        out WorkflowOccurrenceStatus status)
    {
        var delivery = this.FindLiveDelivery(claim, now);
        if (delivery is null)
        {
            result = null;
            status = default;
            return false;
        }

        result = null;
        if (delivery.Occurrence.AdmissionDeadline > now)
        {
            var (settlement, workId, reason) = offer(state, delivery.Occurrence);
            result = settlement;
            DateTimeOffset? retry = settlement == ScheduleSettlement.Deferred ? now + retryDelay : null;
            Settle(delivery, settlement, ScheduleDeliveryRules.RetryAt(settlement, now, retry), reason);
            delivery.WorkId = workId;
            if (settlement == ScheduleSettlement.Delivered)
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
        return true;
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
            return ValueTask.FromResult(this.ReadSchedulesLocked(service, tenant, afterKey, limit));
        }
    }

    private IReadOnlyList<WorkflowScheduleState> ReadSchedulesLocked(string service, string tenant, string? afterKey, int limit)
    {
        List<WorkflowScheduleState>? matching = null;
        foreach (var entry in this.schedules.Values)
        {
            var state = entry.State;
            var scope = state.Schedule.Scope;
            if (state.Lifecycle == ScheduleLifecycle.Removed
                || !string.Equals(scope.Service, service, StringComparison.Ordinal)
                || !string.Equals(scope.Tenant, tenant, StringComparison.Ordinal)
                || string.CompareOrdinal(scope.Key, afterKey) <= 0)
            {
                continue;
            }

            matching ??= new List<WorkflowScheduleState>();
            matching.Add(state);
        }

        if (matching is null)
        {
            return Array.Empty<WorkflowScheduleState>();
        }

        matching.Sort(ScheduleKeyComparison);
        if (matching.Count > limit)
        {
            matching.RemoveRange(limit, matching.Count - limit);
        }

        return matching;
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
                var updated = result.State!;
                this.schedules[scope] = new ScheduleEntry(updated, current.Fingerprint, current.InstalledInput, updated.Wake);
                this.RefreshOwner(updated, this.archiveClock.GetUtcNow());
                _ = this.cadences?.IsFaulted(updated);
                var change = control switch
                {
                    ScheduleControl.Pause => LocalScheduleChange.Paused,
                    ScheduleControl.Resume => LocalScheduleChange.Resumed,
                    _ => LocalScheduleChange.Removed,
                };
                this.events?.Record(new(change, this.archiveClock.GetUtcNow(), scope.Service, scope, expected.Generation, updated.Revision));
            }

            return ValueTask.FromResult(result);
        }
    }

    /// <inheritdoc />
    public ValueTask<ManualScheduleResult> TriggerAsync(ScheduleScope scope, ScheduleVersion expected, string requestId,
        DateTimeOffset now, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(scope);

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
            var delivery = new Delivery(occurrence, occurrence.NominalAt) { IsManual = true };
            this.ReserveOccurrence(current.State, delivery, occurrence.NominalAt);
            this.deliveries.Add(id, delivery);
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
        WorkflowOccurrenceHistoryCursor? after = null, int limit = 100,
        WorkflowOccurrenceHistoryOrder order = WorkflowOccurrenceHistoryOrder.OldestFirst, CancellationToken cancellationToken = default)
    {
        ScheduleDeliveryRules.ValidateHistoryPage(scope, status, after, limit, order);
        bool newestFirst = order == WorkflowOccurrenceHistoryOrder.NewestFirst;
        cancellationToken.ThrowIfCancellationRequested();
        lock (this.gate)
        {
            return ValueTask.FromResult(this.ReadHistoryLocked(scope, status, after, limit, order, newestFirst));
        }
    }

    private WorkflowOccurrenceHistoryPage ReadHistoryLocked(
        ScheduleScope scope,
        WorkflowOccurrenceStatus? status,
        WorkflowOccurrenceHistoryCursor? after,
        int limit,
        WorkflowOccurrenceHistoryOrder order,
        bool newestFirst)
    {
        var matches = new List<WorkflowOccurrenceReceipt>();
        foreach (var delivery in this.deliveries.Values)
        {
            if (MatchesHistoryFilter(delivery.Occurrence, delivery.Status, scope, status, after, newestFirst))
            {
                matches.Add(Receipt(delivery));
            }
        }

        foreach (var receipt in this.archive.Values)
        {
            if (MatchesHistoryFilter(receipt.Occurrence, receipt.Status, scope, status, after, newestFirst))
            {
                matches.Add(receipt);
            }
        }

        matches.Sort(newestFirst ? ReverseReceiptComparison : ReceiptComparison);
        if (matches.Count > limit + 1)
        {
            matches.RemoveRange(limit + 1, matches.Count - (limit + 1));
        }

        return ScheduleDeliveryRules.HistoryPage(scope, status, matches, limit, order);
    }

    private static bool MatchesHistoryFilter(
        WorkflowOccurrence occurrence,
        WorkflowOccurrenceStatus actual,
        ScheduleScope scope,
        WorkflowOccurrenceStatus? status,
        WorkflowOccurrenceHistoryCursor? after,
        bool newestFirst) =>
        occurrence.Scope == scope
        && (!status.HasValue || actual == status.Value)
        && (after is null || (newestFirst
            ? occurrence.NominalAt < after.NominalAt
                || (occurrence.NominalAt == after.NominalAt && string.CompareOrdinal(occurrence.Id, after.OccurrenceId) < 0)
            : occurrence.NominalAt > after.NominalAt
                || (occurrence.NominalAt == after.NominalAt && string.CompareOrdinal(occurrence.Id, after.OccurrenceId) > 0)));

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
            this.ArchiveDeliveredLocked(scope, ids, cutoff, dryRun, archived);
        }

        if (!dryRun)
        {
            WorkflowScheduleRunner.RecordArchive(archived.Count);
        }

        return ValueTask.FromResult<IReadOnlyList<string>>(archived.AsReadOnly());
    }

    private void ArchiveDeliveredLocked(
        ScheduleScope scope,
        string[] ids,
        DateTimeOffset cutoff,
        bool dryRun,
        List<string> archived)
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

    internal void SweepRetention(LocalScheduleRetentionPolicy policy, int batchSize, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(this.archiveClock.GetUtcNow());
        int archived;
        lock (this.gate)
        {
            archived = this.SweepRetentionLocked(policy, batchSize, now);
        }

        WorkflowScheduleRunner.RecordArchive(archived);
    }

    private int SweepRetentionLocked(LocalScheduleRetentionPolicy policy, int batchSize, DateTimeOffset now)
    {
        var confirmed = this.CollectConfirmedDeliveriesLocked(policy.Scope, out int automaticCount);
        if (confirmed is null)
        {
            return 0;
        }

        confirmed.Sort(ConfirmedDeliveryComparison);
        int excess = automaticCount - policy.AutomaticHistoryLimit;
        int archived = 0;
        for (int i = 0; i < confirmed.Count; i++)
        {
            var delivery = confirmed[i];
            bool eligible = delivery.IsManual
                ? now - delivery.DeliveredAt!.Value >= policy.ManualReceiptRetention
                : excess-- > 0;
            if (!eligible || delivery.Occurrence.AdmissionDeadline > now)
            {
                continue;
            }

            this.Archive(delivery);
            if (++archived == batchSize)
            {
                break;
            }
        }

        return archived;
    }

    private List<Delivery>? CollectConfirmedDeliveriesLocked(ScheduleScope scope, out int automaticCount)
    {
        List<Delivery>? confirmed = null;
        automaticCount = 0;
        foreach (var delivery in this.deliveries.Values)
        {
            if (delivery.Occurrence.Scope != scope
                || delivery.Status != WorkflowOccurrenceStatus.Delivered
                || !delivery.DeliveredAt.HasValue)
            {
                continue;
            }

            confirmed ??= new List<Delivery>();
            confirmed.Add(delivery);
            if (!delivery.IsManual)
            {
                automaticCount++;
            }
        }

        return confirmed;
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
        int servicePending = 0;
        int tenantPending = 0;
        manual = 0;
        foreach (var delivery in this.deliveries.Values)
        {
            if (!delivery.Pending
                || !string.Equals(delivery.Occurrence.Scope.Service, scope.Service, StringComparison.Ordinal))
            {
                continue;
            }

            servicePending++;
            if (delivery.IsManual)
            {
                manual++;
            }

            if (string.Equals(delivery.Occurrence.Scope.Tenant, scope.Tenant, StringComparison.Ordinal))
            {
                tenantPending++;
            }
        }

        return ScheduleDeliveryRules.AvailableDeliveries(this.limits, servicePending, tenantPending);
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

    private static int CompareWakes(ScheduleWake left, ScheduleWake right)
    {
        int cmp = left.DueAt.CompareTo(right.DueAt);
        if (cmp != 0)
        {
            return cmp;
        }

        cmp = string.CompareOrdinal(left.Scope.Tenant, right.Scope.Tenant);
        return cmp != 0 ? cmp : string.CompareOrdinal(left.Scope.Key, right.Scope.Key);
    }

    private static int CompareDeliveries(Delivery left, Delivery right)
    {
        var lo = left.Occurrence;
        var ro = right.Occurrence;
        int cmp = lo.NominalAt.CompareTo(ro.NominalAt);
        if (cmp != 0)
        {
            return cmp;
        }

        cmp = string.CompareOrdinal(lo.Scope.Tenant, ro.Scope.Tenant);
        return cmp != 0 ? cmp : string.CompareOrdinal(lo.Scope.Key, ro.Scope.Key);
    }

    private static int CompareReceipts(WorkflowOccurrenceReceipt left, WorkflowOccurrenceReceipt right)
    {
        int cmp = left.Occurrence.NominalAt.CompareTo(right.Occurrence.NominalAt);
        return cmp != 0 ? cmp : string.CompareOrdinal(left.Occurrence.Id, right.Occurrence.Id);
    }

    private static int CompareConfirmedDeliveries(Delivery left, Delivery right)
    {
        int cmp = Nullable.Compare(left.DeliveredAt, right.DeliveredAt);
        return cmp != 0 ? cmp : string.CompareOrdinal(left.Occurrence.Id, right.Occurrence.Id);
    }

    private readonly record struct ScheduleEntry(
        WorkflowScheduleState State,
        string Fingerprint,
        WorkflowSchedule? InstalledInput,
        ScheduleWake? Wake);

    private sealed class Delivery(WorkflowOccurrence occurrence, DateTimeOffset availableAt)
    {
        internal WorkflowOccurrence Occurrence { get; set; } = occurrence;

        internal Task? Execution { get; set; }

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
    public static int AvailableDeliveries(WorkflowScheduleLimits limits, long servicePending, long tenantPending)
    {
        ArgumentNullException.ThrowIfNull(limits);
        return (int)Math.Max(0, Math.Min(limits.PendingPerService - servicePending, limits.PendingPerTenant - tenantPending));
    }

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
        WorkflowOccurrenceHistoryCursor? after, int limit, WorkflowOccurrenceHistoryOrder order)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ValidateSchedulePage(scope.Service, scope.Tenant, scope.Key, limit);
        if (status.HasValue && !Enum.IsDefined(status.Value))
        {
            throw new ArgumentOutOfRangeException(nameof(status));
        }

        if (!Enum.IsDefined(order))
        {
            throw new ArgumentOutOfRangeException(nameof(order));
        }

        if (after is not null && (after.Scope != scope || after.Status != status || after.Order != order ||
            after.NominalAt.Offset != TimeSpan.Zero || after.NominalAt != ScheduleOccurrenceCalculator.CanonicalUtc(after.NominalAt) ||
            !IsCanonicalHex64(after.OccurrenceId)))
        {
            throw new ArgumentException("Use a history cursor for the same schedule scope and status filter.", nameof(after));
        }
    }

    /// <summary>Returns the selected receipts and an exclusive cursor when another receipt exists.</summary>
    /// <remarks>The journal supplies the ordered matches with at most one lookahead row.</remarks>
    public static WorkflowOccurrenceHistoryPage HistoryPage(ScheduleScope scope, WorkflowOccurrenceStatus? status,
        IReadOnlyList<WorkflowOccurrenceReceipt> matches, int limit, WorkflowOccurrenceHistoryOrder order)
    {
        ArgumentNullException.ThrowIfNull(matches);

        if (matches.Count <= limit)
        {
            return new([.. matches], null);
        }

        var last = matches[limit - 1].Occurrence;
        return new([.. matches.Take(limit)], new(scope, status, last.NominalAt, last.Id) { Order = order });
    }

    /// <summary>Validates and copies one bounded selection of exact occurrence IDs.</summary>
    public static string[] ArchiveIds(ScheduleScope scope, IReadOnlyCollection<string> occurrenceIds)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentNullException.ThrowIfNull(occurrenceIds);
        int take = Math.Min(occurrenceIds.Count, 101);
        var ids = new string[take];
        int index = 0;
        foreach (var id in occurrenceIds)
        {
            if (index == take)
            {
                break;
            }

            ids[index++] = id;
        }

        ValidateSchedulePage(scope.Service, scope.Tenant, scope.Key, ids.Length);

        for (int i = 0; i < ids.Length; i++)
        {
            if (!IsCanonicalHex64(ids[i]))
            {
                throw new ArgumentException("Select distinct canonical occurrence IDs.", nameof(occurrenceIds));
            }
        }

        Array.Sort(ids, StringComparer.Ordinal);
        for (int i = 1; i < ids.Length; i++)
        {
            if (string.Equals(ids[i - 1], ids[i], StringComparison.Ordinal))
            {
                throw new ArgumentException("Select distinct canonical occurrence IDs.", nameof(occurrenceIds));
            }
        }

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

        if (retryAt is not { } value)
        {
            return null;
        }

        var normalized = ScheduleOccurrenceCalculator.CanonicalUtc(value);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(normalized, now, nameof(retryAt));
        return normalized;
    }

    private static bool IsCanonicalHex64(string? value)
    {
        if (value is not { Length: 64 })
        {
            return false;
        }

        for (int i = 0; i < 64; i++)
        {
            if (!char.IsAsciiHexDigitLower(value[i]))
            {
                return false;
            }
        }

        return true;
    }
}
