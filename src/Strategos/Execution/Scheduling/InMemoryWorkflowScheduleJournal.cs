using Strategos.Services.Scheduling;

namespace Strategos.Execution.Scheduling;

/// <summary>A process-local journal that uses the same cursor and delivery rules as a durable scheduler.</summary>
public sealed class InMemoryWorkflowScheduleJournal : IWorkflowScheduleJournal
{
    private readonly Lock gate = new();
    private readonly Dictionary<ScheduleScope, (WorkflowScheduleState State, string Fingerprint)> schedules = [];
    private readonly Dictionary<string, Delivery> deliveries = new(StringComparer.Ordinal);

    /// <inheritdoc />
    public ValueTask<ScheduleRegistrationOutcome> RegisterAsync(WorkflowSchedule schedule, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var proposed = ScheduleOccurrenceCalculator.Initialize(schedule);
        var fingerprint = ScheduleOccurrenceCalculator.RegistrationFingerprint(proposed.Schedule);
        lock (this.gate)
        {
            if (this.schedules.TryGetValue(schedule.Scope, out var current))
            {
                var generation = current.State.Schedule.Definition.Generation;
                if (generation >= schedule.Definition.Generation)
                {
                    return ValueTask.FromResult(generation > schedule.Definition.Generation
                        ? ScheduleRegistrationOutcome.Superseded
                        : current.Fingerprint == fingerprint ? ScheduleRegistrationOutcome.Duplicate : ScheduleRegistrationOutcome.Conflict);
                }
            }

            foreach (var retired in this.deliveries.Values.Where(delivery => delivery.Pending && delivery.Occurrence.Scope == schedule.Scope))
            {
                retired.Pending = false;
            }

            this.schedules[schedule.Scope] = (proposed, fingerprint);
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

            var plan = ScheduleOccurrenceCalculator.Reconcile(current.State, now);
            foreach (var occurrence in plan.Occurrences)
            {
                this.deliveries.TryAdd(occurrence.Id, new Delivery(occurrence, ScheduleOccurrenceCalculator.CanonicalUtc(now)));
            }

            this.schedules[wake.Scope] = (plan.State, current.Fingerprint);
            return ValueTask.FromResult(plan.Occurrences.Length);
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
        lock (this.gate)
        {
            foreach (var expired in this.deliveries.Values.Where(delivery => delivery.Pending &&
                         delivery.Occurrence.Scope.Service == service && delivery.Occurrence.AdmissionDeadline <= now))
            {
                expired.Pending = false;
            }

            var next = this.deliveries.Values.Where(delivery => delivery.Pending && delivery.AvailableAt <= now &&
                        delivery.LeaseExpiresAt <= now && delivery.Occurrence.Scope.Service == service
                        && this.IsCurrent(delivery.Occurrence))
                .OrderBy(delivery => delivery.Occurrence.NominalAt)
                .ThenBy(delivery => delivery.Occurrence.Scope.Tenant, StringComparer.Ordinal)
                .ThenBy(delivery => delivery.Occurrence.Scope.Key, StringComparer.Ordinal)
                .FirstOrDefault();
            if (next is null)
            {
                return ValueTask.FromResult<ScheduleDeliveryClaim?>(null);
            }

            next.Lease = Guid.NewGuid();
            next.LeaseExpiresAt = expiresAt;
            return ValueTask.FromResult<ScheduleDeliveryClaim?>(new(next.Occurrence, next.Lease, expiresAt));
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
        lock (this.gate)
        {
            var delivery = this.FindLiveDelivery(claim, now);
            if (delivery is null)
            {
                return ValueTask.FromResult(false);
            }

            Settle(delivery, retry);
            return ValueTask.FromResult(true);
        }
    }

    /// <summary>Offers a live occurrence to a non-waiting local queue before a generation can be replaced.</summary>
    /// <remarks>The queue offer must be synchronous, with request projections computed outside the journal lock.</remarks>
    public bool OfferLocal(
        ScheduleDeliveryClaim claim, DateTimeOffset now, TimeSpan retryDelay,
        Func<WorkflowOccurrence, ScheduleSettlement> offer, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(claim);
        ArgumentNullException.ThrowIfNull(offer);
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentOutOfRangeException.ThrowIfLessThan(retryDelay.Ticks, TimeSpan.TicksPerMicrosecond, nameof(retryDelay));
        now = ScheduleOccurrenceCalculator.CanonicalUtc(now);
        lock (this.gate)
        {
            var delivery = this.FindLiveDelivery(claim, now);
            if (delivery is null)
            {
                return false;
            }

            if (delivery.Occurrence.AdmissionDeadline <= now)
            {
                delivery.Pending = false;
                return false;
            }

            var result = offer(delivery.Occurrence);
            DateTimeOffset? retry = result == ScheduleSettlement.Deferred ? now + retryDelay : null;
            Settle(delivery, ScheduleDeliveryRules.RetryAt(result, now, retry));
            return true;
        }
    }

    private Delivery? FindLiveDelivery(ScheduleDeliveryClaim claim, DateTimeOffset now)
    {
        var occurrence = claim.Occurrence;
        return this.deliveries.TryGetValue(occurrence.Id, out var delivery) && delivery.Pending &&
            delivery.Lease == claim.Token && delivery.Occurrence == occurrence && delivery.LeaseExpiresAt > now && this.IsCurrent(delivery.Occurrence)
            ? delivery : null;
    }

    private static void Settle(Delivery delivery, DateTimeOffset? retry)
    {
        if (retry is { } next && next < delivery.Occurrence.AdmissionDeadline)
        {
            delivery.AvailableAt = next;
            delivery.LeaseExpiresAt = DateTimeOffset.MinValue;
            delivery.Lease = Guid.Empty;
        }
        else
        {
            delivery.Pending = false;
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

        internal bool Pending { get; set; } = true;
    }
}

/// <summary>Shared validation and canonical timestamps for lease and retry enforcement.</summary>
public static class ScheduleDeliveryRules
{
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
