using System.Text.Json;

using BitFaster.Caching;
using BitFaster.Caching.Lfu;
using BitFaster.Caching.Scheduler;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Bifrost.Collections;
using Bifrost.Services;
using Bifrost.Services.Scheduling;

namespace Bifrost.Execution.Scheduling;

/// <summary>A repeatable, bounded calendar calculation with one portable payload version.</summary>
public interface IWorkflowScheduleCadence
{
    /// <summary>Gets the exact compiled name and version.</summary>
    VersionedKey Key { get; }

    /// <summary>Validates the supplied JSON payload and compiled minimum spacing.</summary>
    void Validate(JsonElement payload, TimeSpan minimumSpacing);

    /// <summary>Returns the next nominal instant strictly after the UTC cursor, or null when exhausted.</summary>
    DateTimeOffset? Next(JsonElement payload, DateTimeOffset exclusiveAfter);
}

/// <summary>Resolves versioned calendars within an independent dependency scope per calculation.</summary>
public sealed class WorkflowScheduleCadences(IServiceScopeFactory scopes)
{
    internal const int MaxFaultedWakes = 16_384;

    // Like the portable registry, a callback failure belongs to this host and this exact wake.
    // A peer with a working binding must be able to advance the same durable calendar.
    // The marker is host-local diagnostic state and deliberately bounded: past MaxFaultedWakes
    // concurrently faulted scopes the least-used marker is evicted and that schedule reports as
    // running until its wake faults again. The durable schedule state is never affected.
    private readonly ICache<ScheduleScope, ScheduleWake> failedWakes =
        new ConcurrentLfuBuilder<ScheduleScope, ScheduleWake>()
            .WithConcurrencyLevel(Environment.ProcessorCount)
            .WithCapacity(MaxFaultedWakes)
            .WithScheduler(new ForegroundScheduler())
            .Build();

    private readonly Lock failedWakesGate = new();

    internal int FaultedWakeCount => this.failedWakes.Count;

    /// <summary>Indicates whether this host observed a calendar calculation failure at the state's current wake.</summary>
    public bool IsFaulted(WorkflowScheduleState state)
    {
        ArgumentNullException.ThrowIfNull(state);
        var scope = state.Schedule.Scope;
        if (!this.failedWakes.TryGet(scope, out var failed)) return false;
        if (failed == state.Wake) return true;
        if (state.Schedule.Definition.Generation > failed.Generation ||
            (state.Schedule.Definition.Generation == failed.Generation && (state.Revision > failed.Revision ||
                (state.Revision == failed.Revision && (state.NextAt is null || state.NextAt > failed.DueAt)))))
            this.failedWakes.TryRemove(new KeyValuePair<ScheduleScope, ScheduleWake>(scope, failed));
        return false;
    }

    /// <summary>Checks the exact application calendars required by the compiled manifest.</summary>
    public void Validate(IEnumerable<ScheduleDefinition> schedules)
    {
        ArgumentNullException.ThrowIfNull(schedules);
        foreach (var schedule in schedules)
        {
            if (schedule.Cadence.Registration is not { } registration)
            {
                continue;
            }

            this.Use(registration, schedule, static (_, _) => true);
        }
    }

    /// <summary>Validates the registration and calculates the first due instant.</summary>
    public WorkflowScheduleState Initialize(WorkflowSchedule schedule) =>
        schedule?.Definition?.Cadence?.Registration is { } registration
            ? this.Use(registration, schedule, static (value, next) => ScheduleOccurrenceCalculator.Initialize(value, next))
            : ScheduleOccurrenceCalculator.Initialize(schedule!);

    /// <summary>Calculates a bounded batch from the persisted cursor.</summary>
    public WorkflowSchedulePlan Reconcile(WorkflowScheduleState state, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(state);
        if (state.Wake is not { } wake || wake.DueAt > now || state.Schedule.Definition.Cadence.Registration is not { } registration)
            return ScheduleOccurrenceCalculator.Reconcile(state, now);

        return this.Use(registration, (owner: this, state, now, wake),
            static (args, next) => args.owner.ReconcileWithCallback(args.state, args.now, args.wake, next));
    }

    private WorkflowSchedulePlan ReconcileWithCallback(
        WorkflowScheduleState state,
        DateTimeOffset now,
        ScheduleWake wake,
        Func<DateTimeOffset, DateTimeOffset?> next)
    {
        try
        {
            var plan = ScheduleOccurrenceCalculator.Reconcile(state, now, next);
            this.failedWakes.TryRemove(new KeyValuePair<ScheduleScope, ScheduleWake>(wake.Scope, wake));
            return plan;
        }
        catch (Exception error) when (error is not (OperationCanceledException or OutOfMemoryException))
        {
            this.RecordFailedWake(wake);
            throw;
        }
    }

    private void RecordFailedWake(ScheduleWake wake)
    {
        lock (this.failedWakesGate)
        {
            if (!this.failedWakes.TryGet(wake.Scope, out var prior) ||
                (prior.Generation, prior.Revision, prior.DueAt).CompareTo((wake.Generation, wake.Revision, wake.DueAt)) <= 0)
            {
                this.failedWakes.AddOrUpdate(wake.Scope, wake);
            }
        }
    }

    private static IWorkflowScheduleCadence Resolve(IServiceProvider provider, VersionedKey key)
    {
        using var candidates = provider.GetServices<IWorkflowScheduleCadence>().Where(key, static (key, candidate) => candidate.Key == key).GetEnumerator();
        if (!candidates.MoveNext())
        {
            throw new InvalidOperationException($"No custom cadence is registered for '{key.Name}' version {key.Version}.");
        }

        var cadence = candidates.Current;
        if (candidates.MoveNext())
        {
            throw new InvalidOperationException($"Multiple custom cadences are registered for '{key.Name}' version {key.Version}.");
        }

        return cadence;
    }

    private T Use<TState, T>(RegisteredCadence registration, TState state,
        Func<TState, Func<DateTimeOffset, DateTimeOffset?>, T> calculate)
    {
        using var scope = scopes.CreateScope();
        var cadence = Resolve(scope.ServiceProvider, registration.Key);
        using var payload = JsonDocument.Parse(registration.PayloadJson);
        cadence.Validate(payload.RootElement, registration.MinimumSpacing);
        return calculate(state, new CadenceCallback(cadence, payload.RootElement).Next);
    }

    private sealed class CadenceCallback(IWorkflowScheduleCadence cadence, JsonElement payload)
    {
        internal DateTimeOffset? Next(DateTimeOffset after) => cadence.Next(payload, after);
    }
}

/// <summary>Registers the application's portable schedule callbacks.</summary>
public static class WorkflowScheduleCadenceRegistration
{
    /// <summary>Adds a calendar implementation scoped to a single bounded calculation.</summary>
    public static IServiceCollection AddBifrostScheduleCadence<T>(
        this IServiceCollection services, Func<IServiceProvider, T> factory)
        where T : class, IWorkflowScheduleCadence
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(factory);
        services.TryAddSingleton<WorkflowScheduleCadences>();
        return services.AddScoped<IWorkflowScheduleCadence>(factory);
    }
}
