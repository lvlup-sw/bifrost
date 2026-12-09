using Bifrost.Contracts;

using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;

namespace Bifrost.Execution.Scheduling;

/// <summary>Calendar creation and committed change history on a schedule store.</summary>
public interface IWorkflowScheduleAdministration : IWorkflowScheduleOperations
{
    /// <summary>Creates only an absent calendar or a newer generation of a removed calendar. Repeating a live, identical generation is idempotent.</summary>
    ValueTask<ScheduleRegistrationOutcome> CreateAsync(WorkflowSchedule schedule, CancellationToken cancellationToken = default);

    /// <summary>Returns committed changes strictly after an exclusive calendar cursor. Partial marks a lost or unavailable prefix.</summary>
    ValueTask<ScheduleChangePage> ReadChangesAsync(ScheduleScope scope, long after, int limit, Guid? historyId = null, CancellationToken cancellationToken = default);
}

/// <summary>A bounded page of immutable changes belonging to the addressed calendar.</summary>
public sealed record ScheduleChangePage(long Through, bool Partial, IReadOnlyList<ScheduleChangeV1> Changes, Guid? HistoryId);

/// <summary>The outcome of installing one compiled schedule.</summary>
/// <param name="Key">The schedule key.</param>
/// <param name="Outcome">How the store answered the registration.</param>
public sealed record ScheduleInstallation(string Key, ScheduleRegistrationOutcome Outcome);

/// <summary>Installs every schedule a compiled dispatcher declares.</summary>
public static class WorkflowScheduleInstallation
{
    /// <summary>
    /// Installs each compiled schedule of <paramref name="dispatcher"/> idempotently and returns one outcome per schedule.
    /// A schedule already stored keeps its anchor, windows and full-pool policy; a missing one is created at
    /// <paramref name="anchor"/>; a graph digest change at the same generation is rebound; a lower stored generation is
    /// replaced; a higher one is left alone.
    /// </summary>
    /// <typeparam name="TStore">A schedule store that registers and reads schedules.</typeparam>
    /// <param name="store">The schedule store.</param>
    /// <param name="dispatcher">The compiled dispatcher manifest.</param>
    /// <param name="graphDigest">The compiled graph digest the schedules bind.</param>
    /// <param name="service">The schedule service.</param>
    /// <param name="tenant">The tenant that owns the schedules.</param>
    /// <param name="anchor">The anchor for a schedule that is not stored yet.</param>
    /// <param name="configure">Optional deployment settings for a schedule that is not stored yet.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>One installation per compiled schedule, in declaration order.</returns>
    public static async ValueTask<IReadOnlyList<ScheduleInstallation>> InstallCatalogSchedulesAsync<TStore>(this TStore store,
        DispatcherManifest dispatcher, string graphDigest, string service, string tenant, DateTimeOffset anchor,
        Func<WorkflowSchedule, WorkflowSchedule>? configure = null, CancellationToken cancellationToken = default)
        where TStore : IWorkflowScheduleJournal, IWorkflowScheduleOperations
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(dispatcher);
        ArgumentException.ThrowIfNullOrWhiteSpace(graphDigest);
        ArgumentException.ThrowIfNullOrWhiteSpace(service);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        var installed = new List<ScheduleInstallation>(dispatcher.Schedules.Length);
        foreach (var definition in dispatcher.Schedules)
        {
            var scope = new ScheduleScope(service, tenant, definition.Key);
            var stored = await store.ReadScheduleAsync(scope, cancellationToken);
            var schedule = stored is null
                ? (configure ?? (fresh => fresh))(new WorkflowSchedule(scope, definition, graphDigest, anchor))
                : stored.Schedule with { Definition = definition, GraphDigest = graphDigest };
            if (schedule.Scope != scope || schedule.Definition != definition || schedule.GraphDigest != graphDigest)
            {
                throw new InvalidOperationException("Schedule configuration may change only deployment settings, not the scope, definition or digest.");
            }

            installed.Add(new(definition.Key, await store.RegisterAsync(schedule, cancellationToken)));
        }

        return installed;
    }
}
