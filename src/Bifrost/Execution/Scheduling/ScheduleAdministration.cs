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

/// <summary>The compiled schedules to install and where to install them.</summary>
/// <remarks>The members are named, not positional: the digest, service and tenant are all strings, and a swap would still compile.</remarks>
public sealed record CatalogScheduleInstallation
{
    /// <summary>Gets the compiled dispatcher manifest whose schedules are installed.</summary>
    public required DispatcherManifest Dispatcher { get; init; }

    /// <summary>Gets the compiled graph digest the schedules bind.</summary>
    public required string GraphDigest { get; init; }

    /// <summary>Gets the schedule service.</summary>
    public required string Service { get; init; }

    /// <summary>Gets the tenant that owns the schedules.</summary>
    public required string Tenant { get; init; }

    /// <summary>Gets the anchor for a schedule that is not stored yet.</summary>
    public required DateTimeOffset Anchor { get; init; }

    /// <summary>Gets optional deployment settings for a schedule that is not stored yet.</summary>
    /// <remarks>It may change only the windows and full-pool policy, not the scope, definition or digest.</remarks>
    public Func<WorkflowSchedule, WorkflowSchedule>? Configure { get; init; }
}

/// <summary>Installs every schedule a compiled dispatcher declares.</summary>
public static class WorkflowScheduleInstallation
{
    /// <summary>
    /// Installs each compiled schedule idempotently and returns one outcome per schedule, in declaration order.
    /// A stored schedule keeps its anchor, windows and full-pool policy; a missing one is created at the installation
    /// anchor; the same generation with a new graph digest is rebound; a lower stored generation is replaced.
    /// </summary>
    /// <remarks>
    /// A higher stored generation comes from a newer release, for example before a rollback. When this graph can deliver
    /// it (same target kind, target key and input contract, and a cadence this host computes), the stored calendar is
    /// rebound to this graph and keeps its definition, generation and cadence. Otherwise, or when the stored cadence is below
    /// this host's minimum interval, it is left alone and answers <see cref="ScheduleRegistrationOutcome.Superseded"/>. Roll-forward rebinds it back, because the generation is the same.
    /// </remarks>
    /// <param name="store">The schedule store.</param>
    /// <param name="installation">The compiled schedules and their target.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>One installation per compiled schedule.</returns>
    public static async ValueTask<IReadOnlyList<ScheduleInstallation>> InstallCatalogSchedulesAsync(
        this IWorkflowScheduleAdministration store, CatalogScheduleInstallation installation, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(installation);
        ArgumentNullException.ThrowIfNull(installation.Dispatcher);
        ArgumentException.ThrowIfNullOrWhiteSpace(installation.GraphDigest);
        ArgumentException.ThrowIfNullOrWhiteSpace(installation.Service);
        ArgumentException.ThrowIfNullOrWhiteSpace(installation.Tenant);
        var installed = new List<ScheduleInstallation>(installation.Dispatcher.Schedules.Length);
        foreach (var definition in installation.Dispatcher.Schedules)
        {
            var scope = new ScheduleScope(installation.Service, installation.Tenant, definition.Key);
            var stored = await store.ReadScheduleAsync(scope, cancellationToken);
            long generation = definition.Generation;
            long storedGeneration = stored?.Schedule.Definition.Generation ?? 0;
            if (stored is not null && storedGeneration > generation && stored.Lifecycle != ScheduleLifecycle.Removed &&
                CanDeliver(stored.Schedule.Definition, definition))
            {
                installed.Add(new(definition.Key, await RebindAsync(store, stored.Schedule with { GraphDigest = installation.GraphDigest },
                    cancellationToken)));
                continue;
            }

            var schedule = stored is null
                ? (installation.Configure ?? (fresh => fresh))(new WorkflowSchedule(scope, definition, installation.GraphDigest, installation.Anchor))
                : stored.Schedule with { Definition = definition, GraphDigest = installation.GraphDigest };
            if (schedule.Scope != scope || schedule.Definition != definition || schedule.GraphDigest != installation.GraphDigest)
            {
                throw new InvalidOperationException("Schedule configuration may change only deployment settings, not the scope, definition or digest.");
            }

            var outcome = stored switch
            {
                null => await store.CreateAsync(schedule, cancellationToken),
                _ when storedGeneration > generation => ScheduleRegistrationOutcome.Superseded,
                _ when stored.Lifecycle == ScheduleLifecycle.Removed || storedGeneration == generation =>
                    await store.CreateAsync(schedule, cancellationToken),
                _ => await store.ReplaceAsync(new(storedGeneration, stored.Revision), schedule, cancellationToken),
            };
            installed.Add(new(definition.Key, outcome));
        }

        return installed;
    }

    /// <summary>
    /// Rebinds a higher stored generation to this graph. A stored cadence below this host's minimum interval leaves the
    /// calendar <see cref="ScheduleRegistrationOutcome.Superseded"/>, so the installation goes on to the next calendar.
    /// </summary>
    private static async ValueTask<ScheduleRegistrationOutcome> RebindAsync(
        IWorkflowScheduleAdministration store, WorkflowSchedule schedule, CancellationToken cancellationToken)
    {
        try
        {
            return await store.CreateAsync(schedule, cancellationToken);
        }
        catch (ArgumentOutOfRangeException exception) when (exception.ParamName == "cadence")
        {
            return ScheduleRegistrationOutcome.Superseded;
        }
    }

    /// <summary>
    /// Returns whether a graph that compiles <paramref name="compiled"/> can deliver the occurrences of <paramref name="stored"/>:
    /// the same target kind, target key and input contract, and no application calendar that this graph does not declare.
    /// </summary>
    private static bool CanDeliver(ScheduleDefinition stored, ScheduleDefinition compiled) =>
        stored.Key == compiled.Key && stored.Target == compiled.Target && stored.Job == compiled.Job &&
        stored.Input is { } input && compiled.Input is { } expected && input.Id == expected.Id &&
        input.OutputSchema == expected.OutputSchema && input.InputSchemas.SequenceEqual(expected.InputSchemas, StringComparer.Ordinal) &&
        (stored.Cadence.Registration is null || stored.Cadence.Registration.Key == compiled.Cadence.Registration?.Key);
}
