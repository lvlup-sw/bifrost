using System.Collections.Frozen;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow.Recovery;
using Strategos.Execution.Scheduling;
using Strategos.Services;
using Strategos.Services.Compilation;
using Strategos.Services.Scheduling;

namespace Strategos.Durable.Workflow.Scheduling;

/// <summary>A typed, named projection for a compiled occurrence.</summary>
public sealed class ScheduleProjection
{
    private ScheduleProjection(string id, string output, Func<ScheduleOccurrence, JsonElement> project) =>
        (this.Id, this.Output, this.Project) = (id, output, project);

    internal string Id { get; }

    internal string Output { get; }

    internal Func<ScheduleOccurrence, JsonElement> Project { get; }

    /// <summary>Binds an application projection to an exact schema and a source-generated codec.</summary>
    /// <remarks>Reruns use the original occurrence. Keep projections deterministic and free of external effects.</remarks>
    public static ScheduleProjection Create<T>(string id, Schema<T> output, JsonTypeInfo<T> serializer,
        Func<ScheduleOccurrence, T> project)
    {
        _ = new OperationKey(id);
        ArgumentNullException.ThrowIfNull(output);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(project);
        return new(id, output.Id, occurrence => JsonSerializer.SerializeToElement(project(occurrence), serializer));
    }
}

/// <summary>Validates the deployed scheduled routes and projections for one compiled dispatcher graph.</summary>
public sealed class PostgresScheduleBindings
{
    private readonly FrozenDictionary<string, Binding> bindings;

    /// <summary>Requires an exact versioned route and typed named projection for each compiled schedule.</summary>
    public PostgresScheduleBindings(DispatcherManifest manifest, string graphDigest,
        IEnumerable<ScheduleProjection> projections, IEnumerable<DurableJobRoute> routes)
    {
        ArgumentNullException.ThrowIfNull(manifest);
        ArgumentNullException.ThrowIfNull(projections);
        ArgumentNullException.ThrowIfNull(routes);
        if (RoleArtifacts.CheckCompatibility(manifest.Header, ServiceRole.Dispatcher, ServiceCompiler.FormatVersion, graphDigest) is { } mismatch)
        {
            throw new ArgumentException(mismatch.Message, nameof(manifest));
        }

        this.Service = manifest.Header.ServiceKey;
        this.GraphDigest = graphDigest;
        var byHandler = projections.ToFrozenDictionary(projection => projection.Id, StringComparer.Ordinal);
        var byJob = manifest.Jobs.ToFrozenDictionary(job => job.Key);
        var byRoute = new DurableDispatchRoutes([manifest], routes);
        this.bindings = manifest.Schedules.ToFrozenDictionary(schedule => schedule.Key, schedule =>
        {
            if (!byJob.TryGetValue(schedule.Job, out var job) ||
                byRoute.Find(graphDigest, schedule.Job) is not { } route ||
                schedule.Input is not { InputSchemas: [PlatformSchemas.Occurrence] } contract ||
                !byHandler.TryGetValue(contract.Id, out var projection) || projection.Output != job.InputSchema ||
                contract.OutputSchema != projection.Output)
            {
                throw new ArgumentException("A scheduled job lacks its exact compiled projection or allocation route.", nameof(projections));
            }

            return new Binding(schedule, projection, route);
        }, StringComparer.Ordinal);
    }

    /// <summary>The service that owns these schedule declarations.</summary>
    public string Service { get; }

    /// <summary>The exact dispatcher graph supplying the projected job definitions.</summary>
    public string GraphDigest { get; }

    internal Binding? Resolve(WorkflowOccurrence occurrence) =>
        this.Service == occurrence.Scope.Service && this.GraphDigest == occurrence.GraphDigest &&
        this.bindings.TryGetValue(occurrence.Scope.Key, out var binding) &&
        binding.Schedule.Job == occurrence.Job && binding.Schedule.Generation == occurrence.Generation &&
        binding.Schedule.Input is { } expected && expected.Id == occurrence.Input.Id &&
        expected.OutputSchema == occurrence.Input.OutputSchema &&
        expected.InputSchemas.SequenceEqual(occurrence.Input.InputSchemas, StringComparer.Ordinal)
            ? binding : null;

    internal sealed record Binding(ScheduleDefinition Schedule, ScheduleProjection Projection, DurableJobRoute Route);
}

/// <summary>Controls bounded polling and lease and retry timing for scheduled admission.</summary>
public sealed record PostgresScheduleDeliveryOptions(string Service)
{
    /// <summary>Gets the real-time interval between bounded delivery passes.</summary>
    public TimeSpan PollInterval { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>Gets the lifetime of a delivery attempt's lease.</summary>
    public TimeSpan ClaimLease { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>Gets the wait before retrying a full pool.</summary>
    public TimeSpan RetryDelay { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>Gets the maximum number of delivery attempts per pass.</summary>
    public int BatchSize { get; init; } = 32;
}

/// <summary>Registers durable schedule storage and the normal delivery host.</summary>
public static partial class PostgresScheduleRegistration
{
    /// <summary>Uses the existing Strategos durable database as the schedule journal.</summary>
    /// <remarks>Migrate workflow storage and initialize the journal before starting the host.</remarks>
    public static IServiceCollection AddStrategosPostgresSchedules(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        if (services.Any(descriptor => descriptor.ServiceType == typeof(IWorkflowScheduleJournal)))
        {
            throw new InvalidOperationException("Register exactly one Strategos schedule journal.");
        }

        services.AddSingleton(provider => new PostgresWorkflowScheduleJournal(
            DurableWorkflowRegistration.DataSource(provider), allocator: null, observer: null,
            recovery: provider.GetService<RecoveryRuntimeSession>(), limits: provider.GetService<WorkflowScheduleLimits>() ?? new()));
        services.AddSingleton<IWorkflowScheduleJournal>(provider => provider.GetRequiredService<PostgresWorkflowScheduleJournal>());
        services.AddSingleton<IWorkflowScheduleOperations>(provider => provider.GetRequiredService<PostgresWorkflowScheduleJournal>());
        services.TryAddSingleton<WorkflowScheduleRunner>();
        return services;
    }

    /// <summary>Polls and delivers occurrences through the shared atomic PostgreSQL allocator.</summary>
    public static IServiceCollection AddStrategosPostgresScheduleDelivery(this IServiceCollection services,
        PostgresScheduleDeliveryOptions options, IEnumerable<PostgresScheduleBindings> bindings)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(bindings);
        _ = new OperationKey(options.Service);
        ArgumentOutOfRangeException.ThrowIfLessThan(options.PollInterval, TimeSpan.FromMilliseconds(1));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(options.PollInterval, TimeSpan.FromMilliseconds(4_294_967_294));
        ArgumentOutOfRangeException.ThrowIfLessThan(options.ClaimLease, TimeSpan.FromMicroseconds(1));
        ArgumentOutOfRangeException.ThrowIfLessThan(options.RetryDelay, TimeSpan.FromMicroseconds(1));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.BatchSize);
        if (services.Any(descriptor => descriptor.ServiceType == typeof(PostgresScheduleDeliveryOptions)))
        {
            throw new InvalidOperationException("A host can register only one scheduled delivery service.");
        }

        var byGraph = bindings.ToFrozenDictionary(binding => binding.GraphDigest, StringComparer.Ordinal);
        if (byGraph.Count == 0 || byGraph.Values.Any(binding => binding.Service != options.Service))
        {
            throw new ArgumentException("Delivery needs compiled bindings for the configured service.", nameof(bindings));
        }

        services.AddSingleton(options);
        services.AddSingleton<IReadOnlyDictionary<string, PostgresScheduleBindings>>(byGraph);
        services.AddHostedService<DeliveryHost>();
        return services;
    }

    private sealed partial class DeliveryHost(
        PostgresWorkflowScheduleJournal journal, PostgresScheduleDeliveryOptions options,
        IReadOnlyDictionary<string, PostgresScheduleBindings> bindings, ILogger<DeliveryHost> logger, TimeProvider? timeProvider = null)
        : BackgroundService
    {
        private readonly TimeProvider clock = timeProvider ?? TimeProvider.System;
        private readonly string[] graphs = [.. bindings.Keys];

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            using var timer = new PeriodicTimer(options.PollInterval);
            do
            {
                try
                {
                    for (int index = 0; index < options.BatchSize; index++)
                    {
                        var claim = await journal.ClaimCompatibleAsync(options.Service, this.graphs, this.clock.GetUtcNow(), options.ClaimLease,
                            stoppingToken)
                            .ConfigureAwait(false);
                        if (claim is null)
                        {
                            break;
                        }

                        var occurrence = claim.Occurrence;
                        var binding = bindings.GetValueOrDefault(occurrence.GraphDigest)?.Resolve(occurrence);
                        if (binding is null)
                        {
                            await journal.SettleAsync(claim, ScheduleSettlement.Reconcile, this.clock.GetUtcNow(), cancellationToken: stoppingToken)
                                .ConfigureAwait(false);
                        }
                        else
                        {
                            var input = binding.Projection.Project(occurrence.Projection);
                            await journal.AdmitAsync(claim, binding.Route, input, this.clock.GetUtcNow(), options.RetryDelay, stoppingToken)
                                .ConfigureAwait(false);
                        }
                    }
                }
                catch (Exception error) when (!stoppingToken.IsCancellationRequested)
                {
                    LogRetry(logger, error.GetType().Name);
                }
            }
            while (await timer.WaitForNextTickAsync(stoppingToken).ConfigureAwait(false));
        }

        [LoggerMessage(Level = LogLevel.Warning, Message = "The schedule delivery service will retry recoverable claims after {ErrorType}")]
        private static partial void LogRetry(ILogger logger, string errorType);
    }
}
