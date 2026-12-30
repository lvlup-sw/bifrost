using System.Collections.Frozen;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Bifrost.Collections;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Dispatch;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Workflow.Scheduling;

/// <summary>A typed, named projection for a compiled occurrence.</summary>
public sealed class ScheduleProjection
{
    private readonly Func<string, JsonElement> parse;

    private ScheduleProjection(string id, string output, Func<ScheduleOccurrence, JsonElement> project, Func<string, JsonElement> parse)
    {
        this.parse = parse;
        (this.Id, this.Output, this.Project) = (id, output, project);
    }

    internal string Normalize(string json) => this.parse(json).GetRawText();

    internal JsonElement Materialize(WorkflowOccurrence occurrence) => occurrence.RuntimeInput is { } input
        ? this.parse(input) : this.Project(occurrence.Projection);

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
        var typed = new TypedProjection<T>(serializer, project);
        return new(id, output.Id, typed.Project, typed.Parse);
    }

    private sealed class TypedProjection<T>(JsonTypeInfo<T> serializer, Func<ScheduleOccurrence, T> project)
    {
        internal JsonElement Project(ScheduleOccurrence occurrence) => JsonSerializer.SerializeToElement(project(occurrence), serializer);

        internal JsonElement Parse(string json) => JsonSerializer.SerializeToElement(JsonSerializer.Deserialize(json, serializer)!, serializer);
    }
}

/// <summary>Validates the deployed scheduled routes and projections for one compiled dispatcher graph.</summary>
public sealed class PostgresScheduleBindings
{
    private readonly DispatcherManifest manifest;
    private readonly FrozenDictionary<string, ScheduleProjection> projections;
    private readonly FrozenDictionary<string, Binding>? bindings;
    private readonly DurableDispatchRoutes? routes;

    /// <summary>Requires the exact compiled occurrence projections, and takes each job's route from the host's registered routes.</summary>
    /// <remarks>
    /// <c>AddBifrostPostgresScheduleDelivery</c> resolves the routes from the registered <see cref="DurableDispatchRoutes"/>,
    /// so the schedule host and the runtime share one route table. The host must register <see cref="DurableDispatchRoutes"/>.
    /// </remarks>
    public PostgresScheduleBindings(DispatcherManifest manifest, string graphDigest, IEnumerable<ScheduleProjection> projections)
    {
        ArgumentNullException.ThrowIfNull(manifest);
        ArgumentNullException.ThrowIfNull(projections);
        if (RoleArtifacts.CheckCompatibility(manifest.Header, ServiceRole.Dispatcher, ServiceCompiler.FormatVersion, graphDigest) is { } mismatch)
        {
            throw new ArgumentException(mismatch.Message, nameof(manifest));
        }

        this.manifest = manifest;
        this.Service = manifest.Header.ServiceKey;
        this.GraphDigest = graphDigest;
        this.projections = projections.ToFrozenDictionary(projection => projection.Id, StringComparer.Ordinal);
    }

    /// <summary>Requires an exact versioned route and typed named projection for each compiled schedule.</summary>
    public PostgresScheduleBindings(DispatcherManifest manifest, string graphDigest,
        IEnumerable<ScheduleProjection> projections, IEnumerable<DurableJobRoute> routes)
        : this(manifest, graphDigest, projections, routes, [])
    {
    }

    /// <summary>Requires the exact compiled occurrence projection, routes and their typed fairness projections.</summary>
    /// <remarks>
    /// For a workflow schedule, the compiler proved the projection output is the workflow's state schema (BF112), and the
    /// coordinator checks it again when it stages the start.
    /// </remarks>
    public PostgresScheduleBindings(DispatcherManifest manifest, string graphDigest,
        IEnumerable<ScheduleProjection> projections, IEnumerable<DurableJobRoute> routes, IEnumerable<DurableFairnessBinding> fairness)
        : this(manifest, graphDigest, projections)
    {
        ArgumentNullException.ThrowIfNull(routes);
        ArgumentNullException.ThrowIfNull(fairness);
        this.routes = new DurableDispatchRoutes([manifest], routes, fairness);
        this.bindings = this.Validate(this.routes, nameof(projections));
        this.StartsWorkflows = this.bindings.Values.Any(binding => binding.Route is null);
    }

    private PostgresScheduleBindings(PostgresScheduleBindings unbound, DurableDispatchRoutes routes)
    {
        this.manifest = unbound.manifest;
        this.Service = unbound.Service;
        this.GraphDigest = unbound.GraphDigest;
        this.projections = unbound.projections;
        this.routes = routes;
        this.bindings = this.Validate(routes, "bindings");
        this.StartsWorkflows = this.bindings.Values.Any(binding => binding.Route is null);
    }

    /// <summary>The service that owns these schedule declarations.</summary>
    public string Service { get; }

    /// <summary>The exact dispatcher graph supplying the projected job definitions.</summary>
    public string GraphDigest { get; }

    /// <summary>Whether any schedule in this graph starts a workflow run instead of admitting a job.</summary>
    internal bool StartsWorkflows { get; }

    /// <summary>Whether these bindings take their routes from the host's registered <see cref="DurableDispatchRoutes"/>.</summary>
    internal bool NeedsRoutes => this.routes is null;

    /// <summary>The routes the schedule delivery validated and admits through.</summary>
    internal DurableDispatchRoutes Routes => this.routes ?? throw Unbound();

    /// <summary>Delivers one protected occurrence using the registered input and fairness projections.</summary>
    /// <remarks>
    /// An occurrence of a workflow schedule starts one durable run in the claim's transaction and returns <see langword="null"/>,
    /// because no job admission takes place. An input projection that fails settles the occurrence as rejected with the
    /// evidence as its reason, writes no run and returns <see langword="null"/> (DR-5): the projection fails the same way on
    /// each try, so the occurrence is not offered again, and the schedule continues.
    /// </remarks>
    public async Task<AdmissionResult?> DeliverAsync(PostgresWorkflowScheduleJournal journal, ScheduleDeliveryClaim claim,
        DateTimeOffset now, TimeSpan retryDelay, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(journal);
        ArgumentNullException.ThrowIfNull(claim);
        var occurrence = claim.Occurrence;
        if (this.bindings is null)
        {
            throw Unbound();
        }

        if (this.Resolve(occurrence) is not { } binding)
        {
            await journal.SettleAsync(claim, ScheduleSettlement.Reconcile, now, cancellationToken: cancellationToken);
            return null;
        }

        if (binding.Route is { } installedRoute && journal.VisitIssuer is not null)
        {
            return await journal.AdmitBoundAsync(claim, installedRoute, default, null, now, retryDelay, cancellationToken, binding);
        }

        if (ScheduledVisitIssuer.Materialize(binding, occurrence, out var input) is { } failed)
        {
            await journal.SettleFailedInputAsync(claim, failed, now, cancellationToken);
            return null;
        }

        if (binding.Route is not { } route)
        {
            await journal.StartScheduledWorkflowAsync(claim, binding, input, now, retryDelay, cancellationToken);
            return null;
        }

        string? key = null;
        if (route.Limits.FairnessKey is not null)
        {
            var projected = DurableWorkflowCodeGateway.ProjectFairnessKey(
                this.Routes, occurrence.GraphDigest, occurrence.Job, Encoding.UTF8.GetBytes(input.GetRawText()));
            var (value, failure) = projected.Match(
                static k => (k, (WorkflowCodeFailure?)null),
                static err => ((string?)null, (WorkflowCodeFailure?)err));
            if (failure is not null)
            {
                var decisionFailure = WorkflowKernel.DecisionFailureOutcome.NoRun(
                    DurableWorkflowCodeGateway.ToDecisionFailure(
                        failure, WorkflowKernel.DecisionInputKind.Position, occurrence.Scope.Key, occurrence.Id));
                await journal.SettleFailedInputAsync(claim, decisionFailure, now, cancellationToken);
                return null;
            }

            key = value;
        }

        return await journal.AdmitBoundAsync(claim, route, input, key, now, retryDelay, cancellationToken);
    }

    /// <summary>Binds route-free bindings to the host's registered route table, and validates each job schedule's route there.</summary>
    internal PostgresScheduleBindings Bind(DurableDispatchRoutes registered) => this.routes is null ? new(this, registered) : this;

    /// <remarks>
    /// An occurrence of a higher generation resolves when its digest, target and input contract match: an older graph that
    /// can deliver a newer calendar rebinds it on rollback, and the calendar keeps its generation.
    /// </remarks>
    internal Binding? Resolve(WorkflowOccurrence occurrence) =>
        this.Service == occurrence.Scope.Service && this.GraphDigest == occurrence.GraphDigest &&
        this.bindings is not null && this.bindings.TryGetValue(occurrence.RuntimeTemplate ?? occurrence.Scope.Key, out var binding) &&
        binding.Schedule.Job == occurrence.Job && binding.Schedule.Generation <= occurrence.Generation &&
        binding.Schedule.Input is { } expected && expected.Id == occurrence.Input.Id &&
        expected.OutputSchema == occurrence.Input.OutputSchema &&
        expected.InputSchemas.SequenceEqual(occurrence.Input.InputSchemas, StringComparer.Ordinal)
            ? binding : null;

    internal Binding RuntimeBinding(string template, string key)
    {
        if (this.bindings is null || !this.bindings.TryGetValue(template, out var binding) || this.bindings.ContainsKey(key))
        {
            throw new ArgumentException("Select an approved template and a distinct runtime instance key.", nameof(template));
        }

        return binding;
    }

    private static InvalidOperationException Unbound() => new(
        "These schedule bindings take their routes from DurableDispatchRoutes. Register them with AddBifrostPostgresScheduleDelivery.");

    private FrozenDictionary<string, Binding> Validate(DurableDispatchRoutes table, string parameter)
    {
        var byJob = this.manifest.Jobs.ToFrozenDictionary(job => job.Key);
        var bindings = new Dictionary<string, Binding>(StringComparer.Ordinal);
        foreach (var schedule in this.manifest.Schedules)
        {
            if (schedule.Target == ScheduleTargetKind.Workflow)
            {
                if (schedule.Input is not { InputSchemas: [PlatformSchemas.Occurrence] } flowContract ||
                    !this.projections.TryGetValue(flowContract.Id, out var flowProjection) || flowContract.OutputSchema != flowProjection.Output)
                {
                    throw new ArgumentException("A scheduled workflow lacks its exact compiled projection.", parameter);
                }

                bindings.Add(schedule.Key, new Binding(schedule, flowProjection, null));
                continue;
            }

            if (!byJob.TryGetValue(schedule.Job, out var job) ||
                table.Find(this.GraphDigest, schedule.Job) is not { } route ||
                schedule.Input is not { InputSchemas: [PlatformSchemas.Occurrence] } contract ||
                !this.projections.TryGetValue(contract.Id, out var projection) || projection.Output != job.InputSchema ||
                contract.OutputSchema != projection.Output)
            {
                throw new ArgumentException("A scheduled job lacks its exact compiled projection or allocation route.", parameter);
            }

            bindings.Add(schedule.Key, new Binding(schedule, projection, route));
        }

        return bindings.ToFrozenDictionary(StringComparer.Ordinal);
    }

    // Route is null for a schedule whose target is a workflow: it starts a run instead of admitting a job.
    internal sealed record Binding(ScheduleDefinition Schedule, ScheduleProjection Projection, DurableJobRoute? Route);
}

/// <summary>Controls bounded polling and lease and retry timing for scheduled admission.</summary>
public sealed class PostgresScheduleDeliveryOptions
{
    /// <summary>Gets or sets the compiled schedule service key. Required.</summary>
    public string Service { get; set; } = string.Empty;

    /// <summary>Gets or sets the real-time interval between bounded delivery passes.</summary>
    public TimeSpan PollInterval { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>Gets or sets the lifetime of a delivery attempt's lease.</summary>
    public TimeSpan ClaimLease { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Gets or sets the wait before retrying a full pool.</summary>
    public TimeSpan RetryDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>Gets or sets the maximum number of delivery attempts per pass.</summary>
    public int BatchSize { get; set; } = 32;
}

/// <summary>Registers durable schedule storage and the normal delivery host.</summary>
public static partial class PostgresScheduleRegistration
{
    /// <summary>Uses the existing Bifrost durable database as the schedule journal.</summary>
    /// <remarks><c>MigrateBifrostWorkflowStorageAsync</c> applies the journal's schema. Run it before starting the host.</remarks>
    public static IServiceCollection AddBifrostPostgresSchedules(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        if (services.Any(descriptor => descriptor.ServiceType == typeof(IWorkflowScheduleJournal)))
        {
            throw new InvalidOperationException("Register exactly one Bifrost schedule journal.");
        }

        DurableSchemaPreflight.Register(services, "scheduler");
        services.TryAddSingleton<WorkflowScheduleCadences>();
        services.AddSingleton(provider => new PostgresWorkflowScheduleJournal(
            DurableWorkflowRegistration.DataSource(provider), allocator: null, observer: provider.GetService<ITransactionObserver>(),
            recovery: provider.GetService<RecoveryRuntimeSession>(), limits: provider.GetService<WorkflowScheduleLimits>() ?? new(),
            cadences: provider.GetService<WorkflowScheduleCadences>())
            { VisitIssuer = provider.GetService<ScheduledVisitIssuer>(), Scopes = provider.GetService<IServiceScopeFactory>() });
        services.AddSingleton<IWorkflowScheduleJournal>(provider => provider.GetRequiredService<PostgresWorkflowScheduleJournal>());
        services.AddSingleton<IWorkflowScheduleOperations>(provider => provider.GetRequiredService<PostgresWorkflowScheduleJournal>());
        services.AddSingleton<IWorkflowScheduleHistory>(provider => provider.GetRequiredService<PostgresWorkflowScheduleJournal>());
        services.AddSingleton<IWorkflowScheduleArchive>(provider => provider.GetRequiredService<PostgresWorkflowScheduleJournal>());
        services.AddSingleton<IWorkflowScheduleServiceDiscovery>(provider => provider.GetRequiredService<PostgresWorkflowScheduleJournal>());
        services.TryAddSingleton<WorkflowScheduleRunner>();
        return services;
    }

    /// <summary>Polls and delivers occurrences through the shared atomic PostgreSQL allocator.</summary>
    /// <param name="services">The host's service collection.</param>
    /// <param name="bindings">The compiled schedule bindings for the configured service.</param>
    /// <param name="configure">Sets the delivery options. The options are validated when this method runs.</param>
    /// <returns>The same <paramref name="services"/>, for chaining.</returns>
    public static IServiceCollection AddBifrostPostgresScheduleDelivery(this IServiceCollection services,
        IEnumerable<PostgresScheduleBindings> bindings, Action<PostgresScheduleDeliveryOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(bindings);
        ArgumentNullException.ThrowIfNull(configure);
        var options = new PostgresScheduleDeliveryOptions();
        configure(options);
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
        if (byGraph.Count == 0 || byGraph.Values.Any(options, static (options, binding) => binding.Service != options.Service))
        {
            throw new ArgumentException("Delivery needs compiled bindings for the configured service.", nameof(bindings));
        }

        services.AddSingleton(options);
        if (byGraph.Values.Any(binding => binding.NeedsRoutes))
        {
            services.AddSingleton<IReadOnlyDictionary<string, PostgresScheduleBindings>>(ServiceFactory.Bind(byGraph, static (provider, byGraph) => ResolveBoundBindings(provider, byGraph)));
        }
        else
        {
            services.AddSingleton<IReadOnlyDictionary<string, PostgresScheduleBindings>>(byGraph);
        }

        services.AddHostedService<DeliveryHost>();
        return services;
    }

    private static FrozenDictionary<string, PostgresScheduleBindings> ResolveBoundBindings(
        IServiceProvider provider,
        FrozenDictionary<string, PostgresScheduleBindings> byGraph)
    {
        var registered = provider.GetService<DurableDispatchRoutes>() ?? throw new InvalidOperationException(
            "Schedule bindings without routes take them from DurableDispatchRoutes. Register DurableDispatchRoutes on the schedule host.");
        var resolved = new Dictionary<string, PostgresScheduleBindings>(byGraph.Count, StringComparer.Ordinal);
        foreach (var (digest, bindings) in byGraph)
        {
            resolved.Add(digest, bindings.Bind(registered));
        }

        return resolved.ToFrozenDictionary(StringComparer.Ordinal);
    }

    private sealed partial class DeliveryHost(
        PostgresWorkflowScheduleJournal journal, PostgresScheduleDeliveryOptions options,
        IReadOnlyDictionary<string, PostgresScheduleBindings> bindings, ILogger<DeliveryHost> logger,
        IServiceProviderIsService services, TimeProvider? timeProvider = null, Hosting.DurableWorkerDrain? drain = null)
        : BackgroundService
    {
        private readonly TimeProvider clock = timeProvider ?? TimeProvider.System;
        private readonly string[] graphs = [.. bindings.Keys];
        private readonly bool onDemand = services.IsService(typeof(Hosting.IWorkflowHostController));

        private ValueTask<DateTimeOffset> NowAsync(CancellationToken cancellationToken) => this.onDemand
            ? Kernel.WorkflowKernel.ReadPrimaryTimeAsync(journal.Database, cancellationToken)
            : ValueTask.FromResult(this.clock.GetUtcNow());

        // A workflow schedule starts its runs through this host's coordinator; fail before the first claim without one.
        public override Task StartAsync(CancellationToken cancellationToken)
        {
            if (bindings.Values.Any(binding => binding.StartsWorkflows) && !services.IsService(typeof(DurableCoordinator)))
            {
                throw new InvalidOperationException(
                    "A schedule targets a workflow, but this host has no durable coordinator. Register the coordinator role on the schedule host.");
            }

            return base.StartAsync(cancellationToken);
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            using var timer = new PeriodicTimer(options.PollInterval, this.clock);
            do
            {
                try
                {
                    await this.RunDeliveryPassAsync(stoppingToken);
                }
                catch (Exception error) when (!stoppingToken.IsCancellationRequested)
                {
                    LogRetry(logger, error.GetType().Name);
                }
            }
            while (await timer.WaitForNextTickAsync(stoppingToken));
        }

        private async Task RunDeliveryPassAsync(CancellationToken stoppingToken)
        {
            using var maintenance = drain?.TryBeginMaintenance();
            if (drain is not null && (maintenance is null || !drain.IsAccepting))
            {
                return;
            }

            for (int index = 0; index < options.BatchSize && drain is not { IsAccepting: false }; index++)
            {
                var claim = await journal.ClaimCompatibleAsync(
                    options.Service,
                    this.graphs,
                    await this.NowAsync(stoppingToken),
                    options.ClaimLease,
                    stoppingToken);
                if (claim is null)
                {
                    break;
                }

                await this.DeliverClaimAsync(claim, stoppingToken);
            }
        }

        private async Task DeliverClaimAsync(ScheduleDeliveryClaim claim, CancellationToken stoppingToken)
        {
            var occurrence = claim.Occurrence;
            if (bindings.TryGetValue(occurrence.GraphDigest, out var binding))
            {
                await binding.DeliverAsync(journal, claim, await this.NowAsync(stoppingToken), options.RetryDelay, stoppingToken);
                return;
            }

            await journal.SettleAsync(claim, ScheduleSettlement.Reconcile, await this.NowAsync(stoppingToken), cancellationToken: stoppingToken);
        }

        [LoggerMessage(Level = LogLevel.Warning, Message = "The schedule delivery service will retry recoverable claims after {ErrorType}")]
        private static partial void LogRetry(ILogger logger, string errorType);
    }
}
