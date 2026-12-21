using Bifrost.Contracts;

using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Wolverine;
using Bifrost.Ontology.Configuration;

namespace Bifrost.PrAssurance;

[Flags]
internal enum AssuranceRole
{
    Coordinator = 1,
    Dispatcher = 2,
    Publisher = 4,
}

internal sealed class AssuranceHost(IHost host, NpgsqlDataSource dataSource, CompiledService service, AssuranceControls controls) : IAsyncDisposable
{
    private readonly AsyncServiceScope scope = host.Services.CreateAsyncScope();

    internal NpgsqlDataSource DataSource { get; } = dataSource;
    internal IServiceProvider Services => this.scope.ServiceProvider;
    internal CompiledService Service { get; } = service;
    internal AssuranceControls Controls { get; } = controls;

    internal Uri? IngressAddress => host.Services.GetService<IServer>()?.Features.Get<IServerAddressesFeature>()?.Addresses.SingleOrDefault()
        is { } address ? new Uri(address) : null;

    internal static async Task<AssuranceHost> StartAsync(string database, CompiledService service, AssuranceRole role,
        AssuranceControls controls, int poolCapacity, IIsolatedWorkerLauncher? runner = null, PrivateEvidence? evidence = null,
        SupervisorLimits? limits = null, bool migrate = false, bool start = true, bool automaticPolling = false,
        WorkflowEffectProtection? publication = null,
        CancellationToken cancellationToken = default, AssuranceIngressTls? ingressTls = null,
        Action<WolverineOptions, string, AssuranceRole>? configureHost = null)
    {
        if (ingressTls is not null && (role != AssuranceRole.Coordinator || !start || migrate))
        {
            throw new ArgumentException("Live ingress requires a running coordinator role.", nameof(ingressTls));
        }

        ArgumentOutOfRangeException.ThrowIfLessThan(poolCapacity, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(poolCapacity, 64);
        var dataSource = NpgsqlDataSource.Create(database);
        var builder = Host.CreateDefaultBuilder().UseEnvironment("Production")
            .ConfigureLogging(logging => logging.SetMinimumLevel(LogLevel.Warning))
            .UseWolverine(options =>
            {
                options.UseSystemTextJsonForSerialization(json =>
                {
                    json.PropertyNamingPolicy = System.Text.Json.JsonNamingPolicy.CamelCase;
                    json.DefaultIgnoreCondition = System.Text.Json.Serialization.JsonIgnoreCondition.Never;
                });
                options.Discovery.DisableConventionalDiscovery();
                (configureHost ?? AssuranceHostDefinition.Apply)(options, database, role);
                options.Services.AddWorkflowHistory();

                var bindings = new AssuranceDefinition.RuntimeBindings();
                var catalog = AssuranceDefinition.Activation(service, bindings);
                options.Services.AddSingleton<IDurableResultReader>(bindings);
                options.Services.AddSingleton(catalog);
                options.Services.AddSingleton(controls);
                if (publication is not null)
                {
                    options.Services.AddBifrostWorkflowEffects([publication]);
                }

                options.Services.AddSingleton(new DurableDispatchRoutes(
                    [DurableDispatchRoutes.ManifestOf(service)],
                    service.Dispatcher.Jobs.Select(job => new DurableJobRoute(service.Digest, job.Key, job.Pool, new() { Pool = poolCapacity, PerTenant = 1 })
                    {
                        Pending = new() { Pool = service.Dispatcher.Pools.Single(pool => pool.Key == job.Pool).Capacity, PerTenant = 4 },
                    })));

                if (role.HasFlag(AssuranceRole.Coordinator))
                {
                    options.Services.AddOntology(ontology => ontology.AddDomain<AssuranceOntology>());
                    AssuranceProducer.Register(options.Services);
                    options.AddBifrostDurableRole(Check(RoleArtifacts.Requirements(service.Coordinator), catalog.Current.Manifest.Identity));
                    options.Services.AddScoped<DurableCoordinator>();
                    options.CodeGeneration.AlwaysUseServiceLocationFor<DurableCoordinator>();
                }

                if (role.HasFlag(AssuranceRole.Dispatcher))
                {
                    options.AddBifrostDurableRole(Check(RoleArtifacts.Requirements(DurableDispatchRoutes.ManifestOf(service)), catalog.Current.Manifest.Identity));
                    options.Services.AddScoped<DurableDispatcher>();
                    options.Services.AddScoped(services => new AssuranceAdmissions(
                        services.GetRequiredService<DurableDispatcher>(), controls));
                    options.CodeGeneration.AlwaysUseServiceLocationFor<AssuranceAdmissions>();
                    if (start)
                    {
                        options.Services.AddSingleton(runner ?? throw new ArgumentNullException(nameof(runner)));
                        options.Services.AddSingleton<IWorkerArtifactVerifier>(new AssuranceArtifactVerifier(
                            evidence ?? throw new ArgumentNullException(nameof(evidence))));
                        options.Services.AddSingleton<IWorkerEffectReconciler, ReadOnlyReviewEffects>();
                        options.Services.AddSingleton(limits ?? throw new ArgumentNullException(nameof(limits)));
                        if (automaticPolling)
                        {
                            options.UseBifrostWorkflowSupervisor(new SupervisorPollingPolicy { Interval = TimeSpan.FromSeconds(1), MaxOwned = Math.Min(poolCapacity, 16), ScanBatch = 64 });
                        }
                        else
                        {
                            options.UseBifrostWorkflowSupervisor();
                        }
                    }
                }
            });
        if (ingressTls is not null)
        {
            builder.ConfigureWebHostDefaults(web => AssuranceIngressHttp.Configure(web, ingressTls));
        }

        var host = builder.Build();
        try
        {
            if (migrate)
            {
                await host.Services.MigrateBifrostWorkflowStorageAsync(cancellationToken);
                await host.Services.MigrateBifrostWorkflowEffectsAsync(cancellationToken);
                await new AdvisorySlots(dataSource).MigrateAsync();
            }

            if (start)
            {
                await host.StartAsync(cancellationToken);
            }

            return new(host, dataSource, service, controls);
        }
        catch
        {
            host.Dispose();
            await dataSource.DisposeAsync();
            throw;
        }
    }

    internal AssuranceStateReader StateReader() =>
        new(this.DataSource, this.Services.GetRequiredService<DurableRecordStore>(), this.Service.Digest);

    internal Task WaitAsync(CancellationToken cancellationToken) => host.WaitForShutdownAsync(cancellationToken);

    public async ValueTask DisposeAsync()
    {
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
            await host.StopAsync(timeout.Token);
        }
        finally
        {
            await this.scope.DisposeAsync();
            host.Dispose();
            await this.DataSource.DisposeAsync();
        }
    }

    private static HostActivationCheck Check(RoleRequirements requirements, string activation) =>
        new(requirements, new HostRegistration(HostExecutionMode.Durable, requirements.Bindings, requirements.SchemaIds,
            requirements.Header.RequiredCapabilities, []), requirements.Header.Role, requirements.Header.GraphDigest,
            HostConfigurationSource.CSharp(), requirements.Header.RoleSchemaVersion) { ActivationId = activation };
}

internal sealed class AssuranceIngress(IServiceScopeFactory scopes)
{
    internal const string Grant = "assurance.review";

    internal async Task<(ReviewSnapshot Snapshot, WorkflowStartReceipt? Receipt)> AcceptAsync(
        AssuranceAuthority authority, AssuranceEvent contribution, CancellationToken cancellationToken = default,
        string? authenticatedActor = null)
    {
        var repository = authority.RequireRepository(contribution.Repository, Grant);
        _ = new OperationKey(contribution.Policy);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(contribution.Pull);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(contribution.Generation);
        ValidateSha(contribution.Head);
        ValidateSha(contribution.Base);
        if (contribution.Summary is null || contribution.Summary.Length > 8192 ||
            contribution.ReceivedAt == default || contribution.Deadline <= contribution.ReceivedAt)
        {
            throw new ArgumentException("Supply a bounded summary and the original intake time and deadline.", nameof(contribution));
        }

        var snapshot = new ReviewSnapshot(authority.Tenant, authority.Installation, repository, contribution.Pull,
            contribution.Head, contribution.Base, contribution.Policy, contribution.Generation);
        var state = new ReviewState(snapshot, contribution.Summary, DateTimeOffset.FromUnixTimeMilliseconds(contribution.Deadline.ToUnixTimeMilliseconds()), snapshot.ReviewOperation())
        {
            ReceivedAt = DateTimeOffset.FromUnixTimeMilliseconds(contribution.ReceivedAt.ToUnixTimeMilliseconds()),
        };
        await using var scope = scopes.CreateAsyncScope();
        var authorityForStart = scope.ServiceProvider.GetRequiredService<AssuranceProducer>();
        authorityForStart.Authorize(snapshot, authenticatedActor ?? "assurance-intake");
        var result = await scope.ServiceProvider.GetRequiredService<IWorkflowClient>().StartWorkflowAsync(
            AssuranceDefinition.Workflows.ReviewGenerationV1, state, authorityForStart.Delivery, cancellationToken);
        return result switch
        {
            WorkflowStartResult.Accepted accepted => (snapshot, accepted.Receipt),
            WorkflowStartResult.Rejected { Reason: JobStartFailure.Conflict or JobStartFailure.InvalidRequest } => (snapshot, null),
            _ => throw new UnauthorizedAccessException("The authenticated caller cannot start this review generation."),
        };
    }

    internal static void ValidateSha(string value)
    {
        if (value is not { Length: 40 } || value.Any(character => !char.IsAsciiHexDigitLower(character)))
        {
            throw new ArgumentException("Expected a lowercase Git commit SHA.", nameof(value));
        }
    }
}

internal sealed class AssuranceStateReader(NpgsqlDataSource database, DurableRecordStore documents, string graphDigest)
{
    internal async Task<bool> IsCurrentAsync(ReviewSnapshot review, CancellationToken cancellationToken)
    {
        await using var command = database.CreateCommand(
            "SELECT generation = $3 FROM bifrost_allocation.generation WHERE tenant = $1 AND scope = $2");
        command.Parameters.AddWithValue(review.Tenant);
        command.Parameters.AddWithValue(review.Scope);
        command.Parameters.AddWithValue(review.Generation);
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    internal async Task<ReviewState?> ReadAsync(ReviewSnapshot review, CancellationToken cancellationToken)
        => (await this.ReadPublicationAsync(review, cancellationToken))?.State;

    internal async Task<(WorkflowRunIdentity Run, ReviewState State)?> ReadPublicationAsync(
        ReviewSnapshot review, CancellationToken cancellationToken)
    {
        var expected = AssuranceDefinition.Run(review, graphDigest);
        await using var read = documents.QuerySession();
        var row = await read.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(expected), cancellationToken);
        if (row is null || row.Run.Tenant != expected.Tenant || row.Run.Scope != expected.Scope ||
            row.Run.Workflow != expected.Workflow || row.Run.Generation != expected.Generation)
        {
            return null;
        }

        var state = AssuranceJson.Read<ReviewState>(row.State);
        return state.Snapshot == review ? (row.Run, state) : null;
    }

    internal async Task<WorkflowRunIdentity?> ReadPredecessorAsync(WorkflowRunIdentity current, long generation, string slotHead,
        CancellationToken cancellationToken)
    {
        var key = current with { Generation = generation };
        await using var read = documents.QuerySession();
        var row = await read.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(key), cancellationToken);
        if (row is null || row.Run.Tenant != key.Tenant || row.Run.Scope != key.Scope ||
            row.Run.Workflow != key.Workflow || row.Run.Generation != generation)
        {
            return null;
        }

        var snapshot = AssuranceJson.Read<ReviewState>(row.State).Snapshot;
        return snapshot.Scope == current.Scope && snapshot.Generation == generation && snapshot.Head == slotHead ? row.Run : null;
    }

    internal async Task<ReviewSnapshot?> ReadPinnedSnapshotAsync(WorkflowRunIdentity run, CancellationToken cancellationToken)
    {
        var row = await this.LoadRunAsync(run, cancellationToken);
        return row is null ? null : AssuranceJson.Read<ReviewState>(row.State).Snapshot;
    }

    internal async Task<WorkflowRunDocument?> ReadRepairAsync(ReviewSnapshot snapshot, CancellationToken ct)
    {
        var handle = AssuranceDefinition.Workflows.RepairFindingV1;
        var run = new WorkflowRunIdentity(snapshot.Tenant, snapshot.Scope, snapshot.Generation, new(handle.Workflow, handle.Version), graphDigest);
        var row = await this.LoadRunAsync(run, ct);
        return row is not null && AssuranceJson.Read<RepairState>(row.State).Snapshot == snapshot ? row : null;
    }

    private async Task<WorkflowRunDocument?> LoadRunAsync(WorkflowRunIdentity run, CancellationToken cancellationToken)
    {
        await using var read = documents.QuerySession();
        var row = await read.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(run), cancellationToken);
        return row is not null && (run.ActivationId is null ? row.Run with { ActivationId = null } == run : row.Run == run)
            ? row : null;
    }

    internal async Task<WorkflowVisitDocument?> ReadVisitAsync(Guid invocation, CancellationToken cancellationToken)
    {
        await using var read = documents.QuerySession();
        return await read.LoadAsync<WorkflowVisitDocument>(invocation, cancellationToken);
    }
}

/// <summary>Applies the sample intake control to the shared durable dispatcher.</summary>
public sealed class AssuranceAdmissions
{
    private readonly DurableDispatcher dispatcher;
    private readonly AssuranceControls controls;

    internal AssuranceAdmissions(DurableDispatcher dispatcher, AssuranceControls controls)
    {
        this.dispatcher = dispatcher;
        this.controls = controls;
    }

    internal Task<AdmissionResult> DeliverAsync(DurableAdmissionMessage message, Envelope? incoming, CancellationToken cancellationToken) =>
        this.controls.AdmissionsPaused
            ? this.dispatcher.DeferAdmissionAsync(message, TimeSpan.FromSeconds(3), incoming, cancellationToken)
            : this.dispatcher.AdmitAsync(message, incoming, cancellationToken);
}

/// <summary>Receives durable admission deliveries on the sample dispatcher.</summary>
public static class AssuranceAdmissionHandler
{
    /// <summary>Routes the persisted delivery through the sample intake control.</summary>
    public static Task Handle(DurableAdmissionMessage message, AssuranceAdmissions admissions, IMessageContext context, CancellationToken cancellationToken) =>
        admissions.DeliverAsync(message, context.Envelope, cancellationToken);
}
