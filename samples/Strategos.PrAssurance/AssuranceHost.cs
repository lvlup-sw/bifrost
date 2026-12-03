using Marten;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow;
using Strategos.Durable.Workflow.Supervisor;
using Strategos.Execution;
using Strategos.Execution.Continuation;
using Strategos.Services;
using Strategos.Services.Compilation;

using Wolverine;
using Wolverine.Postgresql;

namespace Strategos.PrAssurance;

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

    internal static async Task<AssuranceHost> StartAsync(string database, CompiledService service, AssuranceRole role,
        AssuranceControls controls, int poolCapacity, IIsolatedWorkerLauncher? runner = null, PrivateEvidence? evidence = null,
        SupervisorLimits? limits = null, bool migrate = false, bool start = true, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(poolCapacity, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(poolCapacity, 64);
        var dataSource = NpgsqlDataSource.Create(database);
        var host = Host.CreateDefaultBuilder().UseEnvironment("Production")
            .ConfigureLogging(logging => logging.SetMinimumLevel(LogLevel.Warning))
            .UseWolverine(options =>
            {
                options.UseStrategosWorkflowPostgresql(database, "assurance_docs", "assurance_messages", "assurance_queue",
                    DurableWorkflowDocuments.Configure);
                options.Discovery.DisableConventionalDiscovery();
                options.PublishMessage<DurableAdmissionMessage>().ToPostgresqlQueue(DurableWorkflowRegistration.AdmissionQueue).UseDurableOutbox();
                options.PublishMessage<DurableOutcomeMessage>().ToPostgresqlQueue(DurableWorkflowRegistration.OutcomeQueue).UseDurableOutbox();
                options.PublishMessage<DurableApprovalTimeout>().ToPostgresqlQueue(DurableWorkflowRegistration.OutcomeQueue).UseDurableOutbox();

                var bindings = new AssuranceDefinition.RuntimeBindings();
                var catalog = AssuranceDefinition.Activation(service, bindings);
                options.Services.AddSingleton<IDurableResultReader>(bindings);
                options.Services.AddSingleton(catalog);
                options.Services.AddSingleton(controls);
                options.Services.AddSingleton(new DurableDispatchRoutes(
                    [
                        new(service.Digest, service.Worker.Jobs.Single().Key, AssuranceDefinition.Pool, new(poolCapacity, 1))
                        {
                            Pending = new(16, 4),
                        },
                    ]));

                if (role.HasFlag(AssuranceRole.Coordinator))
                {
                    options.AddStrategosDurableRole(Check(RoleArtifacts.Requirements(service.Coordinator), catalog.Current.Manifest.Identity));
                    options.Services.AddScoped<DurableCoordinator>();
                    options.CodeGeneration.AlwaysUseServiceLocationFor<DurableCoordinator>();
                    options.Discovery.IncludeType(typeof(DurableOutcomeHandler));
                    options.Discovery.IncludeType(typeof(DurableApprovalTimeoutHandler));
                    options.ListenToPostgresqlQueue(DurableWorkflowRegistration.OutcomeQueue).UseDurableInbox();
                }

                if (role.HasFlag(AssuranceRole.Dispatcher))
                {
                    options.AddStrategosDurableRole(Check(RoleArtifacts.Requirements(service.Dispatcher), catalog.Current.Manifest.Identity));
                    options.Services.AddScoped<DurableDispatcher>();
                    options.Services.AddScoped(services => new AssuranceAdmissions(
                        services.GetRequiredService<WorkflowTransactions>(), services.GetRequiredService<PostgresAllocator>(),
                        services.GetRequiredService<DurableDispatcher>(), controls));
                    options.CodeGeneration.AlwaysUseServiceLocationFor<AssuranceAdmissions>();
                    options.Discovery.IncludeType(typeof(AssuranceAdmissionHandler));
                    options.ListenToPostgresqlQueue(DurableWorkflowRegistration.AdmissionQueue).UseDurableInbox();
                    if (start)
                    {
                        options.Services.AddSingleton(runner ?? throw new ArgumentNullException(nameof(runner)));
                        options.Services.AddSingleton<IWorkerArtifactVerifier>(new AssuranceArtifactVerifier(
                            evidence ?? throw new ArgumentNullException(nameof(evidence))));
                        options.Services.AddSingleton<IWorkerEffectReconciler, ReadOnlyReviewEffects>();
                        options.Services.AddSingleton(limits ?? throw new ArgumentNullException(nameof(limits)));
                        options.UseStrategosWorkflowSupervisor();
                    }
                }
            }).Build();
        try
        {
            if (migrate)
            {
                await host.Services.MigrateStrategosWorkflowStorageAsync(cancellationToken).ConfigureAwait(false);
                await new AdvisorySlots(dataSource).MigrateAsync().ConfigureAwait(false);
            }

            if (start)
            {
                await host.StartAsync(cancellationToken).ConfigureAwait(false);
            }

            return new(host, dataSource, service, controls);
        }
        catch
        {
            host.Dispose();
            await dataSource.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    internal AssuranceStateReader StateReader() =>
        new(this.DataSource, this.Services.GetRequiredService<IDocumentStore>(), this.Service.Digest);

    internal Task WaitAsync(CancellationToken cancellationToken) => host.WaitForShutdownAsync(cancellationToken);

    internal async Task PollAsync(CancellationToken cancellationToken)
    {
        var supervisor = this.Services.GetRequiredService<AttemptSupervisor>();
        var claims = new Dictionary<Guid, SupervisedClaim>();
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1));
        do
        {
            await supervisor.SweepRetiredAsync(16, cancellationToken).ConfigureAwait(false);
            var open = await this.StateReader().ReadAdmittedAsync(cancellationToken).ConfigureAwait(false);
            foreach (var visit in open)
            {
                var work = visit.Visit.WorkId!.Value;
                if (!claims.TryGetValue(work, out var claim))
                {
                    claim = await supervisor.ClaimAsync(visit.Visit.Intent.Address, work, cancellationToken).ConfigureAwait(false);
                    if (claim is null)
                    {
                        continue;
                    }

                    claims.Add(work, claim);
                }

                if ((await supervisor.AdvanceAsync(claim, cancellationToken).ConfigureAwait(false)).Disposition
                    is SupervisorDisposition.Committed or SupervisorDisposition.LeaseLost)
                {
                    claims.Remove(work);
                }
            }

            var live = open.Select(visit => visit.Visit.WorkId!.Value).ToHashSet();
            foreach (var work in claims.Keys.Where(work => !live.Contains(work)).ToArray())
            {
                claims.Remove(work);
            }
        }
        while (await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false));
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
            await host.StopAsync(timeout.Token).ConfigureAwait(false);
        }
        finally
        {
            await this.scope.DisposeAsync().ConfigureAwait(false);
            host.Dispose();
            await this.DataSource.DisposeAsync().ConfigureAwait(false);
        }
    }

    private static HostActivationCheck Check(RoleRequirements requirements, string activation) =>
        new(requirements, new HostRegistration(HostExecutionMode.Durable, requirements.Bindings, requirements.SchemaIds,
            requirements.Header.RequiredCapabilities, requirements.Resources), requirements.Header.Role, requirements.Header.GraphDigest,
            HostConfigurationSource.CSharp()) { ActivationId = activation };
}

internal sealed class AssuranceIngress(DurableCoordinator coordinator, string graphDigest)
{
    internal const string Grant = "assurance.review";

    internal async Task<(ReviewSnapshot Snapshot, DispatchIntent? Intent)> AcceptAsync(
        AssuranceAuthority authority, AssuranceEvent contribution, CancellationToken cancellationToken = default)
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
        var state = AssuranceJson.Element(new ReviewState(snapshot, contribution.Summary, contribution.Deadline.ToUniversalTime()));
        var inputs = WorkflowActivationInputs.Capture(contribution.ReceivedAt, AssuranceJson.Element(snapshot));
        var intent = await coordinator.StartAsync(AssuranceDefinition.Run(snapshot, graphDigest), state, inputs, cancellationToken)
            .ConfigureAwait(false);
        return (snapshot, intent);
    }

    internal static void ValidateSha(string value)
    {
        if (value is not { Length: 40 } || value.Any(character => !char.IsAsciiHexDigitLower(character)))
        {
            throw new ArgumentException("Expected a lowercase Git commit SHA.", nameof(value));
        }
    }
}

internal sealed class AssuranceStateReader(NpgsqlDataSource database, IDocumentStore documents, string graphDigest)
{
    internal async Task<bool> IsCurrentAsync(ReviewSnapshot review, CancellationToken cancellationToken)
    {
        await using var command = database.CreateCommand(
            "SELECT generation = $3 FROM strategos_allocation.generation WHERE tenant = $1 AND scope = $2");
        command.Parameters.AddWithValue(review.Tenant);
        command.Parameters.AddWithValue(review.Scope);
        command.Parameters.AddWithValue(review.Generation);
        return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true;
    }

    internal async Task<ReviewState?> ReadAsync(ReviewSnapshot review, CancellationToken cancellationToken)
    {
        await using var read = documents.QuerySession();
        var run = AssuranceDefinition.Run(review, graphDigest);
        var row = await read.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(run), cancellationToken).ConfigureAwait(false);
        if (row is null || row.Run with { ActivationId = run.ActivationId } != run)
        {
            return null;
        }

        var state = AssuranceJson.Read<ReviewState>(row.State);
        return state.Snapshot == review ? state : null;
    }

    internal async Task<WorkflowVisitDocument?> ReadVisitAsync(Guid invocation, CancellationToken cancellationToken)
    {
        await using var read = documents.QuerySession();
        return await read.LoadAsync<WorkflowVisitDocument>(invocation, cancellationToken).ConfigureAwait(false);
    }

    internal async Task<IReadOnlyList<WorkflowVisitDocument>> ReadAdmittedAsync(CancellationToken cancellationToken)
    {
        await using var read = documents.QuerySession();
        return await read.Query<WorkflowVisitDocument>().Where(row => row.Route.GraphDigest == graphDigest &&
            row.Visit.Phase == DispatchPhase.AwaitingOutcome && row.Visit.WorkId != null)
            .OrderBy(row => row.Id).Take(64).ToListAsync(cancellationToken).ConfigureAwait(false);
    }
}

/// <summary>Applies the sample intake control to the shared durable dispatcher.</summary>
public sealed class AssuranceAdmissions
{
    private readonly WorkflowTransactions transactions;
    private readonly PostgresAllocator allocator;
    private readonly DurableDispatcher dispatcher;
    private readonly AssuranceControls controls;

    internal AssuranceAdmissions(WorkflowTransactions transactions, PostgresAllocator allocator, DurableDispatcher dispatcher,
        AssuranceControls controls)
    {
        this.transactions = transactions;
        this.allocator = allocator;
        this.dispatcher = dispatcher;
        this.controls = controls;
    }

    internal Task<AdmissionResult> DeliverAsync(DurableAdmissionMessage message, Envelope? incoming, CancellationToken cancellationToken) =>
        !this.controls.AdmissionsPaused ? this.dispatcher.AdmitAsync(message, incoming, cancellationToken) :
            this.transactions.ExecuteAsync(ExecutionTransaction.Admit, message.Address.InvocationId, incoming, async (context, ct) =>
            {
                var address = message.Address;
                var observed = await this.allocator.ObserveVisitAsync(context.Transaction, address.Tenant, address.Scope,
                    address.InvocationId, ct).ConfigureAwait(false);
                var visit = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, ct).ConfigureAwait(false);
                if (observed?.ActiveGeneration != address.Generation || visit?.Visit.Intent.Address != address ||
                    visit.Visit.Phase != DispatchPhase.AwaitingAdmission || visit.WakeAt != message.WakeAt || visit.WakeToken != message.WakeToken)
                {
                    return new AdmissionResult(AdmissionStatus.UnknownInvocation);
                }

                var next = DateTimeOffset.UtcNow.AddSeconds(3);
                var token = Guid.NewGuid();
                context.Documents.Store(visit with { WakeAt = next, WakeToken = token });
                await context.Outbox.ScheduleAsync(message with { WakeAt = next, WakeToken = token }, next).ConfigureAwait(false);
                return new AdmissionResult(AdmissionStatus.Full);
            }, cancellationToken);
}

/// <summary>Receives durable admission deliveries on the sample dispatcher.</summary>
public static class AssuranceAdmissionHandler
{
    /// <summary>Routes the persisted delivery through the sample intake control.</summary>
    public static Task Handle(DurableAdmissionMessage message, AssuranceAdmissions admissions, IMessageContext context, CancellationToken cancellationToken) =>
        admissions.DeliverAsync(message, context.Envelope, cancellationToken);
}
