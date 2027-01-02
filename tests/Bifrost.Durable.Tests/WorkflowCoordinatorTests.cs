using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text.Json;

using Bifrost.Buffers;
using Bifrost.Contracts;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Supervisor.Runner;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Wolverine;
using Wolverine.Postgresql;

namespace Bifrost.Durable.Tests;

[PostgresAllocatorTests.SkipIfNoAllocationDatabase]
public sealed partial class WorkflowCoordinatorTests
{
    private const string Schema = "durable.value";
    private const string Pool = "durable-test-pool";

    [Test]
    public async Task CoordinatorFixtureHostsTheRegisteredKernelOnce()
    {
        await using var fixture = await Fixture.StartAsync();
        await using var scope = fixture.OpenEffectScope();
        var provider = scope.ServiceProvider;
        var hosted = provider.GetServices<IHostedService>().OfType<EmbeddedWorkflowKernelService>().Single();
        await Assert.That(hosted).IsSameReferenceAs(provider.GetRequiredService<EmbeddedWorkflowKernelService>());
    }

    [Test]
    [Arguments("none", false)]
    [Arguments("jobs", false)]
    [Arguments("current", true)]
    [Arguments("retained", true)]
    public async Task DispatcherPreflightRequiresWorkflowStorageOnlyForWorkflows(string catalog, bool needsWorkflow)
    {
        var compiled = DurableDefaultAlignmentTests.CompileSampleService(includeWorkflow: catalog == "current");
        var services = new ServiceCollection();
        services.AddBifrostDurableWorkflow(
            DurableDefaultAlignmentTests.SampleConnectionString,
            new DurableWorkflowSchemas { Documents = "test_docs", Messages = "test_messages", Queues = "test_queues" },
            DurableDefaultAlignmentTests.CheckRole(compiled.Dispatcher, compiled.Digest));
        if (catalog != "none")
        {
            var current = FixtureActivation(compiled, (_, _, _) => throw new InvalidOperationException());
            WorkflowActivation[] retained = catalog == "retained"
                ? [FixtureActivation(DurableDefaultAlignmentTests.CompileSampleService(), (_, _, _) => throw new InvalidOperationException())]
                : [];
            services.AddSingleton(new WorkflowActivationCatalog(current, retained));
        }

        await using var provider = services.BuildServiceProvider();
        var stores = provider.GetServices<DurableSchemaPreflight.RequiredStore>().Select(store => store.Name).ToHashSet();
        await Assert.That(stores.Contains("allocator")).IsTrue();
        await Assert.That(stores.Contains("workflow")).IsEqualTo(needsWorkflow);
    }

    private static WorkflowActivationInputs Inputs(DateTimeOffset deadline) =>
        WorkflowActivationInputs.Capture(DateTimeOffset.UtcNow, JsonSerializer.SerializeToElement(deadline));

    private static JsonElement Json(int input) => JsonSerializer.SerializeToElement(input);

    private static CompiledService Compile(bool fork = false, TimeSpan? approvalTimeout = null, bool supervisedRetry = false,
        bool terminalFirst = false, bool keyed = false, bool relaxed = false, bool approvalFirst = false, string jobName = "execute", TimeSpan? retryDelay = null, bool cancellationSuccessor = false,
        string? dependency = null, string[]? operations = null)
    {
        var definition = Service.Create("durable-proof");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        if (relaxed)
        {
            pool.OrderBy(PoolOrdering.TenantRotationRelaxedPriority);
        }

        if (keyed)
        {
            pool.FairnessKey("durable.conversation", number, ConversationKey);
        }

        var job = definition.Job(jobName, 1, number, number).In(pool);
        if (supervisedRetry)
        {
            job.Recovery(JobRecovery.Idempotent);
        }

        if (dependency is not null)
        {
            job.RequiresDependency(dependency);
        }

        if (operations is not null) job.MeterOperations(operations);
        job.Handler("durable.execute");
        var flow = definition.Workflow("flow", 1, number);
        if (fork)
        {
            flow.Fork("split", "left", "right")
                .Dispatch("left", job, dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                    .OnSuccess("durable.reduce", Reduce, "join").OnFailure("durable.failure", Fail))
                .Dispatch("right", job, dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                    .OnSuccess("durable.reduce", Reduce, "join"))
                .JoinAll("join", "after", "durable.merge", Merge, "left", "right")
                .Dispatch("after", job, dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                    .OnSuccess("durable.reduce", Reduce));
        }
        else if (approvalFirst || approvalTimeout.HasValue)
        {
            flow.Approval("approval", "review.accept", "approved", "rejected",
                approvalTimeout is { } delay ? policy => policy.Timeout(delay) : null)
                .Dispatch("approved", job, dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                    .OnSuccess("durable.reduce", Reduce))
                .Dispatch("rejected", job, dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                    .OnSuccess("durable.reduce", Reduce));
        }
        else
        {
            flow.Dispatch("first", job, dispatch =>
                {
                    dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                        .OnSuccess("durable.reduce", Reduce, terminalFirst ? null : "second");
                    if (!cancellationSuccessor)
                    {
                        return;
                    }

                    dispatch.OnCancelled("durable.cancel", Cancel, "second");
                },
                    policy =>
                    {
                        policy.Compensate("reverse-write", "durable.compensate", Compensate);
                        if (!supervisedRetry)
                        {
                            return;
                        }

                        policy.Retry(2, retryDelay ?? TimeSpan.Zero);
                    });

            if (!terminalFirst)
            {
                ProcessDispatch(job, flow);
            }
        }

        var compiler = ServiceCompiler.Compile(definition.Build());
        return compiler.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiler.Diagnostics));

        static void ProcessDispatch(JobBuilder<int, int> job, WorkflowBuilder<int> flow)
        {
            flow.Dispatch("second", job, dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                    .OnSuccess("durable.reduce", Reduce, "done"))
                .End("done");
        }
    }

    private static int Project(int state) => state;

    private static DateTimeOffset Deadline(int _) => DateTimeOffset.UnixEpoch;

    private static int Reduce(int _, int result) => result;

    private static int Fail(int _, DispatchFailure unused) => -2;

    private static int Cancel(int _, DispatchCancellation unused) => -3;

    private static int Compensate(int state, CompensationContext _) => -state;

    private static int Merge(int _, ImmutableArray<JoinedWorkflowArm<int>> arms) => (arms[0].State * 100) + arms[1].State;

    private static string Digest(string name) => Utf8Sha256.HexLower(name);

    private sealed class Fixture(IHost host, AsyncServiceScope scope, NpgsqlDataSource inspector, string digest, string pool, FaultObserver fault, string documentSchema)
        : IAsyncDisposable
    {
        public DurableCoordinator Coordinator => scope.ServiceProvider.GetRequiredService<DurableCoordinator>();

        public DurableDispatcher Dispatcher => scope.ServiceProvider.GetRequiredService<DurableDispatcher>();

        public DurableOutcomeWriter Writer => scope.ServiceProvider.GetRequiredService<DurableOutcomeWriter>();

        public DurableInferenceCompletion Inference => scope.ServiceProvider.GetRequiredService<DurableInferenceCompletion>();

        public WorkflowEffectJournal Effects => scope.ServiceProvider.GetRequiredService<WorkflowEffectJournal>();

        public AsyncServiceScope OpenEffectScope() => host.Services.CreateAsyncScope();

        public string PhysicalPool => pool;

        public IRemoteJobWorkHistory WorkHistory => scope.ServiceProvider.GetRequiredService<IRemoteJobWorkHistory>();

        public IRemoteJobAdmission Remote => scope.ServiceProvider.GetRequiredService<IRemoteJobAdmission>();

        public IRemoteJobAdmission TypedAdmission(JobKeyV1 job) => scope.ServiceProvider.GetRequiredKeyedService<IRemoteJobAdmission>(job);

        public IPostgresRemoteJobAdmission CallerTransactionAdmission => scope.ServiceProvider.GetRequiredService<IPostgresRemoteJobAdmission>();

        public IPostgresRemoteJobAdmission TypedCallerTransactionAdmission(JobKeyV1 job) =>
            scope.ServiceProvider.GetRequiredKeyedService<IPostgresRemoteJobAdmission>(job);

        public NpgsqlDataSource Database => inspector;

        public IRemoteJobStatus RemoteStatus => scope.ServiceProvider.GetRequiredService<IRemoteJobStatus>();

        public IRemoteJobStatusByWorkId RemoteStatusByWorkId => scope.ServiceProvider.GetRequiredService<IRemoteJobStatusByWorkId>();

        public IRemoteJobOutcomeHistory RemoteOutcomeHistory => scope.ServiceProvider.GetRequiredService<IRemoteJobOutcomeHistory>();

        public IRemoteJobAttemptHistory RemoteAttemptHistory => scope.ServiceProvider.GetRequiredService<IRemoteJobAttemptHistory>();

        public IRemoteJobEffectFreeRerun? EffectFreeReruns => scope.ServiceProvider.GetService<IRemoteJobEffectFreeRerun>();

        public IRemoteJobWorkStop? WorkStop => scope.ServiceProvider.GetService<IRemoteJobWorkStop>();

        public IRemoteJobWorkReviewResolution? ReviewResolution => scope.ServiceProvider.GetService<IRemoteJobWorkReviewResolution>();

        public IRemoteJobActionAudit? ActionAudit => scope.ServiceProvider.GetService<IRemoteJobActionAudit>();

        public IRemoteTenantCounts? TenantCounts => scope.ServiceProvider.GetService<IRemoteTenantCounts>();

        public FixtureEffectReviewAccess EffectReviewAccess => (FixtureEffectReviewAccess)scope.ServiceProvider.GetRequiredService<IWorkflowEffectReviewAccess>();

        public IRemoteEffectReview? RemoteEffectReview => scope.ServiceProvider.GetService<IRemoteEffectReview>();

        public IRemoteWorkflowWorkSearch? RemoteWorkSearch => scope.ServiceProvider.GetService<IRemoteWorkflowWorkSearch>();

        public IRemoteWorkflowPoolWorkSearch? RemotePoolWorkSearch => scope.ServiceProvider.GetService<IRemoteWorkflowPoolWorkSearch>();

        public IRemoteExternalWaitHistory? RemoteWaitHistory => scope.ServiceProvider.GetService<IRemoteExternalWaitHistory>();

        public IDurableExternalWaitHistory ExternalWaitHistory => scope.ServiceProvider.GetRequiredService<IDurableExternalWaitHistory>();

        public AttemptSupervisor Supervisor => scope.ServiceProvider.GetRequiredService<AttemptSupervisor>();

        public AttemptSupervisor NewRoutedSupervisor(SupervisorRunner runner, SupervisorLimits limits, IsolatedWorkerLaunchers launchers,
            IWorkerArtifactVerifier? verifier = null) =>
            new(null, scope.ServiceProvider.GetRequiredService<WorkflowTransactions>(),
                scope.ServiceProvider.GetRequiredService<PostgresAllocator>(), this.Documents, this.Writer, runner, verifier ?? runner,
                scope.ServiceProvider.GetRequiredService<IDurableResultReader>(), runner, limits, launchers: launchers);

        public AttemptSupervisor NewSupervisor(SupervisorRunner runner, SupervisorLimits limits) =>
            new(scope.ServiceProvider.GetRequiredService<WorkflowTransactions>(),
                scope.ServiceProvider.GetRequiredService<PostgresAllocator>(), this.Documents, this.Writer, runner, runner,
                scope.ServiceProvider.GetRequiredService<IDurableResultReader>(), runner, limits);

        public TrustedWorkerRunner NewTrustedRunner(NpgsqlDataSource runnerStore,
            IWorkerIsolationDeployments deployments, IWorkerIsolationBackend backend, RecoveryRuntimeSession? recovery = null) =>
            new(inspector, this.Documents, scope.ServiceProvider.GetRequiredService<PostgresAllocator>(),
                runnerStore, deployments, backend, recovery);

        public async Task MakeExternalRecheckDueAsync(SupervisedClaim claim)
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(inspector);
            var connection = connectionScope.Connection;
            await using var command = new NpgsqlCommand(
                "UPDATE bifrost_allocation.intent SET external_recheck_at = clock_timestamp() " +
                "WHERE tenant = $1 AND work_id = $2 AND external_recheck_at IS NOT NULL", connection);
            PgParamBuilder.For(command.Parameters)
                .Text(claim.Address.Tenant)
                .Uuid(claim.WorkId);
            await Assert.That(await command.ExecuteNonQueryAsync()).IsEqualTo(1);
        }

        public async Task ExpireLeaseAsync(SupervisedClaim claim)
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(inspector);
            var connection = connectionScope.Connection;
            await using var command = new NpgsqlCommand(
                "UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp() - interval '1 second' " +
                "WHERE tenant = $1 AND work_id = $2 AND lease_id = $3", connection);
            PgParamBuilder.For(command.Parameters)
                .Text(claim.Address.Tenant)
                .Uuid(claim.WorkId)
                .Uuid(claim.LeaseId);
            await command.ExecuteNonQueryAsync();
        }

        public VisitAndResultStore Documents => host.Services.GetRequiredService<VisitAndResultStore>();

        public IServiceProvider Services => host.Services;

        public FaultObserver Fault { get; } = fault;

        public WorkflowRunIdentity NewRun(string tenant = "tenant-test") =>
            new(tenant, Guid.NewGuid().ToString("N"), 1, new("flow", 1), digest);

        /// <summary>
        /// Stages an allocator visit for dispatcher tests. A workflow start can run the step on the
        /// kernel without creating a visit. These cases need to control the grant and the receipt.
        /// </summary>
        public async Task<DispatchIntent> StageDispatchAsync(WorkflowRunIdentity identity, JsonElement state, WorkflowActivationInputs inputs,
            CancellationToken cancellationToken = default, string? actor = null, bool expectOverload = false, bool wakePool = false)
        {
            await using var services = host.Services.CreateAsyncScope();
            var provider = services.ServiceProvider;
            var activations = provider.GetRequiredService<WorkflowActivationCatalog>();
            var run = identity with { ActivationId = activations.Current.Manifest.Identity };
            var plan = DurableActivationExecutionCache.ResolveCurrent(activations, activations.Current, run, inputs, null, null);
            var intent = plan.Planner.Prepare(run, plan.Table.Entry, Guid.CreateVersion7(), state);
            var allocator = provider.GetRequiredService<PostgresAllocator>();
            var routes = provider.GetRequiredService<DurableDispatchRoutes>();
            var visit = routes.CreateVisit(intent);
            if (actor is not null)
            {
                var manifest = activations.Current.Manifest;
                var job = new JobKeyV1(manifest.Service, intent.Job.Name, intent.Job.Version);
                visit = visit with { Origin = new(new(1, job, run.Scope), actor, manifest.CanonicalJson) };
            }

            var route = visit.Route;
            var transactions = provider.GetRequiredService<WorkflowTransactions>();
            return await transactions.ExecuteScopedAsync(ExecutionTransaction.Request, intent.InvocationId, null,
                new RecoveryScope(run.Tenant, run.Scope), async (context, token) =>
                {
                    await allocator.SetGenerationAsync(context.Transaction, run.Tenant, run.Scope, run.Generation, token);
                    bool batch = context.BatchDispatch && routes.GetBatchLimits(route.Pool) is not null;
                    var status = await allocator.RecordWorkflowIntentAsync(context.Transaction, DurableDispatchRoutes.Request(visit),
                        route.Pending, route.Priority, route.Limits, token, adoptExisting: false, sharePool: batch);
                    if (expectOverload)
                    {
                        await Assert.That(status).IsEqualTo(IntentStatus.PendingOverloaded);
                        context.Documents.Insert(visit with { PendingOverloaded = true });
                        return intent;
                    }

                    await Assert.That(status).IsEqualTo(IntentStatus.Recorded);
                    context.Documents.Insert(visit with
                    {
                        PendingReserved = true,
                        WakeAt = batch ? intent.AdmissionDeadline : null,
                        WakeToken = batch ? Guid.NewGuid() : null,
                        CapacityRetry = batch,
                    });
                    if (wakePool)
                    {
                        context.StagePoolWake(route.Pool);
                    }

                    return intent;
                }, cancellationToken);
        }

        public void ProveEffect(OutcomeNotification notice, string effectId = "fixture-effect") =>
            ((FixtureEvidence)scope.ServiceProvider.GetRequiredService<IDurableCompensationEvidence>()).AddProof(notice, effectId);

        public async Task<string?> ReadExactEffectAsync(OutcomeNotification proof)
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(inspector);
            var connection = connectionScope.Connection;
            await using var tx = await connection.BeginTransactionAsync();
            return await scope.ServiceProvider.GetRequiredService<IDurableCompensationEvidence>()
                .FindAppliedEffectAsync(tx, proof, CancellationToken.None);
        }

        public async Task<JsonElement> ReadSupervisorLaunchAsync(Guid launchId)
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(inspector);
            var connection = connectionScope.Connection;
            await using var query = new NpgsqlCommand(
                "SELECT payload::text FROM bifrost_allocation.supervisor_launch WHERE service_schema = $1 AND launch_id = $2",
                connection);
            PgParamBuilder.For(query.Parameters)
                .Text(documentSchema)
                .Uuid(launchId);
            using var document = JsonDocument.Parse((string)((await query.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value.")));
            return document.RootElement.Clone();
        }

        public async Task<bool> RemoveSupervisorLaunchTimestampsAsync(Guid launchId) =>
            await this.ExecuteEffectFixtureSqlAsync(
                "UPDATE bifrost_allocation.supervisor_launch SET payload = payload - 'ReservedAt' - 'ClosedAt' WHERE service_schema = $1 AND launch_id = $2 RETURNING launch_id",
                documentSchema, launchId) is Guid;

        public async Task<bool> RemoveInheritedWaitDeadlineAsync(Guid launchId) =>
            await this.ExecuteEffectFixtureSqlAsync(
                "UPDATE bifrost_allocation.supervisor_launch SET payload = payload - 'InheritedWaitUntil' WHERE service_schema = $1 AND launch_id = $2 RETURNING launch_id",
                documentSchema, launchId) is Guid;

        public async Task<bool> RemoveSupervisorLaunchAsync(Guid launchId) =>
            await this.ExecuteEffectFixtureSqlAsync(
                "DELETE FROM bifrost_allocation.supervisor_launch WHERE service_schema = $1 AND launch_id = $2 RETURNING launch_id",
                documentSchema, launchId) is Guid;

        public async Task<WorkflowVisitDocument?> ReadVisitAsync(Guid invocation)
        {
            using var documents = this.Documents.QuerySession();
            return await documents.LoadAsync<WorkflowVisitDocument>(invocation);
        }

        public async Task<WorkflowRunDocument?> ReadRunAsync(WorkflowRunIdentity run)
        {
            var kernelRow = await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(
                inspector,
                run.Tenant,
                run.Workflow.Name,
                run.Workflow.Version,
                run.Scope,
                CancellationToken.None);
            return kernelRow is null ? null : EmbeddedWorkflowKernelStore.ToRunDocumentSnapshot(kernelRow);
        }

        public Task<WorkflowRunDocument?> ReadRunOrKernelAsync(WorkflowRunIdentity run) =>
            this.ReadRunAsync(run);

        public Task<long> CountTenantPendingAsync(string tenant) =>
            this.ReadAllocationAsync((owner, tx) => owner.ReadTenantPendingAsync(tx, pool, tenant));

        public async Task<Guid?> ReadAssignedWorkAsync(DispatchIntent intent) =>
            await this.ExecuteEffectFixtureSqlAsync(
                "SELECT work_id FROM bifrost_allocation.intent WHERE tenant = $1 AND scope = $2 AND generation = $3 AND invocation_id = $4",
                intent.Run.Tenant, intent.Run.Scope, intent.Run.Generation, intent.InvocationId) as Guid?;

        public Task<AllocationReceipt?> FindReceiptAsync(DispatchIntent intent) => this.ReadAllocationAsync(
            (owner, tx) => owner.FindReceiptAsync(tx, intent.Run.Tenant, intent.Run.Scope, pool, intent.OperationKey));

        public Task<AllocationOutcomeReceipt?> FindOutcomeAsync(string tenant, Guid work, long revision) =>
            this.ReadAllocationAsync((owner, tx) => owner.FindOutcomeAsync(tx, tenant, work, revision));

        public async Task<bool> HasAttemptAsync(string tenant, Guid workId)
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(inspector);
            var connection = connectionScope.Connection;
            await using var query = new NpgsqlCommand("SELECT EXISTS (SELECT 1 FROM bifrost_allocation.attempt_event WHERE tenant = $1 AND work_id = $2)", connection);
            PgParamBuilder.For(query.Parameters)
                .Text(tenant)
                .Uuid(workId);
            return await query.ExecuteScalarAsync() is true;
        }

        public Task<AllocationLease?> ClaimAsync(string tenant, Guid work, TimeSpan? duration = null) =>
            this.ReadAllocationAsync((owner, tx) => owner.ClaimAsync(tx, tenant, work, duration ?? TimeSpan.FromMinutes(1)));

        public async Task<AllocationLease?> RollBackClaimAsync(string tenant, Guid work)
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(inspector);
            var connection = connectionScope.Connection;
            await using var transaction = await connection.BeginTransactionAsync();
            var lease = await new PostgresAllocator().ClaimAsync(transaction, tenant, work, TimeSpan.FromMinutes(1));
            await transaction.RollbackAsync();
            return lease;
        }

        public Task<bool> PruneReceiptAsync(string tenant, Guid work) =>
            this.ReadAllocationAsync((owner, tx) => owner.PruneReceiptAsync(tx, tenant, work));

        public async Task<long> CountIntentsAsync(WorkflowRunIdentity run)
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(inspector);
            var connection = connectionScope.Connection;
            await using var command = new NpgsqlCommand(
                "SELECT count(*) FROM bifrost_allocation.intent WHERE tenant = $1 AND scope = $2", connection);
            PgParamBuilder.For(command.Parameters)
                .Text(run.Tenant)
                .Text(run.Scope);
            return (long)((await command.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
        }

        public async Task<Guid> WaitForAsync(string hop, Func<Task<Guid?>> load, CancellationToken token = default)
        {
            var limit = TestTiming.Deadline(TimeSpan.FromSeconds(15));
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
            timeout.CancelAfter(limit);
            try
            {
                Guid? found = null;
                await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                    async ct =>
                    {
                        if (await load().WaitAsync(ct) is not { } id)
                        {
                            return false;
                        }

                        found = id;
                        return true;
                    },
                    TimeSpan.FromMinutes(1),
                    timeout.Token);
                return TestValue.Required(found);
            }
            catch (OperationCanceledException exception) when (timeout.IsCancellationRequested && !token.IsCancellationRequested)
            {
                throw new TimeoutException($"The durable fixture did not observe {hop} within {limit.TotalSeconds:N0} seconds.", exception);
            }
        }

        // The default coordinator has no role registration when its role schema is not version 2. Producer starts still
        // write delivery receipts to the workflow store, so the fixture registers that store for migration.
        public static async Task<Fixture> StartAsync(
            bool listen = false, bool fork = false, TimeSpan? approvalTimeout = null, WorkflowPendingLimits? pending = null,
            SupervisorRunner? supervisedRunner = null, SupervisorLimits? supervisedLimits = null, AllocationLimits? allocationLimits = null,
            bool effects = false, bool supervisedRetry = false, IWorkerEffectPlan? effectPlan = null, bool terminalFirst = false,
            bool exactEvidence = false, SupervisorPollingPolicy? polling = null, JsonElement? workerInference = null,
            RecoveryRuntimeSession? recovery = null, bool isolatedInference = false,
            PostgresRecoveryCatalog? recoveryCatalog = null, IWorkerRecoveryArtifactSource? recoveryArtifacts = null,
            InferenceArtifactAuthority? inferenceArtifacts = null, CompiledService? service = null,
            Func<IServiceProvider, AttemptSupervisor>? supervisorOverride = null, Func<int, string>? fairnessKey = null,
            IRemoteWorkflowVisitAccess? remoteAccess = null, ITransactionObserver? transactionObserver = null,
            IRemoteWorkflowSearchAccess? searchAccess = null, IWorkflowWorkRerunAccess? rerunAccess = null,
            IRemoteWorkflowPoolSearchAccess? poolSearchAccess = null, string? physicalPool = null, WorkflowWorkClass? workClass = null, IRemoteTenantCountAccess? countAccess = null, RemoteJobInput? typedInput = null, bool operatorParity = false,
            Action<IServiceCollection>? configureProducer = null, string? providerSchema = null,
            Func<int, Bifrost.Core.DispatchExternalWorkOptions?>? externalWork = null,
            Action<WolverineOptions>? configureHost = null, string? connectionString = null,
            string? coordinatorArtifact = null, WorkflowActivation? retained = null,
            Func<BindingReference, ImmutableArray<JsonElement>, WorkflowActivationContext, JsonElement>? customBindings = null,
            bool productionFastPath = false, Func<int, JobAttemptContext, CancellationToken, ValueTask<int>>? inProcessWorker = null,
            Func<DurableJobRoute, DurableJobRoute>? configureRoute = null, CompiledService? retainedService = null,
            bool useWorkflowKernel = false, bool validateScopes = false, string? operationPolicy = null,
            Action<DurableWorkerHandlerBuilder, JobHandle<int, int>, string>? remoteOperations = null,
            DurableSubmissionBinding? submission = null, bool bindEveryJob = false, bool dispatcherOnly = false)
        {
            string connection = connectionString ?? Environment.GetEnvironmentVariable(ConnectionVariable)!;
            string schema = providerSchema ?? ("p" + Guid.NewGuid().ToString("N"));
            string pool = physicalPool ?? Pool + schema;
            bool usesDurableWorkflowQueue = supervisedRunner is not null || inProcessWorker is not null || remoteOperations is not null || listen;
            bool canPoolWolverineSchemas = providerSchema is null && configureHost is null && connectionString is null;
            PostgresTestTemplateDatabase.LeasedSchemaSlot? wolverineSlot = canPoolWolverineSchemas
                ? PostgresTestTemplateDatabase.AcquireSchemaSlot(
                    connection,
                    usesDurableWorkflowQueue ? "wolv-durable-admit" : "wolv-admit",
                    ["msg", "queue"])
                : null;
            string wolverinePrefix = wolverineSlot?.Prefix ?? schema;
            var compiled = service ?? Compile(fork, approvalTimeout, supervisedRetry, terminalFirst,
                keyed: fairnessKey is not null, relaxed: allocationLimits?.RelaxedPriority is not null);
            var bindings = new FixtureBindings(compiled.Coordinator, coordinatorArtifact, customBindings);
            var worker = compiled.Worker.Jobs[0];
            var activation = ActivationManifest.Create(compiled.Coordinator, compiled.Worker, bindings.ArtifactDigest,
                bindings.Bindings, bindings.Readers,
                [.. compiled.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, Digest("worker"), Digest("handler"), Digest("input"), Digest(Schema)))],
                workerInference ?? JsonSerializer.SerializeToElement(new { }));
            var catalog = new WorkflowActivationCatalog(new WorkflowActivation(activation, compiled, bindings), retained is null ? [] : [retained]);
            var fault = new FaultObserver();
            var hostBuilder = Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders());
            if (validateScopes)
            {
                hostBuilder = hostBuilder.UseDefaultServiceProvider(o => o.ValidateScopes = true);
            }

            var host = hostBuilder.UseWolverine(options =>
            {
                configureProducer?.Invoke(options.Services);
                if (!productionFastPath)
                {
                    options.Services.AddSingleton(transactionObserver ?? fault);
                }

                options.Services.AddSingleton<IDurableResultReader>(bindings);
                if (!exactEvidence)
                {
                    options.Services.AddSingleton<IDurableCompensationEvidence, FixtureEvidence>();
                }

                options.Services.AddSingleton(catalog);
                if (recovery is not null)
                {
                    options.Services.AddSingleton(recovery);
                }

                if (recoveryCatalog is not null)
                {
                    options.Services.AddBifrostRecoveryWorkerArtifacts(recoveryCatalog, recoveryArtifacts!);
                }

                if (inferenceArtifacts is not null)
                {
                    options.Services.AddBifrostIsolatedInference(inferenceArtifacts, inferenceArtifacts);
                }
                else if (isolatedInference)
                {
                    options.Services.AddSingleton<IIsolatedInferenceArtifactStore>(supervisedRunner!);
                    options.Services.AddBifrostIsolatedInference<SupervisorRunner>();
                }
                else if (workerInference.HasValue)
                {
                    options.Services.AddBifrostDurableInference<FixtureInferenceAuthority>();
                }

                options.Services.AddSingleton<IRemoteWorkflowVisitAccess>(remoteAccess ?? new RemoteVisitAccess());
                if (remoteAccess is IRemoteWorkflowActionAuditAccess audit) options.Services.AddSingleton(audit);
                options.Services.AddBifrostDurableRemoteJobAdmission();
                if (searchAccess is not null)
                {
                    options.Services.AddSingleton(searchAccess);
                    options.Services.AddBifrostDurableWorkSearch<FixtureWorkAccess>();
                }

                if (operatorParity)
                {
                    options.Services.AddBifrostDurableRemoteCancelledWorkReruns<ParityAuthority>();
                    options.Services.AddBifrostDurableWorkStop<ParityAuthority>();
                    options.Services.AddBifrostDurableWorkReviewResolution<ParityAuthority>();
                    options.Services.AddBifrostDurableWorkActionAudit<ParityAuthority>();
                }

                if (typedInput is not null)
                {
                    options.Services.AddBifrostTypedJobAdmission(typedInput);
                }

                if (countAccess is not null)
                {
                    options.Services.AddSingleton(countAccess);
                    options.Services.AddBifrostDurableTenantCounts<FixtureCountAccess>();
                }

                if (poolSearchAccess is not null)
                {
                    options.Services.AddSingleton(poolSearchAccess);
                    options.Services.AddBifrostDurablePoolWorkSearch<FixturePoolSearchAccess>();
                }

                if (effects)
                {
                    options.Services.AddBifrostEffectReview<FixtureEffectReviewAccess>();
                    options.Services.AddBifrostWorkflowEffects(
                        [new("tenant-test", EffectDestination, TimeSpan.FromMinutes(10), new FixtureEffectVerifier())]);
                }

                if (rerunAccess is not null)
                {
                    options.Services.AddSingleton(rerunAccess);
                    options.Services.AddBifrostDurableRemoteExternalReruns<FixtureRerunAccess>();
                    options.Services.AddBifrostDurableRemoteEffectFreeReruns<FixtureRerunAccess>();
                }

                CompiledService[] graphs = retainedService is null ? [compiled] : [compiled, retainedService];
                options.Services.AddSingleton(new DurableDispatchRoutes(
                    [.. graphs.Select(DurableDispatchRoutes.ManifestOf)],
                    BuildRoutes(graphs),
                    fairnessKey is null ? [] :
                        [DurableFairnessBinding.Create(compiled.Digest, "logical", "durable.conversation",
                            new Schema<int>(Schema), FixtureFairnessJson.Default.Int32, fairnessKey)],
                    externalWork is null ? [] : [DurableExternalWorkBinding.Create(compiled.Digest,
                        new JobHandle<int, int>(new(compiled.Dispatcher.Header.ServiceKey, worker.Key.Name, worker.Key.Version), Schema, Schema),
                        FixtureFairnessJson.Default.Int32, externalWork)], [], submission is null ? [] : [submission]));
                if (supervisedRunner is not null || inProcessWorker is not null || remoteOperations is not null)
                {
                    if (inProcessWorker is not null || remoteOperations is not null)
                    {
                        RegisterInProcessWorkers(options);
                    }
                    else
                    {
                        options.Services.AddSingleton<IIsolatedWorkerLauncher>(supervisedRunner!);
                        options.Services.AddSingleton<IWorkerArtifactVerifier>(supervisedRunner!);
                    }

                    if (effectPlan is null)
                    {
                        options.Services.AddSingleton<IWorkerEffectReconciler>(supervisedRunner!);
                    }
                    else
                    {
                        options.Services.AddSingleton(effectPlan);
                        options.Services.AddBifrostJournalWorkerEffectReconciliation();
                    }

                    options.Services.AddBifrostDurableWorkerLaunchHistory();
                    options.Services.AddSingleton(supervisedLimits!);
                    if (supervisorOverride is not null)
                    {
                        options.Services.AddScoped(supervisorOverride);
                    }

                    HostActivationCheck[] hosted = inProcessWorker is null && remoteOperations is null
                        ? [Check(RoleArtifacts.Requirements(compiled.Coordinator)), Check(RoleArtifacts.Requirements(DurableDispatchRoutes.ManifestOf(compiled)))]
                        : [Check(RoleArtifacts.Requirements(compiled.Coordinator)), Check(RoleArtifacts.Requirements(DurableDispatchRoutes.ManifestOf(compiled))),
                            Check(RoleArtifacts.Requirements(compiled.Worker))];
                    if (retainedService is not null)
                    {
                        hosted = [.. hosted, Check(RoleArtifacts.Requirements(retainedService.Dispatcher)), Check(RoleArtifacts.Requirements(retainedService.Worker))];
                    }

                    options.UseBifrostDurableWorkflow(
                        connection,
                        new DurableWorkflowSchemas { Documents = schema + "doc", Messages = wolverinePrefix + "msg", Queues = wolverinePrefix + "queue" },
                        hosted);

                    if (polling is null)
                    {
                        options.UseBifrostWorkflowSupervisor();
                    }
                    else
                    {
                        options.UseBifrostWorkflowSupervisor(polling);
                    }
                }
                else if (listen)
                {
                    options.UseBifrostDurableWorkflow(
                        connection, new DurableWorkflowSchemas { Documents = schema + "doc", Messages = wolverinePrefix + "msg", Queues = wolverinePrefix + "queue" },
                        Check(RoleArtifacts.Requirements(compiled.Coordinator)),
                        Check(RoleArtifacts.Requirements(compiled.Dispatcher)),
                        Check(RoleArtifacts.Requirements(compiled.Worker)));
                }
                else
                {
                    options.UseBifrostWorkflowPostgresql(
                        connection,
                        new DurableWorkflowSchemas { Documents = schema + "doc", Messages = wolverinePrefix + "msg", Queues = wolverinePrefix + "queue" });
                    if (dispatcherOnly)
                    {
                        options.AddBifrostDurableRole(Check(RoleArtifacts.Requirements(compiled.Dispatcher)));
                        DurableSchemaPreflight.Register(options.Services, "workflow");
                    }
                    else
                    {
                        RegisterCoordinator(compiled, options);
                    }

                    options.Services.AddScoped<DurableDispatcher>();
                    options.Services.AddScoped<DurableOutcomeWriter>();
                    options.Discovery.DisableConventionalDiscovery();
                    options.PublishMessage<DurableAdmissionMessage>().ToPostgresqlQueue("admit").UseDurableOutbox();
                }

                configureHost?.Invoke(options);
            }).Build();

            try
            {
                await EnsureWorkflowStorageAsync(host.Services, connection, skipStorageMigrations: wolverineSlot?.IsMigrated == true);
                wolverineSlot?.MarkMigrated();
                if (effects)
                {
                    await EnsureWorkflowEffectsAsync(host.Services, connection);
                }

                await host.StartAsync();
                return new Fixture(host, host.Services.CreateAsyncScope(), BifrostNpgsqlDataSourceDefaults.CreatePooled(connection), compiled.Digest, pool, fault, schema + "doc")
                {
                    OwnedSchema = providerSchema is null ? schema : null,
                    WolverineSlot = wolverineSlot,
                    MessageSchema = wolverinePrefix + "msg",
                    QueueSchema = wolverinePrefix + "queue",
                };
            }
            catch
            {
                host.Dispose();
                if (wolverineSlot is not null)
                {
                    await using var cleanup = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
                    await PostgresTestTemplateDatabase.ReleaseSchemaSlotAsync(wolverineSlot, cleanup);
                }

                throw;
            }

            DurableJobRoute[] BuildRoutes(CompiledService[] graphs)
            {
                var routes = new List<DurableJobRoute>();
                foreach (var graph in graphs)
                {
                    foreach (var job in graph.Worker.Jobs)
                    {
                        var route = new DurableJobRoute(graph.Digest, job.Key, pool,
                            allocationLimits ?? (fork ? new() { Pool = 2, PerTenant = 2 } : new() { Pool = 1, PerTenant = 1 }))
                        {
                            Pending = pending ?? new() { Pool = 64, PerTenant = 16 },
                            WorkClass = workClass,
                        };
                        routes.Add(configureRoute is null ? route : configureRoute(route));
                    }
                }

                return [.. routes];
            }

            void RegisterInProcessWorkers(WolverineOptions options)
            {
                var handle = new JobHandle<int, int>(new(compiled.Worker.Header.ServiceKey, worker.Key.Name, worker.Key.Version), Schema, Schema);
                var workers = options.Services.AddBifrostDurableWorker(compiled.Worker, activation, activation.Workers, FixtureFairnessJson.Default.Options);
                RegisterRetainedWorkers(retained, retainedService, workers);

                if (remoteOperations is not null)
                {
                    workers.WithCapabilities(new HashSet<string> { OperationDependency.Capability });
                    remoteOperations(workers, handle, activation.Identity);
                }
                else if (operationPolicy is null)
                {
                    foreach (var job in bindEveryJob ? compiled.Worker.Jobs.ToArray() : new[] { worker })
                    {
                        workers.Bind(
                            new JobHandle<int, int>(new(compiled.Worker.Header.ServiceKey, job.Key.Name, job.Key.Version), Schema, Schema),
                            InvokeWorkerAsync);
                    }
                }
                else
                {
                    workers.WithCapabilities(new HashSet<string> { OperationDependency.Capability })
                        .BindResumable(handle, operationPolicy, InvokeWorkerAsync, InvokeWorkerAsync);
                }

                options.Services.AddBifrostInProcessWorker();
            }

            ValueTask<int> InvokeWorkerAsync(IServiceProvider _, int input, JobAttemptContext attempt, CancellationToken token) =>
                inProcessWorker!(input, attempt, token);

            static void RegisterCoordinator(CompiledService compiled, WolverineOptions options)
            {
                options.AddBifrostDurableRole(Check(RoleArtifacts.Requirements(compiled.Coordinator)));
                if (compiled.Coordinator.Header.RoleSchemaVersion != 2)
                {
                    DurableSchemaPreflight.Register(options.Services, "workflow");
                }

                options.Services.AddScoped<DurableCoordinator>();
            }

            static void RegisterRetainedWorkers(
                WorkflowActivation? retained,
                CompiledService? retainedService,
                DurableWorkerHandlerBuilder workers)
            {
                if (retainedService is not null)
                {
                    workers.Retain(retainedService.Worker, retained!.Manifest, retained.Manifest.Workers);
                }
            }
        }

        internal static HostActivationCheck Check(RoleRequirements requirements) =>
            new(requirements, new HostRegistration(HostExecutionMode.Durable, requirements.Bindings, requirements.SchemaIds,
                requirements.Header.RequiredCapabilities, requirements.Resources), requirements.Header.Role,
                requirements.Header.GraphDigest, HostConfigurationSource.CSharp("WorkflowCoordinatorTests.cs", 1), requirements.Header.RoleSchemaVersion);

        public async Task<object?> ExecuteEffectFixtureSqlAsync(string sql, params object[] parameters)
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(inspector);
            var connection = connectionScope.Connection;
            await using var command = new NpgsqlCommand(sql, connection);
            foreach (var parameter in parameters)
            {
                PgParamBuilder.For(command.Parameters).Dynamic(parameter);
            }

            return await command.ExecuteScalarAsync();
        }

        /// <summary>Gets the schema prefix that this fixture generated and drops on dispose, or null when a test shares its schema.</summary>
        /// <remarks>
        /// Each fixture creates three schemas. Left behind, they grow the catalog by hundreds of schemas a run,
        /// and every later run on the same database migrates and queries more slowly.
        /// </remarks>
        public string? OwnedSchema { get; init; }

        public PostgresTestTemplateDatabase.LeasedSchemaSlot? WolverineSlot { get; init; }

        public string MessageSchema { get; init; } = string.Empty;

        public string QueueSchema { get; init; } = string.Empty;

        public async ValueTask DisposeAsync()
        {
            await scope.DisposeAsync();
            await host.StopAsync();
            host.Dispose();
            if (this.WolverineSlot is { } slot)
            {
                if (this.OwnedSchema is { } ownedDoc)
                {
                    await using var dropDoc = inspector.CreateCommand($"DROP SCHEMA IF EXISTS {PgIdentifier.Quote(ownedDoc + "doc")} CASCADE");
                    await dropDoc.ExecuteNonQueryAsync();
                }

                await PostgresTestTemplateDatabase.ReleaseSchemaSlotAsync(slot, inspector);
            }
            else if (this.OwnedSchema is { } owned)
            {
                await using var drop = inspector.CreateCommand(
                    $"DROP SCHEMA IF EXISTS {PgIdentifier.Quote(owned + "doc")}, {PgIdentifier.Quote(owned + "msg")}, {PgIdentifier.Quote(owned + "queue")} CASCADE");
                await drop.ExecuteNonQueryAsync();
            }

            await inspector.DisposeAsync();
        }

        private async Task<T> ReadAllocationAsync<T>(Func<PostgresAllocator, NpgsqlTransaction, Task<T>> action)
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(inspector);
            var connection = connectionScope.Connection;
            await using var tx = await connection.BeginTransactionAsync();
            var data = await action(new PostgresAllocator(), tx);
            await FencedCommit.CommitOnceAsync(tx);
            return data;
        }
    }

    private sealed class FixtureBindings(
        CoordinatorManifest coordinator,
        string? coordinatorArtifact = null,
        Func<BindingReference, ImmutableArray<JsonElement>, WorkflowActivationContext, JsonElement>? customInvoke = null)
        : IActivatedContinuationBindings, IDurableResultReader
    {
        public string ArtifactDigest { get; } = coordinatorArtifact ?? Digest("coordinator");

        public ImmutableArray<ActivationComponent> Bindings { get; } =
            [.. RoleArtifacts.Requirements(coordinator).Bindings.Select(binding => new ActivationComponent(binding.Id, Digest(binding.Id)))];

        public ImmutableArray<ActivationComponent> Readers { get; } =
            [.. RoleArtifacts.Requirements(coordinator).SchemaIds.Select(schema => new ActivationComponent(schema, Digest(schema)))];

        public JsonElement Invoke(BindingReference binding, ReadOnlySpan<JsonElement> args, WorkflowActivationContext context)
        {
            if (customInvoke is not null)
            {
                return customInvoke(binding, [.. args], context);
            }

            return binding.Id switch
            {
                "probe.authorize" => JsonSerializer.SerializeToElement(TerminalEmissionProbe.Authorize(args[0].GetString()!,
                    args[1].Deserialize<CompletionReceipt>(JsonSerializerOptions.Web) ?? throw new InvalidOperationException("Expected non-null value."))),
                "probe.close" => JsonSerializer.SerializeToElement(TerminalEmissionProbe.Close(args[0].GetString()!,
                    args[1].Deserialize<CompletionReceipt>(JsonSerializerOptions.Web) ?? throw new InvalidOperationException("Expected non-null value."))),
                "probe.assess" => JsonSerializer.SerializeToElement(Assess(args[0].GetInt32(), args[1].Deserialize<CompletionReceipt>(JsonSerializerOptions.Web) ?? throw new InvalidOperationException("Expected non-null value."))),
                "durable.request" => args[0],
                "durable.positive" => JsonSerializer.SerializeToElement(IsPositive(args[0].GetInt32())),
                "durable.child.input" => Json(ChildInput(args[0].GetInt32())),
                "durable.child.completion" => Json(ChildCompletion(args[0].GetInt32(), args[1].GetInt32())),
                "durable.reduce" => args[1],
                "durable.failure" => Json(-2),
                "durable.cancel" => Json(-3),
                "durable.compensate" => Json(-args[0].GetInt32()),
                "durable.fork.z" => Json(ForkZ(args[0].GetInt32())),
                "durable.fork.a" => Json(ForkA(args[0].GetInt32())),
                "durable.merge" => Json(Merge(args[0].GetInt32(),
                    args[1].Deserialize<ImmutableArray<JoinedWorkflowArm<int>>>(JsonSerializerOptions.Web))),
                "durable.deadline" => context.Facts,
                _ => throw new InvalidOperationException($"Unknown fixture binding {binding.Id}."),
            };
        }

        public bool Accepts(string schema, string readerDigest, JsonElement result) =>
            schema == Schema && readerDigest == Digest(Schema) && result.TryGetInt32(out int value) && value != UnfitResult;
    }

    private sealed class FixtureEvidence : IDurableCompensationEvidence
    {
        private readonly Dictionary<OutcomeNotification, string> proofs = new();

        public void AddProof(OutcomeNotification proof, string effectId) =>
            this.proofs[proof] = effectId;

        public ValueTask<string?> FindAppliedEffectAsync(
            NpgsqlTransaction transaction, OutcomeNotification proof, CancellationToken cancellationToken) =>
            ValueTask.FromResult(this.proofs.TryGetValue(proof, out var effectId) ? effectId : null);
    }

    private sealed class FaultObserver : ITransactionObserver
    {
        private ExecutionTransaction? cut;
        private string? write;
        private ExecutionTransaction? holdTransaction;
        private string? holdWrite;
        private TaskCompletionSource? reached;
        private TaskCompletionSource? release;

        public void Cut(ExecutionTransaction transaction, string? afterWrite = null)
        {
            this.cut = transaction;
            this.write = afterWrite;
        }

        public (Task Reached, Action Release) Hold(ExecutionTransaction transaction, string afterWrite)
        {
            this.reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
            this.release = new(TaskCreationOptions.RunContinuationsAsynchronously);
            this.holdTransaction = transaction;
            this.holdWrite = afterWrite;
            return (this.reached.Task, () => this.release.TrySetResult());
        }

        public async ValueTask ReachAsync(TransactionCheckpoint checkpoint, CancellationToken cancellationToken = default)
        {
            bool matchingPoint = this.write is null
                ? checkpoint.Moment == TransactionMoment.BeforeCommit
                : checkpoint.Moment == TransactionMoment.AfterWrite && checkpoint.Write == this.write;
            if (checkpoint.Transaction == this.cut && matchingPoint)
            {
                this.cut = null;
                this.write = null;
                throw new FixtureFault();
            }

            if (!(checkpoint.Transaction == this.holdTransaction &&
                checkpoint.Moment == TransactionMoment.AfterWrite &&
                checkpoint.Write == this.holdWrite))
            {
                return;
            }

            var reachedTcs = this.reached ?? throw new InvalidOperationException("Expected non-null value.");
            var releaseTcs = this.release ?? throw new InvalidOperationException("Expected non-null value.");
            this.holdTransaction = null;
            this.holdWrite = null;
            reachedTcs.TrySetResult();
            await releaseTcs.Task.WaitAsync(cancellationToken);
        }
    }

    private sealed class FixtureFault : InvalidOperationException;

    private sealed class FixtureEffectReviewAccess : IWorkflowEffectReviewAccess
    {
        public bool Pause { get; set; }

        public TaskCompletionSource GrantRead { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Continue { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async ValueTask<bool> AllowsDecisionAsync(NpgsqlTransaction transaction, RemoteJobPrincipal principal, DispatchIntent visit,
            WorkflowEffectCase effect, Guid decisionId, EffectReviewCommandV1 command, CancellationToken cancellationToken)
        {
            bool approved = await HasGrantAsync(transaction, principal, effect, audit: false, cancellationToken);
            if (approved && this.Pause)
            {
                this.GrantRead.TrySetResult();
                await this.Continue.Task.WaitAsync(cancellationToken);
            }

            return approved;
        }

        public ValueTask<bool> AllowsAuditAsync(NpgsqlTransaction transaction, RemoteJobPrincipal principal, DispatchIntent visit,
            WorkflowEffectCase effect, Guid decisionId, CancellationToken cancellationToken) =>
            HasGrantAsync(transaction, principal, effect, audit: true, cancellationToken);

        private static async ValueTask<bool> HasGrantAsync(NpgsqlTransaction tx, RemoteJobPrincipal principal, WorkflowEffectCase effect,
            bool audit, CancellationToken ct)
        {
            var sql = "SELECT " + (audit ? "audit" : "decide") +
                " FROM public.bifrost_fixture_review_grant WHERE tenant=$1 AND actor=$2 AND work_id=$3 AND case_id=$4" +
                (audit ? "" : " FOR SHARE");
            await using var grant = new NpgsqlCommand(sql, tx.Connection, tx);
            PgParamBuilder.For(grant.Parameters)
                .Text(principal.TenantId)
                .Text(principal.ActorId)
                .Uuid(effect.WorkId ?? throw new InvalidOperationException("Expected non-null value."))
                .Uuid(effect.Id);
            return await grant.ExecuteScalarAsync(ct) is true;
        }
    }

    private static DurableWorkflowSchemas AcquirePooledWolverineSchemas(
        IServiceCollection services,
        NpgsqlDataSource source,
        string docPrefix,
        string poolKey = "wolv-durable-admit")
    {
        var slot = PostgresTestTemplateDatabase.AcquireSchemaSlot(source.ConnectionString, poolKey, ["msg", "queue"]);
        services.AddSingleton(slot);
        services.AddSingleton<IHostedService>(sp => new PooledWolverineSchemaLifecycle(sp, slot, source));
        return new DurableWorkflowSchemas
        {
            Documents = docPrefix + "doc",
            Messages = slot.Prefix + "msg",
            Queues = slot.Prefix + "queue",
        };
    }

    private sealed class PooledWolverineSchemaLifecycle(
        IServiceProvider services,
        PostgresTestTemplateDatabase.LeasedSchemaSlot slot,
        NpgsqlDataSource source) : IHostedLifecycleService
    {
        public async Task StartingAsync(CancellationToken cancellationToken)
        {
            if (slot.IsMigrated)
            {
                return;
            }

            await EnsureDocumentSchemaAndExtrasAsync(services, cancellationToken, skipStorageMigrations: false);
            slot.MarkMigrated();
        }

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppedAsync(CancellationToken cancellationToken) =>
            PostgresTestTemplateDatabase.ReleaseSchemaSlotAsync(slot, source, cancellationToken);
    }

    private static Task EnsureWorkflowStorageAsync(
        IServiceProvider services,
        CancellationToken cancellationToken = default) =>
        EnsureWorkflowStorageAsync(
            services,
            DurableWorkflowRegistration.DataSource(services).ConnectionString,
            cancellationToken);

    private static async Task EnsureWorkflowStorageAsync(
        IServiceProvider services,
        string connectionString,
        CancellationToken cancellationToken = default,
        bool skipStorageMigrations = false)
    {
        var registeredSlot = services.GetService<PostgresTestTemplateDatabase.LeasedSchemaSlot>();
        bool effectiveSkip = skipStorageMigrations || (registeredSlot?.IsMigrated == true);
        string[] requiredStores = services.GetServices<DurableSchemaPreflight.RequiredStore>()
            .Select(static s => s.Name)
            .Distinct(StringComparer.Ordinal)
            .Order(StringComparer.Ordinal)
            .ToArray();
        string storeKey = "wf:" + string.Join(",", requiredStores);
        bool migrated = await PostgresTestTemplateDatabase.EnsureSharedStoresMigratedAsync(
            connectionString,
            storeKey,
            token => services.MigrateBifrostWorkflowStorageAsync(token),
            cancellationToken);
        if (migrated)
        {
            registeredSlot?.MarkMigrated();
            return;
        }

        await EnsureDocumentSchemaAndExtrasAsync(services, cancellationToken, effectiveSkip);
        registeredSlot?.MarkMigrated();
    }

    private static async Task EnsureDocumentSchemaAndExtrasAsync(
        IServiceProvider services,
        CancellationToken cancellationToken = default,
        bool skipStorageMigrations = false)
    {
        await using (var scope = services.CreateAsyncScope())
        {
            var provider = scope.ServiceProvider;
            var scopedDocuments = provider.GetRequiredService<VisitAndResultStore>();
            await using var connScope = await WorkflowConnectionScope.OpenAsync(
                DurableWorkflowRegistration.DataSource(provider),
                cancellationToken);
            await using var ensureDocSchema = new NpgsqlCommand(
                $"CREATE SCHEMA IF NOT EXISTS {PgIdentifier.Quote(scopedDocuments.SchemaName)}",
                connScope.Connection);
            await ensureDocSchema.ExecuteNonQueryAsync(cancellationToken);
        }

        if (skipStorageMigrations)
        {
            return;
        }

        foreach (var step in services.GetServices<IDurableStorageMigration>())
        {
            await step.ApplyAsync(services, cancellationToken);
        }
    }

    private static Task EnsureWorkflowEffectsAsync(IServiceProvider services, string connectionString, CancellationToken cancellationToken = default) =>
        PostgresTestTemplateDatabase.EnsureSharedStoresMigratedAsync(
            connectionString,
            "wf-effects-store",
            token => services.MigrateBifrostWorkflowEffectsAsync(token),
            cancellationToken);

    /// <summary>
    /// An LSN measures the whole instance. Finish catalog maintenance on the private template
    /// before cloning it so its migrations cannot trigger autovacuum during the measured batch.
    /// </summary>
    private static async Task InstallWorkflowStoresTemplateAsync(string templateConnection, CancellationToken cancellationToken)
    {
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(templateConnection, cancellationToken);
        var connection = connScope.Connection;
        await using (var allocatorTx = await connection.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken))
        {
            await new PostgresAllocator().InitializeAsync(allocatorTx, cancellationToken);
            await FencedCommit.CommitOnceAsync(allocatorTx, cancellationToken);
        }

        foreach (string store in (string[])["effects", "workflow"])
        {
            await using var storeTx = await connection.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken);
            await Bifrost.Schema.SchemaMigrator.ApplyAsync(store, Bifrost.Schema.SchemaMigrator.CurrentTarget(store), storeTx, cancellationToken);
            await FencedCommit.CommitOnceAsync(storeTx, cancellationToken);
        }

        await using var maintain = new NpgsqlCommand("VACUUM ANALYZE", connection);
        await maintain.ExecuteNonQueryAsync(cancellationToken);
    }
}
