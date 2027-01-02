using System.Security.Cryptography;
using System.Text.Json;

using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Supervisor.Runner;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private const string PlacementIdentity = "restricted-ocr";
    private static readonly VersionedKey ExecuteKey = new("execute", 1);
    private static readonly VersionedKey PolicyKey = new("policy", 1);

    [Test]
    public async Task PlacementsRejectMissingDuplicateExtraAndLocalBindingsForIsolatedWork()
    {
        var service = CompilePlacedJobs();
        var manifest = FixtureActivation(service, (_, _, _) => throw new InvalidOperationException()).Manifest;
        var trusted = WorkerPlacement.Trusted(PolicyKey);
        var isolated = WorkerPlacement.Isolated(ExecuteKey, new() { Tenant = "tenant-test", WorkerIdentity = PlacementIdentity });
        await Assert.ThrowsAsync<ArgumentException>(() => Task.FromResult(WorkerPlacement.Isolated(ExecuteKey,
            new() { Tenant = "tenant-test", WorkerIdentity = " " })));
        await Assert.ThrowsAsync<ArgumentException>(() => Configure([trusted]));
        await Assert.ThrowsAsync<ArgumentException>(() => Configure([trusted, isolated, isolated]));
        await Assert.ThrowsAsync<ArgumentException>(() => Configure([trusted, isolated, WorkerPlacement.Trusted(new("wrong", 1))]));
        var services = PlacementServices(service);
        await Assert.ThrowsAsync<InvalidOperationException>(() => Configure([trusted, isolated], services, BindAll));
        await Assert.That(services.Any(item => item.ServiceType == typeof(PlacedExecuteHandler))).IsFalse();
        var missing = PlacementServices(service);
        await Configure([trusted, isolated], missing, static _ => { });
        await using var provider = missing.BuildServiceProvider();
        await Assert.ThrowsAsync<InvalidOperationException>(() => ValidatePlacementsAsync(provider));

        Task Configure(WorkerPlacement[] placements, IServiceCollection? collection = null, Action<DurableWorkerHandlerBuilder>? bind = null)
        {
            (collection ?? PlacementServices(service)).AddBifrostWorkerPlacements(service, manifest, placements,
                FixtureFairnessJson.Default.Options, bind ?? BindPolicy, PlacementPolling());
            return Task.CompletedTask;
        }
    }

    [Test]
    public async Task PlacementsKeepAllExplicitlyTrustedHandlersInProcess()
    {
        var service = CompilePlacedJobs();
        var activation = FixtureActivation(service, (_, _, _) => throw new InvalidOperationException()).Manifest;
        var services = PlacementServices(service);
        services.AddBifrostWorkerPlacements(service, activation, [WorkerPlacement.Trusted(ExecuteKey), WorkerPlacement.Trusted(PolicyKey)],
            FixtureFairnessJson.Default.Options, BindAll, PlacementPolling());
        await using var provider = services.BuildServiceProvider();
        await ValidatePlacementsAsync(provider);
        await Assert.That(provider.GetService<IStepExecutor>()).IsNull();
        await Assert.That(provider.GetRequiredService<IIsolatedWorkerLauncher>()).IsTypeOf<InProcessWorkerLauncher>();
        await Assert.That(provider.GetService<IsolatedWorkerLaunchers>()).IsNull();
        await Assert.That(provider.GetService<TrustedWorkerRunner>()).IsNull();
        await using var scope = provider.CreateAsyncScope();
        await Assert.That(scope.ServiceProvider.GetService<PlacedExecuteHandler>()).IsNotNull();
        await Assert.That(scope.ServiceProvider.GetService<PlacedPolicyHandler>()).IsNotNull();
    }

    [Test]
    public async Task PlacementsRefuseAnIndependentDirectExecutorBeforeAndAfterRegistration()
    {
        var service = CompilePlacedJobs();
        var activation = FixtureActivation(service, (_, _, _) => throw new InvalidOperationException()).Manifest;
        WorkerPlacement[] placements = [WorkerPlacement.Trusted(ExecuteKey), WorkerPlacement.Trusted(PolicyKey)];
        var early = PlacementServices(service).AddSingleton<IStepExecutor>(static _ => throw new NotSupportedException());
        early.AddBifrostWorkerPlacements(service, activation, placements, FixtureFairnessJson.Default, BindAll, PlacementPolling());
        await using var earlyProvider = early.BuildServiceProvider();
        await Assert.ThrowsAsync<InvalidOperationException>(() => ValidatePlacementsAsync(earlyProvider));

        var late = PlacementServices(service);
        late.AddBifrostWorkerPlacements(service, activation, placements, FixtureFairnessJson.Default.Options, BindAll, PlacementPolling());
        late.AddSingleton<IStepExecutor>(static _ => throw new NotSupportedException());
        await using var provider = late.BuildServiceProvider();
        await Assert.ThrowsAsync<InvalidOperationException>(() => ValidatePlacementsAsync(provider));
    }

    [Test]
    [ManagedRecoveryFixture.TwoClustersRequired]
    public async Task PlacementsKeepThePinnedRunnerAcrossReplacementAndRejectStaleStarts()
    {
        var service = CompilePlacedJobs();
        var installation = $"placements-{Guid.NewGuid():N}";
        var capture = new SupervisorRunner { CaptureOnly = true, ExpectedRecoveryEpoch = new RecoveryEpoch(installation, 1) };
        var path = ManagedRecoveryFixture.HighWaterDirectory();
        await using var fixture = await Fixture.StartAsync(service: service, supervisedRunner: capture, supervisedLimits: NewSupervisorLimits(),
            configureProducer: services => services.AddBifrostManagedRecovery(options =>
            {
                options.Installation = installation;
                options.Acknowledgment = ManagedCommitAcknowledgment.Synchronous;
                options.AutomaticFailover = true;
                options.RecoveryWindow = TimeSpan.FromDays(7);
                options.HighWater = new FileManagedRecoveryHighWater(path);
            }));
        var session = fixture.Services.GetRequiredService<RecoveryRuntimeSession>();
        var activation = fixture.Services.GetRequiredService<WorkflowActivationCatalog>().Current.Manifest;
        capture.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var owner = await StartSupervisedAsync(fixture);
        await fixture.Supervisor.AdvanceAsync(owner);
        var request = capture.CapturedRequest ?? throw new InvalidOperationException("Expected the isolated job.");
        var deployments = await PinAsync(request);
        var allPins = await PinAsync(request, activation.Workers);
        var extraPins = await PinAsync(request, activation.Workers, extraTenant: true);
        await using var ledger = BifrostNpgsqlDataSourceDefaults.CreatePooled(ManagedRecoveryFixture.Standby);
        await TrustedWorkerRunner.MigrateAsync(ledger);
        var backend = new RunnerIsolationBackend(ledger, session.Epoch, loseResponses: false);

        await using var isolated = Compose(PlacementIdentity, allIsolated: allPins);
        await ValidatePlacementsAsync(isolated);
        await Assert.That(isolated.GetRequiredService<IIsolatedWorkerLauncher>()).IsTypeOf<TrustedWorkerRunner>();
        await Assert.That(isolated.GetService<DurableWorkerHandlers>()).IsNull();
        await Assert.That(isolated.GetService<PlacedPolicyHandler>()).IsNull();
        await using var unpinned = Compose(PlacementIdentity, allIsolated: deployments);
        await Assert.ThrowsAsync<InvalidOperationException>(() => ValidatePlacementsAsync(unpinned));
        await using var additional = Compose(PlacementIdentity, allIsolated: extraPins);
        await Assert.ThrowsAsync<InvalidOperationException>(() => ValidatePlacementsAsync(additional));
        await using var wrongIdentity = Compose("wrong-worker");
        await Assert.ThrowsAsync<InvalidOperationException>(() => ValidatePlacementsAsync(wrongIdentity));
        await using var noVerifier = Compose(PlacementIdentity, verifier: false);
        await Assert.ThrowsAsync<InvalidOperationException>(() => ValidatePlacementsAsync(noVerifier));
        await using var noRecovery = Compose(PlacementIdentity, recovery: false);
        await Assert.ThrowsAsync<InvalidOperationException>(() => ValidatePlacementsAsync(noRecovery));
        await using var conflict = Compose(PlacementIdentity, duplicate: true);
        await Assert.ThrowsAsync<InvalidOperationException>(() => ValidatePlacementsAsync(conflict));
        await Assert.That(backend.Creates).IsEqualTo(0);

        await using (var first = Compose(PlacementIdentity))
        {
            await ValidatePlacementsAsync(first);
            await using var scope = first.CreateAsyncScope();
            await Assert.That(scope.ServiceProvider.GetService<PlacedExecuteHandler>()).IsNull();
            await Assert.That(scope.ServiceProvider.GetService<PlacedPolicyHandler>()).IsNotNull();
            var routes = first.GetRequiredService<IsolatedWorkerLaunchers>();
            await Assert.That(routes.Find("policy")).IsNull();
            var worker = routes.Find("execute") ?? throw new InvalidOperationException("Missing isolated placement.");
            await Assert.That(worker).IsSameReferenceAs(first.GetRequiredService<TrustedWorkerRunner>());
            await Assert.That((await worker.StartAsync(new(request), owner, default)).State).IsEqualTo(IsolatedWorkerState.Running);
        }

        await using var fresh = Compose(PlacementIdentity);
        await ValidatePlacementsAsync(fresh);
        var replacement = fresh.GetRequiredService<IsolatedWorkerLaunchers>().Find("execute")
            ?? throw new InvalidOperationException("A replacement lost the isolated placement.");
        await Assert.That((await replacement.LookupAsync(new(request), default)).State).IsEqualTo(IsolatedWorkerState.Running);
        await Assert.That((await replacement.StartAsync(new(request), owner, default)).State).IsEqualTo(IsolatedWorkerState.Running);
        var other = ManagedRecoveryFixture.Gate(fixture.Documents.DataSource, installation, path);
        await other.StartAsync();
        await other.RecordRestoreAsync();
        await Assert.That((await replacement.StartAsync(new(request), owner, default)).State).IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That(backend.Creates).IsEqualTo(1);
        await Assert.That(backend.WorkerIdentity).IsEqualTo(PlacementIdentity);

        ServiceProvider Compose(string identity, bool verifier = true, bool recovery = true, bool duplicate = false,
            PinnedWorkerIsolationDeployments? allIsolated = null)
        {
            var services = PlacementServices(service);
            services.AddSingleton(session);
            services.AddSingleton(fixture.Documents);
            services.AddSingleton(fixture.NewTrustedRunner(ledger, allIsolated ?? deployments, backend, recovery ? session : null));
            if (verifier)
            {
                services.AddSingleton<IWorkerArtifactVerifier>(capture);
            }

            var principal = new WorkerIsolationIdentity { Tenant = request.Address.Tenant, WorkerIdentity = identity };
            var policy = allIsolated is null ? WorkerPlacement.Trusted(PolicyKey) : WorkerPlacement.Isolated(PolicyKey, principal);
            services.AddBifrostWorkerPlacements(service, activation, [policy,
                WorkerPlacement.Isolated(ExecuteKey, principal)], FixtureFairnessJson.Default,
                allIsolated is null ? BindPolicy : null, PlacementPolling());
            if (duplicate)
            {
                services.AddBifrostIsolatedWorkerLauncher(PolicyKey.Name, _ => capture);
            }

            return services.BuildServiceProvider();
        }
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    [ManagedRecoveryFixture.TwoClustersRequired]
    public async Task PlacementsFenceATakeoverDuringRemoteAcceptance(bool stopping, bool after)
    {
        var installation = $"acceptance-{Guid.NewGuid():N}";
        var capture = new SupervisorRunner { CaptureOnly = true, ExpectedRecoveryEpoch = new RecoveryEpoch(installation, 1) };
        var path = ManagedRecoveryFixture.HighWaterDirectory();
        await using var fixture = await Fixture.StartAsync(supervisedRunner: capture, supervisedLimits: NewSupervisorLimits(),
            configureProducer: services => services.AddBifrostManagedRecovery(options =>
            {
                options.Installation = installation;
                options.Acknowledgment = ManagedCommitAcknowledgment.Synchronous;
                options.AutomaticFailover = true;
                options.RecoveryWindow = TimeSpan.FromDays(7);
                options.HighWater = new FileManagedRecoveryHighWater(path);
            }));
        var session = fixture.Services.GetRequiredService<RecoveryRuntimeSession>();
        capture.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var owner = await StartSupervisedAsync(fixture);
        await fixture.Supervisor.AdvanceAsync(owner);
        var request = capture.CapturedRequest ?? throw new InvalidOperationException("Expected the isolated job.");
        await using var ledger = BifrostNpgsqlDataSourceDefaults.CreatePooled(ManagedRecoveryFixture.Standby);
        await TrustedWorkerRunner.MigrateAsync(ledger);
        var backend = new RunnerIsolationBackend(ledger, session.Epoch, loseResponses: false);
        var runner = fixture.NewTrustedRunner(ledger, new RunnerDeployments(), backend, session);
        var other = ManagedRecoveryFixture.Gate(fixture.Documents.DataSource, installation, path);
        await other.StartAsync();
        if (stopping)
        {
            await Assert.That((await runner.StartAsync(request, owner, default)).State).IsEqualTo(IsolatedWorkerState.Running);
        }

        if (after)
        {
            backend.AfterAcceptance = other.RecordRestoreAsync;
        }
        else
        {
            backend.BeforeAcceptance = other.RecordRestoreAsync;
        }

        var observed = stopping
            ? await runner.StopAsync(request.LaunchId, owner, session.Epoch, default)
            : await runner.StartAsync(request, owner, default);
        await Assert.That(other.CurrentEpoch).IsNotEqualTo(request.RecoveryEpoch);
        await Assert.That(observed.State).IsEqualTo(IsolatedWorkerState.Unknown);
        await Assert.That(stopping ? backend.Stops : backend.Creates).IsEqualTo(after ? 1 : 0);
    }

    private static async Task<PinnedWorkerIsolationDeployments> PinAsync(IsolatedWorkerRequest request,
        IEnumerable<ActivatedJobExecutable>? workers = null, bool extraTenant = false)
    {
        var bindings = (workers ?? [request.Executable]).Select(executable => new
        {
            request.Address.Tenant,
            request.ActivationId,
            Executable = executable,
            Image = $"fixture.invalid/isolated@sha256:{Digest("image")}",
            WorkerIdentity = PlacementIdentity,
        });
        if (extraTenant)
        {
            bindings = bindings.Append(bindings.First() with { Tenant = "another-tenant" });
        }

        var manifest = new { Contract = "bifrost-worker-deployments/v1", Bindings = bindings };
        var bytes = JsonSerializer.SerializeToUtf8Bytes(manifest, new JsonSerializerOptions { PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower });
        var filename = Path.GetTempFileName();
        try
        {
            await File.WriteAllBytesAsync(filename, bytes);
            return await PinnedWorkerIsolationDeployments.LoadAsync(filename, Convert.ToHexStringLower(SHA256.HashData(bytes)));
        }
        finally
        {
            File.Delete(filename);
        }
    }

    private static Task ValidatePlacementsAsync(IServiceProvider provider) =>
        provider.GetRequiredService<PlacementPlan>().ValidateAsync(provider, CancellationToken.None);

    private static SupervisorPollingPolicy PlacementPolling() => new() { Interval = TimeSpan.FromSeconds(1), MaxOwned = 2, ScanBatch = 4 };

    private static IServiceCollection PlacementServices(CompiledService service) => new ServiceCollection()
        .AddSingleton(Fixture.Check(RoleArtifacts.Requirements(service.Dispatcher)) with { RequiredMode = HostExecutionMode.Durable })
        .AddSingleton(new DurableDispatchRoutes([service.Dispatcher], service.Dispatcher.Jobs.Select(job =>
            new DurableJobRoute(service.Digest, job.Key, "placed", new() { Pool = 2, PerTenant = 1 }))));

    private static void BindPolicy(DurableWorkerHandlerBuilder handlers) =>
        handlers.For(new JobHandle<int, int>(new("durable-proof", "policy", 1), Schema, Schema)).Use<PlacedPolicyHandler>();

    private static void BindAll(DurableWorkerHandlerBuilder handlers)
    {
        BindPolicy(handlers);
        handlers.For(new JobHandle<int, int>(new("durable-proof", "execute", 1), Schema, Schema)).Use<PlacedExecuteHandler>();
    }

    private sealed class PlacedPolicyHandler : IJobHandler<int, int>
    {
        public ValueTask<int> HandleAsync(int request, JobAttemptContext context, CancellationToken cancellationToken) =>
            ValueTask.FromResult(request);
    }

    private sealed class PlacedExecuteHandler : IJobHandler<int, int>
    {
        public ValueTask<int> HandleAsync(int request, JobAttemptContext context, CancellationToken cancellationToken) =>
            ValueTask.FromResult(request + 1);
    }

    private static CompiledService CompilePlacedJobs()
    {
        var definition = Service.Create("durable-proof");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        var execute = definition.Job("execute", 1, number, number).In(pool);
        execute.Handler("durable.execute");
        var policy = definition.Job("policy", 1, number, number).In(pool);
        policy.Handler("durable.policy");
        definition.Workflow("flow", 1, number)
            .Dispatch("first", execute, step => step.Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce, "second"))
            .Dispatch("second", policy, step => step.Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce, "done"))
            .End("done");
        var compiler = ServiceCompiler.Compile(definition.Build());
        return compiler.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiler.Diagnostics));
    }
}
