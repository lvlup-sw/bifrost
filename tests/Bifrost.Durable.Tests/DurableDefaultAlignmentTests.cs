// =============================================================================
// <copyright file="DurableDefaultAlignmentTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using JasperFx.CodeGeneration;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Npgsql;

using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Wolverine;
using Wolverine.Postgresql.Transport;
using Wolverine.Runtime;

namespace Bifrost.Durable.Tests;

/// <summary>Verifies aligned defaults across durable PostgreSQL, Wolverine queues, batching, and sharding.</summary>
public sealed class DurableDefaultAlignmentTests
{
    private const string SampleConnectionString = "Host=localhost;Port=5432;Database=bifrost_defaults;Username=postgres;Password=postgres";

    /// <summary>Verifies that omitted auto-prepare and session-reset settings receive the aligned defaults.</summary>
    [Test]
    public async Task ApplyDefaultDataSourceSettings_OmittedAutoPrepare_EnablesAutoPrepareDefaults()
    {
        var applied = DurableWorkflowRegistration.ApplyDefaultDataSourceSettings(SampleConnectionString);

        await Assert.That(applied.NoResetOnClose).IsTrue();
        await Assert.That(applied.MaxAutoPrepare).IsEqualTo(64);
        await Assert.That(applied.AutoPrepareMinUsages).IsEqualTo(2);
    }

    /// <summary>Verifies that caller-supplied auto-prepare settings are preserved verbatim.</summary>
    [Test]
    public async Task ApplyDefaultDataSourceSettings_ExplicitAutoPrepare_PreservesCallerSettings()
    {
        var disabled = DurableWorkflowRegistration.ApplyDefaultDataSourceSettings(
            SampleConnectionString + ";Max Auto Prepare=0");
        var custom = DurableWorkflowRegistration.ApplyDefaultDataSourceSettings(
            SampleConnectionString + ";MaxAutoPrepare=16;AutoPrepareMinUsages=5");

        await Assert.That(disabled.NoResetOnClose).IsTrue();
        await Assert.That(disabled.MaxAutoPrepare).IsEqualTo(0);
        await Assert.That(custom.MaxAutoPrepare).IsEqualTo(16);
        await Assert.That(custom.AutoPrepareMinUsages).IsEqualTo(5);
    }

    /// <summary>Verifies that NoResetOnClose and auto-prepare both stay active unless the caller opts out.</summary>
    [Test]
    public async Task ApplyDefaultDataSourceSettings_NoResetOnClose_PreservesAutoPrepareAndExplicitResetChoice()
    {
        var explicitNoReset = DurableWorkflowRegistration.ApplyDefaultDataSourceSettings(
            SampleConnectionString + ";No Reset On Close=true");
        var explicitReset = DurableWorkflowRegistration.ApplyDefaultDataSourceSettings(
            SampleConnectionString + ";No Reset On Close=false");

        await Assert.That(explicitNoReset.NoResetOnClose).IsTrue();
        await Assert.That(explicitNoReset.MaxAutoPrepare).IsEqualTo(64);
        await Assert.That(explicitNoReset.AutoPrepareMinUsages).IsEqualTo(2);
        await Assert.That(explicitReset.NoResetOnClose).IsFalse();
        await Assert.That(explicitReset.MaxAutoPrepare).IsEqualTo(64);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task WorkflowRegistrationPreservesUnkeyedBatchDispatchUnlessExplicitlyOverridden(bool overrideBatch)
    {
        var compiled = CompileSampleService();
        var options = new WolverineOptions();
        var defaults = new DurableWorkflowOptions { BatchDispatch = false, EnableEagerAdmission = false };
        options.Services.AddSingleton(defaults);
        options.Services.AddKeyedSingleton("other", new DurableWorkflowOptions { BatchDispatch = true });
        options.UseBifrostDurableWorkflow(
            SampleConnectionString,
            new DurableWorkflowSchemas { Documents = "test_docs", Messages = "test_messages", Queues = "test_queues" },
            workflow =>
            {
                if (overrideBatch)
                {
                    workflow.BatchDispatch = true;
                }
            },
            CheckRole(compiled.Coordinator, compiled.Digest));

        await using var provider = options.Services.BuildServiceProvider();
        var configured = provider.GetRequiredService<DurableWorkflowOptions>();
        await Assert.That(configured.BatchDispatch).IsEqualTo(overrideBatch);
        await Assert.That(configured.EnableEagerAdmission).IsFalse();
        await Assert.That(defaults.BatchDispatch).IsFalse();
    }

    /// <summary>Job dispatchers need only allocator access. A catalog added later must still enable workflow preflight.</summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task DispatcherPreflightRequiresWorkflowStorageOnlyWithACatalog(bool hasCatalog)
    {
        var compiled = CompileSampleService();
        var services = new ServiceCollection();
        services.AddBifrostDurableWorkflow(
            SampleConnectionString,
            new DurableWorkflowSchemas { Documents = "test_docs", Messages = "test_messages", Queues = "test_queues" },
            CheckRole(compiled.Dispatcher, compiled.Digest));
        if (hasCatalog)
        {
            services.AddSingleton<WorkflowActivationCatalog>(_ => throw new InvalidOperationException("Preflight must not construct the catalog."));
        }

        await using var provider = services.BuildServiceProvider();
        var stores = provider.GetServices<DurableSchemaPreflight.RequiredStore>().Select(store => store.Name).ToHashSet();
        await Assert.That(stores.Contains("allocator")).IsTrue();
        await Assert.That(stores.Contains("workflow")).IsEqualTo(hasCatalog);
    }

    /// <summary>Verifies symmetric queue polling, completion batch defaults, and TypeLoadMode.Static preservation.</summary>
    [Test]
    public async Task UseBifrostDurableWorkflow_AlignsQueuePollingCompletionBatchAndTypeLoadMode()
    {
        var compiled = CompileSampleService();
        var coordinatorCheck = CheckRole(compiled.Coordinator, compiled.Digest);
        var dispatcherCheck = CheckRole(compiled.Dispatcher, compiled.Digest);

        using var host = Host.CreateDefaultBuilder()
            .UseWolverine(opts => opts.UseBifrostDurableWorkflow(
                SampleConnectionString,
                new DurableWorkflowSchemas { Documents = "test_docs", Messages = "test_messages", Queues = "test_queues" },
                coordinatorCheck,
                dispatcherCheck))
            .Build();

        var runtime = host.Services.GetRequiredService<IWolverineRuntime>();
        var transport = runtime.Options.Transports.GetOrCreate<PostgresqlTransport>(null);
        var admissionQueue = transport.Queues[DurableWorkflowRegistration.AdmissionQueue];
        admissionQueue.Compile(runtime);

        await Assert.That(admissionQueue.PollingInterval).IsEqualTo(TimeSpan.FromMilliseconds(100));
        await Assert.That(host.Services.GetService<IAssemblyGenerator>()).IsNotNull();

        var batch = host.Services.GetRequiredService<DurableCompletionBatch>();
        await Assert.That(batch.MaxBatchSize).IsEqualTo(DurableCompletionBatchOptions.DefaultMaxBatchSize);
        await Assert.That(batch.MaxBatchSize).IsEqualTo(32);

        var staticOptions = new WolverineOptions();
        staticOptions.CodeGeneration.TypeLoadMode = TypeLoadMode.Static;
        staticOptions.Services.AddSingleton(new DurableCompletionBatchOptions { MaxBatchSize = 16 });
        staticOptions.UseBifrostDurableWorkflow(
            SampleConnectionString,
            new DurableWorkflowSchemas { Documents = "test_docs", Messages = "test_messages", Queues = "test_queues" },
            coordinatorCheck);

        await Assert.That(staticOptions.CodeGeneration.TypeLoadMode).IsEqualTo(TypeLoadMode.Static);
        await Assert.That(staticOptions.Services.Any(s => s.ServiceType == typeof(IAssemblyGenerator))).IsFalse();

        await using (var customProvider = staticOptions.Services.BuildServiceProvider())
        {
            var customBatch = customProvider.GetRequiredService<DurableCompletionBatch>();
            await Assert.That(customBatch.MaxBatchSize).IsEqualTo(16);
        }
    }

    /// <summary>Verifies processor-scaled shard-session defaults and hosted DI registration for PostgresWorkDispatcher.</summary>
    [Test]
    public async Task PostgresWorkDispatcher_DefaultMaxShardSessionsAndDiRegistration_AreAligned()
    {
        var defaultDispatcherOptions = new PostgresWorkDispatcherOptions();
        const int expectedShards = 2;
        int expectedSupervisorBatch = Math.Clamp(Environment.ProcessorCount, 4, 16);

        await Assert.That(defaultDispatcherOptions.MaxShardSessions).IsEqualTo(expectedShards);
        await Assert.That(SupervisorPollingService.AdvanceBatchSize).IsEqualTo(expectedSupervisorBatch);

        var services = new ServiceCollection();
        services.AddLogging();
        await using var dataSource = NpgsqlDataSource.Create(SampleConnectionString);
        services.AddSingleton(dataSource);
        services.AddBifrostPostgresWorkDispatcher(
            "orders",
            new AllocationLimits { Pool = 16, PerTenant = 4, RelaxedPriority = new DurableRelaxedPriority(4) },
            static (_, _, _) => ValueTask.FromResult(new AllocationOutcome(AllocationOutcomeKind.Succeeded)));

        await Assert.That(() => services.AddBifrostPostgresWorkDispatcher(
            "orders",
            new AllocationLimits { Pool = 16, PerTenant = 4, RelaxedPriority = new DurableRelaxedPriority(4) },
            static (_, _, _) => ValueTask.FromResult(new AllocationOutcome(AllocationOutcomeKind.Succeeded))))
            .Throws<InvalidOperationException>();

        await using var provider = services.BuildServiceProvider();
        var keyed = provider.GetRequiredKeyedService<PostgresWorkDispatcher>("orders");
        var hostedServices = provider.GetServices<IHostedService>().ToArray();

        await Assert.That(keyed).IsNotNull();
        await Assert.That(hostedServices.Length).IsEqualTo(1);
    }

    internal static CompiledService CompileSampleService()
    {
        var service = Service.Create("defaults-probe");
        var pool = service.Pool("workers");
        var job = service.Job("echo", 1, new Schema<int>("probe.in.v1"), new Schema<int>("probe.out.v1"))
            .In(pool)
            .Handler("probe.echo");
        var flow = service.Workflow("flow", 1, new Schema<int>("probe.state.v1"));
        flow.Dispatch("step", job, dispatch => dispatch
            .Request("probe.req", SelectRequest)
            .Operation("probe.op", SelectOperation)
            .Deadline("probe.dl", SelectDeadline)
            .OnSuccess("probe.ok", ApplyResult));
        return ServiceCompiler.Compile(service.Build()).Service!;
    }

    private static int SelectRequest(int state) => state;

    private static OperationKey SelectOperation(int state) => new($"op:{state}");

    private static DateTimeOffset SelectDeadline(int state) => DateTimeOffset.UnixEpoch;

    private static int ApplyResult(int state, int result) => result;

    internal static HostActivationCheck CheckRole<TManifest>(TManifest manifest, string digest)
        where TManifest : class
    {
        var requirements = manifest switch
        {
            CoordinatorManifest c => RoleArtifacts.Requirements(c),
            DispatcherManifest d => RoleArtifacts.Requirements(d),
            _ => throw new ArgumentOutOfRangeException(nameof(manifest)),
        };

        return new HostActivationCheck(
            requirements,
            new HostRegistration(
                HostExecutionMode.Durable,
                requirements.Bindings,
                requirements.SchemaIds,
                requirements.Header.RequiredCapabilities,
                requirements.Resources),
            requirements.Header.Role,
            digest,
            HostConfigurationSource.CSharp(),
            requirements.Header.RoleSchemaVersion);
    }
}
