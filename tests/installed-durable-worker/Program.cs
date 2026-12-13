// The worker has the worker role, its artifact pins and the application handler. It has no database service.
// The supervisor checked the compiled dependency before it could poll the physical pool.
using System.Collections.Immutable;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Wolverine;

const string dependency = InstalledRenderer.Dependency;
var compiled = InstalledRenderer.CompiledService;
var worker = compiled.Worker.Jobs.Single();
var job = InstalledRenderer.Jobs.DoubleV1;
var bindings = new EmptyBindings();
var executable = new ActivatedJobExecutable(worker.Key, worker.Handler.Id, EmptyBindings.Digest, EmptyBindings.Digest, EmptyBindings.Digest, EmptyBindings.Digest);
var activation = ActivationManifest.Create(compiled.Coordinator, compiled.Worker, bindings.ArtifactDigest, [], [], [executable], JsonSerializer.SerializeToElement(new { }));
var renderer = new ControlledRenderer();

var isolated = Host.CreateApplicationBuilder();
isolated.Logging.ClearProviders();
isolated.Services.AddSingleton(renderer);
isolated.Services.AddScoped<DoubleHandler>();
isolated.Services.AddBifrostDurableWorker(compiled.Worker, activation, [executable], WorkerJson.Default.Options)
    .Bind(job, (services, input, attempt, ct) => services.GetRequiredService<DoubleHandler>().HandleAsync(input, attempt, ct));
using var workerHost = isolated.Build();
await workerHost.StartAsync();
var provider = new TestProvider(workerHost.Services.GetRequiredService<DurableWorkerHandlers>());
var tenant = "tenant-" + Guid.NewGuid().ToString("N");
var store = "i" + Guid.NewGuid().ToString("N");
var database = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") ?? throw new InvalidOperationException("A disposable PostgreSQL connection is required.");
var requirements = RoleArtifacts.Requirements(compiled.Dispatcher);
var role = new HostActivationCheck(requirements, new HostRegistration(HostExecutionMode.Durable, requirements.Bindings, requirements.SchemaIds,
    requirements.Header.RequiredCapabilities, requirements.Resources), ServiceRole.Dispatcher, compiled.Digest, HostConfigurationSource.CSharp("Program.cs", 1));
using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
var ct = timeout.Token;

IHost Build(RemoteJobPrincipal caller, bool supervise, string? supervisionBudget = null)
{
    var host = Host.CreateDefaultBuilder().ConfigureLogging(log => log.ClearProviders()).UseWolverine(options =>
    {
        options.UseBifrostDurableWorkflow(database, new DurableWorkflowSchemas { Documents = store + "doc", Messages = store + "msg", Queues = store + "queue" }, role);
        options.Services.AddScoped(_ => caller);
        options.Services.AddSingleton<IJobStartPolicy, Grant>();
        options.Services.AddBifrost(compiled, WorkerJson.Default.Options)
            .UseDurableExecution(new WorkflowActivationCatalog(new WorkflowActivation(activation, compiled.Coordinator, bindings)),
                new DurableDispatchRoutes([compiled.Dispatcher], [new(compiled.Digest, worker.Key, store, new() { Pool = 2, PerTenant = 2 })]))
            .BindInput(job, value => value >= 0);
        options.Services.AddBifrostDurableRemoteJobAdmission();
        options.Services.AddScoped<IRemoteWorkflowVisitAccess, OperatorAccess>();
        if (supervise)
        {
            options.Services.AddBifrostDurableWorkStop<OperatorAccess>();
            options.Services.AddSingleton(new SupervisorLimits { Budget = supervisionBudget ?? dependency, CpuSlots = 1, ProviderPermits = 1, SpendLimit = 20, LaunchSpend = 2, WaitSlots = 1, ExternalWait = TimeSpan.FromSeconds(35), HeartbeatLease = TimeSpan.FromSeconds(10), ExecutionTimeout = TimeSpan.FromSeconds(35), TenantProviderPermits = 1 });
            options.Services.AddSingleton<IDurableResultReader>(bindings);
            options.Services.AddSingleton<IIsolatedWorkerLauncher>(provider);
            options.Services.AddSingleton<IWorkerArtifactVerifier>(provider);
            options.Services.AddSingleton<IWorkerEffectReconciler>(provider);
            options.UseBifrostWorkflowSupervisor(new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(60), MaxOwned = 2, ScanBatch = 8 });
        }
    }).Build();

    if (supervise)
    {
        provider.Verify = async (claim, launch, token) =>
        {
            await using var scope = host.Services.CreateAsyncScope();
            return await scope.ServiceProvider.GetRequiredService<AttemptSupervisor>().VerifyLaunchAuthorityAsync(claim, launch, token);
        };
    }

    return host;
}

var caller = new RemoteJobPrincipal { TenantId = tenant, ActorId = "producer" };
ReceiptV1 first;
ReceiptV1 second;
using (var producer = Build(caller, false))
{
    await producer.Services.MigrateBifrostWorkflowStorageAsync(ct);
    await producer.StartAsync(ct);
    await using var scope = producer.Services.CreateAsyncScope();
    var client = scope.ServiceProvider.GetRequiredService<IJobClient>();
    var start = (JobStartResult<int>.Accepted)await client.StartJobAsync(job, 4, "one", ct);
    first = start.Receipt;
    second = await HttpIngress.CommitAndLoseResponseAsync(scope.ServiceProvider, compiled.Dispatcher, worker.Key, job, caller, first, client, ct);
    Require(!start.Replayed && await client.StartJobAsync(job, 8, "full", ct) is JobStartResult<int>.Rejected { Reason: JobStartFailure.Full }, "first admission and capacity");
    await producer.StopAsync(ct);
}

using (var wrongBudget = Build(caller, true, "unrelated-dependency"))
{
    try
    {
        await wrongBudget.StartAsync(ct);
        throw new InvalidOperationException("Mismatched dependency capacity started the worker.");
    }
    catch (InvalidOperationException ex) when (ex.Message.Contains("supervisor budget", StringComparison.Ordinal))
    {
    }
}

using (var restarted = Build(caller, true))
{
    await restarted.StartAsync(ct);
    await using var scope = restarted.Services.CreateAsyncScope();
    var client = scope.ServiceProvider.GetRequiredService<IJobClient>();
    var replay = (JobStartResult<int>.Accepted)await client.RecoverAsync(job, "one", ct);
    Require(replay.Replayed && replay.Receipt == first, "restart recovery");
    var supervisor = scope.ServiceProvider.GetRequiredService<AttemptSupervisor>();
    var capabilities = await scope.ServiceProvider.GetRequiredService<IJobCapabilities>().GetCapabilitiesAsync(job.Key, ct);
    Require(capabilities is { Durable: true, DependencyLimits: true, ExternalWait: true, Management: true }, "supervised capabilities");
    while (await supervisor.ReadProviderOccupancyAsync(tenant, ct) is not { Total: 1, Tenant: 1, Waiting: 1, TenantWaiting: 1 })
    {
        await Task.Delay(40, ct);
    }

    Require(provider.Starts == 1 && renderer.Calls == 1, "provider quota and a single parked typed handler");
    renderer.Release();
    foreach (var (receipt, expected) in new[] { (first, 8), (second, 12) })
    {
        var work = receipt;
        while ((await client.GetStatusAsync(job.Ticket(work), ct))?.State != JobStateV1.Succeeded)
        {
            await Task.Delay(40, ct);
        }

        Require((await client.GetResultAsync(job.Ticket(work), ct)) is { Outcome: OutcomeKindV1.Succeeded } result && result.Value == expected, "typed result");
    }

    Require(provider.Starts == 2 && renderer.Calls == 2 && (await supervisor.ReadProviderOccupancyAsync(tenant, ct)).Total == 0, "released provider budget");
    Require(await provider.RejectsStaleAsync(ct), "terminal launch fence");
    await HttpIngress.CheckRestartAsync(scope.ServiceProvider, compiled.Dispatcher, worker.Key, job, caller, second, ct);
    await restarted.StopAsync(ct);
}

using (var foreign = Build(caller with { TenantId = tenant + "-other" }, false))
{
    await foreign.StartAsync(ct);
    await using var scope = foreign.Services.CreateAsyncScope();
    var client = scope.ServiceProvider.GetRequiredService<IJobClient>();
    Require(await client.GetResultAsync(job.Ticket(first), ct) is null &&
            await client.GetStatusAsync(job.Ticket(first), ct) is null, "foreign status and result");
    await foreign.StopAsync(ct);
}

await workerHost.StopAsync(ct);
await SharedEcho.VerifyAsync(database, ct);
using var namedTimeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
await NamedDependencies.VerifyAsync(database, namedTimeout.Token);
Console.WriteLine("PASS packaged DI and authenticated HTTP origination, dropped HTTP response, restart, scoped typed worker, declared dependency quota, parked launch, exact results and stale/foreign denial");
static void Require(bool condition, string operation)
{
    if (!condition) throw new InvalidOperationException(operation);
}

sealed class ControlledRenderer
{
    private readonly TaskCompletionSource released = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int calls;
    public int Calls => Volatile.Read(ref calls);
    public void Release() => released.TrySetResult();
    public async ValueTask<int> RenderAsync(int value, CancellationToken ct)
    {
        Interlocked.Increment(ref calls);
        await released.Task.WaitAsync(ct);
        return 2 * value;
    }
}

sealed class DoubleHandler(ControlledRenderer renderer)
{
    public ValueTask<int> HandleAsync(int value, JobAttemptContext attempt, CancellationToken ct) =>
        attempt.WorkId != Guid.Empty && attempt.EffectId != Guid.Empty && attempt.Executable?.Job.Name == "double"
            ? renderer.RenderAsync(value, ct) : throw new InvalidOperationException("Missing deployed execution identity.");
}

sealed class Grant : IJobStartPolicy
{
    public ValueTask<JobStartAccess> AuthorizeAsync(RemoteJobPrincipal principal, JobKeyV1 job, JobStartOperation operation, CancellationToken ct) =>
        ValueTask.FromResult(principal.ActorId == "producer" ? JobStartAccess.Allowed : JobStartAccess.Forbidden);
}

sealed class OperatorAccess : IRemoteWorkflowVisitAccess, IRemoteWorkflowWorkStopAccess
{
    public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, bool submit, CancellationToken ct) =>
        ValueTask.FromResult(principal.ActorId == "operator" && principal.TenantId == intent.Run.Tenant);

    public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, Guid decisionId, string reason, CancellationToken ct) =>
        AllowsAsync(principal, intent, false, ct);
}

sealed class EmptyBindings : IActivatedContinuationBindings, IDurableResultReader
{
    public static readonly string Digest = new('a', 64);
    public string ArtifactDigest => Digest;
    public ImmutableArray<ActivationComponent> Bindings => [];
    public ImmutableArray<ActivationComponent> Readers => [];
    public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> args, WorkflowActivationContext context) => throw new InvalidOperationException();
    public bool Accepts(string schema, string readerDigest, JsonElement result) => schema == "number" && readerDigest == Digest && result.TryGetInt32(out _);
}

[JsonSerializable(typeof(int))]
partial class WorkerJson : JsonSerializerContext { }
