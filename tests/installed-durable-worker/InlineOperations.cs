using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Durable;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using R = Bifrost.Services.Routes;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Wolverine;

[Service("supplier-sync")]
public static partial class SupplierSync
{
    public static R.Pool Work { get; } = new("work");

    public static R.Job<int, int> Import { get; } = new("import", 1)
    {
        InputSchema = "number",
        ResultSchema = "number",
        Pool = Work,
        HandlerKey = "import.execute",
        OperationDependencies = ["supplier"],
        Batch = new() { KeySelector = "account.v1", MaxItems = 3, MaxAge = TimeSpan.FromSeconds(5), MaxBytes = 4096, MaxAttempts = 2 },
    };

    public static R.Job<int, int> Sync { get; } = new("sync", 1)
    {
        InputSchema = "number",
        ResultSchema = "number",
        Pool = Work,
        HandlerKey = "sync.execute",
        OperationDependencies = ["supplier"],
    };
}

// The provider returns a definitive transient rejection twice. A lost reply instead
// propagates out of the callback for reconciliation. Do not retry an uncertain send.
internal static class InlineOperations
{
    private const string Policy = "supplier-sync-v1";
    private static readonly OperationDependency Supplier = new("supplier");

    internal static async Task VerifyAsync(string database, CancellationToken token)
    {
        var compiled = SupplierSync.CompiledService;
        var job = SupplierSync.Jobs.SyncV1;
        var import = SupplierSync.Jobs.ImportV1;
        var contract = compiled.Worker.Jobs.Single(entry => entry.Key.Name == "sync");
        var bindings = new EmptyBindings();
        var executables = compiled.Worker.Jobs.Select(entry => new ActivatedJobExecutable(entry.Key, entry.Handler.Id,
            EmptyBindings.Digest, EmptyBindings.Digest, EmptyBindings.Digest, EmptyBindings.Digest)).ToImmutableArray();
        var activation = ActivationManifest.Create(compiled.Coordinator, compiled.Worker, bindings.ArtifactDigest,
            [], [], executables, JsonSerializer.SerializeToElement(new { }));
        var partition = "sync" + Guid.NewGuid().ToString("N");
        var quota = new DurableDependencyQuota { MaximumConcurrent = 2, StartsPerSecond = 2, Burst = 1 };
        var selector = DurableDependencyBinding.Create(compiled.Digest, job, WorkerJson.Default.Int32,
            new Dictionary<string, DurableDependencyQuota> { [partition + "-supplier"] = quota }, _ => partition + "-supplier");
        var route = new DurableJobRoute(compiled.Digest, contract.Key, partition, new() { Pool = 2, PerTenant = 2 });
        route = route with { HandlerReentryPolicy = Policy, OperationBindings = route.OperationBindings.Add(Supplier.Name, selector) };
        var bulkSelector = DurableDependencyBinding.Create(compiled.Digest, import, WorkerJson.Default.Int32,
            new Dictionary<string, DurableDependencyQuota> { [partition + "-supplier"] = quota }, _ => partition + "-supplier");
        var bulk = route with
        {
            Job = compiled.Worker.Jobs.Single(entry => entry.Key.Name == "import").Key,
            OperationBindings = route.OperationBindings.SetItem(Supplier.Name, bulkSelector),
            Batch = DurableBatchBinding.Create(import, new BatchBinding<int>
            {
                Input = WorkerJson.Default.Int32, KeySelector = "account.v1", Select = row => row < 100 ? "north" : "south",
                Pending = 64, PendingPerKey = 16,
            }),
        };
        var requests = new ConcurrentQueue<BatchRequest<int>>();
        var sends = new ConcurrentQueue<(Guid Effect, string Step)>();
        int entries = 0;

        async ValueTask<int> ExecuteAsync(IServiceProvider services, int input, JobAttemptContext attempt, CancellationToken ct)
        {
            Interlocked.Increment(ref entries);
            for (int retry = 0; retry < 3; retry++)
            {
                string step = $"send-{retry}";
                int status = await attempt.RunAsync(step, Supplier, WorkerJson.Default.Int32, cancel =>
                {
                    cancel.ThrowIfCancellationRequested();
                    sends.Enqueue((attempt.EffectId, step));
                    return ValueTask.FromResult(retry < 2 ? 429 : 200);
                }, "supplier.status.v1", ct);
                if (status == 200) return input;
            }

            throw new NonRetryableJobException("Request rejected three times.");
        }

        async ValueTask<ImmutableArray<BatchOutcome<int>>> ImportAsync(IServiceProvider services, BatchRequest<int> batch,
            JobAttemptContext attempt, CancellationToken ct)
        {
            int acceptedCount = await attempt.RunAsync("bulk", Supplier, WorkerJson.Default.Int32, cancel =>
            {
                cancel.ThrowIfCancellationRequested();
                requests.Enqueue(batch);
                return ValueTask.FromResult(batch.Members.Length);
            }, "supplier.count.v1", ct);
            if (acceptedCount != batch.Members.Length) throw new InvalidOperationException("Indeterminate member outcomes.");
            return [.. batch.Members.Select(member => new BatchOutcome<int>(member.Id, BatchDisposition.Succeeded, member.Input))];
        }

        using var host = Host.CreateDefaultBuilder().ConfigureLogging(log => log.ClearProviders()).UseWolverine(options =>
        {
            options.UseBifrostDurableWorkflow(database, new DurableWorkflowSchemas
            {
                Documents = partition + "doc", Messages = partition + "msg", Queues = partition + "queue",
            }, Check(RoleArtifacts.Requirements(compiled.Coordinator)), Check(RoleArtifacts.Requirements(compiled.Dispatcher)),
                Check(RoleArtifacts.Requirements(compiled.Worker)));
            options.Services.AddScoped(_ => new RemoteJobPrincipal { TenantId = "tenant", ActorId = "producer" });
            options.Services.AddSingleton<IJobStartPolicy, Grant>();
            options.Services.AddBifrost(compiled, WorkerJson.Default.Options)
                .UseDurableExecution(new(new WorkflowActivation(activation, compiled.Coordinator, bindings)),
                    new([compiled.Dispatcher], [route, bulk])).BindInput(job).BindInput(import);
            options.Services.AddSingleton<IDurableResultReader>(bindings);
            options.Services.AddBifrostDurableWorker(compiled.Worker, activation, executables, WorkerJson.Default.Options)
                .WithCapabilities(new HashSet<string> { OperationDependency.Capability, BatchPolicy.Capability })
                .AddBatchHandler(import, ImportAsync, Policy)
                .BindResumable(job, Policy, ExecuteAsync, ExecuteAsync);
            options.Services.AddBifrostInProcessWorker();
            options.Services.AddBifrostWorkflowEffects([]);
            options.Services.AddSingleton<IWorkerEffectPlan>(new ReplayPlan(activation.Identity));
            options.Services.AddBifrostJournalWorkerEffectReconciliation();
            options.Services.AddBifrostDurableWorkerLaunchHistory();
            options.Services.AddSingleton(new SupervisorLimits
            {
                Budget = partition, CpuSlots = 2, ProviderPermits = 2, SpendLimit = 10, LaunchSpend = 1, WaitSlots = 2,
                ExternalWait = TimeSpan.FromSeconds(30), HeartbeatLease = TimeSpan.FromSeconds(5), ExecutionTimeout = TimeSpan.FromSeconds(30),
            });
            options.UseBifrostWorkflowSupervisor(new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(50), MaxOwned = 2, ScanBatch = 8 });
        }).Build();
        await host.Services.MigrateBifrostWorkflowStorageAsync(token);
        await host.Services.MigrateBifrostWorkflowEffectsAsync(token);
        await host.StartAsync(token);
        await using var scope = host.Services.CreateAsyncScope();
        var client = scope.ServiceProvider.GetRequiredService<IJobClient>();
        var accepted = (JobStartResult<int>.Accepted)await client.StartJobAsync(job, 42, "sync-42", token);
        var ticket = job.Ticket(accepted.Receipt);
        while (await client.GetResultAsync(ticket, token) is not { } result)
            await Task.Delay(25, token);
        if (await client.GetResultAsync(ticket, token) is not { Outcome: OutcomeKindV1.Succeeded, Value: 42 } ||
            sends.Count != 3 || sends.Select(send => send.Effect).Distinct().Count() != 1 ||
            !sends.Select(send => send.Step).SequenceEqual(["send-0", "send-1", "send-2"]))
            throw new InvalidOperationException("Replay changed the effect or resent an acknowledged request.");
        await SubmissionPolicyProof.VerifyImportAsync(client, import, requests, token);
        await host.StopAsync(token);
        Console.WriteLine($"PASS supplier sync, {entries} handler entries, three acknowledged sends.");
    }

    private static HostActivationCheck Check(RoleRequirements requirements) =>
        new(requirements, new HostRegistration(HostExecutionMode.Durable, requirements.Bindings, requirements.SchemaIds,
            requirements.Header.RequiredCapabilities, requirements.Resources), requirements.Header.Role, requirements.Header.GraphDigest,
            HostConfigurationSource.CSharp("InlineOperations.cs", 1), requirements.Header.RoleSchemaVersion);

    private sealed class ReplayPlan(string activation) : IWorkerHandlerReentryPlan
    {
        public bool Supports(IsolatedWorkerRequest request) => request.ActivationId == activation &&
            request.HandlerReentryPolicy == Policy && request.Executable.Job.Name is "sync" or "import" && request.Executable.Job.Version == 1;

        public IReadOnlyCollection<WorkflowEffectIntent>? Describe(IsolatedWorkerRequest request) => Supports(request) ? [] : null;

        public DurableHandlerYield? ReadYield(IsolatedWorkerRequest request, JsonElement value) => null;

        public ValueTask<bool> CanResumeAsync(WorkflowTransactionContext context, SupervisedClaim claim,
            IsolatedWorkerRequest previous, WorkerResultArtifact artifact, CancellationToken ct) => ValueTask.FromResult(false);
    }
}
