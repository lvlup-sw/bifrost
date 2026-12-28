using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Durable;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using R = Bifrost.Services.Routes;
using Bifrost.Services.Compilation;
using Wolverine;

[Service("dependency-proof")]
public static partial class DependencyJobs
{
    [R.Binding("test.schedule")]
    public static int ScheduledInput(ScheduleOccurrence occurrence) => occurrence.Schedule == "scheduled-retry" ? 9100 : 9101;

    public static R.Pool Work { get; } = new("work");

    public static R.Job<int, int> Retained { get; } = new("retained", 1)
    {
        InputSchema = "number",
        ResultSchema = "number",
        Pool = Work,
        HandlerKey = "retained.execute",
        Dependency = "renderer",
    };

    public static R.Job<int, int> Claim { get; } = new("claim", 1)
    {
        InputSchema = "number",
        ResultSchema = "number",
        Pool = Work,
        HandlerKey = "claim.execute",
        Dependency = "lookup",
    };

    public static R.Job<int, int> Plain { get; } = new("plain", 1)
    {
        InputSchema = "number",
        ResultSchema = "number",
        Pool = Work,
        HandlerKey = "plain.execute",
        StandaloneRetry = new(3, TimeSpan.Zero),
    };

    public static R.Job<int, int> Shared { get; } = new("shared", 1)
    {
        InputSchema = "number",
        ResultSchema = "number",
        Pool = Work,
        HandlerKey = "shared.execute",
        Dependency = "renderer",
    };

    public static R.Job<int, int> Burst { get; } = new("burst", 1)
    {
        InputSchema = "number",
        ResultSchema = "number",
        Pool = Work,
        HandlerKey = "burst.execute",
        Dependency = "meter",
    };

    public static R.Schedule<int> ScheduledRetry { get; } = new("scheduled-retry", 1)
    {
        Target = Plain,
        Cadence = CadenceDefinition.Every(TimeSpan.FromHours(24)),
        Input = ScheduledInput,
    };

    public static R.Schedule<int> ScheduledOld { get; } = new("scheduled-old", 1)
    {
        Target = Plain,
        Cadence = CadenceDefinition.Every(TimeSpan.FromHours(24)),
        Input = ScheduledInput,
    };

    public static R.Schedule<int> ScheduledReject { get; } = new("scheduled-reject", 1)
    {
        Target = Plain,
        Cadence = CadenceDefinition.Every(TimeSpan.FromHours(24)),
        Input = ScheduledInput,
    };
}

internal static class NamedDependencies
{
    // Hold the same named-resource lock used by an administrative transaction. The poller must
    // yield the busy route before it prevents the unrelated route from obtaining global capacity.
    internal static async Task VerifyAsync(string database, CancellationToken ct)
    {
        await InlineOperations.VerifyAsync(database, ct);
        var compiled = DependencyJobs.CompiledService;
        var retained = DependencyJobs.Jobs.RetainedV1;
        var claimOnly = DependencyJobs.Jobs.ClaimV1;
        var burst = DependencyJobs.Jobs.BurstV1;
        var plain = DependencyJobs.Jobs.PlainV1;
        var shared = DependencyJobs.Jobs.SharedV1;
        var bindings = new EmptyBindings();
        var executables = compiled.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id,
            EmptyBindings.Digest, EmptyBindings.Digest, EmptyBindings.Digest, EmptyBindings.Digest)).ToArray();
        var activation = ActivationManifest.Create(compiled.Coordinator, compiled.Worker, bindings.ArtifactDigest,
            [], [], executables, JsonSerializer.SerializeToElement(new { }));
        var seen = new ConcurrentDictionary<int, long>();
        var handlerEnvelopes = new ConcurrentDictionary<int, DurableSubmittedWork>();
        var heldByInput = new Dictionary<int, TaskCompletionSource>
        {
            [7000] = new(TaskCreationOptions.RunContinuationsAsynchronously),
            [7001] = new(TaskCreationOptions.RunContinuationsAsynchronously),
            [7002] = new(TaskCreationOptions.RunContinuationsAsynchronously),
            [6000] = new(TaskCreationOptions.RunContinuationsAsynchronously),
            [5000] = new(TaskCreationOptions.RunContinuationsAsynchronously),
            [5001] = new(TaskCreationOptions.RunContinuationsAsynchronously),
        };
        var sharedResume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var resume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async ValueTask<int> Execute(IServiceProvider services, int input, JobAttemptContext attempt, CancellationToken token)
        {
            if (attempt.SubmittedWork is { } original) handlerEnvelopes[input] = original;
            if (!seen.TryAdd(input, Stopwatch.GetTimestamp()) || attempt.WorkId == Guid.Empty)
            {
                throw new InvalidOperationException("The worker started a duplicate or unidentified job.");
            }

            if (input is >= 5000 and <= 5002 && attempt.DurableProgress is not { Attempt: >= 1, WaitCount: 0, FailureCount: 0, ExternalDeadline: not null })
                throw new InvalidOperationException("Typed handler lacked its pinned durable counters and original external horizon.");
            if (input == 5002 && attempt.DurableProgress!.ExternalDeadline < DateTimeOffset.UtcNow.AddSeconds(50))
                throw new InvalidOperationException("The handler substituted its execution cutoff for the longer external horizon.");

            if (input is 1 or 3)
            {
                await resume.Task.WaitAsync(token);
            }

            if (heldByInput.TryGetValue(input, out var completion)) await completion.Task.WaitAsync(token);
            if (input == 1000) await sharedResume.Task.WaitAsync(token);
            return input;
        }

        var isolated = Host.CreateApplicationBuilder();
        isolated.Logging.ClearProviders();
        isolated.Services.AddBifrostDurableWorker(compiled.Worker, activation, executables, WorkerJson.Default.Options)
            .Bind(retained, Execute).Bind(claimOnly, Execute).Bind(burst, Execute).Bind(plain, Execute).Bind(shared, Execute);
        using var worker = isolated.Build();
        await worker.StartAsync(ct);
        var provider = new TestProvider(worker.Services.GetRequiredService<DurableWorkerHandlers>(), TimeSpan.FromMilliseconds(450));
        var requirements = RoleArtifacts.Requirements(compiled.Dispatcher);
        var role = new HostActivationCheck(requirements, new HostRegistration(HostExecutionMode.Durable, requirements.Bindings,
            requirements.SchemaIds, requirements.Header.RequiredCapabilities, requirements.Resources), ServiceRole.Dispatcher,
            compiled.Digest, HostConfigurationSource.CSharp("NamedDependencies.cs", 1));
        var partition = "q" + Guid.NewGuid().ToString("N");
        var routes = compiled.Dispatcher.Jobs.Select(job => new DurableJobRoute(compiled.Digest, job.Key, partition, new() { Pool = 16, PerTenant = 16 })
        {
            DependencyQuota = job.Dependency is null ? null : job.Dependency == "meter" ? new() { MaximumConcurrent = 4, Burst = 2, StartsPerSecond = 0.25m } : new() { MaximumConcurrent = 1, Burst = 32, StartsPerSecond = 32 },
            ReleaseDependencyWhileParked = job.Dependency == "lookup",
        }).ToArray();
        var restricted = Environment.GetEnvironmentVariable("BIFROST_DEPENDENCY_TEST_DML_CONN");
        var tenant = new AsyncLocal<string?>();
        IHost Dispatcher(DurableJobRoute[] configured, string? connection = null, bool? scalingPoller = null, DurableExternalWorkBinding? external = null, DurableDependencyBinding? resource = null, IWorkerEffectPlan? effects = null, DurableSubmissionBinding? submission = null, ScheduledVisitProof.HostOptions? schedule = null)
        {
            var host = Host.CreateDefaultBuilder().ConfigureLogging(log => log.ClearProviders()).UseWolverine(options =>
            {
                options.UseBifrostDurableWorkflow(connection ?? restricted ?? database, new DurableWorkflowSchemas { Documents = partition + "doc", Messages = partition + "msg", Queues = partition + "queue" }, role);
                options.Services.AddScoped(_ => new RemoteJobPrincipal { TenantId = tenant.Value ?? "tenant", ActorId = "producer" });
                options.Services.AddSingleton<IJobStartPolicy, Grant>();
                options.Services.AddBifrost(compiled, WorkerJson.Default.Options)
                    .UseDurableExecution(new(new WorkflowActivation(activation, compiled.Coordinator, bindings)),
                        new([compiled.Dispatcher], configured, [], external is null ? [] : [external], resource is null ? [] : [resource], submission is null ? [] : [submission]))
                    .BindInput(retained).BindInput(claimOnly).BindInput(burst).BindInput(plain).BindInput(shared);
                if (schedule is not null)
                {
                    options.Services.AddSingleton<ITransactionObserver>(schedule.Fault);
                    options.Services.AddBifrostPostgresSchedules();
                    options.Services.AddBifrostPostgresScheduleDelivery([schedule.Bindings], delivery =>
                    {
                        delivery.Service = compiled.Dispatcher.Header.ServiceKey;
                        delivery.PollInterval = schedule.Deliver ? TimeSpan.FromMilliseconds(100) : TimeSpan.FromHours(1);
                        delivery.RetryDelay = TimeSpan.FromMilliseconds(80);
                    });
                }
                if (effects is not null) options.Services.AddSingleton(effects);
                options.Services.AddSingleton<IDurableResultReader>(bindings);
                options.Services.AddSingleton(new SupervisorLimits { Budget = partition, CpuSlots = 8, ProviderPermits = 8, SpendLimit = 32, LaunchSpend = 1, WaitSlots = 8, ExternalWait = TimeSpan.FromSeconds(30), HeartbeatLease = TimeSpan.FromSeconds(schedule is not null ? 5 : scalingPoller == false ? 30 : 1), ExecutionTimeout = TimeSpan.FromSeconds(30), IncludeHandlerProgress = true });
                options.Services.AddSingleton<IIsolatedWorkerLauncher>(provider);
                options.Services.AddSingleton<IWorkerArtifactVerifier>(provider);
                options.Services.AddSingleton<IWorkerEffectReconciler>(provider);
                if (scalingPoller.HasValue)
                {
                    options.Services.AddDurableWorkerScaling(partition, 1, new WorkerScalingPolicy { MinWorkers = 0, MaxWorkers = 8, ResourceCapacity = 4, Step = 8, ScaleUpAfter = TimeSpan.Zero, IdleAfter = TimeSpan.Zero, Cooldown = TimeSpan.Zero });
                }
                if (scalingPoller == false) options.UseBifrostWorkflowSupervisor();
                else options.UseBifrostWorkflowSupervisor(new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(50), MaxOwned = 8, ScanBatch = 16 });
            }).Build();
            provider.Verify = async (claim, launch, token) =>
            {
                await using var scope = host.Services.CreateAsyncScope();
                if (effects is HandlerReentry plan) await plan.RevokeAtAcceptanceAsync(claim, launch, token);
                return await scope.ServiceProvider.GetRequiredService<AttemptSupervisor>().VerifyLaunchAuthorityAsync(claim, launch, token);
            };
            return host;
        }

        async Task StartedAsync(int value)
        {
            while (!seen.ContainsKey(value))
            {
                await Task.Delay(40, ct);
            }
        }

        var submitted = new List<(JobHandle<int, int> Job, Guid Work, int Input)>();
        async Task SubmitAsync(IJobClient client, JobHandle<int, int> job, int value)
        {
            var result = (JobStartResult<int>.Accepted)await client.StartJobAsync(job, value, "input-" + value, ct);
            submitted.Add((job, Guid.Parse(result.Receipt.WorkId), value));
        }

        using (var owner = Dispatcher(routes, database))
        {
            await owner.Services.MigrateBifrostWorkflowStorageAsync(ct);
        }

        if (restricted is not null)
        {
            await VerifyOwnerUpgradeAsync(database, restricted, partition, connection => Dispatcher(routes, connection), ct);
        }

        var interruptedWake = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Guid interruptedLaunch = Guid.Empty;
        using (var original = Dispatcher(routes))
        {
            await original.StartAsync(ct);
            await using var scope = original.Services.CreateAsyncScope();
            var client = scope.ServiceProvider.GetRequiredService<IJobClient>();
            await SubmitAsync(client, retained, 1);
            await StartedAsync(1);
            await SubmitAsync(client, retained, 2);
            await SubmitAsync(client, claimOnly, 3);
            await StartedAsync(3);
            await SubmitAsync(client, claimOnly, 4);
            await StartedAsync(4);
            if (seen.ContainsKey(2))
            {
                throw new InvalidOperationException("Parked retained dependency admitted its contender.");
            }

            await SubmitAsync(client, burst, 5);
            await SubmitAsync(client, burst, 6);
            await StartedAsync(5);
            await StartedAsync(6);
            provider.BeforeLookup = async (request, pollToken) =>
            {
                if (request.Input.GetInt32() == 3)
                {
                    interruptedLaunch = request.LaunchId;
                    interruptedWake.TrySetResult();
                    await Task.Delay(Timeout.InfiniteTimeSpan, pollToken);
                }
            };
            await interruptedWake.Task.WaitAsync(ct);
            await original.StopAsync(ct);
        }

        provider.BeforeLookup = null;
        await using var inspectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(database, ct);
        var inspection = inspectionScope.Connection;
        await using var interrupted = new NpgsqlCommand("""
            SELECT payload->>'DependencyWakeLease', dependency_wake_until
            FROM bifrost_allocation.supervisor_launch
            WHERE service_schema = $1 AND launch_id = $2 AND dependency_held
            """, inspection);
        PgParamBuilder.For(interrupted.Parameters)
            .Text(partition + "doc")
            .Uuid(interruptedLaunch);
        string previousLease;
        await using (var reader = await interrupted.ExecuteReaderAsync(ct))
        {
            if (!await reader.ReadAsync(ct) || PgRowReader.Over(reader).IsNull(0) || PgRowReader.Over(reader).IsNull(1))
            {
                throw new InvalidOperationException("Shutdown did not interrupt a committed claim-only wake.");
            }
            previousLease = reader.GetString(0);
        }
        var conflicting = routes.Select(route => route.Job.Name == "burst"
            ? route with { DependencyQuota = new() { MaximumConcurrent = 4, Burst = 3, StartsPerSecond = 0.25m } } : route).ToArray();
        using (var mismatched = Dispatcher(conflicting))
        {
            try
            {
                await mismatched.StartAsync(ct);
                throw new InvalidOperationException("Conflicting persisted refill policy was accepted.");
            }
            catch (InvalidOperationException error) when (error.Message.Contains("different pinned limits", StringComparison.Ordinal))
            {
            }
        }

        using (var administrator = Dispatcher(conflicting, database))
        {
            await administrator.Services.ChangeBifrostDependencyQuotaAsync("meter", new() { MaximumConcurrent = 4, Burst = 2, StartsPerSecond = 0.25m }, new() { MaximumConcurrent = 4, Burst = 3, StartsPerSecond = 0.25m }, ct);
            await administrator.Services.ChangeBifrostDependencyQuotaAsync("meter", new() { MaximumConcurrent = 4, Burst = 2, StartsPerSecond = 0.25m }, new() { MaximumConcurrent = 4, Burst = 3, StartsPerSecond = 0.25m }, ct);
        }

        using var replacement = Dispatcher(conflicting);
        await replacement.StartAsync(ct);
        await using var next = replacement.Services.CreateAsyncScope();
        var recovered = next.ServiceProvider.GetRequiredService<IJobClient>();
        await SubmitAsync(recovered, burst, 7);
        await StartedAsync(7);
        if (Stopwatch.GetElapsedTime(Math.Min(seen[5], seen[6]), seen[7]) < TimeSpan.FromSeconds(3.6) || seen.ContainsKey(2))
        {
            throw new InvalidOperationException("Restart replenished the dependency burst or released a retained permit.");
        }

        await using var takeover = new NpgsqlCommand(
            "SELECT payload->>'DependencyWakeLease' FROM bifrost_allocation.supervisor_launch WHERE service_schema = $1 AND launch_id = $2",
            inspection);
        PgParamBuilder.For(takeover.Parameters)
            .Text(partition + "doc")
            .Uuid(interruptedLaunch);
        while (await takeover.ExecuteScalarAsync(ct) as string == previousLease)
        {
            await Task.Delay(40, ct);
        }
        resume.TrySetResult();
        await StartedAsync(2);
        await using (var locked = await inspection.BeginTransactionAsync(ct))
        {
            await using var gate = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended('renderer', 76332))", inspection, locked);
            await gate.ExecuteNonQueryAsync(ct);
            await SubmitAsync(recovered, retained, 8);
            await using var claimed = new NpgsqlCommand("SELECT EXISTS(SELECT 1 FROM bifrost_allocation.intent WHERE work_id=$1 AND lease_id IS NOT NULL)", inspection, locked);
            PgParamBuilder.For(claimed.Parameters).Uuid(submitted[^1].Work);
            while (await claimed.ExecuteScalarAsync(ct) is not true) await Task.Delay(30, ct);
            await SubmitAsync(recovered, claimOnly, 9);
            await StartedAsync(9);
            if (seen.ContainsKey(8)) throw new InvalidOperationException("Busy named resource launched before its lock was available.");
            await locked.RollbackAsync(ct);
        }
        foreach (var (job, id, input) in submitted)
        {
            while ((await recovered.GetStatusAsync(job.Ticket(id), ct))?.State != JobStateV1.Succeeded)
            {
                await Task.Delay(40, ct);
            }

            if ((await recovered.GetResultAsync(job.Ticket(id), ct))?.Value != input)
            {
                throw new InvalidOperationException("A named dependency job lost its result.");
            }
        }
        await using var debit = new NpgsqlCommand("""
            SELECT b.refilled_at = (l.payload->>'ReservedAt')::timestamptz
            FROM bifrost_allocation.dependency_bucket AS b
            JOIN bifrost_allocation.supervisor_launch AS l
              ON l.service_schema = b.service_schema AND l.work_id = $2
            WHERE b.service_schema = $1 AND b.dependency_key = 'renderer'
            """, inspection);
        PgParamBuilder.For(debit.Parameters)
            .Text(partition + "doc")
            .Uuid(submitted.Single(row => row.Input == 8).Work);
        if (await debit.ExecuteScalarAsync(ct) is not true)
        {
            throw new InvalidOperationException("Dependency debit and launch reservation used different database timestamps.");
        }
        await replacement.StopAsync(ct);
        Console.WriteLine("PASS named dependency independence under lock contention, claim-only parking and abandoned wake takeover, retained permit, burst and database-time refill across quota change and host restart.");

        partition = "s" + Guid.NewGuid().ToString("N");
        var scalingRoutes = routes.Select(route => route with { Pool = partition, DependencyQuota = route.DependencyQuota is null ? null : new() { MaximumConcurrent = 2, Burst = 2, StartsPerSecond = 16 } }).ToArray();
        using (var seed = Dispatcher(scalingRoutes, database, scalingPoller: false))
        {
            await seed.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await seed.StartAsync(ct);
            int index = 100;
            async Task SubmitForTenantAsync(string who, JobHandle<int, int> job)
            {
                tenant.Value = who;
                await using var scope = seed.Services.CreateAsyncScope();
                await SubmitAsync(scope.ServiceProvider.GetRequiredService<IJobClient>(), job, ++index);
            }

            var demand = seed.Services.GetRequiredService<IWorkerDemandSource>();
            foreach (var who in new[] { "alice", "bob", "cara", "dave" }) await SubmitForTenantAsync(who, retained);
            await SubmitForTenantAsync("alice", claimOnly);
            await SubmitForTenantAsync("alice", claimOnly);
            if (await demand.GetDemandAsync(partition, 1, ct) != new WorkerDemand(0, 3, 3))
            {
                throw new InvalidOperationException("Overlapping tenant and resource capacities double-counted a permit.");
            }
            await SubmitForTenantAsync("bob", claimOnly);
            if (await demand.GetDemandAsync(partition, 1, ct) != new WorkerDemand(0, 4, 3) ||
                await seed.Services.GetRequiredKeyedService<IWorkerTarget>(partition).GetTargetAsync(partition, ct) != 4)
            {
                throw new InvalidOperationException("Maximum-flow demand failed to assign the flexible tenant to a second resource.");
            }
            await seed.StopAsync(ct);
        }

        using (var scaled = Dispatcher(scalingRoutes, database, scalingPoller: true))
        {
            await scaled.StartAsync(ct);
            for (int input = 101; input <= 107; input++) await StartedAsync(input);
            var demand = scaled.Services.GetRequiredService<IWorkerDemandSource>();
            while (await demand.GetDemandAsync(partition, 1, ct) != new WorkerDemand(0, 0, 0)) await Task.Delay(40, ct);
            if (await scaled.Services.GetRequiredKeyedService<IWorkerTarget>(partition).GetTargetAsync(partition, ct) != 0)
                throw new InvalidOperationException("The drained pool failed to scale to zero.");
            await scaled.StopAsync(ct);
        }
        partition = "t" + Guid.NewGuid().ToString("N");
        var crossPoolRoutes = routes.Select(route => route with {
            Pool = route.Job.Name == "shared" ? partition + "x" : partition, Limits = new() { Pool = 256, PerTenant = 128 },
            DependencyQuota = route.DependencyQuota is null ? null : route.Job.Name == "claim" ? new() { MaximumConcurrent = 10, Burst = 1, StartsPerSecond = 0.001m } : new() { MaximumConcurrent = 2, Burst = 10, StartsPerSecond = 0.001m },
        }).ToArray();
        using (var holder = Dispatcher(crossPoolRoutes, database))
        {
            await holder.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await holder.StartAsync(ct);
            await using var client = holder.Services.CreateAsyncScope();
            await SubmitAsync(client.ServiceProvider.GetRequiredService<IJobClient>(), shared, 1000);
            await StartedAsync(1000);
            await holder.StopAsync(ct);
        }
        using (var waiting = Dispatcher(crossPoolRoutes, database, scalingPoller: false))
        {
            await waiting.StartAsync(ct);
            var demand = waiting.Services.GetRequiredService<IWorkerDemandSource>();
            int input = 2000;
            async Task QueueAsync(string who, JobHandle<int, int> job)
            {
                tenant.Value = who;
                await using var scope = waiting.Services.CreateAsyncScope();
                await SubmitAsync(scope.ServiceProvider.GetRequiredService<IJobClient>(), job, ++input);
            }
            for (int i = 0; i < 100; i++) await QueueAsync("tenant-" + i, retained);
            if (await demand.GetDemandAsync(partition, 1, ct) != new WorkerDemand(0, 1, 99))
                throw new InvalidOperationException("The retained reservation in another pool was absent from demand.");
            await QueueAsync("tenant-0", claimOnly);
            await QueueAsync("tenant-1", claimOnly);
            await QueueAsync("tenant-1", plain);
            if (await demand.GetDemandAsync(partition, 1, ct) != new WorkerDemand(0, 3, 100))
                throw new InvalidOperationException("The alternate resource burst or unkeyed tenant slot was counted twice.");
            await waiting.StopAsync(ct);
        }
        sharedResume.TrySetResult();
        partition = "v" + Guid.NewGuid().ToString("N");
        var backlogRoutes = routes.Select(route => route with { Pool = partition, Limits = new() { Pool = 2000, PerTenant = 1500 } }).ToArray();
        using (var backlog = Dispatcher(backlogRoutes, database, scalingPoller: false))
        {
            await backlog.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await backlog.StartAsync(ct);
            await DurableScalingBacklog.VerifyAsync(backlog.Services, database, partition, plain, who => tenant.Value = who, ct);
            await backlog.StopAsync(ct);
        }
        partition = "f" + Guid.NewGuid().ToString("N");
        var visits = routes.Select(route => route with { Pool = partition }).ToArray();
        await PerVisitExternalPolicy.VerifyAsync(database, partition, compiled.Digest, retained,
            (selector, run) => Dispatcher(visits, database, run ? null : false, selector), StartedAsync,
            seen.ContainsKey, value => heldByInput[value].TrySetResult(), ct);
        partition = "s" + Guid.NewGuid().ToString("N");
        await SubmissionPolicyProof.VerifyAsync(database, partition, compiled.Digest, plain,
            binding => Dispatcher(routes.Select(route => route with { Pool = partition }).ToArray(), database, false, submission: binding),
            handlerEnvelopes, seen.ContainsKey, ct);
        partition = "z" + Guid.NewGuid().ToString("N");
        var scheduledRoutes = routes.Select(route => route with { Pool = partition, Limits = new() { Pool = 1, PerTenant = 1 } }).ToArray();
        await ScheduledVisitProof.VerifyAsync(database, partition, compiled, plain, scheduledRoutes,
            options => Dispatcher(scheduledRoutes, database, options.Deliver ? null : false, schedule: options),
            handlerEnvelopes, ct);
        partition = "k" + Guid.NewGuid().ToString("N");
        var dynamicRoutes = visits.Select(route => route with { Pool = partition,
            DependencyQuota = route.Job == new VersionedKey("retained", 1) ? null : route.DependencyQuota }).ToArray();
        await PerItemResourceProof.VerifyAsync(database, partition, compiled.Digest, retained,
            (binding, run) => Dispatcher(dynamicRoutes, database, run ? null : false, resource: binding),
            StartedAsync, seen.ContainsKey, () => heldByInput[6000].TrySetResult(), ct);
        partition = "n" + Guid.NewGuid().ToString("N");
        provider = new TestProvider(worker.Services.GetRequiredService<DurableWorkerHandlers>());
        await KeyedRenewal.VerifyAsync(database, retained, plain,
            enabled => Dispatcher(routes.Select(route => route with { Pool = partition,
                SerializeRenewalWithDependency = enabled && route.Job.Name == "retained" }).ToArray(), database, scalingPoller: false),
            StartedAsync, input => heldByInput[input].TrySetResult(), ct);
        partition = "y" + Guid.NewGuid().ToString("N");
        var reentries = routes.Select(route => route with { Pool = partition,
            DependencyQuota = route.Job.Name is "retained" or "shared" ? new() { MaximumConcurrent = 3, Burst = 32, StartsPerSecond = 32 } : route.DependencyQuota,
            HandlerReentryPolicy = route.Job.Name == "retained" ? HandlerReentry.Policy : null }).ToArray();
        var horizon = DurableExternalWorkBinding.Create(compiled.Digest, retained, WorkerJson.Default.Int32,
            _ => new Bifrost.Core.DispatchExternalWorkOptions(TimeSpan.FromMinutes(2), true));
        await HandlerReentry.VerifyAsync(database, retained, activation.Identity, (plan, first, resumeHandler) =>
        {
            var isolatedHost = Host.CreateApplicationBuilder();
            isolatedHost.Logging.ClearProviders();
            isolatedHost.Services.AddBifrostDurableWorker(compiled.Worker, activation, executables, WorkerJson.Default.Options)
                .BindResumable(retained, HandlerReentry.Policy, first, resumeHandler)
                .Bind(claimOnly, Execute).Bind(burst, Execute).Bind(plain, Execute).Bind(shared, Execute);
            var workerHost = isolatedHost.Build();
            provider = new TestProvider(workerHost.Services.GetRequiredService<DurableWorkerHandlers>());
            return (workerHost, Dispatcher(reentries, database, false, horizon, effects: plan));
        }, ct);
        await worker.StopAsync(ct);
        Console.WriteLine("PASS durable worker demand (0,3,3) and (0,4,3), overlapping quotas, cross-pool (0,1,99) and (0,3,100), capped target, supervised pool drain and scale to zero.");
    }

    // The last allocator migration before the quota, batch and visit tables. Later migrations add columns to older
    // tables, and the migrator compares column positions. So no statement takes a current store back to this one.
    private const string PreQuotaStore = "20261204000044_BatchedStandalonePermitFenceAndCompactWal";

    // The proof installs the pre-quota store in its own database, so the stores of the other proofs keep their rows.
    // The shared database gets only the grants of the restricted identity that the later hosts use.
    // A renamed table is absent for the host, and the second rename gives back the exact store.
    private static async Task VerifyOwnerUpgradeAsync(string database, string restricted, string partition,
        Func<string, IHost> createHost, CancellationToken ct)
    {
        var role = new NpgsqlConnectionStringBuilder(restricted).Username!;
        if (!System.Text.RegularExpressions.Regex.IsMatch(role, "^bifrost_schema_dml_[0-9_]+$"))
        {
            throw new InvalidOperationException("Use the disposable schema test's restricted identity.");
        }

        var schemas = new[] { partition + "doc", partition + "msg", partition + "queue", "bifrost_allocation" };
        async Task GrantAsync(NpgsqlConnection admin)
        {
            foreach (var schema in schemas)
            {
                await using var grant = new NpgsqlCommand($"""
                    GRANT USAGE ON SCHEMA {schema} TO {role};
                    GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {schema} TO {role};
                    GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA {schema} TO {role};
                    """, admin);
                await grant.ExecuteNonQueryAsync(ct);
            }
            await using var history = new NpgsqlCommand($"GRANT USAGE ON SCHEMA bifrost_allocator_history TO {role}; GRANT SELECT ON ALL TABLES IN SCHEMA bifrost_allocator_history TO {role}; REVOKE INSERT, UPDATE, DELETE ON bifrost_allocation.migration FROM {role}", admin);
            await history.ExecuteNonQueryAsync(ct);
        }

        await using var sharedScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(database, ct);
        var shared = sharedScope.Connection;
        var scratch = "u" + Guid.NewGuid().ToString("N");
        await using (var create = new NpgsqlCommand($"CREATE DATABASE {scratch}", shared))
        {
            await create.ExecuteNonQueryAsync(ct);
        }

        var ownerConnection = new NpgsqlConnectionStringBuilder(database) { Database = scratch }.ConnectionString;
        var runtimeConnection = new NpgsqlConnectionStringBuilder(restricted) { Database = scratch }.ConnectionString;
        var tables = new[] { "dependency_bucket", "dependency_transition" };
        await using (var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(ownerConnection, ct))
        {
            var admin = adminScope.Connection;
            await using (var install = await admin.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, ct))
            {
                await Bifrost.Schema.SchemaMigrator.ApplyAsync("allocator", PreQuotaStore, install, ct);
                await FencedCommit.CommitOnceAsync(install, ct);
            }

            foreach (var table in tables)
            {
                await using var absent = new NpgsqlCommand($"SELECT to_regclass('bifrost_allocation.{table}') IS NULL", admin);
                if (await absent.ExecuteScalarAsync(ct) is not true)
                {
                    throw new InvalidOperationException("The pre-quota store already has a quota table.");
                }
            }

            using (var owner = createHost(ownerConnection))
            {
                await owner.Services.MigrateBifrostWorkflowStorageAsync(ct);
            }

            await GrantAsync(admin);
            await using (var runtimeScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(runtimeConnection, ct))
            {
                var runtime = runtimeScope.Connection;
                foreach (var table in tables)
                {
                    await using var check = new NpgsqlCommand($"SELECT has_table_privilege(current_user, 'bifrost_allocation.{table}', 'INSERT') AND NOT has_schema_privilege(current_user, '{partition}doc', 'CREATE')", runtime);
                    if (await check.ExecuteScalarAsync(ct) is not true)
                    {
                        throw new InvalidOperationException("Named-resource host lacks its expected DML-only grants.");
                    }
                }
            }

            foreach (var table in tables)
            {
                await using (var remove = new NpgsqlCommand($"ALTER TABLE bifrost_allocation.{table} RENAME TO {table}_absent", admin))
                {
                    await remove.ExecuteNonQueryAsync(ct);
                }

                using (var old = createHost(runtimeConnection))
                {
                    try
                    {
                        await old.StartAsync(ct);
                        throw new InvalidOperationException("Named-resource listeners started without the quota table.");
                    }
                    catch (Exception error) when (StoreRefused(error))
                    {
                    }
                }

                await using var restore = new NpgsqlCommand($"ALTER TABLE bifrost_allocation.{table}_absent RENAME TO {table}", admin);
                await restore.ExecuteNonQueryAsync(ct);
            }

            using var current = createHost(runtimeConnection);
            await current.StartAsync(ct);
            await current.StopAsync(ct);
        }

        await using (var remove = new NpgsqlCommand($"DROP DATABASE {scratch} WITH (FORCE)", shared))
        {
            await remove.ExecuteNonQueryAsync(ct);
        }

        await GrantAsync(shared);
        Console.WriteLine("PASS migration owner upgraded the pre-quota store, runtime has DML-only grants, and missing quota and transition tables each prevented host startup.");
    }

    // The schema preflight of the host reads the store shape before a listener reads the missing table.
    private static bool StoreRefused(Exception error) =>
        error is PostgresException { SqlState: PostgresErrorCodes.UndefinedTable } ||
        error is InvalidOperationException { Message: var message } &&
            message.StartsWith("Unrecognized allocator schema shape", StringComparison.Ordinal) ||
        (error.InnerException is { } inner && StoreRefused(inner));
}
