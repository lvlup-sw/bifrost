using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Diagnostics;
using System.Text;
using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private const string ImportProcess = "BIFROST_TEST_IMPORT_PROCESS";

    // The flush tries the partition lock without waiting. Start workers after the flush so that BeginBatchAsync
    // cannot contend with recovery for that same partition before all three groups have reached admission.
    [Test]
    public async Task WorkloadRecoveryCombinesBatchesMeteringFloorsAndChildRefill()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromMinutes(2)));
        var ct = timeout.Token;
        var child = Environment.GetEnvironmentVariable(ImportProcess);
        var prefix = child ?? "workload" + Guid.NewGuid().ToString("N");
        var service = Service.Create("workload");
        var integer = new Schema<int>(Schema);
        var job = service.Job("execute", 1, integer, integer).In(service.Pool("logical")).Handler("durable.execute").MeterOperations("supplier");
        job.Batch = new() { KeySelector = "account.v1", MaxItems = 2, MaxAge = TimeSpan.FromMinutes(1), MaxBytes = 64, MaxAttempts = 2 };
        var compiled = ServiceCompiler.Compile(service.Build()).Service!;
        var handle = new JobHandle<int, int>(new("workload", "execute", 1), Schema, Schema);
        var binding = DurableBatchBinding.Create(handle, new BatchBinding<int>
        {
            KeySelector = "account.v1", Select = _ => "shared", Input = FixtureFairnessJson.Default.Int32, Pending = 32, PendingPerKey = 16,
        });
        var quota = new DurableDependencyQuota { MaximumConcurrent = 2, Burst = 8, StartsPerSecond = 10 };
        var capacity = new TenantCapacityPolicy(1, CapacityMode.Elastic, 1, [new("hot", 1, 2), new("returning", 1, 2)]);
        var sends = new ConcurrentQueue<(string Tenant, BatchRequest<int> Batch, TimeSpan At)>();
        var pair = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ownerSent = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var third = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var watch = Stopwatch.StartNew();
        var hot = new RemoteJobPrincipal { TenantId = "hot", ActorId = "producer" };
        var returning = new RemoteJobPrincipal { TenantId = "returning", ActorId = "producer" };
        JobStartV1 Request(int value) => new(1, handle.Key, $"{prefix}-{value}", Schema, Json(value));
        if (child is null) await CrashImportDispatcherAsync(prefix, ct);
        await using var host = await Fixture.StartAsync(service: compiled, providerSchema: prefix, productionFastPath: child is null,
            effects: true, effectPlan: new EffectFreeReentryPlan(),
            transactionObserver: child is null ? null : new CrashImportDispatcher(prefix),
            supervisedLimits: NewSupervisorLimits() with { CpuSlots = 2, SpendLimit = 32 },
            allocationLimits: new() { Pool = 2, PerTenant = 2, Capacity = capacity },
            polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(50), MaxOwned = 2, ScanBatch = 8 },
            configureRoute: route => MeteredRoute(compiled, route, quota) with { Batch = binding },
            configureProducer: services =>
            {
                services.AddSingleton<IJobStartPolicy>(new ProducerPolicy());
                services.AddSingleton(RemoteJobInput.Create(handle.Key, Schema, FixtureFairnessJson.Default.Int32));
                services.AddDurableJobStarts(compiled.JobsFor(ServiceRole.Worker));
            },
            configureHost: options =>
            {
                var timer = options.Services.Single(entry => entry.ServiceType == typeof(IHostedService) &&
                    entry.ImplementationType == typeof(DurableBatchDispatcher));
                options.Services.Remove(timer);
                var supervisor = options.Services.Single(entry => entry.ServiceType == typeof(IHostedService) &&
                    entry.ImplementationType == typeof(SupervisorPollingService));
                options.Services.Remove(supervisor);
                options.Services.AddSingleton<SupervisorPollingService>();
            },
            remoteOperations: (workers, registered, _) => workers.WithCapabilities(new HashSet<string>
                { OperationDependency.Capability, BatchPolicy.Capability }).AddBatchHandler(registered, RunBatchAsync, EffectFreeReentryPlan.Policy));
        await using var scope = host.OpenEffectScope();
        var store = scope.ServiceProvider.GetRequiredService<DurableStandaloneJobStore>();
        List<(RemoteJobPrincipal Owner, Guid Id, int Value)> tickets = [];
        for (int i = 1; i <= 6; ++i)
        {
            var ticket = (JobStartResult.Accepted)await store.StartAsync(hot, Request(i), ct);
            await Assert.That(ticket.Replayed).IsEqualTo(child is null);
            tickets.Add((hot, Guid.Parse(ticket.Receipt.WorkId), i));
        }

        var polling = host.Services.GetRequiredService<SupervisorPollingService>();
        try
        {
            await Assert.That(await store.FlushBatchesAsync(8, ct)).IsEqualTo(3);
            await polling.StartAsync(ct);
            await pair.Task.WaitAsync(ct);
            var restored = watch.Elapsed;
            await using var source = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable(ConnectionVariable)!);
            await using var connection = await source.OpenConnectionAsync(ct);
            await using (var tx = await connection.BeginTransactionAsync(ct))
            {
                var status = (await PostgresAllocator.ReadCapacityAsync(tx, host.PhysicalPool, hot.TenantId, cancellationToken: ct))!;
                await Assert.That((status.Running, status.Borrowed, status.Waiting)).IsEqualTo((2L, 1L, 1L));
                await tx.CommitAsync(ct);
            }

            for (int i = 1; i <= 2; ++i)
            {
                var ticket = (JobStartResult.Accepted)await store.StartAsync(returning, Request(i), ct);
                tickets.Add((returning, Guid.Parse(ticket.Receipt.WorkId), i));
            }

            await Assert.That(await store.FlushBatchesAsync(8, ct)).IsEqualTo(1);
            using (var snapshot = host.Documents.QuerySession())
            {
                var group = (await SqlSupervisorAndBatchStore.LoadBatchItemAsync(host.Documents, tickets[^1].Id, ct))!.Group;
                await Assert.That((await snapshot.LoadAsync<WorkflowVisitDocument>(group, ct))!.CapacityRetry).IsTrue();
            }

            var releasedAt = watch.Elapsed;
            release.SetResult();
            await third.Task.WaitAsync(ct);
            var returned = sends.ElementAt(2);
            await Assert.That(returned.Tenant).IsEqualTo(returning.TenantId);
            foreach (var (owner, id, value) in tickets)
            {
                JobResultV1? result = null;
                await host.WaitForAsync("settled batch member", async () =>
                {
                    result = await store.GetResultAsync(owner, handle.Key, id, ct);
                    if (result is not null) return id;
                    await store.FlushBatchesAsync(8, ct);
                    return null;
                }, ct);

                await Assert.That(result?.Result.GetInt32()).IsEqualTo(value * 10);
                var other = owner == hot ? returning : hot;
                await Assert.That(await store.GetResultAsync(other, handle.Key, id, ct)).IsNull();
            }

            var finished = watch.Elapsed;
            await Assert.That(sends.Count).IsEqualTo(5);
            await Assert.That(sends.SelectMany(row => row.Batch.Members).Select(m => m.Id).Distinct().Count()).IsEqualTo(8);
            await Assert.That(sends.Single(row => row.Batch.Members.Length == 1).Batch.Members[0].Input).IsEqualTo(2);
            var charges = await SqlSupervisorAndBatchStore.ListOperationsAsync(host.Documents, cancellationToken: ct);
            await Assert.That(charges.Count).IsEqualTo(5);
            await Assert.That(charges.All(row => row.Phase == OperationPhase.Completed && !row.Holding)).IsTrue();
            await Assert.That(charges.Select(row => row.Grant).Distinct().Count()).IsEqualTo(5);
            Console.WriteLine($"Import recovery {restored.TotalMilliseconds:F1} ms, owner release to send {(returned.At - releasedAt).TotalMilliseconds:F1} ms, " +
                $"8 receipts and 5 calls in {finished.TotalMilliseconds:F1} ms, peak 2 worker slots.");
        }
        finally
        {
            release.TrySetResult();
            if (polling.ExecuteTask is not null)
            {
                await polling.StopAsync(CancellationToken.None);
            }
        }

        await using var graphs = await StartGraphAsync();
        foreach (var owner in new[] { hot, returning })
        {
            var seed = tickets.Single(row => row.Owner == owner && row.Value == 1).Id;
            var run = graphs.NewRun(owner.TenantId) with { Scope = seed.ToString("N") };
            await graphs.Coordinator.StartAsync(run, Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));
            var parent = (await graphs.ReadRunAsync(run))!;
            var a = await MemberAsync(graphs, parent, "A");
            var b = await MemberAsync(graphs, parent, "B");
            await FinishGraphTaskAsync(graphs, b);
            var selectedAt = watch.Elapsed;
            var wake = new DurableChildOutcomeMessage(parent.Run, b.Id);
            await graphs.Coordinator.ResumeChildAsync(wake);
            await Assert.That(await graphs.Coordinator.ResumeChildAsync(wake)).IsEqualTo(ContinuationDisposition.Ignored);
            var c = await MemberAsync(graphs, (await graphs.ReadRunAsync(run))!, "C");
            Console.WriteLine($"Receipt to successor for {owner.TenantId} {(watch.Elapsed - selectedAt).TotalMilliseconds:F1} ms.");
            await FinishGraphTaskAsync(graphs, a);
            await FinishGraphTaskAsync(graphs, c);
            await graphs.Coordinator.ResumeChildAsync(new(parent.Run, c.Id));
            await graphs.Coordinator.ResumeChildAsync(new(parent.Run, c.Id));
            await Assert.That((await graphs.ReadRunAsync(run))!.State.GetInt32()).IsEqualTo(213);
        }

        async ValueTask<ImmutableArray<BatchOutcome<int>>> RunBatchAsync(IServiceProvider provider, BatchRequest<int> batch,
            JobAttemptContext attempt, CancellationToken token)
        {
            var dependency = new OperationDependency("supplier");
            for (int i = 0; i < 2; ++i)
            {
                await attempt.RunAsync("import", dependency, FixtureFairnessJson.Default.Int32, async cancellation =>
                {
                    sends.Enqueue((attempt.Tenant, batch, watch.Elapsed));
                    if (sends.Count >= 2) pair.TrySetResult();
                    if (sends.Count >= 3) third.TrySetResult();
                    if (attempt.Tenant == returning.TenantId) ownerSent.TrySetResult();
                    if (attempt.Tenant == hot.TenantId && batch.Members.Any(m => m.Input == 1)) await release.Task.WaitAsync(cancellation);
                    if (attempt.Tenant == hot.TenantId && batch.Members.Any(m => m.Input == 3))
                        await ownerSent.Task.WaitAsync(cancellation);
                    return batch.Members.Length;
                }, Schema, token);
            }

            return [.. batch.Members.Select(m => new BatchOutcome<int>(m.Id,
                attempt.Tenant == hot.TenantId && m.Input == 2 && batch.Members.Length == 2 ? BatchDisposition.Retry : BatchDisposition.Succeeded,
                m.Input * 10))];
        }
    }

    private static async Task CrashImportDispatcherAsync(string prefix, CancellationToken token)
    {
        var start = new ProcessStartInfo("dotnet") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        start.ArgumentList.Add(typeof(WorkflowCoordinatorTests).Assembly.Location);
        start.ArgumentList.Add("--treenode-filter");
        start.ArgumentList.Add("/*/*/WorkflowCoordinatorTests/WorkloadRecoveryCombines*");
        start.Environment[ImportProcess] = prefix;
        using var process = Process.Start(start)!;
        var output = process.StandardOutput.ReadToEndAsync(token);
        var errors = process.StandardError.ReadToEndAsync(token);
        try
        {
            await process.WaitForExitAsync(token);
        }
        finally
        {
            if (!process.HasExited) process.Kill(entireProcessTree: true);
        }

        var log = await output + await errors;
        if (process.ExitCode == 0 || !log.Contains($"IMPORT-KILL {prefix}", StringComparison.Ordinal))
            throw new InvalidOperationException($"Dispatcher did not reach the transaction cut. {log}");
    }

    private sealed class CrashImportDispatcher(string prefix) : ITransactionObserver
    {
        public ValueTask ReachAsync(TransactionCheckpoint checkpoint, CancellationToken cancellationToken = default)
        {
            if (checkpoint.Write == "batch-dispatched")
            {
                using var output = Console.OpenStandardError();
                output.Write(Encoding.UTF8.GetBytes($"IMPORT-KILL {prefix}\n"));
                output.Flush();
                using var child = Process.GetCurrentProcess();
                child.Kill();
                child.WaitForExit();
            }

            return ValueTask.CompletedTask;
        }
    }
}
