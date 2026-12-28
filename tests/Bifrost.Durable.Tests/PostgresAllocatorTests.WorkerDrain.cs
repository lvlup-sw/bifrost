using System.Diagnostics;
using System.Globalization;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Hosting;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

namespace Bifrost.Durable.Tests;

[Bifrost.Conventions.LockWaitTimingControl]
public sealed partial class PostgresAllocatorTests
{
    private const string DrainFolder = "BIFROST_TEST_DRAIN_FOLDER";
    private const string DrainStore = "BIFROST_TEST_DRAIN_STORE";
    private const string DrainScenario = "BIFROST_TEST_DRAIN_SCENARIO";
    private const string DrainReceiver = "BIFROST_TEST_DRAIN_RECEIVER";
    private const string DrainPool = "draining-test";
    private static readonly AllocationLimits DrainLimits = new() { Pool = 8, PerTenant = 8, FirstInFirstOut = true };
    private static readonly WorkflowPendingLimits DrainPending = new() { Pool = 32, PerTenant = 32 };

    [Test]
    public async Task EvictionHonorsGracePeriod()
    {
        await this.EvictAsync("long");
        await this.EvictAsync("short");
    }

    [Test]
    public async Task NoStepLaunchAfterStop()
    {
        await this.EvictAsync("prefetch");
        if (Environment.GetEnvironmentVariable(DrainFolder) is not null) return;
        await WorkflowCoordinatorTests.AssertWorkflowDrainAsync(false);
        await WorkflowCoordinatorTests.AssertWorkflowDrainAsync(true);
    }

    [Test]
    public async Task DrainFinishesOnlyActiveWork()
    {
        await this.EvictAsync("direct");
        await WorkflowCoordinatorTests.AssertSupervisorDrainAsync();
    }

    [Test]
    public Task EvictionDuringDatabaseOutage() => this.EvictAsync("outage");

    // The child test adapter also observes SIGTERM and reports cancellation (10).
    // Require independent proof that the real host returned from StopAsync.
    private async Task EvictAsync(string scenario)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var ct = timeout.Token;
        if (Environment.GetEnvironmentVariable(DrainFolder) is { } child)
        {
            await RunDrainHostAsync(child, Environment.GetEnvironmentVariable(DrainScenario)!, ct);
            return;
        }

        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(ct);
        await using var receiver = scenario == "outage" ? await EffectReceiver.StartAsync(ct) : null;
        await using (var seedScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString, ct))
        {
            await SeedDrainRequestsAsync(scenario, ct, seedScope);
        }

        var folder = Directory.CreateTempSubdirectory("bifrost-drain-");
        var info = new ProcessStartInfo("dotnet") { UseShellExecute = false };
        info.ArgumentList.Add(typeof(PostgresAllocatorTests).Assembly.Location);
        info.ArgumentList.Add("--treenode-filter");
        info.ArgumentList.Add("/*/*/PostgresAllocatorTests/" + nameof(NoStepLaunchAfterStop));
        info.ArgumentList.Add("--results-directory");
        info.ArgumentList.Add(folder.FullName);
        info.Environment[DrainFolder] = folder.FullName;
        info.Environment[DrainStore] = db.ConnectionString;
        info.Environment[DrainScenario] = scenario;
        info.Environment[DrainReceiver] = receiver?.Address.AbsoluteUri.TrimEnd('/');
        using var process = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(info)!;
        try
        {
            await MarkerAsync("ready");
            await MarkerAsync("active");
            if (receiver is not null)
            {
                await receiver.Committed.WaitAsync(ct);
                await SetDrainAccessAsync(db.ConnectionString, false, ct);
            }

            using var signal = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(new ProcessStartInfo("kill")
            {
                UseShellExecute = false,
                ArgumentList = { "-TERM", process.Id.ToString(CultureInfo.InvariantCulture) },
            })!;
            await signal.WaitForExitAsync(ct);
            await Assert.That(signal.ExitCode).IsEqualTo(0);
            await MarkerAsync("closed");
            if (receiver is not null)
            {
                process.Kill(entireProcessTree: true);
                await process.WaitForExitAsync(ct);
                await SetDrainAccessAsync(db.ConnectionString, true, ct);
                await Task.Delay(2100, ct);
            }
            else
            {
                await VerifyEvictAsync(scenario, ct, folder, process);
            }

            await Assert.That(File.Exists(Path.Combine(folder.FullName, "extra"))).IsFalse();
            var active = Guid.Parse(await File.ReadAllTextAsync(Path.Combine(folder.FullName, "active"), ct));
            await using var peerScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString, ct);
            var peer = peerScope.Connection;
            var grants = new Dictionary<Guid, Guid>();
            await using (var command = new NpgsqlCommand("SELECT invocation_id, work_id FROM bifrost_allocation.intent WHERE pool=$1 AND operation_key <> 'warm'", peer))
            {
                await ReadGrantsAsync(ct, grants, command);
            }

            await Assert.That(grants.Count).IsEqualTo(2);
            foreach (var (invocation, work) in grants)
            {
                await VerifyLeaseAsync(peer, active, invocation, work);
            }
        }
        finally
        {
            if (!process.HasExited)
            {
                process.Kill(entireProcessTree: true);
                await process.WaitForExitAsync(CancellationToken.None);
            }

            folder.Delete(recursive: true);
        }

        async Task VerifyLeaseAsync(NpgsqlConnection peer, Guid active, Guid invocation, Guid work)
        {
            async Task<AllocationLease?> ClaimAsync() => await InTransactionAsync(peer,
                tx => this.allocator.ClaimAsync(tx, "tenant", work, TimeSpan.FromSeconds(30), ct));
            if (await AssertPreviouslyResolvedAsync(scenario, ct, receiver, active, peer, invocation, work, ClaimAsync))
            {
                return;
            }

            var lease = (await ClaimAsync())!;
            await Assert.That(lease).IsNotNull();
            await Assert.That(await ClaimAsync()).IsNull();
            await SendActiveEffectAsync(ct, receiver, active, invocation);

            var completed = await InTransactionAsync(peer,
                tx => this.allocator.CompleteAsync(tx, "tenant", work, lease.LeaseId, Success, ct));
            await Assert.That(completed.Status).IsEqualTo(OutcomeStatus.Applied);
            await Assert.That(await ClaimAsync()).IsNull();
        }

        async Task MarkerAsync(string name)
        {
            while (!File.Exists(Path.Combine(folder.FullName, name)))
            {
                if (process.HasExited) throw new InvalidOperationException($"Host exited before {name} with {process.ExitCode}.");
                await Task.Delay(15, ct);
            }
        }

        async ValueTask VerifyEvictAsync(string scenario, CancellationToken ct, DirectoryInfo folder, Process process)
        {
            if (scenario == "long") await Task.Delay(2400, ct);
            if (scenario != "short") await File.WriteAllTextAsync(Path.Combine(folder.FullName, "release"), "go", ct);
            await process.WaitForExitAsync(ct);
            await Assert.That(process.ExitCode is 0 or 10).IsTrue();
            await MarkerAsync("stopped");
        }

        static async ValueTask ReadGrantsAsync(CancellationToken ct, Dictionary<Guid, Guid> grants, NpgsqlCommand command)
        {
            PgParamBuilder.For(command.Parameters).Text(DrainPool);
            await using var rows = await command.ExecuteReaderAsync(ct);
            while (await rows.ReadAsync(ct)) grants.Add(rows.GetGuid(0), rows.GetGuid(1));
        }

        async ValueTask SeedDrainRequestsAsync(string scenario, CancellationToken ct, WorkflowConnectionScope seedScope)
        {
            var seed = seedScope.Connection;
            await using var tx = await seed.BeginTransactionAsync(ct);
            await this.allocator.InitializeAsync(tx, ct);
            await this.allocator.SetGenerationAsync(tx, "tenant", DrainPool, 1, ct);
            if (scenario == "direct")
            {
                var warm = new AllocationRequest("tenant", DrainPool, 1, Guid.NewGuid(), DrainPool, "warm", "{\"warm\":true}", DateTimeOffset.UtcNow.AddMinutes(5));
                await this.allocator.RecordWorkflowIntentAsync(tx, warm, DrainPending, 0, DrainLimits, ct);
            }
            else
            {
                foreach (var item in DrainRequests(2))
                    await this.allocator.RecordWorkflowIntentAsync(tx, item, DrainPending, 0, DrainLimits, ct);
            }

            await FencedCommit.CommitOnceAsync(tx, ct);
        }

        static async ValueTask SendActiveEffectAsync(CancellationToken ct, EffectReceiver? receiver, Guid active, Guid invocation)
        {
            if (invocation != active)
            {
                return;
            }

            await receiver!.SendAsync(invocation, ct);
            await Assert.That(await receiver.CountAsync(ct)).IsEqualTo(1L);
        }

        async ValueTask<bool> AssertPreviouslyResolvedAsync(
            string scenario,
            CancellationToken ct,
            EffectReceiver? receiver,
            Guid active,
            NpgsqlConnection peer,
            Guid invocation,
            Guid work,
            Func<Task<AllocationLease?>> claimAsync)
        {
            if (invocation != active || receiver is not null)
            {
                return false;
            }

            var outcome = await InTransactionAsync(peer, tx => this.allocator.FindOutcomeAsync(tx, "tenant", work, 1, ct));
            await Assert.That(outcome!.Outcome.Kind).IsEqualTo(scenario == "short"
                ? AllocationOutcomeKind.ReviewRequired : AllocationOutcomeKind.Succeeded);
            await Assert.That(await claimAsync()).IsNull();
            return true;
        }
    }

    private static AllocationRequest[] DrainRequests(int count) => Enumerable.Range(0, count).Select(i =>
        new AllocationRequest("tenant", DrainPool, 1, Guid.NewGuid(), DrainPool, $"work-{i}", "{}", DateTimeOffset.UtcNow.AddMinutes(5))).ToArray();

    private static async Task RunDrainHostAsync(string path, string scenario, CancellationToken token)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddSingleton(_ => BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(DrainStore) ?? throw new InvalidOperationException("Expected non-null value.")));
        builder.Services.AddHealthChecks().AddBifrostDurableHealth();
        builder.Services.AddBifrostWorkerDrain(TimeSpan.FromMilliseconds(scenario == "short" ? 300 : 8000));
        var gate = scenario == "direct" ? new DirectAdmissionGate() : null;
        int starts = 0;
        builder.Services.AddBifrostPostgresWorkDispatcher(DrainPool, DrainLimits, async (_, grant, ct) =>
        {
            if ((grant.Lease ?? throw new InvalidOperationException("Expected non-null value.")).Payload.Contains("warm", StringComparison.Ordinal)) return Success;
            var marker = Interlocked.Increment(ref starts) == 1 ? "active" : "extra";
            await File.WriteAllTextAsync(Path.Combine(path, marker), grant.InvocationId.ToString("D"), ct);
            if (scenario == "outage")
            {
                using var http = new HttpClient();
                using var response = await http.PostAsync(new Uri((Environment.GetEnvironmentVariable(DrainReceiver) ?? throw new InvalidOperationException("Expected non-null value.")) +
                    $"/{grant.InvocationId:D}?action=hold"), null, ct);
            }

            while (!File.Exists(Path.Combine(path, "release"))) await Task.Delay(20, token);
            return Success;
        }, options =>
        {
            options.WorkerCount = 1;
            options.PrefetchPerWorker = 1;
            options.LeaseDuration = TimeSpan.FromSeconds(2);
            options.WakeNotifier = gate;
        });
        using var host = builder.Build();
        var dispatcher = host.Services.GetRequiredKeyedService<PostgresWorkDispatcher>(DrainPool);
        if (gate is not null) gate.Dispatcher = dispatcher;
        await host.StartAsync(token);
        var health = host.Services.GetRequiredService<HealthCheckService>();
        var drain = host.Services.GetRequiredService<DurableWorkerDrain>();
        await Assert.That((await health.CheckHealthAsync(token)).Status).IsEqualTo(HealthStatus.Healthy);
        if (gate is not null)
        {
            await gate.Idle.Task.WaitAsync(token);
            var count = await dispatcher.StartAndClaimAsync(DrainRequests(2), DrainPending, token);
            gate.Admitted.TrySetResult();
            await Assert.That(count).IsEqualTo(2);
        }

        await File.WriteAllTextAsync(Path.Combine(path, "ready"), "ready", token);
        while (drain.IsAccepting) await Task.Delay(10, token);
        await Assert.That((await health.CheckHealthAsync(token)).Status).IsEqualTo(HealthStatus.Unhealthy);
        await Assert.That(dispatcher.TryReserveSingleDirectSlot(out _)).IsFalse();
        await File.WriteAllTextAsync(Path.Combine(path, "closed"), "draining", token);
        await host.StopAsync(token);
        await File.WriteAllTextAsync(Path.Combine(path, "stopped"), "stopped", token);
    }

    // Hold the empty poll until direct admission owns both slots. The pump otherwise
    // reserves the same slots on each poll, even when PostgreSQL has no pending work.
    private sealed class DirectAdmissionGate : IPoolWakeNotifier
    {
        public PostgresWorkDispatcher? Dispatcher { get; set; }
        public TaskCompletionSource Idle { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Admitted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async ValueTask<bool> WaitForWakeAsync(string pool, long observedEpoch, TimeSpan fallbackDelay, CancellationToken cancellationToken)
        {
            if (this.Dispatcher is { CompletedCount: 1, AvailableDirectSlots: 2 })
            {
                this.Idle.TrySetResult();
                await this.Admitted.Task.WaitAsync(cancellationToken);
            }

            await Task.Delay(fallbackDelay, cancellationToken);
            return false;
        }

        public long ReadEpoch(string pool) => 0;
        public void PulseLocal(string pool) { }
        public void ScheduleNotify(string pool) { }
        public ValueTask NotifyAsync(string pool, CancellationToken cancellationToken) => ValueTask.CompletedTask;
        public IAsyncDisposable AcquireScope() => this;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private static async Task SetDrainAccessAsync(string connectionString, bool allow, CancellationToken token)
    {
        var db = new NpgsqlConnectionStringBuilder(connectionString).Database ?? throw new InvalidOperationException("Expected non-null value.");
        await using var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN"), token);
        var admin = adminScope.Connection;
        var name = PgIdentifier.Quote(db);
        await using var alter = new NpgsqlCommand(
            allow ? $"ALTER DATABASE {name} ALLOW_CONNECTIONS true" : $"ALTER DATABASE {name} ALLOW_CONNECTIONS false",
            admin);
        await alter.ExecuteNonQueryAsync(token);
        if (allow)
        {
            return;
        }

        await using var cut = new NpgsqlCommand("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname=$1", admin);
        PgParamBuilder.For(cut.Parameters).Text(db);
        await cut.ExecuteNonQueryAsync(token);
    }
}
