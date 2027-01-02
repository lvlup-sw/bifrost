using System.Diagnostics;
using System.Text.Json;
using Bifrost.Client;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Postgres;
using Bifrost.Server;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private static async Task<Guid> EnqueueAsync(Fixture fixture, OperatorQueuePolicy queue, string name = "import")
    {
        await using var dbScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
        var db = dbScope.Connection;
        await using var tx = await db.BeginTransactionAsync();
        var allocator = new PostgresAllocator();
        var request = new AllocationRequest(queue.Tenant, name, 1, Guid.NewGuid(), queue.Pool, Guid.NewGuid().ToString(),
            "{}", DateTimeOffset.UtcNow.AddHours(1));
        await allocator.SetGenerationAsync(tx, request.Tenant, name, 1);
        await allocator.RecordIntentAsync(tx, request);
        var result = await allocator.AdmitAsync(tx, request, queue.Standalone ?? throw new InvalidOperationException("Expected non-null value."));
        await FencedCommit.CommitOnceAsync(tx);
        return (result.Receipt ?? throw new InvalidOperationException("Expected non-null value.")).WorkId;
    }

    [Test]
    [Property("Consumer", "314")]
    public async Task DevelopmentRemovalIsScoped()
    {
        await using var fixture = await Fixture.StartAsync();
        var dev = Dedicated();
        var prod = Dedicated(false);
        var inactive = await EnqueueAsync(fixture, dev);
        var active = await EnqueueAsync(fixture, dev);
        var other = await EnqueueAsync(fixture, prod);
        var lease = await fixture.ClaimAsync(dev.Tenant, active);
        await using var host = await QueueHostAsync(fixture, dev);
        using var http = QueueHttp(host);
        var query = CommandFor(dev, "Remove") with { Scope = "import" };
        var result = await ConfirmAsync(new BifrostClient(http), query);
        await Assert.That(result.Items.Single().WorkId).IsEqualTo(inactive.ToString());
        await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(host);
        await using var restarted = await QueueHostAsync(fixture, dev);
        using var again = QueueHttp(restarted);
        await Assert.That((await ConfirmAsync(new BifrostClient(again), query)).Succeeded).IsEqualTo(1);
        await Assert.That(await fixture.ClaimAsync(dev.Tenant, inactive)).IsNull();
        await Assert.That(await fixture.ClaimAsync(prod.Tenant, other)).IsNotNull();
        await Assert.That(lease).IsNotNull();
        await Assert.That(await CountJobsAsync(fixture, dev, JobSelection.Leased)).IsEqualTo(1L);
    }

    [Test]
    [Property("Consumer", "323")]
    public async Task PurgeKeepsQueueAndLateArrivals()
    {
        await using var fixture = await Fixture.StartAsync();
        var queue = Dedicated(false);
        var pending = await EnqueueAsync(fixture, queue);
        var active = await EnqueueAsync(fixture, queue);
        var held = await EnqueueAsync(fixture, queue);
        await fixture.ClaimAsync(queue.Tenant, active);
        await using var hold = fixture.Database.CreateCommand("UPDATE bifrost_allocation.intent SET external_recheck_at=now()+interval '1 hour' WHERE work_id=$1");
        PgParamBuilder.For(hold.Parameters).Uuid(held);
        await hold.ExecuteNonQueryAsync();
        await using var host = await QueueHostAsync(fixture, queue);
        using var http = QueueHttp(host);
        var client = new BifrostClient(http);
        await Assert.ThrowsAsync<HttpRequestException>(() => client.ManageQueueAsync(CommandFor(queue, "Remove")));
        var query = CommandFor(queue, "Purge");
        var preview = await client.ManageQueueAsync(query);
        await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(host);
        var late = await EnqueueAsync(fixture, queue);
        await using var restarted = await QueueHostAsync(fixture, queue);
        using var again = QueueHttp(restarted);
        var result = await new BifrostClient(again).ManageQueueAsync(query with { Confirmation = preview.Confirmation });
        await Assert.That((result.Succeeded, result.UnsafeCount)).IsEqualTo((1, 1));
        await Assert.That(await fixture.ClaimAsync(queue.Tenant, pending)).IsNull();
        await Assert.That(await fixture.ClaimAsync(queue.Tenant, late)).IsNotNull();
        await Assert.That(await fixture.ClaimAsync(queue.Tenant, await EnqueueAsync(fixture, queue))).IsNotNull();
        await Assert.That(await CountJobsAsync(fixture, queue, JobSelection.Recheck)).IsEqualTo(1L);
        await Assert.That(await CountJobsAsync(fixture, queue, JobSelection.Leased)).IsEqualTo(3L);
    }

    [Test]
    [Property("Consumer", "324")]
    public async Task RenamePreservesEnvironmentIdentity()
    {
        await using var fixture = await Fixture.StartAsync();
        var queue = Dedicated();
        var active = await EnqueueAsync(fixture, queue);
        await fixture.ClaimAsync(queue.Tenant, active);
        await using var host = await QueueHostAsync(fixture, queue);
        await using var other = await QueueHostAsync(fixture, Dedicated(false));
        using var http = QueueHttp(host);
        var client = new BifrostClient(http);
        var rename = CommandFor(queue, "Rename") with { Label = "Sandbox" };
        var result = await ConfirmAsync(client, rename);
        await Assert.That((result.Label, result.Revision, result.Environment)).IsEqualTo(("Sandbox", 2, rename.Environment));
        await Assert.That((await ConfirmAsync(client, rename)).Revision).IsEqualTo(2);
        await Assert.ThrowsAsync<HttpRequestException>(() => ConfirmAsync(client, CommandFor(queue, "Rename", 2) with { Label = "Production" }));
        await Assert.ThrowsAsync<HttpRequestException>(() => ConfirmAsync(client, CommandFor(queue, "Rename") with { Label = "Stale" }));
        await using var peer = await QueueHostAsync(fixture, queue);
        using var remote = QueueHttp(peer);
        var read = await new BifrostClient(remote).ManageQueueAsync(CommandFor(queue));
        await Assert.That(read.Label).IsEqualTo("Sandbox");
        await Assert.That(read.Items.Single().WorkId).IsEqualTo(active.ToString());
        await Assert.That(await fixture.ClaimAsync(queue.Tenant, await EnqueueAsync(fixture, queue))).IsNotNull();
    }

    /// <remarks>
    /// Race admission against both pause requests. Join the admission before taking the
    /// first claim's shared generation lock. Even a rejected claim holds that lock until
    /// commit, and the concurrent admission must update the same generation.
    /// </remarks>
    [Test]
    [Property("Consumer", "320")]
    public async Task QueuePauseFencesAllClaims()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        if (Environment.GetEnvironmentVariable(QueueReplica) is { } child)
        {
            await RunReplicaAsync(JsonSerializer.Deserialize<Replica>(child) ?? throw new InvalidOperationException("Expected non-null value."), deadline.Token);
            return;
        }

        var runner = new SupervisorRunner { LoseResponse = false };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(), terminalFirst: true);
        var queue = Dedicated();
        var active = await EnqueueAsync(fixture, queue);
        var first = (await fixture.ClaimAsync(queue.Tenant, active)) ?? throw new InvalidOperationException("Expected non-null value.");
        await using var foreignHost = await QueueHostAsync(fixture, queue);
        await Assert.ThrowsAsync<PostgresException>(() => EnqueueAsync(fixture, queue with { Tenant = "foreign" }));
        var pending = await EnqueueAsync(fixture, queue);
        await using var host = await QueueHostAsync(fixture, queue);
        await using var replica = await QueueHostAsync(fixture, queue);
        using var http = QueueHttp(host);
        using var remote = QueueHttp(replica);
        var client = new BifrostClient(http);
        var peer = new BifrostClient(remote);
        var pause = CommandFor(queue, "Pause");
        var enqueue = EnqueueAsync(fixture, queue);
        await Task.WhenAll(ConfirmAsync(client, pause), ConfirmAsync(peer, pause));
        var admittedDuringPause = await enqueue;
        await Assert.That((await peer.ManageQueueAsync(CommandFor(queue))).Revision).IsEqualTo(2);
        await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(host);
        await using var dbScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
        var db = dbScope.Connection;
        var allocator = new PostgresAllocator();
        await using (var tx = await db.BeginTransactionAsync())
        {
            await Assert.That(await allocator.ClaimAsync(tx, queue.Tenant, pending, TimeSpan.FromMinutes(1))).IsNull();
            await Assert.That(await allocator.ClaimAsync(tx, queue.Tenant, admittedDuringPause, TimeSpan.FromMinutes(1))).IsNull();
            var done = await allocator.CompleteAsync(tx, queue.Tenant, active, first.LeaseId, new(AllocationOutcomeKind.Succeeded, "stored"));
            await Assert.That(done.Status).IsEqualTo(OutcomeStatus.Applied);
            await FencedCommit.CommitOnceAsync(tx);
        }

        var batch = Dedicated() with { Tenant = "batch-team" };
        await using var batchHost = await QueueHostAsync(fixture, batch);
        using var batchHttp = QueueHttp(batchHost);
        var batchClient = new BifrostClient(batchHttp);
        var limits = batch.Standalone ?? throw new InvalidOperationException("Expected non-null value.");
        await using (var tx = await db.BeginTransactionAsync())
        {
            var intent = new AllocationRequest(batch.Tenant, "fork", 1, Guid.NewGuid(), batch.Pool, "a", "{}", DateTimeOffset.UtcNow.AddHours(1));
            await allocator.SetGenerationAsync(tx, batch.Tenant, "fork", 1);
            await allocator.RecordWorkflowIntentAsync(tx, intent, new() { Pool = 10, PerTenant = 10 }, 0, limits);
            await FencedCommit.CommitOnceAsync(tx);
        }

        await ConfirmAsync(batchClient, CommandFor(batch, "Pause"));
        await Assert.That(await allocator.GrantBatchAsync(db, batch.Pool, 1, limits, TimeSpan.FromMinutes(1))).IsEmpty();
        await ConfirmAsync(batchClient, CommandFor(batch, "Resume", 2));
        await Assert.That((await allocator.GrantBatchAsync(db, batch.Pool, 1, limits, TimeSpan.FromMinutes(1))).Count).IsEqualTo(1);
        var prefetched = await StartSupervisedAsync(fixture);
        var supervised = Dedicated() with { Tenant = prefetched.Address.Tenant, Pool = fixture.PhysicalPool, Standalone = null };
        await using var supervisorHost = await QueueHostAsync(fixture, supervised);
        using var supervisorHttp = QueueHttp(supervisorHost);
        await ConfirmAsync(new BifrostClient(supervisorHttp), CommandFor(supervised, "Pause"));
        await Assert.That((await fixture.Supervisor.AdvanceAsync(prefetched)).LaunchId).IsNull();
        await Assert.That(await fixture.ClaimAsync(queue.Tenant, pending)).IsNull();
        await ConfirmAsync(peer, CommandFor(queue, "Resume", 2));
        await Assert.That(await fixture.ClaimAsync(queue.Tenant, pending)).IsNotNull();
        await VerifyEmbeddedPauseAsync(fixture, deadline.Token);
    }

    private const string QueueReplica = "BIFROST_TEST_QUEUE_REPLICA";
    private static readonly AllocationLimits ReplicaLimits = new() { Pool = 8, PerTenant = 8, FirstInFirstOut = true };
    private sealed record Replica(string Pool, string Folder, int Index);

    // The dispatch pump retains one connection for its prepared batch session.
    // Admission and the release of a paused grant must share the one remaining checkout.
    [Test]
    public async Task QueuePauseReleasesPrefetchedLeaseWithOneAvailableConnection(CancellationToken token)
    {
        await using var fixture = await Fixture.StartAsync();
        var queue = Dedicated() with { Standalone = ReplicaLimits };
        await using var host = await QueueHostAsync(fixture, queue);
        using var http = QueueHttp(host);
        var client = new BifrostClient(http);
        var connection = Environment.GetEnvironmentVariable(ConnectionVariable)
            ?? throw new InvalidOperationException("The queue pause test needs a PostgreSQL connection.");
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(connection)
        {
            Pooling = true,
            MinPoolSize = 0,
            MaxPoolSize = 2,
        });
        await using (var seed = await WorkflowConnectionScope.OpenAsync(source, token))
        {
            await SeedPrefetchedGrantsAsync(seed.Connection, queue, 2, token);
        }

        long leasedBeforePause = 0;
        int started = 0;
        await using var dispatcher = new PostgresWorkDispatcher(source, queue.Pool, ReplicaLimits, async (_, _) =>
        {
            if (++started == 1)
            {
                leasedBeforePause = await CountJobsAsync(fixture, queue, JobSelection.LiveLease);
                await ConfirmAsync(client, CommandFor(queue, "Pause"));
            }

            return new(AllocationOutcomeKind.Succeeded, "{}");
        }, new() { WorkerCount = 1, PrefetchPerWorker = 1, MaxGrantBatchSize = 2, EnableListenNotifyWake = false });

        long applied = await dispatcher.DrainAsync(token);
        await Assert.That(leasedBeforePause).IsEqualTo(2L);
        await Assert.That(started).IsEqualTo(1);
        await Assert.That(applied).IsEqualTo(1L);
        await Assert.That(await CountJobsAsync(fixture, queue, JobSelection.Succeeded)).IsEqualTo(1L);
        await Assert.That(await CountJobsAsync(fixture, queue, JobSelection.LiveLease)).IsZero();
    }

    private static async Task SeedPrefetchedGrantsAsync(
        NpgsqlConnection db, OperatorQueuePolicy queue, int count, CancellationToken token)
    {
        var allocator = new PostgresAllocator();
        await using var tx = await db.BeginTransactionAsync(token);
        await allocator.SetGenerationAsync(tx, queue.Tenant, queue.Pool, 1, token);
        for (int i = 0; i < count; i++)
        {
            var request = new AllocationRequest(queue.Tenant, queue.Pool, 1, Guid.NewGuid(), queue.Pool,
                Guid.NewGuid().ToString("N"), "{}", DateTimeOffset.UtcNow.AddMinutes(5));
            await allocator.RecordWorkflowIntentAsync(tx, request, new() { Pool = 32, PerTenant = 32 }, 0, ReplicaLimits, token);
        }

        await FencedCommit.CommitOnceAsync(tx, token);
    }

    private static async Task RunReplicaAsync(Replica replica, CancellationToken token)
    {
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."));
        var folder = replica.Folder;
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(token);
        await using var dispatcher = new PostgresWorkDispatcher(source, replica.Pool, ReplicaLimits, async (grant, _) =>
        {
            await File.WriteAllTextAsync(Path.Combine(folder, grant.WorkId + ".start"), replica.Index.ToString(System.Globalization.CultureInfo.InvariantCulture), token);
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                _ => Task.FromResult(File.Exists(Path.Combine(folder, "release"))),
                TimeSpan.FromMinutes(1),
                token);
            return new(AllocationOutcomeKind.Succeeded, "{}");
        }, new() { WorkerCount = 1, PrefetchPerWorker = 1, MaxGrantBatchSize = 2, EnableListenNotifyWake = false });
        var running = dispatcher.RunAsync(stop.Token);
        string marker = Path.Combine(folder, "worker-" + replica.Index);
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            _ => Task.FromResult(running.IsCompleted || (File.Exists(Path.Combine(folder, "release")) && dispatcher.AvailableDirectSlots > 0)),
            TimeSpan.FromMinutes(1),
            token);
        if (running.IsCompleted) await running;

        var request = new AllocationRequest("incident-team", replica.Pool, 1, Guid.NewGuid(), replica.Pool,
            Guid.NewGuid().ToString("N"), "{}", DateTimeOffset.UtcNow.AddMinutes(5));
        var grants = await dispatcher.StartAndClaimAsync([request], new() { Pool = 32, PerTenant = 32 }, token);
        await Assert.That(grants).IsZero();
        await File.WriteAllTextAsync(marker, "paused", token);
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            _ => Task.FromResult(File.Exists(Path.Combine(folder, "stop"))),
            TimeSpan.FromMinutes(1),
            token);
        await stop.CancelAsync();
        try
        {
            await running;
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
        }
    }

    private static async Task VerifyEmbeddedPauseAsync(Fixture fixture, CancellationToken token)
    {
        var queue = Dedicated() with { Label = "Embedded", Standalone = ReplicaLimits };
        await using var host = await QueueHostAsync(fixture, queue);
        using var http = QueueHttp(host);
        var client = new BifrostClient(http);
        await using var dbScope = await WorkflowConnectionScope.OpenAsync(fixture.Database, token);
        var db = dbScope.Connection;
        var allocator = new PostgresAllocator();
        await SeedPrefetchedGrantsAsync(db, queue, 4, token);

        var folder = Directory.CreateTempSubdirectory("bifrost-replicas-");
        var workers = new List<Process>();
        try
        {
            for (int index = 0; index < 2; index++)
            {
                var start = new ProcessStartInfo("dotnet")
                {
                    UseShellExecute = false,
                    ArgumentList =
                    {
                        typeof(WorkflowCoordinatorTests).Assembly.Location, "--treenode-filter",
                        "/*/*/WorkflowCoordinatorTests/" + nameof(QueuePauseFencesAllClaims),
                    },
                    Environment = { [QueueReplica] = JsonSerializer.Serialize(new Replica(queue.Pool, folder.FullName, index)) },
                };
                workers.Add(Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start) ?? throw new InvalidOperationException("Expected non-null value."));
            }

            while (folder.GetFiles("*.start").Length < 2 || await CountJobsAsync(fixture, queue, JobSelection.Leased) < 4)
                await WaitAsync();
            await ConfirmAsync(client, CommandFor(queue, "Pause"));
            await File.WriteAllTextAsync(Path.Combine(folder.FullName, "release"), "", token);
            while (folder.GetFiles("worker-*").Length < 2 || await CountJobsAsync(fixture, queue, JobSelection.Succeeded) < 2 ||
                await CountJobsAsync(fixture, queue, JobSelection.LiveLease) != 0)
                await WaitAsync();
            await Assert.That(folder.GetFiles("*.start").Length).IsEqualTo(2);
            await File.WriteAllTextAsync(Path.Combine(folder.FullName, "stop"), "", token);
            foreach (var worker in workers)
            {
                await worker.WaitForExitAsync(token);
                await Assert.That(worker.ExitCode).IsZero();
            }

            await using var restarted = await QueueHostAsync(fixture, queue);
            using var remote = QueueHttp(restarted);
            await Assert.That(await allocator.GrantBatchAsync(db, queue.Pool, 8, ReplicaLimits, TimeSpan.FromMinutes(1), token)).IsEmpty();
            var expired = new List<Guid>();
            await using (var read = fixture.Database.CreateCommand("""
                SELECT work_id FROM bifrost_allocation.intent WHERE pool=$1 AND lease_id IS NOT NULL AND outcome_kind IS NULL
                """))
            {
                await ProcessForAsync(token, queue, expired, read);
            }

            await Assert.That(expired.Count).IsEqualTo(2);
            foreach (var id in expired) await Assert.That(await fixture.ClaimAsync(queue.Tenant, id)).IsNull();
            var resume = CommandFor(queue, "Resume", 2);
            await Task.WhenAll(ConfirmAsync(client, resume), ConfirmAsync(new BifrostClient(remote), resume));
            await Assert.That((await client.ManageQueueAsync(CommandFor(queue))).Revision).IsEqualTo(3);
            foreach (var id in expired) await Assert.That(await fixture.ClaimAsync(queue.Tenant, id)).IsNotNull();
            var admitted = await allocator.GrantBatchAsync(db, queue.Pool, 8, ReplicaLimits, TimeSpan.FromMinutes(1), token);
            await Assert.That(admitted.Count).IsEqualTo(2);
            await Assert.That(await CountJobsAsync(fixture, queue, JobSelection.LiveLease)).IsEqualTo(4L);
        }
        finally
        {
            foreach (var worker in workers)
            {
                ProcessWorker(worker);
                await worker.WaitForExitAsync();
                worker.Dispose();
            }

            folder.Delete(recursive: true);
        }

        async Task WaitAsync()
        {
            if (workers.Any(p => p.HasExited)) throw new InvalidOperationException("Dispatcher exited early.");
            await Task.Delay(TimeSpan.FromMilliseconds(25), TimeProvider.System, token);
        }

        static void ProcessWorker(Process worker)
        {
            if (!worker.HasExited) worker.Kill(entireProcessTree: true);
        }

        static async ValueTask ProcessForAsync(
            CancellationToken token,
            OperatorQueuePolicy queue,
            List<Guid> expired,
            NpgsqlCommand read)
        {
            PgParamBuilder.For(read.Parameters).Text(queue.Pool);
            await using var rows = await read.ExecuteReaderAsync(token);
            while (await rows.ReadAsync(token)) expired.Add(rows.GetGuid(0));
        }
    }
}
