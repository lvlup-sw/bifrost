using Bifrost.Client;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Server;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private static async Task<Guid> EnqueueAsync(Fixture fixture, OperatorQueuePolicy queue, string name = "import")
    {
        await using var db = await fixture.Database.OpenConnectionAsync();
        await using var tx = await db.BeginTransactionAsync();
        var allocator = new PostgresAllocator();
        var request = new AllocationRequest(queue.Tenant, name, 1, Guid.NewGuid(), queue.Pool, Guid.NewGuid().ToString(),
            "{}", DateTimeOffset.UtcNow.AddHours(1));
        await allocator.SetGenerationAsync(tx, request.Tenant, name, 1);
        await allocator.RecordIntentAsync(tx, request);
        var result = await allocator.AdmitAsync(tx, request, queue.Standalone!.Value);
        await tx.CommitAsync();
        return result.Receipt!.WorkId;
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
        await host.StopAsync();
        await using var restarted = await QueueHostAsync(fixture, dev);
        using var again = QueueHttp(restarted);
        await Assert.That((await ConfirmAsync(new BifrostClient(again), query)).Succeeded).IsEqualTo(1);
        await Assert.That(await fixture.ClaimAsync(dev.Tenant, inactive)).IsNull();
        await Assert.That(await fixture.ClaimAsync(prod.Tenant, other)).IsNotNull();
        await Assert.That(lease).IsNotNull();
        await Assert.That(await CountJobsAsync(fixture, dev, "lease_id IS NOT NULL")).IsEqualTo(1L);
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
        hold.Parameters.AddWithValue(held);
        await hold.ExecuteNonQueryAsync();
        await using var host = await QueueHostAsync(fixture, queue);
        using var http = QueueHttp(host);
        var client = new BifrostClient(http);
        await Assert.ThrowsAsync<HttpRequestException>(() => client.ManageQueueAsync(CommandFor(queue, "Remove")));
        var query = CommandFor(queue, "Purge");
        var preview = await client.ManageQueueAsync(query);
        await host.StopAsync();
        var late = await EnqueueAsync(fixture, queue);
        await using var restarted = await QueueHostAsync(fixture, queue);
        using var again = QueueHttp(restarted);
        var result = await new BifrostClient(again).ManageQueueAsync(query with { Confirmation = preview.Confirmation });
        await Assert.That((result.Succeeded, result.UnsafeCount)).IsEqualTo((1, 1));
        await Assert.That(await fixture.ClaimAsync(queue.Tenant, pending)).IsNull();
        await Assert.That(await fixture.ClaimAsync(queue.Tenant, late)).IsNotNull();
        await Assert.That(await fixture.ClaimAsync(queue.Tenant, await EnqueueAsync(fixture, queue))).IsNotNull();
        await Assert.That(await CountJobsAsync(fixture, queue, "external_recheck_at IS NOT NULL")).IsEqualTo(1L);
        await Assert.That(await CountJobsAsync(fixture, queue, "lease_id IS NOT NULL")).IsEqualTo(3L);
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

    [Test]
    [Property("Consumer", "320")]
    public async Task QueuePauseFencesAllClaims()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(), terminalFirst: true);
        var queue = Dedicated();
        var active = await EnqueueAsync(fixture, queue);
        var first = (await fixture.ClaimAsync(queue.Tenant, active))!;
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
        await Assert.That((await peer.ManageQueueAsync(CommandFor(queue))).Revision).IsEqualTo(2);
        await host.StopAsync();
        await using var db = await fixture.Database.OpenConnectionAsync();
        var allocator = new PostgresAllocator();
        await using (var tx = await db.BeginTransactionAsync())
        {
            await Assert.That(await allocator.ClaimAsync(tx, queue.Tenant, pending, TimeSpan.FromMinutes(1))).IsNull();
            await Assert.That(await allocator.ClaimAsync(tx, queue.Tenant, await enqueue, TimeSpan.FromMinutes(1))).IsNull();
            var done = await allocator.CompleteAsync(tx, queue.Tenant, active, first.LeaseId, new(AllocationOutcomeKind.Succeeded, "stored"));
            await Assert.That(done.Status).IsEqualTo(OutcomeStatus.Applied);
            await tx.CommitAsync();
        }

        var batch = Dedicated() with { Tenant = "batch-team" };
        await using var batchHost = await QueueHostAsync(fixture, batch);
        using var batchHttp = QueueHttp(batchHost);
        var batchClient = new BifrostClient(batchHttp);
        var limits = batch.Standalone!.Value;
        await using (var tx = await db.BeginTransactionAsync())
        {
            var intent = new AllocationRequest(batch.Tenant, "fork", 1, Guid.NewGuid(), batch.Pool, "a", "{}", DateTimeOffset.UtcNow.AddHours(1));
            await allocator.SetGenerationAsync(tx, batch.Tenant, "fork", 1);
            await allocator.RecordWorkflowIntentAsync(tx, intent, new() { Pool = 10, PerTenant = 10 }, 0, limits);
            await tx.CommitAsync();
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
    }
}
