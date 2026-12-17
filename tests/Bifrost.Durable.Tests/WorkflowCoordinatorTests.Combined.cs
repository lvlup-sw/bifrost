using System.Net;
using System.Text;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Hosting;
using Bifrost.Durable.RabbitMQ;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    // The provider commits before the draining worker loses its response. Only the peer can finish the batch.
    [Test]
    public async Task TwoTenantsRecoverOrderedBatchesDuringDrain()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var ct = timeout.Token;
        await using var receiver = await EffectReceiver.StartAsync(ct);
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(ct);
        var settings = new NpgsqlConnectionStringBuilder(db.ConnectionString) { Pooling = true, MaxPoolSize = 12 };
        var schema = "p" + Guid.NewGuid().ToString("N");
        var service = CompileChildWorkflow(delay: TimeSpan.FromSeconds(1));
        Task<Fixture> HostAsync() => Fixture.StartAsync(providerSchema: schema, connectionString: settings.ConnectionString,
            effects: true, service: service, configureProducer: services => services.AddBifrostWorkerDrain(TimeSpan.FromSeconds(3)));
        await using var first = await HostAsync();
        await using var peer = await HostAsync();
        using var scope = first.OpenEffectScope();
        var drain = scope.ServiceProvider.GetRequiredService<DurableWorkerDrain>();
        var budget = Budget("warehouse", 5) with { Quota = new() { Burst = 5, MaximumConcurrent = 1, StartsPerSecond = .00001m } };
        var authority = await first.Effects.GetProviderAuthorityAsync(ct);
        var deadline = DateTimeOffset.FromUnixTimeSeconds(DateTimeOffset.UtcNow.ToUnixTimeSeconds() + 90);
        var inputs = Inputs(deadline) with { ExecutionDeadline = deadline };
        var command = RoomCommand() with
        {
            Provider = new(authority, [budget]),
            Timing = new(1, TimeSpan.FromMilliseconds(5), TimeSpan.FromSeconds(1), null, deadline, deadline),
        };

        await using var install = first.Database.CreateCommand("""
            CREATE TABLE ordered_inputs(id bigint GENERATED ALWAYS AS IDENTITY, tenant text, payload text,
                PRIMARY KEY(tenant,payload))
            """);
        await install.ExecuteNonQueryAsync(ct);
        foreach (var tenant in new[] { "red", "blue" })
        {
            var inbox = new DeliveryReceiver(first.Database, tenant, true);
            await inbox.InstallAsync(ct);
            ProducerDelivery Batch(int seq) => new(Guid.NewGuid(), Guid.NewGuid(), tenant, "account",
                "warehouse", "caller", $"batch-{seq}", null, null) { PartitionSequence = seq };
            Task<bool> ApplyAsync(ProducerDelivery item) => inbox.ApplyAsync(item, async tx =>
            {
                await using var store = new NpgsqlCommand("INSERT INTO ordered_inputs(tenant,payload) VALUES ($1,$2)", tx.Connection, tx);
                store.Parameters.AddWithValue(item.Tenant);
                store.Parameters.AddWithValue(item.Payload);
                await store.ExecuteNonQueryAsync(ct);
            }, ct);
            var head = Batch(1);
            var tail = Batch(2);
            await Assert.ThrowsAsync<DeliveryGapException>(() => ApplyAsync(tail));
            await Assert.That(await ApplyAsync(head)).IsTrue();
            await Assert.That(await ApplyAsync(head)).IsFalse();
            await Assert.That(await ApplyAsync(tail)).IsTrue();
        }

        var run = first.NewRun("red");
        await first.Coordinator.StartAsync(run, Json(2), inputs, ct);
        var parent = (await first.ReadRunAsync(run))!;
        var delay = (await ReadSleepAsync(first, parent.CursorId!.Value))!;
        var red = CommandPrincipal("red");
        var firstBatch = command with { BusinessKey = "batch-1" };
        var grant = await TryProviderAsync(first.Effects, firstBatch);
        using var http = new HttpClient { BaseAddress = receiver.Address };
        using var denied = await http.PostAsync(new Uri($"/{grant.CommandId:D}?action=throttle", UriKind.Relative), null, ct);
        await Assert.That(denied.StatusCode).IsEqualTo(HttpStatusCode.TooManyRequests);
        var deferred = await first.Effects.RejectThrottledAsync(red, command.Queue, grant, budget.Resource,
            denied.Headers.RetryAfter!.Delta!.Value, ct);
        var blocked = await TryProviderAsync(peer.Effects, firstBatch, "blue");
        await Assert.That(blocked.WaitReason).IsEqualTo("cooldown");
        await Assert.That(blocked.Attempts).IsZero();
        var wait = new[] { delay.WakeAt, deferred.EligibleAt }.Max() - DateTimeOffset.UtcNow;
        if (wait > TimeSpan.Zero) await Task.Delay(wait + TimeSpan.FromMilliseconds(10), ct);
        var awakened = await first.Coordinator.CompleteSleepAsync(new(parent.Run, delay.Id, delay.WakeToken));
        var child = awakened.NextIntent!;
        await Assert.That(awakened.Receipt!.CompletedAt!.Value).IsGreaterThanOrEqualTo(delay.WakeAt);
        await Assert.That(child.AdmissionDeadline).IsEqualTo(deadline);
        var retry = await TryProviderAsync(first.Effects, firstBatch);
        await Assert.That(retry.CommandId).IsEqualTo(deferred.CommandId);
        await Assert.That(retry.GrantedAt!.Value).IsGreaterThanOrEqualTo(deferred.EligibleAt);

        using var lost = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var send = receiver.SendAsync(retry.CommandId, lost.Token, "hold");
        await receiver.Committed.WaitAsync(ct);
        drain.BeginDrain();
        lost.Cancel();
        try
        {
            await send;
            throw new InvalidOperationException("The held response should have been lost.");
        }
        catch (OperationCanceledException) when (lost.IsCancellationRequested && !ct.IsCancellationRequested)
        {
        }

        var review = await first.Effects.FailSharedAsync(red, command.Queue, retry, SharedCommandFailure.Unknown, TimeSpan.Zero, ct);
        await Assert.That(review.Status).IsEqualTo(SharedCommandStatus.Review);
        await Assert.That((await TryProviderAsync(first.Effects, firstBatch, "blue")).Owner).IsNull();
        await Assert.That((await TryProviderAsync(peer.Effects, firstBatch, "blue")).WaitReason).IsEqualTo("capacity");
        var journal = peer.Effects;
        Task<SharedCommandReceipt> RecoverAsync(string tenant) => journal.ReconcileProviderAsync(CommandPrincipal(tenant),
            command.Queue, review.CommandId, review.Revision, receiver.LookupAsync, ct);
        await Assert.ThrowsAsync<InvalidOperationException>(() => RecoverAsync("blue"));
        var uncertain = await journal.ReconcileProviderAsync(red, command.Queue, review.CommandId, review.Revision,
            (_, _, _) => Task.FromResult<byte[]?>(null), ct);
        await Assert.That(uncertain.Status).IsEqualTo(SharedCommandStatus.Review);
        await Assert.That((await RecoverAsync("red")).Status).IsEqualTo(SharedCommandStatus.Succeeded);
        await Assert.ThrowsAsync<InvalidOperationException>(() => RecoverAsync("red"));
        var stopped = await TryProviderAsync(first.Effects, command with { BusinessKey = "batch-2" });
        await Assert.That(stopped.Owner).IsNull();
        await Assert.That(stopped.Attempts).IsZero();
        await Assert.That(stopped.WaitReason).IsNull();
        await CompleteAsync(child);
        var afterChild = (await peer.ReadRunAsync(run))!;
        var wake = new DurableChildOutcomeMessage(afterChild.Run, afterChild.CursorId!.Value);
        await peer.Coordinator.ResumeChildAsync(wake);
        var successor = (await peer.ReadRunAsync(run))!.CurrentInvocation!.Value;
        await CompleteAsync((await peer.ReadVisitAsync(successor))!.Visit.Intent);
        await Assert.That((await peer.ReadRunAsync(run))!.TerminalOutcome).IsEqualTo(EdgeKind.Success);

        var order = new List<Guid>();
        var delivered = new List<string>();
        await using var query = peer.Database.CreateCommand("SELECT tenant,payload FROM ordered_inputs ORDER BY id");
        await using var rows = await query.ExecuteReaderAsync(ct);
        while (await rows.ReadAsync(ct))
        {
            var tenant = rows.GetString(0);
            delivered.Add($"{tenant}/{rows.GetString(1)}");
            var actor = CommandPrincipal(tenant);
            var next = command with { BusinessKey = rows.GetString(1) };
            var owner = await TryProviderAsync(journal, next, tenant);
            order.Add(owner.CommandId);
            while (owner.Status == SharedCommandStatus.Ready)
            {
                await Task.Delay(25, ct);
                owner = await TryProviderAsync(journal, next, tenant);
            }

            if (owner.Owner.HasValue)
            {
                var value = await receiver.SendAsync(owner.CommandId, ct);
                owner = await journal.CompleteSharedAsync(actor, command.Queue, owner, Encoding.UTF8.GetBytes(value), ct);
            }

            await Assert.That(owner.Status).IsEqualTo(SharedCommandStatus.Succeeded);
            await Assert.That(owner.GrantedAt!.Value).IsLessThan(deadline);
            var bytes = await journal.ReadSharedResultAsync(actor, command.Queue, owner.CommandId, ct);
            await Assert.That(Encoding.UTF8.GetString(bytes!)).IsEqualTo("accepted:" + owner.CommandId.ToString("N"));
            await Assert.That(await TryProviderAsync(journal, next, tenant)).IsEqualTo(owner);
        }

        await Assert.That(delivered.SequenceEqual(["red/batch-1", "red/batch-2", "blue/batch-1", "blue/batch-2"])).IsTrue();
        await Assert.That(order.Distinct().Count()).IsEqualTo(4);
        await Assert.That(receiver.Requests.SequenceEqual([order[0], .. order])).IsTrue();
        await Assert.That(await receiver.CountAsync(ct)).IsEqualTo(4L);
        await using var total = peer.Database.CreateCommand("""
            SELECT count(*)=4 AND sum(attempts)=5 AND bool_and(status='succeeded') AND
                (SELECT tokens BETWEEN 0 AND 0.01 FROM bifrost_effects.provider_budget WHERE resource='warehouse')
            FROM bifrost_effects.shared_command
            """);
        await Assert.That(await total.ExecuteScalarAsync(ct) is true).IsTrue();

        async Task CompleteAsync(DispatchIntent intent)
        {
            var receipt = (await peer.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!;
            var lease = (await peer.ClaimAsync(intent.Run.Tenant, receipt.WorkId))!;
            var outcome = await peer.Writer.CompleteAsync(intent.Address, receipt.WorkId, lease.LeaseId,
                new(AllocationOutcomeKind.Succeeded), new(Schema, Json(17)));
            var notice = new OutcomeNotification(intent.Address, receipt.WorkId, outcome.Receipt!.Revision);
            await Assert.That((await peer.Coordinator.ResumeAsync(notice)).Disposition).IsEqualTo(ContinuationDisposition.Selected);
        }
    }
}
