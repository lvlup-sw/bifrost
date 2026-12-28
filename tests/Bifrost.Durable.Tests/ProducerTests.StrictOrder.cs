using System.Security.Claims;
using System.Text.Json;

using Bifrost.Durable.EntityFrameworkCore;
using Bifrost.Durable.RabbitMQ;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using RabbitMQ.Client;
using Wolverine.Runtime;

namespace Bifrost.Durable.Tests;

public sealed partial class ProducerTests
{
    [Test]
    [RequiresBroker]
    public async Task SubmissionOrderSurvivesDelay()
    {
        await ExerciseOrderingAsync("A", "B", false, delay: true);
        await new PostgresAllocatorTests().AssertEligibleFifoAsync();
    }

    [Test]
    [RequiresBroker]
    public async Task PaymentAndCancellationCommitInOrder()
    {
        await ExerciseOrderingAsync("payment", "cancellation", false);
        await ExerciseOrderingAsync("cancellation", "payment", false);
    }

    [Test]
    [RequiresBroker]
    public Task SmsOrderIsPerPartition() => ExerciseOrderingAsync("sms-1", "sms-2", true);

    private static async Task ExerciseOrderingAsync(string first, string second, bool quarantine, bool delay = false)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(ct);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        await using var ledgerDb = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(ct);
        await using var ledger = BifrostNpgsqlDataSourceDefaults.CreatePooled(ledgerDb.ConnectionString);
        var inbox = new DeliveryReceiver(ledger, "red", true);
        await inbox.InstallAsync(ct);
        await using var table = ledger.CreateCommand("CREATE TABLE effects(id bigint GENERATED ALWAYS AS IDENTITY, recipient text, body text)");
        await table.ExecuteNonQueryAsync(ct);
        var store = await CreateStoreAsync(source);
        var queue = "strict-" + Guid.NewGuid().ToString("N");
        var missing = queue + "-delayed";
        await using var connection = await BrokerAsync();
        await using var broker = await connection.CreateChannelAsync(cancellationToken: ct);
        await broker.QueueDeclareAsync(queue, true, false, false, cancellationToken: ct);
        using var host = await StartSenderAsync(queue, missing);
        await using var publisher = new ConfirmedPublisher(host.Services.GetRequiredService<IWolverineRuntime>(), [queue, missing]);
        DeliveryWorker NewWorker() => new(source, "red", publisher, 1, TimeSpan.Zero, TimeSpan.FromSeconds(15));
        var worker = NewWorker();
        await worker.InstallAsync(ct);
        var notBefore = DateTimeOffset.UtcNow.AddSeconds(3);
        await Assert.ThrowsAsync<FixtureFailure>(() => store.ExecuteAsync("red", Guid.NewGuid(), async session =>
        {
            await PublishAsync(session, "undo", "one", queue);
            throw new FixtureFailure();
        }));
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Guid head = default;
        var front = store.ExecuteAsync("red", Guid.NewGuid(), async session =>
        {
            head = await PublishAsync(session, first, "one", quarantine ? missing : queue);
            entered.SetResult();
            await release.Task.WaitAsync(ct);
        });
        await entered.Task.WaitAsync(ct);
        var waiting = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var back = store.ExecuteAsync("red", Guid.NewGuid(), async session =>
        {
            waiting.SetResult(session.Connection.ProcessID);
            await PublishAsync(session, second, "one", queue);
        });
        try
        {
            await using var blocked = source.CreateCommand("SELECT cardinality(pg_blocking_pids($1)) > 0");
            var processId = await waiting.Task.WaitAsync(ct);
            PgParamBuilder.For(blocked.Parameters).Int(processId);
            while (await blocked.ExecuteScalarAsync(ct) is not true) await Task.Delay(10, ct);
            await Assert.That(await worker.DispatchOneAsync(ct)).IsFalse();
        }
        finally
        {
            release.TrySetResult();
        }

        await Task.WhenAll(front, back);
        if (quarantine)
        {
            await store.ExecuteAsync("red", Guid.NewGuid(), async session =>
            {
                await PublishAsync(session, "separate", "two", queue);
            });
            await Task.WhenAll(Enumerable.Range(0, 5).Select(_ => NewWorker().DispatchOneAsync(ct)));
            await Assert.That(await StatesAsync(source)).IsEqualTo("quarantined,pending,delivered");
            await Assert.That(await broker.MessageCountAsync(queue, ct)).IsEqualTo(1u);
            var separate = await GetAsync(queue);
            await Assert.That(await ApplyAsync(separate.Message)).IsTrue();
            await broker.BasicAckAsync(separate.Tag, false, ct);
            await broker.QueueDeclareAsync(missing, true, false, false, cancellationToken: ct);
            var principal = new ClaimsPrincipal(new ClaimsIdentity([
                new Claim(ClaimTypes.NameIdentifier, "operator"), new Claim("tenant", "red"), new Claim("bifrost", "delivery.release")], "fixture"));
            await worker.ReleaseAsync(principal, head, "route restored", ct);
        }

        await using var restarted = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        var successor = new DeliveryWorker(restarted, "red", publisher, 1, TimeSpan.Zero, TimeSpan.FromSeconds(15));
        if (delay)
        {
            await Assert.That(await worker.DispatchOneAsync(ct)).IsFalse();
            await Assert.That(await successor.DispatchOneAsync(ct)).IsFalse();
            await Assert.That(await broker.MessageCountAsync(queue, ct)).IsEqualTo(0u);
            await Task.Delay(notBefore - DateTimeOffset.UtcNow + TimeSpan.FromMilliseconds(25), ct);
        }

        await Assert.That(await successor.DispatchOneAsync(ct)).IsTrue();
        await Assert.That(await successor.DispatchOneAsync(ct)).IsTrue();
        var a = await GetAsync(quarantine ? missing : queue);
        var b = await GetAsync(queue);
        await Assert.That(a.Message.PartitionSequence).IsEqualTo(1);
        await Assert.That(b.Message.PartitionSequence).IsEqualTo(2);
        await Assert.ThrowsAsync<DeliveryGapException>(() => ApplyAsync(b.Message));
        await Assert.ThrowsAsync<FixtureFailure>(() => inbox.ApplyAsync(a.Message, _ => throw new FixtureFailure(), ct));
        await Assert.That(await ApplyAsync(a.Message)).IsTrue();
        await broker.BasicNackAsync(a.Tag, false, true, ct);
        var replay = await GetAsync(quarantine ? missing : queue);
        await Assert.That(replay.Message).IsEqualTo(a.Message);
        await Assert.That(await ApplyAsync(replay.Message)).IsFalse();
        await Assert.ThrowsAsync<InvalidOperationException>(() => ApplyAsync(a.Message with { Payload = "different" }));
        await broker.BasicAckAsync(replay.Tag, false, ct);
        var raced = await Task.WhenAll(Enumerable.Range(0, 6).Select(_ => ApplyAsync(b.Message)));
        await Assert.That(raced.Count(x => x)).IsEqualTo(1);
        await broker.BasicAckAsync(b.Tag, false, ct);
        await using var read = ledger.CreateCommand("SELECT string_agg(body,',' ORDER BY id) FROM effects");
        await Assert.That(await read.ExecuteScalarAsync(ct)).IsEqualTo((quarantine ? "separate," : "") + first + "," + second);
        await broker.QueueDeleteAsync(queue, cancellationToken: ct);
        if (quarantine) await broker.QueueDeleteAsync(missing, cancellationToken: ct);
        await host.StopAsync(ct);

        async Task<Guid> PublishAsync(ProducerSession session, string payload, string key, string destination)
        {
            await using var orders = new Orders(session.Connection);
            await session.EnlistAsync(orders, ct);
            return await session.PublishAsync(orders, new ProducerEvent(destination, key, "test", payload) { StrictOrder = true, NotBefore = delay && payload == first ? notBefore : null }, ct);
        }

        async Task<(ProducerDelivery Message, ulong Tag)> GetAsync(string name)
        {
            while (true)
            {
                var message = await broker.BasicGetAsync(name, false, ct);
                if (message is not null) return (JsonSerializer.Deserialize<ProducerDelivery>(message.Body.Span) ?? throw new InvalidOperationException("Expected non-null value."), message.DeliveryTag);
                await Task.Delay(10, ct);
            }
        }

        Task<bool> ApplyAsync(ProducerDelivery message) => inbox.ApplyAsync(message, async tx =>
        {
            await using var command = new NpgsqlCommand("INSERT INTO effects(recipient,body) VALUES ($1,$2)", tx.Connection, tx);
            PgParamBuilder.For(command.Parameters)
                .Text(message.OrderingKey)
                .Text(message.Payload);
            await command.ExecuteNonQueryAsync(ct);
        }, ct);
    }
}
