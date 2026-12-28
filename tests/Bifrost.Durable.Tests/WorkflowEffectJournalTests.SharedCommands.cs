using System.Security.Claims;
using System.Security.Cryptography;

using Bifrost.Durable.Workflow.Effects;
using Bifrost.Execution;
using Bifrost.Postgres;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    // Use a fixed per-host pool even when all callers start simultaneously.
    private static string CommandConnection => new Npgsql.NpgsqlConnectionStringBuilder(
        Environment.GetEnvironmentVariable(ConnectionVariable)!) { MaxPoolSize = 8 }.ConnectionString;

    private static ClaimsPrincipal CommandPrincipal(string tenant = "red") =>
        new(new ClaimsIdentity([new Claim("tenant", tenant)], "fixture"));

    private static SharedCommand RoomCommand() =>
        new("rooms-" + Guid.NewGuid().ToString("N"), "setup", "first", "v1", 3, TimeSpan.FromHours(1));

    [Test]
    [Property("Consumer", "159")]
    public async Task QueueDedupSpansPartitions()
    {
        await using var fixture = await Fixture.StartAsync(effects: true, connectionString: CommandConnection);
        var journal = fixture.Effects;
        var key = RoomCommand();
        var actor = CommandPrincipal();
        var submissions = await Task.WhenAll(Enumerable.Range(0, 16).Select(i =>
            journal.SubmitSharedAsync(actor, key with { Partition = $"shard{i}", Deployment = $"v{i}" }, "a"u8.ToArray())));
        var first = submissions[0];
        await Assert.That(submissions.Distinct().Count()).IsEqualTo(1);
        await Assert.ThrowsAsync<InvalidOperationException>(() => journal.SubmitSharedAsync(actor, key, "b"u8.ToArray()));
        var owner = await journal.ClaimSharedAsync(actor, key.Queue, first.CommandId, TimeSpan.FromMinutes(1));
        await journal.FailSharedAsync(actor, key.Queue, owner, SharedCommandFailure.Permanent, TimeSpan.Zero);
        var next = await journal.ClaimSharedAsync(actor, key.Queue, first.CommandId, TimeSpan.FromMinutes(1));
        await Assert.That(next.Status).IsEqualTo(SharedCommandStatus.Failed);
        await Assert.That(next.Attempts).IsEqualTo(1);
        await Assert.That(next.Owner).IsNull();
    }

    [Test]
    [Property("Consumer", "164")]
    public async Task ConcurrentSetupSharesOneResult()
    {
        var key = RoomCommand();
        var actor = CommandPrincipal();
        var input = "room"u8.ToArray();
        var setup = RandomNumberGenerator.GetBytes(32);
        Guid id;
        await using (var fixture = await Fixture.StartAsync(effects: true, connectionString: CommandConnection))
        {
            var journal = fixture.Effects;
            var callers = await Task.WhenAll(Enumerable.Range(0, 100).Select(async _ =>
            {
                var submitted = await journal.SubmitSharedAsync(actor, key, input);
                return await journal.ClaimSharedAsync(actor, key.Queue, submitted.CommandId, TimeSpan.FromMinutes(1));
            }));
            var owner = callers.Single(r => r.Owner.HasValue);
            id = owner.CommandId;
            await Assert.That(callers.All(r => r.CommandId == id && r.Attempts == 1)).IsTrue();
            using var cancelled = new CancellationTokenSource();
            await Assert.ThrowsAsync<OperationCanceledException>(async () =>
            {
                var waiter = journal.WaitForSharedAsync(actor, key.Queue, id, cancelled.Token);
                await cancelled.CancelAsync();
                await waiter;
            });
            await journal.CompleteSharedAsync(actor, key.Queue, owner, setup);
        }

        await using var restart = await Fixture.StartAsync(effects: true, connectionString: CommandConnection);
        var results = await Task.WhenAll(Enumerable.Range(0, 99).Select(async _ =>
        {
            var terminal = await restart.Effects.WaitForSharedAsync(actor, key.Queue, id);
            await Assert.That(terminal.Status).IsEqualTo(SharedCommandStatus.Succeeded);
            return await restart.Effects.ReadSharedResultAsync(actor, key.Queue, terminal.CommandId);
        }));
        await Assert.That(results.All(result => result is not null && setup.SequenceEqual(result))).IsTrue();
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            restart.Effects.SubmitSharedAsync(actor, key, "conflict"u8.ToArray()));
        var other = CommandPrincipal("blue");
        await Assert.That(await restart.Effects.ReadSharedResultAsync(other, key.Queue, id)).IsNull();
        await Assert.That((await restart.Effects.SubmitSharedAsync(other, key, input)).CommandId).IsNotEqualTo(id);
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
            restart.Effects.SubmitSharedAsync(new ClaimsPrincipal(), key, input));
    }

    [Test]
    [Property("Consumer", "165")]
    public async Task OversizedResultDoesNotRepeatEffect()
    {
        var key = RoomCommand();
        var actor = CommandPrincipal();
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = timeout.Token;
        await using var receiver = await EffectReceiver.StartAsync(token);
        byte[] result;
        var input = "order"u8.ToArray();
        Guid completed;
        Guid uncertain;
        await using (var fixture = await Fixture.StartAsync(effects: true, connectionString: CommandConnection))
        {
            var journal = fixture.Effects;
            var accepted = await journal.SubmitSharedAsync(actor, key, input);
            completed = accepted.CommandId;
            var owner = await journal.ClaimSharedAsync(actor, key.Queue, completed, TimeSpan.FromMinutes(1));
            result = await receiver.SendLargeAsync(completed, token);
            await Assert.That(result.Length).IsEqualTo(4 * 1024 * 1024);
            var saved = await journal.CompleteSharedAsync(actor, key.Queue, owner, result);
            await Assert.That(saved.ResultDigest).IsEqualTo(Convert.ToHexStringLower(SHA256.HashData(result)));
            uncertain = (await journal.SubmitSharedAsync(actor, key with { BusinessKey = "cut" }, input)).CommandId;
            var cut = await journal.ClaimSharedAsync(actor, key.Queue, uncertain, TimeSpan.FromMinutes(1));
            var lost = await receiver.SendLargeAsync(uncertain, token);
            fixture.Fault.Cut(ExecutionTransaction.Outcome);
            await Assert.ThrowsAsync<FixtureFault>(() => journal.CompleteSharedAsync(actor, key.Queue, cut, lost));
            await using var expire = fixture.Database.CreateCommand("""
                UPDATE bifrost_effects.shared_command SET lease_until=clock_timestamp() WHERE command_id=$1
                """);
            PgParamBuilder.For(expire.Parameters).Uuid(uncertain);
            await expire.ExecuteNonQueryAsync();
            await Assert.ThrowsAsync<InvalidOperationException>(() => journal.CompleteSharedAsync(actor, key.Queue, cut, lost));
        }

        await using var restart = await Fixture.StartAsync(effects: true, connectionString: CommandConnection);
        var recovered = await restart.Effects.ReadSharedResultAsync(actor, key.Queue, completed);
        await Assert.That(result.SequenceEqual(recovered ?? throw new InvalidOperationException("Expected non-null value."))).IsTrue();
        await Assert.That(await restart.Effects.ReadSharedResultAsync(actor, key.Queue, uncertain)).IsNull();
        await Assert.That(await receiver.CountAsync(token)).IsEqualTo(2L);
        await Assert.That(receiver.Requests.SequenceEqual(new[] { completed, uncertain })).IsTrue();
        foreach (var id in receiver.Requests)
        {
            var current = await restart.Effects.ClaimSharedAsync(actor, key.Queue, id, TimeSpan.FromMinutes(1));
            await Assert.That(current.Status).IsEqualTo(id == completed ? SharedCommandStatus.Succeeded : SharedCommandStatus.Review);
            await Assert.That(current.Owner).IsNull();
            await Assert.That(current.Attempts).IsEqualTo(1);
        }
    }

    [Test]
    [Property("Consumer", "171")]
    public async Task DuplicateSubmissionsShareRetryBudget()
    {
        var key = RoomCommand();
        var actor = CommandPrincipal();
        Guid? identity = null;
        for (int round = 1; round <= 4; round++)
        {
            await using var replica = await Fixture.StartAsync(effects: true, connectionString: CommandConnection);
            var journal = replica.Effects;
            var requested = round == 1 ? key : key with { AttemptLimit = 100 };
            var copies = await Task.WhenAll(Enumerable.Range(0, 100).Select(async _ =>
            {
                var receipt = await journal.SubmitSharedAsync(actor, requested, "payload"u8.ToArray());
                return await journal.ClaimSharedAsync(actor, key.Queue, receipt.CommandId, TimeSpan.FromMinutes(1));
            }));
            identity ??= copies[0].CommandId;
            await Assert.That(copies.All(c => c.CommandId == identity && c.Attempts == Math.Min(round, 3))).IsTrue();
            if (round == 4)
            {
                await ProcessCopiesAsync(copies);
                return;
            }

            var owner = copies.Single(r => r.Owner.HasValue);
            await journal.FailSharedAsync(actor, key.Queue, owner, SharedCommandFailure.ConfirmedNotApplied, TimeSpan.Zero);
        }

        static async ValueTask ProcessCopiesAsync(SharedCommandReceipt[] copies)
        {
            await Assert.That(copies.All(c => c.Status == SharedCommandStatus.Failed && !c.Owner.HasValue)).IsTrue();
            return;
        }
    }

    [Test]
    public async Task SharedRetentionNeverPrunesUncertainSends()
    {
        await using var fixture = await Fixture.StartAsync(effects: true, connectionString: CommandConnection);
        var journal = fixture.Effects;
        var key = RoomCommand() with { Retention = TimeSpan.FromMicroseconds(1) };
        var actor = CommandPrincipal();
        var uncertain = await journal.SubmitSharedAsync(actor, key, "a"u8.ToArray());
        var owner = await journal.ClaimSharedAsync(actor, key.Queue, uncertain.CommandId, TimeSpan.FromMinutes(1));
        await journal.FailSharedAsync(actor, key.Queue, owner, SharedCommandFailure.Unknown, TimeSpan.Zero);
        var other = key with { BusinessKey = "completed" };
        var accepted = await journal.SubmitSharedAsync(actor, other, "a"u8.ToArray());
        var granted = await journal.ClaimSharedAsync(actor, key.Queue, accepted.CommandId, TimeSpan.FromMinutes(1));
        await journal.CompleteSharedAsync(actor, key.Queue, granted, "result"u8.ToArray());
        await Assert.That(await journal.PruneSharedAsync(actor, key.Queue, 20)).IsEqualTo(1);
        await Assert.That(await journal.ReadSharedResultAsync(actor, key.Queue, accepted.CommandId)).IsNull();
        await Assert.That((await journal.SubmitSharedAsync(actor, other, "a"u8.ToArray())).CommandId).IsNotEqualTo(accepted.CommandId);
        await Assert.That((await journal.SubmitSharedAsync(actor, key, "a"u8.ToArray())).Status).IsEqualTo(SharedCommandStatus.Review);
    }
}
