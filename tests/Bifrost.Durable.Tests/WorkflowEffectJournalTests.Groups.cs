using System.Security.Cryptography;
using System.Text;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Postgres;
using Bifrost.Services;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Property("Consumer", "302")]
    public async Task GroupRetriesAsOneUnit()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = timeout.Token;
        var actor = CommandPrincipal();
        var group = RoomCommand() with { AttemptLimit = 2 };
        var input = "purchase"u8.ToArray();
        var members = new[] { "reserve", "pay", "confirm" }.Select(key => new RetryGroupMember(key, JobRecovery.Idempotent)).ToArray();
        var lease = TimeSpan.FromSeconds(15);
        await using var receiver = await EffectReceiver.StartAsync(token);
        async ValueTask<GroupMemberResult> InvokeAsync(GroupInvocation invocation, CancellationToken ct)
        {
            var key = new Guid(SHA256.HashData(Encoding.UTF8.GetBytes(invocation.EffectKey)).AsSpan(0, 16));
            if (invocation is { Member: "pay", Attempt: 1 })
            {
                await receiver.SendAsync(key, ct, "reject");
                return new(SharedCommandFailure.ConfirmedNotApplied);
            }

            await receiver.SendAsync(key, ct);
            return new();
        }

        RetryGroupResult first;
        await using (var fixture = await Fixture.StartAsync(effects: true, connectionString: CommandConnection))
        {
            var journal = fixture.Effects;
            await Assert.ThrowsAsync<ArgumentException>(() => journal.RunGroupAttemptAsync(actor, group,
                [members[0], new("unsafe", JobRecovery.Reconcile)], input, lease, InvokeAsync, token));
            await Assert.That(receiver.Requests.Length).IsEqualTo(0);
            first = await journal.RunGroupAttemptAsync(actor, group, members, input, lease, InvokeAsync, token);
            await Assert.That(first.Group.Attempts).IsEqualTo(1);
            await Assert.That(first.Group.Status).IsEqualTo(SharedCommandStatus.Ready);
            await Assert.That(first.Successor).IsNull();
            await Assert.That(await receiver.CountAsync(token)).IsEqualTo(1L);
            await using var rows = fixture.Database.CreateCommand("SELECT count(*) FROM bifrost_effects.shared_command WHERE queue=$1");
            PgParamBuilder.For(rows.Parameters).Text(group.Queue);
            await Assert.That((long)((await rows.ExecuteScalarAsync(token)) ?? throw new InvalidOperationException("Expected non-null value."))).IsEqualTo(1L);
        }

        await using var restarted = await Fixture.StartAsync(effects: true, connectionString: CommandConnection);
        var replay = restarted.Effects;
        await Assert.ThrowsAsync<InvalidOperationException>(() => replay.RunGroupAttemptAsync(actor, group,
            [members[1], members[0], members[2]], input, lease, InvokeAsync, token));
        var attempts = await Task.WhenAll(Enumerable.Range(0, 12).Select(_ =>
            replay.RunGroupAttemptAsync(actor, group, members, input, lease, InvokeAsync, token)));
        var successor = attempts.Where(r => r.Successor.HasValue).Select(r => TestValue.Required(r.Successor)).Distinct().Single();
        var result = await replay.RunGroupAttemptAsync(actor, group, members, input, lease, InvokeAsync, token);
        await Assert.That(result.Group.CommandId).IsEqualTo(first.Group.CommandId);
        await Assert.That(result.Group.Status).IsEqualTo(SharedCommandStatus.Succeeded);
        await Assert.That(result.Group.Attempts).IsEqualTo(2);
        await Assert.That(result.Successor).IsEqualTo(successor);
        await Assert.That(await receiver.CountAsync(token)).IsEqualTo(3L);
        await Assert.That(receiver.Requests.Length).IsEqualTo(4);
        await Assert.That(receiver.Requests[1]).IsEqualTo(receiver.Requests[2]);
        var claims = await Task.WhenAll(Enumerable.Range(0, 8).Select(_ =>
            replay.ClaimSharedAsync(actor, group.Queue, successor, lease, token)));
        var winner = claims.Single(r => r.Owner.HasValue);
        await replay.CompleteSharedAsync(actor, group.Queue, winner, input, token);
        await using var census = restarted.Database.CreateCommand("""
            SELECT count(*) FROM bifrost_effects.shared_command WHERE queue=$1 AND status='succeeded'
            """);
        PgParamBuilder.For(census.Parameters).Text(group.Queue);
        await Assert.That((long)((await census.ExecuteScalarAsync(token)) ?? throw new InvalidOperationException("Expected non-null value."))).IsEqualTo(2L);
        await using var checkpoints = restarted.Database.CreateCommand("""
            SELECT count(*) FROM bifrost_effects.attempt_step_memo WHERE tenant='red' AND effect_scope=$1
            """);
        PgParamBuilder.For(checkpoints.Parameters).Text($"group/{first.Group.CommandId:D}");
        await Assert.That((long)((await checkpoints.ExecuteScalarAsync(token)) ?? throw new InvalidOperationException("Expected non-null value."))).IsEqualTo(3L);
        await using var expire = restarted.Database.CreateCommand("""
            UPDATE bifrost_effects.shared_command SET expires_at=clock_timestamp() WHERE command_id=$1
            """);
        PgParamBuilder.For(expire.Parameters).Uuid(first.Group.CommandId);
        await expire.ExecuteNonQueryAsync(token);
        await Assert.That(await replay.PruneSharedAsync(actor, group.Queue, 1, token)).IsEqualTo(1);
        await Assert.That((long)TestValue.Required(await checkpoints.ExecuteScalarAsync(token))).IsEqualTo(0L);
    }
}
