using Bifrost.Durable.Workflow.Effects;
using Bifrost.Services;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Property("Consumer", "289")]
    public async Task BurstRetriesAreDispersed()
    {
        var actor = CommandPrincipal();
        var window = TimeSpan.FromHours(1);
        var policy = new DeploymentAttemptPolicy(7, new RetryPolicy(3, window), window * 4);
        var command = policy.Resolve(RoomCommand());
        var commands = Enumerable.Range(0, 1000).Select(i => command with { BusinessKey = $"order-{i}" }).ToArray();
        var payload = "retry"u8.ToArray();
        SharedCommandReceipt[] scheduled;
        await using (var fixture = await Fixture.StartAsync(effects: true, connectionString: CommandConnection))
        {
            var journal = fixture.Effects;
            journal.RetryRandom = new SeededBackoff();
            var owners = await Task.WhenAll(commands.Select(async request =>
            {
                var accepted = await journal.SubmitSharedAsync(actor, request, payload);
                return await journal.ClaimSharedAsync(actor, command.Queue, accepted.CommandId, TimeSpan.FromMinutes(5));
            }));
            await using var read = fixture.Database.CreateCommand("SELECT clock_timestamp()");
            var before = (DateTime)((await read.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
            scheduled = await Task.WhenAll(owners.Select(owner => journal.FailSharedAsync(
                actor, command.Queue, owner, SharedCommandFailure.ConfirmedNotApplied, TimeSpan.Zero)));
            var after = (DateTime)((await read.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
            await Assert.That(after - before).IsLessThan(window / 100);
            await Assert.That(scheduled.All(r => r.Attempts == 1 && r.Status == SharedCommandStatus.Ready &&
                r.EligibleAt >= before && r.EligibleAt < after + window)).IsTrue();
            var bins = scheduled.GroupBy(r => Math.Min(9, (int)((r.EligibleAt - before) / window * 10))).ToArray();
            await Assert.That(bins.Length).IsGreaterThanOrEqualTo(9);
            await Assert.That(bins.Max(g => g.Count())).IsLessThanOrEqualTo(150);
        }

        await using var restarted = await Fixture.StartAsync(effects: true, connectionString: CommandConnection);
        var replay = await Task.WhenAll(commands.Select(request => restarted.Effects.SubmitSharedAsync(actor, request, payload)));
        await Assert.That(scheduled.SequenceEqual(replay)).IsTrue();
    }

    [Test]
    [Property("Consumer", "300")]
    [Bifrost.Conventions.LockWaitTimingControl]
    public async Task DeploymentPolicyIsPinned()
    {
        var actor = CommandPrincipal();
        var job = RoomCommand();
        var service = Compile();
        var payload = System.Text.Encoding.UTF8.GetBytes(service.Digest);
        var first = new DeploymentAttemptPolicy(1, new RetryPolicy(2, TimeSpan.FromMilliseconds(1)), TimeSpan.FromSeconds(1));
        var second = new DeploymentAttemptPolicy(2, new RetryPolicy(3, TimeSpan.FromMilliseconds(1)), TimeSpan.FromSeconds(1));
        var replacement = new DeploymentAttemptPolicy(3, new RetryPolicy(1, TimeSpan.FromMilliseconds(1)), TimeSpan.FromSeconds(1));
        SharedCommandReceipt pinned;
        await using (var fixture = await Fixture.StartAsync(effects: true, connectionString: CommandConnection,
            service: service, coordinatorArtifact: Digest("v1")))
        {
            var run = fixture.NewRun();
            var intent = await fixture.Coordinator.StartAsync(run, Json(1), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));
            await Assert.That((intent ?? throw new InvalidOperationException("Expected non-null value.")).Run.GraphDigest).IsEqualTo(service.Digest);
            var accepted = await fixture.Effects.SubmitSharedAsync(actor, first.Resolve(job), payload);
            var owner = await fixture.Effects.ClaimSharedAsync(actor, job.Queue, accepted.CommandId, TimeSpan.FromMinutes(1));
            pinned = await fixture.Effects.FailSharedAsync(actor, job.Queue, owner, SharedCommandFailure.ConfirmedNotApplied, TimeSpan.Zero);
            await Assert.That(pinned.PolicyRevision).IsEqualTo(1L);
            await Assert.That(pinned.AttemptLimit).IsEqualTo(2);
        }

        await using var restart = await Fixture.StartAsync(effects: true, connectionString: CommandConnection,
            service: service, coordinatorArtifact: Digest("v2"));
        var next = await restart.Coordinator.StartAsync(restart.NewRun(), Json(1), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));
        await Assert.That((next ?? throw new InvalidOperationException("Expected non-null value.")).Run.GraphDigest).IsEqualTo(service.Digest);
        var journal = restart.Effects;
        var original = await journal.SubmitSharedAsync(actor, replacement.Resolve(job), payload);
        await Assert.That(original).IsEqualTo(pinned);
        var other = await journal.SubmitSharedAsync(actor, second.Resolve(job with { Deployment = "v2", BusinessKey = "other" }), payload);
        var fresh = await journal.SubmitSharedAsync(actor, replacement.Resolve(job with { BusinessKey = "fresh" }), payload);
        await Assert.That(other.AttemptLimit).IsEqualTo(3);
        await Assert.That(fresh.AttemptLimit).IsEqualTo(1);
        await Assert.That(fresh.PolicyRevision).IsEqualTo(3L);
        foreach (var run in new[] { original, other, fresh })
        {
            await ProcessRunAsync(actor, job, journal, run);
        }

        var overridden = first.Resolve(job, new RetryPolicy(3, TimeSpan.FromMilliseconds(1)));
        await Assert.That(overridden.AttemptLimit).IsEqualTo(3);
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => journal.SubmitSharedAsync(actor,
            first.Resolve(job, new RetryPolicy(4, TimeSpan.FromMilliseconds(1))), payload));

        static async ValueTask ProcessRunAsync(
            System.Security.Claims.ClaimsPrincipal actor,
            SharedCommand job,
            WorkflowEffectJournal journal,
            SharedCommandReceipt run)
        {
            var receipt = run;
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            while (receipt.Status == SharedCommandStatus.Ready)
            {
                var owner = await journal.ClaimSharedAsync(actor, job.Queue, run.CommandId, TimeSpan.FromMinutes(1), timeout.Token);
                if (owner.Owner is null)
                {
                    await Task.Delay(1, timeout.Token);
                    continue;
                }

                receipt = await journal.FailSharedAsync(actor, job.Queue, owner with { AttemptLimit = 100 },
                    SharedCommandFailure.ConfirmedNotApplied, TimeSpan.Zero, timeout.Token);
            }

            await Assert.That(receipt.StopReason).IsEqualTo("exhausted");
            await Assert.That(receipt.Attempts).IsEqualTo(run.AttemptLimit);
        }
    }

    [Test]
    public async Task ExclusiveDeadlineBoundsSharedAttemptAndRetryAfter()
    {
        await using var fixture = await Fixture.StartAsync(effects: true, connectionString: CommandConnection);
        var actor = CommandPrincipal();
        var policy = new DeploymentAttemptPolicy(5, new RetryPolicy(3, TimeSpan.FromSeconds(1)), TimeSpan.FromSeconds(2));
        var job = RoomCommand();
        var payload = "same"u8.ToArray();
        var journal = fixture.Effects;
        await using var read = fixture.Database.CreateCommand("SELECT clock_timestamp()");
        var now = new DateTimeOffset((DateTime)((await read.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value.")));
        var expired = await journal.SubmitSharedAsync(actor, policy.Resolve(job, latestStart: now), payload);
        var denied = await journal.ClaimSharedAsync(actor, job.Queue, expired.CommandId, TimeSpan.FromMinutes(1));
        await Assert.That(denied.StopReason).IsEqualTo("expired");
        await Assert.That(denied.Attempts).IsEqualTo(0);
        await Assert.ThrowsAsync<ArgumentException>(() => journal.SubmitSharedAsync(actor, policy.Resolve(job,
            eligibleAt: now.AddMinutes(1), executionCutoff: now.AddMinutes(1)), payload));
        var retry = await journal.SubmitSharedAsync(actor, policy.Resolve(job with { BusinessKey = "later" },
            latestStart: now.AddMinutes(2), executionCutoff: now.AddMinutes(1)), payload);
        var owner = await journal.ClaimSharedAsync(actor, job.Queue, retry.CommandId, TimeSpan.FromMinutes(3));
        var stopped = await journal.FailSharedAsync(actor, job.Queue, owner, SharedCommandFailure.ConfirmedNotApplied, TimeSpan.FromMinutes(1));
        await Assert.That(stopped.StopReason).IsEqualTo("expired");
        await Assert.That(stopped.Attempts).IsEqualTo(1);
        var future = await journal.SubmitSharedAsync(actor, policy.Resolve(job with { BusinessKey = "pending" },
            eligibleAt: now.AddHours(1)), payload);
        var waiting = await journal.ClaimSharedAsync(actor, job.Queue, future.CommandId, TimeSpan.FromMinutes(1));
        await Assert.That(waiting.Owner).IsNull();
        var cancelled = await journal.CancelPendingSharedAsync(actor, job.Queue, future.CommandId, waiting.Revision);
        await Assert.That(cancelled.StopReason).IsEqualTo("cancelled");
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            journal.CancelPendingSharedAsync(actor, job.Queue, future.CommandId, waiting.Revision));
    }

    private sealed class SeededBackoff() : Random(289)
    {
        private readonly Lock gate = new();

        public override long NextInt64(long maxValue)
        {
            lock (this.gate) return base.NextInt64(maxValue);
        }
    }
}
