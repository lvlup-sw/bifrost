using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Postgres;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task RacingTimedCompletionsProduceOneOutcomeAndOneDuration()
    {
        await using var fixture = await Fixture.StartAsync();
        var queue = Dedicated();
        var work = await EnqueueAsync(fixture, queue);
        var lease = (await fixture.ClaimAsync(queue.Tenant, work)) ?? throw new InvalidOperationException("Expected non-null value.");
        using var diagnostics = new ExecutionDiagnostics(fixture.Database, [], _ => { });
        await diagnostics.InstallAsync();
        var start = DateTimeOffset.UtcNow;
        var barrier = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int ready = 0;
        async Task<OutcomeStatus> CompleteAsync()
        {
            await using var connScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
            var conn = connScope.Connection;
            await using var tx = await conn.BeginTransactionAsync();
            if (Interlocked.Increment(ref ready) == 2) barrier.SetResult();
            await barrier.Task.WaitAsync(TimeSpan.FromSeconds(10));
            return (await new PostgresAllocator().CompleteAndCommitWithDurationAsync(tx, queue.Tenant, lease,
                new(AllocationOutcomeKind.Succeeded, "{}"), diagnostics, work, start)).Status;
        }

        var statuses = await Task.WhenAll(CompleteAsync(), CompleteAsync());
        await Assert.That(statuses.Count(x => x == OutcomeStatus.Applied)).IsEqualTo(1);
        await Assert.That(statuses.Count(x => x == OutcomeStatus.Duplicate)).IsEqualTo(1);
        await using var check = fixture.Database.CreateCommand("""
            SELECT count(*) FROM bifrost_allocation.outcome o JOIN bifrost_diagnostics.receipt r
            ON r.tenant=o.tenant AND r.id=o.work_id WHERE o.work_id=$1 AND r.kind='duration'
            """);
        PgParamBuilder.For(check.Parameters).Uuid(work);
        await Assert.That(await check.ExecuteScalarAsync()).IsEqualTo(1L);
    }

    [Test]
    public async Task TimedOutcomeFencesStaleAndDuplicateCompletions()
    {
        await using var fixture = await Fixture.StartAsync();
        var queue = Dedicated();
        var work = await EnqueueAsync(fixture, queue);
        var lease = (await fixture.ClaimAsync(queue.Tenant, work)) ?? throw new InvalidOperationException("Expected non-null value.");
        using var diagnostics = new ExecutionDiagnostics(fixture.Database, [], _ => { });
        await diagnostics.InstallAsync();
        await using var connScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
        var conn = connScope.Connection;
        var start = DateTimeOffset.UtcNow.AddMinutes(-1);
        async Task<OutcomeStatus> CompleteAsync(AllocationLease candidate)
        {
            await using var tx = await conn.BeginTransactionAsync();
            return (await new PostgresAllocator().CompleteAndCommitWithDurationAsync(tx, queue.Tenant, candidate,
                new(AllocationOutcomeKind.Succeeded, "{}"), diagnostics, work, start)).Status;
        }

        await using var count = fixture.Database.CreateCommand("SELECT count(*) FROM bifrost_diagnostics.receipt WHERE id=$1 AND elapsed > interval '50 seconds'");
        PgParamBuilder.For(count.Parameters).Uuid(work);
        await Assert.That(await CompleteAsync(lease with { LeaseId = Guid.NewGuid() })).IsEqualTo(OutcomeStatus.Stale);
        await Assert.That(await count.ExecuteScalarAsync()).IsEqualTo(0L);
        await Assert.That(await CompleteAsync(lease)).IsEqualTo(OutcomeStatus.Applied);
        await Assert.That(await CompleteAsync(lease)).IsEqualTo(OutcomeStatus.Duplicate);
        await Assert.That(await count.ExecuteScalarAsync()).IsEqualTo(1L);
    }
}
