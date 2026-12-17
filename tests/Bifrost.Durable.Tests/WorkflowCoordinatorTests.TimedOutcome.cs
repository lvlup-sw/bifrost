using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task TimedOutcomeFencesStaleAndDuplicateCompletions()
    {
        await using var fixture = await Fixture.StartAsync();
        var queue = Dedicated();
        var work = await EnqueueAsync(fixture, queue);
        var lease = (await fixture.ClaimAsync(queue.Tenant, work))!;
        using var diagnostics = new ExecutionDiagnostics(fixture.Database, [], _ => { });
        await diagnostics.InstallAsync();
        await using var conn = await fixture.Database.OpenConnectionAsync();
        var start = DateTimeOffset.UtcNow.AddMinutes(-1);
        async Task<OutcomeStatus> CompleteAsync(AllocationLease candidate)
        {
            await using var tx = await conn.BeginTransactionAsync();
            return (await new PostgresAllocator().CompleteAndCommitWithDurationAsync(tx, queue.Tenant, candidate,
                new(AllocationOutcomeKind.Succeeded, "{}"), diagnostics, work, start)).Status;
        }

        await using var count = fixture.Database.CreateCommand("SELECT count(*) FROM bifrost_diagnostics.receipt WHERE id=$1 AND elapsed > interval '50 seconds'");
        count.Parameters.AddWithValue(work);
        await Assert.That(await CompleteAsync(lease with { LeaseId = Guid.NewGuid() })).IsEqualTo(OutcomeStatus.Stale);
        await Assert.That(await count.ExecuteScalarAsync()).IsEqualTo(0L);
        await Assert.That(await CompleteAsync(lease)).IsEqualTo(OutcomeStatus.Applied);
        await Assert.That(await CompleteAsync(lease)).IsEqualTo(OutcomeStatus.Duplicate);
        await Assert.That(await count.ExecuteScalarAsync()).IsEqualTo(1L);
    }
}
