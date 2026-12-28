using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Postgres;
using Bifrost.Services.Scheduling;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class ScheduleJournalTests
{
    // Simulate missing all renewals through expiry, with an old completion still in transit.
    [Test]
    [Property("Consumer", "161")]
    public async Task RenewalLossKeepsOccurrenceIdentity()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = timeout.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        await using var receiver = await EffectReceiver.StartAsync(token);
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var fixture = KeyedScheduleFixture.Create(now, "renewal");
        var journal = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync(token);
        var delivery = await fixture.StartAsync(journal, "renewal");
        var occurrence = delivery.Occurrence;
        var allocator = new PostgresAllocator();
        var job = (await fixture.Bindings.DeliverAsync(journal, delivery, now, Lease))!.Value.Receipt!;
        var first = await ClaimAsync();
        var firstResult = await receiver.SendAsync(job.WorkId, token);

        await using var lost = source.CreateCommand("""
            UPDATE bifrost_allocation.intent SET lease_expires_at=clock_timestamp()-interval '1 second'
            WHERE tenant=$1 AND work_id=$2 AND lease_id=$3
            """);
        PgParamBuilder.For(lost.Parameters)
            .Text(fixture.Tenant)
            .Uuid(job.WorkId)
            .Uuid(first);
        await Assert.That(await lost.ExecuteNonQueryAsync(token)).IsEqualTo(1);

        var restart = new PostgresWorkflowScheduleJournal(source);
        await Assert.That(await restart.ReconcileDueAsync(fixture.ServiceKey, now.AddSeconds(1), 4)).IsEqualTo(0);
        var second = await ClaimAsync();
        await Assert.That(second).IsNotEqualTo(first);
        var replayResult = await receiver.SendAsync(job.WorkId, token);
        await Assert.That(replayResult).IsEqualTo(firstResult);
        await Assert.That(await CompleteAsync(first, firstResult)).IsEqualTo(OutcomeStatus.Stale);
        await Assert.That(await CompleteAsync(second, replayResult)).IsEqualTo(OutcomeStatus.Applied);
        var history = await restart.ReadHistoryAsync(occurrence.Scope);
        await Assert.That(history.Occurrences.Single().Occurrence.Id).IsEqualTo(occurrence.Id);
        await Assert.That(receiver.Requests.Length).IsEqualTo(2);
        await Assert.That(await receiver.CountAsync(token)).IsEqualTo(1L);

        async Task<Guid> ClaimAsync()
        {
            await using var connScope = await WorkflowConnectionScope.OpenAsync(source, token);
            var conn = connScope.Connection;
            await using var tx = await conn.BeginTransactionAsync(token);
            var lease = await allocator.ClaimAsync(tx, fixture.Tenant, job.WorkId, TimeSpan.FromMinutes(1), token);
            await FencedCommit.CommitOnceAsync(tx, token);
            return lease!.LeaseId;
        }

        async Task<OutcomeStatus> CompleteAsync(Guid lease, string result)
        {
            await using var connScope = await WorkflowConnectionScope.OpenAsync(source, token);
            var conn = connScope.Connection;
            await using var tx = await conn.BeginTransactionAsync(token);
            var outcome = await allocator.CompleteAsync(tx, fixture.Tenant, job.WorkId, lease,
                new(AllocationOutcomeKind.Succeeded, result));
            await FencedCommit.CommitOnceAsync(tx, token);
            return outcome.Status;
        }
    }
}
