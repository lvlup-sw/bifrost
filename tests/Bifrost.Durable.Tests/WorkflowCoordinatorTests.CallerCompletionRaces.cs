using System.Data;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;

using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task CallerOwnedCompletion_ExpiredOrReplacedLease_StagesNothing()
    {
        await using var fixture = await Fixture.StartAsync();
        var success = new AllocationOutcome(AllocationOutcomeKind.Succeeded);
        await using var connection = await fixture.Database.OpenConnectionAsync();

        var expired = await LeaseNewVisitAsync(fixture, 81);
        await ExpireCallerLeaseAsync(fixture, expired);
        await using (var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            var stale = await fixture.Writer.CompleteAsync(transaction, expired.Address, expired.WorkId, expired.LeaseId, success,
                new(Schema, Json(82)));
            await Assert.That(stale.Outcome.Status).IsEqualTo(OutcomeStatus.Stale);
            await Assert.That(stale.IsRecorded).IsFalse();
            await transaction.CommitAsync();
            await stale.Commit.AfterCommitAsync();
        }

        await Assert.That(await fixture.FindOutcomeAsync(expired.Address.Tenant, expired.WorkId, 1)).IsNull();
        await Assert.That(await CountResultDocumentsAsync(fixture)).IsEqualTo(0);
        await Assert.That(await CountOutcomeNoticesAsync(fixture)).IsEqualTo(0L);

        var replacement = (await fixture.ClaimAsync(expired.Address.Tenant, expired.WorkId))!;
        await using (var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            var replaced = await fixture.Writer.CompleteAsync(transaction, expired.Address, expired.WorkId, expired.LeaseId, success,
                new(Schema, Json(83)));
            await Assert.That(replaced.Outcome.Status).IsEqualTo(OutcomeStatus.Stale);
            await transaction.CommitAsync();
        }

        var current = await fixture.Writer.CompleteAsync(expired.Address, expired.WorkId, replacement.LeaseId, success, new(Schema, Json(84)));
        await Assert.That(current.Status).IsEqualTo(OutcomeStatus.Applied);
        await Assert.That(await CountOutcomeNoticesAsync(fixture)).IsEqualTo(1L);
        await Assert.That(await fixture.FindOutcomeAsync(expired.Address.Tenant, expired.WorkId, 2)).IsNull();
    }

    [Test]
    public async Task CallerOwnedCompletion_RacingLeaseExpiryAndReclaim_RecordsOneOutcomeAndNoStaleNotice()
    {
        const int rounds = 16;
        await using var fixture = await Fixture.StartAsync(allocationLimits: new() { Pool = rounds, PerTenant = rounds });
        var success = new AllocationOutcome(AllocationOutcomeKind.Succeeded);
        string table = "host_completion_race_" + Guid.NewGuid().ToString("N");
        await using (var setup = await fixture.Database.OpenConnectionAsync())
        await using (var create = new NpgsqlCommand(
            $"CREATE TABLE {table}(work_id uuid PRIMARY KEY, lease_id uuid NOT NULL)", setup))
        {
            await create.ExecuteNonQueryAsync();
        }

        var visits = new List<LeasedVisit>();
        for (int i = 0; i < rounds; i++)
        {
            visits.Add(await LeaseNewVisitAsync(fixture, 90 + i));
        }

        var live = visits.Where((_, index) => index % 2 == 0).Select(visit => visit.WorkId).ToArray();
        var expiring = visits.Where((_, index) => index % 2 == 1).Select(visit => visit.WorkId).ToArray();
        await fixture.ExecuteEffectFixtureSqlAsync(
            "UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp() + interval '1 minute' WHERE work_id = ANY($1)", live);
        await fixture.ExecuteEffectFixtureSqlAsync(
            "UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp() + interval '100 milliseconds' WHERE work_id = ANY($1)",
            expiring);

        var callers = visits.Select((visit, index) => CallerCompleteAsync(visit, TimeSpan.FromMilliseconds(index % 2 == 0 ? 0 : 400))).ToArray();
        var reclaimers = visits.Select(ReclaimAndCompleteAsync).ToArray();
        var callerResults = await Task.WhenAll(callers);
        var reclaimResults = await Task.WhenAll(reclaimers);

        int applied = 0;
        for (int i = 0; i < rounds; i++)
        {
            var visit = visits[i];
            var caller = callerResults[i];
            var reclaimed = reclaimResults[i];
            await Assert.That(caller is OutcomeStatus.Applied or OutcomeStatus.Stale).IsTrue();
            await Assert.That(caller == OutcomeStatus.Applied && reclaimed is not null).IsFalse();
            await Assert.That(await fixture.FindOutcomeAsync(visit.Address.Tenant, visit.WorkId, 2)).IsNull();
            var recorded = await fixture.FindOutcomeAsync(visit.Address.Tenant, visit.WorkId, 1);
            bool hasOutcome = caller == OutcomeStatus.Applied || reclaimed == OutcomeStatus.Applied;
            await Assert.That(recorded is not null).IsEqualTo(hasOutcome);
            var hostLease = await fixture.ExecuteEffectFixtureSqlAsync(
                $"SELECT lease_id FROM {table} WHERE work_id = $1", visit.WorkId);
            await Assert.That(hostLease is Guid lease && lease == visit.LeaseId).IsEqualTo(caller == OutcomeStatus.Applied);
            applied += hasOutcome ? 1 : 0;
        }

        await Assert.That(await CountOutcomeNoticesAsync(fixture)).IsEqualTo((long)applied);
        await Assert.That(Enumerable.Range(0, rounds).All(i => i % 2 == 0
            ? callerResults[i] == OutcomeStatus.Applied && reclaimResults[i] is null
            : callerResults[i] == OutcomeStatus.Stale && reclaimResults[i] == OutcomeStatus.Applied)).IsTrue();
        await fixture.ExecuteEffectFixtureSqlAsync($"DROP TABLE {table}");

        async Task<OutcomeStatus> CallerCompleteAsync(LeasedVisit visit, TimeSpan delay)
        {
            await using var connection = await fixture.Database.OpenConnectionAsync();
            await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
            await Task.Delay(delay);
            var staged = await fixture.Writer.CompleteAsync(transaction, visit.Address, visit.WorkId, visit.LeaseId, success,
                new(Schema, Json(1)));
            if (!staged.IsRecorded)
            {
                await transaction.RollbackAsync();
                return staged.Outcome.Status;
            }

            await using var insert = new NpgsqlCommand($"INSERT INTO {table} VALUES ($1, $2)", connection, transaction);
            insert.Parameters.AddWithValue(visit.WorkId);
            insert.Parameters.AddWithValue(visit.LeaseId);
            await insert.ExecuteNonQueryAsync();
            await transaction.CommitAsync();
            await staged.Commit.AfterCommitAsync();
            return staged.Outcome.Status;
        }

        async Task<OutcomeStatus?> ReclaimAndCompleteAsync(LeasedVisit visit)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(150));
            var deadline = DateTime.UtcNow.AddSeconds(5);
            while (DateTime.UtcNow < deadline)
            {
                if (await fixture.FindOutcomeAsync(visit.Address.Tenant, visit.WorkId, 1) is not null)
                {
                    return null;
                }

                if (await fixture.ClaimAsync(visit.Address.Tenant, visit.WorkId) is { } lease)
                {
                    return (await fixture.Writer.CompleteAsync(visit.Address, visit.WorkId, lease.LeaseId, success, new(Schema, Json(2)))).Status;
                }

                await Task.Delay(25);
            }

            return null;
        }
    }

    [Test]
    public async Task CallerOwnedCompletion_OpenTransactionPastLeaseExpiry_FencesReclaimUntilCommit()
    {
        await using var fixture = await Fixture.StartAsync();
        var leased = await LeaseNewVisitAsync(fixture, 101, TimeSpan.FromMilliseconds(300));
        await using var connection = await fixture.Database.OpenConnectionAsync();
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
        var staged = await fixture.Writer.CompleteAsync(transaction, leased.Address, leased.WorkId, leased.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(102)));
        await Assert.That(staged.Outcome.Status).IsEqualTo(OutcomeStatus.Applied);
        await Task.Delay(TimeSpan.FromMilliseconds(600));

        var reclaim = fixture.ClaimAsync(leased.Address.Tenant, leased.WorkId);
        await Task.Delay(TimeSpan.FromMilliseconds(200));
        await Assert.That(reclaim.IsCompleted).IsFalse();
        await transaction.CommitAsync();
        await staged.Commit.AfterCommitAsync();

        await Assert.That(await reclaim).IsNull();
        await Assert.That(await fixture.ClaimAsync(leased.Address.Tenant, leased.WorkId)).IsNull();
        await Assert.That(await fixture.FindOutcomeAsync(leased.Address.Tenant, leased.WorkId, 1)).IsEqualTo(staged.Outcome.Receipt);
        await Assert.That(await CountOutcomeNoticesAsync(fixture)).IsEqualTo(1L);
    }

    [Test]
    public async Task CallerOwnedCompletion_RetryThroughEitherEntryPoint_ReturnsDuplicateWithoutSecondNotice()
    {
        await using var fixture = await Fixture.StartAsync();
        var success = new AllocationOutcome(AllocationOutcomeKind.Succeeded);
        await using var connection = await fixture.Database.OpenConnectionAsync();

        var frames = new List<int[]>();
        async Task ObserveAsync()
        {
            if (RuntimeObservations.Directory is not null)
            {
                frames.Add([(int)await CountOutcomeNoticesAsync(fixture), await CountResultDocumentsAsync(fixture)]);
            }
        }

        var callerFirst = await LeaseNewVisitAsync(fixture, 111);
        PostgresOutcomeCompletion committed;
        await using (var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            committed = await fixture.Writer.CompleteAsync(transaction, callerFirst.Address, callerFirst.WorkId, callerFirst.LeaseId,
                success, new(Schema, Json(112)));
            await transaction.CommitAsync();
            await committed.Commit.AfterCommitAsync();
        }

        await ObserveAsync();
        var standaloneRetry = await fixture.Writer.CompleteAsync(callerFirst.Address, callerFirst.WorkId, callerFirst.LeaseId, success,
            new(Schema, Json(112)));
        await Assert.That(standaloneRetry.Status).IsEqualTo(OutcomeStatus.Duplicate);
        await Assert.That(standaloneRetry.Receipt).IsEqualTo(committed.Outcome.Receipt);

        await ObserveAsync();
        var standaloneFirst = await LeaseNewVisitAsync(fixture, 113);
        var original = await fixture.Writer.CompleteAsync(standaloneFirst.Address, standaloneFirst.WorkId, standaloneFirst.LeaseId,
            success, new(Schema, Json(114)));
        await ObserveAsync();
        await Assert.That(original.Status).IsEqualTo(OutcomeStatus.Applied);
        await using (var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            var retry = await fixture.Writer.CompleteAsync(transaction, standaloneFirst.Address, standaloneFirst.WorkId,
                standaloneFirst.LeaseId, success, new(Schema, Json(114)));
            await Assert.That(retry.Outcome.Status).IsEqualTo(OutcomeStatus.Duplicate);
            await Assert.That(retry.IsRecorded).IsTrue();
            await Assert.That(retry.Outcome.Receipt).IsEqualTo(original.Receipt);
            var changed = await fixture.Writer.CompleteAsync(transaction, standaloneFirst.Address, standaloneFirst.WorkId,
                standaloneFirst.LeaseId, success, new(Schema, Json(115)));
            await Assert.That(changed.IsRecorded).IsFalse();
            await transaction.CommitAsync();
            await retry.Commit.AfterCommitAsync();
        }

        await ObserveAsync();
        if (RuntimeObservations.Directory is not null) RuntimeObservations.Save("replies", frames);
        await Assert.That(await CountOutcomeNoticesAsync(fixture)).IsEqualTo(2L);
        await Assert.That(await CountResultDocumentsAsync(fixture)).IsEqualTo(2);
    }

    private static async Task ExpireCallerLeaseAsync(Fixture fixture, LeasedVisit visit) =>
        await fixture.ExecuteEffectFixtureSqlAsync(
            "UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp() - interval '1 second' " +
            "WHERE tenant = $1 AND work_id = $2 AND lease_id = $3",
            visit.Address.Tenant, visit.WorkId, visit.LeaseId);
}
