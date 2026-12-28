using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Postgres;
using NpgsqlTypes;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task CompletionReplayPreservesOneSqlOutcomeAndResultPerVisit()
    {
        await using var fixture = await Fixture.StartAsync();
        var success = new AllocationOutcome(AllocationOutcomeKind.Succeeded);
        var frames = new List<int[]>();
        var ids = new List<Guid>();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
        var connection = connectionScope.Connection;

        async Task ObserveAsync()
        {
            await using var command = fixture.Database.CreateCommand("""
                SELECT (SELECT count(*)::int FROM bifrost_allocation.outcome WHERE work_id = ANY ($1)),
                       (SELECT count(*)::int FROM bifrost_allocation.work_result WHERE work_id = ANY ($1))
                """);
            PgParamBuilder.For(command.Parameters).Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(ids.ToArray()));
            await using var reader = await command.ExecuteReaderAsync();
            await Assert.That(await reader.ReadAsync()).IsTrue();
            frames.Add([reader.GetInt32(0), reader.GetInt32(1)]);
            await Assert.That(frames[^1][0]).IsEqualTo(ids.Count);
            await Assert.That(frames[^1][1]).IsEqualTo(ids.Count);
        }

        var first = await LeaseNewVisitAsync(fixture, 111);
        ids.Add(first.WorkId);
        PostgresOutcomeCompletion committed;
        await using (var transaction = await connection.BeginTransactionAsync())
        {
            committed = await fixture.Writer.CompleteAsync(transaction, first.Address, first.WorkId, first.LeaseId,
                success, new(Schema, Json(112)));
            await FencedCommit.CommitOnceAsync(transaction);
            await committed.Commit.AfterCommitAsync();
        }

        await ObserveAsync();
        var duplicate = await fixture.Writer.CompleteAsync(first.Address, first.WorkId, first.LeaseId, success,
            new(Schema, Json(112)));
        await Assert.That(duplicate.Status).IsEqualTo(OutcomeStatus.Duplicate);
        await Assert.That(duplicate.Receipt).IsEqualTo(committed.Outcome.Receipt);
        await ObserveAsync();

        var second = await LeaseNewVisitAsync(fixture, 113);
        ids.Add(second.WorkId);
        var original = await fixture.Writer.CompleteAsync(second.Address, second.WorkId, second.LeaseId, success,
            new(Schema, Json(114)));
        await Assert.That(original.Status).IsEqualTo(OutcomeStatus.Applied);
        await ObserveAsync();
        await using (var transaction = await connection.BeginTransactionAsync())
        {
            var retry = await fixture.Writer.CompleteAsync(transaction, second.Address, second.WorkId, second.LeaseId,
                success, new(Schema, Json(114)));
            await Assert.That(retry.Outcome.Status).IsEqualTo(OutcomeStatus.Duplicate);
            await Assert.That(retry.Outcome.Receipt).IsEqualTo(original.Receipt);
            var conflict = await fixture.Writer.CompleteAsync(transaction, second.Address, second.WorkId, second.LeaseId,
                success, new(Schema, Json(115)));
            await Assert.That(conflict.IsRecorded).IsFalse();
            await FencedCommit.CommitOnceAsync(transaction);
            await retry.Commit.AfterCommitAsync();
        }

        await ObserveAsync();
        if (RuntimeObservations.Directory is not null)
        {
            RuntimeObservations.Save("replies", frames);
        }
    }
}
