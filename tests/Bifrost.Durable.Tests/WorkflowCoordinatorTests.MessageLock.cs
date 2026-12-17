using Bifrost.Contracts;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Property("Consumer", "110")]
    public async Task OrchestrationResumesAfterLockLoss()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var token = timeout.Token;
        var schema = "p" + Guid.NewGuid().ToString("N");
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        await using var broker = NpgsqlDataSource.Create(db.ConnectionString);
        var delivery = new RecoveryPartition(broker, "tenant-test", "notice");
        await delivery.InstallAsync(token);
        await using var create = broker.CreateCommand("CREATE TABLE acknowledged(work_id uuid PRIMARY KEY)");
        await create.ExecuteNonQueryAsync(token);
        try
        {
            await using var worker = await Fixture.StartAsync(providerSchema: schema, terminalFirst: true);
            await using var peer = await Fixture.StartAsync(providerSchema: schema, terminalFirst: true);
            var run = worker.NewRun();
            var intent = (await worker.Coordinator.StartAsync(run, Json(1), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), token))!;
            var notice = await CompleteDispatchAsync(worker, intent, true, 2);
            var key = notice.WorkId.ToString("N");
            var old = (await delivery.AcquireAsync(key, TimeSpan.FromSeconds(2), 3, token))!;
            await worker.Coordinator.ResumeAsync(notice, cancellationToken: token);
            await Assert.That((await peer.ReadRunAsync(run))!.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(await delivery.AcquireAsync(key, TimeSpan.FromSeconds(3), 3, token)).IsNull();
            await using var expired = broker.CreateCommand("SELECT clock_timestamp() >= $1");
            expired.Parameters.AddWithValue(old.ExpiresAt);
            while (await expired.ExecuteScalarAsync(token) is not true) await Task.Delay(20, token);
            var current = (await delivery.AcquireAsync(key, TimeSpan.FromSeconds(3), 3, token))!;
            await Assert.That((await peer.Coordinator.ResumeAsync(notice, cancellationToken: token)).Disposition)
                .IsEqualTo(ContinuationDisposition.Ignored);
            await Assert.That(await delivery.SettleAsync(old, AckAsync, token)).IsFalse();
            await Assert.That(await delivery.SettleAsync(current, AckAsync, token)).IsTrue();
            await Assert.That(await peer.CountIntentsAsync(run)).IsEqualTo(1L);
            await Assert.That((await peer.ReadVisitAsync(intent.InvocationId))!.Visit.LastOutcomeRevision).IsEqualTo(1);
            await using var count = broker.CreateCommand("SELECT count(*) FROM acknowledged");
            await Assert.That(await count.ExecuteScalarAsync(token)).IsEqualTo(1L);

            async Task AckAsync(NpgsqlTransaction tx, CancellationToken ct)
            {
                await using var insert = new NpgsqlCommand("INSERT INTO acknowledged VALUES ($1)", tx.Connection, tx);
                insert.Parameters.AddWithValue(notice.WorkId);
                await insert.ExecuteNonQueryAsync(ct);
            }
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }
}
