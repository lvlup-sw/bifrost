using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Npgsql;
using TUnit.Core;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    [Test]
    public async Task CompletionUpdatesOnIntentExecuteAsHotUpdatesAbovePointNineRatio()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(CancellationToken.None);
        await using var dataSource = NpgsqlDataSource.Create(database.ConnectionString);
        await using var connection = await dataSource.OpenConnectionAsync();

        string pool = $"d5-hot-{Guid.NewGuid():N}";
        string scopeName = $"scope-{pool}";
        const int totalJobs = 512;
        var limits = new AllocationLimits { Pool = totalJobs, PerTenant = totalJobs, FirstInFirstOut = true };
        var pendingLimits = new WorkflowPendingLimits { Pool = totalJobs * 2, PerTenant = totalJobs * 2 };
        var deadline = DateTimeOffset.UtcNow.AddHours(1);

        await InTransactionAsync(connection, async tx =>
        {
            await this.allocator.InitializeAsync(tx);
            await this.allocator.SetGenerationAsync(tx, "tenant", scopeName, 1);
            for (int i = 0; i < totalJobs; i++)
            {
                var req = new AllocationRequest("tenant", scopeName, 1, Guid.NewGuid(), pool, $"hot-{i}", "{\"step\":1}", deadline);
                var status = await this.allocator.RecordWorkflowIntentAsync(tx, req, pendingLimits, 0, limits);
                await Assert.That(status).IsEqualTo(IntentStatus.Recorded);
            }

            return true;
        });

        var granted = await InTransactionAsync(
            connection,
            tx => this.allocator.GrantBatchAsync(tx, pool, totalJobs, limits, TimeSpan.FromMinutes(5)));
        await Assert.That(granted.Count).IsEqualTo(totalJobs);

        var completions = new AllocationCompletionItem[totalJobs];
        for (int i = 0; i < totalJobs; i++)
        {
            var g = granted[i];
            completions[i] = new AllocationCompletionItem(
                g.Tenant,
                g.WorkId,
                g.Lease!.LeaseId,
                new AllocationOutcome(AllocationOutcomeKind.Succeeded, "digest-ref-0123456789abcdef"));
        }

        var (applied, completionUpdates, completionHotUpdates) = await InTransactionAsync(
            connection,
            async tx =>
            {
                var (updBefore, hotBefore) = await ReadXactIntentUpdatesAsync(connection, tx);
                var res = await this.allocator.CompleteBatchAsync(tx, completions);
                var (updAfter, hotAfter) = await ReadXactIntentUpdatesAsync(connection, tx);
                return (res, updAfter - updBefore, hotAfter - hotBefore);
            });
        await Assert.That(applied.Count).IsEqualTo(totalJobs);
        await Assert.That(completionUpdates).IsEqualTo(totalJobs);
        double hotRatio = (double)completionHotUpdates / completionUpdates;
        await Assert.That(hotRatio).IsGreaterThanOrEqualTo(0.90);

        await using var checkPhysical = new NpgsqlCommand("""
            SELECT
                (SELECT count(*) FROM bifrost_allocation.outcome WHERE tenant = 'tenant'),
                (SELECT count(*) FROM bifrost_allocation.open_work WHERE pool = $1)
            """, connection);
        checkPhysical.Parameters.AddWithValue(pool);
        await using var reader = await checkPhysical.ExecuteReaderAsync();
        await reader.ReadAsync();
        await Assert.That(reader.GetInt64(0)).IsEqualTo(0L);
        await Assert.That(reader.GetInt64(1)).IsEqualTo(0L);
    }

    [Test]
    public async Task OpenWorkReadersPerformZeroSequentialScansOfIntentAmongManyRetainedRows()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(CancellationToken.None);
        await using var dataSource = NpgsqlDataSource.Create(database.ConnectionString);
        await using var connection = await dataSource.OpenConnectionAsync();

        string pool = $"d5-open-{Guid.NewGuid():N}";
        string scopeName = $"scope-{pool}";
        const int retainedCount = 8000;
        var limits = new AllocationLimits
        {
            Pool = 64,
            PerTenant = 64,
            RelaxedPriority = new(4, 16),
            FairnessKey = new() { Pending = retainedCount + 64, Concurrency = 16 },
            ReceiptRetention = TimeSpan.FromHours(1),
        };
        var pendingLimits = new WorkflowPendingLimits { Pool = retainedCount + 64, PerTenant = retainedCount + 64 };
        var deadline = DateTimeOffset.UtcNow.AddHours(1);

        await InTransactionAsync(connection, async tx =>
        {
            await this.allocator.InitializeAsync(tx);
            await this.allocator.SetGenerationAsync(tx, "tenant", scopeName, 1);
            for (int i = 0; i < retainedCount; i++)
            {
                var req = new AllocationRequest("tenant", scopeName, 1, Guid.NewGuid(), pool, $"ret-{i}", "{\"p\":1}", deadline)
                {
                    FairnessKey = $"key-{i & 15}",
                };
                await this.allocator.RecordWorkflowIntentAsync(tx, req, pendingLimits, 0, limits);
            }

            return true;
        });

        await using (var dispatcher = new PostgresWorkDispatcher(
            dataSource,
            pool,
            limits,
            (_, _) => ValueTask.FromResult(Success),
            new PostgresWorkDispatcherOptions { WorkerCount = 8, PrefetchPerWorker = 7, MaxShardSessions = 2 }))
        {
            long drained = await dispatcher.DrainAsync();
            await Assert.That(drained).IsEqualTo(retainedCount);
        }

        Guid openInvocation = Guid.NewGuid();
        await InTransactionAsync(connection, async tx =>
        {
            var req = new AllocationRequest("tenant", scopeName, 1, openInvocation, pool, "long-running-open", "{\"open\":true}", deadline)
            {
                FairnessKey = "key-long",
            };
            await this.allocator.RecordWorkflowIntentAsync(tx, req, pendingLimits, 0, limits);
            return true;
        });

        var longOpen = await InTransactionAsync(
            connection,
            tx => this.allocator.GrantBatchAsync(tx, pool, 1, limits, TimeSpan.FromMilliseconds(20)));
        await Assert.That(longOpen.Count).IsEqualTo(1);
        await Task.Delay(40);

        await using (var analyze = new NpgsqlCommand("ANALYZE bifrost_allocation.intent; ANALYZE bifrost_allocation.open_work;", connection))
        {
            await analyze.ExecuteNonQueryAsync();
        }

        long seqScansInReaders = await InTransactionAsync(
            connection,
            async tx =>
            {
                var candidates = await PostgresAllocator.ReadSupervisionCandidatesAsync(tx, [pool], Guid.Empty, 16, CancellationToken.None);
                await Assert.That(candidates.Count).IsEqualTo(1);
                await Assert.That(candidates[0].WorkId).IsEqualTo(longOpen[0].WorkId);

                var extraGrants = await this.allocator.GrantBatchAsync(tx, pool, 4, limits, TimeSpan.FromMinutes(1));
                await Assert.That(extraGrants.Count).IsEqualTo(0);

                await using (var sweep = new NpgsqlCommand("SELECT bifrost_allocation.sweep_idle_key_turns($1, 64)", connection, tx))
                {
                    sweep.Parameters.AddWithValue(pool);
                    await sweep.ExecuteScalarAsync();
                }

                return await ReadXactIntentSeqScansAsync(connection, tx);
            });
        await Assert.That(seqScansInReaders).IsEqualTo(0L);
    }

    [Test]
    public async Task VirtualFirstOutcomePreservesReceiptReplayObservationDecisionAndForeignKeyMaterializationParity()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(CancellationToken.None);
        await using var dataSource = NpgsqlDataSource.Create(database.ConnectionString);
        await using var connection = await dataSource.OpenConnectionAsync();

        await InTransactionAsync(connection, async tx =>
        {
            await this.allocator.InitializeAsync(tx);
            await this.allocator.SetGenerationAsync(tx, "tenant", "scope-parity", 1);
            return true;
        });

        string pool = $"d5-parity-{Guid.NewGuid():N}";
        var limits = new AllocationLimits { Pool = 8, PerTenant = 8, FirstInFirstOut = true, ReceiptRetention = TimeSpan.FromHours(1) };
        var pendingLimits = new WorkflowPendingLimits { Pool = 32, PerTenant = 32 };
        var deadline = DateTimeOffset.UtcNow.AddHours(1);

        Guid invSuccess = Guid.NewGuid();
        Guid invReview = Guid.NewGuid();
        Guid invFk = Guid.NewGuid();
        await InTransactionAsync(connection, async tx =>
        {
            await this.allocator.RecordWorkflowIntentAsync(
                tx,
                new AllocationRequest("tenant", "scope-parity", 1, invSuccess, pool, "op-success", "{}", deadline),
                pendingLimits,
                0,
                limits);
            await this.allocator.RecordWorkflowIntentAsync(
                tx,
                new AllocationRequest("tenant", "scope-parity", 1, invReview, pool, "op-review", "{}", deadline),
                pendingLimits,
                0,
                limits);
            await this.allocator.RecordWorkflowIntentAsync(
                tx,
                new AllocationRequest("tenant", "scope-parity", 1, invFk, pool, "op-fk", "{}", deadline),
                pendingLimits,
                0,
                limits);
            return true;
        });

        var granted = await InTransactionAsync(
            connection,
            tx => this.allocator.GrantBatchAsync(tx, pool, 3, limits, TimeSpan.FromMinutes(5)));
        await Assert.That(granted.Count).IsEqualTo(3);

        var gSuccess = granted[0];
        var gReview = granted[1];
        var gFk = granted[2];

        var batchApplied = await InTransactionAsync(
            connection,
            tx => this.allocator.CompleteBatchAsync(
                tx,
                [
                    new AllocationCompletionItem("tenant", gSuccess.WorkId, gSuccess.Lease!.LeaseId, new AllocationOutcome(AllocationOutcomeKind.Succeeded, "res-1")),
                    new AllocationCompletionItem("tenant", gReview.WorkId, gReview.Lease!.LeaseId, new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: "hold")),
                    new AllocationCompletionItem("tenant", gFk.WorkId, gFk.Lease!.LeaseId, new AllocationOutcome(AllocationOutcomeKind.Succeeded, "res-fk")),
                ]));
        await Assert.That(batchApplied.Count).IsEqualTo(3);

        await Assert.That(await CountOutcomeRowsAsync(connection, gSuccess.WorkId)).IsEqualTo(0L);
        await Assert.That(await CountOutcomeRowsAsync(connection, gReview.WorkId)).IsEqualTo(0L);
        await Assert.That(await CountOutcomeRowsAsync(connection, gFk.WorkId)).IsEqualTo(0L);

        var observed = await InTransactionAsync(
            connection,
            tx => this.allocator.ObserveVisitAsync(tx, "tenant", "scope-parity", invSuccess));
        await Assert.That(observed).IsNotNull();
        await Assert.That(observed!.WorkId).IsEqualTo(gSuccess.WorkId);
        await Assert.That(observed.CurrentOutcome).IsNotNull();
        await Assert.That(observed.CurrentOutcome!.Revision).IsEqualTo(1L);
        await Assert.That(observed.CurrentOutcome.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Succeeded);
        await Assert.That(observed.CurrentOutcome.Outcome.ResultReference).IsEqualTo("res-1");

        var duplicateReplay = await InTransactionAsync(
            connection,
            tx => this.allocator.CompleteAsync(
                tx,
                "tenant",
                gSuccess.WorkId,
                gSuccess.Lease!.LeaseId,
                new AllocationOutcome(AllocationOutcomeKind.Succeeded, "res-1")));
        await Assert.That(duplicateReplay.Status).IsEqualTo(OutcomeStatus.Duplicate);
        await Assert.That(duplicateReplay.Receipt!.Revision).IsEqualTo(1L);
        await Assert.That(duplicateReplay.Receipt.Outcome.ResultReference).IsEqualTo("res-1");
        await Assert.That(await CountOutcomeRowsAsync(connection, gSuccess.WorkId)).IsEqualTo(0L);

        var decided = await InTransactionAsync(
            connection,
            tx => this.allocator.DecideAsync(
                tx,
                "tenant",
                gReview.WorkId,
                new AllocationDecision(
                    Guid.NewGuid(),
                    1,
                    "operator",
                    "approved",
                    new AllocationOutcome(AllocationOutcomeKind.Succeeded, "res-approved"))));
        await Assert.That(decided.Status).IsEqualTo(OutcomeStatus.Applied);
        await Assert.That(decided.Receipt!.Revision).IsEqualTo(2L);
        await Assert.That(await CountOutcomeRowsAsync(connection, gReview.WorkId)).IsEqualTo(2L);

        await InTransactionAsync(connection, async tx =>
        {
            await using var insertAttempt = new NpgsqlCommand("""
                INSERT INTO bifrost_allocation.attempt_event
                    (tenant, work_id, sequence, attempt, kind, recorded_at, lease_fingerprint, outcome_revision)
                VALUES
                    ('tenant', $1, 1, 1, 1, clock_timestamp(), sha256(uuid_send($2)), NULL),
                    ('tenant', $1, 2, 1, 3, clock_timestamp(), NULL, 1)
                """, connection, tx);
            insertAttempt.Parameters.AddWithValue(gFk.WorkId);
            insertAttempt.Parameters.AddWithValue(gFk.Lease!.LeaseId);
            await insertAttempt.ExecuteNonQueryAsync();
            return true;
        });
        await Assert.That(await CountOutcomeRowsAsync(connection, gFk.WorkId)).IsEqualTo(1L);
    }

    private static async Task<(long Updates, long HotUpdates)> ReadXactIntentUpdatesAsync(NpgsqlConnection connection, NpgsqlTransaction tx)
    {
        await using var cmd = new NpgsqlCommand("""
            SELECT coalesce(n_tup_upd, 0), coalesce(n_tup_hot_upd, 0)
            FROM pg_stat_xact_user_tables
            WHERE schemaname = 'bifrost_allocation' AND relname = 'intent';
            """, connection, tx);
        await using var reader = await cmd.ExecuteReaderAsync();
        await reader.ReadAsync();
        return (reader.GetInt64(0), reader.GetInt64(1));
    }

    private static async Task<long> ReadXactIntentSeqScansAsync(NpgsqlConnection connection, NpgsqlTransaction tx)
    {
        await using var cmd = new NpgsqlCommand("""
            SELECT coalesce(seq_scan, 0)
            FROM pg_stat_xact_user_tables
            WHERE schemaname = 'bifrost_allocation' AND relname = 'intent';
            """, connection, tx);
        return (long)(await cmd.ExecuteScalarAsync())!;
    }

    private static async Task<long> CountOutcomeRowsAsync(NpgsqlConnection connection, Guid workId)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*) FROM bifrost_allocation.outcome WHERE tenant = 'tenant' AND work_id = $1",
            connection);
        cmd.Parameters.AddWithValue(workId);
        return (long)(await cmd.ExecuteScalarAsync())!;
    }
}
