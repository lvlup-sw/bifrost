using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Schema;
using Npgsql;
using NpgsqlTypes;
using TUnit.Core;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    /// <summary>Keep the pending version visible so completion cannot depend on opportunistic pruning after grant.</summary>
    [Test]
    public async Task CompletionUpdatesOnIntentExecuteAsHotUpdatesAbovePointNineRatio()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(CancellationToken.None);
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;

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

        await using var observerScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var observer = observerScope.Connection;
        await using var snapshot = await observer.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead);
        const string pending = "SELECT count(*) FROM bifrost_allocation.intent WHERE pool = $1 AND work_id IS NULL";
        await Assert.That(await ExecuteAsync(observer, snapshot, pending, pool)).IsEqualTo((long)totalJobs);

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
        await Assert.That(await ExecuteAsync(observer, snapshot, pending, pool)).IsEqualTo((long)totalJobs);
        await FencedCommit.CommitOnceAsync(snapshot);
        double hotRatio = (double)completionHotUpdates / completionUpdates;
        await Assert.That(hotRatio).IsGreaterThanOrEqualTo(0.90);

        await using var checkPhysical = new NpgsqlCommand("""
            SELECT
                (SELECT count(*) FROM bifrost_allocation.outcome WHERE tenant = 'tenant'),
                (SELECT count(*) FROM bifrost_allocation.open_work WHERE pool = $1)
            """, connection);
        PgParamBuilder.For(checkPhysical.Parameters).Text(pool);
        await using var reader = await checkPhysical.ExecuteReaderAsync();
        await reader.ReadAsync();
        await Assert.That(reader.GetInt64(0)).IsEqualTo(0L);
        await Assert.That(reader.GetInt64(1)).IsEqualTo(0L);
    }

    /// <remarks>
    /// Keep two expired carriers at the start and one healthy lease at the end.
    /// At 160 jobs both expired leases are beyond the first 128 work IDs.
    /// </remarks>
    [Test]
    [Arguments(32)]
    [Arguments(160)]
    public async Task SupervisionFindsOlderExpiredFastCarriersPastNewerCompletedAndLeasedWork(int batchSize)
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(CancellationToken.None);
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        string pool = $"supervise-{Guid.NewGuid():N}";
        var limits = new AllocationLimits { Pool = batchSize, PerTenant = batchSize, FirstInFirstOut = true };
        var pending = new WorkflowPendingLimits { Pool = batchSize, PerTenant = batchSize };
        var deadline = DateTimeOffset.UtcNow.AddHours(1);

        var grants = await InTransactionAsync(connection, async tx =>
        {
            await this.allocator.InitializeAsync(tx);
            await this.allocator.SetGenerationAsync(tx, "tenant", pool, 1);
            for (int i = 0; i < batchSize; i++)
            {
                var request = new AllocationRequest("tenant", pool, 1, Guid.CreateVersion7(), pool, $"work-{i}", "{}", deadline);
                await this.allocator.RecordWorkflowIntentAsync(tx, request, pending, 0, limits);
            }

            var first = await this.allocator.GrantBatchAsync(tx, pool, batchSize / 2, limits, TimeSpan.FromMinutes(5));
            var second = await this.allocator.GrantBatchAsync(tx, pool, batchSize / 2, limits, TimeSpan.FromMinutes(5));
            return first.Concat(second).OrderBy(g => g.WorkId).ToArray();
        });
        await Assert.That(grants.Length).IsEqualTo(batchSize);

        var completed = grants[2..^1].Select(g => new AllocationCompletionItem(
            "tenant", g.WorkId, g.Lease!.LeaseId, Success)).ToArray();
        await InTransactionAsync(connection, tx => this.allocator.CompleteBatchAsync(tx, completed));
        await using (var expire = new NpgsqlCommand(
            "UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE pool = $1 AND work_id = ANY($2)", connection))
        {
            PgParamBuilder.For(expire.Parameters).Text(pool);
            PgParamBuilder.For(expire.Parameters).Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(new[] { grants[0].WorkId, grants[1].WorkId }));
            await Assert.That(await expire.ExecuteNonQueryAsync()).IsEqualTo(2);
        }

        await Assert.That(await ReadPoolTenantActiveCountAsync(connection, pool, "tenant")).IsEqualTo(3);
        var pages = new List<int[]>();
        Guid after = Guid.Empty;
        for (int i = 0; i < 2; i++)
        {
            var page = await InTransactionAsync(
                connection, tx => PostgresAllocator.ReadSupervisionCandidatesAsync(tx, [pool], after, 1, CancellationToken.None));
            await Assert.That(page.Count).IsEqualTo(1);
            await Assert.That(page[0].WorkId).IsEqualTo(grants[i].WorkId);
            after = page[0].WorkId;
            if (RuntimeObservations.Directory is null)
            {
                continue;
            }

            var id = after;
            var lease = await InTransactionAsync(connection, tx => this.allocator.ClaimAsync(tx, "tenant", id, TimeSpan.FromMinutes(1)));
            await Assert.That(lease).IsNotNull();
            await Assert.That(lease!.LeaseId).IsNotEqualTo(grants[i].Lease!.LeaseId);
            var result = await InTransactionAsync(connection, tx => this.allocator.CompleteAsync(tx, "tenant", id, lease.LeaseId, Success));
            await Assert.That(result.Status).IsEqualTo(OutcomeStatus.Applied);
            pages.Add([Array.FindIndex(grants, grant => grant.WorkId == id), await OccupiedAsync(connection, pool)]);
        }

        var end = await InTransactionAsync(
            connection, tx => PostgresAllocator.ReadSupervisionCandidatesAsync(tx, [pool], after, 1, CancellationToken.None));
        await Assert.That(end.Count).IsEqualTo(0);
        if (RuntimeObservations.Directory is null)
        {
            return;
        }

        pages.Add([end.Count, await OccupiedAsync(connection, pool)]);
        RuntimeObservations.Save($"reclaim{batchSize}", pages);
    }

    [Test]
    public async Task OpenWorkReadersPerformZeroSequentialScansOfIntentAmongManyRetainedRows()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(CancellationToken.None);
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;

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
            tx => this.allocator.GrantBatchAsync(tx, pool, 1, limits, TimeSpan.FromMinutes(1)));
        await Assert.That(longOpen.Count).IsEqualTo(1);
        await using (var expire = new NpgsqlCommand(
            "UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE tenant = $1 AND work_id = $2",
            connection))
        {
            PgParamBuilder.For(expire.Parameters)
                .Text(longOpen[0].Tenant)
                .Uuid(longOpen[0].WorkId);
            await Assert.That(await expire.ExecuteNonQueryAsync()).IsEqualTo(1);
        }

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
                    PgParamBuilder.For(sweep.Parameters).Text(pool);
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
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;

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
                    new AllocationCompletionItem("tenant", gSuccess.WorkId, (gSuccess.Lease ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId, new AllocationOutcome(AllocationOutcomeKind.Succeeded, "res-1")),
                    new AllocationCompletionItem("tenant", gReview.WorkId, (gReview.Lease ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId, new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: "hold")),
                    new AllocationCompletionItem("tenant", gFk.WorkId, (gFk.Lease ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId, new AllocationOutcome(AllocationOutcomeKind.Succeeded, "res-fk")),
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
                (gSuccess.Lease ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId,
                new AllocationOutcome(AllocationOutcomeKind.Succeeded, "res-1")));
        await Assert.That(duplicateReplay.Status).IsEqualTo(OutcomeStatus.Duplicate);
        await Assert.That((duplicateReplay.Receipt ?? throw new InvalidOperationException("Expected non-null value.")).Revision).IsEqualTo(1L);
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
        await Assert.That(TestValue.Required(decided.Receipt).Revision).IsEqualTo(2L);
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
            PgParamBuilder.For(insertAttempt.Parameters)
                .Uuid(gFk.WorkId)
                .Uuid((gFk.Lease ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId);
            await insertAttempt.ExecuteNonQueryAsync();
            return true;
        });
        await Assert.That(await CountOutcomeRowsAsync(connection, gFk.WorkId)).IsEqualTo(1L);
    }

    [Test]
    public async Task UnkeyedFifoTwoPhaseGrantsCompletionsHandoffsAndSupervisionPerformZeroOpenWorkWritesWithExactPoolCounters()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(CancellationToken.None);
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;

        string pool = $"d2-fifo-zero-open-{Guid.NewGuid():N}";
        string scopeName = $"scope-{pool}";
        var limits = new AllocationLimits { Pool = 16, PerTenant = 10, FirstInFirstOut = true };
        var pendingLimits = new WorkflowPendingLimits { Pool = 128, PerTenant = 128 };
        var deadline = DateTimeOffset.UtcNow.AddHours(1);

        await InTransactionAsync(connection, async tx =>
        {
            await this.allocator.InitializeAsync(tx);
            await this.allocator.SetGenerationAsync(tx, "tenant-a", scopeName, 1);
            await this.allocator.SetGenerationAsync(tx, "tenant-b", scopeName, 1);
            for (int i = 0; i < 6; i++)
            {
                var req = new AllocationRequest("tenant-a", scopeName, 1, Guid.CreateVersion7(), pool, $"op-a-{i}", "{\"k\":1}", deadline);
                var status = await this.allocator.RecordWorkflowIntentAsync(tx, req, pendingLimits, 0, limits);
                await Assert.That(status).IsEqualTo(IntentStatus.Recorded);
            }

            return true;
        });

        long openInsertsInGrants = 0;
        long openDeletesInGrants = 0;
        var claimedA = (await InTransactionAsync(connection, async tx =>
        {
            var (ins0, del0) = await ReadXactOpenWorkWritesAsync(connection, tx);
            var res = await this.allocator.GrantBatchAsync(tx, pool, 6, limits, TimeSpan.FromMinutes(5));
            var (ins1, del1) = await ReadXactOpenWorkWritesAsync(connection, tx);
            openInsertsInGrants += ins1 - ins0;
            openDeletesInGrants += del1 - del0;
            return res;
        })).ToArray();

        await InTransactionAsync(connection, async tx =>
        {
            for (int i = 0; i < 4; i++)
            {
                var req = new AllocationRequest("tenant-b", scopeName, 1, Guid.CreateVersion7(), pool, $"op-b-{i}", "{\"k\":2}", deadline);
                var status = await this.allocator.RecordWorkflowIntentAsync(tx, req, pendingLimits, 0, limits);
                await Assert.That(status).IsEqualTo(IntentStatus.Recorded);
            }

            return true;
        });

        var claimedB = (await InTransactionAsync(connection, async tx =>
        {
            var (ins0, del0) = await ReadXactOpenWorkWritesAsync(connection, tx);
            var res = await this.allocator.GrantBatchAsync(tx, pool, 4, limits, TimeSpan.FromMilliseconds(40));
            var (ins1, del1) = await ReadXactOpenWorkWritesAsync(connection, tx);
            openInsertsInGrants += ins1 - ins0;
            openDeletesInGrants += del1 - del0;
            return res;
        })).ToArray();

        await Assert.That(claimedA.Length).IsEqualTo(6);
        await Assert.That(claimedB.Length).IsEqualTo(4);
        await Assert.That(openInsertsInGrants).IsEqualTo(0L);
        await Assert.That(openDeletesInGrants).IsEqualTo(0L);
        await Assert.That(await CountOpenWorkRowsForPoolAsync(connection, pool)).IsEqualTo(0L);
        await Assert.That(await ReadPoolActiveCountAsync(connection, pool)).IsEqualTo(10);
        await Assert.That(await ReadPoolTenantActiveCountAsync(connection, pool, "tenant-a")).IsEqualTo(6);
        await Assert.That(await ReadPoolTenantActiveCountAsync(connection, pool, "tenant-b")).IsEqualTo(4);

        await InTransactionAsync(connection, async tx =>
        {
            for (int i = 0; i < 3; i++)
            {
                var pendingReq = new AllocationRequest("tenant-a", scopeName, 1, Guid.CreateVersion7(), pool, $"op-pend-{i}", "{\"p\":1}", deadline);
                var status = await this.allocator.RecordWorkflowIntentAsync(tx, pendingReq, pendingLimits, 0, limits);
                await Assert.That(status).IsEqualTo(IntentStatus.Recorded);
            }

            return true;
        });

        var handoffCompletions = new AllocationCompletionItem[3];
        for (int i = 0; i < 3; i++)
        {
            handoffCompletions[i] = new AllocationCompletionItem(
                "tenant-a",
                claimedA[i].WorkId,
                (claimedA[i].Lease ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId,
                new AllocationOutcome(AllocationOutcomeKind.Succeeded, "{\"ok\":true}"));
        }

        var (handoffRes, openInsHandoff, openDelHandoff) = await InTransactionAsync(connection, async tx =>
        {
            var (ins0, del0) = await ReadXactOpenWorkWritesAsync(connection, tx);
            var res = await this.allocator.HandoffBatchAsync(
                tx,
                handoffCompletions,
                pool,
                maxGrants: 3,
                limits,
                TimeSpan.FromMinutes(5));
            var (ins1, del1) = await ReadXactOpenWorkWritesAsync(connection, tx);
            return (res, ins1 - ins0, del1 - del0);
        });
        await Assert.That(handoffRes.Completed.Count).IsEqualTo(3);
        await Assert.That(handoffRes.Granted.Count).IsEqualTo(3);
        await Assert.That(openInsHandoff).IsEqualTo(0L);
        await Assert.That(openDelHandoff).IsEqualTo(0L);
        await Assert.That(await ReadPoolActiveCountAsync(connection, pool)).IsEqualTo(10);
        await Assert.That(await ReadPoolTenantActiveCountAsync(connection, pool, "tenant-a")).IsEqualTo(6);

        await Task.Delay(70);
        var supervisionCandidates = await InTransactionAsync(
            connection,
            tx => PostgresAllocator.ReadSupervisionCandidatesAsync(tx, [pool], Guid.Empty, 16, CancellationToken.None));
        await Assert.That(supervisionCandidates.Count).IsEqualTo(4);

        var expiredBByWork = claimedB.ToDictionary(g => g.WorkId, g => (g.Lease ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId);
        foreach (var cand in supervisionCandidates)
        {
            var staleOutcome = await InTransactionAsync(
                connection,
                tx => this.allocator.CompleteAsync(
                    tx,
                    cand.Address.Tenant,
                    cand.WorkId,
                    expiredBByWork[cand.WorkId],
                    new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "StaleAttempt")));
            await Assert.That(staleOutcome.Status).IsEqualTo(OutcomeStatus.Stale);

            var reclaimed = await InTransactionAsync(
                connection,
                tx => this.allocator.ClaimAsync(tx, cand.Address.Tenant, cand.WorkId, TimeSpan.FromMinutes(5)));
            await Assert.That(reclaimed is not null).IsTrue();

            var expiredOutcome = await InTransactionAsync(
                connection,
                tx => this.allocator.CompleteAsync(
                    tx,
                    cand.Address.Tenant,
                    cand.WorkId,
                    TestValue.Required(reclaimed).LeaseId,
                    new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "ExpiredSupervised")));
            await Assert.That(expiredOutcome.Status).IsEqualTo(OutcomeStatus.Applied);
        }

        await Assert.That(await ReadPoolActiveCountAsync(connection, pool)).IsEqualTo(6);
        await Assert.That(await ReadPoolTenantActiveCountAsync(connection, pool, "tenant-b")).IsEqualTo(0);

        var remainingA = new List<AllocationCompletionItem>(6);
        for (int i = 3; i < 6; i++)
        {
            remainingA.Add(new AllocationCompletionItem(
                "tenant-a",
                claimedA[i].WorkId,
                (claimedA[i].Lease ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId,
                new AllocationOutcome(AllocationOutcomeKind.Succeeded, "{}")));
        }

        for (int i = 0; i < 3; i++)
        {
            remainingA.Add(new AllocationCompletionItem(
                "tenant-a",
                handoffRes.Granted[i].WorkId,
                (handoffRes.Granted[i].Lease ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId,
                new AllocationOutcome(AllocationOutcomeKind.Succeeded, "{}")));
        }

        var (doneItems, openInsComplete, openDelComplete) = await InTransactionAsync(connection, async tx =>
        {
            var (ins0, del0) = await ReadXactOpenWorkWritesAsync(connection, tx);
            var applied = await this.allocator.CompleteBatchAsync(tx, remainingA);
            var (ins1, del1) = await ReadXactOpenWorkWritesAsync(connection, tx);
            return (applied, ins1 - ins0, del1 - del0);
        });

        await Assert.That(doneItems.Count).IsEqualTo(6);
        await Assert.That(openInsComplete).IsEqualTo(0L);
        await Assert.That(openDelComplete).IsEqualTo(0L);
        await Assert.That(await CountOpenWorkRowsForPoolAsync(connection, pool)).IsEqualTo(0L);
        await Assert.That(await ReadPoolActiveCountAsync(connection, pool)).IsEqualTo(0);
        await Assert.That(await ReadPoolTenantActiveCountAsync(connection, pool, "tenant-a")).IsEqualTo(0);
        await Assert.That(await ReadPoolTenantActiveCountAsync(connection, pool, "tenant-b")).IsEqualTo(0);
    }

    [Test]
    public async Task SchemaMigratorUpgradesFreshV400AndV410FixturesToMigration0040WithZeroShapeDrift()
    {
        string target = SchemaMigrator.CurrentTarget("allocator");

        await using (var freshDb = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(CancellationToken.None))
        await using (var freshConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(freshDb.ConnectionString))
        {
            var freshConn = freshConnScope.Connection;
            await using var tx = await freshConn.BeginTransactionAsync();
            var applied = await SchemaMigrator.ApplyAsync("allocator", target, tx, CancellationToken.None);
            await Assert.That(applied.Target).IsEqualTo(target);
            var currentPlan = await SchemaMigrator.PlanAsync("allocator", tx, CancellationToken.None);
            await Assert.That(currentPlan.State).IsEqualTo("current");
            await FencedCommit.CommitOnceAsync(tx);
        }

        string v4FixturePath = Path.Combine(
            AppContext.BaseDirectory,
            "..",
            "..",
            "..",
            "Fixtures",
            "SchemaV4",
            "v4.0.0.sql");
        string v4Sql = await File.ReadAllTextAsync(Path.GetFullPath(v4FixturePath));

        await using (var v40Db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(CancellationToken.None))
        await using (var v40ConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(v40Db.ConnectionString))
        {
            var v40Conn = v40ConnScope.Connection;
            await ExecutePgDumpScriptAsync(v40Conn, v4Sql);

            await using var tx = await v40Conn.BeginTransactionAsync();
            var prePlan = await SchemaMigrator.PlanAsync("allocator", tx, CancellationToken.None);
            await Assert.That(prePlan.State).IsEqualTo("rename");
            await SchemaMigrator.ApplyAsync("allocator", target, tx, CancellationToken.None);
            var postPlan = await SchemaMigrator.PlanAsync("allocator", tx, CancellationToken.None);
            await Assert.That(postPlan.State).IsEqualTo("current");
            await FencedCommit.CommitOnceAsync(tx);
        }

        await using (var v41Db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(CancellationToken.None))
        await using (var v41ConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(v41Db.ConnectionString))
        {
            var v41Conn = v41ConnScope.Connection;
            await using (var tx31 = await v41Conn.BeginTransactionAsync())
            {
                await ProcessSchemaMigratorAsync(v41Conn, tx31);
            }

            await using (var tx40 = await v41Conn.BeginTransactionAsync())
            {
                await SchemaMigrator.ApplyAsync("allocator", target, tx40, CancellationToken.None);
                var plan40 = await SchemaMigrator.PlanAsync("allocator", tx40, CancellationToken.None);
                await Assert.That(plan40.State).IsEqualTo("current");
                await FencedCommit.CommitOnceAsync(tx40);
            }

            await Assert.That(await ReadPoolActiveCountAsync(v41Conn, "pool-upg")).IsEqualTo(1);
            await Assert.That(await ReadPoolTenantActiveCountAsync(v41Conn, "pool-upg", "tenant-upg")).IsEqualTo(1);
            await Assert.That(await CountOpenWorkRowsForPoolAsync(v41Conn, "pool-upg")).IsEqualTo(1L);
        }

        static async ValueTask ProcessSchemaMigratorAsync(NpgsqlConnection v41Conn, NpgsqlTransaction tx31)
        {
            await SchemaMigrator.ApplyAsync("allocator", "20261204000031_ResidentKeyTurns", tx31, CancellationToken.None);
            await using (var seedMeta = new NpgsqlCommand("""
                INSERT INTO bifrost_allocation.generation (tenant, scope, generation) VALUES ('tenant-upg', 'scope-upg', 1);
                INSERT INTO bifrost_allocation.pool (pool, workflow_capacity, workflow_tenant_capacity) VALUES ('pool-upg', 32, 32);
                """, v41Conn, tx31))
            {
                await seedMeta.ExecuteNonQueryAsync();
            }

            await using var seedActive = new NpgsqlCommand("""
                INSERT INTO bifrost_allocation.intent
                    (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline,
                     work_id, admitted_at, lease_id, lease_expires_at, fast_claim, fast_lease_id, fairness_key)
                VALUES
                    ('tenant-upg', $1, 'scope-upg', 1, 'pool-upg', 'op-fast-1', decode(repeat('11', 32), 'hex'), '{}', now() + interval '1 hour',
                     $2, now(), $3, now() + interval '5 minutes', true, $3, NULL),
                    ('tenant-upg', $4, 'scope-upg', 1, 'pool-upg', 'op-keyed-1', decode(repeat('22', 32), 'hex'), '{}', now() + interval '1 hour',
                     $5, now(), $6, now() + interval '5 minutes', true, $6, 'fk-1')
                """, v41Conn, tx31);
            PgParamBuilder.For(seedActive.Parameters)
                .Uuid(Guid.CreateVersion7())
                .Uuid(Guid.CreateVersion7())
                .Uuid(Guid.CreateVersion7())
                .Uuid(Guid.CreateVersion7())
                .Uuid(Guid.CreateVersion7())
                .Uuid(Guid.CreateVersion7());
            await seedActive.ExecuteNonQueryAsync();
            await FencedCommit.CommitOnceAsync(tx31);
        }
    }

    private static async Task<(long Inserts, long Deletes)> ReadXactOpenWorkWritesAsync(NpgsqlConnection connection, NpgsqlTransaction tx)
    {
        await using var cmd = new NpgsqlCommand("""
            SELECT coalesce(n_tup_ins, 0), coalesce(n_tup_del, 0)
            FROM pg_stat_xact_user_tables
            WHERE schemaname = 'bifrost_allocation' AND relname = 'open_work';
            """, connection, tx);
        await using var reader = await cmd.ExecuteReaderAsync();
        if (!await reader.ReadAsync())
        {
            return (0L, 0L);
        }

        return (reader.GetInt64(0), reader.GetInt64(1));
    }

    private static async Task<long> CountOpenWorkRowsForPoolAsync(NpgsqlConnection connection, string pool)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*) FROM bifrost_allocation.open_work WHERE pool = $1",
            connection);
        PgParamBuilder.For(cmd.Parameters).Text(pool);
        return (long)((await cmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
    }

    private static async Task<int> ReadPoolActiveCountAsync(NpgsqlConnection connection, string pool)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT coalesce((SELECT active_count FROM bifrost_allocation.pool WHERE pool = $1), 0)",
            connection);
        PgParamBuilder.For(cmd.Parameters).Text(pool);
        return (int)((await cmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
    }

    private static async Task<int> ReadPoolTenantActiveCountAsync(NpgsqlConnection connection, string pool, string tenant)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT coalesce((SELECT active_count FROM bifrost_allocation.pool_tenant_active WHERE pool = $1 AND tenant = $2), 0)",
            connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(pool)
            .Text(tenant);
        return (int)((await cmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
    }

    private static async Task ExecutePgDumpScriptAsync(NpgsqlConnection connection, string dumpSql)
    {
        var sqlBatch = new System.Text.StringBuilder();
        using var reader = new StringReader(dumpSql);
        string? line;
        while ((line = await reader.ReadLineAsync()) is not null)
        {
            if (line.StartsWith("COPY ", StringComparison.Ordinal) && line.EndsWith(" FROM stdin;", StringComparison.Ordinal))
            {
                await ExecutePreCmdAsync(connection, sqlBatch);

                await using var importer = await connection.BeginTextImportAsync(line);
                while ((line = await reader.ReadLineAsync()) is not null && !string.Equals(line, "\\.", StringComparison.Ordinal))
                {
                    await importer.WriteLineAsync(line);
                }

                continue;
            }

            if (line.StartsWith('\\'))
            {
                continue;
            }

            sqlBatch.AppendLine(line);
        }

        if (!(sqlBatch.Length > 0))
        {
            return;
        }

        await using var postCmd = new NpgsqlCommand(sqlBatch.ToString(), connection);
        await postCmd.ExecuteNonQueryAsync();

        static async ValueTask ExecutePreCmdAsync(NpgsqlConnection connection, System.Text.StringBuilder sqlBatch)
        {
            if (!(sqlBatch.Length > 0))
            {
                return;
            }

            await using var preCmd = new NpgsqlCommand(sqlBatch.ToString(), connection);
            await preCmd.ExecuteNonQueryAsync();
            sqlBatch.Clear();
        }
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
        return (long)((await cmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
    }

    private static async Task<long> CountOutcomeRowsAsync(NpgsqlConnection connection, Guid workId)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*) FROM bifrost_allocation.outcome WHERE tenant = 'tenant' AND work_id = $1",
            connection);
        PgParamBuilder.For(cmd.Parameters).Uuid(workId);
        return (long)((await cmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
    }
}
