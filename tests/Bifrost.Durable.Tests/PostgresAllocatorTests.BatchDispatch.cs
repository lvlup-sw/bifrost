using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;

using Bifrost.Postgres;
using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using NpgsqlTypes;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    [Test]
    public async Task RelaxedDrawMatchesDotNetRandomAcrossFastBoundaryAndLargeSeeds()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;

        int[] stripeCounts = [2, 4, 16, 64, 1024];
        var seeds = Enumerable.Range(0, 256).Select(i => (long)i)
            .Concat(Enumerable.Range(161803395, 10).Select(i => (long)i))
            .Concat([2_500_000_000L, 9_876_543_210L, long.MaxValue >> 2])
            .ToArray();

        await using var cmd = new NpgsqlCommand("""
            SELECT s.pos, s.stripes, d.a, d.b, d.origin
            FROM unnest($1::bigint[]) AS p(pos)
            CROSS JOIN unnest($2::integer[]) AS c(stripes)
            CROSS JOIN LATERAL (SELECT p.pos, c.stripes) AS s
            CROSS JOIN LATERAL (
                SELECT trunc((((1559595546 + s.pos * 1121899819) % 2147483647)::float8 * (1.0::float8 / 2147483647.0::float8)) * s.stripes::float8)::integer AS a,
                       trunc((((1755192844 + s.pos * 630111683) % 2147483647)::float8 * (1.0::float8 / 2147483647.0::float8)) * s.stripes::float8)::integer AS b,
                       trunc((((1649316166 + s.pos * 1501065279) % 2147483647)::float8 * (1.0::float8 / 2147483647.0::float8)) * s.stripes::float8)::integer AS origin
                WHERE s.pos BETWEEN 0 AND 161803398
                UNION ALL
                SELECT slow.a, slow.b, slow.origin
                FROM bifrost_allocation.workflow_relaxed_draw_slow(s.pos, s.stripes) AS slow
                WHERE s.pos > 161803398
            ) AS d
            """, connection);
        PgParamBuilder.For(cmd.Parameters).Array(NpgsqlDbType.Bigint, PooledUnnestColumn<long>.WrapBorrowed(seeds));
        PgParamBuilder.For(cmd.Parameters).Array(NpgsqlDbType.Integer, PooledUnnestColumn<int>.WrapBorrowed(stripeCounts));

        int checkedCount = 0;
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            long pos = reader.GetInt64(0);
            int stripes = reader.GetInt32(1);
            int actualA = reader.GetInt32(2);
            int actualB = reader.GetInt32(3);
            int actualOrigin = reader.GetInt32(4);

            var rng = new Random(unchecked((int)(pos ^ (pos >> 32))));
            int expectedA = rng.Next(stripes);
            int expectedB = rng.Next(stripes);
            int expectedOrigin = rng.Next(stripes);

            await Assert.That((actualA, actualB, actualOrigin)).IsEqualTo((expectedA, expectedB, expectedOrigin));
            checkedCount++;
        }

        await Assert.That(checkedCount).IsEqualTo(seeds.Length * stripeCounts.Length);
    }

    [Test]
    [Arguments("fifo")]
    [Arguments("exact")]
    [Arguments("relaxed")]
    [Arguments("keyed")]
    [Arguments("keyed-exact")]
    [Arguments("keyed-relaxed")]
    public async Task GrantBatchMatchesSingleStepSelectionAcrossAllPolicies(string policy)
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;

        string runTag = Guid.NewGuid().ToString("N");
        string controlPool = $"ctrl-{policy}-{runTag}";
        string batchPool = $"batch-{policy}-{runTag}";
        AllocationLimits limits = policy switch
        {
            "fifo" => new() { Pool = 4, PerTenant = 2, FirstInFirstOut = true },
            "exact" => new() { Pool = 4, PerTenant = 2, VirtualPriority = new(TimeSpan.FromMilliseconds(50), TimeSpan.FromMilliseconds(50), PoolWide: true) },
            "relaxed" => new() { Pool = 4, PerTenant = 2, RelaxedPriority = new(4, 4) },
            "keyed" => new() { Pool = 4, PerTenant = 3, FairnessKey = new() { Pending = 32, Concurrency = 1 } },
            "keyed-exact" => new() { Pool = 4, PerTenant = 3, FairnessKey = new() { Pending = 32, Concurrency = 1 }, VirtualPriority = new(TimeSpan.FromMilliseconds(50), TimeSpan.FromMilliseconds(50)) },
            "keyed-relaxed" => new() { Pool = 4, PerTenant = 3, FairnessKey = new() { Pending = 32, Concurrency = 1 }, RelaxedPriority = new(4, 4) },
            _ => throw new ArgumentOutOfRangeException(nameof(policy)),
        };

        bool keyed = limits.FairnessKey is not null;
        bool usePriority = !limits.FirstInFirstOut && limits.VirtualPriority is null;
        var tenants = new[] { $"ta-{runTag}", $"tb-{runTag}", $"tc-{runTag}" };
        var keys = new[] { "k0", "k1", "k2", "k3" };
        var controlIds = Enumerable.Range(0, 24).Select(_ => Guid.NewGuid()).ToArray();
        var batchIds = Enumerable.Range(0, 24).Select(_ => Guid.NewGuid()).ToArray();
        var controlIndexById = controlIds.Select((id, idx) => (id, idx)).ToDictionary(x => x.id, x => x.idx);
        var batchIndexById = batchIds.Select((id, idx) => (id, idx)).ToDictionary(x => x.id, x => x.idx);
        var deadline = DateTimeOffset.UtcNow.AddMinutes(10);

        await SeedPoolAsync(controlPool, controlIds);
        await SeedPoolAsync(batchPool, batchIds);

        if (limits.VirtualPriority is not null)
        {
            for (int i = 0; i < controlIds.Length; i++)
            {
                await using var syncRanks = new NpgsqlCommand("""
                    UPDATE bifrost_allocation.workflow_pending AS b
                    SET virtual_time = c.virtual_time
                    FROM bifrost_allocation.workflow_pending AS c
                    WHERE b.pool = $1 AND b.invocation_id = $2
                      AND c.pool = $3 AND c.invocation_id = $4
                    """, connection);
                PgParamBuilder.For(syncRanks.Parameters)
                    .Text(batchPool)
                    .Uuid(batchIds[i])
                    .Text(controlPool)
                    .Uuid(controlIds[i]);
                await syncRanks.ExecuteNonQueryAsync();
            }
        }

        var controlOrder = new List<int>();
        while (true)
        {
            var wave = new List<(string Tenant, Guid InvocationId, Guid WorkId)>();
            await GrantControlWaveAsync(wave);

            if (wave.Count == 0)
            {
                break;
            }

            controlOrder.AddRange(wave.Select(w => controlIndexById[w.InvocationId]));
            await InTransactionAsync(connection, async tx =>
            {
                return await CompleteControlWaveAsync(wave, tx);
            });
        }

        await Assert.That(controlOrder.Count).IsEqualTo(controlIds.Length);

        var batchOrder = new List<int>();
        var current = await this.allocator.GrantBatchAsync(connection, batchPool, 4, limits, TimeSpan.FromMinutes(1));
        while (current.Count > 0)
        {
            batchOrder.AddRange(current.Select(g => batchIndexById[g.InvocationId]));
            var completions = current.Select(g =>
                new AllocationCompletionItem(g.Tenant, g.WorkId, (g.Lease ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId, Success)).ToArray();
            var handoff = await this.allocator.HandoffBatchAsync(
                connection, completions, batchPool, 4, limits, TimeSpan.FromMinutes(1));
            await Assert.That(handoff.Completed.Count).IsEqualTo(completions.Length);
            current = handoff.Granted;
        }

        if (limits.RelaxedPriority is null)
        {
            await Assert.That(batchOrder).IsEquivalentTo(controlOrder, TUnit.Assertions.Enums.CollectionOrdering.Matching);
        }
        else
        {
            await Assert.That(batchOrder.Distinct().Count()).IsEqualTo(batchIds.Length);
        }

        async Task SeedPoolAsync(string pool, Guid[] poolIds)
        {
            await InTransactionAsync(connection, async tx =>
            {
                for (int i = 0; i < poolIds.Length; i++)
                {
                    string tenant = tenants[i % tenants.Length];
                    string scope = $"scope-{pool}-{i}";
                    await this.allocator.SetGenerationAsync(tx, tenant, scope, 1);
                    var workClass = (i % 3) switch
                    {
                        0 => PoolWorkClass.Interactive,
                        1 => PoolWorkClass.Default,
                        _ => PoolWorkClass.Batch,
                    };
                    var req = new AllocationRequest(
                        tenant,
                        scope,
                        1,
                        poolIds[i],
                        pool,
                        $"op-{pool}-{i}",
                        $"{{\"index\":{i}}}",
                        deadline)
                    {
                        FairnessKey = keyed ? keys[i % keys.Length] : null,
                        WorkClass = limits.VirtualPriority is not null ? workClass : PoolWorkClass.Default,
                    };
                    int priority = usePriority ? (i * 7) % 11 : 0;
                    var status = await this.allocator.RecordWorkflowIntentAsync(tx, req, new() { Pool = 64, PerTenant = 64 }, priority, limits, default);
                    await Assert.That(status).IsEqualTo(IntentStatus.Recorded);
                }

                return true;
            });
        }

        async ValueTask GrantControlWaveAsync(List<(string Tenant, Guid InvocationId, Guid WorkId)> wave)
        {
            for (int slot = 0; slot < 4; slot++)
            {
                var step = await InTransactionAsync(connection, tx =>
                    this.allocator.GrantNextWorkflowAsync(tx, controlPool, limits, AuthorizeNative, default));
                if (step.Result.Status != AdmissionStatus.Accepted)
                {
                    break;
                }

                wave.Add(((step.Address ?? throw new InvalidOperationException("Expected non-null value.")).Tenant, step.ReceiptOrThrow(), (step.Result.Receipt ?? throw new InvalidOperationException("Expected non-null value.")).WorkId));
            }
        }

        async ValueTask<bool> CompleteControlWaveAsync(
            List<(string Tenant, Guid InvocationId, Guid WorkId)> wave,
            NpgsqlTransaction tx)
        {
            foreach (var item in wave)
            {
                var lease = await this.allocator.ClaimAsync(tx, item.Tenant, item.WorkId, TimeSpan.FromMinutes(1));
                await this.allocator.CompleteAsync(tx, item.Tenant, item.WorkId, (lease ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId, Success);
            }

            return true;
        }
    }

    /// <remarks>The happy path writes no attempt_event rows. The journal rebuilds the grant and the completion of each job.</remarks>
    [Test]
    [Arguments(-1)]
    [Arguments(0)]
    [Arguments(4)]
    public async Task WorkDispatcherDrainsKeyedRelaxedPoolAndPreservesFullAuditCensus(int prefetchPerWorker)
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;

        string label = prefetchPerWorker < 0 ? "default" : prefetchPerWorker.ToString(CultureInfo.InvariantCulture);
        string pool = $"disp-{label}-{Guid.NewGuid():N}";
        string scopeName = $"scope-{pool}";
        int window = prefetchPerWorker == 0 ? 4 : prefetchPerWorker < 0 ? 128 : 20;
        var limits = new AllocationLimits
        {
            Pool = window,
            PerTenant = window,
            FairnessKey = new() { Pending = 256, Concurrency = prefetchPerWorker == 0 ? 1 : prefetchPerWorker < 0 ? 16 : 4 },
            RelaxedPriority = new(4, 8),
        };

        const int totalJobs = 160;
        var deadline = DateTimeOffset.UtcNow.AddMinutes(10);
        await InTransactionAsync(connection, async tx =>
        {
            await this.allocator.SetGenerationAsync(tx, "tenant-a", scopeName, 1);
            await this.allocator.SetGenerationAsync(tx, "tenant-b", scopeName, 1);
            for (int i = 0; i < totalJobs; i++)
            {
                string tenant = (i & 1) == 0 ? "tenant-a" : "tenant-b";
                var req = new AllocationRequest(
                    tenant,
                    scopeName,
                    1,
                    Guid.NewGuid(),
                    pool,
                    $"op-{pool}-{i}",
                    $"{{\"job\":{i}}}",
                    deadline)
                {
                    FairnessKey = $"k{i % 8}",
                };
                var recorded = await this.allocator.RecordWorkflowIntentAsync(tx, req, new() { Pool = 256, PerTenant = 256 }, i % 5, limits, default);
                await Assert.That(recorded).IsEqualTo(IntentStatus.Recorded);
            }

            return true;
        });

        var seenInvocations = new ConcurrentBag<Guid>();
        PostgresWorkDispatcherOptions? dispatcherOptions = prefetchPerWorker < 0
            ? null
            : new PostgresWorkDispatcherOptions
            {
                WorkerCount = 4,
                PrefetchPerWorker = prefetchPerWorker,
                CompletionBatchSize = 32,
            };
        await using var dispatcher = new PostgresWorkDispatcher(
            dataSource,
            pool,
            limits,
            (grant, _) =>
            {
                seenInvocations.Add(grant.InvocationId);
                return ValueTask.FromResult(Success);
            },
            dispatcherOptions);

        long drained = await dispatcher.DrainAsync();
        await Assert.That(drained).IsEqualTo(totalJobs);
        await Assert.That(dispatcher.CompletedCount).IsEqualTo(totalJobs);
        await Assert.That(seenInvocations.Distinct().Count()).IsEqualTo(totalJobs);

        await using var census = new NpgsqlCommand("""
            SELECT
                (SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1),
                (SELECT count(*) FROM bifrost_allocation.workflow_key_turn WHERE pool = $1),
                (SELECT count(*) FROM bifrost_allocation.intent AS i
                 CROSS JOIN LATERAL bifrost_allocation.read_work_outcomes(i.tenant, i.work_id) AS o
                 WHERE i.pool = $1 AND i.work_id IS NOT NULL),
                (SELECT count(*) FROM bifrost_allocation.attempt_event AS a
                 JOIN bifrost_allocation.intent AS i USING (tenant, work_id) WHERE i.pool = $1),
                (SELECT count(*) FROM bifrost_allocation.work_history AS h
                 JOIN bifrost_allocation.intent AS i USING (tenant, work_id) WHERE i.pool = $1),
                (SELECT coalesce(sum(active_count), 0) FROM bifrost_allocation.pool_shard WHERE pool = $1),
                (SELECT coalesce(sum(active_count), 0) FROM bifrost_allocation.pool_shard_key WHERE pool = $1),
                (SELECT count(*) FROM bifrost_allocation.intent AS i
                 CROSS JOIN LATERAL bifrost_allocation.read_work_history(i.tenant, i.work_id) AS rh
                 WHERE i.pool = $1),
                (SELECT bool_and(substring(i.work_id::text FROM 15 FOR 1) = '7')
                 FROM bifrost_allocation.intent AS i WHERE i.pool = $1),
                (SELECT count(*) FROM bifrost_allocation.intent AS i
                 CROSS JOIN LATERAL bifrost_allocation.read_attempt_journal(i.tenant, i.work_id) AS j
                 CROSS JOIN LATERAL bifrost_allocation.read_work_outcomes(i.tenant, i.work_id) AS o
                 WHERE i.pool = $1 AND o.revision = 1
                   AND ((j.sequence = 1 AND j.attempt = 1 AND j.kind = 1 AND j.recorded_at = i.admitted_at
                         AND j.lease_fingerprint = sha256(uuid_send(o.lease_id)) AND j.outcome_revision IS NULL)
                     OR (j.sequence = 2 AND j.attempt = 1 AND j.kind = 3 AND j.recorded_at = o.recorded_at
                         AND j.lease_fingerprint IS NULL AND j.outcome_revision = 1))),
                (SELECT count(*) FROM bifrost_allocation.outcome AS o
                 JOIN bifrost_allocation.intent AS i USING (tenant, work_id) WHERE i.pool = $1),
                (SELECT count(*) FROM bifrost_allocation.open_work WHERE pool = $1)
            """, connection);
        PgParamBuilder.For(census.Parameters).Text(pool);
        await using var row = await census.ExecuteReaderAsync();
        await row.ReadAsync();
        await Assert.That(row.GetInt64(0)).IsEqualTo(0L);
        await Assert.That(row.GetInt64(1)).IsEqualTo(0L);
        await Assert.That(row.GetInt64(2)).IsEqualTo(totalJobs);
        await Assert.That(row.GetInt64(3)).IsEqualTo(0L);
        await Assert.That(row.GetInt64(4)).IsEqualTo(0L);
        await Assert.That(row.GetInt64(5)).IsEqualTo(0L);
        await Assert.That(row.GetInt64(6)).IsEqualTo(0L);
        await Assert.That(row.GetInt64(7)).IsEqualTo(totalJobs * 3L);
        await Assert.That(row.GetBoolean(8)).IsTrue();
        await Assert.That(row.GetInt64(9)).IsEqualTo(totalJobs * 2L);
        await Assert.That(row.GetInt64(10)).IsEqualTo(0L);
        await Assert.That(row.GetInt64(11)).IsEqualTo(0L);
    }

    [Test]
    public async Task ShardedRelaxedWorkDispatcherStealsSkewedStripesAndHonorsRunBudget()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;

        string pool = $"sharded-steal-{Guid.NewGuid():N}";
        string scopeName = $"scope-{pool}";
        var limits = new AllocationLimits
        {
            Pool = 32,
            PerTenant = 32,
            RelaxedPriority = new(4, 16),
        };

        const int totalJobs = 96;
        var deadline = DateTimeOffset.UtcNow.AddMinutes(10);
        await InTransactionAsync(connection, async tx =>
        {
            await this.allocator.SetGenerationAsync(tx, "tenant-sole", scopeName, 1);
            for (int i = 0; i < totalJobs; i++)
            {
                var req = new AllocationRequest(
                    "tenant-sole",
                    scopeName,
                    1,
                    Guid.NewGuid(),
                    pool,
                    $"op-{pool}-{i}",
                    $"{{\"job\":{i}}}",
                    deadline);
                var recorded = await this.allocator.RecordWorkflowIntentAsync(tx, req, new() { Pool = 256, PerTenant = 256 }, i % 8, limits, default);
                await Assert.That(recorded).IsEqualTo(IntentStatus.Recorded);
            }

            return true;
        });

        await using (var skew = new NpgsqlCommand(
            "UPDATE bifrost_allocation.workflow_pending SET dispatch_stripe = 0 WHERE pool = $1",
            connection))
        {
            PgParamBuilder.For(skew.Parameters).Text(pool);
            await skew.ExecuteNonQueryAsync();
        }

        await using var firstHalf = new PostgresWorkDispatcher(
            dataSource,
            pool,
            limits,
            (_, _) => ValueTask.FromResult(Success),
            new PostgresWorkDispatcherOptions
            {
                WorkerCount = 4,
                PrefetchPerWorker = 7,
                MaxShardSessions = 4,
                CompletionBatchSize = 16,
            });
        long partial = await firstHalf.RunUntilCompletedAsync(40);
        await Assert.That(partial).IsEqualTo(40L);

        await using var rest = new PostgresWorkDispatcher(
            dataSource,
            pool,
            limits,
            (_, _) => ValueTask.FromResult(Success),
            new PostgresWorkDispatcherOptions
            {
                WorkerCount = 4,
                PrefetchPerWorker = 7,
                MaxShardSessions = 4,
                CompletionBatchSize = 16,
            });
        long remaining = await rest.DrainAsync();
        await Assert.That(remaining).IsEqualTo(totalJobs - 40L);

        await using var verify = new NpgsqlCommand("""
            SELECT
                (SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1),
                (SELECT coalesce(sum(active_count), 0) FROM bifrost_allocation.pool_shard WHERE pool = $1),
                (SELECT count(*) FROM bifrost_allocation.intent AS i
                 CROSS JOIN LATERAL bifrost_allocation.read_work_outcomes(i.tenant, i.work_id) AS o
                 WHERE i.pool = $1 AND i.work_id IS NOT NULL)
            """, connection);
        PgParamBuilder.For(verify.Parameters).Text(pool);
        await using var reader = await verify.ExecuteReaderAsync();
        await reader.ReadAsync();
        await Assert.That(reader.GetInt64(0)).IsEqualTo(0L);
        await Assert.That(reader.GetInt64(1)).IsEqualTo(0L);
        await Assert.That(reader.GetInt64(2)).IsEqualTo(totalJobs);
    }

    /// <remarks>A lease-backed first outcome keeps the attempt journal virtual. A re-claim writes the virtual grant row before its own rows.</remarks>
    [Test]
    public async Task FastClaimHistoryMaterializesWhenReclaimedOrOperatorDecided()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;

        string pool = $"fast-claim-fallback-{Guid.NewGuid():N}";
        string scopeName = $"scope-{pool}";
        var limits = new AllocationLimits
        {
            Pool = 8,
            PerTenant = 8,
            RelaxedPriority = new(2, 4),
        };
        var deadline = DateTimeOffset.UtcNow.AddMinutes(10);

        await InTransactionAsync(connection, async tx =>
        {
            await this.allocator.SetGenerationAsync(tx, "tenant", scopeName, 1);
            for (int i = 0; i < 2; i++)
            {
                var req = new AllocationRequest("tenant", scopeName, 1, Guid.NewGuid(), pool, $"op-{i}", "{}", deadline);
                await Assert.That(await this.allocator.RecordWorkflowIntentAsync(tx, req, new() { Pool = 16, PerTenant = 16 }, 0, limits, default))
                    .IsEqualTo(IntentStatus.Recorded);
            }

            return true;
        });

        await ExecuteAsync(connection, null, "SET application_name = 'fast-worker'");
        var reviewGrants = await InTransactionAsync(
            connection,
            tx => this.allocator.GrantBatchAsync(tx, pool, 1, limits, TimeSpan.FromMinutes(1)));
        var expiringGrants = await InTransactionAsync(
            connection,
            tx => this.allocator.GrantBatchAsync(tx, pool, 1, limits, TimeSpan.FromMilliseconds(50)));
        await Assert.That(reviewGrants.Count).IsEqualTo(1);
        await Assert.That(expiringGrants.Count).IsEqualTo(1);

        Guid reviewWork = reviewGrants[0].WorkId;
        Guid expiredWork = expiringGrants[0].WorkId;
        await Assert.That(await ExecuteAsync(connection, null,
            "SELECT coalesce(cr.replica_name, i.last_claim_replica) FROM bifrost_allocation.intent i LEFT JOIN bifrost_allocation.claim_replica cr ON cr.replica_id = i.last_claim_replica_id WHERE i.work_id=$1 AND i.last_claim_at IS NOT NULL", reviewWork))
            .IsEqualTo("fast-worker");
        await ExecuteAsync(connection, null, "SET application_name = 'replacement-worker'");

        var reviewRes = await InTransactionAsync(
            connection,
            tx => this.allocator.CompleteAsync(
                tx,
                "tenant",
                reviewWork,
                reviewGrants[0].Lease!.LeaseId,
                new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: "needs-operator")));
        await Assert.That(reviewRes.Status).IsEqualTo(OutcomeStatus.Applied);

        var decideRes = await InTransactionAsync(
            connection,
            tx => this.allocator.DecideAsync(
                tx,
                "tenant",
                reviewWork,
                new AllocationDecision(
                    Guid.NewGuid(),
                    1,
                    "operator-1",
                    "approved",
                    new AllocationOutcome(AllocationOutcomeKind.Succeeded, "done"))));
        await Assert.That(decideRes.Status).IsEqualTo(OutcomeStatus.Applied);

        await Task.Delay(75);
        var reclaimed = await InTransactionAsync(
            connection,
            tx => this.allocator.ClaimAsync(tx, "tenant", expiredWork, TimeSpan.FromMinutes(1)));
        await Assert.That(reclaimed).IsNotNull();

        await Assert.That(await ExecuteAsync(connection, null,
            "SELECT coalesce(cr.replica_name, i.last_claim_replica) FROM bifrost_allocation.intent i LEFT JOIN bifrost_allocation.claim_replica cr ON cr.replica_id = i.last_claim_replica_id WHERE i.work_id=$1", expiredWork)).IsEqualTo("replacement-worker");
        var finishReclaimed = await InTransactionAsync(
            connection,
            tx => this.allocator.CompleteAsync(tx, "tenant", expiredWork, reclaimed!.LeaseId, Success));
        await Assert.That(finishReclaimed.Status).IsEqualTo(OutcomeStatus.Applied);

        await using var verifyExpired = new NpgsqlCommand(
            "SELECT array_agg(kind ORDER BY revision) FROM bifrost_allocation.read_work_history('tenant', $1)",
            connection);
        PgParamBuilder.For(verifyExpired.Parameters).Uuid(expiredWork);
        string[] expiredKinds = (string[])(await verifyExpired.ExecuteScalarAsync())!;
        await Assert.That(expiredKinds).IsEquivalentTo(["admitted", "lease-granted", "lease-expired", "lease-granted", "outcome"]);

        await using var verifyReview = new NpgsqlCommand(
            "SELECT array_agg(kind || ':' || (snapshot->>'state') ORDER BY revision) FROM bifrost_allocation.read_work_history('tenant', $1)",
            connection);
        PgParamBuilder.For(verifyReview.Parameters).Uuid(reviewWork);
        string[] reviewStates = (string[])(await verifyReview.ExecuteScalarAsync())!;
        await Assert.That(reviewStates).IsEquivalentTo(
        [
            "admitted:pending",
            "lease-granted:pending",
            "outcome:review-required",
            "outcome:succeeded",
        ]);

        await Assert.That(await ReadAttemptJournalAsync(connection, reviewWork, reviewGrants[0].Lease!.LeaseId))
            .IsEquivalentTo(["1:1:1:-:lease", "2:1:3:1:-"]);
        await Assert.That(await CountAttemptRowsAsync(connection, reviewWork)).IsEqualTo(0L);
        await Assert.That(await ReadAttemptJournalAsync(connection, expiredWork, expiringGrants[0].Lease!.LeaseId))
            .IsEquivalentTo(["1:1:1:-:lease", "2:1:2:-:-", "3:2:1:-:other", "4:2:3:1:-"]);
        await Assert.That(await CountAttemptRowsAsync(connection, expiredWork)).IsEqualTo(4L);
    }

    private static async Task<string[]> ReadAttemptJournalAsync(NpgsqlConnection connection, Guid workId, Guid firstLease)
    {
        await using var command = new NpgsqlCommand("""
            SELECT coalesce(array_agg(j.sequence || ':' || j.attempt || ':' || j.kind || ':' || coalesce(j.outcome_revision::text, '-') || ':'
                || CASE WHEN j.lease_fingerprint IS NULL THEN '-' WHEN j.lease_fingerprint = sha256(uuid_send($2)) THEN 'lease' ELSE 'other' END
                ORDER BY j.sequence), '{}')
            FROM bifrost_allocation.read_attempt_journal('tenant', $1) AS j
            """, connection);
        PgParamBuilder.For(command.Parameters)
            .Uuid(workId)
            .Uuid(firstLease);
        return (string[])((await command.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
    }

    private static async Task<long> CountAttemptRowsAsync(NpgsqlConnection connection, Guid workId)
    {
        await using var command = new NpgsqlCommand(
            "SELECT count(*) FROM bifrost_allocation.attempt_event WHERE tenant = 'tenant' AND work_id = $1", connection);
        PgParamBuilder.For(command.Parameters).Uuid(workId);
        return (long)((await command.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
    }

    /// <remarks>A short grant used to commit again and return no leases. One grant command is the claim.</remarks>
    [Test]
    public async Task KeyedExactDrainSkipsTheEmptyFollowUpGrant()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateMigratedAsync(CancellationToken.None);
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        string pool = $"empty-grant-{Guid.NewGuid():N}";
        string scopeName = $"scope-{pool}";
        var limits = new AllocationLimits
        {
            Pool = 128,
            PerTenant = 128,
            FairnessKey = new() { Pending = 256, Concurrency = 32 },
            VirtualPriority = new(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1)),
        };
        const int jobs = 64;
        var deadline = DateTimeOffset.UtcNow.AddHours(2);
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource))
        {
            var connection = connectionScope.Connection;
            await using (var setup = await connection.BeginTransactionAsync())
            {
                await this.allocator.InitializeAsync(setup);
                await FencedCommit.CommitOnceAsync(setup);
            }

            await InTransactionAsync(connection, async tx =>
            {
                return await ProcessAllocatorAsync(pool, scopeName, limits, deadline, tx);
            });
        }

        int grants = 0;
        int handoffs = 0;
        string databaseName = new NpgsqlConnectionStringBuilder(database.ConnectionString).Database!;
        using var activityListener = new ActivityListener
        {
            ShouldListenTo = static source => source.Name == "Npgsql",
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = activity =>
            {
                if (activity.GetTagItem("db.namespace") is not string ns ||
                    !string.Equals(ns, databaseName, StringComparison.Ordinal) ||
                    activity.GetTagItem("db.query.text") is not string query)
                {
                    return;
                }

                if (query.Contains("grant_workflow_batch", StringComparison.Ordinal))
                {
                    Interlocked.Increment(ref grants);
                }
                else if (query.Contains("handoff_workflow_batch", StringComparison.Ordinal))
                {
                    Interlocked.Increment(ref handoffs);
                }
            },
        };
        ActivitySource.AddActivityListener(activityListener);
        long drained;
        await using (var drainSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString))
        {
            await using var dispatcher = new PostgresWorkDispatcher(
                drainSource,
                pool,
                limits,
                (_, _) => ValueTask.FromResult(Success),
                new PostgresWorkDispatcherOptions
                {
                    WorkerCount = 4,
                    PrefetchPerWorker = 31,
                    MaxGrantBatchSize = 128,
                    CompletionBatchSize = 128,
                });
            drained = await dispatcher.DrainAsync();
        }

        await Assert.That(drained).IsEqualTo(jobs);

        await Assert.That(grants).IsEqualTo(1);
        await Assert.That(handoffs).IsGreaterThan(0);

        async ValueTask<bool> ProcessAllocatorAsync(
            string pool,
            string scopeName,
            AllocationLimits limits,
            DateTimeOffset deadline,
            NpgsqlTransaction tx)
        {
            await this.allocator.SetGenerationAsync(tx, "tenant", scopeName, 1);
            for (int i = 0; i < jobs; i++)
            {
                var request = new AllocationRequest(
                    "tenant",
                    scopeName,
                    1,
                    Guid.NewGuid(),
                    pool,
                    $"op-{pool}-{i}",
                    "{}",
                    deadline)
                {
                    FairnessKey = $"k{i % 8}",
                };
                var recorded = await this.allocator.RecordWorkflowIntentAsync(
                    tx, request, new WorkflowPendingLimits { Pool = jobs + 16, PerTenant = jobs + 16 }, 0, limits);
                await Assert.That(recorded).IsEqualTo(IntentStatus.Recorded);
            }

            return true;
        }
    }

    /// <remarks>
    /// Sets <c>PerTenant</c> below <c>Pool</c> so low-depth collapse stays off and two shard pumps remain active. Each
    /// shard holds one open anchor lease at its per-shard tenant cap for opposite tenants, forcing every wave onto the
    /// peer shard's stripe after the completing shard's own stripe comes up empty on handoff.
    /// </remarks>
    [Test]
    public async Task LowDepthShardedRelaxedNotifyWakeClaimsCrossStripeImmediatelyAfterEmptyOwnStripeHandoff()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateMigratedAsync(CancellationToken.None);
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        string pool = $"relaxed-lowdepth-{Guid.NewGuid():N}";
        string scopeName = $"scope-{pool}";
        var limits = new AllocationLimits
        {
            Pool = 4,
            PerTenant = 2,
            RelaxedPriority = new(4, 16),
        };
        var pendingLimits = new WorkflowPendingLimits { Pool = 256, PerTenant = 256 };
        var deadline = DateTimeOffset.UtcNow.AddHours(1);
        Guid anchorXId = Guid.NewGuid();

        await using (var connScope = await WorkflowConnectionScope.OpenAsync(dataSource))
        {
            var conn = connScope.Connection;
            await using var setup = await conn.BeginTransactionAsync();
            await this.allocator.InitializeAsync(setup);
            await this.allocator.SetGenerationAsync(setup, "tenant-x", scopeName, 1);
            await this.allocator.SetGenerationAsync(setup, "tenant-y", scopeName, 1);
            var anchorReq = new AllocationRequest("tenant-x", scopeName, 1, anchorXId, pool, "anchor-x", "{\"anchor\":\"x\"}", deadline);
            var anchorStatus = await this.allocator.RecordWorkflowIntentAsync(setup, anchorReq, pendingLimits, 0, limits);
            await Assert.That(anchorStatus).IsEqualTo(IntentStatus.Recorded);
            await FencedCommit.CommitOnceAsync(setup);
        }

        const int totalWaves = 12;
        var gatesByInvocation = new ConcurrentDictionary<Guid, (TaskCompletionSource<bool> Started, TaskCompletionSource<bool> Release)>();
        var anchorXStarted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseAnchorX = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        gatesByInvocation[anchorXId] = (anchorXStarted, releaseAnchorX);

        var initYIds = new[] { Guid.NewGuid(), Guid.NewGuid() };
        var initYStarted = new TaskCompletionSource<bool>[2];
        var releaseInitY = new TaskCompletionSource<bool>[2];
        for (int i = 0; i < 2; i++)
        {
            initYStarted[i] = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            releaseInitY[i] = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            gatesByInvocation[initYIds[i]] = (initYStarted[i], releaseInitY[i]);
        }

        var waveIds = new Guid[totalWaves];
        var waveStarted = new TaskCompletionSource<bool>[totalWaves];
        var releaseWave = new TaskCompletionSource<bool>[totalWaves];
        for (int i = 0; i < totalWaves; i++)
        {
            waveIds[i] = Guid.NewGuid();
            waveStarted[i] = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            releaseWave[i] = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            gatesByInvocation[waveIds[i]] = (waveStarted[i], releaseWave[i]);
        }

        using var timeoutCts = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        using var runCts = CancellationTokenSource.CreateLinkedTokenSource(timeoutCts.Token);

        await using var dispatcher = new PostgresWorkDispatcher(
            dataSource,
            pool,
            limits,
            async (grant, _) =>
            {
                if (gatesByInvocation.TryGetValue(grant.InvocationId, out var gate))
                {
                    gate.Started.TrySetResult(true);
                    await gate.Release.Task.WaitAsync(timeoutCts.Token);
                }

                return Success;
            },
            new PostgresWorkDispatcherOptions
            {
                WorkerCount = 4,
                PrefetchPerWorker = 0,
                MaxShardSessions = 2,
                CompletionFlushInterval = TimeSpan.FromMilliseconds(5),
                PollDelay = TimeSpan.FromSeconds(5),
            });

        await Assert.That(dispatcher.CanCollapseLowDepth(stopWhenDrained: false, shardCount: 2)).IsFalse();
        await dispatcher.WarmAsync(timeoutCts.Token);
        if (dispatcher.ActiveWakeNotifier is PostgresWakeNotifier wake)
        {
            await wake.WaitUntilListeningOrDisabledAsync(TimeSpan.FromSeconds(5), timeoutCts.Token);
        }

        Task<long> runTask = dispatcher.RunAsync(runCts.Token);
        long completed = 0;
        int crossShardTransitions = 0;
        var maxWaveLatency = TimeSpan.Zero;
        try
        {
            await using var producerScope = await WorkflowConnectionScope.OpenAsync(dataSource, timeoutCts.Token);
            var producer = producerScope.Connection;
            await anchorXStarted.Task.WaitAsync(timeoutCts.Token);
            int shardA = await ReadAssignedShardAsync(producer, "tenant-x", anchorXId, timeoutCts.Token);
            int shardB = 1 - shardA;
            int stripeA = await ReadShardStartStripeAsync(producer, pool, shardA, timeoutCts.Token);
            int stripeB = await ReadShardStartStripeAsync(producer, pool, shardB, timeoutCts.Token);
            await Assert.That(stripeA).IsNotEqualTo(stripeB);

            await using (var seedYTx = await producer.BeginTransactionAsync(timeoutCts.Token))
            {
                await SeedInitialTenantAsync(seedYTx);
            }

            await initYStarted[0].Task.WaitAsync(timeoutCts.Token);
            await initYStarted[1].Task.WaitAsync(timeoutCts.Token);
            int shardY0 = await ReadAssignedShardAsync(producer, "tenant-y", initYIds[0], timeoutCts.Token);
            int shardY1 = await ReadAssignedShardAsync(producer, "tenant-y", initYIds[1], timeoutCts.Token);
            await Assert.That(shardY0).IsNotEqualTo(shardY1);

            int releaseYOnShardA = shardY0 == shardA ? 0 : 1;
            releaseInitY[releaseYOnShardA].TrySetResult(true);
            await dispatcher.WaitForCompletedCountAsync(1, timeoutCts.Token);

            await this.RecordPinnedStripeWaveAsync(
                producer,
                "tenant-y",
                scopeName,
                pool,
                waveIds[0],
                0,
                stripeA,
                notify: true,
                pendingLimits,
                limits,
                deadline,
                timeoutCts.Token);
            await waveStarted[0].Task.WaitAsync(timeoutCts.Token);
            int previousShard = await ReadAssignedShardAsync(producer, "tenant-y", waveIds[0], timeoutCts.Token);
            await Assert.That(previousShard).IsEqualTo(shardA);

            await AlternateShardWavesAsync(producer, shardA, shardB, stripeA, stripeB, previousShard);

            releaseWave[totalWaves - 1].TrySetResult(true);
            releaseAnchorX.TrySetResult(true);
            releaseInitY[0].TrySetResult(true);
            releaseInitY[1].TrySetResult(true);
            await dispatcher.WaitForCompletedCountAsync(totalWaves + 3, timeoutCts.Token);
            await runCts.CancelAsync();
            completed = await runTask;
        }
        finally
        {
            releaseAnchorX.TrySetResult(true);
            releaseInitY[0].TrySetResult(true);
            releaseInitY[1].TrySetResult(true);
            for (int i = 0; i < totalWaves; i++)
            {
                releaseWave[i].TrySetResult(true);
            }

            await runCts.CancelAsync();
            try
            {
                await runTask;
            }
            catch (OperationCanceledException)
            {
            }
        }

        await Assert.That(completed).IsEqualTo(totalWaves + 3);
        await Assert.That(crossShardTransitions).IsEqualTo(totalWaves - 1);
        await Assert.That(dispatcher.LowDepthCollapses).IsEqualTo(0L);
        await Assert.That(dispatcher.LowDepthExpansions).IsEqualTo(0L);
        await Assert.That(maxWaveLatency).IsLessThan(TimeSpan.FromSeconds(1));

        async Task AlternateShardWavesAsync(NpgsqlConnection producer, int shardA, int shardB, int stripeA, int stripeB, int previousShard)
        {
            for (int w = 0; w < totalWaves - 1; w++)
            {
                bool nextOnShardB = (w % 2) == 0;
                string nextTenant = nextOnShardB ? "tenant-x" : "tenant-y";
                int expectedNextShard = nextOnShardB ? shardB : shardA;
                int targetStripe = nextOnShardB ? stripeB : stripeA;
                Stopwatch sw;

                if (nextOnShardB)
                {
                    await this.RecordPinnedStripeWaveAsync(
                        producer,
                        nextTenant,
                        scopeName,
                        pool,
                        waveIds[w + 1],
                        w + 1,
                        targetStripe,
                        notify: false,
                        pendingLimits,
                        limits,
                        deadline,
                        timeoutCts.Token);
                    sw = Stopwatch.StartNew();
                    releaseWave[w].TrySetResult(true);
                    await waveStarted[w + 1].Task.WaitAsync(timeoutCts.Token);
                    sw.Stop();
                }
                else
                {
                    releaseWave[w].TrySetResult(true);
                    await dispatcher.WaitForCompletedCountAsync(w + 2, timeoutCts.Token);
                    sw = Stopwatch.StartNew();
                    await this.RecordPinnedStripeWaveAsync(
                        producer,
                        nextTenant,
                        scopeName,
                        pool,
                        waveIds[w + 1],
                        w + 1,
                        targetStripe,
                        notify: true,
                        pendingLimits,
                        limits,
                        deadline,
                        timeoutCts.Token);
                    await waveStarted[w + 1].Task.WaitAsync(timeoutCts.Token);
                    sw.Stop();
                }

                if (sw.Elapsed > maxWaveLatency)
                {
                    maxWaveLatency = sw.Elapsed;
                }

                int claimedShard = await ReadAssignedShardAsync(producer, nextTenant, waveIds[w + 1], timeoutCts.Token);
                await Assert.That(claimedShard).IsEqualTo(expectedNextShard);
                if (claimedShard != previousShard)
                {
                    crossShardTransitions++;
                }

                previousShard = claimedShard;
            }
        }

        async ValueTask SeedInitialTenantAsync(NpgsqlTransaction seedYTx)
        {
            for (int i = 0; i < 2; i++)
            {
                var reqY = new AllocationRequest("tenant-y", scopeName, 1, initYIds[i], pool, $"init-y-{i}", $"{{\"init\":{i}}}", deadline);
                var statusY = await this.allocator.RecordWorkflowIntentAsync(seedYTx, reqY, pendingLimits, 0, limits, timeoutCts.Token);
                await Assert.That(statusY).IsEqualTo(IntentStatus.Recorded);
            }

            await PostgresWakeNotifier.NotifyInTransactionAsync(seedYTx, pool, timeoutCts.Token);
            await FencedCommit.CommitOnceAsync(seedYTx, timeoutCts.Token);
        }
    }

    private static async Task<int> ReadAssignedShardAsync(
        NpgsqlConnection connection,
        string tenant,
        Guid invocationId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT dispatch_shard::integer FROM bifrost_allocation.intent WHERE tenant = $1 AND invocation_id = $2",
            connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Uuid(invocationId);
        return (int)((await cmd.ExecuteScalarAsync(cancellationToken)) ?? throw new InvalidOperationException("Expected non-null value."));
    }

    private static async Task<int> ReadShardStartStripeAsync(
        NpgsqlConnection connection,
        string pool,
        int shard,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT stripe_start FROM bifrost_allocation.pool_shard WHERE pool = $1 AND shard = $2",
            connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(pool)
            .Int(shard);
        return (int)((await cmd.ExecuteScalarAsync(cancellationToken)) ?? throw new InvalidOperationException("Expected non-null value."));
    }

    private async Task RecordPinnedStripeWaveAsync(
        NpgsqlConnection connection,
        string tenant,
        string scopeName,
        string pool,
        Guid invocationId,
        int waveIndex,
        int targetStripe,
        bool notify,
        WorkflowPendingLimits pendingLimits,
        AllocationLimits limits,
        DateTimeOffset deadline,
        CancellationToken cancellationToken)
    {
        await using var tx = await connection.BeginTransactionAsync(cancellationToken);
        var nextReq = new AllocationRequest(tenant, scopeName, 1, invocationId, pool, $"wave-{waveIndex}", $"{{\"wave\":{waveIndex}}}", deadline);
        var status = await this.allocator.RecordWorkflowIntentAsync(tx, nextReq, pendingLimits, 0, limits, cancellationToken);
        await Assert.That(status).IsEqualTo(IntentStatus.Recorded);

        await using (var pin = new NpgsqlCommand(
            "UPDATE bifrost_allocation.workflow_pending SET dispatch_stripe = $1 WHERE tenant = $2 AND invocation_id = $3",
            connection,
            tx))
        {
            PgParamBuilder.For(pin.Parameters)
                .Int(targetStripe)
                .Text(tenant)
                .Uuid(invocationId);
            await Assert.That(await pin.ExecuteNonQueryAsync(cancellationToken)).IsEqualTo(1);
        }

        if (notify)
        {
            await PostgresWakeNotifier.NotifyInTransactionAsync(tx, pool, cancellationToken);
        }

        await FencedCommit.CommitOnceAsync(tx, cancellationToken);
    }
}

file static class AdmissionStepExtensions
{
    public static Guid ReceiptOrThrow(this (Bifrost.Execution.Continuation.DispatchAddress? Address, AdmissionResult Result) step) =>
        step.Result.Receipt?.InvocationId ?? throw new InvalidOperationException("Expected an accepted workflow receipt.");
}
