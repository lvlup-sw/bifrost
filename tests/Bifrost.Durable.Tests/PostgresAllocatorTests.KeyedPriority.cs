using System.Collections.Concurrent;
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
    public async Task RelaxedStripeUsesBestRankWhenHigherPriorityArrivesLater()
    {
        await using var database = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database);
        var connection = connectionScope.Connection;
        var batch = NewRequest() with { FairnessKey = "shared", WorkClass = PoolWorkClass.Batch };
        var interactive = batch with { InvocationId = Guid.NewGuid(), OperationKey = "interactive", WorkClass = PoolWorkClass.Interactive };
        var limits = new AllocationLimits
        {
            Pool = 1,
            PerTenant = 1,
            FairnessKey = new() { Pending = 2, Concurrency = 1 },
            RelaxedPriority = new(1, 1),
            VirtualPriority = new(TimeSpan.FromMinutes(1), TimeSpan.Zero),
        };
        await InTransactionAsync(connection, async tx =>
        {
            await this.allocator.SetGenerationAsync(tx, batch.Tenant, batch.Scope, batch.Generation);
            foreach (var request in new[] { batch, interactive })
            {
                var reserved = await this.allocator.RecordWorkflowIntentAsync(tx, request, new() { Pool = 2, PerTenant = 2 }, 0, limits, default);
                await Assert.That(reserved).IsEqualTo(IntentStatus.Recorded);
            }

            await Assert.That((await this.allocator.AdmitWorkflowAsync(tx, batch, limits, default)).Status).IsEqualTo(AdmissionStatus.Full);
            await Assert.That((await this.allocator.AdmitWorkflowAsync(tx, interactive, limits, default)).Status).IsEqualTo(AdmissionStatus.Accepted);
            return true;
        });
    }

    // Both probes select stripe one from a fresh pool's zero seed. The exact winner is on stripe zero
    // and the competing key has an even higher priority.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task KeyTurnPrecedesExactOrSampledPriority(bool relaxed)
    {
        await using var database = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database);
        var connection = connectionScope.Connection;
        var pool = Guid.NewGuid().ToString("N");
        var limits = new AllocationLimits
        {
            Pool = 64,
            PerTenant = 64,
            FairnessKey = new() { Pending = 64, Concurrency = 64 },
            RelaxedPriority = relaxed ? new(1, 2) : null,
        };
        var topology = new RelaxedDispatchTopology(1, 2);

        var firstInStripe = new Dictionary<int, AllocationRequest>();
        await InTransactionAsync(connection, async tx =>
        {
            while (firstInStripe.Count < 2)
            {
                var item = await Reserve("first", 0);
                int stripe = topology.GetStripe(item.Position);
                if (firstInStripe.TryAdd(stripe, item.Request) && stripe == 0)
                {
                    await ExecuteAsync(connection, tx, """
                        UPDATE bifrost_allocation.workflow_pending SET priority = 10
                        WHERE tenant = $1 AND invocation_id = $2
                        """, item.Request.Tenant, item.Request.InvocationId);
                }
            }

            var other = (await Reserve("other", 100)).Request;
            var expected = firstInStripe[relaxed ? 1 : 0];
            var remaining = firstInStripe[relaxed ? 0 : 1];
            await Assert.That(await Admit(other)).IsEqualTo(AdmissionStatus.Full);
            await Assert.That(await Admit(remaining)).IsEqualTo(AdmissionStatus.Full);
            await Assert.That(await Admit(expected)).IsEqualTo(AdmissionStatus.Accepted);
            await Assert.That(await Admit(expected)).IsEqualTo(AdmissionStatus.Duplicate);
            await Assert.That(await Admit(remaining)).IsEqualTo(AdmissionStatus.Full);
            await Assert.That(await Admit(other)).IsEqualTo(AdmissionStatus.Accepted);
            return true;

            async Task<(AllocationRequest Request, long Position)> Reserve(string key, int priority)
            {
                var request = NewRequest() with { Tenant = pool, Pool = pool, Scope = Guid.NewGuid().ToString("N"), FairnessKey = key };
                await this.allocator.SetGenerationAsync(tx, request.Tenant, request.Scope, request.Generation);
                var status = await this.allocator.RecordWorkflowIntentAsync(tx, request, new() { Pool = 64, PerTenant = 64 }, priority, limits, default);
                await Assert.That(status).IsEqualTo(IntentStatus.Recorded);
                long position = (long)(await ExecuteAsync(connection, tx, """
                    SELECT position FROM bifrost_allocation.workflow_pending WHERE tenant = $1 AND invocation_id = $2
                    """, pool, request.InvocationId))!;
                return (request, position);
            }

            async Task<AdmissionStatus> Admit(AllocationRequest request) =>
                (await this.allocator.AdmitWorkflowAsync(tx, request, limits, default)).Status;
        });
    }

    [Test]
    public async Task ShardedKeyedRelaxedFastTransitions_ZeroOpenWorkAndHistoryWrites_DrainsCountersToZero()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;

        string pool = $"keyed-fast-{Guid.NewGuid():N}";
        string scope = $"scope-{pool}";
        var limits = new AllocationLimits
        {
            Pool = 128,
            PerTenant = 128,
            FairnessKey = new() { Pending = 512, Concurrency = 32 },
            RelaxedPriority = new(4, 16),
        };

        const int totalJobs = 160;
        var deadline = DateTimeOffset.UtcNow.AddMinutes(10);
        await InTransactionAsync(connection, async tx =>
        {
            await this.allocator.SetGenerationAsync(tx, "tenant-sole", scope, 1);
            for (int i = 0; i < totalJobs; i++)
            {
                var req = new AllocationRequest(
                    "tenant-sole",
                    scope,
                    1,
                    Guid.NewGuid(),
                    pool,
                    string.Create(CultureInfo.InvariantCulture, $"op-{pool}-{i}"),
                    string.Create(CultureInfo.InvariantCulture, $"{{\"job\":{i}}}"),
                    deadline)
                {
                    FairnessKey = string.Create(CultureInfo.InvariantCulture, $"k{i % 8}"),
                };
                var recorded = await this.allocator.RecordWorkflowIntentAsync(
                    tx, req, new() { Pool = 512, PerTenant = 512 }, i % 4, limits, default);
                await Assert.That(recorded).IsEqualTo(IntentStatus.Recorded);
            }

            return true;
        });

        await using (var ensure = new NpgsqlCommand(PostgresAllocator.EnsurePoolShardsSql, connection))
        {
            PgParamBuilder.For(ensure.Parameters)
                .Text(pool)
                .Int(2)
                .Int(limits.Pool)
                .Int(limits.PerTenant)
                .Int(limits.FairnessKey!.Concurrency)
                .Int(limits.FairnessKey.Pending)
                .Text(limits.OrderingIdentity)
                .Int(RelaxedDispatchTopology.AlgorithmVersion)
                .Int(4)
                .Bool(true)
                .Int(16);
            int actualShards = (int)((await ensure.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
            await Assert.That(actualShards).IsEqualTo(2);
        }

        await SkewPendingAcrossOuterStripesAsync(connection, pool);

        var shard0Leases = new List<(string Tenant, Guid WorkId, Guid LeaseId)>();
        var shard1Leases = new List<(string Tenant, Guid WorkId, Guid LeaseId)>();

        await using (var txGrant = await connection.BeginTransactionAsync())
        {
            shard0Leases.AddRange(await GrantKeyedShardInTxAsync(connection, txGrant, pool, shard: 0, wanted: 32, keyCap: 16));
            shard1Leases.AddRange(await GrantKeyedShardInTxAsync(connection, txGrant, pool, shard: 1, wanted: 32, keyCap: 16));
            long xactWrites = await ReadXactOpenWorkAndHistoryWritesAsync(connection, txGrant);
            await Assert.That(xactWrites).IsEqualTo(0L);
            await FencedCommit.CommitOnceAsync(txGrant);
        }

        await Assert.That(shard0Leases.Count + shard1Leases.Count).IsEqualTo(64);

        var handoffBatch = shard0Leases.GetRange(0, 16);
        shard0Leases.RemoveRange(0, 16);
        var handoffReplacementLeases = new List<(string Tenant, Guid WorkId, Guid LeaseId)>();

        await using (var txHandoff = await connection.BeginTransactionAsync())
        {
            await HandleProcessForAsync(connection, pool, handoffBatch, handoffReplacementLeases, txHandoff);
        }

        shard0Leases.AddRange(handoffReplacementLeases);

        await using (var txComplete = await connection.BeginTransactionAsync())
        {
            await using (var shardComplete = new NpgsqlCommand(
                """
                SELECT count(*)::integer
                FROM bifrost_allocation.complete_relaxed_shard_batch(
                    $1, $2, $3,
                    array_fill(1::smallint, ARRAY[cardinality($1)]),
                    array_fill('res'::text, ARRAY[cardinality($1)]),
                    array_fill(''::text, ARRAY[cardinality($1)]),
                    $4)
                """,
                connection,
                txComplete))
            {
                await ProcessForAsync(pool, shard0Leases, shardComplete);
            }

            var generalCompletions = shard1Leases
                .Select(static x => new AllocationCompletionItem(x.Tenant, x.WorkId, x.LeaseId, Success))
                .ToArray();
            var appliedGeneral = await this.allocator.CompleteBatchAsync(txComplete, generalCompletions);
            await Assert.That(appliedGeneral.Count).IsEqualTo(shard1Leases.Count);

            long xactWrites = await ReadXactOpenWorkAndHistoryWritesAsync(connection, txComplete);
            await Assert.That(xactWrites).IsEqualTo(0L);
            await FencedCommit.CommitOnceAsync(txComplete);
        }

        var handled = new ConcurrentDictionary<Guid, int>();
        await using var dispatcher = new PostgresWorkDispatcher(
            dataSource,
            pool,
            limits,
            (grant, _) =>
            {
                handled.AddOrUpdate(grant.InvocationId, 1, static (_, n) => n + 1);
                return ValueTask.FromResult(Success);
            },
            new PostgresWorkDispatcherOptions
            {
                WorkerCount = 8,
                PrefetchPerWorker = 7,
                MaxShardSessions = 2,
                CompletionBatchSize = 32,
            });
        long drained = await dispatcher.DrainAsync();
        await Assert.That(drained).IsEqualTo(totalJobs - 80L);
        await Assert.That(handled.Count).IsEqualTo(totalJobs - 80);

        await using var census = new NpgsqlCommand(
            """
            SELECT
                (SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1),
                (SELECT count(*) FROM bifrost_allocation.open_work WHERE pool = $1),
                (SELECT count(*) FROM bifrost_allocation.work_history AS h
                 JOIN bifrost_allocation.intent AS i USING (tenant, work_id) WHERE i.pool = $1),
                (SELECT count(*) FROM bifrost_allocation.shard_held_work WHERE pool = $1),
                (SELECT coalesce(sum(active_count), 0) FROM bifrost_allocation.pool_shard WHERE pool = $1),
                (SELECT coalesce(sum(active_count), 0) FROM bifrost_allocation.pool_shard_key WHERE pool = $1),
                (SELECT count(*) FROM bifrost_allocation.intent AS i
                 CROSS JOIN LATERAL bifrost_allocation.read_work_outcomes(i.tenant, i.work_id) AS o
                 WHERE i.pool = $1 AND i.work_id IS NOT NULL)
            """,
            connection);
        PgParamBuilder.For(census.Parameters).Text(pool);
        await using var row = await census.ExecuteReaderAsync();
        await row.ReadAsync();
        await Assert.That(row.GetInt64(0)).IsEqualTo(0L);
        await Assert.That(row.GetInt64(1)).IsEqualTo(0L);
        await Assert.That(row.GetInt64(2)).IsEqualTo(0L);
        await Assert.That(row.GetInt64(3)).IsEqualTo(0L);
        await Assert.That(row.GetInt64(4)).IsEqualTo(0L);
        await Assert.That(row.GetInt64(5)).IsEqualTo(0L);
        await Assert.That(row.GetInt64(6)).IsEqualTo((long)totalJobs);

        static async ValueTask ProcessForAsync(
            string pool,
            List<(string Tenant, Guid WorkId, Guid LeaseId)> shard0Leases,
            NpgsqlCommand shardComplete)
        {
            PgParamBuilder.For(shardComplete.Parameters).TextArray(shard0Leases.Select(static x => x.Tenant).ToArray());
            PgParamBuilder.For(shardComplete.Parameters).Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(shard0Leases.Select(static x => x.WorkId).ToArray()));
            PgParamBuilder.For(shardComplete.Parameters).Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(shard0Leases.Select(static x => x.LeaseId).ToArray()));
            PgParamBuilder.For(shardComplete.Parameters).Text(pool);
            int completedShard0 = (int)((await shardComplete.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
            await Assert.That(completedShard0).IsEqualTo(shard0Leases.Count);
        }

        static async ValueTask HandleProcessForAsync(
            NpgsqlConnection connection,
            string pool,
            List<(string Tenant, Guid WorkId, Guid LeaseId)> handoffBatch,
            List<(string Tenant, Guid WorkId, Guid LeaseId)> handoffReplacementLeases,
            NpgsqlTransaction txHandoff)
        {
            await using var cmd = new NpgsqlCommand(
                """
                SELECT finished, tenant, work_id, lease_id
                FROM bifrost_allocation.handoff_relaxed_shard_batch(
                    $1, $2, $3,
                    array_fill(1::smallint, ARRAY[cardinality($1)]),
                    array_fill('res'::text, ARRAY[cardinality($1)]),
                    array_fill(''::text, ARRAY[cardinality($1)]),
                    $4, 0, 16, false, 16, interval '0', NULL::interval, true, interval '5 minutes')
                """,
                connection,
                txHandoff);
            PgParamBuilder.For(cmd.Parameters).TextArray(handoffBatch.Select(static x => x.Tenant).ToArray());
            PgParamBuilder.For(cmd.Parameters).Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(handoffBatch.Select(static x => x.WorkId).ToArray()));
            PgParamBuilder.For(cmd.Parameters).Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(handoffBatch.Select(static x => x.LeaseId).ToArray()));
            PgParamBuilder.For(cmd.Parameters).Text(pool);
            int finishedCount = 0;
            await using (var reader = await cmd.ExecuteReaderAsync())
            {
                while (await reader.ReadAsync())
                {
                    CheckGetBoolean(handoffReplacementLeases, ref finishedCount, reader);
                }
            }

            await Assert.That(finishedCount).IsEqualTo(16);
            await Assert.That(handoffReplacementLeases.Count).IsEqualTo(16);
            long xactWrites = await ReadXactOpenWorkAndHistoryWritesAsync(connection, txHandoff);
            await Assert.That(xactWrites).IsEqualTo(0L);
            await FencedCommit.CommitOnceAsync(txHandoff);

            static void CheckGetBoolean(
                List<(string Tenant, Guid WorkId, Guid LeaseId)> handoffReplacementLeases,
                ref int finishedCount,
                NpgsqlDataReader reader)
            {
                if (reader.GetBoolean(0))
                {
                    finishedCount++;
                }
                else
                {
                    handoffReplacementLeases.Add((reader.GetString(1), reader.GetGuid(2), reader.GetGuid(3)));
                }
            }
        }
    }

    private static async Task<List<(string Tenant, Guid WorkId, Guid LeaseId)>> GrantKeyedShardInTxAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        string pool,
        int shard,
        int wanted,
        int keyCap)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT tenant, work_id, lease_id
            FROM bifrost_allocation.grant_relaxed_shard_batch(
                $1, $2, $3, $4, interval '0', NULL::interval, true, interval '5 minutes')
            """,
            connection,
            transaction);
        PgParamBuilder.For(cmd.Parameters)
            .Text(pool)
            .Int(shard)
            .Int(wanted)
            .Int(keyCap);
        var list = new List<(string, Guid, Guid)>();
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            list.Add((reader.GetString(0), reader.GetGuid(1), reader.GetGuid(2)));
        }

        return list;
    }

    private static async Task<long> ReadXactOpenWorkAndHistoryWritesAsync(NpgsqlConnection connection, NpgsqlTransaction transaction)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT coalesce(sum(n_tup_ins + n_tup_upd + n_tup_del), 0)::bigint
            FROM pg_stat_xact_user_tables
            WHERE schemaname = 'bifrost_allocation'
              AND relname IN ('open_work', 'work_history')
            """,
            connection,
            transaction);
        return (long)((await cmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
    }
}
