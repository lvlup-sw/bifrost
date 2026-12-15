using Npgsql;

using NpgsqlTypes;

using Bifrost.Durable.Allocation;

using TUnit.Core;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    /// <remarks>
    /// <para>
    /// PostgreSQL caches the plans of the relaxed shard functions, and of the foreign-key checks they fire, for the
    /// life of a backend. A plan built while a table is a few pages long is a sequential scan, and a cached generic plan
    /// keeps scanning after the table has grown: a 20,000-job drain fell from about 12,500 to about 3,500 jobs/s when
    /// the <c>attempt_event_outcome</c> check was planned against an <c>outcome</c> table of 200 rows.
    /// </para>
    /// <para>
    /// Making a sequential scan the cheapest path stands in for that small-table moment, whatever this shared
    /// database holds. The backend is new, so every plan, the foreign-key checks included, is built under these costs.
    /// The functions must still reach <c>outcome</c>, <c>intent</c> and <c>attempt_event</c> only by index.
    /// </para>
    /// </remarks>
    [Test]
    [Arguments("Relaxed")]
    [Arguments("KeyedRelaxed")]
    public async Task RelaxedShardFunctionsNeverPlanSequentialScansOfKeyedTables(string policy)
    {
        await using var dataSource = await this.StartAsync();
        await using var connection = await dataSource.OpenConnectionAsync();
        string pool = $"plan-{policy.ToLowerInvariant()}-{Guid.NewGuid():N}";
        var limits = WarmLimits(policy);
        await this.SeedWarmPoolAsync(connection, pool, limits, 32, keyed: policy.StartsWith("Keyed", StringComparison.Ordinal));

        await using (var setup = new PostgresWorkDispatcher(
            dataSource,
            pool,
            limits,
            (_, _) => ValueTask.FromResult(Success),
            new PostgresWorkDispatcherOptions { MaxShardSessions = 1 }))
        {
            await setup.WarmAsync();
        }

        var builder = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(DatabaseVariable)) { Pooling = false };
        await using var fresh = new NpgsqlConnection(builder.ConnectionString);
        await fresh.OpenAsync();
        await using var tx = await fresh.BeginTransactionAsync();
        await ExecuteInTransactionAsync(fresh, tx, "SET LOCAL random_page_cost = 1000000");
        var before = await ReadSequentialScansAsync(fresh, tx);

        int keyCap = limits.FairnessKey?.Concurrency ?? 0;
        var granted = await GrantRelaxedAsync(fresh, tx, pool, wanted: 16, keyCap);
        await Assert.That(granted.Count).IsEqualTo(16);

        await using (var handoff = new NpgsqlCommand(PostgresAllocator.HandoffRelaxedShardSql, fresh, tx))
        {
            AddCompletions(handoff, granted.GetRange(0, 8));
            handoff.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
            handoff.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 0 });
            handoff.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 8 });
            handoff.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = false });
            AddRelaxedPolicy(handoff, keyCap);
            int finished = 0;
            await using var reader = await handoff.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                finished += reader.GetBoolean(0) ? 1 : 0;
            }

            await Assert.That(finished).IsEqualTo(8);
        }

        await using (var complete = new NpgsqlCommand(PostgresAllocator.CompleteRelaxedShardSql, fresh, tx))
        {
            AddCompletions(complete, granted.GetRange(8, 8));
            complete.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
            int finished = 0;
            await using var reader = await complete.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                finished++;
            }

            await Assert.That(finished).IsEqualTo(8);
        }

        var after = await ReadSequentialScansAsync(fresh, tx);
        await tx.RollbackAsync();

        string[] scanned = ((string[])["outcome", "intent", "attempt_event"])
            .Where(table => after.GetValueOrDefault(table) > before.GetValueOrDefault(table))
            .Select(table => $"{table} x{after.GetValueOrDefault(table) - before.GetValueOrDefault(table)}")
            .ToArray();
        await Assert.That(scanned).IsEmpty();
    }

    /// <remarks>
    /// An index scan can still visit the entire tenant if the planner probes (tenant, NULL)
    /// for each new work ID. Measure this transaction's heap fetches, including trigger work.
    /// </remarks>
    [Test]
    public async Task RelaxedHandoffLooksUpTheStripeFrontByInvocation()
    {
        await using var dataSource = await this.StartAsync();
        await using var seed = await dataSource.OpenConnectionAsync();
        string pool = $"plan-front-{Guid.NewGuid():N}";
        var limits = WarmLimits("Relaxed");
        await this.SeedWarmPoolAsync(seed, pool, limits, 512, keyed: false);
        await using var dispatcher = new PostgresWorkDispatcher(
            dataSource, pool, limits, (_, _) => ValueTask.FromResult(Success),
            new PostgresWorkDispatcherOptions { MaxShardSessions = 1 });
        await dispatcher.WarmAsync();

        var builder = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(DatabaseVariable)) { Pooling = false };
        await using var connection = new NpgsqlConnection(builder.ConnectionString);
        await connection.OpenAsync();
        await using var tx = await connection.BeginTransactionAsync();
        await ExecuteInTransactionAsync(connection, tx, "SET LOCAL plan_cache_mode = force_generic_plan");
        var granted = await GrantRelaxedAsync(connection, tx, pool, wanted: 16, keyCap: 0);
        await Assert.That(granted.Count).IsEqualTo(16);
        await using var handoff = new NpgsqlCommand(PostgresAllocator.HandoffRelaxedShardSql, connection, tx);
        AddCompletions(handoff, granted);
        handoff.Parameters.AddWithValue(pool);
        handoff.Parameters.AddWithValue(0);
        handoff.Parameters.AddWithValue(16);
        handoff.Parameters.AddWithValue(false);
        AddRelaxedPolicy(handoff, keyCap: 0);
        int replacements = 0;
        await using (var reader = await handoff.ExecuteReaderAsync())
        {
            while (await reader.ReadAsync())
            {
                replacements += reader.GetBoolean(0) ? 0 : 1;
            }
        }

        await Assert.That(replacements).IsEqualTo(16);
        await using var read = new NpgsqlCommand(
            """
            SELECT sum(idx_tup_fetch + seq_tup_read)::bigint FROM pg_stat_xact_user_tables
            WHERE schemaname = 'bifrost_allocation' AND relname IN ('intent', 'workflow_pending')
            """, connection, tx);
        await Assert.That((long)(await read.ExecuteScalarAsync())!).IsLessThan(512L);
        await tx.RollbackAsync();
    }

    private static async Task<List<(string Tenant, Guid WorkId, Guid LeaseId)>> GrantRelaxedAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction tx,
        string pool,
        int wanted,
        int keyCap)
    {
        await using var grant = new NpgsqlCommand(PostgresAllocator.GrantRelaxedShardSql, connection, tx);
        grant.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
        grant.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 0 });
        grant.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = wanted });
        AddRelaxedPolicy(grant, keyCap);
        var granted = new List<(string, Guid, Guid)>();
        await using var reader = await grant.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            granted.Add((reader.GetString(0), reader.GetGuid(2), reader.GetGuid(4)));
        }

        return granted;
    }

    private static void AddRelaxedPolicy(NpgsqlCommand command, int keyCap)
    {
        command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = keyCap });
        command.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = TimeSpan.Zero });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = true });
        command.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = TimeSpan.FromMinutes(5) });
    }

    private static void AddCompletions(NpgsqlCommand command, List<(string Tenant, Guid WorkId, Guid LeaseId)> completions)
    {
        command.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = completions.Select(c => c.Tenant).ToArray() });
        command.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = completions.Select(c => c.WorkId).ToArray() });
        command.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = completions.Select(c => c.LeaseId).ToArray() });
        command.Parameters.Add(new NpgsqlParameter<short[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Smallint, TypedValue = completions.Select(_ => (short)1).ToArray() });
        command.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = completions.Select(_ => "immutable/result").ToArray() });
        command.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = completions.Select(_ => string.Empty).ToArray() });
    }

    /// <remarks>pg_stat_xact_user_tables counts this backend's scans in the open transaction, foreign-key checks included.</remarks>
    private static async Task<Dictionary<string, long>> ReadSequentialScansAsync(NpgsqlConnection connection, NpgsqlTransaction tx)
    {
        await using var read = new NpgsqlCommand(
            "SELECT relname::text, seq_scan FROM pg_stat_xact_user_tables WHERE schemaname = 'bifrost_allocation'",
            connection,
            tx);
        var scans = new Dictionary<string, long>(StringComparer.Ordinal);
        await using var reader = await read.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            scans[reader.GetString(0)] = reader.GetInt64(1);
        }

        return scans;
    }

    private static async Task ExecuteInTransactionAsync(NpgsqlConnection connection, NpgsqlTransaction tx, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection, tx);
        await command.ExecuteNonQueryAsync();
    }
}
