using System.Text;
using Bifrost.Postgres;
using Npgsql;

using NpgsqlTypes;

using Bifrost.Durable.Allocation;

using TUnit.Core;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    private static readonly AllocationLimits FifoClaimLimits = new() { Pool = 64, PerTenant = 64, FirstInFirstOut = true };

    /// <remarks>
    /// The planner cannot see that every pending row has an unadmitted intent. Beside a history of finished intents
    /// it estimates that few pending rows qualify, and a claim that joins before it orders can then sort the whole
    /// backlog. Check the entire locking scan, including the lookup past a blocked head.
    /// </remarks>
    [Test]
    public async Task FifoClaimStreamsTheOrderedIndexBesideFinishedHistory()
    {
        await using var setup = await this.StartAsync();
        string history = $"fifo-history-{Guid.NewGuid():N}";
        string pool = $"fifo-window-{Guid.NewGuid():N}";
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(setup))
        {
            var connection = connectionScope.Connection;
            await this.SeedFifoRowsAsync(connection, history, 2048, delayed: _ => false);
            await ExecuteAsync(connection, null, """
                WITH finished AS (
                    DELETE FROM bifrost_allocation.workflow_pending WHERE pool = $1 RETURNING tenant, invocation_id
                )
                UPDATE bifrost_allocation.intent AS i
                SET admitted_at = clock_timestamp(),
                    work_id = gen_random_uuid(),
                    fast_claim = true,
                    fast_lease_id = gen_random_uuid(),
                    outcome_kind = 1,
                    revision = 1,
                    completed_at = clock_timestamp(),
                    result_reference = 'result'
                FROM finished AS f
                WHERE i.tenant = f.tenant AND i.invocation_id = f.invocation_id
                """, history);
            long openWork = (long)(await ExecuteAsync(
                connection,
                null,
                "SELECT count(*) FROM bifrost_allocation.open_work WHERE pool = $1",
                history))!;
            await Assert.That(openWork).IsEqualTo(0L);
            await this.SeedFifoRowsAsync(connection, pool, 4096, delayed: _ => false);
            await ExecuteAsync(connection, null, "ANALYZE bifrost_allocation.workflow_pending");
            await ExecuteAsync(connection, null, "ANALYZE bifrost_allocation.intent");
        }

        var builder = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(DatabaseVariable)) { Pooling = false };
        foreach (string function in new[] { "lock_wake_fifo", "handoff_fast_fifo" })
        {
            foreach (string randomPageCost in new[] { "1.1", "4", "10" })
            {
                await ProcessRandomPageCostAsync(builder, function, randomPageCost);
            }
        }

        static async ValueTask ProcessRandomPageCostAsync(
            NpgsqlConnectionStringBuilder builder,
            string function,
            string randomPageCost)
        {
            await using var freshScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(builder.ConnectionString);
            var fresh = freshScope.Connection;
            await ExecuteAsync(fresh, null, $"SET random_page_cost = {randomPageCost}");

            var plan = await ExplainGenericFunctionPlanAsync(fresh, function);

            string window = function == "lock_wake_fifo" ? "CTE locked" : "CTE grant_locked";
            var windowPlan = PlanSection(plan, window);
            await Assert.That(windowPlan).IsNotEmpty();
            await Assert.That(windowPlan.Count(line => line.Contains(" on workflow_pending ", StringComparison.Ordinal))).IsEqualTo(1);
            await Assert.That(string.Join('\n', windowPlan)).Contains("workflow_pending_fifo on workflow_pending");
            await Assert.That(windowPlan.Any(line => line.Contains("Sort", StringComparison.Ordinal))).IsFalse();
        }
    }

    /// <remarks>
    /// A row that is not yet due can stay at the head of a Fifo pool for a long time. The claim must still find the
    /// eligible rows behind it, in position order, without first sorting the backlog.
    /// </remarks>
    [Test]
    public Task FifoClaimPassesAHeadOfRowsThatAreNotYetDue() => this.AssertEligibleFifoAsync();

    internal async Task AssertEligibleFifoAsync()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        string pool = $"fifo-head-{Guid.NewGuid():N}";
        var rows = await this.SeedFifoRowsAsync(connection, pool, 210, delayed: index => index < 200);

        var granted = await ClaimFifoAsync(connection, pool, wanted: 4);

        await Assert.That(granted).IsEquivalentTo(rows.Skip(200).Take(4).ToList());
        await Assert.That(granted.SequenceEqual(rows.Skip(200).Take(4))).IsTrue();
    }

    /// <remarks>
    /// The claim must keep the first three eligible rows and continue after the delayed rows.
    /// </remarks>
    [Test]
    public async Task FifoClaimKeepsPositionOrderAcrossDelayedRows()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        string pool = $"fifo-boundary-{Guid.NewGuid():N}";
        var rows = await this.SeedFifoRowsAsync(connection, pool, 50, delayed: index => index is >= 3 and <= 45);

        var granted = await ClaimFifoAsync(connection, pool, wanted: 6);

        Guid[] expected = [rows[0], rows[1], rows[2], rows[46], rows[47], rows[48]];
        await Assert.That(granted.SequenceEqual(expected)).IsTrue();
    }

    [Test]
    public async Task FifoClaimSkipsRowsThatAnotherTransactionHolds()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        string pool = $"fifo-locked-{Guid.NewGuid():N}";
        var rows = await this.SeedFifoRowsAsync(connection, pool, 20, delayed: _ => false);

        await using var holderScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var holder = holderScope.Connection;
        await using var held = await holder.BeginTransactionAsync();
        await using (var hold = new NpgsqlCommand(
            "SELECT 1 FROM bifrost_allocation.workflow_pending WHERE invocation_id = ANY($1) FOR UPDATE", holder, held))
        {
            PgParamBuilder.For(hold.Parameters).Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(rows.Take(5).ToArray()));
            await hold.ExecuteNonQueryAsync();
        }

        var granted = await ClaimFifoAsync(connection, pool, wanted: 4);
        await held.RollbackAsync();

        await Assert.That(granted.SequenceEqual(rows.Skip(5).Take(4))).IsTrue();
    }

    /// <remarks>
    /// A window of one row drains through the handoff statement after the first claim. With 100 rows that are not yet
    /// due at the head, each handoff must skip those rows again.
    /// </remarks>
    [Test]
    public async Task FifoHandoffDrainsInPositionOrderPastAHeadOfRowsThatAreNotYetDue()
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        string pool = $"fifo-handoff-{Guid.NewGuid():N}";
        var limits = new AllocationLimits { Pool = 1, PerTenant = 1, FirstInFirstOut = true };
        var rows = await this.SeedFifoRowsAsync(connection, pool, 110, delayed: index => index < 100, limits);

        var order = new List<Guid>();
        await using (var dispatcher = new PostgresWorkDispatcher(
            dataSource,
            pool,
            limits,
            async (grant, _) =>
            {
                await Task.Yield();
                lock (order)
                {
                    order.Add(grant.InvocationId);
                }

                return Success;
            },
            new PostgresWorkDispatcherOptions
            {
                WorkerCount = 1,
                PrefetchPerWorker = 0,
                CompletionBatchSize = 1,
            }))
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
            await Assert.That(await dispatcher.RunUntilCompletedAsync(10, timeout.Token)).IsEqualTo(10L);
        }

        await Assert.That(order.SequenceEqual(rows.Skip(100))).IsTrue();
        await using var remaining = new NpgsqlCommand("SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1", connection);
        PgParamBuilder.For(remaining.Parameters).Text(pool);
        await Assert.That((long)(await remaining.ExecuteScalarAsync())!).IsEqualTo(100L);
    }

    private async Task<List<Guid>> SeedFifoRowsAsync(
        NpgsqlConnection connection, string pool, int count, Func<int, bool> delayed, AllocationLimits? limits = null)
    {
        var deadline = DateTimeOffset.UtcNow.AddMinutes(10);
        var later = DateTimeOffset.UtcNow.AddHours(1);
        var invocations = new List<Guid>(count);
        await InTransactionAsync(connection, async tx =>
        {
            await this.allocator.SetGenerationAsync(tx, "tenant-fifo", $"scope-{pool}", 1);
            for (int i = 0; i < count; i++)
            {
                var invocation = Guid.NewGuid();
                var request = new AllocationRequest("tenant-fifo", $"scope-{pool}", 1, invocation, pool, $"op-{pool}-{i}", "{}", deadline)
                {
                    FirstGrantAfter = delayed(i) ? later : null,
                };
                var recorded = await this.allocator.RecordWorkflowIntentAsync(
                    tx, request, new() { Pool = count, PerTenant = count }, 0, limits ?? FifoClaimLimits, default);
                await Assert.That(recorded).IsEqualTo(IntentStatus.Recorded);
                invocations.Add(invocation);
            }

            return true;
        });

        return invocations;
    }

    private static async Task<List<Guid>> ClaimFifoAsync(NpgsqlConnection connection, string pool, int wanted)
    {
        await using var tx = await connection.BeginTransactionAsync();
        await using var claim = new NpgsqlCommand(PostgresAllocator.LockWakeFifoSql, connection, tx);
        claim.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
        claim.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = wanted });
        claim.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = FifoClaimLimits.Pool });
        claim.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = TimeSpan.FromMinutes(5) });
        var granted = new List<Guid>();
        await using (var reader = await claim.ExecuteReaderAsync())
        {
            while (await reader.ReadAsync())
            {
                granted.Add(reader.GetGuid(1));
            }
        }

        await tx.RollbackAsync();
        return granted;
    }

    /// <remarks>
    /// The claim statement runs inside a store function, so <c>EXPLAIN</c> cannot reach its plan. The helper prepares
    /// the deployed function body as a statement with the same parameter types and explains its generic plan, which is
    /// the plan that the <c>SET</c> clause of the function selects.
    /// </remarks>
    private static async Task<List<string>> ExplainGenericFunctionPlanAsync(NpgsqlConnection connection, string function)
    {
        string source;
        string[] types;
        await using (var find = new NpgsqlCommand(
            """
            SELECT p.prosrc, array(SELECT format_type(t, NULL) FROM unnest(p.proargtypes::oid[]) AS t)
            FROM pg_proc AS p
            WHERE p.pronamespace = 'bifrost_allocation'::regnamespace AND p.proname = $1
            """,
            connection))
        {
            find.Parameters.Add(new NpgsqlParameter<string> { TypedValue = function });
            await using var found = await find.ExecuteReaderAsync();
            await Assert.That(await found.ReadAsync()).IsTrue();
            source = found.GetString(0);
            types = found.GetFieldValue<string[]>(1);
        }

        int start = source.IndexOf("RETURN QUERY", StringComparison.Ordinal) + "RETURN QUERY".Length;
        int end = source.LastIndexOf(';');
        string body = source[start..end];
        if (function == "handoff_fast_fifo")
        {
            int count = types.Length;
            types = [.. types, "timestamptz", "boolean", "bigint"];
            body = body.Replace("batch_now", $"${count + 1}", StringComparison.Ordinal)
                .Replace("v_supervised", $"${count + 2}", StringComparison.Ordinal)
                .Replace("v_replica_id", $"${count + 3}", StringComparison.Ordinal);
        }

        var name = PgIdentifier.Quote($"fifo_body_{Guid.NewGuid():N}");
        await ExecuteAsync(connection, null, $"PREPARE {name}({string.Join(", ", types)}) AS {body}");

        var plan = new List<string>();
        string explainSql = new StringBuilder("EXPLAIN EXECUTE ")
            .Append(name.Sql)
            .Append('(')
            .AppendJoin(", ", Enumerable.Repeat("NULL", types.Length))
            .Append(')')
            .ToString();
        await using var tx = await connection.BeginTransactionAsync();
        await ExecuteAsync(connection, tx, "SET LOCAL plan_cache_mode = force_generic_plan");
        await ExecuteAsync(connection, tx, "SET LOCAL enable_seqscan = off");
        await using (var explain = new NpgsqlCommand(explainSql, connection, tx))
        await using (var reader = await explain.ExecuteReaderAsync())
        {
            while (await reader.ReadAsync())
            {
                plan.Add(reader.GetString(0));
            }
        }

        await tx.RollbackAsync();
        return plan;
    }

    private static List<string> PlanSection(List<string> plan, string heading)
    {
        int start = plan.FindIndex(line => line.TrimStart().StartsWith(heading, StringComparison.Ordinal));
        if (start < 0)
        {
            return [];
        }

        int indent = plan[start].Length - plan[start].TrimStart().Length;
        var section = new List<string>();
        for (int i = start + 1; i < plan.Count; i++)
        {
            string line = plan[i];
            int lineIndent = line.Length - line.TrimStart().Length;
            if (lineIndent <= indent)
            {
                break;
            }

            section.Add(line);
        }

        return section;
    }
}
