using Bifrost.Postgres;
using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;

using TUnit.Core;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    /// <remarks>
    /// The <c>Fifo</c> claim functions must plan their statement once per backend. Without the <c>SET</c> clause,
    /// PostgreSQL plans each of the first five calls again, and on a deep backlog every call after them.
    /// </remarks>
    [Test]
    [Arguments("lock_wake_fifo")]
    [Arguments("handoff_fast_fifo")]
    [Arguments("finish_wake_fifo")]
    public async Task FifoClaimFunctionsRunOnCachedGenericPlans(string function)
    {
        await using var dataSource = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        await using var read = new NpgsqlCommand(
            """
            SELECT p.proconfig
            FROM pg_proc AS p
            WHERE p.pronamespace = 'bifrost_allocation'::regnamespace AND p.proname = $1
            """,
            connection);
        read.Parameters.Add(new NpgsqlParameter<string> { TypedValue = function });

        var config = (string[]?)await read.ExecuteScalarAsync();

        await Assert.That(config).IsNotNull();
        await Assert.That(config!).Contains("plan_cache_mode=force_generic_plan");
        await Assert.That(config!).Contains("enable_seqscan=off");
        if (function != "finish_wake_fifo")
        {
            return;
        }

        await Assert.That(config!).Contains("enable_mergejoin=off");
        await Assert.That(config!).Contains("enable_hashjoin=off");
    }

    /// <remarks>
    /// Bifrost data sources do not reset a connection when it goes back to the pool, so a session setting would stay
    /// on it for the next user. The generic-plan pin of a <c>Fifo</c> session applies only inside the claim functions.
    /// </remarks>
    [Test]
    [Arguments("Fifo")]
    [Arguments("Relaxed")]
    public async Task DispatcherSessionsLeaveThePlanCacheModeOfTheirConnectionUnchanged(string policy)
    {
        await using var setup = await this.StartAsync();
        var builder = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(DatabaseVariable))
        {
            MinPoolSize = 0,
            MaxPoolSize = 1,
            ApplicationName = $"generic-plans-{Guid.NewGuid():N}",
        };
        DurableWorkflowRegistration.ApplyDefaultDataSourceSettings(builder);
        await Assert.That(builder.NoResetOnClose).IsTrue();
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(builder.ConnectionString);
        string pool = $"generic-{policy.ToLowerInvariant()}-{Guid.NewGuid():N}";
        var limits = WarmLimits(policy);
        int backendPid;
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource))
        {
            var connection = connectionScope.Connection;
            backendPid = connection.ProcessID;
            if (policy == "Fifo")
            {
                await using var session = await PostgresWorkDispatcher.PreparedBatchSession.CreateAsync(
                    connection, pool, limits, topology: null, TimeSpan.FromMinutes(5), 8, asynchronousGrantCommit: false);
                await session.ExecuteHandoffAsync([], 4, replaceAcceptedOnly: false, [], CancellationToken.None);
            }
            else
            {
                await EnsureRelaxedPoolShardsAsync(connection, pool, limits);
                await using var session = await PostgresWorkDispatcher.PreparedShardSession.CreateAsync(
                    connection,
                    pool,
                    shardIndex: 0,
                    limits,
                    TimeSpan.FromMinutes(5),
                    initialCompletionCapacity: 8,
                    asynchronousGrantCommit: false);
                await session.ExecuteGrantAsync(4, [], CancellationToken.None);
            }

            await Assert.That(await ShowPlanCacheModeAsync(connection)).IsEqualTo("auto");
        }

        await using (var reusedScope = await WorkflowConnectionScope.OpenAsync(dataSource))
        {
            var reused = reusedScope.Connection;
            await Assert.That(reused.ProcessID).IsEqualTo(backendPid);
            await Assert.That(await ShowPlanCacheModeAsync(reused)).IsEqualTo("auto");
        }
    }

    private static async Task EnsureRelaxedPoolShardsAsync(NpgsqlConnection connection, string pool, AllocationLimits limits)
    {
        var topology = (limits.RelaxedPriority ?? throw new InvalidOperationException("Expected non-null value.")).Bind();
        await using var command = new NpgsqlCommand(PostgresAllocator.EnsurePoolShardsSql, connection);
        PgParamBuilder.For(command.Parameters)
            .Text(pool)
            .Int(1)
            .Int(limits.Pool)
            .Int(limits.PerTenant)
            .Int(limits.FairnessKey?.Concurrency ?? 0)
            .Int(limits.FairnessKey?.Pending ?? 0)
            .Text(limits.OrderingIdentity)
            .Int(Bifrost.Execution.RelaxedDispatchTopology.AlgorithmVersion)
            .Int(topology.SizingInput)
            .Bool(topology.ExplicitSizing)
            .Int(topology.StripeCount);
        await command.ExecuteScalarAsync();
    }

    private static async Task<string> ShowPlanCacheModeAsync(NpgsqlConnection connection)
    {
        await using var show = new NpgsqlCommand("SHOW plan_cache_mode", connection);
        return (string)((await show.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
    }
}
