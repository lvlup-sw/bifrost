using System.Reflection;
using System.Text.RegularExpressions;

using Bifrost.Postgres;
using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Execution;

namespace Bifrost.Durable.Tests;

/// <summary>A scheduled supervisor retry does not hold a tenant or key place on any grant path.</summary>
public sealed partial class PostgresAllocatorTests
{
    private static readonly AllocationLimits KeyedRelaxedRetryLimits = new()
    {
        Pool = 8,
        PerTenant = 1,
        FairnessKey = new() { Pending = 8, Concurrency = 8 },
        RelaxedPriority = new(1, 1),
    };

    /// <summary>A tenant at its limit gets a new grant when its only active intent waits for a future retry.</summary>
    [Test]
    [Arguments("admit")]
    [Arguments("next")]
    [Arguments("next-relaxed")]
    [Arguments("batch")]
    [Arguments("batch-fifo")]
    [Arguments("batch-relaxed")]
    public async Task ParkedRetryFreesTenantPlaceOnEveryGrantPath(string path)
    {
        await using var database = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database);
        var connection = connectionScope.Connection;
        var limits = RetryPathLimits(path, perTenant: 1, keyConcurrency: null);
        var requests = await this.ReserveRetryRequestsAsync(connection, limits, 2, key: null);

        await Assert.That(await this.GrantOnceAsync(connection, path, limits, requests)).IsEqualTo(1);
        await Assert.That(await this.GrantOnceAsync(connection, path, limits, requests)).IsEqualTo(0);

        await ParkAsync(connection, requests[0], TimeSpan.FromMinutes(5));
        await Assert.That(await this.GrantOnceAsync(connection, path, limits, requests)).IsEqualTo(1);
    }

    /// <summary>A due retry counts again, so one due and one future retry at a limit of two leave room for one grant.</summary>
    [Test]
    [Arguments("admit")]
    [Arguments("next")]
    [Arguments("batch")]
    public async Task DueRetryHoldsItsTenantPlaceAgain(string path)
    {
        await using var database = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database);
        var connection = connectionScope.Connection;
        var limits = RetryPathLimits(path, perTenant: 2, keyConcurrency: null);
        var requests = await this.ReserveRetryRequestsAsync(connection, limits, 4, key: null);

        await Assert.That(await this.GrantOnceAsync(connection, path, limits, requests)).IsEqualTo(1);
        await Assert.That(await this.GrantOnceAsync(connection, path, limits, requests)).IsEqualTo(1);
        await Assert.That(await this.GrantOnceAsync(connection, path, limits, requests)).IsEqualTo(0);

        var granted = await this.GrantedAsync(connection, requests);
        await ParkAsync(connection, granted[0], TimeSpan.FromMinutes(-1));
        await ParkAsync(connection, granted[1], TimeSpan.FromMinutes(5));
        await Assert.That(await this.GrantOnceAsync(connection, path, limits, requests)).IsEqualTo(1);
        await Assert.That(await this.GrantOnceAsync(connection, path, limits, requests)).IsEqualTo(0);
    }

    /// <summary>A fairness-key limit of one does not block a pending visit while the only active intent on the key waits to retry.</summary>
    [Test]
    [Arguments("admit")]
    [Arguments("next")]
    [Arguments("batch")]
    [Arguments("batch-relaxed")]
    public async Task ParkedRetryFreesFairnessKeyPlace(string path)
    {
        await using var database = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database);
        var connection = connectionScope.Connection;
        var limits = RetryPathLimits(path, perTenant: 4, keyConcurrency: 1);
        var requests = await this.ReserveRetryRequestsAsync(connection, limits, 2, key: "shared");

        await Assert.That(await this.GrantOnceAsync(connection, path, limits, requests)).IsEqualTo(1);
        await Assert.That(await this.GrantOnceAsync(connection, path, limits, requests)).IsEqualTo(0);

        await ParkAsync(connection, requests[0], TimeSpan.FromMinutes(5));
        await Assert.That(await this.GrantOnceAsync(connection, path, limits, requests)).IsEqualTo(1);
    }

    /// <summary>The relaxed key counter drops a parked retry, restores it when the mark clears, and does not go below zero on an outcome.</summary>
    [Test]
    public async Task RelaxedCounterFollowsTheRetryMark()
    {
        await using var database = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database);
        var connection = connectionScope.Connection;
        var requests = await this.ReserveRetryRequestsAsync(connection, KeyedRelaxedRetryLimits, 1, key: "k");
        await Assert.That(await this.GrantOnceAsync(connection, "batch-relaxed", KeyedRelaxedRetryLimits, requests)).IsEqualTo(1);
        var request = requests[0];
        await EnsureRetryShardsAsync(connection, request.Pool);
        await Assert.That(await KeyCounterAsync(connection, request)).IsEqualTo(1L);

        await ParkAsync(connection, request, TimeSpan.FromMinutes(5));
        await Assert.That(await KeyCounterAsync(connection, request)).IsEqualTo(0L);
        await ParkAsync(connection, request, TimeSpan.FromMinutes(9));
        await Assert.That(await KeyCounterAsync(connection, request)).IsEqualTo(0L);

        await ClearParkAsync(connection, request);
        await Assert.That(await KeyCounterAsync(connection, request)).IsEqualTo(1L);

        await ParkAsync(connection, request, TimeSpan.FromMinutes(5));
        await InTransactionAsync(connection, async tx =>
        {
            var workId = await WorkIdAsync(connection, tx, request);
            var lease = await this.allocator.ClaimAsync(tx, request.Tenant, workId, TimeSpan.FromMinutes(1));
            return await this.allocator.CompleteAsync(tx, request.Tenant, workId, lease!.LeaseId, Success);
        });
        await Assert.That(await KeyCounterAsync(connection, request)).IsEqualTo(0L);
    }

    /// <summary>Shards first built for a pool count only intents that hold a tenant place.</summary>
    [Test]
    public async Task FirstRelaxedShardBuildSkipsParkedRetries()
    {
        await using var database = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database);
        var connection = connectionScope.Connection;
        var requests = await this.ReserveRetryRequestsAsync(connection, KeyedRelaxedRetryLimits, 2, key: "k");
        await Assert.That(await this.GrantOnceAsync(connection, "batch-relaxed", KeyedRelaxedRetryLimits, requests)).IsEqualTo(1);
        await ParkAsync(connection, requests[0], TimeSpan.FromMinutes(5));

        await EnsureRetryShardsAsync(connection, requests[0].Pool);
        await Assert.That(await KeyCounterAsync(connection, requests[0])).IsEqualTo(0L);

        await ClearParkAsync(connection, requests[0]);
        await Assert.That(await KeyCounterAsync(connection, requests[0])).IsEqualTo(1L);
    }

    /// <summary>Every tenant or key activity count in the allocator SQL applies the shared retry test.</summary>
    [Test]
    public async Task EveryTenantActivityCountExcludesParkedRetries()
    {
        var sql = typeof(PostgresAllocator)
            .GetFields(BindingFlags.NonPublic | BindingFlags.Public | BindingFlags.Static)
            .Where(static field => field.IsLiteral && field.FieldType == typeof(string))
            .Select(static field => (Name: field.Name, Text: (string)field.GetRawConstantValue()!))
            .ToList();

        var filters = sql
            .SelectMany(static item => Regex.Matches(item.Text, @"FILTER \(WHERE (?:i\.)?tenant = \$\d+[^)]*\)")
                .Select(match => (item.Name, match.Value)))
            .ToList();
        var activity = sql.Where(static item => item.Text.Contains("AS tenant_active", StringComparison.Ordinal)).ToList();

        await Assert.That(filters.Count).IsGreaterThanOrEqualTo(6);
        await Assert.That(activity.Count).IsGreaterThanOrEqualTo(4);
        await Assert.That(filters.Where(static filter => !filter.Value.Contains("supervisor_retry_at", StringComparison.Ordinal))
            .Select(static filter => filter.Name)).IsEmpty();
        await Assert.That(activity.Where(static item => !item.Text.Contains(PostgresAllocator.HoldsTenantPlace, StringComparison.Ordinal))
            .Select(static item => item.Name)).IsEmpty();
    }

    /// <summary>The batch grant, shard build and counter functions in the migrated schema apply the retry test.</summary>
    [Test]
    [Arguments("grant_workflow_batch", 2)]
    [Arguments("ensure_pool_shards", 1)]
    [Arguments("log_admitted_work", 2)]
    public async Task MigratedFunctionsExcludeParkedRetries(string function, int minimum)
    {
        await using var database = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database);
        var connection = connectionScope.Connection;
        var definition = (string)(await ExecuteAsync(connection, null, """
            SELECT string_agg(pg_get_functiondef(p.oid), E'\n')
            FROM pg_proc AS p JOIN pg_namespace AS n ON n.oid = p.pronamespace
            WHERE n.nspname = 'bifrost_allocation' AND p.proname = $1
            """, function))!;

        await Assert.That(Regex.Matches(definition, "supervisor_retry_at").Count).IsGreaterThanOrEqualTo(minimum);
    }

    private static AllocationLimits RetryPathLimits(string path, int perTenant, int? keyConcurrency) => new()
    {
        Pool = 8,
        PerTenant = perTenant,
        FirstInFirstOut = path == "batch-fifo",
        FairnessKey = keyConcurrency is { } concurrency ? new() { Pending = 8, Concurrency = concurrency } : null,
        RelaxedPriority = path.EndsWith("-relaxed", StringComparison.Ordinal) ? new(1, 1) : null,
    };

    private async Task<IReadOnlyList<AllocationRequest>> ReserveRetryRequestsAsync(
        NpgsqlConnection connection, AllocationLimits limits, int count, string? key)
    {
        var template = NewRequest() with { FairnessKey = key };
        var requests = Enumerable.Range(0, count)
            .Select(i => template with { InvocationId = Guid.NewGuid(), OperationKey = $"retry-{i}" })
            .ToList();
        await InTransactionAsync(connection, async tx =>
        {
            await this.allocator.SetGenerationAsync(tx, template.Tenant, template.Scope, template.Generation);
            foreach (var request in requests)
            {
                var status = await this.allocator.RecordWorkflowIntentAsync(tx, request, new() { Pool = 8, PerTenant = 8 }, 0, limits, default);
                await Assert.That(status).IsEqualTo(IntentStatus.Recorded);
            }

            return true;
        });
        return requests;
    }

    private async Task<int> GrantOnceAsync(
        NpgsqlConnection connection, string path, AllocationLimits limits, IReadOnlyList<AllocationRequest> requests)
    {
        string pool = requests[0].Pool;
        if (path == "admit")
        {
            return await AdmitFirstAcceptedAsync();
        }

        if (path is "next" or "next-relaxed")
        {
            var next = await InTransactionAsync(connection, tx => this.allocator.GrantNextWorkflowAsync(tx, pool, limits, AuthorizeNative, default));
            return next.Result.Status == AdmissionStatus.Accepted ? 1 : 0;
        }

        var grants = await InTransactionAsync(connection, tx => this.allocator.GrantBatchAsync(tx, pool, 1, limits));
        return grants.Count;

        async Task<int> AdmitFirstAcceptedAsync()
        {
            foreach (var request in requests)
            {
                var status = (await InTransactionAsync(connection, tx => this.allocator.AdmitWorkflowAsync(tx, request, limits, default))).Status;
                if (status == AdmissionStatus.Accepted)
                    return 1;
            }

            return 0;
        }
    }

    private async Task<IReadOnlyList<AllocationRequest>> GrantedAsync(NpgsqlConnection connection, IReadOnlyList<AllocationRequest> requests)
    {
        var granted = new List<AllocationRequest>();
        foreach (var request in requests)
        {
            var found = await ExecuteAsync(connection, null, """
                SELECT work_id FROM bifrost_allocation.intent WHERE tenant = $1 AND invocation_id = $2 AND work_id IS NOT NULL
                """, request.Tenant, request.InvocationId);
            if (found is Guid)
                granted.Add(request);
        }

        return granted;
    }

    private static async Task<Guid> WorkIdAsync(NpgsqlConnection connection, NpgsqlTransaction tx, AllocationRequest request) =>
        (Guid)(await ExecuteAsync(connection, tx, """
            SELECT work_id FROM bifrost_allocation.intent WHERE tenant = $1 AND invocation_id = $2
            """, request.Tenant, request.InvocationId))!;

    private static Task<object?> ParkAsync(NpgsqlConnection connection, AllocationRequest request, TimeSpan delay) =>
        ExecuteAsync(connection, null, """
            UPDATE bifrost_allocation.intent SET supervisor_retry_at = clock_timestamp() + $3
            WHERE tenant = $1 AND invocation_id = $2
            """, request.Tenant, request.InvocationId, delay);

    private static async Task EnsureRetryShardsAsync(NpgsqlConnection connection, string pool)
    {
        var limits = KeyedRelaxedRetryLimits;
        var topology = limits.RelaxedPriority!.Bind();
        await using var command = new NpgsqlCommand(PostgresAllocator.EnsurePoolShardsSql, connection);
        PgParamBuilder.For(command.Parameters)
            .Text(pool)
            .Int(1)
            .Int(limits.Pool)
            .Int(limits.PerTenant)
            .Int(limits.FairnessKey!.Concurrency)
            .Int(limits.FairnessKey.Pending)
            .Text(limits.OrderingIdentity)
            .Int(RelaxedDispatchTopology.AlgorithmVersion)
            .Int(topology.SizingInput)
            .Bool(topology.ExplicitSizing)
            .Int(topology.StripeCount);
        await command.ExecuteScalarAsync();
    }

    private static Task<object?> ClearParkAsync(NpgsqlConnection connection, AllocationRequest request) =>
        ExecuteAsync(connection, null, """
            UPDATE bifrost_allocation.intent SET supervisor_retry_at = NULL WHERE tenant = $1 AND invocation_id = $2
            """, request.Tenant, request.InvocationId);

    private static async Task<long> KeyCounterAsync(NpgsqlConnection connection, AllocationRequest request) =>
        (long)(await ExecuteAsync(connection, null, """
            SELECT coalesce(sum(active_count), 0)::bigint FROM bifrost_allocation.pool_shard_key WHERE pool = $1 AND tenant = $2
            """, request.Pool, request.Tenant))!;
}
