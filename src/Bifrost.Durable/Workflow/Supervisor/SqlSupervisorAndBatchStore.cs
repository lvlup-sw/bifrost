// =============================================================================
// <copyright file="SqlSupervisorAndBatchStore.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Marten;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Supervisor;

internal static class SqlSupervisorAndBatchStore
{
    internal static string SchemaOf(WorkflowTransactionContext context) =>
        context.Documents.DocumentStore.Options.DatabaseSchemaName;

    internal static string SchemaOf(IDocumentStore documents) =>
        documents.Options.DatabaseSchemaName;

    internal static string SchemaOf(IDocumentSession session) =>
        session.DocumentStore.Options.DatabaseSchemaName;

    internal static Task<WorkflowSupervisorBudget?> LoadBudgetAsync(
        WorkflowTransactionContext context, string budgetId, CancellationToken cancellationToken) =>
        LoadBudgetAsync(context.Transaction.Connection!, context.Transaction, SchemaOf(context), budgetId, cancellationToken);

    internal static async Task<WorkflowSupervisorBudget?> LoadBudgetAsync(
        IDocumentStore documents, string budgetId, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.Storage.Database.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        return await LoadBudgetAsync(conn, null, SchemaOf(documents), budgetId, cancellationToken);
    }

    internal static async Task<WorkflowSupervisorBudget?> LoadBudgetAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema, string budgetId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT limits_json::text, cpu, providers, waits, spend
            FROM bifrost_allocation.supervisor_budget
            WHERE service_schema = $1 AND budget_id = $2
            """,
            connection,
            transaction);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(budgetId);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var limits = JsonSerializer.Deserialize(reader.GetString(0), DurableDefaultJsonContext.Default.SupervisorLimits)
            ?? throw new InvalidOperationException("Corrupt supervisor budget limits payload.");
        return new WorkflowSupervisorBudget(
            budgetId,
            limits,
            reader.GetInt32(1),
            reader.GetInt32(2),
            reader.GetInt32(3),
            reader.GetInt64(4));
    }

    internal static async Task EnsureBudgetCreatedAsync(
        NpgsqlDataSource dataSource, string serviceSchema, string budgetId, SupervisorLimits limits,
        CancellationToken cancellationToken)
    {
        string limitsJson = JsonSerializer.Serialize(limits, DurableDefaultJsonContext.Default.SupervisorLimits);
        await using var cmd = dataSource.CreateCommand(
            """
            INSERT INTO bifrost_allocation.supervisor_budget
                (service_schema, budget_id, limits_json, cpu, providers, waits, spend)
            VALUES ($1, $2, $3::jsonb, 0, 0, 0, 0)
            ON CONFLICT (service_schema, budget_id) DO NOTHING
            """);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(budgetId);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Jsonb, limitsJson);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<int> TryChangeBudgetAsync(
        WorkflowTransactionContext context, string budgetId, int cpuDelta, int providersDelta, int waitsDelta,
        long spendDelta, SupervisorLimits limits, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE bifrost_allocation.supervisor_budget
            SET cpu = cpu + $3,
                providers = providers + $4,
                waits = waits + $5,
                spend = spend + $6,
                updated_at = transaction_timestamp()
            WHERE service_schema = $1 AND budget_id = $2
              AND ($3 <= 0 OR cpu + $3 <= $7)
              AND ($4 <= 0 OR providers + $4 <= $8)
              AND ($5 <= 0 OR waits + $5 <= $9)
              AND ($6 <= 0 OR spend + $6 <= $10)
            """,
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(SchemaOf(context));
        cmd.Parameters.AddWithValue(budgetId);
        cmd.Parameters.AddWithValue(cpuDelta);
        cmd.Parameters.AddWithValue(providersDelta);
        cmd.Parameters.AddWithValue(waitsDelta);
        cmd.Parameters.AddWithValue(spendDelta);
        cmd.Parameters.AddWithValue(limits.CpuSlots);
        cmd.Parameters.AddWithValue(limits.ProviderPermits);
        cmd.Parameters.AddWithValue(limits.WaitSlots);
        cmd.Parameters.AddWithValue(limits.SpendLimit);
        return await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<int> CountBudgetsAsync(
        IDocumentStore documents, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.Storage.Database.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*)::int FROM bifrost_allocation.supervisor_budget WHERE service_schema = $1",
            conn);
        cmd.Parameters.AddWithValue(SchemaOf(documents));
        return (int)(await cmd.ExecuteScalarAsync(cancellationToken))!;
    }

    internal static Task InsertLaunchAsync(
        WorkflowTransactionContext context, WorkflowSupervisorLaunch launch, CancellationToken cancellationToken) =>
        WriteLaunchAsync(context.Transaction.Connection!, context.Transaction, SchemaOf(context), launch, upsert: false, cancellationToken);

    internal static Task StoreLaunchAsync(
        WorkflowTransactionContext context, WorkflowSupervisorLaunch launch, CancellationToken cancellationToken) =>
        WriteLaunchAsync(context.Transaction.Connection!, context.Transaction, SchemaOf(context), launch, upsert: true, cancellationToken);

    internal static async Task StoreLaunchAsync(
        IDocumentStore documents, WorkflowSupervisorLaunch launch, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.Storage.Database.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        await WriteLaunchAsync(conn, null, SchemaOf(documents), launch, upsert: true, cancellationToken);
    }

    internal static async Task WriteLaunchAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema,
        WorkflowSupervisorLaunch launch, bool upsert, CancellationToken cancellationToken)
    {
        string payloadJson = JsonSerializer.Serialize(launch, DurableDefaultJsonContext.Default.WorkflowSupervisorLaunch);
        var address = launch.Request.Address;
        string sql = upsert
            ? """
              INSERT INTO bifrost_allocation.supervisor_launch (
                  service_schema, launch_id, work_id, tenant, scope, generation, invocation_id,
                  budget_id, launch_number, phase, metered, dependency_key, dependency_held,
                  dependency_wake_until, wait_until, outcome_kind, wait_count, payload, updated_at
              )
              VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18::jsonb, clock_timestamp())
              ON CONFLICT (service_schema, launch_id) DO UPDATE SET
                  work_id = EXCLUDED.work_id,
                  tenant = EXCLUDED.tenant,
                  scope = EXCLUDED.scope,
                  generation = EXCLUDED.generation,
                  invocation_id = EXCLUDED.invocation_id,
                  budget_id = EXCLUDED.budget_id,
                  launch_number = EXCLUDED.launch_number,
                  phase = EXCLUDED.phase,
                  metered = EXCLUDED.metered,
                  dependency_key = EXCLUDED.dependency_key,
                  dependency_held = EXCLUDED.dependency_held,
                  dependency_wake_until = EXCLUDED.dependency_wake_until,
                  wait_until = EXCLUDED.wait_until,
                  outcome_kind = EXCLUDED.outcome_kind,
                  wait_count = EXCLUDED.wait_count,
                  payload = EXCLUDED.payload,
                  updated_at = clock_timestamp()
              """
            : """
              INSERT INTO bifrost_allocation.supervisor_launch (
                  service_schema, launch_id, work_id, tenant, scope, generation, invocation_id,
                  budget_id, launch_number, phase, metered, dependency_key, dependency_held,
                  dependency_wake_until, wait_until, outcome_kind, wait_count, payload, updated_at
              )
              VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18::jsonb, clock_timestamp())
              """;
        await using var cmd = new NpgsqlCommand(sql, connection, transaction);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(launch.Id);
        cmd.Parameters.AddWithValue(launch.WorkId);
        cmd.Parameters.AddWithValue(address.Tenant);
        cmd.Parameters.AddWithValue(address.Scope);
        cmd.Parameters.AddWithValue(address.Generation);
        cmd.Parameters.AddWithValue(address.InvocationId);
        cmd.Parameters.AddWithValue(launch.Budget);
        cmd.Parameters.AddWithValue(launch.Number);
        cmd.Parameters.AddWithValue((int)launch.Phase);
        cmd.Parameters.AddWithValue(launch.Metered);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Text, (object?)launch.DependencyKey ?? DBNull.Value);
        cmd.Parameters.AddWithValue(launch.DependencyHeld);
        cmd.Parameters.AddWithValue(NpgsqlDbType.TimestampTz, (object?)launch.DependencyWakeUntil ?? DBNull.Value);
        cmd.Parameters.AddWithValue(NpgsqlDbType.TimestampTz, (object?)launch.WaitUntil ?? DBNull.Value);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Integer, launch.Outcome.HasValue ? (int)launch.Outcome.Value : DBNull.Value);
        cmd.Parameters.AddWithValue(launch.WaitCount);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Jsonb, payloadJson);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static Task<WorkflowSupervisorLaunch?> LoadLaunchAsync(
        WorkflowTransactionContext context, Guid launchId, CancellationToken cancellationToken, bool forUpdate = false) =>
        LoadLaunchAsync(context.Transaction.Connection!, context.Transaction, SchemaOf(context), launchId, forUpdate, cancellationToken);

    internal static async Task<WorkflowSupervisorLaunch?> LoadLaunchAsync(
        IDocumentStore documents, Guid launchId, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.Storage.Database.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        return await LoadLaunchAsync(conn, null, SchemaOf(documents), launchId, forUpdate: false, cancellationToken);
    }

    internal static async Task<WorkflowSupervisorLaunch?> LoadLaunchAsync(
        NpgsqlDataSource dataSource, string serviceSchema, Guid launchId, CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        return await LoadLaunchAsync(conn, null, serviceSchema, launchId, forUpdate: false, cancellationToken);
    }

    internal static async Task<WorkflowSupervisorLaunch?> LoadLaunchAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema, Guid launchId,
        bool forUpdate, CancellationToken cancellationToken)
    {
        string sql = forUpdate
            ? "SELECT payload::text FROM bifrost_allocation.supervisor_launch WHERE service_schema = $1 AND launch_id = $2 FOR UPDATE"
            : "SELECT payload::text FROM bifrost_allocation.supervisor_launch WHERE service_schema = $1 AND launch_id = $2";
        await using var cmd = new NpgsqlCommand(sql, connection, transaction);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(launchId);
        return await cmd.ExecuteScalarAsync(cancellationToken) is string json
            ? DeserializeLaunch(json)
            : null;
    }

    internal static Task<WorkflowSupervisorLaunch?> FindLatestLaunchByWorkAsync(
        WorkflowTransactionContext context, Guid workId, CancellationToken cancellationToken) =>
        FindLatestLaunchByWorkAsync(context.Transaction.Connection!, context.Transaction, SchemaOf(context), workId, cancellationToken);

    internal static async Task<WorkflowSupervisorLaunch?> FindLatestLaunchByWorkAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema, Guid workId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT payload::text
            FROM bifrost_allocation.supervisor_launch
            WHERE service_schema = $1 AND work_id = $2
            ORDER BY launch_number DESC
            LIMIT 1
            """,
            connection,
            transaction);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(workId);
        return await cmd.ExecuteScalarAsync(cancellationToken) is string json
            ? DeserializeLaunch(json)
            : null;
    }

    internal static async Task<WorkflowSupervisorLaunch?> FindEarliestWaitLaunchBeforeAsync(
        WorkflowTransactionContext context, Guid workId, int beforeLaunchNumber, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT payload::text
            FROM bifrost_allocation.supervisor_launch
            WHERE service_schema = $1 AND work_id = $2 AND launch_number < $3 AND wait_until IS NOT NULL
            ORDER BY wait_until ASC
            LIMIT 1
            """,
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(SchemaOf(context));
        cmd.Parameters.AddWithValue(workId);
        cmd.Parameters.AddWithValue(beforeLaunchNumber);
        return await cmd.ExecuteScalarAsync(cancellationToken) is string json
            ? DeserializeLaunch(json)
            : null;
    }

    internal static Task<IReadOnlyList<WorkflowSupervisorLaunch>> ListLaunchesByWorkAsync(
        WorkflowTransactionContext context, Guid workId, CancellationToken cancellationToken) =>
        ListLaunchesByWorkAsync(context.Transaction.Connection!, context.Transaction, SchemaOf(context), workId, 0, null, requireWaitUntil: false, cancellationToken);

    internal static async Task<IReadOnlyList<WorkflowSupervisorLaunch>> ListLaunchesByWorkAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema, Guid workId,
        int afterLaunchNumber, int? limit, bool requireWaitUntil, CancellationToken cancellationToken)
    {
        string sql = requireWaitUntil
            ? limit.HasValue
                ? """
                  SELECT payload::text
                  FROM bifrost_allocation.supervisor_launch
                  WHERE service_schema = $1 AND work_id = $2 AND launch_number > $3 AND wait_until IS NOT NULL
                  ORDER BY launch_number ASC
                  LIMIT $4
                  """
                : """
                  SELECT payload::text
                  FROM bifrost_allocation.supervisor_launch
                  WHERE service_schema = $1 AND work_id = $2 AND launch_number > $3 AND wait_until IS NOT NULL
                  ORDER BY launch_number ASC
                  """
            : limit.HasValue
                ? """
                  SELECT payload::text
                  FROM bifrost_allocation.supervisor_launch
                  WHERE service_schema = $1 AND work_id = $2 AND launch_number > $3
                  ORDER BY launch_number ASC
                  LIMIT $4
                  """
                : """
                  SELECT payload::text
                  FROM bifrost_allocation.supervisor_launch
                  WHERE service_schema = $1 AND work_id = $2 AND launch_number > $3
                  ORDER BY launch_number ASC
                  """;
        await using var cmd = new NpgsqlCommand(sql, connection, transaction);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(workId);
        cmd.Parameters.AddWithValue(afterLaunchNumber);
        if (limit.HasValue)
        {
            cmd.Parameters.AddWithValue(limit.Value);
        }

        var results = new List<WorkflowSupervisorLaunch>();
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            results.Add(DeserializeLaunch(reader.GetString(0)));
        }

        return results;
    }

    internal static async Task<bool> HasAnyLaunchForWorkAsync(
        WorkflowTransactionContext context, Guid workId, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT EXISTS(SELECT 1 FROM bifrost_allocation.supervisor_launch WHERE service_schema = $1 AND work_id = $2)",
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(SchemaOf(context));
        cmd.Parameters.AddWithValue(workId);
        return (bool)(await cmd.ExecuteScalarAsync(cancellationToken))!;
    }

    internal static async Task<int> CountLaunchesForWorkAsync(
        IDocumentStore documents, Guid workId, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.Storage.Database.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*)::int FROM bifrost_allocation.supervisor_launch WHERE service_schema = $1 AND work_id = $2",
            conn);
        cmd.Parameters.AddWithValue(SchemaOf(documents));
        cmd.Parameters.AddWithValue(workId);
        return (int)(await cmd.ExecuteScalarAsync(cancellationToken))!;
    }

    internal static async Task<int> CountAllLaunchesAsync(
        IDocumentStore documents, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.Storage.Database.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*)::int FROM bifrost_allocation.supervisor_launch WHERE service_schema = $1",
            conn);
        cmd.Parameters.AddWithValue(SchemaOf(documents));
        return (int)(await cmd.ExecuteScalarAsync(cancellationToken))!;
    }

    internal static async Task<int> CountActiveTenantPermitsAsync(
        WorkflowTransactionContext context, string budgetId, string tenant, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT count(*)::int
            FROM bifrost_allocation.supervisor_launch
            WHERE service_schema = $1 AND budget_id = $2 AND tenant = $3 AND phase <> 2
            """,
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(SchemaOf(context));
        cmd.Parameters.AddWithValue(budgetId);
        cmd.Parameters.AddWithValue(tenant);
        return (int)(await cmd.ExecuteScalarAsync(cancellationToken))!;
    }

    internal static async Task<int> CountOccupiedDependencyLaunchesAsync(
        WorkflowTransactionContext context, string dependencyKey, Guid excludedLaunchId, DateTimeOffset now,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT count(*)::int
            FROM bifrost_allocation.supervisor_launch
            WHERE service_schema = $1
              AND launch_id <> $2
              AND phase <> 2
              AND ((dependency_key = $3 AND dependency_held AND (dependency_wake_until IS NULL OR dependency_wake_until > $4))
                   OR (dependency_key IS NULL AND budget_id = $3))
            """,
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(SchemaOf(context));
        cmd.Parameters.AddWithValue(excludedLaunchId);
        cmd.Parameters.AddWithValue(dependencyKey);
        cmd.Parameters.AddWithValue(now);
        return (int)(await cmd.ExecuteScalarAsync(cancellationToken))!;
    }

    internal static async Task<SupervisorProviderOccupancy> ReadOccupancyAsync(
        NpgsqlDataSource dataSource, string serviceSchema, string budgetId, string tenant,
        CancellationToken cancellationToken)
    {
        await using var cmd = dataSource.CreateCommand(
            """
            SELECT count(*)::int,
                   count(*) FILTER (WHERE tenant = $3)::int,
                   count(*) FILTER (WHERE phase = 1)::int,
                   count(*) FILTER (WHERE tenant = $3 AND phase = 1)::int
            FROM bifrost_allocation.supervisor_launch
            WHERE service_schema = $1 AND budget_id = $2 AND phase <> 2
            """);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(budgetId);
        cmd.Parameters.AddWithValue(tenant);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        _ = await reader.ReadAsync(cancellationToken);
        return new SupervisorProviderOccupancy(
            reader.GetInt32(0),
            reader.GetInt32(1),
            reader.GetInt32(2),
            reader.GetInt32(3));
    }

    internal static async Task<IReadOnlyList<WorkflowSupervisorLaunch>> ReadRetiredAsync(
        NpgsqlDataSource dataSource, string serviceSchema, string budgetId, int limit,
        CancellationToken cancellationToken)
    {
        await using var cmd = dataSource.CreateCommand(
            """
            SELECT l.payload::text
            FROM bifrost_allocation.supervisor_launch AS l
            JOIN bifrost_allocation.intent AS i
              ON i.tenant = l.tenant
             AND i.scope = l.scope
             AND i.invocation_id = l.invocation_id
            JOIN bifrost_allocation.generation AS g
              ON g.tenant = i.tenant
             AND g.scope = i.scope
            LEFT JOIN LATERAL (
                SELECT ro.outcome_kind
                FROM bifrost_allocation.read_work_outcomes(i.tenant, i.work_id) AS ro
                WHERE ro.revision = i.revision
            ) AS o ON i.revision > 0
            WHERE l.service_schema = $1
              AND l.budget_id = $2
              AND l.phase <> 2
              AND i.work_id = l.work_id
              AND i.generation = l.generation
              AND (g.generation > i.generation OR o.outcome_kind IS NOT NULL)
            LIMIT $3
            """);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(budgetId);
        cmd.Parameters.AddWithValue(limit);
        var launches = new List<WorkflowSupervisorLaunch>();
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            launches.Add(DeserializeLaunch(reader.GetString(0)));
        }

        return launches;
    }

    internal static async Task StoreLaunchOutputAsync(
        NpgsqlConnection connection, string serviceSchema, InProcessLaunchOutputDocument document,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.launch_output
                (service_schema, launch_id, effect_id, activation_id, executable_digest, result_json, expires_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT (service_schema, launch_id) DO UPDATE SET
                effect_id = EXCLUDED.effect_id,
                activation_id = EXCLUDED.activation_id,
                executable_digest = EXCLUDED.executable_digest,
                result_json = EXCLUDED.result_json,
                expires_at = EXCLUDED.expires_at
            """,
            connection);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(document.Id);
        cmd.Parameters.AddWithValue(document.EffectId);
        cmd.Parameters.AddWithValue(document.ActivationId);
        cmd.Parameters.AddWithValue(document.ExecutableDigest);
        cmd.Parameters.AddWithValue(document.ResultJson);
        cmd.Parameters.AddWithValue(document.ExpiresAt);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<InProcessLaunchOutputDocument?> LoadLaunchOutputAsync(
        IDocumentStore documents, Guid launchId, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.Storage.Database.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        return await LoadLaunchOutputAsync(conn, SchemaOf(documents), launchId, cancellationToken);
    }

    internal static async Task<InProcessLaunchOutputDocument?> LoadLaunchOutputAsync(
        NpgsqlConnection connection, string serviceSchema, Guid launchId, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT effect_id, activation_id, executable_digest, result_json, expires_at
            FROM bifrost_allocation.launch_output
            WHERE service_schema = $1 AND launch_id = $2
            """,
            connection);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(launchId);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new InProcessLaunchOutputDocument(
            launchId,
            reader.GetGuid(0),
            reader.GetString(1),
            reader.GetString(2),
            reader.GetString(3),
            await reader.GetFieldValueAsync<DateTimeOffset>(4, cancellationToken));
    }

    internal static async Task DeleteExpiredLaunchOutputsAsync(
        NpgsqlConnection connection, string serviceSchema, DateTimeOffset now, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "DELETE FROM bifrost_allocation.launch_output WHERE service_schema = $1 AND expires_at < $2",
            connection);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(now);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<int> CountLaunchOutputsAsync(
        IDocumentStore documents, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.Storage.Database.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*)::int FROM bifrost_allocation.launch_output WHERE service_schema = $1",
            conn);
        cmd.Parameters.AddWithValue(SchemaOf(documents));
        return (int)(await cmd.ExecuteScalarAsync(cancellationToken))!;
    }

    internal static Task<WorkflowDependencyBucket?> LoadDependencyBucketAsync(
        WorkflowTransactionContext context, string dependencyKey, CancellationToken cancellationToken) =>
        LoadDependencyBucketAsync(context.Transaction.Connection!, context.Transaction, SchemaOf(context), dependencyKey, cancellationToken);

    internal static async Task<WorkflowDependencyBucket?> LoadDependencyBucketAsync(
        IDocumentStore documents, string dependencyKey, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.Storage.Database.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        return await LoadDependencyBucketAsync(conn, null, SchemaOf(documents), dependencyKey, cancellationToken);
    }

    internal static async Task<WorkflowDependencyBucket?> LoadDependencyBucketAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema, string dependencyKey,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT quota_json::text, tokens, refilled_at, operator_adjusted, previous_quota_json::text, adjusted_at
            FROM bifrost_allocation.dependency_bucket
            WHERE service_schema = $1 AND dependency_key = $2
            """,
            connection,
            transaction);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(dependencyKey);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var quota = JsonSerializer.Deserialize(reader.GetString(0), DurableDefaultJsonContext.Default.DurableDependencyQuota)
            ?? throw new InvalidOperationException("Corrupt dependency bucket quota payload.");
        DurableDependencyQuota? previous = await reader.IsDBNullAsync(4, cancellationToken)
            ? null
            : JsonSerializer.Deserialize(reader.GetString(4), DurableDefaultJsonContext.Default.DurableDependencyQuota);
        DateTimeOffset? adjustedAt = await reader.IsDBNullAsync(5, cancellationToken)
            ? null
            : await reader.GetFieldValueAsync<DateTimeOffset>(5, cancellationToken);
        return new WorkflowDependencyBucket(
            dependencyKey,
            quota,
            reader.GetDecimal(1),
            await reader.GetFieldValueAsync<DateTimeOffset>(2, cancellationToken))
        {
            OperatorAdjusted = reader.GetBoolean(3),
            PreviousQuota = previous,
            AdjustedAt = adjustedAt,
        };
    }

    internal static Task StoreDependencyBucketAsync(
        WorkflowTransactionContext context, WorkflowDependencyBucket bucket, CancellationToken cancellationToken) =>
        StoreDependencyBucketAsync(context.Transaction.Connection!, context.Transaction, SchemaOf(context), bucket, cancellationToken);

    internal static async Task StoreDependencyBucketAsync(
        IDocumentStore documents, WorkflowDependencyBucket bucket, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.Storage.Database.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        await StoreDependencyBucketAsync(conn, null, SchemaOf(documents), bucket, cancellationToken);
    }

    internal static async Task StoreDependencyBucketAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema,
        WorkflowDependencyBucket bucket, CancellationToken cancellationToken)
    {
        string quotaJson = JsonSerializer.Serialize(bucket.Quota, DurableDefaultJsonContext.Default.DurableDependencyQuota);
        string? previousJson = bucket.PreviousQuota is null
            ? null
            : JsonSerializer.Serialize(bucket.PreviousQuota, DurableDefaultJsonContext.Default.DurableDependencyQuota);
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.dependency_bucket (
                service_schema, dependency_key, quota_json, tokens, refilled_at,
                operator_adjusted, previous_quota_json, adjusted_at
            )
            VALUES ($1, $2, $3::jsonb, $4, $5, $6, $7::jsonb, $8)
            ON CONFLICT (service_schema, dependency_key) DO UPDATE SET
                quota_json = EXCLUDED.quota_json,
                tokens = EXCLUDED.tokens,
                refilled_at = EXCLUDED.refilled_at,
                operator_adjusted = EXCLUDED.operator_adjusted,
                previous_quota_json = EXCLUDED.previous_quota_json,
                adjusted_at = EXCLUDED.adjusted_at
            """,
            connection,
            transaction);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(bucket.Id);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Jsonb, quotaJson);
        cmd.Parameters.AddWithValue(bucket.Tokens);
        cmd.Parameters.AddWithValue(bucket.RefilledAt);
        cmd.Parameters.AddWithValue(bucket.OperatorAdjusted);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Jsonb, (object?)previousJson ?? DBNull.Value);
        cmd.Parameters.AddWithValue(NpgsqlDbType.TimestampTz, (object?)bucket.AdjustedAt ?? DBNull.Value);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<WorkflowOperation?> LoadOperationAsync(
        WorkflowTransactionContext context, string operationId, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT payload::text FROM bifrost_allocation.inline_operation WHERE service_schema = $1 AND operation_id = $2",
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(SchemaOf(context));
        cmd.Parameters.AddWithValue(operationId);
        return await cmd.ExecuteScalarAsync(cancellationToken) is string json
            ? DeserializeOperation(json)
            : null;
    }

    internal static async Task StoreOperationAsync(
        WorkflowTransactionContext context, WorkflowOperation operation, CancellationToken cancellationToken)
    {
        string payloadJson = JsonSerializer.Serialize(operation, DurableDefaultJsonContext.Default.WorkflowOperation);
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.inline_operation (
                service_schema, operation_id, tenant, work_id, launch_id, resource_key,
                phase, holding, reason, retry_at, payload
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb)
            ON CONFLICT (service_schema, operation_id) DO UPDATE SET
                tenant = EXCLUDED.tenant,
                work_id = EXCLUDED.work_id,
                launch_id = EXCLUDED.launch_id,
                resource_key = EXCLUDED.resource_key,
                phase = EXCLUDED.phase,
                holding = EXCLUDED.holding,
                reason = EXCLUDED.reason,
                retry_at = EXCLUDED.retry_at,
                payload = EXCLUDED.payload
            """,
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(SchemaOf(context));
        cmd.Parameters.AddWithValue(operation.Id);
        cmd.Parameters.AddWithValue(operation.Tenant);
        cmd.Parameters.AddWithValue(operation.WorkId);
        cmd.Parameters.AddWithValue(operation.LaunchId);
        cmd.Parameters.AddWithValue(operation.Resource);
        cmd.Parameters.AddWithValue((int)operation.Phase);
        cmd.Parameters.AddWithValue(operation.Holding);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Text, (object?)operation.Reason ?? DBNull.Value);
        cmd.Parameters.AddWithValue(NpgsqlDbType.TimestampTz, (object?)operation.RetryAt ?? DBNull.Value);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Jsonb, payloadJson);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<IReadOnlyList<WorkflowOperation>> ListHoldingOperationsByLaunchAsync(
        WorkflowTransactionContext context, Guid launchId, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT payload::text
            FROM bifrost_allocation.inline_operation
            WHERE service_schema = $1 AND launch_id = $2 AND holding
            """,
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(SchemaOf(context));
        cmd.Parameters.AddWithValue(launchId);
        return await ReadOperationsAsync(cmd, cancellationToken);
    }

    internal static async Task<bool> HasHoldingOperationForWorkAsync(
        WorkflowTransactionContext context, Guid workId, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT EXISTS(
                SELECT 1
                FROM bifrost_allocation.inline_operation
                WHERE service_schema = $1 AND work_id = $2 AND holding
            )
            """,
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(SchemaOf(context));
        cmd.Parameters.AddWithValue(workId);
        return (bool)(await cmd.ExecuteScalarAsync(cancellationToken))!;
    }

    internal static async Task<int> CountHoldingOperationsByResourceAsync(
        WorkflowTransactionContext context, string resourceKey, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT count(*)::int
            FROM bifrost_allocation.inline_operation
            WHERE service_schema = $1 AND resource_key = $2 AND holding
            """,
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(SchemaOf(context));
        cmd.Parameters.AddWithValue(resourceKey);
        return (int)(await cmd.ExecuteScalarAsync(cancellationToken))!;
    }

    internal static async Task<IReadOnlyList<WorkflowOperation>> ListWaitingOperationsByResourceAsync(
        WorkflowTransactionContext context, string resourceKey, DateTimeOffset now, int limit,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT payload::text
            FROM bifrost_allocation.inline_operation
            WHERE service_schema = $1
              AND resource_key = $2
              AND reason = 'operation-capacity'
              AND retry_at > $3
            ORDER BY retry_at ASC
            LIMIT $4
            """,
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(SchemaOf(context));
        cmd.Parameters.AddWithValue(resourceKey);
        cmd.Parameters.AddWithValue(now);
        cmd.Parameters.AddWithValue(limit);
        return await ReadOperationsAsync(cmd, cancellationToken);
    }

    internal static async Task<IReadOnlyList<WorkflowOperation>> ListOperationsAsync(
        IDocumentStore documents, Guid? workId = null, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.Storage.Database.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        string sql = workId.HasValue
            ? "SELECT payload::text FROM bifrost_allocation.inline_operation WHERE service_schema = $1 AND work_id = $2"
            : "SELECT payload::text FROM bifrost_allocation.inline_operation WHERE service_schema = $1";
        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue(SchemaOf(documents));
        if (workId.HasValue)
        {
            cmd.Parameters.AddWithValue(workId.Value);
        }

        return await ReadOperationsAsync(cmd, cancellationToken);
    }

    internal static async Task InsertDependencyTransitionAsync(
        WorkflowTransactionContext context, WorkflowDependencyTransition transition, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.dependency_transition (
                service_schema, work_id, revision, launch_number, recorded_at,
                phase, retired, permit_held, wait_count
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
            """,
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(SchemaOf(context));
        cmd.Parameters.AddWithValue(transition.WorkId);
        cmd.Parameters.AddWithValue(transition.Revision);
        cmd.Parameters.AddWithValue(transition.Launch);
        cmd.Parameters.AddWithValue(transition.RecordedAt);
        cmd.Parameters.AddWithValue((int)transition.Phase);
        cmd.Parameters.AddWithValue(transition.Retired);
        cmd.Parameters.AddWithValue(transition.PermitHeld);
        cmd.Parameters.AddWithValue(transition.WaitCount);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<IReadOnlyList<WorkflowDependencyTransition>> ListDependencyTransitionsAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema, Guid workId,
        long afterRevision, int limit, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT revision, launch_number, recorded_at, phase, retired, permit_held, wait_count
            FROM bifrost_allocation.dependency_transition
            WHERE service_schema = $1 AND work_id = $2 AND revision > $3
            ORDER BY revision ASC
            LIMIT $4
            """,
            connection,
            transaction);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(workId);
        cmd.Parameters.AddWithValue(afterRevision);
        cmd.Parameters.AddWithValue(limit);
        var list = new List<WorkflowDependencyTransition>();
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            long rev = reader.GetInt64(0);
            list.Add(new WorkflowDependencyTransition(
                $"{workId:N}/{rev}",
                workId,
                rev,
                reader.GetInt32(1),
                await reader.GetFieldValueAsync<DateTimeOffset>(2, cancellationToken),
                (SupervisorLaunchPhase)reader.GetInt32(3),
                reader.GetBoolean(4),
                reader.GetBoolean(5),
                reader.GetInt64(6)));
        }

        return list;
    }

    internal static async Task<int> CountDependencyTransitionsAsync(
        IDocumentStore documents, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.Storage.Database.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*)::int FROM bifrost_allocation.dependency_transition WHERE service_schema = $1",
            conn);
        cmd.Parameters.AddWithValue(SchemaOf(documents));
        return (int)(await cmd.ExecuteScalarAsync(cancellationToken))!;
    }

    internal static async Task<int> CountPendingBatchItemsByBudgetAsync(
        WorkflowTransactionContext context, string budget, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*)::int FROM bifrost_allocation.batch_item WHERE service_schema = $1 AND budget = $2 AND pending",
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(SchemaOf(context));
        cmd.Parameters.AddWithValue(budget);
        return (int)(await cmd.ExecuteScalarAsync(cancellationToken))!;
    }

    internal static async Task<int> CountPendingBatchItemsByPartitionAsync(
        WorkflowTransactionContext context, string partitionKey, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*)::int FROM bifrost_allocation.batch_item WHERE service_schema = $1 AND partition_key = $2 AND pending",
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(SchemaOf(context));
        cmd.Parameters.AddWithValue(partitionKey);
        return (int)(await cmd.ExecuteScalarAsync(cancellationToken))!;
    }

    internal static async Task<WorkflowBatchGroup?> FindOpenBatchGroupAsync(
        WorkflowTransactionContext context, string partitionKey, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT payload::text
            FROM bifrost_allocation.batch_group
            WHERE service_schema = $1 AND partition_key = $2 AND is_open
            """,
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(SchemaOf(context));
        cmd.Parameters.AddWithValue(partitionKey);
        var groups = await ReadBatchGroupsAsync(cmd, cancellationToken);
        return groups.Count switch
        {
            0 => null,
            1 => groups[0],
            _ => throw new InvalidOperationException("Multiple open batch groups exist for one partition."),
        };
    }

    internal static async Task<string> FindBatchGroupPartitionAsync(
        WorkflowTransactionContext context, Guid groupId, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT partition_key FROM bifrost_allocation.batch_group WHERE service_schema = $1 AND group_id = $2",
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(SchemaOf(context));
        cmd.Parameters.AddWithValue(groupId);
        return await cmd.ExecuteScalarAsync(cancellationToken) as string
            ?? throw new InvalidOperationException("Missing group for this batch.");
    }

    internal static Task<WorkflowBatchGroup?> LoadBatchGroupAsync(
        WorkflowTransactionContext context, Guid groupId, CancellationToken cancellationToken) =>
        LoadBatchGroupAsync(context.Transaction.Connection!, context.Transaction, SchemaOf(context), groupId, cancellationToken);

    internal static async Task<WorkflowBatchGroup?> LoadBatchGroupAsync(
        IDocumentStore documents, Guid groupId, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.Storage.Database.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        return await LoadBatchGroupAsync(conn, null, SchemaOf(documents), groupId, cancellationToken);
    }

    internal static async Task<WorkflowBatchGroup?> LoadBatchGroupAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema, Guid groupId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT payload::text FROM bifrost_allocation.batch_group WHERE service_schema = $1 AND group_id = $2",
            connection,
            transaction);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(groupId);
        return await cmd.ExecuteScalarAsync(cancellationToken) is string json
            ? DeserializeBatchGroup(json)
            : null;
    }

    internal static Task InsertBatchGroupAsync(
        WorkflowTransactionContext context, WorkflowBatchGroup group, CancellationToken cancellationToken) =>
        WriteBatchGroupAsync(context.Transaction.Connection!, context.Transaction, SchemaOf(context), group, upsert: false, cancellationToken);

    internal static Task StoreBatchGroupAsync(
        WorkflowTransactionContext context, WorkflowBatchGroup group, CancellationToken cancellationToken) =>
        WriteBatchGroupAsync(context.Transaction.Connection!, context.Transaction, SchemaOf(context), group, upsert: true, cancellationToken);

    internal static async Task StoreBatchGroupAsync(
        IDocumentStore documents, WorkflowBatchGroup group, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.Storage.Database.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        await WriteBatchGroupAsync(conn, null, SchemaOf(documents), group, upsert: true, cancellationToken);
    }

    private static async Task WriteBatchGroupAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema,
        WorkflowBatchGroup group, bool upsert, CancellationToken cancellationToken)
    {
        string payloadJson = JsonSerializer.Serialize(group, DurableDefaultJsonContext.Default.WorkflowBatchGroup);
        string activationId = group.Template.Visit.Intent.Run.ActivationId ?? string.Empty;
        string sql = upsert
            ? """
              INSERT INTO bifrost_allocation.batch_group (
                  service_schema, group_id, budget, partition_key, is_open, settled,
                  has_review, activation_id, check_at, cleanup_at, payload
              )
              VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb)
              ON CONFLICT (service_schema, group_id) DO UPDATE SET
                  budget = EXCLUDED.budget,
                  partition_key = EXCLUDED.partition_key,
                  is_open = EXCLUDED.is_open,
                  settled = EXCLUDED.settled,
                  has_review = EXCLUDED.has_review,
                  activation_id = EXCLUDED.activation_id,
                  check_at = EXCLUDED.check_at,
                  cleanup_at = EXCLUDED.cleanup_at,
                  payload = EXCLUDED.payload
              """
            : """
              INSERT INTO bifrost_allocation.batch_group (
                  service_schema, group_id, budget, partition_key, is_open, settled,
                  has_review, activation_id, check_at, cleanup_at, payload
              )
              VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb)
              """;
        await using var cmd = new NpgsqlCommand(sql, connection, transaction);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(group.Id);
        cmd.Parameters.AddWithValue(group.Budget);
        cmd.Parameters.AddWithValue(group.Partition);
        cmd.Parameters.AddWithValue(group.Open);
        cmd.Parameters.AddWithValue(group.Settled);
        cmd.Parameters.AddWithValue(group.HasReview);
        cmd.Parameters.AddWithValue(activationId);
        cmd.Parameters.AddWithValue(NpgsqlDbType.TimestampTz, (object?)group.CheckAt ?? DBNull.Value);
        cmd.Parameters.AddWithValue(NpgsqlDbType.TimestampTz, (object?)group.CleanupAt ?? DBNull.Value);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Jsonb, payloadJson);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task DeleteBatchGroupAsync(
        WorkflowTransactionContext context, Guid groupId, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "DELETE FROM bifrost_allocation.batch_group WHERE service_schema = $1 AND group_id = $2",
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(SchemaOf(context));
        cmd.Parameters.AddWithValue(groupId);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<IReadOnlyList<WorkflowBatchGroup>> ListDueBatchGroupsAsync(
        NpgsqlDataSource dataSource, string serviceSchema, DateTimeOffset observed, string[] supportedActivations,
        int skip, int take, CancellationToken cancellationToken)
    {
        await using var cmd = dataSource.CreateCommand(
            """
            SELECT payload::text
            FROM bifrost_allocation.batch_group
            WHERE service_schema = $1
              AND check_at <= $2
              AND activation_id = ANY($3)
            ORDER BY check_at ASC, group_id ASC
            OFFSET $4
            LIMIT $5
            """);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(observed);
        cmd.Parameters.AddWithValue(supportedActivations);
        cmd.Parameters.AddWithValue(skip);
        cmd.Parameters.AddWithValue(take);
        return await ReadBatchGroupsAsync(cmd, cancellationToken);
    }

    internal static async Task<IReadOnlyList<WorkflowBatchGroup>> ListExpiredBatchGroupsAsync(
        NpgsqlDataSource dataSource, string serviceSchema, DateTimeOffset now, int limit,
        CancellationToken cancellationToken)
    {
        await using var cmd = dataSource.CreateCommand(
            """
            SELECT payload::text
            FROM bifrost_allocation.batch_group
            WHERE service_schema = $1 AND cleanup_at <= $2
            ORDER BY cleanup_at ASC
            LIMIT $3
            """);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(now);
        cmd.Parameters.AddWithValue(limit);
        return await ReadBatchGroupsAsync(cmd, cancellationToken);
    }

    internal static async Task<IReadOnlyList<WorkflowBatchGroup>> ListBatchGroupsAsync(
        IDocumentStore documents, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.Storage.Database.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            "SELECT payload::text FROM bifrost_allocation.batch_group WHERE service_schema = $1",
            conn);
        cmd.Parameters.AddWithValue(SchemaOf(documents));
        return await ReadBatchGroupsAsync(cmd, cancellationToken);
    }

    internal static Task<WorkflowBatchItem?> LoadBatchItemAsync(
        WorkflowTransactionContext context, Guid itemId, CancellationToken cancellationToken) =>
        LoadBatchItemAsync(context.Transaction.Connection!, context.Transaction, SchemaOf(context), itemId, cancellationToken);

    internal static async Task<WorkflowBatchItem?> LoadBatchItemAsync(
        IDocumentStore documents, Guid itemId, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.Storage.Database.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        return await LoadBatchItemAsync(conn, null, SchemaOf(documents), itemId, cancellationToken);
    }

    internal static async Task<WorkflowBatchItem?> LoadBatchItemAsync(
        NpgsqlDataSource dataSource, string serviceSchema, Guid itemId, CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        return await LoadBatchItemAsync(conn, null, serviceSchema, itemId, cancellationToken);
    }

    internal static async Task<WorkflowBatchItem?> LoadBatchItemAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema, Guid itemId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT payload::text FROM bifrost_allocation.batch_item WHERE service_schema = $1 AND item_id = $2",
            connection,
            transaction);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(itemId);
        return await cmd.ExecuteScalarAsync(cancellationToken) is string json
            ? DeserializeBatchItem(json)
            : null;
    }

    internal static async Task<IReadOnlyList<WorkflowBatchItem>> LoadBatchItemsByIdsAsync(
        WorkflowTransactionContext context, Guid[] itemIds, CancellationToken cancellationToken)
    {
        if (itemIds.Length == 0)
        {
            return [];
        }

        await using var cmd = new NpgsqlCommand(
            "SELECT payload::text FROM bifrost_allocation.batch_item WHERE service_schema = $1 AND item_id = ANY($2)",
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(SchemaOf(context));
        cmd.Parameters.AddWithValue(itemIds);
        return await ReadBatchItemsAsync(cmd, cancellationToken);
    }

    internal static async Task<IReadOnlyList<WorkflowBatchItem>> ListBatchItemsByGroupAsync(
        WorkflowTransactionContext context, Guid groupId, int limit, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT payload::text
            FROM bifrost_allocation.batch_item
            WHERE service_schema = $1 AND group_id = $2
            LIMIT $3
            """,
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(SchemaOf(context));
        cmd.Parameters.AddWithValue(groupId);
        cmd.Parameters.AddWithValue(limit);
        return await ReadBatchItemsAsync(cmd, cancellationToken);
    }

    internal static Task InsertBatchItemAsync(
        WorkflowTransactionContext context, WorkflowBatchItem item, CancellationToken cancellationToken) =>
        WriteBatchItemAsync(context.Transaction.Connection!, context.Transaction, SchemaOf(context), item, upsert: false, cancellationToken);

    internal static Task StoreBatchItemAsync(
        WorkflowTransactionContext context, WorkflowBatchItem item, CancellationToken cancellationToken) =>
        WriteBatchItemAsync(context.Transaction.Connection!, context.Transaction, SchemaOf(context), item, upsert: true, cancellationToken);

    internal static async Task StoreBatchItemAsync(
        IDocumentStore documents, WorkflowBatchItem item, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.Storage.Database.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        await WriteBatchItemAsync(conn, null, SchemaOf(documents), item, upsert: true, cancellationToken);
    }

    private static async Task WriteBatchItemAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema,
        WorkflowBatchItem item, bool upsert, CancellationToken cancellationToken)
    {
        string payloadJson = JsonSerializer.Serialize(item, DurableDefaultJsonContext.Default.WorkflowBatchItem);
        string sql = upsert
            ? """
              INSERT INTO bifrost_allocation.batch_item (
                  service_schema, item_id, tenant, budget, partition_key, group_id, pending, state, payload
              )
              VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb)
              ON CONFLICT (service_schema, item_id) DO UPDATE SET
                  tenant = EXCLUDED.tenant,
                  budget = EXCLUDED.budget,
                  partition_key = EXCLUDED.partition_key,
                  group_id = EXCLUDED.group_id,
                  pending = EXCLUDED.pending,
                  state = EXCLUDED.state,
                  payload = EXCLUDED.payload
              """
            : """
              INSERT INTO bifrost_allocation.batch_item (
                  service_schema, item_id, tenant, budget, partition_key, group_id, pending, state, payload
              )
              VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb)
              """;
        await using var cmd = new NpgsqlCommand(sql, connection, transaction);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(item.Id);
        cmd.Parameters.AddWithValue(item.Tenant);
        cmd.Parameters.AddWithValue(item.Budget);
        cmd.Parameters.AddWithValue(item.Partition);
        cmd.Parameters.AddWithValue(item.Group);
        cmd.Parameters.AddWithValue(item.Pending);
        cmd.Parameters.AddWithValue((int)item.State);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Jsonb, payloadJson);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task DeleteBatchItemsAsync(
        WorkflowTransactionContext context, Guid[] itemIds, CancellationToken cancellationToken)
    {
        if (itemIds.Length == 0)
        {
            return;
        }

        await using var cmd = new NpgsqlCommand(
            "DELETE FROM bifrost_allocation.batch_item WHERE service_schema = $1 AND item_id = ANY($2)",
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(SchemaOf(context));
        cmd.Parameters.AddWithValue(itemIds);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<int> CountBatchItemsAsync(
        IDocumentStore documents, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.Storage.Database.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*)::int FROM bifrost_allocation.batch_item WHERE service_schema = $1",
            conn);
        cmd.Parameters.AddWithValue(SchemaOf(documents));
        return (int)(await cmd.ExecuteScalarAsync(cancellationToken))!;
    }

    internal static async Task<WorkflowReconciliationDocument?> LoadReconciliationCaseAsync(
        WorkflowTransactionContext context, string caseId, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT tenant, scope, generation, invocation_id, revision, reason, opened_at, recovered_by, recovered_at
            FROM bifrost_allocation.reconciliation_case
            WHERE service_schema = $1 AND case_id = $2
            """,
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(SchemaOf(context));
        cmd.Parameters.AddWithValue(caseId);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken)
            ? await ReadReconciliationRowAsync(caseId, reader, cancellationToken)
            : null;
    }

    internal static async Task<bool> InsertReconciliationCaseIfAbsentAsync(
        WorkflowTransactionContext context, WorkflowReconciliationDocument document, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.reconciliation_case (
                service_schema, case_id, tenant, scope, generation, invocation_id,
                revision, reason, opened_at, recovered_by, recovered_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
            ON CONFLICT (service_schema, case_id) DO NOTHING
            """,
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(SchemaOf(context));
        cmd.Parameters.AddWithValue(document.Id);
        cmd.Parameters.AddWithValue(document.Address.Tenant);
        cmd.Parameters.AddWithValue(document.Address.Scope);
        cmd.Parameters.AddWithValue(document.Address.Generation);
        cmd.Parameters.AddWithValue(document.Address.InvocationId);
        cmd.Parameters.AddWithValue(document.Revision);
        cmd.Parameters.AddWithValue(document.Reason);
        cmd.Parameters.AddWithValue(document.OpenedAt);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Text, (object?)document.RecoveredBy ?? DBNull.Value);
        cmd.Parameters.AddWithValue(NpgsqlDbType.TimestampTz, (object?)document.RecoveredAt ?? DBNull.Value);
        return await cmd.ExecuteNonQueryAsync(cancellationToken) == 1;
    }

    internal static async Task StoreReconciliationCaseAsync(
        WorkflowTransactionContext context, WorkflowReconciliationDocument document, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.reconciliation_case (
                service_schema, case_id, tenant, scope, generation, invocation_id,
                revision, reason, opened_at, recovered_by, recovered_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
            ON CONFLICT (service_schema, case_id) DO UPDATE SET
                recovered_by = EXCLUDED.recovered_by,
                recovered_at = EXCLUDED.recovered_at
            """,
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(SchemaOf(context));
        cmd.Parameters.AddWithValue(document.Id);
        cmd.Parameters.AddWithValue(document.Address.Tenant);
        cmd.Parameters.AddWithValue(document.Address.Scope);
        cmd.Parameters.AddWithValue(document.Address.Generation);
        cmd.Parameters.AddWithValue(document.Address.InvocationId);
        cmd.Parameters.AddWithValue(document.Revision);
        cmd.Parameters.AddWithValue(document.Reason);
        cmd.Parameters.AddWithValue(document.OpenedAt);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Text, (object?)document.RecoveredBy ?? DBNull.Value);
        cmd.Parameters.AddWithValue(NpgsqlDbType.TimestampTz, (object?)document.RecoveredAt ?? DBNull.Value);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<IReadOnlyList<WorkflowReconciliationDocument>> ListReconciliationCasesAsync(
        IDocumentStore documents, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.Storage.Database.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT case_id, tenant, scope, generation, invocation_id, revision, reason, opened_at, recovered_by, recovered_at
            FROM bifrost_allocation.reconciliation_case
            WHERE service_schema = $1
            ORDER BY opened_at ASC
            """,
            conn);
        cmd.Parameters.AddWithValue(SchemaOf(documents));
        var list = new List<WorkflowReconciliationDocument>();
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            string id = reader.GetString(0);
            var address = new DispatchAddress(
                reader.GetString(1),
                reader.GetString(2),
                reader.GetInt64(3),
                reader.GetGuid(4));
            list.Add(new WorkflowReconciliationDocument(
                id,
                address,
                reader.GetInt64(5),
                reader.GetString(6),
                await reader.GetFieldValueAsync<DateTimeOffset>(7, cancellationToken))
            {
                RecoveredBy = await reader.IsDBNullAsync(8, cancellationToken) ? null : reader.GetString(8),
                RecoveredAt = await reader.IsDBNullAsync(9, cancellationToken)
                    ? null
                    : await reader.GetFieldValueAsync<DateTimeOffset>(9, cancellationToken),
            });
        }

        return list;
    }

    internal static Task<WorkflowInferenceEvidenceDocument?> LoadInferenceEvidenceAsync(
        WorkflowTransactionContext context, string evidenceId, CancellationToken cancellationToken) =>
        LoadInferenceEvidenceAsync(context.Transaction.Connection!, context.Transaction, SchemaOf(context), evidenceId, cancellationToken);

    internal static async Task<WorkflowInferenceEvidenceDocument?> LoadInferenceEvidenceAsync(
        NpgsqlDataSource dataSource, string serviceSchema, string evidenceId, CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        return await LoadInferenceEvidenceAsync(conn, null, serviceSchema, evidenceId, cancellationToken);
    }

    internal static async Task<WorkflowInferenceEvidenceDocument?> LoadInferenceEvidenceAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema, string evidenceId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT payload::text FROM bifrost_allocation.inference_evidence WHERE service_schema = $1 AND evidence_id = $2",
            connection,
            transaction);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(evidenceId);
        return await cmd.ExecuteScalarAsync(cancellationToken) is string json
            ? DeserializeInferenceEvidence(json)
            : null;
    }

    internal static async Task InsertInferenceEvidenceAsync(
        WorkflowTransactionContext context, WorkflowInferenceEvidenceDocument document, CancellationToken cancellationToken)
    {
        string payloadJson = JsonSerializer.Serialize(document, DurableDefaultJsonContext.Default.WorkflowInferenceEvidenceDocument);
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.inference_evidence (service_schema, evidence_id, payload)
            VALUES ($1, $2, $3::jsonb)
            """,
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(SchemaOf(context));
        cmd.Parameters.AddWithValue(document.Id);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Jsonb, payloadJson);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<IReadOnlyList<WorkflowInferenceEvidenceDocument>> ListInferenceEvidenceAsync(
        IDocumentStore documents, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.Storage.Database.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            "SELECT payload::text FROM bifrost_allocation.inference_evidence WHERE service_schema = $1",
            conn);
        cmd.Parameters.AddWithValue(SchemaOf(documents));
        var list = new List<WorkflowInferenceEvidenceDocument>();
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            list.Add(DeserializeInferenceEvidence(reader.GetString(0)));
        }

        return list;
    }

    private static async Task<WorkflowReconciliationDocument> ReadReconciliationRowAsync(
        string caseId, NpgsqlDataReader reader, CancellationToken cancellationToken)
    {
        var address = new DispatchAddress(
            reader.GetString(0),
            reader.GetString(1),
            reader.GetInt64(2),
            reader.GetGuid(3));
        return new WorkflowReconciliationDocument(
            caseId,
            address,
            reader.GetInt64(4),
            reader.GetString(5),
            await reader.GetFieldValueAsync<DateTimeOffset>(6, cancellationToken))
        {
            RecoveredBy = await reader.IsDBNullAsync(7, cancellationToken) ? null : reader.GetString(7),
            RecoveredAt = await reader.IsDBNullAsync(8, cancellationToken)
                ? null
                : await reader.GetFieldValueAsync<DateTimeOffset>(8, cancellationToken),
        };
    }

    private static async Task<IReadOnlyList<WorkflowOperation>> ReadOperationsAsync(
        NpgsqlCommand command, CancellationToken cancellationToken)
    {
        var list = new List<WorkflowOperation>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            list.Add(DeserializeOperation(reader.GetString(0)));
        }

        return list;
    }

    private static async Task<IReadOnlyList<WorkflowBatchGroup>> ReadBatchGroupsAsync(
        NpgsqlCommand command, CancellationToken cancellationToken)
    {
        var list = new List<WorkflowBatchGroup>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            list.Add(DeserializeBatchGroup(reader.GetString(0)));
        }

        return list;
    }

    private static async Task<IReadOnlyList<WorkflowBatchItem>> ReadBatchItemsAsync(
        NpgsqlCommand command, CancellationToken cancellationToken)
    {
        var list = new List<WorkflowBatchItem>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            list.Add(DeserializeBatchItem(reader.GetString(0)));
        }

        return list;
    }

    private static WorkflowSupervisorLaunch DeserializeLaunch(string json) =>
        JsonSerializer.Deserialize(json, DurableDefaultJsonContext.Default.WorkflowSupervisorLaunch)
        ?? throw new InvalidOperationException("Corrupt supervisor launch payload.");

    private static WorkflowOperation DeserializeOperation(string json) =>
        JsonSerializer.Deserialize(json, DurableDefaultJsonContext.Default.WorkflowOperation)
        ?? throw new InvalidOperationException("Corrupt inline operation payload.");

    private static WorkflowBatchGroup DeserializeBatchGroup(string json) =>
        JsonSerializer.Deserialize(json, DurableDefaultJsonContext.Default.WorkflowBatchGroup)
        ?? throw new InvalidOperationException("Corrupt batch group payload.");

    private static WorkflowBatchItem DeserializeBatchItem(string json) =>
        JsonSerializer.Deserialize(json, DurableDefaultJsonContext.Default.WorkflowBatchItem)
        ?? throw new InvalidOperationException("Corrupt batch item payload.");

    private static WorkflowInferenceEvidenceDocument DeserializeInferenceEvidence(string json) =>
        JsonSerializer.Deserialize(json, DurableDefaultJsonContext.Default.WorkflowInferenceEvidenceDocument)
        ?? throw new InvalidOperationException("Corrupt inference evidence payload.");

    private static readonly DurableDefaultJsonContext LegacyMartenJsonContext =
        new(new JsonSerializerOptions { PropertyNameCaseInsensitive = true });

    private static bool IsSafeSchemaIdentifier(string identifier)
    {
        if (string.IsNullOrEmpty(identifier) || char.IsDigit(identifier[0]))
        {
            return false;
        }

        for (int i = 0; i < identifier.Length; i++)
        {
            char c = identifier[i];
            if (!char.IsLetterOrDigit(c) && c != '_')
            {
                return false;
            }
        }

        return true;
    }

    internal static async Task MigrateLegacyMartenDocumentsAsync(
        NpgsqlDataSource dataSource,
        string serviceSchema,
        CancellationToken cancellationToken)
    {
        if (!IsSafeSchemaIdentifier(serviceSchema))
        {
            return;
        }

        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        var presentTables = new HashSet<string>(StringComparer.Ordinal);
        await using (var tablesCmd = new NpgsqlCommand(
            """
            SELECT tablename
            FROM pg_catalog.pg_tables
            WHERE schemaname = $1
              AND tablename IN (
                  'mt_doc_workflowreconciliationdocument',
                  'mt_doc_workflowbatchgroup',
                  'mt_doc_workflowbatchitem',
                  'mt_doc_inprocesslaunchoutputdocument',
                  'mt_doc_workflowsupervisorlaunch',
                  'mt_doc_workflowsupervisorbudget',
                  'mt_doc_workflowdependencybucket',
                  'mt_doc_workflowoperation',
                  'mt_doc_workflowdependencytransition',
                  'mt_doc_workflowinferenceevidencedocument',
                  'mt_doc_workflowdeliverydocument',
                  'mt_doc_workflowemissionreceipt'
              )
            """,
            conn))
        {
            tablesCmd.Parameters.AddWithValue(serviceSchema);
            await using var reader = await tablesCmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                presentTables.Add(reader.GetString(0));
            }
        }

        if (presentTables.Count == 0)
        {
            return;
        }

        await using var import = await conn.BeginTransactionAsync(cancellationToken);
        await using (var mark = new NpgsqlCommand(
            "INSERT INTO bifrost_allocation.legacy_import (service_schema) VALUES ($1) ON CONFLICT DO NOTHING",
            conn,
            import))
        {
            mark.Parameters.AddWithValue(serviceSchema);
            if (await mark.ExecuteNonQueryAsync(cancellationToken) == 0)
            {
                await import.RollbackAsync(cancellationToken);
                return;
            }
        }

        if (presentTables.Contains("mt_doc_workflowreconciliationdocument"))
        {
            foreach (string json in await ReadLegacyJsonRowsAsync(conn, serviceSchema, "mt_doc_workflowreconciliationdocument", cancellationToken))
            {
                if (JsonSerializer.Deserialize(json, LegacyMartenJsonContext.WorkflowReconciliationDocument) is { } doc)
                {
                    await using var cmd = new NpgsqlCommand(
                        """
                        INSERT INTO bifrost_allocation.reconciliation_case (
                            service_schema, case_id, tenant, scope, generation, invocation_id,
                            revision, reason, opened_at, recovered_by, recovered_at
                        )
                        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
                        ON CONFLICT (service_schema, case_id) DO NOTHING
                        """,
                        conn);
                    cmd.Parameters.AddWithValue(serviceSchema);
                    cmd.Parameters.AddWithValue(doc.Id);
                    cmd.Parameters.AddWithValue(doc.Address.Tenant);
                    cmd.Parameters.AddWithValue(doc.Address.Scope);
                    cmd.Parameters.AddWithValue(doc.Address.Generation);
                    cmd.Parameters.AddWithValue(doc.Address.InvocationId);
                    cmd.Parameters.AddWithValue(doc.Revision);
                    cmd.Parameters.AddWithValue(doc.Reason);
                    cmd.Parameters.AddWithValue(doc.OpenedAt);
                    cmd.Parameters.AddWithValue(NpgsqlDbType.Text, (object?)doc.RecoveredBy ?? DBNull.Value);
                    cmd.Parameters.AddWithValue(NpgsqlDbType.TimestampTz, (object?)doc.RecoveredAt ?? DBNull.Value);
                    await cmd.ExecuteNonQueryAsync(cancellationToken);
                }
            }
        }

        if (presentTables.Contains("mt_doc_workflowbatchgroup"))
        {
            foreach (string json in await ReadLegacyJsonRowsAsync(conn, serviceSchema, "mt_doc_workflowbatchgroup", cancellationToken))
            {
                if (JsonSerializer.Deserialize(json, LegacyMartenJsonContext.WorkflowBatchGroup) is { } group)
                {
                    await WriteBatchGroupAsync(conn, import, serviceSchema, group, upsert: true, cancellationToken);
                }
            }
        }

        if (presentTables.Contains("mt_doc_workflowbatchitem"))
        {
            foreach (string json in await ReadLegacyJsonRowsAsync(conn, serviceSchema, "mt_doc_workflowbatchitem", cancellationToken))
            {
                if (JsonSerializer.Deserialize(json, LegacyMartenJsonContext.WorkflowBatchItem) is { } item)
                {
                    await WriteBatchItemAsync(conn, import, serviceSchema, item, upsert: true, cancellationToken);
                }
            }
        }

        if (presentTables.Contains("mt_doc_inprocesslaunchoutputdocument"))
        {
            foreach (string json in await ReadLegacyJsonRowsAsync(conn, serviceSchema, "mt_doc_inprocesslaunchoutputdocument", cancellationToken))
            {
                if (JsonSerializer.Deserialize(json, LegacyMartenJsonContext.InProcessLaunchOutputDocument) is { } output)
                {
                    await StoreLaunchOutputAsync(conn, serviceSchema, output, cancellationToken);
                }
            }
        }

        if (presentTables.Contains("mt_doc_workflowsupervisorlaunch"))
        {
            foreach (string json in await ReadLegacyJsonRowsAsync(conn, serviceSchema, "mt_doc_workflowsupervisorlaunch", cancellationToken))
            {
                if (JsonSerializer.Deserialize(json, LegacyMartenJsonContext.WorkflowSupervisorLaunch) is { } launch)
                {
                    await WriteLaunchAsync(conn, import, serviceSchema, launch, upsert: true, cancellationToken);
                }
            }
        }

        if (presentTables.Contains("mt_doc_workflowsupervisorbudget"))
        {
            foreach (string json in await ReadLegacyJsonRowsAsync(conn, serviceSchema, "mt_doc_workflowsupervisorbudget", cancellationToken))
            {
                if (JsonSerializer.Deserialize(json, LegacyMartenJsonContext.WorkflowSupervisorBudget) is { } budget)
                {
                    string limitsJson = JsonSerializer.Serialize(budget.Limits, DurableDefaultJsonContext.Default.SupervisorLimits);
                    await using var cmd = new NpgsqlCommand(
                        """
                        INSERT INTO bifrost_allocation.supervisor_budget
                            (service_schema, budget_id, limits_json, cpu, providers, waits, spend)
                        VALUES ($1, $2, $3::jsonb, $4, $5, $6, $7)
                        ON CONFLICT (service_schema, budget_id) DO NOTHING
                        """,
                        conn);
                    cmd.Parameters.AddWithValue(serviceSchema);
                    cmd.Parameters.AddWithValue(budget.Id);
                    cmd.Parameters.AddWithValue(NpgsqlDbType.Jsonb, limitsJson);
                    cmd.Parameters.AddWithValue(budget.Cpu);
                    cmd.Parameters.AddWithValue(budget.Providers);
                    cmd.Parameters.AddWithValue(budget.Waits);
                    cmd.Parameters.AddWithValue(budget.Spend);
                    await cmd.ExecuteNonQueryAsync(cancellationToken);
                }
            }
        }

        if (presentTables.Contains("mt_doc_workflowdependencybucket"))
        {
            foreach (string json in await ReadLegacyJsonRowsAsync(conn, serviceSchema, "mt_doc_workflowdependencybucket", cancellationToken))
            {
                if (JsonSerializer.Deserialize(json, LegacyMartenJsonContext.WorkflowDependencyBucket) is { } bucket)
                {
                    await StoreDependencyBucketAsync(conn, import, serviceSchema, bucket, cancellationToken);
                }
            }
        }

        if (presentTables.Contains("mt_doc_workflowoperation"))
        {
            foreach (string json in await ReadLegacyJsonRowsAsync(conn, serviceSchema, "mt_doc_workflowoperation", cancellationToken))
            {
                if (JsonSerializer.Deserialize(json, LegacyMartenJsonContext.WorkflowOperation) is { } op)
                {
                    string payloadJson = JsonSerializer.Serialize(op, DurableDefaultJsonContext.Default.WorkflowOperation);
                    await using var cmd = new NpgsqlCommand(
                        """
                        INSERT INTO bifrost_allocation.inline_operation (
                            service_schema, operation_id, tenant, work_id, launch_id, resource_key,
                            phase, holding, reason, retry_at, payload
                        )
                        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb)
                        ON CONFLICT (service_schema, operation_id) DO NOTHING
                        """,
                        conn);
                    cmd.Parameters.AddWithValue(serviceSchema);
                    cmd.Parameters.AddWithValue(op.Id);
                    cmd.Parameters.AddWithValue(op.Tenant);
                    cmd.Parameters.AddWithValue(op.WorkId);
                    cmd.Parameters.AddWithValue(op.LaunchId);
                    cmd.Parameters.AddWithValue(op.Resource);
                    cmd.Parameters.AddWithValue((int)op.Phase);
                    cmd.Parameters.AddWithValue(op.Holding);
                    cmd.Parameters.AddWithValue(NpgsqlDbType.Text, (object?)op.Reason ?? DBNull.Value);
                    cmd.Parameters.AddWithValue(NpgsqlDbType.TimestampTz, (object?)op.RetryAt ?? DBNull.Value);
                    cmd.Parameters.AddWithValue(NpgsqlDbType.Jsonb, payloadJson);
                    await cmd.ExecuteNonQueryAsync(cancellationToken);
                }
            }
        }

        if (presentTables.Contains("mt_doc_workflowdependencytransition"))
        {
            foreach (string json in await ReadLegacyJsonRowsAsync(conn, serviceSchema, "mt_doc_workflowdependencytransition", cancellationToken))
            {
                if (JsonSerializer.Deserialize(json, LegacyMartenJsonContext.WorkflowDependencyTransition) is { } tr)
                {
                    await using var cmd = new NpgsqlCommand(
                        """
                        INSERT INTO bifrost_allocation.dependency_transition (
                            service_schema, work_id, revision, launch_number, recorded_at,
                            phase, retired, permit_held, wait_count
                        )
                        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                        ON CONFLICT DO NOTHING
                        """,
                        conn);
                    cmd.Parameters.AddWithValue(serviceSchema);
                    cmd.Parameters.AddWithValue(tr.WorkId);
                    cmd.Parameters.AddWithValue(tr.Revision);
                    cmd.Parameters.AddWithValue(tr.Launch);
                    cmd.Parameters.AddWithValue(tr.RecordedAt);
                    cmd.Parameters.AddWithValue((int)tr.Phase);
                    cmd.Parameters.AddWithValue(tr.Retired);
                    cmd.Parameters.AddWithValue(tr.PermitHeld);
                    cmd.Parameters.AddWithValue(tr.WaitCount);
                    await cmd.ExecuteNonQueryAsync(cancellationToken);
                }
            }
        }

        if (presentTables.Contains("mt_doc_workflowinferenceevidencedocument"))
        {
            foreach (string json in await ReadLegacyJsonRowsAsync(conn, serviceSchema, "mt_doc_workflowinferenceevidencedocument", cancellationToken))
            {
                if (JsonSerializer.Deserialize(json, LegacyMartenJsonContext.WorkflowInferenceEvidenceDocument) is { } ev)
                {
                    string payloadJson = JsonSerializer.Serialize(ev, DurableDefaultJsonContext.Default.WorkflowInferenceEvidenceDocument);
                    await using var cmd = new NpgsqlCommand(
                        """
                        INSERT INTO bifrost_allocation.inference_evidence (service_schema, evidence_id, payload)
                        VALUES ($1, $2, $3::jsonb)
                        ON CONFLICT (service_schema, evidence_id) DO NOTHING
                        """,
                        conn);
                    cmd.Parameters.AddWithValue(serviceSchema);
                    cmd.Parameters.AddWithValue(ev.Id);
                    cmd.Parameters.AddWithValue(NpgsqlDbType.Jsonb, payloadJson);
                    await cmd.ExecuteNonQueryAsync(cancellationToken);
                }
            }
        }

        await using var wfTablesCheck = new NpgsqlCommand(
            "SELECT to_regclass('bifrost_server.workflow_delivery_receipt') IS NOT NULL",
            conn);
        if (await wfTablesCheck.ExecuteScalarAsync(cancellationToken) is true)
        {
            if (presentTables.Contains("mt_doc_workflowdeliverydocument"))
            {
                foreach (string json in await ReadLegacyJsonRowsAsync(conn, serviceSchema, "mt_doc_workflowdeliverydocument", cancellationToken))
                {
                    if (JsonSerializer.Deserialize(json, LegacyMartenJsonContext.WorkflowDeliveryDocument) is { } del)
                    {
                        await SqlDeliveryAndEmissionStore.StoreDeliveryOnConnectionAsync(conn, import, serviceSchema, del, cancellationToken);
                    }
                }
            }

            if (presentTables.Contains("mt_doc_workflowemissionreceipt"))
            {
                foreach (string json in await ReadLegacyJsonRowsAsync(conn, serviceSchema, "mt_doc_workflowemissionreceipt", cancellationToken))
                {
                    if (JsonSerializer.Deserialize(json, LegacyMartenJsonContext.WorkflowEmissionReceipt) is { } em)
                    {
                        await SqlDeliveryAndEmissionStore.StoreEmissionOnConnectionAsync(conn, import, serviceSchema, em, cancellationToken);
                    }
                }
            }
        }

        await import.CommitAsync(cancellationToken);
    }

    private static async Task<List<string>> ReadLegacyJsonRowsAsync(
        NpgsqlConnection conn,
        string serviceSchema,
        string tableName,
        CancellationToken cancellationToken)
    {
        var rows = new List<string>();
        await using var cmd = new NpgsqlCommand($"""SELECT data::text FROM "{serviceSchema}"."{tableName}" """, conn);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(reader.GetString(0));
        }

        return rows;
    }
}
