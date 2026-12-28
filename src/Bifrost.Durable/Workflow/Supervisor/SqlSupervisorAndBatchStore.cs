// =============================================================================
// <copyright file="SqlSupervisorAndBatchStore.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Supervisor;

internal static class SqlSupervisorAndBatchStore
{
    internal static string SchemaOf(WorkflowTransactionContext context) =>
        context.Documents.DocumentStore.Options.DatabaseSchemaName;

    internal static string SchemaOf(VisitAndResultStore documents) =>
        documents.Options.DatabaseSchemaName;

    internal static string SchemaOf(VisitAndResultSession session) =>
        session.DocumentStore.Options.DatabaseSchemaName;

    private static NpgsqlConnection RequireConnection(WorkflowTransactionContext context) =>
        context.Transaction.Connection ?? throw new InvalidOperationException("Transaction has no active connection.");

    internal static Task<WorkflowSupervisorBudget?> LoadBudgetAsync(
        WorkflowTransactionContext context, string budgetId, CancellationToken cancellationToken) =>
        LoadBudgetAsync(RequireConnection(context), context.Transaction, SchemaOf(context), budgetId, cancellationToken);

    internal static async Task<WorkflowSupervisorBudget?> LoadBudgetAsync(
        VisitAndResultStore documents, string budgetId, CancellationToken cancellationToken = default)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(documents.DataSource, cancellationToken);
        return await LoadBudgetAsync(scope.Connection, null, SchemaOf(documents), budgetId, cancellationToken);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Text(budgetId);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        var limits = JsonSerializer.Deserialize(row.String(0), DurableDefaultJsonContext.Default.SupervisorLimits)
            ?? throw new InvalidOperationException("Corrupt supervisor budget limits payload.");
        return new WorkflowSupervisorBudget(
            budgetId,
            limits,
            row.Int32(1),
            row.Int32(2),
            row.Int32(3),
            row.Int64(4));
    }

    internal static async Task EnsureBudgetCreatedAsync(
        NpgsqlDataSource dataSource, string serviceSchema, string budgetId, SupervisorLimits limits,
        CancellationToken cancellationToken)
    {
        string limitsJson = JsonSerializer.Serialize(limits, DurableDefaultJsonContext.Default.SupervisorLimits);
        await using var scope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.supervisor_budget
                (service_schema, budget_id, limits_json, cpu, providers, waits, spend)
            VALUES ($1, $2, $3::jsonb, 0, 0, 0, 0)
            ON CONFLICT (service_schema, budget_id) DO NOTHING
            """,
            scope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Text(budgetId)
            .Jsonb(limitsJson);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(SchemaOf(context))
            .Text(budgetId)
            .Int(cpuDelta)
            .Int(providersDelta)
            .Int(waitsDelta)
            .BigInt(spendDelta)
            .Int(limits.CpuSlots)
            .Int(limits.ProviderPermits)
            .Int(limits.WaitSlots)
            .BigInt(limits.SpendLimit);
        return await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<int> CountBudgetsAsync(
        VisitAndResultStore documents, CancellationToken cancellationToken = default)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(documents.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*)::int FROM bifrost_allocation.supervisor_budget WHERE service_schema = $1",
            scope.Connection);
        PgParamBuilder.For(cmd.Parameters).Text(SchemaOf(documents));
        return (await cmd.ExecuteScalarAsync(cancellationToken)) is int count
            ? count
            : throw new InvalidOperationException("Expected integer scalar result.");
    }

    internal static Task InsertLaunchAsync(
        WorkflowTransactionContext context, WorkflowSupervisorLaunch launch, CancellationToken cancellationToken) =>
        WriteLaunchAsync(RequireConnection(context), context.Transaction, SchemaOf(context), launch, upsert: false, cancellationToken);

    internal static Task StoreLaunchAsync(
        WorkflowTransactionContext context, WorkflowSupervisorLaunch launch, CancellationToken cancellationToken) =>
        WriteLaunchAsync(RequireConnection(context), context.Transaction, SchemaOf(context), launch, upsert: true, cancellationToken);

    internal static async Task StoreLaunchAsync(
        VisitAndResultStore documents, WorkflowSupervisorLaunch launch, CancellationToken cancellationToken = default)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(documents.DataSource, cancellationToken);
        await WriteLaunchAsync(scope.Connection, null, SchemaOf(documents), launch, upsert: true, cancellationToken);
    }

    internal static async Task WriteLaunchAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema,
        WorkflowSupervisorLaunch launch, bool upsert, CancellationToken cancellationToken)
    {
        string payloadJson = JsonSerializer.Serialize(launch, DurableDefaultJsonContext.Default.WorkflowSupervisorLaunch);
        var address = launch.Request.Address;
        int? outcomeKind = launch.Outcome.HasValue ? (int)launch.Outcome.Value : null;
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Uuid(launch.Id)
            .Uuid(launch.WorkId)
            .Text(address.Tenant)
            .Text(address.Scope)
            .BigInt(address.Generation)
            .Uuid(address.InvocationId)
            .Text(launch.Budget)
            .Int(launch.Number)
            .Int((int)launch.Phase)
            .Bool(launch.Metered)
            .Text(launch.DependencyKey)
            .Bool(launch.DependencyHeld)
            .TimestampTz(launch.DependencyWakeUntil)
            .TimestampTz(launch.WaitUntil)
            .Int(outcomeKind)
            .BigInt(launch.WaitCount)
            .Jsonb(payloadJson);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static Task<WorkflowSupervisorLaunch?> LoadLaunchAsync(
        WorkflowTransactionContext context, Guid launchId, CancellationToken cancellationToken, bool forUpdate = false) =>
        LoadLaunchAsync(RequireConnection(context), context.Transaction, SchemaOf(context), launchId, forUpdate, cancellationToken);

    internal static async Task<WorkflowSupervisorLaunch?> LoadLaunchAsync(
        VisitAndResultStore documents, Guid launchId, CancellationToken cancellationToken = default)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(documents.DataSource, cancellationToken);
        return await LoadLaunchAsync(scope.Connection, null, SchemaOf(documents), launchId, forUpdate: false, cancellationToken);
    }

    internal static async Task<WorkflowSupervisorLaunch?> LoadLaunchAsync(
        NpgsqlDataSource dataSource, string serviceSchema, Guid launchId, CancellationToken cancellationToken)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        return await LoadLaunchAsync(scope.Connection, null, serviceSchema, launchId, forUpdate: false, cancellationToken);
    }

    internal static async Task<WorkflowSupervisorLaunch?> LoadLaunchAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema, Guid launchId,
        bool forUpdate, CancellationToken cancellationToken)
    {
        string sql = forUpdate
            ? "SELECT payload::text FROM bifrost_allocation.supervisor_launch WHERE service_schema = $1 AND launch_id = $2 FOR UPDATE"
            : "SELECT payload::text FROM bifrost_allocation.supervisor_launch WHERE service_schema = $1 AND launch_id = $2";
        await using var cmd = new NpgsqlCommand(sql, connection, transaction);
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Uuid(launchId);
        return await cmd.ExecuteScalarAsync(cancellationToken) is string json
            ? DeserializeLaunch(json)
            : null;
    }

    internal static Task<WorkflowSupervisorLaunch?> FindLatestLaunchByWorkAsync(
        WorkflowTransactionContext context, Guid workId, CancellationToken cancellationToken) =>
        FindLatestLaunchByWorkAsync(RequireConnection(context), context.Transaction, SchemaOf(context), workId, cancellationToken);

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
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Uuid(workId);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(SchemaOf(context))
            .Uuid(workId)
            .Int(beforeLaunchNumber);
        return await cmd.ExecuteScalarAsync(cancellationToken) is string json
            ? DeserializeLaunch(json)
            : null;
    }

    internal static Task<IReadOnlyList<WorkflowSupervisorLaunch>> ListLaunchesByWorkAsync(
        WorkflowTransactionContext context, Guid workId, CancellationToken cancellationToken) =>
        ListLaunchesByWorkAsync(RequireConnection(context), context.Transaction, SchemaOf(context), workId, 0, null, requireWaitUntil: false, cancellationToken);

    internal static async Task<IReadOnlyList<WorkflowSupervisorLaunch>> ListLaunchesByWorkAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema, Guid workId,
        int afterLaunchNumber, int? limit, bool requireWaitUntil, CancellationToken cancellationToken)
    {
        string sql = SelectListLaunchesByWorkSql(requireWaitUntil, limit.HasValue);
        await using var cmd = new NpgsqlCommand(sql, connection, transaction);
        var parameters = PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Uuid(workId)
            .Int(afterLaunchNumber);
        if (limit is { } limitValue)
        {
            parameters.Int(limitValue);
        }

        var results = new List<WorkflowSupervisorLaunch>();
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            results.Add(DeserializeLaunch(reader.GetString(0)));
        }

        return results;
    }

    private static string SelectListLaunchesByWorkSql(bool requireWaitUntil, bool hasLimit) =>
        (requireWaitUntil, hasLimit) switch
        {
            (true, true) => """
                SELECT payload::text
                FROM bifrost_allocation.supervisor_launch
                WHERE service_schema = $1 AND work_id = $2 AND launch_number > $3 AND wait_until IS NOT NULL
                ORDER BY launch_number ASC
                LIMIT $4
                """,
            (true, false) => """
                SELECT payload::text
                FROM bifrost_allocation.supervisor_launch
                WHERE service_schema = $1 AND work_id = $2 AND launch_number > $3 AND wait_until IS NOT NULL
                ORDER BY launch_number ASC
                """,
            (false, true) => """
                SELECT payload::text
                FROM bifrost_allocation.supervisor_launch
                WHERE service_schema = $1 AND work_id = $2 AND launch_number > $3
                ORDER BY launch_number ASC
                LIMIT $4
                """,
            (false, false) => """
                SELECT payload::text
                FROM bifrost_allocation.supervisor_launch
                WHERE service_schema = $1 AND work_id = $2 AND launch_number > $3
                ORDER BY launch_number ASC
                """,
        };

    internal static async Task<bool> HasAnyLaunchForWorkAsync(
        WorkflowTransactionContext context, Guid workId, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT EXISTS(SELECT 1 FROM bifrost_allocation.supervisor_launch WHERE service_schema = $1 AND work_id = $2)",
            context.Transaction.Connection,
            context.Transaction);
        PgParamBuilder.For(cmd.Parameters)
            .Text(SchemaOf(context))
            .Uuid(workId);
        return (await cmd.ExecuteScalarAsync(cancellationToken)) is bool flag
            ? flag
            : throw new InvalidOperationException("Expected boolean scalar result.");
    }

    internal static async Task<int> CountLaunchesForWorkAsync(
        VisitAndResultStore documents, Guid workId, CancellationToken cancellationToken = default)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(documents.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*)::int FROM bifrost_allocation.supervisor_launch WHERE service_schema = $1 AND work_id = $2",
            scope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(SchemaOf(documents))
            .Uuid(workId);
        return (await cmd.ExecuteScalarAsync(cancellationToken)) is int count
            ? count
            : throw new InvalidOperationException("Expected integer scalar result.");
    }

    internal static async Task<int> CountAllLaunchesAsync(
        VisitAndResultStore documents, CancellationToken cancellationToken = default)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(documents.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*)::int FROM bifrost_allocation.supervisor_launch WHERE service_schema = $1",
            scope.Connection);
        PgParamBuilder.For(cmd.Parameters).Text(SchemaOf(documents));
        return (await cmd.ExecuteScalarAsync(cancellationToken)) is int count
            ? count
            : throw new InvalidOperationException("Expected integer scalar result.");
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(SchemaOf(context))
            .Text(budgetId)
            .Text(tenant);
        return (await cmd.ExecuteScalarAsync(cancellationToken)) is int count
            ? count
            : throw new InvalidOperationException("Expected integer scalar result.");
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(SchemaOf(context))
            .Uuid(excludedLaunchId)
            .Text(dependencyKey)
            .TimestampTz(now);
        return (await cmd.ExecuteScalarAsync(cancellationToken)) is int count
            ? count
            : throw new InvalidOperationException("Expected integer scalar result.");
    }

    internal static async Task<SupervisorProviderOccupancy> ReadOccupancyAsync(
        NpgsqlDataSource dataSource, string serviceSchema, string budgetId, string tenant,
        CancellationToken cancellationToken)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT count(*)::int,
                   count(*) FILTER (WHERE tenant = $3)::int,
                   count(*) FILTER (WHERE phase = 1)::int,
                   count(*) FILTER (WHERE tenant = $3 AND phase = 1)::int
            FROM bifrost_allocation.supervisor_launch
            WHERE service_schema = $1 AND budget_id = $2 AND phase <> 2
            """,
            scope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Text(budgetId)
            .Text(tenant);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        _ = await reader.ReadAsync(cancellationToken);
        var row = PgRowReader.Over(reader);
        return new SupervisorProviderOccupancy(
            row.Int32(0),
            row.Int32(1),
            row.Int32(2),
            row.Int32(3));
    }

    internal static async Task<IReadOnlyList<WorkflowSupervisorLaunch>> ReadRetiredAsync(
        NpgsqlDataSource dataSource, string serviceSchema, string budgetId, int limit,
        CancellationToken cancellationToken)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(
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
            """,
            scope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Text(budgetId)
            .Int(limit);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Uuid(document.Id)
            .Uuid(document.EffectId)
            .Text(document.ActivationId)
            .Text(document.ExecutableDigest)
            .Text(document.ResultJson)
            .TimestampTz(document.ExpiresAt);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<InProcessLaunchOutputDocument?> LoadLaunchOutputAsync(
        VisitAndResultStore documents, Guid launchId, CancellationToken cancellationToken = default)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(documents.DataSource, cancellationToken);
        return await LoadLaunchOutputAsync(scope.Connection, SchemaOf(documents), launchId, cancellationToken);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Uuid(launchId);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        return new InProcessLaunchOutputDocument(
            launchId,
            row.Guid(0),
            row.String(1),
            row.String(2),
            row.String(3),
            row.DateTimeOffset(4));
    }

    internal static async Task DeleteExpiredLaunchOutputsAsync(
        NpgsqlConnection connection, string serviceSchema, DateTimeOffset now, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "DELETE FROM bifrost_allocation.launch_output WHERE service_schema = $1 AND expires_at < $2",
            connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .TimestampTz(now);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<int> CountLaunchOutputsAsync(
        VisitAndResultStore documents, CancellationToken cancellationToken = default)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(documents.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*)::int FROM bifrost_allocation.launch_output WHERE service_schema = $1",
            scope.Connection);
        PgParamBuilder.For(cmd.Parameters).Text(SchemaOf(documents));
        return (await cmd.ExecuteScalarAsync(cancellationToken)) is int count
            ? count
            : throw new InvalidOperationException("Expected integer scalar result.");
    }

    internal static Task<WorkflowDependencyBucket?> LoadDependencyBucketAsync(
        WorkflowTransactionContext context, string dependencyKey, CancellationToken cancellationToken) =>
        LoadDependencyBucketAsync(RequireConnection(context), context.Transaction, SchemaOf(context), dependencyKey, cancellationToken);

    internal static async Task<WorkflowDependencyBucket?> LoadDependencyBucketAsync(
        VisitAndResultStore documents, string dependencyKey, CancellationToken cancellationToken = default)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(documents.DataSource, cancellationToken);
        return await LoadDependencyBucketAsync(scope.Connection, null, SchemaOf(documents), dependencyKey, cancellationToken);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Text(dependencyKey);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        var quota = JsonSerializer.Deserialize(row.String(0), DurableDefaultJsonContext.Default.DurableDependencyQuota)
            ?? throw new InvalidOperationException("Corrupt dependency bucket quota payload.");
        DurableDependencyQuota? previous = row.StringOrNull(4) is { } previousJson
            ? JsonSerializer.Deserialize(previousJson, DurableDefaultJsonContext.Default.DurableDependencyQuota)
            : null;
        return new WorkflowDependencyBucket(
            dependencyKey,
            quota,
            row.Decimal(1),
            row.DateTimeOffset(2))
        {
            OperatorAdjusted = row.Boolean(3),
            PreviousQuota = previous,
            AdjustedAt = row.DateTimeOffsetOrNull(5),
        };
    }

    internal static Task StoreDependencyBucketAsync(
        WorkflowTransactionContext context, WorkflowDependencyBucket bucket, CancellationToken cancellationToken) =>
        StoreDependencyBucketAsync(RequireConnection(context), context.Transaction, SchemaOf(context), bucket, cancellationToken);

    internal static async Task StoreDependencyBucketAsync(
        VisitAndResultStore documents, WorkflowDependencyBucket bucket, CancellationToken cancellationToken = default)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(documents.DataSource, cancellationToken);
        await StoreDependencyBucketAsync(scope.Connection, null, SchemaOf(documents), bucket, cancellationToken);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Text(bucket.Id)
            .Jsonb(quotaJson)
            .Numeric(bucket.Tokens)
            .TimestampTz(bucket.RefilledAt)
            .Bool(bucket.OperatorAdjusted)
            .Jsonb(previousJson)
            .TimestampTz(bucket.AdjustedAt);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<WorkflowOperation?> LoadOperationAsync(
        WorkflowTransactionContext context, string operationId, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT payload::text FROM bifrost_allocation.inline_operation WHERE service_schema = $1 AND operation_id = $2",
            context.Transaction.Connection,
            context.Transaction);
        PgParamBuilder.For(cmd.Parameters)
            .Text(SchemaOf(context))
            .Text(operationId);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(SchemaOf(context))
            .Text(operation.Id)
            .Text(operation.Tenant)
            .Uuid(operation.WorkId)
            .Uuid(operation.LaunchId)
            .Text(operation.Resource)
            .Int((int)operation.Phase)
            .Bool(operation.Holding)
            .Text(operation.Reason)
            .TimestampTz(operation.RetryAt)
            .Jsonb(payloadJson);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(SchemaOf(context))
            .Uuid(launchId);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(SchemaOf(context))
            .Uuid(workId);
        return (await cmd.ExecuteScalarAsync(cancellationToken)) is bool flag
            ? flag
            : throw new InvalidOperationException("Expected boolean scalar result.");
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(SchemaOf(context))
            .Text(resourceKey);
        return (await cmd.ExecuteScalarAsync(cancellationToken)) is int count
            ? count
            : throw new InvalidOperationException("Expected integer scalar result.");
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(SchemaOf(context))
            .Text(resourceKey)
            .TimestampTz(now)
            .Int(limit);
        return await ReadOperationsAsync(cmd, cancellationToken);
    }

    internal static async Task<IReadOnlyList<WorkflowOperation>> ListOperationsAsync(
        VisitAndResultStore documents, Guid? workId = null, CancellationToken cancellationToken = default)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(documents.DataSource, cancellationToken);
        string sql = workId.HasValue
            ? "SELECT payload::text FROM bifrost_allocation.inline_operation WHERE service_schema = $1 AND work_id = $2"
            : "SELECT payload::text FROM bifrost_allocation.inline_operation WHERE service_schema = $1";
        await using var cmd = new NpgsqlCommand(sql, scope.Connection);
        var parameters = PgParamBuilder.For(cmd.Parameters).Text(SchemaOf(documents));
        if (workId is { } targetWorkId)
        {
            parameters.Uuid(targetWorkId);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(SchemaOf(context))
            .Uuid(transition.WorkId)
            .BigInt(transition.Revision)
            .Int(transition.Launch)
            .TimestampTz(transition.RecordedAt)
            .Int((int)transition.Phase)
            .Bool(transition.Retired)
            .Bool(transition.PermitHeld)
            .BigInt(transition.WaitCount);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Uuid(workId)
            .BigInt(afterRevision)
            .Int(limit);
        var list = new List<WorkflowDependencyTransition>();
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(reader);
            long rev = row.Int64(0);
            list.Add(new WorkflowDependencyTransition(
                $"{workId:N}/{rev}",
                workId,
                rev,
                row.Int32(1),
                row.DateTimeOffset(2),
                (SupervisorLaunchPhase)row.Int32(3),
                row.Boolean(4),
                row.Boolean(5),
                row.Int64(6)));
        }

        return list;
    }

    internal static async Task<int> CountDependencyTransitionsAsync(
        VisitAndResultStore documents, CancellationToken cancellationToken = default)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(documents.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*)::int FROM bifrost_allocation.dependency_transition WHERE service_schema = $1",
            scope.Connection);
        PgParamBuilder.For(cmd.Parameters).Text(SchemaOf(documents));
        return (await cmd.ExecuteScalarAsync(cancellationToken)) is int count
            ? count
            : throw new InvalidOperationException("Expected integer scalar result.");
    }

    internal static async Task<int> CountPendingBatchItemsByBudgetAsync(
        WorkflowTransactionContext context, string budget, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*)::int FROM bifrost_allocation.batch_item WHERE service_schema = $1 AND budget = $2 AND pending",
            context.Transaction.Connection,
            context.Transaction);
        PgParamBuilder.For(cmd.Parameters)
            .Text(SchemaOf(context))
            .Text(budget);
        return (await cmd.ExecuteScalarAsync(cancellationToken)) is int count
            ? count
            : throw new InvalidOperationException("Expected integer scalar result.");
    }

    internal static async Task<int> CountPendingBatchItemsByPartitionAsync(
        WorkflowTransactionContext context, string partitionKey, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*)::int FROM bifrost_allocation.batch_item WHERE service_schema = $1 AND partition_key = $2 AND pending",
            context.Transaction.Connection,
            context.Transaction);
        PgParamBuilder.For(cmd.Parameters)
            .Text(SchemaOf(context))
            .Text(partitionKey);
        return (await cmd.ExecuteScalarAsync(cancellationToken)) is int count
            ? count
            : throw new InvalidOperationException("Expected integer scalar result.");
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(SchemaOf(context))
            .Text(partitionKey);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(SchemaOf(context))
            .Uuid(groupId);
        return await cmd.ExecuteScalarAsync(cancellationToken) as string
            ?? throw new InvalidOperationException("Missing group for this batch.");
    }

    internal static Task<WorkflowBatchGroup?> LoadBatchGroupAsync(
        WorkflowTransactionContext context, Guid groupId, CancellationToken cancellationToken) =>
        LoadBatchGroupAsync(RequireConnection(context), context.Transaction, SchemaOf(context), groupId, cancellationToken);

    internal static async Task<WorkflowBatchGroup?> LoadBatchGroupAsync(
        VisitAndResultStore documents, Guid groupId, CancellationToken cancellationToken = default)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(documents.DataSource, cancellationToken);
        return await LoadBatchGroupAsync(scope.Connection, null, SchemaOf(documents), groupId, cancellationToken);
    }

    internal static async Task<WorkflowBatchGroup?> LoadBatchGroupAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema, Guid groupId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT payload::text FROM bifrost_allocation.batch_group WHERE service_schema = $1 AND group_id = $2",
            connection,
            transaction);
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Uuid(groupId);
        return await cmd.ExecuteScalarAsync(cancellationToken) is string json
            ? DeserializeBatchGroup(json)
            : null;
    }

    internal static Task InsertBatchGroupAsync(
        WorkflowTransactionContext context, WorkflowBatchGroup group, CancellationToken cancellationToken) =>
        WriteBatchGroupAsync(RequireConnection(context), context.Transaction, SchemaOf(context), group, upsert: false, cancellationToken);

    internal static Task StoreBatchGroupAsync(
        WorkflowTransactionContext context, WorkflowBatchGroup group, CancellationToken cancellationToken) =>
        WriteBatchGroupAsync(RequireConnection(context), context.Transaction, SchemaOf(context), group, upsert: true, cancellationToken);

    internal static async Task StoreBatchGroupAsync(
        VisitAndResultStore documents, WorkflowBatchGroup group, CancellationToken cancellationToken = default)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(documents.DataSource, cancellationToken);
        await WriteBatchGroupAsync(scope.Connection, null, SchemaOf(documents), group, upsert: true, cancellationToken);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Uuid(group.Id)
            .Text(group.Budget)
            .Text(group.Partition)
            .Bool(group.Open)
            .Bool(group.Settled)
            .Bool(group.HasReview)
            .Text(activationId)
            .TimestampTz(group.CheckAt)
            .TimestampTz(group.CleanupAt)
            .Jsonb(payloadJson);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task DeleteBatchGroupAsync(
        WorkflowTransactionContext context, Guid groupId, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "DELETE FROM bifrost_allocation.batch_group WHERE service_schema = $1 AND group_id = $2",
            context.Transaction.Connection,
            context.Transaction);
        PgParamBuilder.For(cmd.Parameters)
            .Text(SchemaOf(context))
            .Uuid(groupId);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<IReadOnlyList<WorkflowBatchGroup>> ListDueBatchGroupsAsync(
        NpgsqlDataSource dataSource, string serviceSchema, DateTimeOffset observed, string[] supportedActivations,
        int skip, int take, CancellationToken cancellationToken)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT payload::text
            FROM bifrost_allocation.batch_group
            WHERE service_schema = $1
              AND check_at <= $2
              AND activation_id = ANY($3)
            ORDER BY check_at ASC, group_id ASC
            OFFSET $4
            LIMIT $5
            """,
            scope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .TimestampTz(observed)
            .TextArray(supportedActivations)
            .Int(skip)
            .Int(take);
        return await ReadBatchGroupsAsync(cmd, cancellationToken);
    }

    internal static async Task<IReadOnlyList<WorkflowBatchGroup>> ListExpiredBatchGroupsAsync(
        NpgsqlDataSource dataSource, string serviceSchema, DateTimeOffset now, int limit,
        CancellationToken cancellationToken)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT payload::text
            FROM bifrost_allocation.batch_group
            WHERE service_schema = $1 AND cleanup_at <= $2
            ORDER BY cleanup_at ASC
            LIMIT $3
            """,
            scope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .TimestampTz(now)
            .Int(limit);
        return await ReadBatchGroupsAsync(cmd, cancellationToken);
    }

    internal static async Task<IReadOnlyList<WorkflowBatchGroup>> ListBatchGroupsAsync(
        VisitAndResultStore documents, CancellationToken cancellationToken = default)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(documents.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(
            "SELECT payload::text FROM bifrost_allocation.batch_group WHERE service_schema = $1",
            scope.Connection);
        PgParamBuilder.For(cmd.Parameters).Text(SchemaOf(documents));
        return await ReadBatchGroupsAsync(cmd, cancellationToken);
    }

    internal static Task<WorkflowBatchItem?> LoadBatchItemAsync(
        WorkflowTransactionContext context, Guid itemId, CancellationToken cancellationToken) =>
        LoadBatchItemAsync(RequireConnection(context), context.Transaction, SchemaOf(context), itemId, cancellationToken);

    internal static async Task<WorkflowBatchItem?> LoadBatchItemAsync(
        VisitAndResultStore documents, Guid itemId, CancellationToken cancellationToken = default)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(documents.DataSource, cancellationToken);
        return await LoadBatchItemAsync(scope.Connection, null, SchemaOf(documents), itemId, cancellationToken);
    }

    internal static async Task<WorkflowBatchItem?> LoadBatchItemAsync(
        NpgsqlDataSource dataSource, string serviceSchema, Guid itemId, CancellationToken cancellationToken)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        return await LoadBatchItemAsync(scope.Connection, null, serviceSchema, itemId, cancellationToken);
    }

    internal static async Task<WorkflowBatchItem?> LoadBatchItemAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema, Guid itemId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT payload::text FROM bifrost_allocation.batch_item WHERE service_schema = $1 AND item_id = $2",
            connection,
            transaction);
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Uuid(itemId);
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

        using var itemIdsColumn = PooledUnnestColumn<Guid>.WrapBorrowed(itemIds, itemIds.Length);
        await using var cmd = new NpgsqlCommand(
            "SELECT payload::text FROM bifrost_allocation.batch_item WHERE service_schema = $1 AND item_id = ANY($2)",
            context.Transaction.Connection,
            context.Transaction);
        PgParamBuilder.For(cmd.Parameters)
            .Text(SchemaOf(context))
            .Array(NpgsqlDbType.Uuid, itemIdsColumn);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(SchemaOf(context))
            .Uuid(groupId)
            .Int(limit);
        return await ReadBatchItemsAsync(cmd, cancellationToken);
    }

    internal static Task InsertBatchItemAsync(
        WorkflowTransactionContext context, WorkflowBatchItem item, CancellationToken cancellationToken) =>
        WriteBatchItemAsync(RequireConnection(context), context.Transaction, SchemaOf(context), item, upsert: false, cancellationToken);

    internal static Task StoreBatchItemAsync(
        WorkflowTransactionContext context, WorkflowBatchItem item, CancellationToken cancellationToken) =>
        WriteBatchItemAsync(RequireConnection(context), context.Transaction, SchemaOf(context), item, upsert: true, cancellationToken);

    internal static async Task StoreBatchItemAsync(
        VisitAndResultStore documents, WorkflowBatchItem item, CancellationToken cancellationToken = default)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(documents.DataSource, cancellationToken);
        await WriteBatchItemAsync(scope.Connection, null, SchemaOf(documents), item, upsert: true, cancellationToken);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Uuid(item.Id)
            .Text(item.Tenant)
            .Text(item.Budget)
            .Text(item.Partition)
            .Uuid(item.Group)
            .Bool(item.Pending)
            .Int((int)item.State)
            .Jsonb(payloadJson);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task DeleteBatchItemsAsync(
        WorkflowTransactionContext context, Guid[] itemIds, CancellationToken cancellationToken)
    {
        if (itemIds.Length == 0)
        {
            return;
        }

        using var itemIdsColumn = PooledUnnestColumn<Guid>.WrapBorrowed(itemIds, itemIds.Length);
        await using var cmd = new NpgsqlCommand(
            "DELETE FROM bifrost_allocation.batch_item WHERE service_schema = $1 AND item_id = ANY($2)",
            context.Transaction.Connection,
            context.Transaction);
        PgParamBuilder.For(cmd.Parameters)
            .Text(SchemaOf(context))
            .Array(NpgsqlDbType.Uuid, itemIdsColumn);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<int> CountBatchItemsAsync(
        VisitAndResultStore documents, CancellationToken cancellationToken = default)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(documents.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*)::int FROM bifrost_allocation.batch_item WHERE service_schema = $1",
            scope.Connection);
        PgParamBuilder.For(cmd.Parameters).Text(SchemaOf(documents));
        return (await cmd.ExecuteScalarAsync(cancellationToken)) is int count
            ? count
            : throw new InvalidOperationException("Expected integer scalar result.");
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(SchemaOf(context))
            .Text(caseId);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken)
            ? ReadReconciliationRow(caseId, reader, 0)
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(SchemaOf(context))
            .Text(document.Id)
            .Text(document.Address.Tenant)
            .Text(document.Address.Scope)
            .BigInt(document.Address.Generation)
            .Uuid(document.Address.InvocationId)
            .BigInt(document.Revision)
            .Text(document.Reason)
            .TimestampTz(document.OpenedAt)
            .Text(document.RecoveredBy)
            .TimestampTz(document.RecoveredAt);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(SchemaOf(context))
            .Text(document.Id)
            .Text(document.Address.Tenant)
            .Text(document.Address.Scope)
            .BigInt(document.Address.Generation)
            .Uuid(document.Address.InvocationId)
            .BigInt(document.Revision)
            .Text(document.Reason)
            .TimestampTz(document.OpenedAt)
            .Text(document.RecoveredBy)
            .TimestampTz(document.RecoveredAt);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<IReadOnlyList<WorkflowReconciliationDocument>> ListReconciliationCasesAsync(
        VisitAndResultStore documents, CancellationToken cancellationToken = default)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(documents.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT case_id, tenant, scope, generation, invocation_id, revision, reason, opened_at, recovered_by, recovered_at
            FROM bifrost_allocation.reconciliation_case
            WHERE service_schema = $1
            ORDER BY opened_at ASC
            """,
            scope.Connection);
        PgParamBuilder.For(cmd.Parameters).Text(SchemaOf(documents));
        var list = new List<WorkflowReconciliationDocument>();
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            string id = reader.GetString(0);
            list.Add(ReadReconciliationRow(id, reader, 1));
        }

        return list;
    }

    internal static Task<WorkflowInferenceEvidenceDocument?> LoadInferenceEvidenceAsync(
        WorkflowTransactionContext context, string evidenceId, CancellationToken cancellationToken) =>
        LoadInferenceEvidenceAsync(RequireConnection(context), context.Transaction, SchemaOf(context), evidenceId, cancellationToken);

    internal static async Task<WorkflowInferenceEvidenceDocument?> LoadInferenceEvidenceAsync(
        NpgsqlDataSource dataSource, string serviceSchema, string evidenceId, CancellationToken cancellationToken)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        return await LoadInferenceEvidenceAsync(scope.Connection, null, serviceSchema, evidenceId, cancellationToken);
    }

    internal static async Task<WorkflowInferenceEvidenceDocument?> LoadInferenceEvidenceAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema, string evidenceId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT payload::text FROM bifrost_allocation.inference_evidence WHERE service_schema = $1 AND evidence_id = $2",
            connection,
            transaction);
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Text(evidenceId);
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
        PgParamBuilder.For(cmd.Parameters)
            .Text(SchemaOf(context))
            .Text(document.Id)
            .Jsonb(payloadJson);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<IReadOnlyList<WorkflowInferenceEvidenceDocument>> ListInferenceEvidenceAsync(
        VisitAndResultStore documents, CancellationToken cancellationToken = default)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(documents.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(
            "SELECT payload::text FROM bifrost_allocation.inference_evidence WHERE service_schema = $1",
            scope.Connection);
        PgParamBuilder.For(cmd.Parameters).Text(SchemaOf(documents));
        var list = new List<WorkflowInferenceEvidenceDocument>();
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            list.Add(DeserializeInferenceEvidence(reader.GetString(0)));
        }

        return list;
    }

    private static WorkflowReconciliationDocument ReadReconciliationRow(
        string caseId, NpgsqlDataReader reader, int offset)
    {
        var row = PgRowReader.Over(reader);
        var address = new DispatchAddress(
            row.String(offset),
            row.String(offset + 1),
            row.Int64(offset + 2),
            row.Guid(offset + 3));
        return new WorkflowReconciliationDocument(
            caseId,
            address,
            row.Int64(offset + 4),
            row.String(offset + 5),
            row.DateTimeOffset(offset + 6))
        {
            RecoveredBy = row.StringOrNull(offset + 7),
            RecoveredAt = row.DateTimeOffsetOrNull(offset + 8),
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
}
