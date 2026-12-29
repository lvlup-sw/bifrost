// =============================================================================
// <copyright file="PostgresAttemptStepMemoizer.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using System.Text;
using System.Text.Json;

using Bifrost.Execution;
using Bifrost.Postgres;
using Bifrost.Schema;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>Registers PostgreSQL-backed <see cref="IAttemptStepMemoizer"/> storage for durable workers.</summary>
public static class PostgresAttemptStepMemoizationRegistration
{
    /// <summary>Registers a <see cref="PostgresAttemptStepMemoizer"/> backed by <paramref name="dataSource"/>.</summary>
    /// <remarks>
    /// <paramref name="dataSource"/> must reach the workload database. The memo table belongs to the versioned
    /// <c>effects</c> store, which depends on the allocator store in the same database.
    /// </remarks>
    public static IServiceCollection AddBifrostPostgresStepMemoization(
        this IServiceCollection services,
        NpgsqlDataSource dataSource)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(dataSource);
        services.TryAddSingleton<PostgresAttemptStepMemoizer>(ServiceFactory.Bind(dataSource, static (_, dataSource) => new PostgresAttemptStepMemoizer(dataSource)));
        services.TryAddSingleton<IAttemptStepMemoizer>(provider => provider.GetRequiredService<PostgresAttemptStepMemoizer>());
        return services;
    }
}

/// <summary>Persists and replays serialized job sub-step outcomes in PostgreSQL across retry launches and authorized reruns.</summary>
/// <remarks>
/// Rows live in <c>bifrost_effects.attempt_step_memo</c>, which the versioned <c>effects</c> store owns. Provision it with
/// <see cref="InitializeAsync(NpgsqlTransaction, CancellationToken)"/> or the <c>bifrost-schema</c> tool after the allocator store.
/// A runtime identity without DDL privileges needs usage on <c>bifrost_effects</c> and select and insert on the table.
/// </remarks>
public sealed class PostgresAttemptStepMemoizer : IAttemptStepMemoizer
{
    private const string SelectSql = """
        SELECT payload::text, schema_id,
            CASE WHEN schema_id = 'bifrost:operation-quota.v1' THEN EXISTS (
                SELECT 1 FROM bifrost_effects.attempt_step_memo
                WHERE length($2) = 32 AND tenant = $1 AND effect_scope = '' AND step_key = 'bind:' || $2 || ':' || $3
            ) ELSE false END
        FROM bifrost_effects.attempt_step_memo
        WHERE tenant = $1 AND effect_scope = $2 AND step_key = $3
        LIMIT 1
        """;

    private const string InsertSql = """
        INSERT INTO bifrost_effects.attempt_step_memo (tenant, effect_scope, step_key, schema_id, payload)
        VALUES ($1, $2, $3, $4, $5::jsonb)
        ON CONFLICT (tenant, effect_scope, step_key) DO NOTHING
        RETURNING payload::text, schema_id, false
        """;

    private readonly NpgsqlDataSource dataSource;

    /// <summary>Creates a PostgreSQL step memoizer over the workload database reached by <paramref name="dataSource"/>.</summary>
    public PostgresAttemptStepMemoizer(NpgsqlDataSource dataSource)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        this.dataSource = dataSource;
    }

    internal NpgsqlDataSource DataSource => this.dataSource;

    /// <summary>Applies the current <c>effects</c> store migrations, which own the step memoization table.</summary>
    public async Task InitializeAsync(CancellationToken cancellationToken = default)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        await this.InitializeAsync(transaction, cancellationToken);
        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
    }

    /// <summary>Applies the current <c>effects</c> store migrations inside the caller's read-committed migration transaction.</summary>
    public Task InitializeAsync(NpgsqlTransaction transaction, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        return SchemaMigrator.ApplyAsync("effects", SchemaMigrator.CurrentTarget("effects"), transaction, cancellationToken);
    }

    /// <inheritdoc />
    public async ValueTask<JsonElement?> TryReadAsync(
        AttemptStepKey key,
        string? expectedSchemaId = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        ValidateKey(key);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(SelectSql, connection);
        PgParamBuilder.For(command.Parameters)
            .Text(key.Tenant)
            .Text(key.EffectScope)
            .Text(key.StepKey);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        if (reader.GetBoolean(2))
            throw new InvalidOperationException("Metered step keys cannot be replayed as ordinary steps.");
        string json = reader.GetString(0);
        string? storedSchema = PgRowReader.Over(reader).StringOrNull(1);
        ValidateSchema(key, storedSchema, expectedSchemaId);
        return DurableCoordinator.ParseSingleJsonValue(Encoding.UTF8.GetBytes(json));
    }

    /// <inheritdoc />
    public async ValueTask<JsonElement> StoreIfAbsentAsync(
        AttemptStepKey key,
        JsonElement value,
        string? schemaId = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        ValidateKey(key);
        if (value.ValueKind == JsonValueKind.Undefined)
        {
            throw new ArgumentException("A memoized step outcome must be a defined JSON value.", nameof(value));
        }

        string rawJson = value.GetRawText();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        var inserted = await ReadRowAsync(connection, InsertSql, key, cancellationToken, schemaId, rawJson);

        var winner = inserted
            ?? await ReadRowAsync(connection, SelectSql, key, cancellationToken)
            ?? throw new InvalidOperationException("Failed to persist or read the memoized step row.");
        ValidateSchema(key, winner.SchemaId, schemaId);
        return DurableCoordinator.ParseSingleJsonValue(Encoding.UTF8.GetBytes(winner.Json));
    }

    private static async Task<(string Json, string? SchemaId)?> ReadRowAsync(
        NpgsqlConnection connection,
        string sql,
        AttemptStepKey key,
        CancellationToken cancellationToken,
        string? schemaId = null,
        string? rawJson = null)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        PgParamBuilder.For(command.Parameters)
            .Text(key.Tenant)
            .Text(key.EffectScope)
            .Text(key.StepKey);
        if (rawJson is not null)
        {
            PgParamBuilder.For(command.Parameters)
                .Text(schemaId)
                .Text(rawJson);
        }

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        if (reader.GetBoolean(2))
            throw new InvalidOperationException("Metered step keys cannot be replayed as ordinary steps.");
        string json = reader.GetString(0);
        string? storedSchema = PgRowReader.Over(reader).StringOrNull(1);
        return (json, storedSchema);
    }

    // Only ordinary keys with a nonempty scope are public. The ownership row distinguishes
    // internal reservations from legacy user schemas. Both rows commit in the same transaction.
    internal static async Task BindOperationAsync(NpgsqlTransaction transaction, AttemptStepKey key, string identity, CancellationToken token)
    {
        await using var command = new NpgsqlCommand("""
            WITH claimed AS (
                INSERT INTO bifrost_effects.attempt_step_memo (tenant, effect_scope, step_key, schema_id, payload)
                VALUES ($1, $2, $3, 'bifrost:operation-quota.v1', to_jsonb($4::text))
                ON CONFLICT DO NOTHING RETURNING tenant
            )
            INSERT INTO bifrost_effects.attempt_step_memo (tenant, effect_scope, step_key, payload)
            SELECT tenant, '', 'bind:' || $2 || ':' || $3, to_jsonb($4::text) FROM claimed
            """, transaction.Connection, transaction);
        PgParamBuilder.For(command.Parameters)
            .Text(key.Tenant)
            .Text(key.EffectScope)
            .Text(key.StepKey)
            .Text(identity);
        if (await command.ExecuteNonQueryAsync(token) != 1)
            throw new InvalidOperationException("The step is already bound to another operation or ordinary memo.");
    }

    internal static async Task<JsonElement?> OperationResultAsync(NpgsqlTransaction transaction, AttemptStepKey key,
        string schema, JsonElement? value, CancellationToken token)
    {
        var resultKey = new AttemptStepKey(key.Tenant, "", $"result:{key.EffectScope}:{key.StepKey}");
        var connection = transaction.Connection!;
        var row = value is { } outcome
            ? await ReadRowAsync(connection, InsertSql, resultKey, token, schema, outcome.GetRawText())
            : null;
        var inserted = row is not null;
        row ??= await ReadRowAsync(connection, SelectSql, resultKey, token);
        if (row is not { } stored) return null;
        var result = DurableCoordinator.ParseSingleJsonValue(Encoding.UTF8.GetBytes(stored.Json));
        if (stored.SchemaId != schema) throw new InvalidOperationException("Conflicting operation schema.");
        if (!inserted && value is { } supplied && !JsonElement.DeepEquals(result, supplied))
        {
            await using var compare = new NpgsqlCommand("SELECT $1::jsonb = $2::jsonb", connection, transaction);
            PgParamBuilder.For(compare.Parameters)
                .Text(stored.Json)
                .Text(supplied.GetRawText());
            if (await compare.ExecuteScalarAsync(token) is not true)
                throw new InvalidOperationException("Conflicting operation result.");
        }

        return result;
    }

    private static void ValidateKey(AttemptStepKey key)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key.Tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(key.EffectScope);
        ArgumentException.ThrowIfNullOrWhiteSpace(key.StepKey);
    }

    private static void ValidateSchema(AttemptStepKey key, string? storedSchemaId, string? expectedSchemaId)
    {
        if (storedSchemaId is not null
            && expectedSchemaId is not null
            && !StringComparer.Ordinal.Equals(storedSchemaId, expectedSchemaId))
        {
            throw new InvalidOperationException(
                $"Memoized step '{key.StepKey}' under effect '{key.EffectScope}' was recorded with schema '{storedSchemaId}', not '{expectedSchemaId}'.");
        }
    }
}
