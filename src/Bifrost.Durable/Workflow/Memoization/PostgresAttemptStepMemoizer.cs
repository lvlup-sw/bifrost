// =============================================================================
// <copyright file="PostgresAttemptStepMemoizer.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text;
using System.Text.Json;

using Bifrost.Execution;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>Registers PostgreSQL-backed <see cref="IAttemptStepMemoizer"/> storage for durable workers.</summary>
public static class PostgresAttemptStepMemoizationRegistration
{
    /// <summary>Registers a <see cref="PostgresAttemptStepMemoizer"/> backed by <paramref name="dataSource"/>.</summary>
    public static IServiceCollection AddBifrostPostgresStepMemoization(
        this IServiceCollection services,
        NpgsqlDataSource dataSource,
        string schema = PostgresAttemptStepMemoizer.DefaultSchema)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(dataSource);
        services.TryAddSingleton<PostgresAttemptStepMemoizer>(_ => new PostgresAttemptStepMemoizer(dataSource, schema));
        services.TryAddSingleton<IAttemptStepMemoizer>(provider => provider.GetRequiredService<PostgresAttemptStepMemoizer>());
        return services;
    }
}

/// <summary>Persists and replays serialized job sub-step outcomes in PostgreSQL across retry launches and authorized reruns.</summary>
public sealed class PostgresAttemptStepMemoizer : IAttemptStepMemoizer
{
    /// <summary>Default PostgreSQL schema used when standalone worker step memoization is registered without a workflow document schema.</summary>
    public const string DefaultSchema = "bifrost_step_memo";

    private readonly NpgsqlDataSource dataSource;
    private readonly string schema;
    private readonly string initializeSql;
    private readonly string selectSql;
    private readonly string insertSql;

    /// <summary>Creates a PostgreSQL step memoizer over <paramref name="dataSource"/> in <paramref name="schema"/>.</summary>
    public PostgresAttemptStepMemoizer(NpgsqlDataSource dataSource, string schema = DefaultSchema)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ValidatePostgresIdentifier(schema);
        if (StringComparer.Ordinal.Equals(schema, "bifrost_allocation"))
        {
            throw new ArgumentException("Use a workflow document schema or dedicated memoization schema other than bifrost_allocation.", nameof(schema));
        }

        this.dataSource = dataSource;
        this.schema = schema;
        this.initializeSql = $"""
            CREATE SCHEMA IF NOT EXISTS {schema};
            CREATE TABLE IF NOT EXISTS {schema}.bifrost_attempt_step_memo (
                tenant text NOT NULL,
                effect_scope text NOT NULL,
                step_key text NOT NULL,
                schema_id text NULL,
                payload jsonb NOT NULL,
                recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                PRIMARY KEY (tenant, effect_scope, step_key)
            );
            """;
        this.selectSql = $"""
            SELECT payload::text, schema_id
            FROM {schema}.bifrost_attempt_step_memo
            WHERE tenant = $1 AND effect_scope = $2 AND step_key = $3
            LIMIT 1
            """;
        this.insertSql = $"""
            INSERT INTO {schema}.bifrost_attempt_step_memo (tenant, effect_scope, step_key, schema_id, payload)
            VALUES ($1, $2, $3, $4, $5::jsonb)
            ON CONFLICT (tenant, effect_scope, step_key) DO NOTHING
            RETURNING payload::text, schema_id
            """;
    }

    /// <summary>Gets the PostgreSQL schema hosting the step memoization table.</summary>
    public string Schema => this.schema;

    internal NpgsqlDataSource DataSource => this.dataSource;

    /// <summary>Idempotently creates the step memoization table on <paramref name="dataSource"/>.</summary>
    public async Task InitializeAsync(CancellationToken cancellationToken = default)
    {
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await this.InitializeAsync(transaction, cancellationToken);
        await transaction.CommitAsync(cancellationToken);
    }

    /// <summary>Idempotently creates the step memoization table inside <paramref name="transaction"/>.</summary>
    public async Task InitializeAsync(NpgsqlTransaction transaction, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        await using var command = new NpgsqlCommand(this.initializeSql, transaction.Connection, transaction);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <inheritdoc />
    public async ValueTask<JsonElement?> TryReadAsync(
        AttemptStepKey key,
        string? expectedSchemaId = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        ValidateKey(key);
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = new NpgsqlCommand(this.selectSql, connection);
        command.Parameters.AddWithValue(key.Tenant);
        command.Parameters.AddWithValue(key.EffectScope);
        command.Parameters.AddWithValue(key.StepKey);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        string json = reader.GetString(0);
        string? storedSchema = await reader.IsDBNullAsync(1, cancellationToken) ? null : reader.GetString(1);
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
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken);
        var inserted = await ReadRowAsync(connection, this.insertSql, key, cancellationToken, schemaId, rawJson);

        var winner = inserted
            ?? await ReadRowAsync(connection, this.selectSql, key, cancellationToken)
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
        command.Parameters.AddWithValue(key.Tenant);
        command.Parameters.AddWithValue(key.EffectScope);
        command.Parameters.AddWithValue(key.StepKey);
        if (rawJson is not null)
        {
            command.Parameters.AddWithValue((object?)schemaId ?? DBNull.Value);
            command.Parameters.AddWithValue(rawJson);
        }

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        string json = reader.GetString(0);
        string? storedSchema = await reader.IsDBNullAsync(1, cancellationToken) ? null : reader.GetString(1);
        return (json, storedSchema);
    }

    private static void ValidatePostgresIdentifier(string identifier)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(identifier);
        if (identifier.Length > 63
            || !char.IsAsciiLetterLower(identifier[0])
            || identifier.Any(static ch => !char.IsAsciiLetterLower(ch) && !char.IsAsciiDigit(ch) && ch != '_'))
        {
            throw new ArgumentException("Use a PostgreSQL identifier with lowercase ASCII letters, digits, and underscore.", nameof(identifier));
        }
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
