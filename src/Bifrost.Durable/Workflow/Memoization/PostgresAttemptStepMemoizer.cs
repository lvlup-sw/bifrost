// =============================================================================
// <copyright file="PostgresAttemptStepMemoizer.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using System.Text;
using System.Text.Json;

using Bifrost.Execution;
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
        services.TryAddSingleton<PostgresAttemptStepMemoizer>(_ => new PostgresAttemptStepMemoizer(dataSource));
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
        SELECT payload::text, schema_id
        FROM bifrost_effects.attempt_step_memo
        WHERE tenant = $1 AND effect_scope = $2 AND step_key = $3
        LIMIT 1
        """;

    private const string InsertSql = """
        INSERT INTO bifrost_effects.attempt_step_memo (tenant, effect_scope, step_key, schema_id, payload)
        VALUES ($1, $2, $3, $4, $5::jsonb)
        ON CONFLICT (tenant, effect_scope, step_key) DO NOTHING
        RETURNING payload::text, schema_id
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
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        await this.InitializeAsync(transaction, cancellationToken);
        await transaction.CommitAsync(cancellationToken);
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
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = new NpgsqlCommand(SelectSql, connection);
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
        if (schemaId == OperationMarker)
            throw new InvalidOperationException("The operation marker is reserved for supervised operations.");
        if (value.ValueKind == JsonValueKind.Undefined)
        {
            throw new ArgumentException("A memoized step outcome must be a defined JSON value.", nameof(value));
        }

        string rawJson = value.GetRawText();
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken);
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

    // An immutable marker fences ordinary steps even while a metered step is waiting or in review.
    // A separate result scope lets both rows use INSERT-only runtime privileges.
    private const string OperationMarker = "bifrost:operation-quota.v1";
    private const string OperationSuffix = "/operation.v1";

    internal static async Task BindOperationAsync(NpgsqlTransaction transaction, AttemptStepKey key, string identity, CancellationToken token)
    {
        var connection = transaction.Connection!;
        var marker = await ReadRowAsync(connection, SelectSql, key, token)
            ?? await ReadRowAsync(connection, InsertSql, key, token, OperationMarker, JsonSerializer.Serialize(identity))
            ?? await ReadRowAsync(connection, SelectSql, key, token);
        if (marker is not { SchemaId: OperationMarker } row || row.Json != JsonSerializer.Serialize(identity))
            throw new InvalidOperationException("The step is already bound to another operation or ordinary memo.");
    }

    internal static async Task<JsonElement?> OperationResultAsync(NpgsqlTransaction transaction, AttemptStepKey key,
        string schema, JsonElement? value, CancellationToken token)
    {
        var resultKey = new AttemptStepKey(key.Tenant, key.EffectScope + OperationSuffix, key.StepKey);
        var connection = transaction.Connection!;
        var row = value is { } outcome
            ? await ReadRowAsync(connection, InsertSql, resultKey, token, schema, outcome.GetRawText())
            : null;
        row ??= await ReadRowAsync(connection, SelectSql, resultKey, token);
        if (row is not { } stored) return null;
        var result = DurableCoordinator.ParseSingleJsonValue(Encoding.UTF8.GetBytes(stored.Json));
        if (stored.SchemaId != schema || (value is { } supplied && !JsonElement.DeepEquals(result, supplied)))
            throw new InvalidOperationException("Conflicting operation result or schema.");
        return result;
    }

    private static void ValidateKey(AttemptStepKey key)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key.Tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(key.EffectScope);
        ArgumentException.ThrowIfNullOrWhiteSpace(key.StepKey);
        if (key.EffectScope.Length == 32 + OperationSuffix.Length && key.EffectScope.EndsWith(OperationSuffix, StringComparison.Ordinal)
            && Guid.TryParseExact(key.EffectScope.AsSpan(0, 32), "N", out _))
            throw new InvalidOperationException("The operation result scope is reserved for supervised operations.");
    }

    private static void ValidateSchema(AttemptStepKey key, string? storedSchemaId, string? expectedSchemaId)
    {
        if (storedSchemaId == OperationMarker)
            throw new InvalidOperationException("Metered step keys cannot be replayed as ordinary steps.");
        if (storedSchemaId is not null
            && expectedSchemaId is not null
            && !StringComparer.Ordinal.Equals(storedSchemaId, expectedSchemaId))
        {
            throw new InvalidOperationException(
                $"Memoized step '{key.StepKey}' under effect '{key.EffectScope}' was recorded with schema '{storedSchemaId}', not '{expectedSchemaId}'.");
        }
    }
}
