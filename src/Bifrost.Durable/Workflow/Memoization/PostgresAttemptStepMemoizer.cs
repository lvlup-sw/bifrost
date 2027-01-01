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
        services.TryAddSingleton(ServiceFactory.Bind(dataSource, static (provider, dataSource) =>
            new PostgresMemoWriteLane(dataSource, provider.GetService<TimeProvider>())));
        services.TryAddSingleton<PostgresAttemptStepMemoizer>(ServiceFactory.Bind(dataSource, static (provider, dataSource) =>
            new PostgresAttemptStepMemoizer(dataSource, provider.GetRequiredService<PostgresMemoWriteLane>())));
        services.TryAddSingleton<IAttemptStepMemoizer>(provider => provider.GetRequiredService<PostgresAttemptStepMemoizer>());
        return services;
    }
}

/// <summary>
/// Host-owned <see cref="Durable.Workflow.Kernel.GroupCommitLane{TIn, TOut}"/> that coalesces concurrent
/// <see cref="PostgresAttemptStepMemoizer.StoreIfAbsentAsync"/> calls into <c>O(1/B)</c> batched commits.
/// </summary>
internal sealed class PostgresMemoWriteLane : IAsyncDisposable
{
    private readonly NpgsqlDataSource dataSource;
    private readonly Kernel.GroupCommitLane<MemoWriteItem, MemoWriteOutcome> lane;

    internal PostgresMemoWriteLane(NpgsqlDataSource dataSource, TimeProvider? clock = null)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        this.dataSource = dataSource;
        this.lane = new Kernel.GroupCommitLane<MemoWriteItem, MemoWriteOutcome>(
            this.ExecuteBatchAsync,
            clock: clock,
            maxBatchSize: 64,
            maxConcurrency: 2,
            minLinger: TimeSpan.Zero,
            maxLinger: TimeSpan.FromMicroseconds(500),
            isolateItemAsync: this.ExecuteSingleAsync,
            isItemFault: static ex => ex is PostgresException { InvariantSeverity: "ERROR" });
    }

    internal ValueTask<MemoWriteOutcome> EnqueueAsync(MemoWriteItem item, CancellationToken cancellationToken) =>
        this.lane.EnqueueAsync(item, cancellationToken);

    public ValueTask DisposeAsync() => this.lane.DisposeAsync();

    private ValueTask ExecuteBatchAsync(
        ReadOnlyMemory<MemoWriteItem> inputs,
        Memory<MemoWriteOutcome> outputs,
        CancellationToken cancellationToken) =>
        PostgresAttemptStepMemoizer.ExecuteMemoWriteBatchAsync(this.dataSource, inputs, outputs, cancellationToken);

    private ValueTask<MemoWriteOutcome> ExecuteSingleAsync(MemoWriteItem item, CancellationToken cancellationToken) =>
        PostgresAttemptStepMemoizer.ExecuteSingleMemoWriteAsync(this.dataSource, item, cancellationToken);

    internal readonly record struct MemoWriteItem(
        string Tenant,
        string EffectScope,
        string StepKey,
        string? SchemaId,
        string RawJson);

    internal readonly record struct MemoWriteOutcome(
        string? Json,
        string? SchemaId,
        bool Metered);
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

    private const string BatchStoreIfAbsentSql = """
        WITH req AS MATERIALIZED (
            SELECT u.ord, u.tenant, u.effect_scope, u.step_key, u.schema_id, u.payload::jsonb AS payload
            FROM unnest($1::integer[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[])
                 AS u(ord, tenant, effect_scope, step_key, schema_id, payload)
            ORDER BY u.tenant COLLATE "C", u.effect_scope COLLATE "C", u.step_key COLLATE "C", u.ord
        ),
        dedup AS MATERIALIZED (
            SELECT DISTINCT ON (r.tenant COLLATE "C", r.effect_scope COLLATE "C", r.step_key COLLATE "C")
                   r.tenant, r.effect_scope, r.step_key, r.schema_id, r.payload
            FROM req AS r
            ORDER BY r.tenant COLLATE "C", r.effect_scope COLLATE "C", r.step_key COLLATE "C", r.ord
        ),
        inserted AS MATERIALIZED (
            INSERT INTO bifrost_effects.attempt_step_memo (tenant, effect_scope, step_key, schema_id, payload)
            SELECT d.tenant, d.effect_scope, d.step_key, d.schema_id, d.payload
            FROM dedup AS d
            ON CONFLICT (tenant, effect_scope, step_key) DO NOTHING
            RETURNING tenant, effect_scope, step_key, payload::text AS json_text, schema_id
        )
        SELECT r.ord,
               COALESCE(i.json_text, m.payload::text),
               CASE WHEN i.tenant IS NOT NULL THEN i.schema_id ELSE m.schema_id END,
               CASE WHEN i.tenant IS NULL AND m.schema_id = 'bifrost:operation-quota.v1' AND length(r.effect_scope) = 32 THEN EXISTS (
                   SELECT 1 FROM bifrost_effects.attempt_step_memo AS b
                   WHERE b.tenant = r.tenant AND b.effect_scope = '' AND b.step_key = 'bind:' || r.effect_scope || ':' || r.step_key
               ) ELSE false END
        FROM req AS r
        LEFT JOIN inserted AS i
          ON i.tenant = r.tenant AND i.effect_scope = r.effect_scope AND i.step_key = r.step_key
        LEFT JOIN LATERAL (
            SELECT existing.payload, existing.schema_id
            FROM bifrost_effects.attempt_step_memo AS existing
            WHERE i.tenant IS NULL
              AND existing.tenant = r.tenant
              AND existing.effect_scope = r.effect_scope
              AND existing.step_key = r.step_key
            LIMIT 1
        ) AS m ON TRUE
        """;

    /// <summary>
    /// A concurrent insert can win a unique-key conflict after the statement took its snapshot.
    /// One fresh read fills the gaps without replacing results already observed.
    /// </summary>
    private const string ReadBatchWinnersSql = """
        SELECT r.ord, m.payload::text, m.schema_id,
               CASE WHEN m.schema_id = 'bifrost:operation-quota.v1' AND length(r.effect_scope) = 32 THEN EXISTS (
                   SELECT 1 FROM bifrost_effects.attempt_step_memo AS b
                   WHERE b.tenant = r.tenant AND b.effect_scope = '' AND b.step_key = 'bind:' || r.effect_scope || ':' || r.step_key
               ) ELSE false END
        FROM unnest($1::integer[], $2::text[], $3::text[], $4::text[])
             AS r(ord, tenant, effect_scope, step_key)
        JOIN bifrost_effects.attempt_step_memo AS m
          ON m.tenant = r.tenant AND m.effect_scope = r.effect_scope AND m.step_key = r.step_key
        """;

    private readonly NpgsqlDataSource dataSource;
    private readonly PostgresMemoWriteLane? memoLane;

    /// <summary>Creates a PostgreSQL step memoizer over the workload database reached by <paramref name="dataSource"/>.</summary>
    public PostgresAttemptStepMemoizer(NpgsqlDataSource dataSource)
        : this(dataSource, memoLane: null)
    {
    }

    internal PostgresAttemptStepMemoizer(NpgsqlDataSource dataSource, PostgresMemoWriteLane? memoLane)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        this.dataSource = dataSource;
        this.memoLane = memoLane;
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
        {
            throw new InvalidOperationException("Metered step keys cannot be replayed as ordinary steps.");
        }

        string json = reader.GetString(0);
        string? storedSchema = PgRowReader.Over(reader).StringOrNull(1);
        ValidateSchema(key, storedSchema, expectedSchemaId);
        return DurableCoordinator.ParseSingleJsonValue(Encoding.UTF8.GetBytes(json));
    }

    /// <inheritdoc />
    [Bifrost.Conventions.HotExecutionPath]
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

        var item = new PostgresMemoWriteLane.MemoWriteItem(
            key.Tenant,
            key.EffectScope,
            key.StepKey,
            schemaId,
            value.GetRawText());
        var outcome = this.memoLane is { } lane
            ? await lane.EnqueueAsync(item, cancellationToken)
            : await ExecuteSingleMemoWriteAsync(this.dataSource, item, cancellationToken);
        if (outcome.Metered)
        {
            throw new InvalidOperationException("Metered step keys cannot be replayed as ordinary steps.");
        }

        string winnerJson = outcome.Json ?? throw new InvalidOperationException("Failed to persist or read the memoized step row.");
        ValidateSchema(key, outcome.SchemaId, schemaId);
        return DurableCoordinator.ParseSingleJsonValue(Encoding.UTF8.GetBytes(winnerJson));
    }

    internal static async ValueTask<PostgresMemoWriteLane.MemoWriteOutcome> ExecuteSingleMemoWriteAsync(
        NpgsqlDataSource dataSource,
        PostgresMemoWriteLane.MemoWriteItem item,
        CancellationToken cancellationToken)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        var inserted = await ReadOutcomeRowAsync(connection, InsertSql, item, includePayload: true, cancellationToken);
        if (inserted.Json is not null || inserted.Metered)
        {
            return inserted;
        }

        return await ReadOutcomeRowAsync(connection, SelectSql, item, includePayload: false, cancellationToken);
    }

    internal static async ValueTask ExecuteMemoWriteBatchAsync(
        NpgsqlDataSource dataSource,
        ReadOnlyMemory<PostgresMemoWriteLane.MemoWriteItem> inputs,
        Memory<PostgresMemoWriteLane.MemoWriteOutcome> outputs,
        CancellationToken cancellationToken)
    {
        outputs.Span.Clear();
        int count = inputs.Length;
        if (count == 0)
        {
            return;
        }

        if (count == 1)
        {
            var single = await ExecuteSingleMemoWriteAsync(dataSource, inputs.Span[0], cancellationToken);
            outputs.Span[0] = single;
            return;
        }

        using var columns = PooledUnnestBatch.Open();
        using var ords = columns.Rent<int>(count);
        using var tenants = columns.Rent<string>(count);
        using var scopes = columns.Rent<string>(count);
        using var keys = columns.Rent<string>(count);
        using var schemas = columns.Rent<string?>(count);
        using var payloads = columns.Rent<string>(count);
        for (int i = 0; i < count; i++)
        {
            var item = inputs.Span[i];
            ords[i] = i;
            tenants[i] = item.Tenant;
            scopes[i] = item.EffectScope;
            keys[i] = item.StepKey;
            schemas[i] = item.SchemaId;
            payloads[i] = item.RawJson;
        }

        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        await using var command = new NpgsqlCommand(BatchStoreIfAbsentSql, connectionScope.Connection);
        PgParamBuilder.For(command.Parameters)
            .Array(NpgsqlTypes.NpgsqlDbType.Integer, ords)
            .Array(NpgsqlTypes.NpgsqlDbType.Text, tenants)
            .Array(NpgsqlTypes.NpgsqlDbType.Text, scopes)
            .Array(NpgsqlTypes.NpgsqlDbType.Text, keys)
            .Array(NpgsqlTypes.NpgsqlDbType.Text, schemas)
            .Array(NpgsqlTypes.NpgsqlDbType.Text, payloads);

        bool complete = true;
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                var row = PgRowReader.Over(reader);
                var winner = ReadBatchWinner(row);
                outputs.Span[row.Int32(0)] = winner;
                complete &= winner.Json is not null;
            }
        }

        if (complete)
        {
            return;
        }

        await using var winners = new NpgsqlCommand(ReadBatchWinnersSql, connectionScope.Connection);
        PgParamBuilder.For(winners.Parameters)
            .Array(NpgsqlTypes.NpgsqlDbType.Integer, ords)
            .Array(NpgsqlTypes.NpgsqlDbType.Text, tenants)
            .Array(NpgsqlTypes.NpgsqlDbType.Text, scopes)
            .Array(NpgsqlTypes.NpgsqlDbType.Text, keys);
        await using var fresh = await winners.ExecuteReaderAsync(cancellationToken);
        while (await fresh.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(fresh);
            int ord = row.Int32(0);
            if (outputs.Span[ord].Json is null)
            {
                outputs.Span[ord] = ReadBatchWinner(row);
            }
        }
    }

    private static PostgresMemoWriteLane.MemoWriteOutcome ReadBatchWinner(PgRowReader row) =>
        new(row.StringOrNull(1), row.StringOrNull(2), row.Boolean(3));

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
            ? await ReadRowAsync(connection, transaction, InsertSql, resultKey, token, schema, outcome.GetRawText())
            : null;
        var inserted = row is not null;
        row ??= await ReadRowAsync(connection, transaction, SelectSql, resultKey, token);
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

    private static async Task<(string Json, string? SchemaId)?> ReadRowAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string sql,
        AttemptStepKey key,
        CancellationToken cancellationToken,
        string? schemaId = null,
        string? rawJson = null)
    {
        await using var command = new NpgsqlCommand(sql, connection, transaction);
        var builder = PgParamBuilder.For(command.Parameters)
            .Text(key.Tenant)
            .Text(key.EffectScope)
            .Text(key.StepKey);
        if (rawJson is not null)
        {
            builder.Text(schemaId).Text(rawJson);
        }

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        if (reader.GetBoolean(2))
        {
            throw new InvalidOperationException("Metered step keys cannot be replayed as ordinary steps.");
        }

        string json = reader.GetString(0);
        string? storedSchema = PgRowReader.Over(reader).StringOrNull(1);
        return (json, storedSchema);
    }

    private static async ValueTask<PostgresMemoWriteLane.MemoWriteOutcome> ReadOutcomeRowAsync(
        NpgsqlConnection connection,
        string sql,
        PostgresMemoWriteLane.MemoWriteItem item,
        bool includePayload,
        CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        var builder = PgParamBuilder.For(command.Parameters)
            .Text(item.Tenant)
            .Text(item.EffectScope)
            .Text(item.StepKey);
        if (includePayload)
        {
            builder.Text(item.SchemaId).Text(item.RawJson);
        }

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return default;
        }

        var row = PgRowReader.Over(reader);
        return new PostgresMemoWriteLane.MemoWriteOutcome(
            row.StringOrNull(0),
            row.StringOrNull(1),
            row.Boolean(2));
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
