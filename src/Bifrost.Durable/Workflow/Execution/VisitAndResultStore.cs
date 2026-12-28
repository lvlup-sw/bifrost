// =============================================================================
// <copyright file="VisitAndResultStore.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Concurrency;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow;

/// <summary>Schema options for <see cref="VisitAndResultStore"/>.</summary>
/// <param name="DatabaseSchemaName">Logical service schema partition key.</param>
public sealed record VisitAndResultStoreOptions(string DatabaseSchemaName)
{
    /// <summary>Initializes options for configuration binding.</summary>
    public VisitAndResultStoreOptions()
        : this(string.Empty)
    {
    }
}

/// <summary>
/// Pure-SQL PostgreSQL persistence store owning <c>bifrost_allocation.visit_record</c> and
/// <c>bifrost_allocation.work_result</c> for standalone visits, supervised dispatches, and committed work results.
/// </summary>
public sealed class VisitAndResultStore
{
    internal interface ITestRecordOverride
    {
        T? TryLoad<T>(string key, Guid guidId) where T : class;

        void Store(string kind, string key, Guid guidId, object? entity, bool deleted);
    }

    /// <summary>Initializes a new instance of the <see cref="VisitAndResultStore"/> class.</summary>
    /// <param name="dataSource">Shared PostgreSQL data source.</param>
    /// <param name="schemaName">Logical service schema partition key.</param>
    public VisitAndResultStore(NpgsqlDataSource dataSource, string schemaName)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentException.ThrowIfNullOrWhiteSpace(schemaName);
        this.DataSource = dataSource;
        this.SchemaName = schemaName;
        this.Options = new VisitAndResultStoreOptions(schemaName);
    }

    internal VisitAndResultStore(string schemaName, ITestRecordOverride testOverride)
    {
        this.DataSource = null!;
        this.SchemaName = schemaName;
        this.Options = new VisitAndResultStoreOptions(schemaName);
        this.TestOverride = testOverride;
    }

    internal static async ValueTask<NpgsqlTransaction> BeginReadOnlySnapshotAsync(
        NpgsqlConnection connection,
        CancellationToken cancellationToken)
    {
        await using var setup = ResourceAcquisition.OwnAsync(
            await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken));
        await using var command = new NpgsqlCommand("SET TRANSACTION READ ONLY", connection, setup.Value);
        await command.ExecuteNonQueryAsync(cancellationToken);
        return setup.Transfer();
    }

    internal ITestRecordOverride? TestOverride { get; }

    /// <summary>Gets the PostgreSQL data source.</summary>
    public NpgsqlDataSource DataSource { get; }

    /// <summary>Gets the logical service schema partition key.</summary>
    public string SchemaName { get; }

    /// <summary>Gets the store options.</summary>
    public VisitAndResultStoreOptions Options { get; }

    /// <summary>Opens a unit-of-work session optionally bound to an active <see cref="NpgsqlTransaction"/>.</summary>
    public VisitAndResultSession LightweightSession(NpgsqlTransaction? transaction = null) =>
        new(this, transaction);

    /// <summary>Opens a read/query session optionally bound to an active <see cref="NpgsqlTransaction"/>.</summary>
    public VisitAndResultSession QuerySession(NpgsqlTransaction? transaction = null) =>
        new(this, transaction);

    internal static async Task PrepareHotStatementsAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using (var visitCmd = new NpgsqlCommand(
            "SELECT payload::text FROM bifrost_allocation.visit_record WHERE service_schema = $1 AND invocation_id = $2",
            connection))
        {
            visitCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
            visitCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid });
            await visitCmd.PrepareAsync(cancellationToken);
        }

        await using (var resultCmd = new NpgsqlCommand(
            "SELECT payload::text FROM bifrost_allocation.work_result WHERE service_schema = $1 AND result_id = $2",
            connection))
        {
            resultCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
            resultCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
            await resultCmd.PrepareAsync(cancellationToken);
        }
    }

    internal static async Task<WorkflowVisitDocument?> LoadVisitAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        string schema,
        Guid invocationId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT payload::text FROM bifrost_allocation.visit_record WHERE service_schema = $1 AND invocation_id = $2",
            conn,
            tx);
        PgParamBuilder.For(cmd.Parameters)
            .Text(schema)
            .Uuid(invocationId);
        return await cmd.ExecuteScalarAsync(cancellationToken) is string json
            ? DeserializeRecord<WorkflowVisitDocument>(json)
            : null;
    }

    internal static async Task<WorkflowResultDocument?> LoadResultAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        string schema,
        string resultId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT payload::text FROM bifrost_allocation.work_result WHERE service_schema = $1 AND result_id = $2",
            conn,
            tx);
        PgParamBuilder.For(cmd.Parameters)
            .Text(schema)
            .Text(resultId);
        return await cmd.ExecuteScalarAsync(cancellationToken) is string json
            ? DeserializeRecord<WorkflowResultDocument>(json)
            : null;
    }

    internal static async Task<List<WorkflowVisitDocument>> LoadVisitsBatchAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        string schema,
        List<Guid> invocationIds,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT payload::text FROM bifrost_allocation.visit_record WHERE service_schema = $1 AND invocation_id = ANY($2::uuid[])",
            conn,
            tx);
        using var ids = PooledUnnestColumn<Guid>.CopyFrom(invocationIds);
        PgParamBuilder.For(cmd.Parameters)
            .Text(schema)
            .Array(NpgsqlDbType.Uuid, ids);
        var results = new List<WorkflowVisitDocument>(invocationIds.Count);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            results.Add(DeserializeRecord<WorkflowVisitDocument>(reader.GetString(0)));
        }

        return results;
    }

    internal static async Task<List<WorkflowResultDocument>> LoadResultsBatchAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        string schema,
        List<string> resultIds,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT payload::text FROM bifrost_allocation.work_result WHERE service_schema = $1 AND result_id = ANY($2::text[])",
            conn,
            tx);
        using var ids = PooledUnnestColumn<string>.CopyFrom(resultIds);
        PgParamBuilder.For(cmd.Parameters)
            .Text(schema)
            .Array(NpgsqlDbType.Text, ids);
        var results = new List<WorkflowResultDocument>(resultIds.Count);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            results.Add(DeserializeRecord<WorkflowResultDocument>(reader.GetString(0)));
        }

        return results;
    }

    internal static async Task<List<T>> ListAllRowsAsync<T>(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        string schema,
        CancellationToken cancellationToken) where T : class
    {
        string sql = typeof(T) == typeof(WorkflowVisitDocument)
            ? "SELECT payload::text FROM bifrost_allocation.visit_record WHERE service_schema = $1 ORDER BY invocation_id"
            : typeof(T) == typeof(WorkflowResultDocument)
                ? "SELECT payload::text FROM bifrost_allocation.work_result WHERE service_schema = $1 ORDER BY result_id"
                : throw UnsupportedType(typeof(T));
        await using var cmd = new NpgsqlCommand(sql, conn, tx);
        PgParamBuilder.For(cmd.Parameters).Text(schema);
        var list = new List<T>();
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            list.Add(DeserializeRecord<T>(reader.GetString(0)));
        }

        return list;
    }

    internal static async Task<int> CountAllRowsAsync<T>(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        string schema,
        CancellationToken cancellationToken) where T : class
    {
        string sql = typeof(T) == typeof(WorkflowVisitDocument)
            ? "SELECT count(*)::int FROM bifrost_allocation.visit_record WHERE service_schema = $1"
            : typeof(T) == typeof(WorkflowResultDocument)
                ? "SELECT count(*)::int FROM bifrost_allocation.work_result WHERE service_schema = $1"
                : throw UnsupportedType(typeof(T));
        await using var cmd = new NpgsqlCommand(sql, conn, tx);
        PgParamBuilder.For(cmd.Parameters).Text(schema);
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(cancellationToken), CultureInfo.InvariantCulture);
    }

    internal static async Task<WorkflowVisitDocument?> FindVisitByWorkIdAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        string schema,
        Guid workId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT payload::text FROM bifrost_allocation.visit_record WHERE service_schema = $1 AND work_id = $2 ORDER BY updated_at DESC LIMIT 1",
            conn,
            tx);
        PgParamBuilder.For(cmd.Parameters)
            .Text(schema)
            .Uuid(workId);
        return await cmd.ExecuteScalarAsync(cancellationToken) is string json
            ? DeserializeRecord<WorkflowVisitDocument>(json)
            : null;
    }

    internal static async Task<WorkflowVisitDocument?> FindVisitByScopeOperationAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        string schema,
        string tenant,
        string scope,
        string operationKey,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT payload::text
            FROM bifrost_allocation.visit_record
            WHERE service_schema = $1 AND tenant = $2 AND scope = $3 AND operation_key = $4
            ORDER BY generation DESC, updated_at DESC
            LIMIT 1
            """,
            conn,
            tx);
        PgParamBuilder.For(cmd.Parameters)
            .Text(schema)
            .Text(tenant)
            .Text(scope)
            .Text(operationKey);
        return await cmd.ExecuteScalarAsync(cancellationToken) is string json
            ? DeserializeRecord<WorkflowVisitDocument>(json)
            : null;
    }

    internal static async Task<WorkflowVisitDocument?> FindVisitByRerunDecisionIdAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        string schema,
        Guid decisionId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT payload::text FROM bifrost_allocation.visit_record WHERE service_schema = $1 AND delivery_id = $2 LIMIT 1",
            conn,
            tx);
        PgParamBuilder.For(cmd.Parameters)
            .Text(schema)
            .Uuid(decisionId);
        return await cmd.ExecuteScalarAsync(cancellationToken) is string json
            ? DeserializeRecord<WorkflowVisitDocument>(json)
            : null;
    }

    internal static async Task FlushVisitAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string schema,
        Guid guidId,
        WorkflowVisitDocument? visit,
        bool deleted,
        bool insertOnly,
        CancellationToken cancellationToken)
    {
        if (deleted)
        {
            await using var del = new NpgsqlCommand(
                "DELETE FROM bifrost_allocation.visit_record WHERE service_schema = $1 AND invocation_id = $2",
                conn,
                tx);
            PgParamBuilder.For(del.Parameters)
                .Text(schema)
                .Uuid(guidId);
            await del.ExecuteNonQueryAsync(cancellationToken);
            return;
        }

        string json = JsonSerializer.Serialize(visit!, DurableDefaultJsonContext.Default.WorkflowVisitDocument);
        string sql = insertOnly
            ? """
              INSERT INTO bifrost_allocation.visit_record
                  (service_schema, invocation_id, tenant, scope, generation, work_id, operation_key, delivery_id, phase, pool, payload, updated_at)
              VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb, clock_timestamp())
              """
            : """
              INSERT INTO bifrost_allocation.visit_record
                  (service_schema, invocation_id, tenant, scope, generation, work_id, operation_key, delivery_id, phase, pool, payload, updated_at)
              VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb, clock_timestamp())
              ON CONFLICT (service_schema, invocation_id) DO UPDATE
              SET tenant = EXCLUDED.tenant,
                  scope = EXCLUDED.scope,
                  generation = EXCLUDED.generation,
                  work_id = EXCLUDED.work_id,
                  operation_key = EXCLUDED.operation_key,
                  delivery_id = EXCLUDED.delivery_id,
                  phase = EXCLUDED.phase,
                  pool = EXCLUDED.pool,
                  payload = EXCLUDED.payload,
                  updated_at = clock_timestamp()
              """;
        await using var cmd = new NpgsqlCommand(sql, conn, tx);
        PgParamBuilder.For(cmd.Parameters)
            .Text(schema)
            .Uuid(visit!.Id)
            .Text(visit.Visit.Intent.Run.Tenant)
            .Text(visit.Visit.Intent.Run.Scope)
            .BigInt(visit.Visit.Intent.Run.Generation);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = visit.Visit.WorkId is { } wid ? wid : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)visit.Visit.Intent.OperationKey ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = visit.RerunDecisionId is { } did ? did : DBNull.Value });
        PgParamBuilder.For(cmd.Parameters)
            .Int((int)visit.Visit.Phase)
            .Text(visit.Route.Pool)
            .Text(json);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task FlushResultAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string schema,
        string key,
        WorkflowResultDocument? result,
        bool deleted,
        bool insertOnly,
        CancellationToken cancellationToken)
    {
        if (deleted)
        {
            await using var del = new NpgsqlCommand(
                "DELETE FROM bifrost_allocation.work_result WHERE service_schema = $1 AND result_id = $2",
                conn,
                tx);
            PgParamBuilder.For(del.Parameters)
                .Text(schema)
                .Text(key);
            await del.ExecuteNonQueryAsync(cancellationToken);
            return;
        }

        (Guid? workId, long revision) = ParseResultKey(result!.Id);
        string json = JsonSerializer.Serialize(result, DurableDefaultJsonContext.Default.WorkflowResultDocument);
        string sql = insertOnly
            ? """
              INSERT INTO bifrost_allocation.work_result
                  (service_schema, result_id, work_id, revision, payload, recorded_at)
              VALUES ($1, $2, $3, $4, $5::jsonb, clock_timestamp())
              """
            : """
              INSERT INTO bifrost_allocation.work_result
                  (service_schema, result_id, work_id, revision, payload, recorded_at)
              VALUES ($1, $2, $3, $4, $5::jsonb, clock_timestamp())
              ON CONFLICT (service_schema, result_id) DO UPDATE
              SET work_id = EXCLUDED.work_id,
                  revision = EXCLUDED.revision,
                  payload = EXCLUDED.payload,
                  recorded_at = clock_timestamp()
              """;
        await using var cmd = new NpgsqlCommand(sql, conn, tx);
        PgParamBuilder.For(cmd.Parameters)
            .Text(schema)
            .Text(result.Id);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = workId is { } wid ? wid : DBNull.Value });
        PgParamBuilder.For(cmd.Parameters)
            .BigInt(revision)
            .Text(json);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static T DeserializeRecord<T>(string json) where T : class =>
        JsonSerializer.Deserialize(json, ResolveTypeInfo<T>())
        ?? throw new InvalidDataException($"Deserialized null record for '{typeof(T).Name}'.");

    internal static NotSupportedException UnsupportedType(Type type) =>
        new($"VisitAndResultStore supports only WorkflowVisitDocument and WorkflowResultDocument; '{type.FullName}' is unsupported.");

    private static (Guid? WorkId, long Revision) ParseResultKey(string key)
    {
        int colon = key.IndexOf(':', StringComparison.Ordinal);
        if (colon > 0 &&
            Guid.TryParse(key.AsSpan(0, colon), out Guid wid) &&
            long.TryParse(key.AsSpan(colon + 1), NumberStyles.Integer, CultureInfo.InvariantCulture, out long rev))
        {
            return (wid, rev);
        }

        return (null, 0);
    }

    private static JsonTypeInfo<T> ResolveTypeInfo<T>()
    {
        Type t = typeof(T);
        object info = t == typeof(WorkflowVisitDocument) ? DurableDefaultJsonContext.Default.WorkflowVisitDocument
            : t == typeof(WorkflowResultDocument) ? DurableDefaultJsonContext.Default.WorkflowResultDocument
            : throw UnsupportedType(t);
        return (JsonTypeInfo<T>)info;
    }
}

/// <summary>
/// Transactional unit-of-work and query session over <c>bifrost_allocation.visit_record</c> and
/// <c>bifrost_allocation.work_result</c>.
/// </summary>
public sealed class VisitAndResultSession : IAsyncDisposable, IDisposable
{
    private readonly NpgsqlTransaction? ambientTransaction;
    private readonly List<PendingMutation> mutations = [];
    private readonly Dictionary<(string Kind, string Id), (bool Deleted, bool InsertOnly, int Index, object? Entity)> indexByKey = [];

    internal VisitAndResultSession(VisitAndResultStore store, NpgsqlTransaction? transaction)
    {
        this.DocumentStore = store;
        this.ambientTransaction = transaction;
    }

    /// <summary>Gets the owning <see cref="VisitAndResultStore"/>.</summary>
    public VisitAndResultStore DocumentStore { get; }

    /// <summary>Loads a record by <see cref="Guid"/> primary key.</summary>
    public Task<T?> LoadAsync<T>(Guid id, CancellationToken cancellationToken = default) where T : class =>
        this.LoadByKeyAsync<T>(FormatGuidKey(id), id, cancellationToken);

    /// <summary>Loads a record by string primary key.</summary>
    public Task<T?> LoadAsync<T>(string id, CancellationToken cancellationToken = default) where T : class
    {
        ArgumentNullException.ThrowIfNull(id);
        if (typeof(T) == typeof(WorkflowVisitDocument))
        {
            return Guid.TryParse(id, out Guid visitId)
                ? this.LoadByKeyAsync<T>(FormatGuidKey(visitId), visitId, cancellationToken)
                : Task.FromResult<T?>(null);
        }

        return this.LoadByKeyAsync<T>(id, Guid.Empty, cancellationToken);
    }

    internal Task<IReadOnlyList<T>> LoadManyAsync<T>(CancellationToken cancellationToken, IEnumerable<Guid> ids) where T : class =>
        this.LoadManyAsync<T>(ids, cancellationToken);

    /// <summary>Loads multiple records by <see cref="Guid"/> primary keys.</summary>
    public async Task<IReadOnlyList<T>> LoadManyAsync<T>(IEnumerable<Guid> ids, CancellationToken cancellationToken = default) where T : class
    {
        ArgumentNullException.ThrowIfNull(ids);
        string kind = KindOf<T>();
        var results = new List<T>();
        List<Guid>? dbGuids = null;
        List<string>? dbKeys = null;
        var seen = new HashSet<Guid>();

        foreach (Guid id in ids)
        {
            ProcessId(kind, results, ref dbGuids, ref dbKeys, seen, id);
        }

        if (dbGuids is { Count: > 0 })
        {
            await TryLoadAsync(cancellationToken, results, dbGuids);
        }

        if (dbKeys is { Count: > 0 })
        {
            await TryParseAsync(cancellationToken, results, dbKeys);
        }

        return results;

        async ValueTask TryLoadAsync(CancellationToken cancellationToken, List<T> results, List<Guid> dbGuids)
        {
            if (this.DocumentStore.TestOverride is { } testGuids)
            {
                foreach (Guid g in dbGuids)
                {
                    if (testGuids.TryLoad<T>(FormatGuidKey(g), g) is not { } found)
                    {
                        continue;
                    }

                    results.Add(found);
                }
            }
            else
            {
                var visits = await this.WithConnectionAsync(
                    (this.DocumentStore.SchemaName, dbGuids),
                    static (state, conn, tx, ct) => VisitAndResultStore.LoadVisitsBatchAsync(conn, tx, state.SchemaName, state.dbGuids, ct),
                    cancellationToken);
                foreach (var v in visits)
                {
                    results.Add((T)(object)v);
                }
            }
        }

        async ValueTask TryParseAsync(CancellationToken cancellationToken, List<T> results, List<string> dbKeys)
        {
            if (this.DocumentStore.TestOverride is { } testKeys)
            {
                foreach (string k in dbKeys)
                {
                    Guid g = Guid.TryParse(k, out Guid parsed) ? parsed : Guid.Empty;
                    if (testKeys.TryLoad<T>(k, g) is not { } found)
                    {
                        continue;
                    }

                    results.Add(found);
                }
            }
            else
            {
                var fetched = await this.WithConnectionAsync(
                    (this.DocumentStore.SchemaName, dbKeys),
                    static (state, conn, tx, ct) => VisitAndResultStore.LoadResultsBatchAsync(conn, tx, state.SchemaName, state.dbKeys, ct),
                    cancellationToken);
                foreach (var r in fetched)
                {
                    results.Add((T)(object)r);
                }
            }
        }

        void ProcessId(
            string kind,
            List<T> results,
            ref List<Guid>? dbGuids,
            ref List<string>? dbKeys,
            HashSet<Guid> seen,
            Guid id)
        {
            if (!seen.Add(id))
            {
                return;
            }

            string key = FormatGuidKey(id);
            if (this.indexByKey.TryGetValue((kind, key), out var staged))
            {
                if (!staged.Deleted && staged.Entity is T typed)
                {
                    results.Add(typed);
                }

                return;
            }

            if (typeof(T) == typeof(WorkflowVisitDocument))
            {
                (dbGuids ??= []).Add(id);
            }
            else
            {
                (dbKeys ??= []).Add(key);
            }
        }
    }

    internal Task<IReadOnlyList<T>> LoadManyAsync<T>(CancellationToken cancellationToken, IEnumerable<string> ids) where T : class =>
        this.LoadManyAsync<T>(ids, cancellationToken);

    /// <summary>Loads multiple records by string primary keys.</summary>
    public async Task<IReadOnlyList<T>> LoadManyAsync<T>(IEnumerable<string> ids, CancellationToken cancellationToken = default) where T : class
    {
        ArgumentNullException.ThrowIfNull(ids);
        if (typeof(T) == typeof(WorkflowVisitDocument))
        {
            var parsedVisitIds = new List<Guid>();
            foreach (string rawVisitId in ids)
            {
                if (!Guid.TryParse(rawVisitId, out Guid visitGuid))
                {
                    continue;
                }

                parsedVisitIds.Add(visitGuid);
            }

            return parsedVisitIds.Count == 0
                ? []
                : await this.LoadManyAsync<T>(parsedVisitIds, cancellationToken);
        }

        string kind = KindOf<T>();
        var results = new List<T>();
        List<string>? dbKeys = null;
        var seen = new HashSet<string>(StringComparer.Ordinal);

        foreach (string key in ids)
        {
            if (!seen.Add(key))
            {
                continue;
            }

            if (this.indexByKey.TryGetValue((kind, key), out var staged))
            {
                ProcessKey(results, staged);

                continue;
            }

            (dbKeys ??= []).Add(key);
        }

        if (dbKeys is { Count: > 0 })
        {
            await TryParseAsync(cancellationToken, results, dbKeys);
        }

        return results;

        async ValueTask TryParseAsync(CancellationToken cancellationToken, List<T> results, List<string> dbKeys)
        {
            if (this.DocumentStore.TestOverride is { } testKeys)
            {
                foreach (string k in dbKeys)
                {
                    Guid g = Guid.TryParse(k, out Guid parsed) ? parsed : Guid.Empty;
                    if (testKeys.TryLoad<T>(k, g) is not { } found)
                    {
                        continue;
                    }

                    results.Add(found);
                }
            }
            else
            {
                var fetched = await this.WithConnectionAsync(
                    (this.DocumentStore.SchemaName, dbKeys),
                    static (state, conn, tx, ct) => VisitAndResultStore.LoadResultsBatchAsync(conn, tx, state.SchemaName, state.dbKeys, ct),
                    cancellationToken);
                foreach (var r in fetched)
                {
                    results.Add((T)(object)r);
                }
            }
        }

        static void ProcessKey(List<T> results, (bool Deleted, bool InsertOnly, int Index, object? Entity) staged)
        {
            if (!staged.Deleted && staged.Entity is T typed)
            {
                results.Add(typed);
            }
        }
    }

    /// <summary>Stages one or more records for upsert on <see cref="SaveChangesAsync"/>.</summary>
    public void Store<T>(params T[] entities) where T : class
    {
        ArgumentNullException.ThrowIfNull(entities);
        for (int i = 0; i < entities.Length; i++)
        {
            this.StageWrite(entities[i], insertOnly: false);
        }
    }

    /// <summary>Stages one or more records for insert on <see cref="SaveChangesAsync"/>.</summary>
    public void Insert<T>(params T[] entities) where T : class
    {
        ArgumentNullException.ThrowIfNull(entities);
        for (int i = 0; i < entities.Length; i++)
        {
            this.StageWrite(entities[i], insertOnly: true);
        }
    }

    /// <summary>Stages deletion of a record by <see cref="Guid"/> key.</summary>
    public void Delete<T>(Guid id) where T : class =>
        this.StageDelete(typeof(T), KindOf<T>(), FormatGuidKey(id), id);

    /// <summary>Stages deletion of a record by string key.</summary>
    public void Delete<T>(string id) where T : class
    {
        ArgumentNullException.ThrowIfNull(id);
        if (typeof(T) == typeof(WorkflowVisitDocument))
        {
            if (Guid.TryParse(id, out Guid visitGuid))
            {
                this.StageDelete(typeof(T), KindOf<T>(), FormatGuidKey(visitGuid), visitGuid);
            }

            return;
        }

        this.StageDelete(typeof(T), KindOf<T>(), id, Guid.Empty);
    }

    /// <summary>Stages deletion of a record instance.</summary>
    public void DeleteEntity<T>(T entity) where T : class
    {
        ArgumentNullException.ThrowIfNull(entity);
        var meta = ExtractMetadata(entity);
        this.StageDelete(entity.GetType(), meta.Kind, meta.Key, meta.GuidId);
    }

    /// <summary>Discards all uncommitted writes staged in this session.</summary>
    public void EjectAllPendingChanges()
    {
        this.mutations.Clear();
        this.indexByKey.Clear();
    }

    /// <summary>Flushes all staged inserts, upserts, and deletes to PostgreSQL.</summary>
    public async Task SaveChangesAsync(CancellationToken cancellationToken = default)
    {
        if (this.mutations.Count == 0)
        {
            return;
        }

        if (this.DocumentStore.TestOverride is { } testOverride)
        {
            for (int i = 0; i < this.mutations.Count; i++)
            {
                var m = this.mutations[i];
                testOverride.Store(m.Meta.Kind, m.Meta.Key, m.Meta.GuidId, m.Entity, m.Deleted);
            }

            this.EjectAllPendingChanges();
            return;
        }

        if (this.ambientTransaction is { } tx)
        {
            await this.FlushToTransactionAsync(tx.Connection!, tx, cancellationToken);
        }
        else
        {
            await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DocumentStore.DataSource, cancellationToken);
            var conn = connScope.Connection;
            await using var ownedTx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
            await this.FlushToTransactionAsync(conn, ownedTx, cancellationToken);
            await FencedCommit.CommitOnceAsync(ownedTx, cancellationToken);
        }

        this.EjectAllPendingChanges();
    }

    /// <summary>Lists all records of type <typeparamref name="T"/> in this service schema, including staged session changes.</summary>
    public async Task<IReadOnlyList<T>> ListAllAsync<T>(CancellationToken cancellationToken = default) where T : class
    {
        var committed = await this.WithConnectionAsync(
            this.DocumentStore.SchemaName,
            static (schema, conn, tx, ct) => VisitAndResultStore.ListAllRowsAsync<T>(conn, tx, schema, ct),
            cancellationToken);
        return this.OverlayStaged(committed);
    }

    /// <summary>Counts all records of type <typeparamref name="T"/> in this service schema, including staged session changes.</summary>
    public async Task<int> CountAllAsync<T>(CancellationToken cancellationToken = default) where T : class
    {
        if (this.mutations.Count > 0)
        {
            return (await this.ListAllAsync<T>(cancellationToken)).Count;
        }

        return await this.WithConnectionAsync(
            this.DocumentStore.SchemaName,
            static (schema, conn, tx, ct) => VisitAndResultStore.CountAllRowsAsync<T>(conn, tx, schema, ct),
            cancellationToken);
    }

    internal T? TryPeekStaged<T>(Guid id) where T : class
    {
        string kind = KindOf<T>();
        string key = FormatGuidKey(id);
        return this.indexByKey.TryGetValue((kind, key), out var staged) && !staged.Deleted
            ? staged.Entity as T
            : null;
    }

    internal Task<WorkflowVisitDocument?> FindVisitByWorkIdAsync(Guid workId, CancellationToken cancellationToken = default)
    {
        foreach (var m in this.mutations)
        {
            if (!m.Deleted && m.Entity is WorkflowVisitDocument stagedVisit && stagedVisit.Visit.WorkId == workId)
            {
                return Task.FromResult<WorkflowVisitDocument?>(stagedVisit);
            }
        }

        return this.WithConnectionAsync(
            (this.DocumentStore.SchemaName, workId),
            static (state, conn, tx, ct) => VisitAndResultStore.FindVisitByWorkIdAsync(conn, tx, state.SchemaName, state.workId, ct),
            cancellationToken);
    }

    internal Task<WorkflowVisitDocument?> FindVisitByScopeOperationAsync(
        string tenant,
        string scope,
        string operationKey,
        CancellationToken cancellationToken = default)
    {
        foreach (var m in this.mutations)
        {
            if (!m.Deleted &&
                m.Entity is WorkflowVisitDocument stagedVisit &&
                string.Equals(stagedVisit.Visit.Intent.Run.Tenant, tenant, StringComparison.Ordinal) &&
                string.Equals(stagedVisit.Visit.Intent.Run.Scope, scope, StringComparison.Ordinal) &&
                string.Equals(stagedVisit.Visit.Intent.OperationKey, operationKey, StringComparison.Ordinal))
            {
                return Task.FromResult<WorkflowVisitDocument?>(stagedVisit);
            }
        }

        return this.WithConnectionAsync(
            (this.DocumentStore.SchemaName, tenant, scope, operationKey),
            static (state, conn, tx, ct) => VisitAndResultStore.FindVisitByScopeOperationAsync(conn, tx, state.SchemaName, state.tenant, state.scope, state.operationKey, ct),
            cancellationToken);
    }

    internal Task<WorkflowVisitDocument?> FindVisitByRerunDecisionIdAsync(Guid decisionId, CancellationToken cancellationToken = default)
    {
        foreach (var m in this.mutations)
        {
            if (!m.Deleted && m.Entity is WorkflowVisitDocument stagedVisit && stagedVisit.RerunDecisionId == decisionId)
            {
                return Task.FromResult<WorkflowVisitDocument?>(stagedVisit);
            }
        }

        return this.WithConnectionAsync(
            (this.DocumentStore.SchemaName, decisionId),
            static (state, conn, tx, ct) => VisitAndResultStore.FindVisitByRerunDecisionIdAsync(conn, tx, state.SchemaName, state.decisionId, ct),
            cancellationToken);
    }

    internal async Task<bool> IsVisitAwaitingReviewAsync(Guid invocationId, CancellationToken cancellationToken = default)
    {
        var visit = await this.LoadAsync<WorkflowVisitDocument>(invocationId, cancellationToken);
        return visit?.Visit.Phase == DispatchPhase.AwaitingReview;
    }

    /// <inheritdoc />
    public void Dispose() => this.EjectAllPendingChanges();

    /// <inheritdoc />
    public ValueTask DisposeAsync()
    {
        this.EjectAllPendingChanges();
        return ValueTask.CompletedTask;
    }

    private async Task<T?> LoadByKeyAsync<T>(string key, Guid guidId, CancellationToken cancellationToken) where T : class
    {
        string kind = KindOf<T>();
        if (this.indexByKey.TryGetValue((kind, key), out var staged))
        {
            return staged.Deleted ? null : staged.Entity as T;
        }

        if (this.DocumentStore.TestOverride is { } testOverride)
        {
            return testOverride.TryLoad<T>(key, guidId);
        }

        if (typeof(T) == typeof(WorkflowVisitDocument))
        {
            var visit = await this.WithConnectionAsync(
                (this.DocumentStore.SchemaName, guidId),
                static (state, conn, tx, ct) => VisitAndResultStore.LoadVisitAsync(conn, tx, state.SchemaName, state.guidId, ct),
                cancellationToken);
            return visit as T;
        }

        if (typeof(T) == typeof(WorkflowResultDocument))
        {
            var res = await this.WithConnectionAsync(
                (this.DocumentStore.SchemaName, key), static (state, conn, tx, ct) => VisitAndResultStore.LoadResultAsync(conn, tx, state.SchemaName, state.key, ct),
                cancellationToken);
            return res as T;
        }

        throw VisitAndResultStore.UnsupportedType(typeof(T));
    }

    private IReadOnlyList<T> OverlayStaged<T>(List<T> committed) where T : class
    {
        if (this.mutations.Count == 0)
        {
            return committed;
        }

        string kind = KindOf<T>();
        bool anyForKind = false;
        for (int i = 0; i < this.mutations.Count; i++)
        {
            if (!string.Equals(this.mutations[i].Meta.Kind, kind, StringComparison.Ordinal))
            {
                continue;
            }

            anyForKind = true;
            break;
        }

        if (!anyForKind)
        {
            return committed;
        }

        var byKey = new Dictionary<string, T>(committed.Count, StringComparer.Ordinal);
        var orderedKeys = new List<string>(committed.Count);
        for (int i = 0; i < committed.Count; i++)
        {
            string key = ExtractMetadata(committed[i]).Key;
            if (byKey.TryAdd(key, committed[i]))
            {
                orderedKeys.Add(key);
            }
            else
            {
                byKey[key] = committed[i];
            }
        }

        for (int i = 0; i < this.mutations.Count; i++)
        {
            ProcessMutations(kind, byKey, orderedKeys, i);
        }

        var merged = new List<T>(byKey.Count);
        for (int i = 0; i < orderedKeys.Count; i++)
        {
            if (byKey.TryGetValue(orderedKeys[i], out var entity))
            {
                merged.Add(entity);
            }
        }

        return merged;

        void ProcessMutations(string kind, Dictionary<string, T> byKey, List<string> orderedKeys, int i)
        {
            var m = this.mutations[i];
            if (!string.Equals(m.Meta.Kind, kind, StringComparison.Ordinal))
            {
                return;
            }

            if (m.Deleted)
            {
                byKey.Remove(m.Meta.Key);
            }
            else if (m.Entity is T typed)
            {
                if (byKey.TryAdd(m.Meta.Key, typed))
                {
                    orderedKeys.Add(m.Meta.Key);
                }
                else
                {
                    byKey[m.Meta.Key] = typed;
                }
            }
        }
    }

    private void StageWrite<T>(T entity, bool insertOnly) where T : class
    {
        ArgumentNullException.ThrowIfNull(entity);
        Type runtimeType = entity.GetType();
        var meta = ExtractMetadata(entity);
        if (!insertOnly && this.indexByKey.TryGetValue((meta.Kind, meta.Key), out var existing) && !existing.InsertOnly)
        {
            var updated = new PendingMutation(runtimeType, meta, entity, Deleted: false, InsertOnly: false);
            this.mutations[existing.Index] = updated;
            this.indexByKey[(meta.Kind, meta.Key)] = (false, false, existing.Index, entity);
            return;
        }

        int idx = this.mutations.Count;
        this.mutations.Add(new PendingMutation(runtimeType, meta, entity, Deleted: false, InsertOnly: insertOnly));
        this.indexByKey[(meta.Kind, meta.Key)] = (false, insertOnly, idx, entity);
    }

    private void StageDelete(Type clrType, string kind, string key, Guid guidId)
    {
        var meta = new RecordMetadata(kind, key, guidId);
        if (this.indexByKey.TryGetValue((kind, key), out var existing) && !existing.InsertOnly)
        {
            this.mutations[existing.Index] = new PendingMutation(clrType, meta, null, Deleted: true, InsertOnly: false);
            this.indexByKey[(kind, key)] = (true, false, existing.Index, null);
            return;
        }

        int idx = this.mutations.Count;
        this.mutations.Add(new PendingMutation(clrType, meta, null, Deleted: true, InsertOnly: false));
        this.indexByKey[(kind, key)] = (true, false, idx, null);
    }

    private async Task FlushToTransactionAsync(NpgsqlConnection conn, NpgsqlTransaction tx, CancellationToken cancellationToken)
    {
        string schema = this.DocumentStore.SchemaName;
        for (int i = 0; i < this.mutations.Count; i++)
        {
            var mutation = this.mutations[i];
            if (mutation.ClrType == typeof(WorkflowVisitDocument) || mutation.Meta.Kind == "visit")
            {
                await VisitAndResultStore.FlushVisitAsync(
                    conn, tx, schema, mutation.Meta.GuidId, mutation.Entity as WorkflowVisitDocument, mutation.Deleted, mutation.InsertOnly, cancellationToken);
            }
            else if (mutation.ClrType == typeof(WorkflowResultDocument) || mutation.Meta.Kind == "result")
            {
                await VisitAndResultStore.FlushResultAsync(
                    conn, tx, schema, mutation.Meta.Key, mutation.Entity as WorkflowResultDocument, mutation.Deleted, mutation.InsertOnly, cancellationToken);
            }
            else
            {
                throw VisitAndResultStore.UnsupportedType(mutation.ClrType);
            }
        }
    }

    private async Task<TResult> WithConnectionAsync<TState, TResult>(
        TState state,
        Func<TState, NpgsqlConnection, NpgsqlTransaction?, CancellationToken, Task<TResult>> action,
        CancellationToken cancellationToken)
    {
        if (this.ambientTransaction is { } tx)
        {
            return await action(state, tx.Connection!, tx, cancellationToken);
        }

        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DocumentStore.DataSource, cancellationToken);
        var conn = connScope.Connection;
        return await action(state, conn, null, cancellationToken);
    }

    private static string FormatGuidKey(Guid id) =>
        id.ToString("N", CultureInfo.InvariantCulture);

    private static string KindOf<T>()
    {
        Type t = typeof(T);
        if (t == typeof(WorkflowVisitDocument))
        {
            return "visit";
        }

        if (t == typeof(WorkflowResultDocument))
        {
            return "result";
        }

        throw VisitAndResultStore.UnsupportedType(t);
    }

    private static RecordMetadata ExtractMetadata(object entity) => entity switch
    {
        WorkflowVisitDocument v => new("visit", v.Id.ToString("N", CultureInfo.InvariantCulture), v.Id),
        WorkflowResultDocument r => new("result", r.Id, Guid.Empty),
        _ => throw VisitAndResultStore.UnsupportedType(entity.GetType()),
    };

    private readonly record struct RecordMetadata(string Kind, string Key, Guid GuidId);

    private readonly record struct PendingMutation(
        Type ClrType,
        RecordMetadata Meta,
        object? Entity,
        bool Deleted,
        bool InsertOnly);
}
