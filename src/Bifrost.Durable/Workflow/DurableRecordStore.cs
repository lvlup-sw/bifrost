// =============================================================================
// <copyright file="DurableRecordStore.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow;

/// <summary>Schema options for <see cref="DurableRecordStore"/>.</summary>
/// <param name="DatabaseSchemaName">Logical service schema partition key.</param>
public sealed record DurableRecordStoreOptions(string DatabaseSchemaName)
{
    /// <summary>Initializes options for configuration binding.</summary>
    public DurableRecordStoreOptions()
        : this(string.Empty)
    {
    }
}

/// <summary>
/// Pure-SQL PostgreSQL persistence store for standalone visits, work results, and allocator-backed coordinator records
/// in <c>bifrost_allocation</c> (#575, #593).
/// </summary>
public sealed class DurableRecordStore
{
    private readonly System.Collections.Concurrent.ConcurrentDictionary<Type, CustomRecordCodec> customCodecs = new();

    internal interface ITestRecordOverride
    {
        T? TryLoad<T>(string key, Guid guidId) where T : class;

        void Store(string kind, string key, Guid guidId, object? entity, bool deleted);
    }

    /// <summary>Initializes a new instance of the <see cref="DurableRecordStore"/> class.</summary>
    /// <param name="dataSource">Shared PostgreSQL data source.</param>
    /// <param name="schemaName">Logical service schema partition key.</param>
    public DurableRecordStore(NpgsqlDataSource dataSource, string schemaName)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentException.ThrowIfNullOrWhiteSpace(schemaName);
        this.DataSource = dataSource;
        this.SchemaName = schemaName;
        this.Options = new DurableRecordStoreOptions(schemaName);
    }

    internal DurableRecordStore(string schemaName, ITestRecordOverride testOverride)
    {
        this.DataSource = null!;
        this.SchemaName = schemaName;
        this.Options = new DurableRecordStoreOptions(schemaName);
        this.TestOverride = testOverride;
    }

    internal ITestRecordOverride? TestOverride { get; }

    internal static async Task PrepareHotStatementsAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        string[] statements =
        [
            "SELECT payload::text FROM bifrost_allocation.coordinator_record WHERE service_schema = $1 AND record_kind = $2 AND record_id = $3",
            "SELECT payload::text FROM bifrost_allocation.visit_record WHERE service_schema = $1 AND invocation_id = $2",
            "SELECT payload::text FROM bifrost_allocation.work_result WHERE service_schema = $1 AND result_id = $2",
        ];
        for (int i = 0; i < statements.Length; i++)
        {
            await using var cmd = new NpgsqlCommand(statements[i], connection);
            if (i == 1)
            {
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid });
            }
            else if (i == 2)
            {
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
            }
            else
            {
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
            }

            await cmd.PrepareAsync(cancellationToken);
        }
    }

    /// <summary>Gets the PostgreSQL data source.</summary>
    public NpgsqlDataSource DataSource { get; }

    /// <summary>Gets the logical service schema partition key.</summary>
    public string SchemaName { get; }

    /// <summary>Gets the store options.</summary>
    public DurableRecordStoreOptions Options { get; }

    /// <summary>Registers a typed JSON codec and key selector for an application-owned record type.</summary>
    public void RegisterCustomRecord<T>(Func<T, string> keySelector, JsonTypeInfo<T> jsonTypeInfo) where T : class
    {
        ArgumentNullException.ThrowIfNull(keySelector);
        ArgumentNullException.ThrowIfNull(jsonTypeInfo);
        string kind = "custom:" + (typeof(T).FullName ?? typeof(T).Name);
        this.customCodecs[typeof(T)] = new CustomRecordCodec(
            kind,
            obj => keySelector((T)obj),
            obj => JsonSerializer.Serialize((T)obj, jsonTypeInfo),
            json => JsonSerializer.Deserialize(json, jsonTypeInfo)
                ?? throw new InvalidDataException($"Deserialized null custom record for '{typeof(T).Name}'."));
    }

    internal bool TryGetCustomCodec(Type type, out CustomRecordCodec codec) =>
        this.customCodecs.TryGetValue(type, out codec!);

    internal sealed record CustomRecordCodec(
        string Kind,
        Func<object, string> KeyOf,
        Func<object, string> Serialize,
        Func<string, object> Deserialize);

    /// <summary>Opens a unit-of-work session optionally bound to an active <see cref="NpgsqlTransaction"/>.</summary>
    public DurableRecordSession LightweightSession(NpgsqlTransaction? transaction = null) =>
        new(this, transaction);

    /// <summary>Opens a read/query session optionally bound to an active <see cref="NpgsqlTransaction"/>.</summary>
    public DurableRecordSession QuerySession(NpgsqlTransaction? transaction = null) =>
        new(this, transaction);
}

/// <summary>
/// Transactional unit-of-work and query session over <c>bifrost_allocation.visit_record</c>,
/// <c>bifrost_allocation.work_result</c>, and <c>bifrost_allocation.coordinator_record</c>.
/// </summary>
public sealed class DurableRecordSession : IAsyncDisposable, IDisposable
{
    private readonly NpgsqlTransaction? ambientTransaction;
    private readonly List<PendingMutation> mutations = [];
    private readonly Dictionary<(string Kind, string Id), (bool Deleted, bool InsertOnly, int Index, object? Entity)> indexByKey = [];

    internal DurableRecordSession(DurableRecordStore store, NpgsqlTransaction? transaction)
    {
        this.DocumentStore = store;
        this.ambientTransaction = transaction;
    }

    /// <summary>Gets the owning <see cref="DurableRecordStore"/>.</summary>
    public DurableRecordStore DocumentStore { get; }

    /// <summary>Loads a record by <see cref="Guid"/> primary key.</summary>
    public Task<T?> LoadAsync<T>(Guid id, CancellationToken cancellationToken = default) where T : class =>
        this.LoadByKeyAsync<T>(FormatGuidKey<T>(id), id, cancellationToken);

    /// <summary>Loads a record by string primary key.</summary>
    public Task<T?> LoadAsync<T>(string id, CancellationToken cancellationToken = default) where T : class
    {
        ArgumentNullException.ThrowIfNull(id);
        if (typeof(T) == typeof(WorkflowVisitDocument))
        {
            return Guid.TryParse(id, out Guid visitId)
                ? this.LoadByKeyAsync<T>(FormatGuidKey<T>(visitId), visitId, cancellationToken)
                : Task.FromResult<T?>(null);
        }

        return this.LoadByKeyAsync<T>(NormalizeStringKey<T>(id), Guid.Empty, cancellationToken);
    }

    internal Task<IReadOnlyList<T>> LoadManyAsync<T>(CancellationToken cancellationToken, IEnumerable<Guid> ids) where T : class =>
        this.LoadManyAsync<T>(ids, cancellationToken);

    /// <summary>Loads multiple records by <see cref="Guid"/> primary keys.</summary>
    public async Task<IReadOnlyList<T>> LoadManyAsync<T>(IEnumerable<Guid> ids, CancellationToken cancellationToken = default) where T : class
    {
        ArgumentNullException.ThrowIfNull(ids);
        string kind = this.KindOf<T>();
        var results = new List<T>();
        List<Guid>? dbGuids = null;
        List<string>? dbKeys = null;
        var seen = new HashSet<Guid>();

        foreach (Guid id in ids)
        {
            if (!seen.Add(id))
            {
                continue;
            }

            string key = FormatGuidKey<T>(id);
            if (this.indexByKey.TryGetValue((kind, key), out var staged))
            {
                if (!staged.Deleted && staged.Entity is T typed)
                {
                    results.Add(typed);
                }

                continue;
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

        if (dbGuids is { Count: > 0 })
        {
            if (this.DocumentStore.TestOverride is { } testGuids)
            {
                foreach (Guid g in dbGuids)
                {
                    if (testGuids.TryLoad<T>(FormatGuidKey<T>(g), g) is { } found)
                    {
                        results.Add(found);
                    }
                }
            }
            else
            {
                await this.WithConnectionAsync(
                    async (conn, tx, ct) =>
                    {
                        await using var cmd = new NpgsqlCommand(
                            "SELECT payload::text FROM bifrost_allocation.visit_record WHERE service_schema = $1 AND invocation_id = ANY($2::uuid[])",
                            conn,
                            tx);
                        cmd.Parameters.AddWithValue(this.DocumentStore.SchemaName);
                        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [.. dbGuids] });
                        await using var reader = await cmd.ExecuteReaderAsync(ct);
                        while (await reader.ReadAsync(ct))
                        {
                            results.Add(this.DeserializeRecord<T>(reader.GetString(0)));
                        }

                        return 0;
                    },
                    cancellationToken);
            }
        }

        if (dbKeys is { Count: > 0 })
        {
            if (this.DocumentStore.TestOverride is { } testKeys)
            {
                foreach (string k in dbKeys)
                {
                    Guid g = Guid.TryParse(k, out Guid parsed) ? parsed : Guid.Empty;
                    if (testKeys.TryLoad<T>(k, g) is { } found)
                    {
                        results.Add(found);
                    }
                }
            }
            else
            {
                var fetched = await this.LoadCoordinatorOrResultBatchAsync<T>(kind, dbKeys, cancellationToken);
                results.AddRange(fetched);
            }
        }

        return results;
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
                if (Guid.TryParse(rawVisitId, out Guid visitGuid))
                {
                    parsedVisitIds.Add(visitGuid);
                }
            }

            return parsedVisitIds.Count == 0
                ? []
                : await this.LoadManyAsync<T>(parsedVisitIds, cancellationToken);
        }

        string kind = this.KindOf<T>();
        var results = new List<T>();
        List<string>? dbKeys = null;
        var seen = new HashSet<string>(StringComparer.Ordinal);

        foreach (string rawId in ids)
        {
            string key = NormalizeStringKey<T>(rawId);
            if (!seen.Add(key))
            {
                continue;
            }

            if (this.indexByKey.TryGetValue((kind, key), out var staged))
            {
                if (!staged.Deleted && staged.Entity is T typed)
                {
                    results.Add(typed);
                }

                continue;
            }

            (dbKeys ??= []).Add(key);
        }

        if (dbKeys is { Count: > 0 })
        {
            if (this.DocumentStore.TestOverride is { } testKeys)
            {
                foreach (string k in dbKeys)
                {
                    Guid g = Guid.TryParse(k, out Guid parsed) ? parsed : Guid.Empty;
                    if (testKeys.TryLoad<T>(k, g) is { } found)
                    {
                        results.Add(found);
                    }
                }
            }
            else
            {
                var fetched = await this.LoadCoordinatorOrResultBatchAsync<T>(kind, dbKeys, cancellationToken);
                results.AddRange(fetched);
            }
        }

        return results;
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
        this.StageDelete(typeof(T), this.KindOf<T>(), FormatGuidKey<T>(id), id);

    /// <summary>Stages deletion of a record by string key.</summary>
    public void Delete<T>(string id) where T : class
    {
        ArgumentNullException.ThrowIfNull(id);
        if (typeof(T) == typeof(WorkflowVisitDocument))
        {
            if (Guid.TryParse(id, out Guid visitGuid))
            {
                this.StageDelete(typeof(T), this.KindOf<T>(), FormatGuidKey<T>(visitGuid), visitGuid);
            }

            return;
        }

        this.StageDelete(typeof(T), this.KindOf<T>(), NormalizeStringKey<T>(id), Guid.Empty);
    }

    /// <summary>Stages deletion of a record instance.</summary>
    public void DeleteEntity<T>(T entity) where T : class
    {
        ArgumentNullException.ThrowIfNull(entity);
        var meta = this.ExtractMetadata(entity);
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
            await using var conn = await this.DocumentStore.DataSource.OpenConnectionAsync(cancellationToken);
            await using var ownedTx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
            await this.FlushToTransactionAsync(conn, ownedTx, cancellationToken);
            await ownedTx.CommitAsync(cancellationToken);
        }

        this.EjectAllPendingChanges();
    }

    /// <summary>Lists all records of type <typeparamref name="T"/> in this service schema, including staged session changes.</summary>
    public async Task<IReadOnlyList<T>> ListAllAsync<T>(CancellationToken cancellationToken = default) where T : class
    {
        if (typeof(T) == typeof(WorkflowEmissionReceipt))
        {
            var emissions = await SqlDeliveryAndEmissionStore.ListEmissionsAsync(this.DocumentStore, cancellationToken);
            return (IReadOnlyList<T>)(object)emissions;
        }

        var committed = await this.WithConnectionAsync<List<T>>(
            async (conn, tx, ct) =>
            {
                string sql = typeof(T) == typeof(WorkflowVisitDocument)
                    ? "SELECT payload::text FROM bifrost_allocation.visit_record WHERE service_schema = $1 ORDER BY invocation_id"
                    : typeof(T) == typeof(WorkflowResultDocument)
                        ? "SELECT payload::text FROM bifrost_allocation.work_result WHERE service_schema = $1 ORDER BY result_id"
                        : "SELECT payload::text FROM bifrost_allocation.coordinator_record WHERE service_schema = $1 AND record_kind = $2 ORDER BY record_id";
                await using var cmd = new NpgsqlCommand(sql, conn, tx);
                cmd.Parameters.AddWithValue(this.DocumentStore.SchemaName);
                if (typeof(T) != typeof(WorkflowVisitDocument) && typeof(T) != typeof(WorkflowResultDocument))
                {
                    cmd.Parameters.AddWithValue(this.KindOf<T>());
                }

                var list = new List<T>();
                await using var reader = await cmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    list.Add(this.DeserializeRecord<T>(reader.GetString(0)));
                }

                return list;
            },
            cancellationToken);

        return this.OverlayStaged(committed);
    }

    /// <summary>Counts all records of type <typeparamref name="T"/> in this service schema, including staged session changes.</summary>
    public async Task<int> CountAllAsync<T>(CancellationToken cancellationToken = default) where T : class
    {
        if (typeof(T) == typeof(WorkflowEmissionReceipt))
        {
            return await SqlDeliveryAndEmissionStore.CountEmissionsAsync(this.DocumentStore, cancellationToken);
        }

        if (this.mutations.Count > 0)
        {
            return (await this.ListAllAsync<T>(cancellationToken)).Count;
        }

        return await this.WithConnectionAsync(
            async (conn, tx, ct) =>
            {
                string sql = typeof(T) == typeof(WorkflowVisitDocument)
                    ? "SELECT count(*)::int FROM bifrost_allocation.visit_record WHERE service_schema = $1"
                    : typeof(T) == typeof(WorkflowResultDocument)
                        ? "SELECT count(*)::int FROM bifrost_allocation.work_result WHERE service_schema = $1"
                        : "SELECT count(*)::int FROM bifrost_allocation.coordinator_record WHERE service_schema = $1 AND record_kind = $2";
                await using var cmd = new NpgsqlCommand(sql, conn, tx);
                cmd.Parameters.AddWithValue(this.DocumentStore.SchemaName);
                if (typeof(T) != typeof(WorkflowVisitDocument) && typeof(T) != typeof(WorkflowResultDocument))
                {
                    cmd.Parameters.AddWithValue(this.KindOf<T>());
                }

                return Convert.ToInt32(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
            },
            cancellationToken);
    }

    internal T? TryPeekStaged<T>(Guid id) where T : class
    {
        string kind = this.KindOf<T>();
        string key = FormatGuidKey<T>(id);
        return this.indexByKey.TryGetValue((kind, key), out var staged) && !staged.Deleted
            ? staged.Entity as T
            : null;
    }

    internal Task<IReadOnlyList<WorkflowHistoryDocument>> QueryHistoryForRunsAsync(
        IReadOnlyCollection<Guid> runIds,
        CancellationToken cancellationToken = default)
    {
        if (runIds.Count == 0)
        {
            return Task.FromResult<IReadOnlyList<WorkflowHistoryDocument>>([]);
        }

        return this.WithConnectionAsync<IReadOnlyList<WorkflowHistoryDocument>>(
            async (conn, tx, ct) =>
            {
                await using var cmd = new NpgsqlCommand(
                    """
                    SELECT payload::text
                    FROM bifrost_allocation.coordinator_record
                    WHERE service_schema = $1 AND record_kind = 'history' AND run_id = ANY($2::uuid[])
                    ORDER BY run_id ASC, sequence ASC
                    """,
                    conn,
                    tx);
                cmd.Parameters.AddWithValue(this.DocumentStore.SchemaName);
                cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [.. runIds] });
                var list = new List<WorkflowHistoryDocument>();
                await using var reader = await cmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    list.Add(this.DeserializeRecord<WorkflowHistoryDocument>(reader.GetString(0)));
                }

                return list;
            },
            cancellationToken);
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
            async (conn, tx, ct) =>
            {
                await using var cmd = new NpgsqlCommand(
                    "SELECT payload::text FROM bifrost_allocation.visit_record WHERE service_schema = $1 AND work_id = $2 ORDER BY updated_at DESC LIMIT 1",
                    conn,
                    tx);
                cmd.Parameters.AddWithValue(this.DocumentStore.SchemaName);
                cmd.Parameters.AddWithValue(workId);
                return await cmd.ExecuteScalarAsync(ct) is string json
                    ? DeserializeRecord<WorkflowVisitDocument>(json)
                    : null;
            },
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
            async (conn, tx, ct) =>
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
                cmd.Parameters.AddWithValue(this.DocumentStore.SchemaName);
                cmd.Parameters.AddWithValue(tenant);
                cmd.Parameters.AddWithValue(scope);
                cmd.Parameters.AddWithValue(operationKey);
                return await cmd.ExecuteScalarAsync(ct) is string json
                    ? DeserializeRecord<WorkflowVisitDocument>(json)
                    : null;
            },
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
            async (conn, tx, ct) =>
            {
                await using var cmd = new NpgsqlCommand(
                    "SELECT payload::text FROM bifrost_allocation.visit_record WHERE service_schema = $1 AND delivery_id = $2 LIMIT 1",
                    conn,
                    tx);
                cmd.Parameters.AddWithValue(this.DocumentStore.SchemaName);
                cmd.Parameters.AddWithValue(decisionId);
                return await cmd.ExecuteScalarAsync(ct) is string json
                    ? DeserializeRecord<WorkflowVisitDocument>(json)
                    : null;
            },
            cancellationToken);
    }

    internal async Task<bool> IsVisitAwaitingReviewAsync(Guid invocationId, CancellationToken cancellationToken = default)
    {
        var visit = await this.LoadAsync<WorkflowVisitDocument>(invocationId, cancellationToken);
        return visit?.Visit.Phase == DispatchPhase.AwaitingReview;
    }

    internal Task<IReadOnlyList<WorkflowRunDocument>> QueryRunsAsync(
        string? tenant = null,
        string? scope = null,
        bool activeOnly = false,
        VersionedKey? workflow = null,
        int? limit = null,
        CancellationToken cancellationToken = default) =>
        this.WithConnectionAsync<IReadOnlyList<WorkflowRunDocument>>(
            async (conn, tx, ct) =>
            {
                await using var cmd = new NpgsqlCommand(
                    """
                    SELECT payload::text
                    FROM bifrost_allocation.coordinator_record
                    WHERE service_schema = $1
                      AND record_kind = 'run'
                      AND ($2::text IS NULL OR tenant = $2)
                      AND ($3::text IS NULL OR scope = $3)
                      AND (NOT $4::boolean OR payload->>'TerminalOutcome' IS NULL)
                      AND ($5::text IS NULL OR (payload #>> '{Run,Workflow,Name}' = $5
                           AND payload #>> '{Run,Workflow,Version}' = $6))
                    ORDER BY (payload->>'TerminalOutcome' IS NOT NULL),
                             CASE WHEN payload->>'TerminalOutcome' IS NULL THEN updated_at
                                  ELSE (payload #>> '{Inputs,CapturedAt}')::timestamptz END DESC,
                             record_id
                    LIMIT $7
                    """,
                    conn,
                    tx);
                cmd.Parameters.AddWithValue(this.DocumentStore.SchemaName);
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)tenant ?? DBNull.Value });
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)scope ?? DBNull.Value });
                cmd.Parameters.AddWithValue(activeOnly);
                cmd.Parameters.AddWithValue(NpgsqlDbType.Text, (object?)workflow?.Name ?? DBNull.Value);
                cmd.Parameters.AddWithValue(NpgsqlDbType.Text, (object?)workflow?.Version.ToString(CultureInfo.InvariantCulture) ?? DBNull.Value);
                cmd.Parameters.AddWithValue(NpgsqlDbType.Integer, (object?)limit ?? DBNull.Value);

                var list = new List<WorkflowRunDocument>();
                await using var reader = await cmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    list.Add(DeserializeRecord<WorkflowRunDocument>(reader.GetString(0)));
                }

                return list;
            },
            cancellationToken);

    internal Task<IReadOnlyList<WorkflowApprovalDocument>> QueryApprovalsAsync(
        string? tenant,
        bool includeResolved,
        int limit,
        CancellationToken cancellationToken = default) =>
        this.WithConnectionAsync<IReadOnlyList<WorkflowApprovalDocument>>(
            async (conn, tx, ct) =>
            {
                await using var cmd = new NpgsqlCommand(
                    """
                    SELECT payload::text
                    FROM bifrost_allocation.coordinator_record
                    WHERE service_schema = $1
                      AND record_kind = 'approval'
                      AND ($2::text IS NULL OR tenant = $2)
                      AND ($3 OR payload->>'Outcome' IS NULL)
                    ORDER BY (payload->>'OpenedAt')::timestamptz DESC, record_id
                    LIMIT $4
                    """,
                    conn,
                    tx);
                cmd.Parameters.AddWithValue(this.DocumentStore.SchemaName);
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)tenant ?? DBNull.Value });
                cmd.Parameters.AddWithValue(includeResolved);
                cmd.Parameters.AddWithValue(limit);

                var list = new List<WorkflowApprovalDocument>();
                await using var reader = await cmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    list.Add(DeserializeRecord<WorkflowApprovalDocument>(reader.GetString(0)));
                }

                return list;
            },
            cancellationToken);

    internal Task<IReadOnlyList<WorkflowHistoryDocument>> QueryHistoryAsync(
        Guid runId,
        long fromSequenceInclusive = 0,
        int? limit = null,
        bool descending = false,
        CancellationToken cancellationToken = default) =>
        this.WithConnectionAsync<IReadOnlyList<WorkflowHistoryDocument>>(
            async (conn, tx, ct) =>
            {
                string order = descending ? "DESC" : "ASC";
                string limitClause = limit.HasValue ? " LIMIT $4" : string.Empty;
                await using var cmd = new NpgsqlCommand(
                    $"""
                    SELECT payload::text
                    FROM bifrost_allocation.coordinator_record
                    WHERE service_schema = $1
                      AND record_kind = 'history'
                      AND run_id = $2
                      AND sequence >= $3
                    ORDER BY sequence {order}{limitClause}
                    """,
                    conn,
                    tx);
                cmd.Parameters.AddWithValue(this.DocumentStore.SchemaName);
                cmd.Parameters.AddWithValue(runId);
                cmd.Parameters.AddWithValue(fromSequenceInclusive);
                if (limit is { } maxRows)
                {
                    cmd.Parameters.AddWithValue(maxRows);
                }

                var list = new List<WorkflowHistoryDocument>();
                await using var reader = await cmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    list.Add(DeserializeRecord<WorkflowHistoryDocument>(reader.GetString(0)));
                }

                return list;
            },
            cancellationToken);

    internal async Task<long> ReadMaxHistorySequenceAsync(Guid runId, CancellationToken cancellationToken = default)
    {
        long stagedMax = 0;
        foreach (var m in this.mutations)
        {
            if (!m.Deleted && m.Entity is WorkflowHistoryDocument staged && staged.RunId == runId && staged.Entry.Sequence > stagedMax)
            {
                stagedMax = staged.Entry.Sequence;
            }
        }

        long dbMax = await this.WithConnectionAsync(
            async (conn, tx, ct) =>
            {
                await using var cmd = new NpgsqlCommand(
                    """
                    SELECT COALESCE(MAX(sequence), 0)::bigint
                    FROM bifrost_allocation.coordinator_record
                    WHERE service_schema = $1 AND record_kind = 'history' AND run_id = $2
                    """,
                    conn,
                    tx);
                cmd.Parameters.AddWithValue(this.DocumentStore.SchemaName);
                cmd.Parameters.AddWithValue(runId);
                return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
            },
            cancellationToken);

        return Math.Max(stagedMax, dbMax);
    }

    private IReadOnlyList<T> OverlayStaged<T>(List<T> committed) where T : class
    {
        if (this.mutations.Count == 0)
        {
            return committed;
        }

        string kind = this.KindOf<T>();
        bool anyForKind = false;
        for (int i = 0; i < this.mutations.Count; i++)
        {
            if (string.Equals(this.mutations[i].Meta.Kind, kind, StringComparison.Ordinal))
            {
                anyForKind = true;
                break;
            }
        }

        if (!anyForKind)
        {
            return committed;
        }

        var byKey = new Dictionary<string, T>(committed.Count, StringComparer.Ordinal);
        var orderedKeys = new List<string>(committed.Count);
        for (int i = 0; i < committed.Count; i++)
        {
            string key = this.ExtractMetadata(committed[i]).Key;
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
            var m = this.mutations[i];
            if (!string.Equals(m.Meta.Kind, kind, StringComparison.Ordinal))
            {
                continue;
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

        var merged = new List<T>(byKey.Count);
        for (int i = 0; i < orderedKeys.Count; i++)
        {
            if (byKey.TryGetValue(orderedKeys[i], out var entity))
            {
                merged.Add(entity);
            }
        }

        return merged;
    }

    internal Task<IReadOnlyList<WorkflowChildWait>> QueryChildWaitsByParentAsync(Guid parentId, CancellationToken cancellationToken = default)
    {
        var stagedMatches = new Dictionary<Guid, WorkflowChildWait>();
        var deletedIds = new HashSet<string>(StringComparer.Ordinal);
        foreach (var m in this.mutations)
        {
            if (m.Meta.Kind != "child_wait")
            {
                continue;
            }

            if (m.Deleted)
            {
                deletedIds.Add(m.Meta.Key);
                if (Guid.TryParse(m.Meta.Key, out Guid delGuid))
                {
                    stagedMatches.Remove(delGuid);
                }
            }
            else if (m.Entity is WorkflowChildWait wait && wait.ParentId == parentId)
            {
                deletedIds.Remove(m.Meta.Key);
                stagedMatches[wait.Id] = wait;
            }
        }

        return this.WithConnectionAsync<IReadOnlyList<WorkflowChildWait>>(
            async (conn, tx, ct) =>
            {
                await using var cmd = new NpgsqlCommand(
                    """
                    SELECT record_id, payload::text
                    FROM bifrost_allocation.coordinator_record
                    WHERE service_schema = $1 AND record_kind = 'child_wait' AND parent_id = $2
                    ORDER BY record_id ASC
                    """,
                    conn,
                    tx);
                cmd.Parameters.AddWithValue(this.DocumentStore.SchemaName);
                cmd.Parameters.AddWithValue(parentId);
                await using var reader = await cmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    string recId = reader.GetString(0);
                    if (deletedIds.Contains(recId))
                    {
                        continue;
                    }

                    var item = DeserializeRecord<WorkflowChildWait>(reader.GetString(1));
                    if (!stagedMatches.ContainsKey(item.Id))
                    {
                        stagedMatches[item.Id] = item;
                    }
                }

                return [.. stagedMatches.Values];
            },
            cancellationToken);
    }

    internal Task<IReadOnlyList<WorkflowBufferedSignalDocument>> QueryBufferedSignalsAsync(
        string tenant,
        string scope,
        string? signalName = null,
        CancellationToken cancellationToken = default) =>
        this.WithConnectionAsync<IReadOnlyList<WorkflowBufferedSignalDocument>>(
            async (conn, tx, ct) =>
            {
                await using var cmd = new NpgsqlCommand(
                    """
                    SELECT payload::text
                    FROM bifrost_allocation.coordinator_record
                    WHERE service_schema = $1
                      AND record_kind = 'buffered_signal'
                      AND tenant = $2
                      AND scope = $3
                      AND ($4::text IS NULL OR signal_name = $4)
                    ORDER BY sequence ASC NULLS LAST, record_id ASC
                    """,
                    conn,
                    tx);
                cmd.Parameters.AddWithValue(this.DocumentStore.SchemaName);
                cmd.Parameters.AddWithValue(tenant);
                cmd.Parameters.AddWithValue(scope);
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)signalName ?? DBNull.Value });

                var list = new List<WorkflowBufferedSignalDocument>();
                await using var reader = await cmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    list.Add(DeserializeRecord<WorkflowBufferedSignalDocument>(reader.GetString(0)));
                }

                return list;
            },
            cancellationToken);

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
        if (typeof(T) == typeof(WorkflowEmissionReceipt))
        {
            Guid emissionId = guidId != Guid.Empty ? guidId : (Guid.TryParse(key, out Guid parsedId) ? parsedId : Guid.Empty);
            if (emissionId == Guid.Empty)
            {
                return null;
            }

            var emission = this.ambientTransaction is { } tx
                ? await SqlDeliveryAndEmissionStore.LoadEmissionAsync(tx.Connection!, tx, this.DocumentStore.SchemaName, emissionId, cancellationToken)
                : await SqlDeliveryAndEmissionStore.LoadEmissionAsync(this.DocumentStore, emissionId, cancellationToken);
            return emission as T;
        }

        string kind = this.KindOf<T>();
        if (this.indexByKey.TryGetValue((kind, key), out var staged))
        {
            return staged.Deleted ? null : staged.Entity as T;
        }

        if (this.DocumentStore.TestOverride is { } testOverride)
        {
            return testOverride.TryLoad<T>(key, guidId);
        }

        return await this.WithConnectionAsync(
            async (conn, tx, ct) =>
            {
                if (typeof(T) == typeof(WorkflowVisitDocument))
                {
                    await using var visitCmd = new NpgsqlCommand(
                        "SELECT payload::text FROM bifrost_allocation.visit_record WHERE service_schema = $1 AND invocation_id = $2",
                        conn,
                        tx);
                    visitCmd.Parameters.AddWithValue(this.DocumentStore.SchemaName);
                    visitCmd.Parameters.AddWithValue(guidId);
                    return await visitCmd.ExecuteScalarAsync(ct) is string vJson ? this.DeserializeRecord<T>(vJson) : null;
                }

                if (typeof(T) == typeof(WorkflowResultDocument))
                {
                    await using var resCmd = new NpgsqlCommand(
                        "SELECT payload::text FROM bifrost_allocation.work_result WHERE service_schema = $1 AND result_id = $2",
                        conn,
                        tx);
                    resCmd.Parameters.AddWithValue(this.DocumentStore.SchemaName);
                    resCmd.Parameters.AddWithValue(key);
                    return await resCmd.ExecuteScalarAsync(ct) is string rJson ? this.DeserializeRecord<T>(rJson) : null;
                }

                await using var coordCmd = new NpgsqlCommand(
                    "SELECT payload::text FROM bifrost_allocation.coordinator_record WHERE service_schema = $1 AND record_kind = $2 AND record_id = $3",
                    conn,
                    tx);
                coordCmd.Parameters.AddWithValue(this.DocumentStore.SchemaName);
                coordCmd.Parameters.AddWithValue(kind);
                coordCmd.Parameters.AddWithValue(key);
                return await coordCmd.ExecuteScalarAsync(ct) is string cJson ? this.DeserializeRecord<T>(cJson) : null;
            },
            cancellationToken);
    }

    private Task<List<T>> LoadCoordinatorOrResultBatchAsync<T>(string kind, List<string> keys, CancellationToken cancellationToken) where T : class =>
        this.WithConnectionAsync(
            async (conn, tx, ct) =>
            {
                string sql = typeof(T) == typeof(WorkflowResultDocument)
                    ? "SELECT payload::text FROM bifrost_allocation.work_result WHERE service_schema = $1 AND result_id = ANY($2::text[])"
                    : "SELECT payload::text FROM bifrost_allocation.coordinator_record WHERE service_schema = $1 AND record_kind = $2 AND record_id = ANY($3::text[])";
                await using var cmd = new NpgsqlCommand(sql, conn, tx);
                cmd.Parameters.AddWithValue(this.DocumentStore.SchemaName);
                if (typeof(T) == typeof(WorkflowResultDocument))
                {
                    cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = [.. keys] });
                }
                else
                {
                    cmd.Parameters.AddWithValue(kind);
                    cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = [.. keys] });
                }

                var list = new List<T>(keys.Count);
                await using var reader = await cmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    list.Add(this.DeserializeRecord<T>(reader.GetString(0)));
                }

                return list;
            },
            cancellationToken);

    private void StageWrite<T>(T entity, bool insertOnly) where T : class
    {
        ArgumentNullException.ThrowIfNull(entity);
        Type runtimeType = entity.GetType();
        var meta = this.ExtractMetadata(entity);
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
        var meta = new RecordMetadata(kind, key, guidId, null, null, null, null, null, null);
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
                await FlushVisitMutationAsync(conn, tx, schema, mutation, cancellationToken);
            }
            else if (mutation.ClrType == typeof(WorkflowResultDocument) || mutation.Meta.Kind == "result")
            {
                await FlushResultMutationAsync(conn, tx, schema, mutation, cancellationToken);
            }
            else
            {
                await this.FlushCoordinatorMutationAsync(conn, tx, schema, mutation, cancellationToken);
            }
        }
    }

    private static async Task FlushVisitMutationAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string schema,
        PendingMutation mutation,
        CancellationToken cancellationToken)
    {
        if (mutation.Deleted)
        {
            await using var del = new NpgsqlCommand(
                "DELETE FROM bifrost_allocation.visit_record WHERE service_schema = $1 AND invocation_id = $2",
                conn,
                tx);
            del.Parameters.AddWithValue(schema);
            del.Parameters.AddWithValue(mutation.Meta.GuidId);
            await del.ExecuteNonQueryAsync(cancellationToken);
            return;
        }

        var visit = (WorkflowVisitDocument)mutation.Entity!;
        string json = JsonSerializer.Serialize(visit, DurableDefaultJsonContext.Default.WorkflowVisitDocument);
        string sql = mutation.InsertOnly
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
        cmd.Parameters.AddWithValue(schema);
        cmd.Parameters.AddWithValue(visit.Id);
        cmd.Parameters.AddWithValue(visit.Visit.Intent.Run.Tenant);
        cmd.Parameters.AddWithValue(visit.Visit.Intent.Run.Scope);
        cmd.Parameters.AddWithValue(visit.Visit.Intent.Run.Generation);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = visit.Visit.WorkId is { } wid ? wid : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)visit.Visit.Intent.OperationKey ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = visit.RerunDecisionId is { } did ? did : DBNull.Value });
        cmd.Parameters.AddWithValue((int)visit.Visit.Phase);
        cmd.Parameters.AddWithValue(visit.Route.Pool);
        cmd.Parameters.AddWithValue(json);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async Task FlushResultMutationAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string schema,
        PendingMutation mutation,
        CancellationToken cancellationToken)
    {
        if (mutation.Deleted)
        {
            await using var del = new NpgsqlCommand(
                "DELETE FROM bifrost_allocation.work_result WHERE service_schema = $1 AND result_id = $2",
                conn,
                tx);
            del.Parameters.AddWithValue(schema);
            del.Parameters.AddWithValue(mutation.Meta.Key);
            await del.ExecuteNonQueryAsync(cancellationToken);
            return;
        }

        var res = (WorkflowResultDocument)mutation.Entity!;
        (Guid? workId, long revision) = ParseResultKey(res.Id);
        string json = JsonSerializer.Serialize(res, DurableDefaultJsonContext.Default.WorkflowResultDocument);
        string sql = mutation.InsertOnly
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
        cmd.Parameters.AddWithValue(schema);
        cmd.Parameters.AddWithValue(res.Id);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = workId is { } wid ? wid : DBNull.Value });
        cmd.Parameters.AddWithValue(revision);
        cmd.Parameters.AddWithValue(json);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    private async Task FlushCoordinatorMutationAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string schema,
        PendingMutation mutation,
        CancellationToken cancellationToken)
    {
        if (mutation.Deleted)
        {
            await using var del = new NpgsqlCommand(
                "DELETE FROM bifrost_allocation.coordinator_record WHERE service_schema = $1 AND record_kind = $2 AND record_id = $3",
                conn,
                tx);
            del.Parameters.AddWithValue(schema);
            del.Parameters.AddWithValue(mutation.Meta.Kind);
            del.Parameters.AddWithValue(mutation.Meta.Key);
            await del.ExecuteNonQueryAsync(cancellationToken);
            return;
        }

        string json = this.SerializeCoordinatorEntity(mutation.Entity!);
        string sql = mutation.InsertOnly
            ? """
              INSERT INTO bifrost_allocation.coordinator_record
                  (service_schema, record_kind, record_id, tenant, scope, run_id, sequence, parent_id, signal_name, payload, updated_at)
              VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::jsonb, clock_timestamp())
              """
            : """
              INSERT INTO bifrost_allocation.coordinator_record
                  (service_schema, record_kind, record_id, tenant, scope, run_id, sequence, parent_id, signal_name, payload, updated_at)
              VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::jsonb, clock_timestamp())
              ON CONFLICT (service_schema, record_kind, record_id) DO UPDATE
              SET tenant = EXCLUDED.tenant,
                  scope = EXCLUDED.scope,
                  run_id = EXCLUDED.run_id,
                  sequence = EXCLUDED.sequence,
                  parent_id = EXCLUDED.parent_id,
                  signal_name = EXCLUDED.signal_name,
                  payload = EXCLUDED.payload,
                  updated_at = clock_timestamp()
              """;
        await using var cmd = new NpgsqlCommand(sql, conn, tx);
        cmd.Parameters.AddWithValue(schema);
        cmd.Parameters.AddWithValue(mutation.Meta.Kind);
        cmd.Parameters.AddWithValue(mutation.Meta.Key);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)mutation.Meta.Tenant ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)mutation.Meta.Scope ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = mutation.Meta.RunId is { } rid ? rid : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = mutation.Meta.Sequence is { } seq ? seq : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = mutation.Meta.ParentId is { } pid ? pid : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)mutation.Meta.SignalName ?? DBNull.Value });
        cmd.Parameters.AddWithValue(json);
        await cmd.ExecuteNonQueryAsync(cancellationToken);

        if (mutation.Entity is WorkflowRunDocument startedRun &&
            startedRun.TerminalOutcome is null &&
            startedRun.Revision == 1 &&
            startedRun.CurrentInvocation is { } firstInvId)
        {
            bool firstVisitElided = WorkflowActivationStore.TryConsumeDirectStartVisitElided(this.DocumentStore, firstInvId) ||
                WorkflowActivationStore.IsResidentContinuationVisitElided(this.DocumentStore, firstInvId);
            WorkflowActivationStore.StageResidentContinuation(
                this.DocumentStore,
                firstInvId,
                new ResidentContinuationSnapshot(
                    startedRun,
                    System.Collections.Immutable.ImmutableArray<WorkflowVisitDocument>.Empty,
                    CurrentVisitElided: firstVisitElided));
        }
    }

    private async Task<TResult> WithConnectionAsync<TResult>(
        Func<NpgsqlConnection, NpgsqlTransaction?, CancellationToken, Task<TResult>> action,
        CancellationToken cancellationToken)
    {
        if (this.ambientTransaction is { } tx)
        {
            return await action(tx.Connection!, tx, cancellationToken);
        }

        await using var conn = await this.DocumentStore.DataSource.OpenConnectionAsync(cancellationToken);
        return await action(conn, null, cancellationToken);
    }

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

    private static string FormatGuidKey<T>(Guid id) =>
        id.ToString("N", CultureInfo.InvariantCulture);

    private static string NormalizeStringKey<T>(string id) =>
        typeof(T) != typeof(WorkflowActivationDocument) &&
        typeof(T) != typeof(WorkflowResultDocument) &&
        typeof(T) != typeof(WorkflowPartitionOwner) &&
        Guid.TryParse(id, out Guid g)
            ? g.ToString("N", CultureInfo.InvariantCulture)
            : id;

    private string KindOf<T>()
    {
        Type t = typeof(T);
        if (t == typeof(WorkflowVisitDocument)) return "visit";
        if (t == typeof(WorkflowResultDocument)) return "result";
        if (t == typeof(WorkflowRunDocument)) return "run";
        if (t == typeof(WorkflowActivationDocument)) return "activation";
        if (t == typeof(WorkflowRunSeedDocument)) return "run_seed";
        if (t == typeof(WorkflowHistoryDocument)) return "history";
        if (t == typeof(WorkflowForkDocument)) return "fork";
        if (t == typeof(WorkflowChildCallDocument)) return "child_call";
        if (t == typeof(WorkflowChildTerminalDocument)) return "child_terminal";
        if (t == typeof(WorkflowChildWait)) return "child_wait";
        if (t == typeof(WorkflowChildConsumption)) return "child_consumption";
        if (t == typeof(WorkflowChildSequence)) return "child_sequence";
        if (t == typeof(WorkflowApprovalDocument)) return "approval";
        if (t == typeof(WorkflowSleepDocument)) return "sleep";
        if (t == typeof(WorkflowSignalCursorDocument)) return "signal_cursor";
        if (t == typeof(WorkflowBufferedSignalDocument)) return "buffered_signal";
        if (t == typeof(WorkflowSignalMailboxDocument)) return "signal_mailbox";
        if (t == typeof(WorkflowCompensationDocument)) return "compensation";
        if (t == typeof(WorkflowCompensationDecisionDocument)) return "compensation_decision";
        if (t == typeof(WorkflowPartitionOwner)) return "partition_owner";
        if (this.DocumentStore.TryGetCustomCodec(t, out var custom)) return custom.Kind;
        throw new NotSupportedException($"Unsupported durable record type '{t.FullName}'.");
    }

    private RecordMetadata ExtractMetadata(object entity) => entity switch
    {
        WorkflowVisitDocument v => new("visit", v.Id.ToString("N"), v.Id, v.Visit.Intent.Run.Tenant, v.Visit.Intent.Run.Scope, null, null, null, null),
        WorkflowResultDocument r => new("result", r.Id, Guid.Empty, null, null, null, null, null, null),
        WorkflowRunDocument r => new("run", r.Id.ToString("N"), r.Id, r.Run.Tenant, r.Run.Scope, r.Id, r.Revision, r.ParentCallId, null),
        WorkflowActivationDocument a => new("activation", a.Id, Guid.Empty, null, null, null, null, null, null),
        WorkflowRunSeedDocument s => new("run_seed", s.Id.ToString("N"), s.Id, s.Run.Tenant, s.Run.Scope, s.Id, null, null, null),
        WorkflowHistoryDocument h => new("history", h.Id.ToString("N"), h.Id, null, null, h.RunId, h.Entry.Sequence, null, null),
        WorkflowForkDocument f => new("fork", f.Id.ToString("N"), f.Id, f.Run.Tenant, f.Run.Scope, null, null, null, null),
        WorkflowChildCallDocument c => new("child_call", c.Id.ToString("N"), c.Id, c.Parent.Tenant, c.Parent.Scope, null, null, null, null),
        WorkflowChildTerminalDocument ct => new("child_terminal", ct.Id.ToString("N"), ct.Id, ct.Child.Tenant, ct.Child.Scope, null, null, null, null),
        WorkflowChildWait cw => new("child_wait", cw.Id.ToString("N"), cw.Id, null, null, null, cw.Revision, cw.ParentId, null),
        WorkflowChildConsumption cc => new("child_consumption", cc.Id.ToString("N"), cc.Id, null, null, null, null, cc.WaitId, null),
        WorkflowChildSequence cs => new("child_sequence", cs.Id.ToString("N"), cs.Id, null, null, cs.Id, cs.Last, null, null),
        WorkflowApprovalDocument ap => new("approval", ap.Id.ToString("N"), ap.Id, ap.Run.Tenant, ap.Run.Scope, null, null, null, null),
        WorkflowSleepDocument sl => new("sleep", sl.Id.ToString("N"), sl.Id, sl.Run.Tenant, sl.Run.Scope, null, null, null, null),
        WorkflowSignalCursorDocument sc => new("signal_cursor", sc.Id.ToString("N"), sc.Id, sc.Run.Tenant, sc.Run.Scope, null, null, null, null),
        WorkflowBufferedSignalDocument bs => new("buffered_signal", bs.Id.ToString("N"), bs.Id, bs.Run.Tenant, bs.Run.Scope, null, bs.Sequence, null, bs.SignalName),
        WorkflowSignalMailboxDocument sm => new("signal_mailbox", sm.Id.ToString("N"), sm.Id, sm.Run.Tenant, sm.Run.Scope, null, sm.NextSequence, null, sm.SignalName),
        WorkflowCompensationDocument co => new("compensation", co.Id.ToString("N"), co.Id, co.Run.Tenant, co.Run.Scope, null, null, null, null),
        WorkflowCompensationDecisionDocument cd => new("compensation_decision", cd.Id.ToString("N"), cd.Id, null, null, null, null, cd.CompensationId, null),
        WorkflowPartitionOwner po => new("partition_owner", po.Id, Guid.Empty, null, null, null, null, null, null),
        _ when this.DocumentStore.TryGetCustomCodec(entity.GetType(), out var custom) =>
            new(custom.Kind, NormalizeCustomKey(custom.KeyOf(entity)), Guid.Empty, null, null, null, null, null, null),
        _ => throw new NotSupportedException($"Unsupported durable record type '{entity.GetType().FullName}'."),
    };

    private static string NormalizeCustomKey(string rawKey) =>
        Guid.TryParse(rawKey, out Guid g) ? g.ToString("N", CultureInfo.InvariantCulture) : rawKey;

    private string SerializeCoordinatorEntity(object entity) => entity switch
    {
        WorkflowRunDocument r => JsonSerializer.Serialize(r, DurableDefaultJsonContext.Default.WorkflowRunDocument),
        WorkflowActivationDocument a => JsonSerializer.Serialize(a, DurableDefaultJsonContext.Default.WorkflowActivationDocument),
        WorkflowRunSeedDocument s => JsonSerializer.Serialize(s, DurableDefaultJsonContext.Default.WorkflowRunSeedDocument),
        WorkflowHistoryDocument h => JsonSerializer.Serialize(h, DurableDefaultJsonContext.Default.WorkflowHistoryDocument),
        WorkflowForkDocument f => JsonSerializer.Serialize(f, DurableDefaultJsonContext.Default.WorkflowForkDocument),
        WorkflowChildCallDocument c => JsonSerializer.Serialize(c, DurableDefaultJsonContext.Default.WorkflowChildCallDocument),
        WorkflowChildTerminalDocument ct => JsonSerializer.Serialize(ct, DurableDefaultJsonContext.Default.WorkflowChildTerminalDocument),
        WorkflowChildWait cw => JsonSerializer.Serialize(cw, DurableDefaultJsonContext.Default.WorkflowChildWait),
        WorkflowChildConsumption cc => JsonSerializer.Serialize(cc, DurableDefaultJsonContext.Default.WorkflowChildConsumption),
        WorkflowChildSequence cs => JsonSerializer.Serialize(cs, DurableDefaultJsonContext.Default.WorkflowChildSequence),
        WorkflowApprovalDocument ap => JsonSerializer.Serialize(ap, DurableDefaultJsonContext.Default.WorkflowApprovalDocument),
        WorkflowSleepDocument sl => JsonSerializer.Serialize(sl, DurableDefaultJsonContext.Default.WorkflowSleepDocument),
        WorkflowSignalCursorDocument sc => JsonSerializer.Serialize(sc, DurableDefaultJsonContext.Default.WorkflowSignalCursorDocument),
        WorkflowBufferedSignalDocument bs => JsonSerializer.Serialize(bs, DurableDefaultJsonContext.Default.WorkflowBufferedSignalDocument),
        WorkflowSignalMailboxDocument sm => JsonSerializer.Serialize(sm, DurableDefaultJsonContext.Default.WorkflowSignalMailboxDocument),
        WorkflowCompensationDocument co => JsonSerializer.Serialize(co, DurableDefaultJsonContext.Default.WorkflowCompensationDocument),
        WorkflowCompensationDecisionDocument cd => JsonSerializer.Serialize(cd, DurableDefaultJsonContext.Default.WorkflowCompensationDecisionDocument),
        WorkflowPartitionOwner po => JsonSerializer.Serialize(po, DurableDefaultJsonContext.Default.WorkflowPartitionOwner),
        _ when this.DocumentStore.TryGetCustomCodec(entity.GetType(), out var custom) => custom.Serialize(entity),
        _ => throw new NotSupportedException($"Unsupported coordinator record type '{entity.GetType().FullName}'."),
    };

    private T DeserializeRecord<T>(string json) where T : class
    {
        if (this.DocumentStore.TryGetCustomCodec(typeof(T), out var custom))
        {
            return (T)custom.Deserialize(json);
        }

        return JsonSerializer.Deserialize(json, ResolveTypeInfo<T>())
            ?? throw new InvalidDataException($"Deserialized null record for '{typeof(T).Name}'.");
    }

    private static JsonTypeInfo<T> ResolveTypeInfo<T>()
    {
        Type t = typeof(T);
        object info = t == typeof(WorkflowVisitDocument) ? DurableDefaultJsonContext.Default.WorkflowVisitDocument
            : t == typeof(WorkflowResultDocument) ? DurableDefaultJsonContext.Default.WorkflowResultDocument
            : t == typeof(WorkflowRunDocument) ? DurableDefaultJsonContext.Default.WorkflowRunDocument
            : t == typeof(WorkflowActivationDocument) ? DurableDefaultJsonContext.Default.WorkflowActivationDocument
            : t == typeof(WorkflowRunSeedDocument) ? DurableDefaultJsonContext.Default.WorkflowRunSeedDocument
            : t == typeof(WorkflowHistoryDocument) ? DurableDefaultJsonContext.Default.WorkflowHistoryDocument
            : t == typeof(WorkflowForkDocument) ? DurableDefaultJsonContext.Default.WorkflowForkDocument
            : t == typeof(WorkflowChildCallDocument) ? DurableDefaultJsonContext.Default.WorkflowChildCallDocument
            : t == typeof(WorkflowChildTerminalDocument) ? DurableDefaultJsonContext.Default.WorkflowChildTerminalDocument
            : t == typeof(WorkflowChildWait) ? DurableDefaultJsonContext.Default.WorkflowChildWait
            : t == typeof(WorkflowChildConsumption) ? DurableDefaultJsonContext.Default.WorkflowChildConsumption
            : t == typeof(WorkflowChildSequence) ? DurableDefaultJsonContext.Default.WorkflowChildSequence
            : t == typeof(WorkflowApprovalDocument) ? DurableDefaultJsonContext.Default.WorkflowApprovalDocument
            : t == typeof(WorkflowSleepDocument) ? DurableDefaultJsonContext.Default.WorkflowSleepDocument
            : t == typeof(WorkflowSignalCursorDocument) ? DurableDefaultJsonContext.Default.WorkflowSignalCursorDocument
            : t == typeof(WorkflowBufferedSignalDocument) ? DurableDefaultJsonContext.Default.WorkflowBufferedSignalDocument
            : t == typeof(WorkflowSignalMailboxDocument) ? DurableDefaultJsonContext.Default.WorkflowSignalMailboxDocument
            : t == typeof(WorkflowCompensationDocument) ? DurableDefaultJsonContext.Default.WorkflowCompensationDocument
            : t == typeof(WorkflowCompensationDecisionDocument) ? DurableDefaultJsonContext.Default.WorkflowCompensationDecisionDocument
            : t == typeof(WorkflowPartitionOwner) ? DurableDefaultJsonContext.Default.WorkflowPartitionOwner
            : throw new NotSupportedException($"No JSON type info for '{t.FullName}'.");
        return (JsonTypeInfo<T>)info;
    }

    private readonly record struct RecordMetadata(
        string Kind,
        string Key,
        Guid GuidId,
        string? Tenant,
        string? Scope,
        Guid? RunId,
        long? Sequence,
        Guid? ParentId,
        string? SignalName);

    private readonly record struct PendingMutation(
        Type ClrType,
        RecordMetadata Meta,
        object? Entity,
        bool Deleted,
        bool InsertOnly);
}
