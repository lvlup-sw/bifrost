// =============================================================================
// <copyright file="PostgresTestTemplateDatabase.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Bifrost.Concurrency;
using Bifrost.Conventions;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Tests.Shared;

/// <summary>
/// Caches pre-migrated PostgreSQL template databases per process so isolated private-database tests clone a migrated
/// template via <c>CREATE DATABASE ... TEMPLATE</c> instead of running all store migrations from scratch on every test.
/// Also provides a one-time shared-store migration gate for tests that share one database with distinct document schemas,
/// and pooled <c>TRUNCATE ... RESTART IDENTITY CASCADE</c> database leasing for isolated per-test databases.
/// </summary>
internal static class PostgresTestTemplateDatabase
{
    private static readonly ConcurrentDictionary<(string Admin, string Key), TemplateEntry> Templates = new();
    private static readonly ConcurrentDictionary<(string Admin, string Key), ConcurrentBag<PooledDatabase>> DatabasePools = new();
    private static readonly ConcurrentDictionary<(string Connection, string Key), SharedMigrationEntry> SharedMigrations = new();
    private static readonly ConcurrentDictionary<(string Connection, string PoolKey), SchemaPool> SchemaPools = new();
    private static readonly ConcurrentBag<(string Admin, string DatabaseName)> CreatedTemplates = [];
    private static readonly ConcurrentBag<(string Admin, string DatabaseName)> CreatedLeasedDatabases = [];
    private static readonly string ProcessRunTag = Guid.NewGuid().ToString("N")[..8];
    private static int schemaSlotSequence;

    /// <summary>
    /// Creates a brand-new isolated database cloned from a lazily initialized template database keyed by
    /// <paramref name="templateKey"/>.
    /// </summary>
    /// <param name="baseConnection">A connection string targeting the PostgreSQL server.</param>
    /// <param name="templateKey">A stable key identifying the exact schema and fixture set of the template.</param>
    /// <param name="databasePrefix">Short lowercase prefix for both the template and cloned database identifiers.</param>
    /// <param name="initializeTemplateAsync">Callback invoked once per process to migrate and seed the template database.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The created database name, its connection string, and the admin connection string for cleanup.</returns>
    public static async Task<(string DatabaseName, string ConnectionString, string AdminConnectionString)> CreateFromTemplateAsync(
        string baseConnection,
        string templateKey,
        string databasePrefix,
        Func<string, CancellationToken, Task> initializeTemplateAsync,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(baseConnection);
        ArgumentException.ThrowIfNullOrWhiteSpace(templateKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(databasePrefix);
        ArgumentNullException.ThrowIfNull(initializeTemplateAsync);

        string adminConnection = new NpgsqlConnectionStringBuilder(baseConnection) { Database = "postgres", Pooling = false }.ConnectionString;
        var entry = Templates.GetOrAdd((adminConnection, templateKey), static _ => new TemplateEntry());
        TemplateSnapshot snapshot = await EnsureTemplateAsync(entry, baseConnection, adminConnection, databasePrefix, initializeTemplateAsync, cancellationToken);
        (string databaseName, string connectionString) = await CloneTemplateDatabaseAsync(baseConnection, adminConnection, databasePrefix, snapshot.DatabaseName, cancellationToken);
        return (databaseName, connectionString, adminConnection);
    }

    /// <summary>
    /// Leases an exclusively owned pre-migrated database from the process pool for <paramref name="templateKey"/>,
    /// cloning from the template database on pool miss outside any global mutex. On disposal, tables are reset via
    /// <c>TRUNCATE ... RESTART IDENTITY CASCADE</c> and the clean database is returned to the pool.
    /// </summary>
    /// <param name="baseConnection">A connection string targeting the PostgreSQL server.</param>
    /// <param name="templateKey">A stable key identifying the exact schema and fixture set of the template.</param>
    /// <param name="databasePrefix">Short lowercase prefix for both the template and leased database identifiers.</param>
    /// <param name="initializeTemplateAsync">Callback invoked once per process to migrate and seed the template database.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>An exclusively leased database handle that resets and returns the database on disposal.</returns>
    public static async Task<LeasedTestDatabase> LeaseFromTemplateAsync(
        string baseConnection,
        string templateKey,
        string databasePrefix,
        Func<string, CancellationToken, Task> initializeTemplateAsync,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(baseConnection);
        ArgumentException.ThrowIfNullOrWhiteSpace(templateKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(databasePrefix);
        ArgumentNullException.ThrowIfNull(initializeTemplateAsync);

        string adminConnection = new NpgsqlConnectionStringBuilder(baseConnection) { Database = "postgres", Pooling = false }.ConnectionString;
        var entry = Templates.GetOrAdd((adminConnection, templateKey), static _ => new TemplateEntry());
        TemplateSnapshot snapshot = await EnsureTemplateAsync(entry, baseConnection, adminConnection, databasePrefix, initializeTemplateAsync, cancellationToken);

        var pool = DatabasePools.GetOrAdd((adminConnection, templateKey), static _ => []);
        if (pool.TryTake(out var pooled))
        {
            return new LeasedTestDatabase(adminConnection, templateKey, pooled.DatabaseName, pooled.ConnectionString, snapshot);
        }

        (string databaseName, string connectionString) = await CloneTemplateDatabaseAsync(baseConnection, adminConnection, databasePrefix, snapshot.DatabaseName, cancellationToken);
        CreatedLeasedDatabases.Add((adminConnection, databaseName));
        return new LeasedTestDatabase(adminConnection, templateKey, databaseName, connectionString, snapshot);
    }

    /// <summary>
    /// Ensures a shared-database store migration runs once per process for a given connection string and key,
    /// avoiding repeated exclusive PostgreSQL advisory locks and full catalog shape hashes across parallel tests.
    /// </summary>
    /// <param name="connectionString">The shared database connection string.</param>
    /// <param name="key">A stable key identifying the required store set.</param>
    /// <param name="migrateAsync">Callback that runs the full store migration on the first call.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>True when this call performed the initial migration; false when already migrated in this process.</returns>
    public static async Task<bool> EnsureSharedStoresMigratedAsync(
        string connectionString,
        string key,
        Func<CancellationToken, Task> migrateAsync,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        ArgumentNullException.ThrowIfNull(migrateAsync);

        string normalized = NormalizeConnectionString(connectionString);
        var entry = SharedMigrations.GetOrAdd((normalized, key), static _ => new SharedMigrationEntry());
        if (entry.IsCompleted)
        {
            return false;
        }

        using var lease = await entry.Gate.AcquireAsync(cancellationToken);
        if (entry.IsCompleted)
        {
            return false;
        }

        await migrateAsync(cancellationToken);
        entry.MarkCompleted();
        return true;
    }

    /// <summary>
    /// Marks one or more store keys as already migrated for <paramref name="connectionString"/>, typically right
    /// after cloning a pre-migrated template database.
    /// </summary>
    /// <param name="connectionString">The cloned database connection string.</param>
    /// <param name="keys">Store keys already present in the template database.</param>
    public static void MarkSharedStoresMigrated(string connectionString, params string[] keys)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        ArgumentNullException.ThrowIfNull(keys);

        string normalized = NormalizeConnectionString(connectionString);
        foreach (string key in keys)
        {
            var entry = SharedMigrations.GetOrAdd((normalized, key), static _ => new SharedMigrationEntry());
            entry.MarkCompleted();
        }
    }

    /// <summary>
    /// Leases an exclusive schema prefix for a test host from the process pool for <paramref name="connectionString"/>
    /// and <paramref name="poolKey"/>. Callers migrate the schemas once when <see cref="LeasedSchemaSlot.IsMigrated"/>
    /// is false, then release the slot via <see cref="ReleaseSchemaSlotAsync"/> after stopping the host.
    /// </summary>
    /// <param name="connectionString">Target database connection string.</param>
    /// <param name="poolKey">Key distinguishing distinct table/queue layouts.</param>
    /// <param name="suffixes">Schema suffixes owned by the slot (for example, <c>msg</c> and <c>queue</c>).</param>
    /// <returns>An exclusively leased schema slot.</returns>
    public static LeasedSchemaSlot AcquireSchemaSlot(string connectionString, string poolKey, string[] suffixes)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        ArgumentException.ThrowIfNullOrWhiteSpace(poolKey);
        ArgumentNullException.ThrowIfNull(suffixes);

        string normalized = NormalizeConnectionString(connectionString);
        var pool = SchemaPools.GetOrAdd((normalized, poolKey), static _ => new SchemaPool());
        if (pool.Available.TryTake(out var existing))
        {
            return existing;
        }

        int number = Interlocked.Increment(ref schemaSlotSequence);
        string prefix = $"wp{ProcessRunTag}_{number}_";
        var created = new LeasedSchemaSlot(normalized, poolKey, prefix, suffixes);
        pool.Created.Add((connectionString, prefix, suffixes));
        return created;
    }

    /// <summary>
    /// Empties all tables in a leased schema slot after its host has stopped and returns the slot to the pool.
    /// If the slot was never migrated or cleanup fails, the schemas are dropped instead of returning a dirty slot.
    /// </summary>
    /// <param name="slot">The leased slot to release.</param>
    /// <param name="dataSource">Pooled data source connected to the slot's database.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A task representing the asynchronous release operation.</returns>
    public static async Task ReleaseSchemaSlotAsync(
        LeasedSchemaSlot slot,
        NpgsqlDataSource dataSource,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(slot);
        ArgumentNullException.ThrowIfNull(dataSource);

        if (!slot.IsMigrated)
        {
            await DropSlotSchemasQuietlyAsync(dataSource, slot.Prefix, slot.Suffixes, cancellationToken);
            return;
        }

        if (await TryClearSlotTablesAsync(dataSource, slot.Prefix, slot.Suffixes, cancellationToken))
        {
            SchemaPools[(slot.NormalizedConnection, slot.PoolKey)].Available.Add(slot);
            return;
        }

        await DropSlotSchemasQuietlyAsync(dataSource, slot.Prefix, slot.Suffixes, cancellationToken);
    }

    /// <summary>
    /// Called only after a successful database drop. A drop removes the schemas, so retiring
    /// their pool also retires the cleanup work. An unrelated fixture keeps its own slots.
    /// </summary>
    /// <param name="connectionString">Connection to the dropped database.</param>
    internal static void RetireDroppedDatabase(string connectionString)
    {
        string dropped = NormalizeConnectionString(connectionString);
        foreach (var key in SchemaPools.Keys)
        {
            if (key.Connection == dropped)
            {
                SchemaPools.TryRemove(key, out _);
            }
        }

        foreach (var key in SharedMigrations.Keys)
        {
            if (key.Connection == dropped)
            {
                SharedMigrations.TryRemove(key, out _);
            }
        }
    }

    internal static bool HasSchemaPool(string connectionString, string poolKey) =>
        SchemaPools.ContainsKey((NormalizeConnectionString(connectionString), poolKey));

    /// <summary>Drops all template databases, leased pooled databases, and pooled schemas created during the test assembly run.</summary>
    /// <returns>A task that completes after best-effort cleanup of every created database and pooled schema.</returns>
    [After(HookType.Assembly)]
    public static async Task DropAllTemplatesAsync()
    {
        foreach (var pool in SchemaPools.Values)
        {
            while (pool.Created.TryTake(out var slot))
            {
                await DropSchemaSlotWithTimeoutAsync(slot);
            }
        }

        while (CreatedLeasedDatabases.TryTake(out var leased))
        {
            await DropTemplateWithTimeoutAsync(leased);
        }

        while (CreatedTemplates.TryTake(out var item))
        {
            await DropTemplateWithTimeoutAsync(item);
        }
    }

    private static async Task<TemplateSnapshot> EnsureTemplateAsync(
        TemplateEntry entry,
        string baseConnection,
        string adminConnection,
        string databasePrefix,
        Func<string, CancellationToken, Task> initializeTemplateAsync,
        CancellationToken cancellationToken)
    {
        if (entry.Snapshot is { } existing)
        {
            return existing;
        }

        using var lease = await entry.Gate.AcquireAsync(cancellationToken);
        return entry.Snapshot
            ?? await InitializeTemplateCoreAsync(entry, baseConnection, adminConnection, databasePrefix, initializeTemplateAsync, cancellationToken);
    }

    private static async Task<(string DatabaseName, string ConnectionString)> CloneTemplateDatabaseAsync(
        string baseConnection,
        string adminConnection,
        string databasePrefix,
        string templateName,
        CancellationToken cancellationToken)
    {
        string databaseName = $"{databasePrefix}_{Guid.NewGuid():N}";
        await using (var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(adminConnection, cancellationToken))
        {
            await using var clone = new NpgsqlCommand(
                AsyncResourceStack.CreateDatabaseSql(databaseName, templateName),
                adminScope.Connection);
            await clone.ExecuteNonQueryAsync(cancellationToken);
        }

        string connectionString = new NpgsqlConnectionStringBuilder(baseConnection) { Database = databaseName }.ConnectionString;
        return (databaseName, connectionString);
    }

    private static async Task ReleaseLeasedDatabaseAsync(
        string adminConnection,
        string templateKey,
        string databaseName,
        string connectionString,
        TemplateSnapshot snapshot)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        if (await TryResetDatabaseAsync(connectionString, databaseName, snapshot, cts.Token))
        {
            var pool = DatabasePools.GetOrAdd((adminConnection, templateKey), static _ => []);
            pool.Add(new PooledDatabase(databaseName, connectionString));
            return;
        }

        await DropQuietlyAsync(adminConnection, databaseName);
    }

    private static async Task<bool> TryResetDatabaseAsync(
        string connectionString,
        string databaseName,
        TemplateSnapshot snapshot,
        CancellationToken cancellationToken)
    {
        try
        {
            await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString, cancellationToken);
            bool reset = await VerifyAndTruncateDatabaseAsync(connScope.Connection, snapshot, cancellationToken);
            NpgsqlConnection.ClearPool(connScope.Connection);
            return reset;
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            ReportCleanupFailure("reset leased database", databaseName, error);
            return false;
        }
        catch (OperationCanceledException error)
        {
            ReportCleanupFailure("reset leased database (timed out)", databaseName, error);
            return false;
        }
    }

    private static async Task<bool> VerifyAndTruncateDatabaseAsync(
        NpgsqlConnection connection,
        TemplateSnapshot snapshot,
        CancellationToken cancellationToken)
    {
        (string schemas, string catalog) = await ReadCatalogSignaturesAsync(connection, cancellationToken);
        if (!string.Equals(schemas, snapshot.SchemaSignature, StringComparison.Ordinal)
            || !string.Equals(catalog, snapshot.CatalogSignature, StringComparison.Ordinal))
        {
            return false;
        }

        if (!await SeededTablesMatchAsync(connection, snapshot.SeededTables, cancellationToken))
        {
            return false;
        }

        if (snapshot.TruncateSql.Length > 0)
        {
            string truncateSql = snapshot.TruncateSql;
            await using var truncate = new NpgsqlCommand(truncateSql, connection);
            truncate.CommandTimeout = 4;
            await truncate.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var resetStats = new NpgsqlCommand("SELECT pg_stat_reset(), pg_stat_clear_snapshot()", connection);
        resetStats.CommandTimeout = 4;
        await resetStats.ExecuteNonQueryAsync(cancellationToken);
        return true;
    }

    private static async Task<bool> SeededTablesMatchAsync(
        NpgsqlConnection connection,
        (QualifiedPgObject Table, string Checksum)[] seededTables,
        CancellationToken cancellationToken)
    {
        foreach ((QualifiedPgObject table, string expected) in seededTables)
        {
            string actual = await ReadTableContentHashAsync(connection, table, cancellationToken);
            if (!string.Equals(actual, expected, StringComparison.Ordinal))
            {
                return false;
            }
        }

        return true;
    }

    private static async Task<(string Schemas, string Catalog)> ReadCatalogSignaturesAsync(
        NpgsqlConnection connection,
        CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT
                coalesce((SELECT string_agg(nspname, '|' ORDER BY nspname)
                          FROM pg_namespace
                          WHERE nspname NOT LIKE 'pg_%' AND nspname <> 'information_schema'), ''),
                coalesce((SELECT md5(string_agg(sig, E'\n' ORDER BY sig))
                          FROM (
                              SELECT 'R:' || n.nspname || '.' || c.relname || ':' || c.relkind::text AS sig
                              FROM pg_class c
                              JOIN pg_namespace n ON n.oid = c.relnamespace
                              WHERE n.nspname NOT LIKE 'pg_%' AND n.nspname <> 'information_schema'
                              UNION ALL
                              SELECT 'A:' || n.nspname || '.' || c.relname || '.' || a.attname || ':' || a.atttypid::text || ':' || a.attnotnull::text
                              FROM pg_attribute a
                              JOIN pg_class c ON c.oid = a.attrelid
                              JOIN pg_namespace n ON n.oid = c.relnamespace
                              WHERE a.attnum > 0 AND NOT a.attisdropped
                                AND n.nspname NOT LIKE 'pg_%' AND n.nspname <> 'information_schema'
                              UNION ALL
                              SELECT 'P:' || n.nspname || '.' || p.proname || ':' || md5(coalesce(p.prosrc, '') || ':' || coalesce(pg_get_function_identity_arguments(p.oid), ''))
                              FROM pg_proc p
                              JOIN pg_namespace n ON n.oid = p.pronamespace
                              WHERE n.nspname NOT LIKE 'pg_%' AND n.nspname <> 'information_schema'
                              UNION ALL
                              SELECT 'G:' || n.nspname || '.' || c.relname || '.' || t.tgname
                              FROM pg_trigger t
                              JOIN pg_class c ON c.oid = t.tgrelid
                              JOIN pg_namespace n ON n.oid = c.relnamespace
                              WHERE NOT t.tgisinternal
                                AND n.nspname NOT LIKE 'pg_%' AND n.nspname <> 'information_schema'
                          ) s), '')
            """;
        await using var cmd = new NpgsqlCommand(sql, connection);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return (string.Empty, string.Empty);
        }

        return (reader.GetString(0), reader.GetString(1));
    }

    private static async Task<TemplateSnapshot> CaptureTemplateSnapshotAsync(
        string templateName,
        string templateConnection,
        CancellationToken cancellationToken)
    {
        string nonPooled = new NpgsqlConnectionStringBuilder(templateConnection) { Pooling = false }.ConnectionString;
        await using var scope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(nonPooled, cancellationToken);
        (string schemas, string catalog) = await ReadCatalogSignaturesAsync(scope.Connection, cancellationToken);
        var candidateTables = await ReadResettableCandidateTablesAsync(scope.Connection, cancellationToken);
        (string truncateSql, var seededTables) = await PartitionResettableTablesAsync(scope.Connection, candidateTables, cancellationToken);
        return new TemplateSnapshot(templateName, schemas, catalog, truncateSql, seededTables);
    }

    private static async Task<List<(string Schema, string Table)>> ReadResettableCandidateTablesAsync(
        NpgsqlConnection connection,
        CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT schemaname, tablename
            FROM pg_tables
            WHERE schemaname NOT LIKE 'pg_%'
              AND schemaname <> 'information_schema'
              AND schemaname NOT LIKE '%\_history' ESCAPE '\'
              AND tablename NOT IN ('history', 'migration', '__EFMigrationsHistory')
            ORDER BY schemaname, tablename
            """;
        var tables = new List<(string Schema, string Table)>();
        await using var cmd = new NpgsqlCommand(sql, connection);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            tables.Add((reader.GetString(0), reader.GetString(1)));
        }

        return tables;
    }

    private static async Task<(string TruncateSql, (QualifiedPgObject Table, string Checksum)[] SeededTables)> PartitionResettableTablesAsync(
        NpgsqlConnection connection,
        List<(string Schema, string Table)> candidates,
        CancellationToken cancellationToken)
    {
        var qualified = new List<string>(candidates.Count);
        var seeded = new List<(QualifiedPgObject Table, string Checksum)>();
        foreach ((string schema, string table) in candidates)
        {
            var target = PgIdentifier.Qualify(schema, table);
            string contentHash = await ReadTableContentHashAsync(connection, target, cancellationToken);
            if (contentHash.Length == 0)
            {
                qualified.Add(target.ToString());
                continue;
            }

            seeded.Add((target, contentHash));
        }

        string truncateSql = qualified.Count == 0
            ? string.Empty
            : "TRUNCATE TABLE " + string.Join(", ", qualified) + " RESTART IDENTITY CASCADE";
        return (truncateSql, seeded.ToArray());
    }

    private static async Task<string> ReadTableContentHashAsync(
        NpgsqlConnection connection,
        QualifiedPgObject table,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            $"SELECT coalesce(md5(string_agg(t::text, E'\\n' ORDER BY t::text)), '') FROM {table} AS t",
            connection);
        return await cmd.ExecuteScalarAsync(cancellationToken) as string ?? string.Empty;
    }

    private static async Task DropSchemaSlotWithTimeoutAsync((string Connection, string Prefix, string[] Suffixes) slot)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        try
        {
            await DropSlotSchemasByConnectionQuietlyAsync(slot.Connection, slot.Prefix, slot.Suffixes, cts.Token);
        }
        catch (OperationCanceledException error)
        {
            ReportCleanupFailure("drop schema slot (timed out)", slot.Prefix, error);
        }
    }

    private static async Task DropTemplateWithTimeoutAsync((string Admin, string DatabaseName) item)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        try
        {
            await DropQuietlyAsync(item.Admin, item.DatabaseName, cts.Token);
        }
        catch (OperationCanceledException error)
        {
            ReportCleanupFailure("drop template database (timed out)", item.DatabaseName, error);
        }
    }

    private static void ReportCleanupFailure(string operation, string target, Exception error) =>
        Console.Error.WriteLine($"[PostgresTestTemplateDatabase] Failed to {operation} '{target}': {error.GetType().Name}: {error.Message}");

    private static string NormalizeConnectionString(string connectionString)
    {
        var builder = new NpgsqlConnectionStringBuilder(connectionString);
        return $"{builder.Host}|{builder.Port}|{builder.Database}|{builder.Username}";
    }

    private static async Task<bool> TryClearSlotTablesAsync(
        NpgsqlDataSource dataSource,
        string prefix,
        string[] suffixes,
        CancellationToken cancellationToken)
    {
        try
        {
            await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
            string deleteSql = await BuildClearTablesSqlAsync(connScope.Connection, BuildSchemaNames(prefix, suffixes), cancellationToken);
            if (deleteSql.Length == 0)
            {
                return true;
            }

            await using var clear = new NpgsqlCommand(deleteSql, connScope.Connection);
            await clear.ExecuteNonQueryAsync(cancellationToken);
            return true;
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            ReportCleanupFailure("clear schema slot tables", prefix, error);
            return false;
        }
    }

    private static async Task<string> BuildClearTablesSqlAsync(
        NpgsqlConnection connection,
        string[] schemas,
        CancellationToken cancellationToken)
    {
        await using var query = new NpgsqlCommand(
            "SELECT schemaname, tablename FROM pg_tables WHERE schemaname = ANY($1) ORDER BY schemaname, tablename",
            connection);
        PgParamBuilder.For(query.Parameters).Array(NpgsqlTypes.NpgsqlDbType.Text, PooledUnnestColumn<string>.WrapBorrowed(schemas));
        var statements = new StringBuilder();
        await using var reader = await query.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            string schema = reader.GetString(0);
            string table = reader.GetString(1);
            statements.Append("DELETE FROM ")
                .Append(PgIdentifier.Quote(schema))
                .Append('.')
                .Append(PgIdentifier.Quote(table))
                .Append("; ");
        }

        return statements.ToString();
    }

    private static async Task DropSlotSchemasQuietlyAsync(
        NpgsqlDataSource dataSource,
        string prefix,
        string[] suffixes,
        CancellationToken cancellationToken)
    {
        try
        {
            await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
            await using var drop = new NpgsqlCommand(BuildDropSchemasSql(prefix, suffixes), connScope.Connection);
            await drop.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            ReportCleanupFailure("drop schema slot", prefix, error);
        }
    }

    private static async Task DropSlotSchemasByConnectionQuietlyAsync(
        string connectionString,
        string prefix,
        string[] suffixes,
        CancellationToken cancellationToken)
    {
        try
        {
            await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString, cancellationToken);
            await using var drop = new NpgsqlCommand(BuildDropSchemasSql(prefix, suffixes), connScope.Connection);
            await drop.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            ReportCleanupFailure("drop schema slot", prefix, error);
        }
    }

    private static string[] BuildSchemaNames(string prefix, string[] suffixes)
    {
        string[] names = new string[suffixes.Length];
        for (int i = 0; i < suffixes.Length; i++)
        {
            names[i] = prefix + suffixes[i];
        }

        return names;
    }

    private static string BuildDropSchemasSql(string prefix, string[] suffixes)
    {
        string[] quoted = new string[suffixes.Length];
        for (int i = 0; i < suffixes.Length; i++)
        {
            quoted[i] = PgIdentifier.Quote(prefix + suffixes[i]).ToString();
        }

        return "DROP SCHEMA IF EXISTS " + string.Join(", ", quoted) + " CASCADE";
    }

    private static async Task<TemplateSnapshot> InitializeTemplateCoreAsync(
        TemplateEntry entry,
        string baseConnection,
        string adminConnection,
        string databasePrefix,
        Func<string, CancellationToken, Task> initializeTemplateAsync,
        CancellationToken cancellationToken)
    {
        string suffix = Guid.NewGuid().ToString("N")[..16];
        string templateName = $"{databasePrefix}_tpl_{suffix}";
        await using (var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(adminConnection, cancellationToken))
        {
            await using var create = new NpgsqlCommand(AsyncResourceStack.CreateDatabaseSql(templateName), adminScope.Connection);
            await create.ExecuteNonQueryAsync(cancellationToken);
        }

        string templateConnection = new NpgsqlConnectionStringBuilder(baseConnection) { Database = templateName }.ConnectionString;
        try
        {
            await initializeTemplateAsync(templateConnection, cancellationToken);
            TemplateSnapshot snapshot = await CaptureTemplateSnapshotAsync(templateName, templateConnection, cancellationToken);
            await TerminateAndWaitForZeroConnectionsAsync(adminConnection, templateName, cancellationToken);
            entry.SetSnapshot(snapshot);
            CreatedTemplates.Add((adminConnection, templateName));
            return snapshot;
        }
        catch
        {
            await DropQuietlyAsync(adminConnection, templateName);
            throw;
        }
    }

    private static async Task TerminateAndWaitForZeroConnectionsAsync(
        string adminConnection,
        string databaseName,
        CancellationToken cancellationToken)
    {
        await using var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(adminConnection, cancellationToken);
        await using (var terminate = new NpgsqlCommand(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
            adminScope.Connection))
        {
            PgParamBuilder.For(terminate.Parameters).Text(databaseName);
            _ = await terminate.ExecuteNonQueryAsync(cancellationToken);
        }

        await DeterministicLatch.PollUntilAsync(
            async token =>
            {
                await using var check = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
                    adminScope.Connection);
                PgParamBuilder.For(check.Parameters).Text(databaseName);
                return await check.ExecuteScalarAsync(token) is long count && count == 0;
            },
            TimeSpan.FromSeconds(10),
            cancellationToken);
    }

    private static async Task DropQuietlyAsync(string adminConnection, string databaseName, CancellationToken cancellationToken = default)
    {
        try
        {
            await using var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(adminConnection, cancellationToken);
            await using var drop = new NpgsqlCommand(
                $"DROP DATABASE IF EXISTS {PgIdentifier.Quote(databaseName)} WITH (FORCE)",
                adminScope.Connection);
            await drop.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            ReportCleanupFailure("drop template database", databaseName, error);
        }
    }

    /// <summary>An exclusively leased pre-migrated database that resets via <c>TRUNCATE</c> and returns to the pool on disposal.</summary>
    [ResourcePrimitive]
    internal sealed class LeasedTestDatabase : IAsyncDisposable
    {
        private readonly string templateKey;
        private readonly TemplateSnapshot snapshot;
        private int disposed;

        internal LeasedTestDatabase(
            string adminConnectionString,
            string templateKey,
            string databaseName,
            string connectionString,
            TemplateSnapshot snapshot)
        {
            this.AdminConnectionString = adminConnectionString;
            this.templateKey = templateKey;
            this.DatabaseName = databaseName;
            this.ConnectionString = connectionString;
            this.snapshot = snapshot;
        }

        public string DatabaseName { get; }

        public string ConnectionString { get; }

        public string AdminConnectionString { get; }

        public ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref this.disposed, 1) != 0)
            {
                return ValueTask.CompletedTask;
            }

            return new ValueTask(ReleaseLeasedDatabaseAsync(
                this.AdminConnectionString,
                this.templateKey,
                this.DatabaseName,
                this.ConnectionString,
                this.snapshot));
        }
    }

    /// <summary>An exclusively leased schema prefix that can be reset and reused across sequential tests.</summary>
    internal sealed class LeasedSchemaSlot
    {
        private int migrated;

        internal LeasedSchemaSlot(string normalizedConnection, string poolKey, string prefix, string[] suffixes)
        {
            this.NormalizedConnection = normalizedConnection;
            this.PoolKey = poolKey;
            this.Prefix = prefix;
            this.Suffixes = suffixes;
        }

        public string NormalizedConnection { get; }

        public string PoolKey { get; }

        public string Prefix { get; }

        public string[] Suffixes { get; }

        public bool IsMigrated => Volatile.Read(ref this.migrated) != 0;

        public void MarkMigrated() => Volatile.Write(ref this.migrated, 1);
    }

    internal sealed record TemplateSnapshot(
        string DatabaseName,
        string SchemaSignature,
        string CatalogSignature,
        string TruncateSql,
        (QualifiedPgObject Table, string Checksum)[] SeededTables);

    private sealed record PooledDatabase(string DatabaseName, string ConnectionString);

    private sealed class SchemaPool
    {
        internal ConcurrentBag<LeasedSchemaSlot> Available { get; } = [];

        internal ConcurrentBag<(string Connection, string Prefix, string[] Suffixes)> Created { get; } = [];
    }

    private sealed class TemplateEntry
    {
        private TemplateSnapshot? snapshot;

        public AsyncMutex Gate { get; } = new();

        public TemplateSnapshot? Snapshot => Volatile.Read(ref this.snapshot);

        public void SetSnapshot(TemplateSnapshot value) => Volatile.Write(ref this.snapshot, value);
    }

    private sealed class SharedMigrationEntry
    {
        private int completed;

        public AsyncMutex Gate { get; } = new();

        public bool IsCompleted => Volatile.Read(ref this.completed) != 0;

        public void MarkCompleted() => Volatile.Write(ref this.completed, 1);
    }
}
