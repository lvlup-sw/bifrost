// =============================================================================
// <copyright file="PostgresTestTemplateDatabase.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Bifrost.Concurrency;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Tests.Shared;

/// <summary>
/// Caches pre-migrated PostgreSQL template databases per process so isolated private-database tests clone a migrated
/// template via <c>CREATE DATABASE ... TEMPLATE</c> instead of running all store migrations from scratch on every test.
/// Also provides a one-time shared-store migration gate for tests that share one database with distinct document schemas.
/// </summary>
internal static class PostgresTestTemplateDatabase
{
    private static readonly ConcurrentDictionary<(string Admin, string Key), TemplateEntry> Templates = new();
    private static readonly ConcurrentDictionary<(string Connection, string Key), SharedMigrationEntry> SharedMigrations = new();
    private static readonly ConcurrentDictionary<(string Connection, string PoolKey), ConcurrentBag<LeasedSchemaSlot>> SchemaPools = new();
    private static readonly ConcurrentBag<(string Admin, string DatabaseName)> CreatedTemplates = [];
    private static readonly ConcurrentBag<(string Connection, string Prefix, string[] Suffixes)> CreatedSchemaSlots = [];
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

        using var lease = await entry.Gate.AcquireAsync(cancellationToken);
        string templateName = entry.TemplateDatabaseName
            ?? await InitializeTemplateCoreAsync(entry, baseConnection, adminConnection, databasePrefix, initializeTemplateAsync, cancellationToken);

        string databaseName = $"{databasePrefix}_{Guid.NewGuid():N}";
        await using (var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(adminConnection, cancellationToken))
        {
            await using var clone = new NpgsqlCommand(
                AsyncResourceStack.CreateDatabaseSql(databaseName, templateName),
                adminScope.Connection);
            await clone.ExecuteNonQueryAsync(cancellationToken);
        }

        string connectionString = new NpgsqlConnectionStringBuilder(baseConnection) { Database = databaseName }.ConnectionString;
        return (databaseName, connectionString, adminConnection);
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
        var bag = SchemaPools.GetOrAdd((normalized, poolKey), static _ => []);
        if (bag.TryTake(out var existing))
        {
            return existing;
        }

        int number = Interlocked.Increment(ref schemaSlotSequence);
        string prefix = $"wp{ProcessRunTag}_{number}_";
        var created = new LeasedSchemaSlot(normalized, poolKey, prefix, suffixes);
        CreatedSchemaSlots.Add((connectionString, prefix, suffixes));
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
            var bag = SchemaPools.GetOrAdd((slot.NormalizedConnection, slot.PoolKey), static _ => []);
            bag.Add(slot);
            return;
        }

        await DropSlotSchemasQuietlyAsync(dataSource, slot.Prefix, slot.Suffixes, cancellationToken);
    }

    /// <summary>Drops all template databases and pooled schemas created during the test assembly run.</summary>
    /// <returns>A task that completes after best-effort cleanup of every created template database and pooled schema.</returns>
    [After(HookType.Assembly)]
    public static async Task DropAllTemplatesAsync()
    {
        while (CreatedSchemaSlots.TryTake(out var slot))
        {
            await DropSchemaSlotWithTimeoutAsync(slot);
        }

        while (CreatedTemplates.TryTake(out var item))
        {
            await DropTemplateWithTimeoutAsync(item);
        }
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
        var statements = new System.Text.StringBuilder();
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

    private static async Task<string> InitializeTemplateCoreAsync(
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
            await TerminateAndWaitForZeroConnectionsAsync(adminConnection, templateName, cancellationToken);
            entry.TemplateDatabaseName = templateName;
            CreatedTemplates.Add((adminConnection, templateName));
            return templateName;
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

    private sealed class TemplateEntry
    {
        public AsyncMutex Gate { get; } = new();

        public string? TemplateDatabaseName { get; set; }
    }

    private sealed class SharedMigrationEntry
    {
        private int completed;

        public AsyncMutex Gate { get; } = new();

        public bool IsCompleted => Volatile.Read(ref this.completed) != 0;

        public void MarkCompleted() => Volatile.Write(ref this.completed, 1);
    }
}
