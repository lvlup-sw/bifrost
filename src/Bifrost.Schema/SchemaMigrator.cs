using System.Collections.Concurrent;
using System.Globalization;

using Bifrost.Schema.Postgres;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.EntityFrameworkCore.Storage;

using Npgsql;

namespace Bifrost.Schema;

/// <summary>Describes the recognized legacy state and the migration operations needed for the target.</summary>
/// <remarks>State is <c>rename</c> when a v4.0.0 store still uses its earlier schema name; <see cref="RenameFrom"/> names it.</remarks>
public sealed record SchemaPlan(string Store, string State, string Target, IReadOnlyList<string> Adopt, IReadOnlyList<string> Apply)
{
    /// <summary>The v4.0.0 schema that apply renames to the current name before adopting or applying migrations.</summary>
    public string? RenameFrom { get; init; }
}

/// <summary>Inspects and migrates an explicitly selected PostgreSQL store in the supplied transaction.</summary>
public static partial class SchemaMigrator
{
    private static readonly string ShapeQuery = LegacySchemaRename.NormalizeShapeQuery(ReadShapeQuery(), toLegacy: false);
    private static readonly string LegacyShapeQuery = LegacySchemaRename.NormalizeShapeQuery(ReadShapeQuery(), toLegacy: true);
    private static readonly ConcurrentDictionary<string, CompiledStoreCatalog> CompiledCatalogs = new(StringComparer.Ordinal);
    private static readonly ConcurrentDictionary<(string Store, int End), bool> VerifiedEmptyChains = new();

    /// <summary>Returns a read-only plan for a versioned store under its legacy lock.</summary>
    public static Task<SchemaPlan> PlanAsync(string store, NpgsqlTransaction transaction, CancellationToken cancellationToken = default) =>
        ExecuteAsync(StoreDefinition.Get(store), transaction, null, cancellationToken);

    /// <summary>Inspects the workflow catalog in the same stable snapshot as the run census.</summary>
    internal static Task<SchemaPlan> InspectWorkflowSnapshotAsync(NpgsqlTransaction transaction, CancellationToken cancellationToken) =>
        ExecuteAsync(StoreDefinition.Get("workflow"), transaction, null, cancellationToken, snapshot: true);

    /// <summary>Applies the exact target migration or fails without committing the caller's transaction.</summary>
    public static Task<SchemaPlan> ApplyAsync(string store, string target, NpgsqlTransaction transaction, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(target);
        return ExecuteAsync(StoreDefinition.Get(store), transaction, target, cancellationToken);
    }

    /// <summary>
    /// Applies the exact target migration as <see cref="ApplyAsync"/> does, for the operator who upgrades a store. It refuses
    /// to change a store that already has data in an older shape while another session is connected to its database.
    /// </summary>
    /// <remarks>
    /// An older host that still runs can write with the old functions while the schema changes under it, and a new
    /// host can then meet rows that no released version wrote. Stop every Bifrost host first. The check counts the other
    /// client sessions of the database that belong to a Bifrost host, after the store lock, in the transaction of the
    /// migration. A session belongs to a host when its <c>application_name</c> contains <c>bifrost</c>, or when its
    /// last statement names a <c>bifrost_</c> schema, function or wake channel (a released host has no other mark: its
    /// pooled sessions last ran Bifrost SQL, and its listener last ran <c>LISTEN bifrost_pool_wake</c>). An operator
    /// session or a monitoring session that has not touched the store does not block the upgrade. If the operator cannot
    /// inspect another connection, close it before applying. This check cannot detect an unmarked client with an unrelated
    /// last statement or prevent reconnects. The operator must fence admissions and execution separately. A store that is
    /// empty, current, or that only records its history, is not checked.
    /// </remarks>
    /// <param name="store">The store to upgrade.</param>
    /// <param name="target">The migration identity to reach.</param>
    /// <param name="transaction">The read-committed transaction of the migration.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The plan that was applied.</returns>
    /// <exception cref="InvalidOperationException">Another session is connected, or the store cannot reach the target.</exception>
    public static Task<SchemaPlan> UpgradeAsync(string store, string target, NpgsqlTransaction transaction, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(target);
        return ExecuteAsync(StoreDefinition.Get(store), transaction, target, cancellationToken, alone: true);
    }

    /// <summary>Gets the migration identity shipped for this store.</summary>
    public static string CurrentTarget(string store) => StoreDefinition.Get(store).History[^1].Id;

    /// <summary>For a fenced cutover, require the operator to be the only database client before any change.</summary>
    internal static Task<SchemaPlan> UpgradeExclusiveAsync(string store, string target, NpgsqlTransaction transaction, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(target);
        return ExecuteAsync(StoreDefinition.Get(store), transaction, target, cancellationToken, exclusive: true);
    }

    // READ COMMITTED takes a fresh snapshot once any competing operator has committed.
    // The previous Quartz enrollment transaction had its own lock on this schema.
    // A v4.0.0 operator holds the legacy lock, so a renaming migration takes both.
    // The legacy lock comes before the Quartz lock, in the v4.0.0 order, so overlapping applies cannot deadlock.
    private static async Task<SchemaPlan> ExecuteAsync(StoreDefinition store, NpgsqlTransaction tx, string? target, CancellationToken cancellationToken,
        bool alone = false, bool snapshot = false, bool exclusive = false)
    {
        ArgumentNullException.ThrowIfNull(tx);
        var connection = tx.Connection ?? throw new InvalidOperationException("An open transaction is required.");
        var steps = store.History;
        var requested = target ?? steps[^1].Id;
        int end = Array.FindIndex(steps, step => step.Id == requested) + 1;
        if (end == 0)
        {
            throw new InvalidOperationException($"The installed {store.Name} artifact has no migration named {requested}.");
        }

        if (tx.IsolationLevel != (snapshot ? System.Data.IsolationLevel.RepeatableRead : System.Data.IsolationLevel.ReadCommitted))
        {
            throw new InvalidOperationException("The transaction isolation level is not valid for this schema operation.");
        }

        var mutex = target is null ? "pg_advisory_xact_lock_shared" : "pg_advisory_xact_lock";
        await ExecuteSqlAsync(tx, $"SELECT pg_catalog.{mutex}({store.LockKey})", cancellationToken);
        var legacy = LegacySchemaRename.For(store.Name);
        if (legacy.LockKey != store.LockKey)
        {
            await ExecuteSqlAsync(tx, $"SELECT pg_catalog.{mutex}({legacy.LockKey})", cancellationToken);
        }

        if (store.Name == "control")
        {
            await ExecuteSqlAsync(tx, $"SELECT pg_catalog.{mutex}(628919204063929531)", cancellationToken);
        }

        bool renaming = await SchemaExistsAsync(tx, legacy.Schema, cancellationToken);
        if (renaming && await SchemaExistsAsync(tx, store.Schema, cancellationToken))
        {
            throw new InvalidOperationException(
                $"Both {legacy.Schema} (v4.0.0) and {store.Schema} exist. Remove the one that holds no data before migrating {store.Name}.");
        }

        var recorded = await ReadHistoryAsync(tx, store, cancellationToken);
        var applied = recorded ?? [];
        var known = renaming
            ? await ReadShapeAsync(tx, store, legacy.Schema, legacy.Digests, cancellationToken)
            : await ReadShapeAsync(tx, store, store.Schema, null, cancellationToken);
        if (recorded is not null && (applied.Length == 0 || applied.Length != known || !steps.Take(known).Select(step => step.Id).SequenceEqual(applied)))
        {
            throw new InvalidOperationException($"EF history contradicts the installed {store.Name} schema.");
        }

        if (known > end)
        {
            throw new InvalidOperationException($"Store {store.Name} is already newer than {requested}.");
        }

        if (recorded is null && known > 0)
        {
            await LegacyStoreData.VerifyAsync(tx, renaming ? store with { Schema = legacy.Schema } : store, known, cancellationToken);
        }

        var adopt = steps.Skip(applied.Length).Take(known - applied.Length).Select(step => step.Id).ToArray();
        var pending = steps.Skip(known).Take(end - known).Select(step => step.Id).ToArray();
        var state = known switch
        {
            _ when renaming => "rename",
            _ when pending.Length == 0 && adopt.Length == 0 => "current",
            0 => "empty",
            _ when recorded is null => "legacy",
            _ => "pending",
        };
        var plan = new SchemaPlan(store.Name, state, requested, adopt, pending) { RenameFrom = renaming ? legacy.Schema : null };
        if (target is null || state == "current")
        {
            return plan;
        }

        var catalog = GetOrCompileCatalog(store, connection);

        if (exclusive || (alone && (renaming || (known > 0 && pending.Length > 0))))
        {
            await RequireNoOtherSessionAsync(tx, store, exclusive, cancellationToken);
        }

        if (store.Name == "effects" && await SchemaExistsAsync(tx, LegacySchemaRename.For("allocator").Schema, cancellationToken))
        {
            throw new InvalidOperationException("Migrate the allocator store before effects: it still uses its v4.0.0 schema name.");
        }

        if (renaming)
        {
            await LegacySchemaRename.ApplyAsync(tx, legacy.Schema, store.Schema, cancellationToken);
            if (await ReadShapeAsync(tx, store, store.Schema, null, cancellationToken) != known)
            {
                throw new InvalidOperationException($"Renaming {legacy.Schema} to {store.Schema} did not produce the recorded schema.");
            }
        }

        await ExecuteSqlAsync(tx, catalog.CreateHistorySql, cancellationToken);
        for (int a = applied.Length; a < known; a++)
        {
            await ExecuteSqlAsync(tx, catalog.Steps[a].RecordSql, cancellationToken);
        }

        bool canSkipIntermediateShapes = known == 0 && !renaming && VerifiedEmptyChains.ContainsKey((store.Name, end));
        for (int i = known; i < end; i++)
        {
            var compiledStep = catalog.Steps[i];
            foreach (var commandText in compiledStep.Commands)
            {
                await ExecuteSqlAsync(tx, commandText, cancellationToken);
            }

            if ((!canSkipIntermediateShapes || i == end - 1) &&
                await ReadShapeAsync(tx, store, store.Schema, null, cancellationToken) != i + 1)
            {
                throw new InvalidOperationException($"Migration {compiledStep.Id} did not produce its recorded schema.");
            }

            await ExecuteSqlAsync(tx, compiledStep.RecordSql, cancellationToken);
        }

        if (known == 0 && !renaming && !canSkipIntermediateShapes)
        {
            VerifiedEmptyChains[(store.Name, end)] = true;
        }

        return plan;
    }

    private static CompiledStoreCatalog GetOrCompileCatalog(StoreDefinition store, NpgsqlConnection connection)
    {
        if (CompiledCatalogs.TryGetValue(store.Name, out var existing))
        {
            return existing;
        }

        using var context = store.Open(connection);
        var migrations = context.GetService<IMigrationsAssembly>();
        var generator = context.GetService<IMigrationsSqlGenerator>();
        var history = context.GetService<IHistoryRepository>();
        var steps = store.History;
        if (!steps.Select(step => step.Id).SequenceEqual(migrations.Migrations.Keys))
        {
            throw new InvalidOperationException($"The migration catalog for {store.Name} is inconsistent.");
        }

        string version = ProductInfo.GetVersion();
        string createHistorySql = history.GetCreateIfNotExistsScript();
        var compiledSteps = new CompiledMigrationStep[steps.Length];
        for (int i = 0; i < steps.Length; i++)
        {
            string id = steps[i].Id;
            var migration = migrations.CreateMigration(migrations.Migrations[id], context.Database.ProviderName!);
            var generated = generator.Generate(migration.UpOperations, context.Model);
            var commands = new string[generated.Count];
            for (int c = 0; c < generated.Count; c++)
            {
                if (generated[c].TransactionSuppressed)
                {
                    throw new InvalidOperationException("Store migrations must be transactional.");
                }

                commands[c] = generated[c].CommandText;
            }

            compiledSteps[i] = new CompiledMigrationStep(id, commands, history.GetInsertScript(new HistoryRow(id, version)));
        }

        var compiled = new CompiledStoreCatalog(createHistorySql, compiledSteps);
        return CompiledCatalogs.GetOrAdd(store.Name, compiled);
    }

    private sealed record CompiledMigrationStep(string Id, string[] Commands, string RecordSql);

    private sealed record CompiledStoreCatalog(string CreateHistorySql, CompiledMigrationStep[] Steps);

    private static async Task<string[]?> ReadHistoryAsync(NpgsqlTransaction tx, StoreDefinition store, CancellationToken cancellationToken)
    {
        var table = PgIdentifier.Qualify(store.HistorySchema, "history");
        await using var exists = new NpgsqlCommand("SELECT pg_catalog.to_regclass($1) IS NOT NULL", tx.Connection, tx);
        PgParamBuilder.For(exists.Parameters).Text(table.Sql);
        if (await exists.ExecuteScalarAsync(cancellationToken) is not true)
        {
            await using var schema = new NpgsqlCommand("SELECT to_regnamespace($1) IS NOT NULL", tx.Connection, tx);
            PgParamBuilder.For(schema.Parameters).Text(store.HistorySchema);
            if (await schema.ExecuteScalarAsync(cancellationToken) is true)
            {
                throw new InvalidOperationException($"The {store.Name} EF history schema is missing its history table.");
            }

            return null;
        }

        await using var read = new NpgsqlCommand($"SELECT \"MigrationId\" FROM {table} ORDER BY \"MigrationId\" COLLATE \"C\"", tx.Connection, tx);
        await using var reader = await read.ExecuteReaderAsync(cancellationToken);
        var items = new List<string>();
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(reader.GetString(0));
        }

        return items.ToArray();
    }

    // PostgreSQL's deparser qualifies names relative to search_path. Normalize it
    // during inspection, then restore the caller's path before running its DML.
    private static async Task<int> ReadShapeAsync(NpgsqlTransaction tx, StoreDefinition store, string schema, string[]? digests,
        CancellationToken cancellationToken)
    {
        if (!await SchemaExistsAsync(tx, schema, cancellationToken))
        {
            return 0;
        }

        await using var getPath = new NpgsqlCommand("SHOW search_path", tx.Connection, tx);
        var path = (string)(await getPath.ExecuteScalarAsync(cancellationToken))!;
        await ExecuteSqlAsync(tx, "SET LOCAL search_path = pg_catalog", cancellationToken);
        await using var fingerprint = new NpgsqlCommand(digests is null ? ShapeQuery : LegacyShapeQuery, tx.Connection, tx);
        PgParamBuilder.For(fingerprint.Parameters).Text(schema);
        var digest = (string?)await fingerprint.ExecuteScalarAsync(cancellationToken);
        await using var restore = new NpgsqlCommand("SELECT pg_catalog.set_config('search_path',$1,true)", tx.Connection, tx);
        PgParamBuilder.For(restore.Parameters).Text(path);
        await restore.ExecuteNonQueryAsync(cancellationToken);
        int count = (digests is null ? Array.FindIndex(store.History, step => step.Digest == digest) : Array.IndexOf(digests, digest)) + 1;
        if (count == 0)
        {
            throw new InvalidOperationException($"Unrecognized {store.Name} schema shape {digest} in {schema}.");
        }

        if (digests is null && await NamesLegacySchemaAsync(tx, schema, cancellationToken))
        {
            throw new InvalidOperationException($"A routine in {schema} still names a v4.0.0 strategos_ schema.");
        }

        if (store.HasLegacyLedger)
        {
            await using var read = new NpgsqlCommand($"SELECT array_agg(version ORDER BY version) FROM {PgIdentifier.Quote(schema)}.migration", tx.Connection, tx);
            int[] expected = store.History.Take(count).Select(step => int.Parse(step.Id.AsSpan(10, 4), CultureInfo.InvariantCulture)).ToArray();
            if (await read.ExecuteScalarAsync(cancellationToken) is not int[] actual || !expected.SequenceEqual(actual))
            {
                throw new InvalidOperationException($"Legacy migration history contradicts the {store.Name} schema.");
            }
        }

        return count;
    }

    // The current fingerprint folds sibling names together for constraints, so routine text is checked here without that folding.
    private static async Task<bool> NamesLegacySchemaAsync(NpgsqlTransaction tx, string schema, CancellationToken cancellationToken)
    {
        await using var scan = new NpgsqlCommand("""
            SELECT EXISTS (
                SELECT 1 FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
                WHERE n.nspname = $1 AND p.prokind IN ('f', 'p')
                    AND (p.prosrc LIKE '%strategos\_%' OR COALESCE(pg_catalog.array_to_string(p.proconfig, ','), '') LIKE '%strategos\_%'))
            """, tx.Connection, tx);
        PgParamBuilder.For(scan.Parameters).Text(schema);
        return await scan.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>
    /// Refuses the upgrade of a populated store while a session of a Bifrost host is connected to the same database. A
    /// host session has an <c>application_name</c> that contains <c>bifrost</c>, or a last statement that names a
    /// <c>bifrost_</c> object. Treat hidden session metadata as an incomplete fence. Read the statistics view once
    /// in the migration transaction.
    /// </summary>
    private static async Task RequireNoOtherSessionAsync(NpgsqlTransaction tx, StoreDefinition store, bool exclusive, CancellationToken cancellationToken)
    {
        await using var count = new NpgsqlCommand(
            """
            SELECT count(*) FILTER (WHERE a.application_name ILIKE '%bifrost%' OR a.query ILIKE '%bifrost\_%'),
                current_database(),
                count(*) FILTER (WHERE a.backend_type IS NULL OR a.state IS NULL OR a.state = 'disabled'),
                count(*)
            FROM pg_catalog.pg_stat_activity AS a
            WHERE a.datname = current_database() AND a.pid <> pg_catalog.pg_backend_pid()
                AND (a.backend_type = 'client backend' OR a.backend_type IS NULL)
            """,
            tx.Connection,
            tx);
        await using var reader = await count.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        long others = reader.GetInt64(0);
        string database = reader.GetString(1);
        if (exclusive && reader.GetInt64(3) > 0)
        {
            throw new InvalidOperationException(
                $"Exclusive cutover refused for database {database}. Close all other sessions and prevent reconnections before you upgrade the {store.Name} store.");
        }

        if (reader.GetInt64(2) > 0)
        {
            throw new InvalidOperationException(
                $"Cannot inspect other sessions in database {database}. Close uninspectable connections before you upgrade the {store.Name} store.");
        }

        if (others > 0)
        {
            throw new InvalidOperationException(
                $"{others.ToString(CultureInfo.InvariantCulture)} other session(s) of a Bifrost host are connected to database {database}. " +
                $"Stop every Bifrost host before you upgrade the {store.Name} store.");
        }
    }

    private static async Task<bool> SchemaExistsAsync(NpgsqlTransaction tx, string schema, CancellationToken cancellationToken)
    {
        await using var exists = new NpgsqlCommand("SELECT to_regnamespace($1) IS NOT NULL", tx.Connection, tx);
        PgParamBuilder.For(exists.Parameters).Text(schema);
        return await exists.ExecuteScalarAsync(cancellationToken) is true;
    }

    private static async Task ExecuteSqlAsync(NpgsqlTransaction tx, string sql, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(sql, tx.Connection, tx);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private static string ReadShapeQuery()
    {
        using var stream = typeof(SchemaMigrator).Assembly.GetManifestResourceStream("Bifrost.Schema.StoreShape.sql")
            ?? throw new InvalidOperationException("Missing store inspection query.");
        using var reader = new StreamReader(stream);
        return reader.ReadToEnd();
    }
}
