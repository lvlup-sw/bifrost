using System.Globalization;

using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.EntityFrameworkCore.Storage;

using Npgsql;

namespace Bifrost.Schema;

/// <summary>Describes the recognized legacy state and the migration operations needed for the target.</summary>
public sealed record SchemaPlan(string Store, string State, string Target, string[] Adopt, string[] Apply);

/// <summary>Inspects and migrates an explicitly selected PostgreSQL store in the supplied transaction.</summary>
public static class SchemaMigrator
{
    private static readonly string ShapeQuery = ReadShapeQuery();

    /// <summary>Returns a read-only plan for a versioned store under its legacy lock.</summary>
    public static Task<SchemaPlan> PlanAsync(string store, NpgsqlTransaction transaction, CancellationToken ct = default) =>
        ExecuteAsync(StoreDefinition.Get(store), transaction, null, ct);

    /// <summary>Applies the exact target migration or fails without committing the caller's transaction.</summary>
    public static Task<SchemaPlan> ApplyAsync(string store, string target, NpgsqlTransaction transaction, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(target);
        return ExecuteAsync(StoreDefinition.Get(store), transaction, target, ct);
    }

    /// <summary>Gets the migration identity shipped for this store.</summary>
    public static string CurrentTarget(string store) => StoreDefinition.Get(store).History[^1].Id;

    private static async Task<SchemaPlan> ExecuteAsync(StoreDefinition store, NpgsqlTransaction tx, string? target, CancellationToken ct)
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

        // READ COMMITTED takes a fresh snapshot once any competing operator has committed.
        if (tx.IsolationLevel != System.Data.IsolationLevel.ReadCommitted)
        {
            throw new InvalidOperationException("Schema inspection requires a read-committed transaction.");
        }

        var mutex = target is null ? "pg_advisory_xact_lock_shared" : "pg_advisory_xact_lock";
        await ExecuteSqlAsync(tx, $"SELECT pg_catalog.{mutex}({store.LockKey})", ct).ConfigureAwait(false);
        if (store.Name == "control")
        {
            // The previous Quartz enrollment transaction had its own lock on this schema.
            await ExecuteSqlAsync(tx, $"SELECT pg_catalog.{mutex}(628919204063929531)", ct).ConfigureAwait(false);
        }

        await using var context = store.Open(connection);
        var migrations = context.GetService<IMigrationsAssembly>();
        var generator = context.GetService<IMigrationsSqlGenerator>();
        var history = context.GetService<IHistoryRepository>();
        if (!steps.Select(step => step.Id).SequenceEqual(migrations.Migrations.Keys))
        {
            throw new InvalidOperationException($"The migration catalog for {store.Name} is inconsistent.");
        }

        var recorded = await ReadHistoryAsync(tx, store, ct).ConfigureAwait(false);
        var applied = recorded ?? [];
        var known = await ReadShapeAsync(tx, store, ct).ConfigureAwait(false);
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
            await LegacyStoreData.VerifyAsync(tx, store, known, ct).ConfigureAwait(false);
        }

        var adopt = steps.Skip(applied.Length).Take(known - applied.Length).Select(step => step.Id).ToArray();
        var pending = steps.Skip(known).Take(end - known).Select(step => step.Id).ToArray();
        var state = pending.Length + adopt.Length == 0 ? "current" : known == 0 ? "empty" : recorded is null ? "legacy" : "pending";
        var plan = new SchemaPlan(store.Name, state, requested, adopt, pending);
        if (target is null || state == "current")
        {
            return plan;
        }

        await ExecuteSqlAsync(tx, history.GetCreateIfNotExistsScript(), ct).ConfigureAwait(false);
        foreach (var id in adopt)
        {
            await RecordAsync(tx, history, id, ct).ConfigureAwait(false);
        }

        for (int i = known; i < end; i++)
        {
            var id = steps[i].Id;
            var migration = migrations.CreateMigration(migrations.Migrations[id], context.Database.ProviderName!);
            foreach (var command in generator.Generate(migration.UpOperations, context.Model))
            {
                if (command.TransactionSuppressed)
                {
                    throw new InvalidOperationException("Store migrations must be transactional.");
                }

                await ExecuteSqlAsync(tx, command.CommandText, ct).ConfigureAwait(false);
            }

            if (await ReadShapeAsync(tx, store, ct).ConfigureAwait(false) != i + 1)
            {
                throw new InvalidOperationException($"Migration {id} did not produce its recorded schema.");
            }

            await RecordAsync(tx, history, id, ct).ConfigureAwait(false);
        }

        return plan;
    }

    private static Task RecordAsync(NpgsqlTransaction tx, IHistoryRepository history, string id, CancellationToken ct) =>
        ExecuteSqlAsync(tx, history.GetInsertScript(new HistoryRow(id, ProductInfo.GetVersion())), ct);

    private static async Task<string[]?> ReadHistoryAsync(NpgsqlTransaction tx, StoreDefinition store, CancellationToken ct)
    {
        var table = store.HistorySchema + ".history";
        await using var exists = new NpgsqlCommand("SELECT pg_catalog.to_regclass($1) IS NOT NULL", tx.Connection, tx);
        exists.Parameters.AddWithValue(table);
        if (await exists.ExecuteScalarAsync(ct).ConfigureAwait(false) is not true)
        {
            await using var schema = new NpgsqlCommand("SELECT to_regnamespace($1) IS NOT NULL", tx.Connection, tx);
            schema.Parameters.AddWithValue(store.HistorySchema);
            if (await schema.ExecuteScalarAsync(ct).ConfigureAwait(false) is true)
            {
                throw new InvalidOperationException($"The {store.Name} EF history schema is missing its history table.");
            }

            return null;
        }

        await using var read = new NpgsqlCommand($"SELECT \"MigrationId\" FROM {table} ORDER BY \"MigrationId\" COLLATE \"C\"", tx.Connection, tx);
        await using var reader = await read.ExecuteReaderAsync(ct).ConfigureAwait(false);
        var items = new List<string>();
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            items.Add(reader.GetString(0));
        }

        return items.ToArray();
    }

    private static async Task<int> ReadShapeAsync(NpgsqlTransaction tx, StoreDefinition store, CancellationToken ct)
    {
        await using var exists = new NpgsqlCommand("SELECT to_regnamespace($1) IS NOT NULL", tx.Connection, tx);
        exists.Parameters.AddWithValue(store.Schema);
        if (await exists.ExecuteScalarAsync(ct).ConfigureAwait(false) is not true)
        {
            return 0;
        }

        // PostgreSQL's deparser qualifies names relative to search_path. Normalize it
        // during inspection, then restore the caller's path before running its DML.
        await using var getPath = new NpgsqlCommand("SHOW search_path", tx.Connection, tx);
        var path = (string)(await getPath.ExecuteScalarAsync(ct).ConfigureAwait(false))!;
        await ExecuteSqlAsync(tx, "SET LOCAL search_path = pg_catalog", ct).ConfigureAwait(false);
        await using var fingerprint = new NpgsqlCommand(ShapeQuery, tx.Connection, tx);
        fingerprint.Parameters.AddWithValue(store.Schema);
        var digest = (string?)await fingerprint.ExecuteScalarAsync(ct).ConfigureAwait(false);
        await using var restore = new NpgsqlCommand("SELECT pg_catalog.set_config('search_path',$1,true)", tx.Connection, tx);
        restore.Parameters.AddWithValue(path);
        await restore.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        int count = Array.FindIndex(store.History, step => step.Digest == digest) + 1;
        if (count == 0)
        {
            throw new InvalidOperationException($"Unrecognized {store.Name} schema shape {digest}.");
        }

        if (store.HasLegacyLedger)
        {
            await using var read = new NpgsqlCommand($"SELECT array_agg(version ORDER BY version) FROM {store.Schema}.migration", tx.Connection, tx);
            int[] expected = store.History.Take(count).Select(step => int.Parse(step.Id.AsSpan(10, 4), CultureInfo.InvariantCulture)).ToArray();
            if (await read.ExecuteScalarAsync(ct).ConfigureAwait(false) is not int[] actual || !expected.SequenceEqual(actual))
            {
                throw new InvalidOperationException($"Legacy migration history contradicts the {store.Name} schema.");
            }
        }

        return count;
    }

    private static async Task ExecuteSqlAsync(NpgsqlTransaction tx, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, tx.Connection, tx);
        await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static string ReadShapeQuery()
    {
        using var stream = typeof(SchemaMigrator).Assembly.GetManifestResourceStream("Bifrost.Schema.StoreShape.sql")
            ?? throw new InvalidOperationException("Missing store inspection query.");
        using var reader = new StreamReader(stream);
        return reader.ReadToEnd();
    }
}
