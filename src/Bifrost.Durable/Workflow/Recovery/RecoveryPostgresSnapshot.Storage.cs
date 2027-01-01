using System.Collections.Immutable;
using System.Text;
using System.Text.Json;
using Bifrost.Buffers;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Workflow.Recovery;

internal static partial class RecoveryPostgresSnapshot
{
    private const string SchemaStateQuery = """
        WITH namespace AS (
            SELECT oid, nspname FROM pg_namespace WHERE nspname = ANY($1)
        ), named_relation AS (
            SELECT c.oid, n.nspname, c.relname, c.relkind
            FROM pg_class c JOIN namespace n ON n.oid = c.relnamespace
            WHERE c.relkind IN ('r','p','v','m','S','f')
        ), entry AS (
            SELECT jsonb_build_array('schema', nspname)::text AS value FROM namespace
            UNION ALL
            SELECT jsonb_build_array('extension', e.extname, e.extversion, n.nspname)::text
                FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace
            UNION ALL
            SELECT jsonb_build_array('relation', nspname, relname, relkind,
                CASE WHEN relkind IN ('v','m') THEN pg_get_viewdef(oid) END)::text FROM named_relation
            UNION ALL
            SELECT jsonb_build_array('column', r.nspname, r.relname, a.attnum, a.attname, format_type(a.atttypid,a.atttypmod),
                a.attnotnull, a.attidentity, a.attgenerated, pg_get_expr(d.adbin,d.adrelid))::text
                FROM named_relation r JOIN pg_attribute a ON a.attrelid = r.oid
                LEFT JOIN pg_attrdef d ON d.adrelid = r.oid AND d.adnum = a.attnum
                WHERE a.attnum > 0 AND NOT a.attisdropped
            UNION ALL
            SELECT jsonb_build_array('constraint', r.nspname, r.relname, c.conname, pg_get_constraintdef(c.oid), c.convalidated)::text
                FROM named_relation r JOIN pg_constraint c ON c.conrelid = r.oid
            UNION ALL
            SELECT jsonb_build_array('index', r.nspname, r.relname, pg_get_indexdef(i.indexrelid), i.indisvalid)::text
                FROM named_relation r JOIN pg_index i ON i.indrelid = r.oid
            UNION ALL
            SELECT jsonb_build_array('trigger', r.nspname, r.relname, t.tgname, pg_get_triggerdef(t.oid), t.tgenabled)::text
                FROM named_relation r JOIN pg_trigger t ON t.tgrelid = r.oid WHERE NOT t.tgisinternal
            UNION ALL
            SELECT jsonb_build_array('function', n.nspname, p.proname, pg_get_functiondef(p.oid))::text
                FROM namespace n JOIN pg_proc p ON p.pronamespace = n.oid WHERE p.prokind IN ('f','p','w')
        )
        SELECT value FROM entry ORDER BY value COLLATE "C"
        """;

    // Older backups have only the integer histories. Include the EF adoption and
    // forward-migration identities in the physical snapshot when they are present.
    private static async Task<string> ReadMigrationStateAsync(NpgsqlTransaction snapshot, ImmutableArray<string> schemas, CancellationToken cancellationToken)
    {
        var entries = ImmutableArray.CreateBuilder<string>();
        var seenSchemas = new HashSet<string>(StringComparer.Ordinal);
        var installed = new List<string>();
        await ReadDiscoveredSchemasAndInstalledAsync(snapshot, schemas, entries, seenSchemas, installed, cancellationToken);

        if (!installed.Contains("bifrost_allocation", StringComparer.Ordinal) || !installed.All(seenSchemas.Contains))
        {
            throw new RecoveryAssemblyFailure("snapshot-migration-coverage-incomplete", kind: RecoveryReferenceKind.MigrationManifest);
        }

        var legacyStores = new List<string>(3);
        foreach (var (legacy, store) in new[] { ("bifrost_allocation", "allocator"), ("bifrost_effects", "effects"), ("bifrost_schedule", "scheduler") })
        {
            if (installed.Contains(legacy, StringComparer.Ordinal))
            {
                legacyStores.Add(store);
            }
        }

        var efStores = new List<string>(legacyStores);
        if (seenSchemas.Contains("bifrost_server"))
        {
            efStores.Add("workflow");
        }

        var presentHistoryStores = await ReadInstalledMigrationsAndProbeHistoryAsync(
            snapshot, installed, efStores, entries, cancellationToken);
        bool workflowHistoryVerified = presentHistoryStores.Count > 0 &&
            await ReadEfHistoryEntriesAsync(snapshot, presentHistoryStores, entries, cancellationToken);

        if (seenSchemas.Contains("bifrost_server") && !workflowHistoryVerified)
        {
            throw new RecoveryAssemblyFailure("snapshot-migration-coverage-incomplete", kind: RecoveryReferenceKind.MigrationManifest);
        }

        return $"[\"bifrost-recovery-schema-v1\",{string.Join(',', entries)}]";
    }

    private static async Task ReadDiscoveredSchemasAndInstalledAsync(
        NpgsqlTransaction snapshot,
        ImmutableArray<string> schemas,
        ImmutableArray<string>.Builder entries,
        HashSet<string> seenSchemas,
        List<string> installed,
        CancellationToken cancellationToken)
    {
        await using var discovery = new NpgsqlBatch(snapshot.Connection, snapshot);
        var schemaState = new NpgsqlBatchCommand(SchemaStateQuery);
        PgParamBuilder.For(schemaState.Parameters).TextArray([.. schemas]);
        discovery.BatchCommands.Add(schemaState);
        discovery.BatchCommands.Add(new NpgsqlBatchCommand("""
            SELECT n.nspname FROM pg_namespace n
             WHERE n.nspname IN ('bifrost_allocation', 'bifrost_effects', 'bifrost_schedule')
              AND to_regclass(format('%I.migration', n.nspname)) IS NOT NULL
             ORDER BY n.nspname COLLATE "C"
            """));

        await using var rows = await discovery.ExecuteReaderAsync(cancellationToken);
        while (await rows.ReadAsync(cancellationToken))
        {
            string text = rows.GetString(0);
            entries.Add(text);
            if (TryReadSchemaEntry(text, "snapshot-migration-state-invalid", out string? schemaName) && schemaName is not null)
            {
                seenSchemas.Add(schemaName);
            }
        }

        if (!seenSchemas.SetEquals(schemas))
        {
            throw new RecoveryAssemblyFailure("snapshot-migration-coverage-incomplete", kind: RecoveryReferenceKind.MigrationManifest);
        }

        if (!await rows.NextResultAsync(cancellationToken))
        {
            return;
        }

        while (await rows.ReadAsync(cancellationToken))
        {
            installed.Add(rows.GetString(0));
        }
    }

    private static async Task<List<string>> ReadInstalledMigrationsAndProbeHistoryAsync(
        NpgsqlTransaction snapshot,
        List<string> installed,
        List<string> efStores,
        ImmutableArray<string>.Builder entries,
        CancellationToken cancellationToken)
    {
        var presentHistoryStores = new List<string>(efStores.Count);
        await using var details = new NpgsqlBatch(snapshot.Connection, snapshot);
        foreach (string schema in installed)
        {
            var migrationTable = PgIdentifier.Qualify(schema, "migration");
            var migrations = new NpgsqlBatchCommand(
                $"SELECT jsonb_build_array('migration', $1::text, version)::text FROM {migrationTable} ORDER BY version");
            PgParamBuilder.For(migrations.Parameters).Text(schema);
            details.BatchCommands.Add(migrations);
        }

        foreach (string store in efStores)
        {
            var exists = new NpgsqlBatchCommand("SELECT to_regclass($1) IS NOT NULL");
            PgParamBuilder.For(exists.Parameters).Text($"bifrost_{store}_history.history");
            details.BatchCommands.Add(exists);
        }

        await using var reader = await details.ExecuteReaderAsync(cancellationToken);
        for (int i = 0; i < installed.Count; i++)
        {
            if (i > 0 && !await reader.NextResultAsync(cancellationToken))
            {
                throw new RecoveryAssemblyFailure("snapshot-migration-coverage-incomplete", kind: RecoveryReferenceKind.MigrationManifest);
            }

            if (await DrainResultStringsAsync(reader, entries, cancellationToken) == 0)
            {
                throw new RecoveryAssemblyFailure("snapshot-migration-coverage-incomplete", kind: RecoveryReferenceKind.MigrationManifest);
            }
        }

        foreach (string store in efStores)
        {
            if (await reader.NextResultAsync(cancellationToken) &&
                await reader.ReadAsync(cancellationToken) &&
                reader.GetBoolean(0))
            {
                presentHistoryStores.Add(store);
            }
        }

        return presentHistoryStores;
    }

    private static async Task<bool> ReadEfHistoryEntriesAsync(
        NpgsqlTransaction snapshot,
        List<string> presentHistoryStores,
        ImmutableArray<string>.Builder entries,
        CancellationToken cancellationToken)
    {
        bool workflowHistoryVerified = false;
        await using var historyBatch = new NpgsqlBatch(snapshot.Connection, snapshot);
        foreach (string store in presentHistoryStores)
        {
            var tracking = PgIdentifier.Qualify($"bifrost_{store}_history", "history");
            var records = new NpgsqlBatchCommand(
                $"""SELECT jsonb_build_array('ef-migration', $1::text, "MigrationId", "ProductVersion")::text FROM {tracking} ORDER BY "MigrationId" COLLATE "C" """);
            PgParamBuilder.For(records.Parameters).Text(store);
            historyBatch.BatchCommands.Add(records);
        }

        await using var items = await historyBatch.ExecuteReaderAsync(cancellationToken);
        for (int i = 0; i < presentHistoryStores.Count; i++)
        {
            if (i > 0 && !await items.NextResultAsync(cancellationToken))
            {
                break;
            }

            int rowCount = await DrainResultStringsAsync(items, entries, cancellationToken);
            if (rowCount > 0 && string.Equals(presentHistoryStores[i], "workflow", StringComparison.Ordinal))
            {
                workflowHistoryVerified = true;
            }
        }

        return workflowHistoryVerified;
    }

    private static async Task<int> DrainResultStringsAsync(
        NpgsqlDataReader reader,
        ImmutableArray<string>.Builder entries,
        CancellationToken cancellationToken)
    {
        int count = 0;
        while (await reader.ReadAsync(cancellationToken))
        {
            count++;
            entries.Add(reader.GetString(0));
        }

        return count;
    }

    private static bool TryReadSchemaEntry(string text, string diagnostic, out string? schemaName)
    {
        schemaName = null;
        int maxBytes = Encoding.UTF8.GetMaxByteCount(text.Length);
        using var leased = maxBytes > 256 ? PooledArrayLease<byte>.Rent(maxBytes) : default;
        Span<byte> buffer = maxBytes > 256 ? leased.Span : stackalloc byte[256];
        int written = Encoding.UTF8.GetBytes(text, buffer);
        try
        {
            var reader = new Utf8JsonReader(buffer[..written]);
            if (!reader.Read() || reader.TokenType != JsonTokenType.StartArray
                || !reader.Read() || reader.TokenType != JsonTokenType.String)
            {
                throw new RecoveryAssemblyFailure(diagnostic);
            }

            if (!reader.ValueTextEquals("schema"u8))
            {
                return false;
            }

            if (!reader.Read() || reader.TokenType != JsonTokenType.String || reader.GetString() is not { Length: > 0 } found)
            {
                throw new RecoveryAssemblyFailure(diagnostic);
            }

            schemaName = found;
            return true;
        }
        catch (JsonException)
        {
            throw new RecoveryAssemblyFailure(diagnostic);
        }
    }
}
