using System.Collections.Immutable;
using System.Text.Json;
using Npgsql;

namespace Strategos.Durable.Workflow.Recovery;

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

    private static async Task<string> ReadMigrationStateAsync(NpgsqlTransaction snapshot, ImmutableArray<string> schemas, CancellationToken ct)
    {
        await using var command = Command(snapshot, SchemaStateQuery);
        command.Parameters.AddWithValue(schemas.ToArray());
        await using var rows = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        var entries = ImmutableArray.CreateBuilder<string>();
        var seenSchemas = new HashSet<string>(StringComparer.Ordinal);
        while (await rows.ReadAsync(ct).ConfigureAwait(false))
        {
            string text = rows.GetString(0);
            entries.Add(text);
            using var row = Parse(text, "snapshot-migration-state-invalid");
            if (row.RootElement[0].GetString() == "schema")
            {
                seenSchemas.Add(row.RootElement[1].GetString()!);
            }
        }

        if (!seenSchemas.SetEquals(schemas))
        {
            throw new RecoveryAssemblyFailure("snapshot-migration-coverage-incomplete", kind: RecoveryReferenceKind.MigrationManifest);
        }

        await rows.DisposeAsync().ConfigureAwait(false);
        await using var findMigrations = Command(snapshot, """
            SELECT n.nspname FROM pg_namespace n
             WHERE n.nspname IN ('strategos_allocation', 'strategos_effects', 'strategos_schedule')
              AND to_regclass(format('%I.migration', n.nspname)) IS NOT NULL
             ORDER BY n.nspname COLLATE "C"
            """);
        var installed = new List<string>();
        await using (var migrations = await findMigrations.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            while (await migrations.ReadAsync(ct).ConfigureAwait(false))
            {
                installed.Add(migrations.GetString(0));
            }
        }

        if (!installed.Contains("strategos_allocation", StringComparer.Ordinal) || !installed.All(seenSchemas.Contains))
        {
            throw new RecoveryAssemblyFailure("snapshot-migration-coverage-incomplete", kind: RecoveryReferenceKind.MigrationManifest);
        }

        foreach (string schema in installed)
        {
            await using var migration = Command(snapshot,
                $"SELECT jsonb_build_array('migration', '{schema}', version)::text FROM {QuoteIdentifier(schema)}.migration ORDER BY version");
            bool any = false;
            await using var versions = await migration.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await versions.ReadAsync(ct).ConfigureAwait(false))
            {
                any = true;
                entries.Add(versions.GetString(0));
            }

            if (!any)
            {
                throw new RecoveryAssemblyFailure("snapshot-migration-coverage-incomplete", kind: RecoveryReferenceKind.MigrationManifest);
            }
        }

        // Older backups have only the integer histories. Include the EF adoption and
        // forward-migration identities in the physical snapshot when they are present.
        foreach (var (legacy, store) in new[] { ("strategos_allocation", "allocator"), ("strategos_effects", "effects"), ("strategos_schedule", "scheduler") })
        {
            if (!installed.Contains(legacy, StringComparer.Ordinal))
            {
                continue;
            }

            string historyTable = $"bifrost_{store}_history.history";
            await using var exists = Command(snapshot, "SELECT to_regclass($1) IS NOT NULL");
            exists.Parameters.AddWithValue(historyTable);
            if (await exists.ExecuteScalarAsync(ct).ConfigureAwait(false) is not true)
            {
                continue;
            }

            await using var history = Command(snapshot,
                $"SELECT jsonb_build_array('ef-migration', '{store}', \"MigrationId\", \"ProductVersion\")::text FROM {historyTable} ORDER BY \"MigrationId\" COLLATE \"C\"");
            await using var items = await history.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await items.ReadAsync(ct).ConfigureAwait(false))
            {
                entries.Add(items.GetString(0));
            }
        }

        return $"[\"strategos-recovery-schema-v1\",{string.Join(',', entries)}]";
    }
}
