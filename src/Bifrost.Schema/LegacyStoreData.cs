using Bifrost.Schema.Postgres;
using Npgsql;

namespace Bifrost.Schema;

internal static class LegacyStoreData
{
    // Evaluate only after the catalog has matched a shipped schema fingerprint. An
    // enabled FK alone cannot certify rows loaded while replication triggers were off.
    private const string ForeignKeyChecks = """
        SELECT c.conname, format('SELECT EXISTS (SELECT 1 FROM %I.%I child WHERE %s AND NOT EXISTS (SELECT 1 FROM %I.%I parent WHERE %s))',
            n.nspname, t.relname, columns.required, pn.nspname, pt.relname, columns.matches)
        FROM pg_catalog.pg_constraint c
        JOIN pg_catalog.pg_class t ON t.oid=c.conrelid
        JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace
        JOIN pg_catalog.pg_class pt ON pt.oid=c.confrelid
        JOIN pg_catalog.pg_namespace pn ON pn.oid=pt.relnamespace
        CROSS JOIN LATERAL (
            SELECT string_agg(format('child.%I IS NOT NULL', ca.attname),' AND ' ORDER BY k.ord) AS required,
                string_agg(format('child.%I = parent.%I', ca.attname,pa.attname),' AND ' ORDER BY k.ord) AS matches
            FROM unnest(c.conkey,c.confkey) WITH ORDINALITY AS k(child,parent,ord)
            JOIN pg_catalog.pg_attribute ca ON ca.attrelid=t.oid AND ca.attnum=k.child
            JOIN pg_catalog.pg_attribute pa ON pa.attrelid=pt.oid AND pa.attnum=k.parent
        ) columns
        WHERE n.nspname=$1 AND c.contype='f'
        ORDER BY c.conname COLLATE "C"
        """;

    internal static async Task VerifyAsync(NpgsqlTransaction tx, StoreDefinition store, int versionCount, CancellationToken cancellationToken)
    {
        var checks = new List<(string Name, string Sql)>();
        await using (var query = new NpgsqlCommand(ForeignKeyChecks, tx.Connection, tx))
        {
            PgParamBuilder.For(query.Parameters).Text(store.Schema);
            await using var rows = await query.ExecuteReaderAsync(cancellationToken);
            while (await rows.ReadAsync(cancellationToken))
            {
                checks.Add((rows.GetString(0), rows.GetString(1)));
            }
        }

        if (store.Name == "allocator" && store.History.Take(versionCount).Any(step => step.Id == "20261204000014_LeaseProvenance"))
        {
            checks.Add(("positive-lease-provenance", $"""
                SELECT EXISTS (SELECT 1 FROM {store.Schema}.intent WHERE lease_id IS NOT NULL AND ever_leased IS FALSE)
                """));
        }

        foreach (var (name, sql) in checks)
        {
            await using var query = new NpgsqlCommand(sql, tx.Connection, tx);
            if (await query.ExecuteScalarAsync(cancellationToken) is true)
            {
                throw new InvalidOperationException($"Legacy {store.Name} data violates {name}.");
            }
        }
    }
}
