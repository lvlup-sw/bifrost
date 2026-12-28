using Bifrost.Schema.Postgres;
using Npgsql;

namespace Bifrost.Schema;

/// <summary>
/// Recognizes a store created by v4.0.0 under its <c>strategos_*</c> schema name and renames it in the caller's transaction.
/// </summary>
/// <remarks>
/// The legacy digests are the fingerprints v4.0.0 shipped. A renamed store must then match the current fingerprint for the
/// same migration count, so the rename is verified by the same evidence as any other migration.
/// </remarks>
internal static class LegacySchemaRename
{
    private const string RenameObjects = """
        DO $rename$
        DECLARE
            legacy_schema text := pg_catalog.current_setting('bifrost.legacy_schema');
            target_schema text := pg_catalog.current_setting('bifrost.target_schema');
            item record;
        BEGIN
            EXECUTE pg_catalog.format('ALTER SCHEMA %I RENAME TO %I', legacy_schema, target_schema);

            FOR item IN
                SELECT t.relname AS owner, c.conname AS name
                FROM pg_catalog.pg_constraint c
                JOIN pg_catalog.pg_class t ON t.oid = c.conrelid
                JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
                WHERE n.nspname = target_schema AND c.conname LIKE '%strategos%'
            LOOP
                EXECUTE pg_catalog.format('ALTER TABLE %I.%I RENAME CONSTRAINT %I TO %I',
                    target_schema, item.owner, item.name, pg_catalog.replace(item.name, 'strategos', 'bifrost'));
            END LOOP;

            FOR item IN
                SELECT c.relname AS name, c.relkind AS kind
                FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = target_schema AND c.relname LIKE '%strategos%' AND c.relkind IN ('r', 'p', 'i', 'I', 'S', 'v', 'm')
            LOOP
                EXECUTE pg_catalog.format('ALTER %s %I.%I RENAME TO %I',
                    CASE item.kind WHEN 'i' THEN 'INDEX' WHEN 'I' THEN 'INDEX' WHEN 'S' THEN 'SEQUENCE'
                        WHEN 'v' THEN 'VIEW' WHEN 'm' THEN 'MATERIALIZED VIEW' ELSE 'TABLE' END,
                    target_schema, item.name, pg_catalog.replace(item.name, 'strategos', 'bifrost'));
            END LOOP;

            FOR item IN
                SELECT t.relname AS owner, a.attname AS name
                FROM pg_catalog.pg_attribute a
                JOIN pg_catalog.pg_class t ON t.oid = a.attrelid
                JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
                WHERE n.nspname = target_schema AND t.relkind IN ('r', 'p') AND a.attnum > 0 AND NOT a.attisdropped
                    AND a.attname LIKE '%strategos%'
            LOOP
                EXECUTE pg_catalog.format('ALTER TABLE %I.%I RENAME COLUMN %I TO %I',
                    target_schema, item.owner, item.name, pg_catalog.replace(item.name, 'strategos', 'bifrost'));
            END LOOP;

            FOR item IN
                SELECT t.relname AS owner, g.tgname AS name
                FROM pg_catalog.pg_trigger g
                JOIN pg_catalog.pg_class t ON t.oid = g.tgrelid
                JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
                WHERE n.nspname = target_schema AND NOT g.tgisinternal AND g.tgname LIKE '%strategos%'
            LOOP
                EXECUTE pg_catalog.format('ALTER TRIGGER %I ON %I.%I RENAME TO %I',
                    item.name, target_schema, item.owner, pg_catalog.replace(item.name, 'strategos', 'bifrost'));
            END LOOP;

            IF pg_catalog.to_regclass(pg_catalog.format('%I.quartz_login', target_schema)) IS NOT NULL THEN
                FOR item IN EXECUTE pg_catalog.format($quartz$
                    SELECT DISTINCT n.nspname AS owner_schema, t.relname AS owner, g.tgname AS name
                    FROM %I.quartz_login l
                    JOIN pg_catalog.pg_namespace n ON n.nspname = l.schema_name
                    JOIN pg_catalog.pg_class t ON t.relnamespace = n.oid
                    JOIN pg_catalog.pg_trigger g ON g.tgrelid = t.oid
                    WHERE NOT g.tgisinternal AND g.tgname = 'strategos_quartz_epoch'
                    $quartz$, target_schema)
                LOOP
                    EXECUTE pg_catalog.format('ALTER TRIGGER %I ON %I.%I RENAME TO %I',
                        item.name, item.owner_schema, item.owner, 'bifrost_quartz_epoch');
                END LOOP;
            END IF;

            FOR item IN
                SELECT t.relname AS owner, p.polname AS name
                FROM pg_catalog.pg_policy p
                JOIN pg_catalog.pg_class t ON t.oid = p.polrelid
                JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
                WHERE n.nspname = target_schema AND p.polname LIKE '%strategos%'
            LOOP
                EXECUTE pg_catalog.format('ALTER POLICY %I ON %I.%I RENAME TO %I',
                    item.name, target_schema, item.owner, pg_catalog.replace(item.name, 'strategos', 'bifrost'));
            END LOOP;

            FOR item IN
                SELECT p.oid::pg_catalog.regprocedure::text AS signature, p.proname AS name
                FROM pg_catalog.pg_proc p
                JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
                WHERE n.nspname = target_schema AND p.prokind IN ('f', 'p') AND p.proname LIKE '%strategos%'
            LOOP
                EXECUTE pg_catalog.format('ALTER ROUTINE %s RENAME TO %I',
                    item.signature, pg_catalog.replace(item.name, 'strategos', 'bifrost'));
            END LOOP;

            FOR item IN
                SELECT p.oid AS routine
                FROM pg_catalog.pg_proc p
                JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
                WHERE n.nspname = target_schema AND p.prokind IN ('f', 'p')
                    AND (p.prosrc LIKE '%strategos%' OR pg_catalog.array_to_string(p.proconfig, ',') LIKE '%strategos%')
            LOOP
                EXECUTE pg_catalog.replace(pg_catalog.pg_get_functiondef(item.routine), 'strategos', 'bifrost');
            END LOOP;
        END
        $rename$
        """;

    private static readonly (string Legacy, string Current)[] SchemaNames =
    [
        ("strategos_allocation", "bifrost_allocation"),
        ("strategos_effects", "bifrost_effects"),
        ("strategos_schedule", "bifrost_schedule"),
        ("strategos_recovery_control", "bifrost_recovery_control"),
        ("strategos_recovery", "bifrost_recovery"),
        ("strategos_worker_runner", "bifrost_worker_runner"),
    ];

    /// <summary>
    /// Fingerprints a store as if every sibling store had the same name generation, because a constraint or routine
    /// can name a sibling store that has or has not been renamed yet.
    /// </summary>
    internal static string NormalizeShapeQuery(string shapeQuery, bool toLegacy)
    {
        var fact = "fact::text";
        foreach (var (legacy, current) in SchemaNames)
        {
            fact = toLegacy
                ? $"pg_catalog.replace({fact}, '{current}', '{legacy}')"
                : $"pg_catalog.replace({fact}, '{legacy}', '{current}')";
        }

        return shapeQuery.Replace("fact::text", fact, StringComparison.Ordinal);
    }

    /// <summary>Returns the v4.0.0 identity of a store, whose schema and lock key carried the earlier product name.</summary>
    internal static LegacyStore For(string store) => store switch
    {
        "allocator" => new("strategos_allocation", "879029934981130682",
        [
            "ca677645dc62b0987fe783077fc0dc416ee7bff01bcc6b8e17e5ee1d7fa95fa8",
            "47905e09933e2fa98e43b9435cc3288a9a2dc3ed06d517eb391763a6bc8c877b",
            "77e0baf59624150e54dc1d98e8f88d872f5372a512fed7c3770b33639d35b510",
            "6d1770c2eb5499d60f9959221021da8e1073c344c341a535b5bce337ba32ee0c",
            "98a1b4453cea10685d1a4508056c17faa92bb27a6063c52446e930fc471cd3f2",
            "e2d595160ecb942e874d0e92a7dc2ca8054431144e33cb9fafac74b2cb402b3e",
            "caa28f32f36bd0ec7dcdd3eb44a8e88046f667a437e1b57820056b1d9df7ee31",
            "e1ace1f51f7e67e722e00f1eab4b936235eb1fb166a874b7bd2148474ccdf69a",
            "8d4d46453ff072a333d3713188feb023252389ea721fdba51374b2952c0c260e",
            "44f4c5083b4e57f2fdcd8bd1c9b0bd7f100decde434121d215c7d7f03f474534",
            "3d9e422e041893c206a437080b4f38ccc7e9717f8931f2d15e72ee7e15e0db95",
            "f107429cafd7b5119905b880f112348b6386bf1d5e89114b4051d49f7f1ad9ce",
            "d1e6ae763d1ec572eade775bd63c54959c99ff6967529df13d43315e2bf67c38",
            "28d018e2064eb47bcaf1cea929a7a76e56cb3941230e2cbdb3ca9aeb3df629b1",
            "9252c4c0d0c807e8846aa0fb216570fab58676a52ba418ea80146c701bb45db6",
            "efc02c5549846cf04df7386192dbd76948d7af7a055c6f5fd621f672d0a20d36",
        ]),
        "effects" => new("strategos_effects", "903188073508112117",
        [
            "5b68e09d1ae3054b657c29b76d32c7f50e8f3069d1e32bce8cf8db795aa0a95f",
            "848b3150f593d85797455c79f22a700573cc5cdca898eef5fa514a54800c3ae5",
            "4fc9a197ee877ad4068520d75485889c3b9848df58bfd78a0d4b98138529d1f6",
            "1c7ddf03488e5c863acc7247f959b25c5ed955ecfcd544e8dca2705a9149f0b6",
        ]),
        "scheduler" => new("strategos_schedule", "811573072998744127",
        [
            "be73e524dc8d4a3595f261f31d4a5677ef591c06848a7c8cc5d79a5ff90985e9",
            "2beb3fe19e1292d97de904b14d502c150772f770799dc107f036896cb7138b47",
            "80ad762e8bf09610eabdcbc75efe8f2350b15d03efc5582212ad6a54fa73cf01",
            "645eac83126e6bb3420f2051deac2cd157fb47f0b6e54854c39100a20738efad",
            "d0cbbbb139179f697c2ae4c02f0949f250b54f7e9791cdf38f5d46083ae332e9",
            "04609374b9bf9453ad670a3f379d71e749d9e682bab8adc0bff429f015c7f560",
            "2e32c691101513d07f2b7681fae1404d74a12942ede4232dff5fedc56ea6e3e6",
            "005a3bb290c17cdc112d0d7626d79a8e233a065b4b350177503dc582e37cf208",
            "5517169fab0de0c012d48320344996af926a6c497888a82822652a9495fc9621",
            "dafe1ca9493f50a2980c0e7e1fa0b37fc6a12fb1beec693e472a194c2f318355",
            "ca5e963da288823ce7514f56acf62d0841c0d1ce6236a6ee3473195787f4e0be",
        ]),
        "control" => new("strategos_recovery_control", "hashtextextended('strategos_recovery_control.schema', 0)",
        [
            "68f13afe9234f6c3b9413f8b6a3b32b72ee116aec6b08d619f21b4082bf00314",
            "1a484af046768d4479cf422eed9048733257c2eb89b8e72ff6f4156e4df16ad0",
        ]),
        "catalog" => new("strategos_recovery", "hashtextextended('strategos_recovery.catalog.schema', 0)",
        [
            "ec7e325e3189b9266b7a721bd345cb248dcc58470c28a1a235b9015a5d79f5fe",
        ]),
        "runner" => new("strategos_worker_runner", "hashtextextended('strategos_worker_runner.schema', 0)",
        [
            "d59c6e8e2bdac4c737d8a547cb778e686a11d1e873ab80f51d2724118bf78732",
        ]),
        "workflow" => new("strategos_server", "hashtextextended('bifrost_server.workflow.schema', 0)", []),
        _ => throw new ArgumentException("Unknown schema store.", nameof(store)),
    };

    /// <summary>Renames the legacy schema and every object or routine body that names it, without committing.</summary>
    /// <remarks>
    /// Routine bodies are not checked at creation, so a routine may name a sibling store that is renamed later.
    /// The control store also renames the Quartz epoch trigger in every scheduler schema its quartz_login table records.
    /// </remarks>
    internal static async Task ApplyAsync(NpgsqlTransaction tx, string legacySchema, string targetSchema, CancellationToken cancellationToken)
    {
        string previous;
        await using (var settings = new NpgsqlCommand(
            "SELECT pg_catalog.current_setting('check_function_bodies'), pg_catalog.set_config('bifrost.legacy_schema', $1, true), " +
            "pg_catalog.set_config('bifrost.target_schema', $2, true), pg_catalog.set_config('check_function_bodies', 'off', true)",
            tx.Connection, tx))
        {
            PgParamBuilder.For(settings.Parameters)
                .Text(legacySchema)
                .Text(targetSchema);
            previous = (string)(await settings.ExecuteScalarAsync(cancellationToken))!;
        }

        await using var rename = new NpgsqlCommand(RenameObjects, tx.Connection, tx);
        await rename.ExecuteNonQueryAsync(cancellationToken);
        await using var restore = new NpgsqlCommand("SELECT pg_catalog.set_config('check_function_bodies', $1, true)", tx.Connection, tx);
        PgParamBuilder.For(restore.Parameters).Text(previous);
        await restore.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>The v4.0.0 schema name, advisory lock and shipped shape fingerprints of a store.</summary>
    internal sealed record LegacyStore(string Schema, string LockKey, string[] Digests);
}
