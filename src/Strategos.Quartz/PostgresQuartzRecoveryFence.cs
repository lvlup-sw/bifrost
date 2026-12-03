using Npgsql;

using Strategos.Durable.Workflow.Recovery;

namespace Strategos.Quartz;

/// <summary>Enforces the issued Quartz login epoch in the independent PostgreSQL control database.</summary>
public static class PostgresQuartzRecoveryFence
{
    private static readonly string[] RequiredTables =
    [
        "qrtz_job_details", "qrtz_triggers", "qrtz_simple_triggers", "qrtz_simprop_triggers", "qrtz_cron_triggers",
        "qrtz_blob_triggers", "qrtz_calendars", "qrtz_paused_trigger_grps", "qrtz_paused_job_grps", "qrtz_fired_triggers",
        "qrtz_scheduler_state", "qrtz_locks",
    ];

    private const string ReadTables = """
        SELECT c.relname, t.oid IS NOT NULL, c.relkind = 'r' AND NOT c.relispartition,
            pg_catalog.pg_has_role($2, c.relowner, 'MEMBER')
        FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        -- PostgreSQL trigger mask 62 is BEFORE STATEMENT for INSERT, UPDATE, DELETE, and TRUNCATE.
        LEFT JOIN pg_catalog.pg_trigger t ON t.tgrelid = c.oid AND t.tgname = 'strategos_quartz_epoch'
            AND t.tgtype = 62 AND t.tgenabled = 'A' AND NOT t.tgisinternal AND t.tgnargs = 0
            AND t.tgqual IS NULL AND t.tgattr::text = ''
            AND t.tgfoid = pg_catalog.to_regprocedure('strategos_recovery_control.guard_quartz_mutation()')
        WHERE n.nspname = $1 AND starts_with(c.relname::text, 'qrtz_') AND c.relkind IN ('r','p','v','f')
        ORDER BY c.relname
        """;

    private const string Migration = """
        CREATE TABLE IF NOT EXISTS strategos_recovery_control.quartz_login (
            schema_name name NOT NULL,
            installation text NOT NULL REFERENCES strategos_recovery_control.installation,
            epoch bigint NOT NULL,
            login_oid oid NOT NULL UNIQUE,
            PRIMARY KEY (schema_name, epoch)
        );

        CREATE OR REPLACE FUNCTION strategos_recovery_control.quartz_issued_epoch(store name)
        RETURNS TABLE (installation text, epoch bigint)
        LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog
        AS $function$
            SELECT active.installation, active.epoch
            FROM strategos_recovery_control.quartz_login AS issued
            JOIN strategos_recovery_control.installation AS active
                ON active.installation = issued.installation AND active.epoch = issued.epoch
            JOIN pg_catalog.pg_roles AS login ON login.oid = issued.login_oid
            WHERE issued.schema_name = store AND issued.login_oid = SESSION_USER::regrole::oid
                AND active.phase IN (0, 2)
                AND login.rolcanlogin AND NOT login.rolsuper AND NOT login.rolcreaterole AND NOT login.rolcreatedb
                AND NOT login.rolreplication AND NOT login.rolbypassrls
                AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members WHERE member = login.oid)
                AND NOT pg_catalog.has_schema_privilege(login.oid, store::text, 'CREATE')
                AND NOT pg_catalog.has_schema_privilege(login.oid, 'strategos_recovery_control', 'CREATE')
                AND NOT pg_catalog.has_table_privilege(login.oid, 'strategos_recovery_control.quartz_login', 'INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER')
                AND NOT pg_catalog.has_table_privilege(login.oid, 'strategos_recovery_control.installation', 'INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER')
            FOR SHARE OF active
        $function$;

        CREATE OR REPLACE FUNCTION strategos_recovery_control.guard_quartz_mutation()
        RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog
        AS $function$
        BEGIN
            PERFORM 1 FROM strategos_recovery_control.quartz_issued_epoch(TG_TABLE_SCHEMA::name);
            IF NOT FOUND THEN
                RAISE EXCEPTION 'Quartz login does not own the current recovery epoch' USING ERRCODE = '42501';
            END IF;
            RETURN NULL;
        END
        $function$;
        REVOKE ALL ON FUNCTION strategos_recovery_control.guard_quartz_mutation() FROM PUBLIC;
        REVOKE ALL ON FUNCTION strategos_recovery_control.quartz_issued_epoch(name) FROM PUBLIC;
        """;

    /// <summary>Fences a provisioned Quartz schema and enrolls a fresh scheduler login for one epoch.</summary>
    /// <remarks>Use an operator data source with ownership of the recovery controls and the scheduler schema.</remarks>
    public static async Task EnrollAsync(PostgresRecoveryRuntimeGate recovery, NpgsqlDataSource owner,
        string tablePrefix, RecoveryEpoch epoch, string login, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(recovery);
        ArgumentNullException.ThrowIfNull(owner);
        ArgumentException.ThrowIfNullOrWhiteSpace(login);
        var schema = RequireSchema(tablePrefix);
        await recovery.VerifyHostAsync(epoch, cancellationToken).ConfigureAwait(false);
        await using var connection = await owner.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await recovery.VerifyControlDatabaseAsync(connection, cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        await using (var initialize = new NpgsqlCommand("SELECT pg_advisory_xact_lock(628919204063929531);" + Migration, connection, transaction))
        {
            await initialize.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await using var enroll = new NpgsqlCommand("""
            WITH eligible AS (
                SELECT active.installation, active.epoch, candidate.oid AS login_oid
                FROM pg_catalog.pg_roles candidate, strategos_recovery_control.installation active
                WHERE candidate.rolname = $2 AND candidate.rolcanlogin AND NOT candidate.rolsuper AND NOT candidate.rolcreaterole
                    AND NOT candidate.rolcreatedb AND NOT candidate.rolreplication AND NOT candidate.rolbypassrls
                    AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members WHERE member = candidate.oid)
                    AND NOT pg_catalog.has_schema_privilege(candidate.oid, $1, 'CREATE')
                    AND active.installation = $3 AND active.epoch = $4 AND active.phase IN (0, 2)
                    AND NOT EXISTS (SELECT 1 FROM strategos_recovery_control.quartz_login
                        WHERE schema_name = $1::name AND installation <> $3)
                FOR SHARE OF active
            ), inserted AS (
                INSERT INTO strategos_recovery_control.quartz_login(schema_name, installation, epoch, login_oid)
                SELECT $1::name, installation, epoch, login_oid FROM eligible
                ON CONFLICT DO NOTHING RETURNING 1
            )
            SELECT EXISTS (SELECT 1 FROM inserted) OR EXISTS (
                SELECT 1 FROM strategos_recovery_control.quartz_login q JOIN eligible e USING (installation, epoch, login_oid)
                WHERE q.schema_name = $1::name);
            """, connection, transaction);
        enroll.Parameters.AddWithValue(schema);
        enroll.Parameters.AddWithValue(login);
        enroll.Parameters.AddWithValue(epoch.Installation);
        enroll.Parameters.AddWithValue(epoch.Value);
        if (await enroll.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not true)
        {
            throw new RecoveryGateException("Quartz requires a dedicated fresh login for the current recovery epoch and schema.");
        }

        var tables = await InspectTablesAsync(connection, transaction, schema, login, cancellationToken).ConfigureAwait(false);
        var role = QuoteIdentifier(login);
        foreach (var table in tables)
        {
            var name = $"{QuoteIdentifier(schema)}.{QuoteIdentifier(table.Name)}";
            var guard = table.Fenced ? string.Empty : $"""
                CREATE OR REPLACE TRIGGER strategos_quartz_epoch BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE ON {name}
                    FOR EACH STATEMENT EXECUTE FUNCTION strategos_recovery_control.guard_quartz_mutation();
                ALTER TABLE {name} ENABLE ALWAYS TRIGGER strategos_quartz_epoch;
                """;
            await using var initialize = new NpgsqlCommand(guard + $"GRANT SELECT, INSERT, UPDATE, DELETE ON {name} TO {role};", connection, transaction);
            await initialize.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await using var grant = new NpgsqlCommand($"""
            GRANT USAGE ON SCHEMA {QuoteIdentifier(schema)}, strategos_recovery_control TO {role};
            GRANT EXECUTE ON FUNCTION strategos_recovery_control.quartz_issued_epoch(name) TO {role};
            """, connection, transaction);
        await grant.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
    }

    internal static async Task VerifyAsync(QuartzWakeOptions options, RecoveryRuntimeSession recovery, CancellationToken ct)
    {
        if (recovery.Gate is not PostgresRecoveryRuntimeGate postgres)
        {
            throw new RecoveryGateException("Protected Quartz requires the PostgreSQL recovery runtime gate.");
        }

        var schema = RequireSchema(options.TablePrefix);
        await using var connection = new NpgsqlConnection(options.ConnectionString);
        await connection.OpenAsync(ct).ConfigureAwait(false);
        await postgres.VerifyControlDatabaseAsync(connection, ct).ConfigureAwait(false);
        await using var verify = new NpgsqlCommand("""
            SELECT SESSION_USER::text FROM strategos_recovery_control.quartz_issued_epoch($1::name)
                WHERE installation = $2 AND epoch = $3
            """, connection);
        verify.Parameters.AddWithValue(schema);
        verify.Parameters.AddWithValue(recovery.Epoch.Installation);
        verify.Parameters.AddWithValue(recovery.Epoch.Value);
        if (await verify.ExecuteScalarAsync(ct).ConfigureAwait(false) is not string login ||
            (await InspectTablesAsync(connection, null, schema, login, ct).ConfigureAwait(false)).Any(table => !table.Fenced))
        {
            throw new RecoveryGateException("Quartz storage does not enforce the issued recovery epoch on every scheduler table.");
        }
    }

    internal static string RequireSchema(string tablePrefix)
    {
        if (!QuartzWakeRegistration.ValidPrefix(tablePrefix) || tablePrefix == "qrtz_")
        {
            throw new ArgumentException("Protected Quartz needs a dedicated schema-qualified .qrtz_ prefix.", nameof(tablePrefix));
        }

        var schema = tablePrefix[..tablePrefix.IndexOf('.')];
        return schema is "public" or "strategos_recovery_control"
            ? throw new ArgumentException("Protected Quartz needs a dedicated scheduler schema.", nameof(tablePrefix))
            : schema;
    }

    private static async Task<List<(string Name, bool Fenced)>> InspectTablesAsync(NpgsqlConnection connection,
        NpgsqlTransaction? transaction, string schema, string login, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(ReadTables, connection, transaction);
        command.Parameters.AddWithValue(schema);
        command.Parameters.AddWithValue(login);
        await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        var tables = new List<(string Name, bool Fenced)>();
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            if (!reader.GetBoolean(2) || reader.GetBoolean(3))
            {
                throw new RecoveryGateException("Scheduler tables must be ordinary tables owned by the operator.");
            }

            tables.Add((reader.GetString(0), reader.GetBoolean(1)));
        }

        if (RequiredTables.Except(tables.Select(table => table.Name), StringComparer.Ordinal).Any())
        {
            throw new RecoveryGateException("The protected Quartz schema is incomplete.");
        }

        return tables;
    }

    private static string QuoteIdentifier(string value) => $"\"{value.Replace("\"", "\"\"", StringComparison.Ordinal)}\"";
}
