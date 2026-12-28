using Bifrost.Postgres;
using Npgsql;

using Bifrost.Durable.Workflow.Recovery;

namespace Bifrost.Quartz;

/// <summary>Enforces the issued Quartz login epoch in the independent PostgreSQL control database.</summary>
[Bifrost.Conventions.ProviderCapability(
    "quartz-recovery-fence",
    RequiredMember = nameof(EnrollAsync),
    TestBinding = "Bifrost.Quartz.Tests.QuartzWakeTests")]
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
        LEFT JOIN pg_catalog.pg_trigger t ON t.tgrelid = c.oid AND t.tgname = 'bifrost_quartz_epoch'
            AND t.tgtype = 62 AND t.tgenabled = 'A' AND NOT t.tgisinternal AND t.tgnargs = 0
            AND t.tgqual IS NULL AND t.tgattr::text = ''
            AND t.tgfoid = pg_catalog.to_regprocedure('bifrost_recovery_control.guard_quartz_mutation()')
        WHERE n.nspname = $1 AND starts_with(c.relname::text, 'qrtz_') AND c.relkind IN ('r','p','v','f')
        ORDER BY c.relname
        """;

    /// <summary>Fences a provisioned Quartz schema and enrolls a fresh scheduler login for one epoch.</summary>
    /// <remarks>Use an operator data source with ownership of the recovery controls and the scheduler schema.</remarks>
    public static async Task EnrollAsync(PostgresRecoveryRuntimeGate recovery, NpgsqlDataSource owner,
        string tablePrefix, RecoveryEpoch epoch, string login, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(tablePrefix);
        ArgumentNullException.ThrowIfNull(epoch);
        ArgumentNullException.ThrowIfNull(recovery);
        ArgumentNullException.ThrowIfNull(owner);
        ArgumentException.ThrowIfNullOrWhiteSpace(login);
        var schema = RequireSchema(tablePrefix);
        await recovery.VerifyHostAsync(epoch, cancellationToken);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(owner, cancellationToken);
        var connection = connectionScope.Connection;
        await recovery.VerifyControlDatabaseAsync(connection, cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using (var initialize = new NpgsqlCommand("SELECT pg_advisory_xact_lock(628919204063929531)", connection, transaction))
        {
            await initialize.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var enroll = new NpgsqlCommand("""
            WITH eligible AS (
                SELECT active.installation, active.epoch, candidate.oid AS login_oid
                FROM pg_catalog.pg_roles candidate, bifrost_recovery_control.installation active
                WHERE candidate.rolname = $2 AND candidate.rolcanlogin AND NOT candidate.rolsuper AND NOT candidate.rolcreaterole
                    AND NOT candidate.rolcreatedb AND NOT candidate.rolreplication AND NOT candidate.rolbypassrls
                    AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members WHERE member = candidate.oid)
                    AND NOT pg_catalog.has_schema_privilege(candidate.oid, $1, 'CREATE')
                    AND active.installation = $3 AND active.epoch = $4 AND active.phase IN (0, 2)
                    AND NOT EXISTS (SELECT 1 FROM bifrost_recovery_control.quartz_login
                        WHERE schema_name = $1::name AND installation <> $3)
                FOR SHARE OF active
            ), inserted AS (
                INSERT INTO bifrost_recovery_control.quartz_login(schema_name, installation, epoch, login_oid)
                SELECT $1::name, installation, epoch, login_oid FROM eligible
                ON CONFLICT DO NOTHING RETURNING 1
            )
            SELECT EXISTS (SELECT 1 FROM inserted) OR EXISTS (
                SELECT 1 FROM bifrost_recovery_control.quartz_login q JOIN eligible e USING (installation, epoch, login_oid)
                WHERE q.schema_name = $1::name);
            """, connection, transaction);
        PgParamBuilder.For(enroll.Parameters)
            .Text(schema)
            .Text(login)
            .Text(epoch.Installation)
            .BigInt(epoch.Value);
        if (await enroll.ExecuteScalarAsync(cancellationToken) is not true)
        {
            throw new RecoveryGateException("Quartz requires a dedicated fresh login for the current recovery epoch and schema.");
        }

        var tables = await InspectTablesAsync(connection, transaction, schema, login, cancellationToken);
        var role = PgIdentifier.Quote(login);
        foreach (var table in tables)
        {
            var name = PgIdentifier.Qualify(schema, table.Name);
            var sql = table.Fenced
                ? $"GRANT SELECT, INSERT, UPDATE, DELETE ON {name} TO {role};"
                : $"""
                    CREATE OR REPLACE TRIGGER bifrost_quartz_epoch BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE ON {name}
                        FOR EACH STATEMENT EXECUTE FUNCTION bifrost_recovery_control.guard_quartz_mutation();
                    ALTER TABLE {name} ENABLE ALWAYS TRIGGER bifrost_quartz_epoch;
                    GRANT SELECT, INSERT, UPDATE, DELETE ON {name} TO {role};
                    """;
            await using var initialize = new NpgsqlCommand(sql, connection, transaction);
            await initialize.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var grant = new NpgsqlCommand($"""
            GRANT USAGE ON SCHEMA {PgIdentifier.Quote(schema)}, bifrost_recovery_control TO {role};
            GRANT EXECUTE ON FUNCTION bifrost_recovery_control.quartz_issued_epoch(name) TO {role};
            """, connection, transaction);
        await grant.ExecuteNonQueryAsync(cancellationToken);
        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
    }

    internal static async Task VerifyAsync(
        QuartzWakeOptions options, RecoveryRuntimeSession recovery, NpgsqlDataSource? dataSource, CancellationToken cancellationToken)
    {
        if (recovery.Gate is not PostgresRecoveryRuntimeGate postgres)
        {
            throw new RecoveryGateException("Protected Quartz requires the PostgreSQL recovery runtime gate.");
        }

        var schema = RequireSchema(options.TablePrefix);
        await using var scope = dataSource is null
            ? await WorkflowConnectionScope.OpenFromConnectionStringAsync(options.ConnectionString, cancellationToken)
            : await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var connection = scope.Connection;
        await postgres.VerifyControlDatabaseAsync(connection, cancellationToken);
        await using var verify = new NpgsqlCommand("""
            SELECT SESSION_USER::text FROM bifrost_recovery_control.quartz_issued_epoch($1::name)
                WHERE installation = $2 AND epoch = $3
            """, connection);
        PgParamBuilder.For(verify.Parameters)
            .Text(schema)
            .Text(recovery.Epoch.Installation)
            .BigInt(recovery.Epoch.Value);
        if (await verify.ExecuteScalarAsync(cancellationToken) is not string login ||
            (await InspectTablesAsync(connection, null, schema, login, cancellationToken)).Any(table => !table.Fenced))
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
        return schema is "public" or "bifrost_recovery_control"
            ? throw new ArgumentException("Protected Quartz needs a dedicated scheduler schema.", nameof(tablePrefix))
            : schema;
    }

    private static async Task<List<(string Name, bool Fenced)>> InspectTablesAsync(NpgsqlConnection connection,
        NpgsqlTransaction? transaction, string schema, string login, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(ReadTables, connection, transaction);
        PgParamBuilder.For(command.Parameters)
            .Text(schema)
            .Text(login);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var tables = new List<(string Name, bool Fenced)>();
        while (await reader.ReadAsync(cancellationToken))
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
}
