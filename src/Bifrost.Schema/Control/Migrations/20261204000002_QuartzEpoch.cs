using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Control.Migrations;

[DbContext(typeof(ControlContext))]
[Migration("20261204000002_QuartzEpoch")]
internal sealed class QuartzEpoch : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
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
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
