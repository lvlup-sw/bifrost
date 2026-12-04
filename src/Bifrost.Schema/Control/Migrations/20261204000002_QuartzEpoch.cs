using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Control.Migrations;

[DbContext(typeof(ControlContext))]
[Migration("20261204000002_QuartzEpoch")]
internal sealed class QuartzEpoch : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.CreateTable(
            name: "quartz_login", schema: "strategos_recovery_control",
            columns: table => new
            {
                schema_name = table.Column<string>(type: "name", nullable: false, collation: "C"),
                installation = table.Column<string>(type: "text", nullable: false),
                epoch = table.Column<long>(type: "bigint", nullable: false),
                login_oid = table.Column<uint>(type: "oid", nullable: false),
            },
            constraints: table =>
            {
                table.PrimaryKey(name: "quartz_login_pkey", columns: x => new { x.schema_name, x.epoch });
                table.UniqueConstraint(name: "quartz_login_login_oid_key", columns: x => x.login_oid);
                table.ForeignKey(
                    name: "quartz_login_installation_fkey",
                    columns: x => x.installation,
                    principalSchema: "strategos_recovery_control", principalTable: "installation",
                    principalColumns: ["installation"]);
            });

        migrationBuilder.Sql("""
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
