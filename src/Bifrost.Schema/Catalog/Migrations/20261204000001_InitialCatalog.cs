using NpgsqlTypes;

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Catalog.Migrations;

[DbContext(typeof(CatalogContext))]
[Migration("20261204000001_InitialCatalog")]
internal sealed class InitialCatalog : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.EnsureSchema("strategos_recovery");

        migrationBuilder.CreateTable(
            name: "point", schema: "strategos_recovery",
            columns: table => new
            {
                system_identifier = table.Column<string>(type: "text", nullable: false),
                timeline = table.Column<long>(type: "bigint", nullable: false),
                position = table.Column<NpgsqlTypes.NpgsqlLogSequenceNumber>(type: "pg_lsn", nullable: false),
                payload = table.Column<byte[]>(type: "bytea", nullable: false),
                sha256 = table.Column<string>(type: "text", nullable: false),
                retain_until = table.Column<DateTime>(type: "timestamp with time zone", nullable: false),
                sealed_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: false),
            },
            constraints: table =>
            {
                table.CheckConstraint(name: "point_timeline_check", sql: "(timeline > 0)");
                table.CheckConstraint(name: "point_sha256_check", sql: "(length(sha256) = 64)");
                table.CheckConstraint(name: "point_check", sql: "(retain_until > sealed_at)");
                table.PrimaryKey(name: "point_pkey", columns: x => new { x.system_identifier, x.timeline, x.position });
            });

        migrationBuilder.CreateTable(
            name: "artifact_registration", schema: "strategos_recovery",
            columns: table => new
            {
                id = table.Column<string>(type: "text", nullable: false),
                reference = table.Column<byte[]>(type: "bytea", nullable: false),
                retain_until = table.Column<DateTime>(type: "timestamp with time zone", nullable: false),
                registered_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: false),
            },
            constraints: table =>
            {
                table.CheckConstraint(name: "artifact_registration_id_check", sql: "(length(id) = 64)");
                table.CheckConstraint(name: "artifact_registration_check", sql: "(retain_until > registered_at)");
                table.PrimaryKey(name: "artifact_registration_pkey", columns: x => x.id);
            });
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
