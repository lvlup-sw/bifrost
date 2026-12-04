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
        migrationBuilder.EnsureSchema(
            name: "strategos_recovery");

        migrationBuilder.CreateTable(
            name: "artifact_registration",
            schema: "strategos_recovery",
            columns: table => new
            {
                id = table.Column<string>(type: "text", nullable: false),
                reference = table.Column<byte[]>(type: "bytea", nullable: false),
                retain_until = table.Column<DateTime>(type: "timestamp with time zone", nullable: false),
                registered_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: false)
            },
            constraints: table =>
            {
                table.PrimaryKey("artifact_registration_pkey", x => x.id);
                table.CheckConstraint("artifact_registration_check", "(retain_until > registered_at)");
                table.CheckConstraint("artifact_registration_id_check", "(length(id) = 64)");
            });

        migrationBuilder.CreateTable(
            name: "point",
            schema: "strategos_recovery",
            columns: table => new
            {
                system_identifier = table.Column<string>(type: "text", nullable: false),
                timeline = table.Column<long>(type: "bigint", nullable: false),
                position = table.Column<NpgsqlLogSequenceNumber>(type: "pg_lsn", nullable: false),
                payload = table.Column<byte[]>(type: "bytea", nullable: false),
                sha256 = table.Column<string>(type: "text", nullable: false),
                retain_until = table.Column<DateTime>(type: "timestamp with time zone", nullable: false),
                sealed_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: false)
            },
            constraints: table =>
            {
                table.PrimaryKey("point_pkey", x => new { x.system_identifier, x.timeline, x.position });
                table.CheckConstraint("point_check", "(retain_until > sealed_at)");
                table.CheckConstraint("point_sha256_check", "(length(sha256) = 64)");
                table.CheckConstraint("point_timeline_check", "(timeline > 0)");
            });
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
