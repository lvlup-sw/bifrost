using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000004_RecoveryIngress")]
internal sealed class RecoveryIngress : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE strategos_allocation.ingress_receipt (
                permit_id uuid PRIMARY KEY,
                installation text COLLATE "C" NOT NULL,
                epoch bigint NOT NULL CHECK (epoch > 0),
                tenant text COLLATE "C",
                scope text COLLATE "C",
                operation_id uuid NOT NULL,
                CHECK ((tenant IS NULL) = (scope IS NULL))
            );

            INSERT INTO strategos_allocation.migration(version) VALUES (4);
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
