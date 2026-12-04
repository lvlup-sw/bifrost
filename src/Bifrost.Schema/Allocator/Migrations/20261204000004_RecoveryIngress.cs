using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000004_RecoveryIngress")]
internal sealed class RecoveryIngress : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.CreateTable(
            name: "ingress_receipt", schema: "strategos_allocation",
            columns: table => new
            {
                permit_id = table.Column<Guid>(type: "uuid", nullable: false),
                installation = table.Column<string>(type: "text", nullable: false, collation: "C"),
                epoch = table.Column<long>(type: "bigint", nullable: false),
                tenant = table.Column<string>(type: "text", nullable: true, collation: "C"),
                scope = table.Column<string>(type: "text", nullable: true, collation: "C"),
                operation_id = table.Column<Guid>(type: "uuid", nullable: false),
            },
            constraints: table =>
            {
                table.CheckConstraint(name: "ingress_receipt_epoch_check", sql: "(epoch > 0)");
                table.CheckConstraint(name: "ingress_receipt_check", sql: "((tenant IS NULL) = (scope IS NULL))");
                table.PrimaryKey(name: "ingress_receipt_pkey", columns: x => x.permit_id);
            });

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 4, schema: "strategos_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
