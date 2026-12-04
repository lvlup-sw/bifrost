using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000003_WorkflowPending")]
internal sealed class WorkflowPending : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.AddColumn<int>(
            name: "workflow_capacity", schema: "strategos_allocation", table: "pool",
            type: "integer", nullable: true);

        migrationBuilder.AddColumn<int>(
            name: "workflow_tenant_capacity", schema: "strategos_allocation", table: "pool",
            type: "integer", nullable: true);

        migrationBuilder.AddColumn<string>(
            name: "last_workflow_tenant", schema: "strategos_allocation", table: "pool",
            type: "text", nullable: true, collation: "C");

        migrationBuilder.AddCheckConstraint(name: "pool_workflow_capacity_check", schema: "strategos_allocation", table: "pool", sql: "(workflow_capacity > 0)");

        migrationBuilder.AddCheckConstraint(name: "pool_workflow_tenant_capacity_check", schema: "strategos_allocation", table: "pool", sql: "(workflow_tenant_capacity > 0)");

        migrationBuilder.AddCheckConstraint(name: "pool_check", schema: "strategos_allocation", table: "pool", sql: "((workflow_capacity IS NULL) = (workflow_tenant_capacity IS NULL))");

        migrationBuilder.CreateTable(
            name: "workflow_pending", schema: "strategos_allocation",
            columns: table => new
            {
                tenant = table.Column<string>(type: "text", nullable: false, collation: "C"),
                invocation_id = table.Column<Guid>(type: "uuid", nullable: false),
                pool = table.Column<string>(type: "text", nullable: false, collation: "C"),
                priority = table.Column<int>(type: "integer", nullable: false),
                position = table.Column<long>(type: "bigint", nullable: false).Annotation("Npgsql:ValueGenerationStrategy", Npgsql.EntityFrameworkCore.PostgreSQL.Metadata.NpgsqlValueGenerationStrategy.IdentityAlwaysColumn),
            },
            constraints: table =>
            {
                table.PrimaryKey(name: "workflow_pending_pkey", columns: x => new { x.tenant, x.invocation_id });
                table.ForeignKey(
                    name: "workflow_pending_pool_fkey",
                    columns: x => x.pool,
                    principalSchema: "strategos_allocation", principalTable: "pool",
                    principalColumns: ["pool"]);
                table.ForeignKey(
                    name: "workflow_pending_tenant_invocation_id_fkey",
                    columns: x => new { x.tenant, x.invocation_id },
                    principalSchema: "strategos_allocation", principalTable: "intent",
                    principalColumns: ["tenant", "invocation_id"]);
            });

        migrationBuilder.CreateIndex(
            name: "workflow_pending_pool_order", schema: "strategos_allocation", table: "workflow_pending",
            columns: ["pool", "tenant", "priority", "position"],
            descending: [false, false, true, false]);

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 3, schema: "strategos_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
