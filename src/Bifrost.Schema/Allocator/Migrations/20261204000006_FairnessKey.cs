using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000006_FairnessKey")]
internal sealed class FairnessKey : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.AddColumn<int>(
            name: "fairness_pending", schema: "strategos_allocation", table: "pool",
            type: "integer", nullable: true);

        migrationBuilder.AddColumn<int>(
            name: "fairness_concurrency", schema: "strategos_allocation", table: "pool",
            type: "integer", nullable: true);

        migrationBuilder.AddCheckConstraint(name: "pool_fairness_pending_check", schema: "strategos_allocation", table: "pool", sql: "(fairness_pending > 0)");

        migrationBuilder.AddCheckConstraint(name: "pool_fairness_concurrency_check", schema: "strategos_allocation", table: "pool", sql: "(fairness_concurrency > 0)");

        migrationBuilder.AddCheckConstraint(name: "pool_check1", schema: "strategos_allocation", table: "pool", sql: "((fairness_pending IS NULL) = (fairness_concurrency IS NULL))");

        migrationBuilder.AddColumn<string>(
            name: "fairness_key", schema: "strategos_allocation", table: "intent",
            type: "text", nullable: true, collation: "C");

        migrationBuilder.AddCheckConstraint(name: "intent_fairness_key_check", schema: "strategos_allocation", table: "intent", sql: "(octet_length(fairness_key) <= 512)");

        migrationBuilder.CreateIndex(
            name: "intent_open_fairness", schema: "strategos_allocation", table: "intent",
            columns: ["pool", "tenant", "fairness_key"],
            filter: "((fairness_key IS NOT NULL) AND (work_id IS NOT NULL) AND (outcome_kind IS NULL))");

        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 6, schema: "strategos_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
