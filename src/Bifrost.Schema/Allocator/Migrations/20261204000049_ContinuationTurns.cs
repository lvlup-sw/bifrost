using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000049_ContinuationTurns")]
internal sealed class ContinuationTurns : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            ALTER TABLE bifrost_allocation.intent ADD COLUMN is_continuation boolean NOT NULL DEFAULT false;
            ALTER TABLE bifrost_allocation.workflow_key_turn ADD COLUMN continuation_streak integer NOT NULL DEFAULT 0;
            """);
        migrationBuilder.InsertData(table: "migration", column: "version", columnType: "integer", value: 49, schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
