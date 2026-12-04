using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000011_WorkPoolSearch")]
internal sealed class WorkPoolSearch : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE INDEX intent_retained_pool_search ON strategos_allocation.intent
                (tenant, pool, admitted_at DESC, work_id DESC)
                WHERE work_id IS NOT NULL AND pruned_at IS NULL;

            INSERT INTO strategos_allocation.migration(version) VALUES (11);
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
