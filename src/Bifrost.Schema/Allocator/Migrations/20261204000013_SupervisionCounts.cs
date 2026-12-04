using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000013_SupervisionCounts")]
internal sealed class SupervisionCounts : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            ALTER TABLE strategos_allocation.intent
                ADD COLUMN supervisor_waiting boolean,
                ADD COLUMN supervisor_retry_at timestamptz,
                ADD CHECK (supervisor_retry_at IS NULL OR supervisor_waiting IS FALSE);

            -- A released lease with a durable external recheck proves a wait. Other older rows stay unknown.
            UPDATE strategos_allocation.intent SET supervisor_waiting = true
            WHERE outcome_kind IS NULL AND external_recheck_at IS NOT NULL;

            INSERT INTO strategos_allocation.migration(version) VALUES (13);
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
