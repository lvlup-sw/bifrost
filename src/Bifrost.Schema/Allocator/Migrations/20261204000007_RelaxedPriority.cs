using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000007_RelaxedPriority")]
internal sealed class RelaxedPriority : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            ALTER TABLE strategos_allocation.pool
                ADD COLUMN relaxed_version integer NOT NULL DEFAULT 0,
                ADD COLUMN relaxed_sizing_input integer NOT NULL DEFAULT 0,
                ADD COLUMN relaxed_explicit boolean NOT NULL DEFAULT false,
                ADD COLUMN relaxed_stripes integer NOT NULL DEFAULT 0,
                ADD COLUMN last_workflow_position bigint NOT NULL DEFAULT 0,
                ADD CHECK (last_workflow_position >= 0),
                ADD CHECK (
                    (relaxed_version = 0 AND relaxed_sizing_input = 0 AND NOT relaxed_explicit AND relaxed_stripes = 0)
                    OR
                    (relaxed_version = 1 AND relaxed_sizing_input > 0 AND workflow_capacity IS NOT NULL
                        AND fairness_pending IS NULL AND relaxed_stripes BETWEEN 1 AND 1024
                        AND (relaxed_stripes & (relaxed_stripes - 1)) = 0)
                );

            INSERT INTO strategos_allocation.migration(version) VALUES (7);
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
