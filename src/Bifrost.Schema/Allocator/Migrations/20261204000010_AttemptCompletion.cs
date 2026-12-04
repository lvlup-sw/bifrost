using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

[DbContext(typeof(AllocatorContext))]
[Migration("20261204000010_AttemptCompletion")]
internal sealed class AttemptCompletion : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            ALTER TABLE strategos_allocation.attempt_event
                DROP CONSTRAINT attempt_event_kind_check,
                ADD COLUMN outcome_revision bigint,
                ADD CONSTRAINT attempt_event_kind_check CHECK (kind IN (1, 2, 3)),
                ADD CONSTRAINT attempt_event_completion_check CHECK ((kind = 3) = (outcome_revision IS NOT NULL)),
                ADD CONSTRAINT attempt_event_outcome FOREIGN KEY (tenant, work_id, outcome_revision)
                    REFERENCES strategos_allocation.outcome (tenant, work_id, revision),
                ADD CONSTRAINT attempt_event_outcome_once UNIQUE (tenant, work_id, outcome_revision);

            INSERT INTO strategos_allocation.migration(version) VALUES (10);
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
